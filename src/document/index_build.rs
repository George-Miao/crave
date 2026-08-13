//! Offline secondary-index build and deterministic recovery.

use std::{
    cell::RefCell,
    collections::{BTreeSet, VecDeque},
    fmt,
    future::Future,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll, Waker},
};

use super::{
    Catalog, CollectionMetadata, CollectionName, DocumentStore, IndexDefinition, IndexMetadata,
    IndexName, IndexState, IndexStore, Result,
};
use crate::{Db, TxnOptions};

/// Maximum documents staged by one durable offline-index backfill transaction.
pub const INDEX_BUILD_BATCH_DOCUMENTS: usize = 256;

/// Maximum secondary-index records deleted by one durable cleanup transaction.
pub const INDEX_DROP_BATCH_KEYS: usize = 512;

/// Creates the durable Building record, backfills it, and marks it Ready.
pub(crate) async fn create(
    storage: &Db,
    catalog: &Catalog,
    collection_name: &CollectionName,
    definition: IndexDefinition,
) -> Result<IndexMetadata> {
    let mut transaction = storage.begin(TxnOptions::durable())?;
    let collection = catalog
        .open_collection(&transaction, collection_name)
        .await?;
    let metadata = catalog
        .create_index(&mut transaction, &collection, definition)
        .await?;
    transaction.commit().await?;
    rebuild(storage, catalog, &collection, &metadata).await
}

/// Marks an index Dropping, clears both physical keyspaces, and removes it.
pub(crate) async fn drop_index(
    storage: &Db,
    catalog: &Catalog,
    collection_name: &CollectionName,
    name: &IndexName,
) -> Result<IndexMetadata> {
    let mut transaction = storage.begin(TxnOptions::durable())?;
    let collection = catalog
        .open_collection(&transaction, collection_name)
        .await?;
    let metadata = catalog.open_index(&transaction, &collection, name).await?;
    let dropping = if metadata.state() == IndexState::Dropping {
        metadata
    } else {
        catalog
            .set_index_state(&mut transaction, &metadata, IndexState::Dropping)
            .await?
    };
    transaction.commit().await?;
    finish_drop(storage, catalog, &dropping).await
}

/// Completes every interrupted Building or Dropping index before open returns.
pub(crate) async fn recover(storage: &Db, catalog: &Catalog, gate: &Rc<BuildGate>) -> Result<()> {
    let transaction = storage.begin(TxnOptions::durable())?;
    let collections = catalog.list_collections(&transaction).await?;
    let mut pending = Vec::new();
    for collection in collections {
        for metadata in catalog.list_indexes(&transaction, &collection).await? {
            if metadata.state() != IndexState::Ready {
                pending.push((collection.clone(), metadata));
            }
        }
    }
    transaction.commit().await?;

    for (collection, metadata) in pending {
        let _guard = gate.lock_build(collection.name()).await;
        match metadata.state() {
            IndexState::Building => {
                rebuild(storage, catalog, &collection, &metadata).await?;
            }
            IndexState::Dropping => {
                finish_drop(storage, catalog, &metadata).await?;
            }
            IndexState::Ready => {}
        }
    }
    Ok(())
}

async fn rebuild(
    storage: &Db,
    catalog: &Catalog,
    collection: &CollectionMetadata,
    metadata: &IndexMetadata,
) -> Result<IndexMetadata> {
    clear_keyspaces(storage, metadata).await?;
    backfill(storage, collection, metadata).await?;

    let mut transaction = storage.begin(TxnOptions::durable())?;
    let ready = catalog
        .set_index_state(&mut transaction, metadata, IndexState::Ready)
        .await?;
    transaction.commit().await?;
    Ok(ready)
}

async fn backfill(
    storage: &Db,
    collection: &CollectionMetadata,
    metadata: &IndexMetadata,
) -> Result<usize> {
    let documents = DocumentStore::new(collection.clone());
    let index = IndexStore::one(metadata.clone());
    let mut after = None;
    let mut batches = 0;

    loop {
        let mut transaction = storage.begin(TxnOptions::durable())?;
        let (batch, next) = documents
            .scan_batch(&transaction, after.as_deref(), INDEX_BUILD_BATCH_DOCUMENTS)
            .await?;
        if batch.is_empty() {
            return Ok(batches);
        }
        for document in &batch {
            index
                .stage_insert(&mut transaction, document.document())
                .await?;
        }
        transaction.commit().await?;
        batches += 1;
        let Some(next) = next else {
            return Ok(batches);
        };
        after = Some(next);
    }
}

async fn finish_drop(
    storage: &Db,
    catalog: &Catalog,
    metadata: &IndexMetadata,
) -> Result<IndexMetadata> {
    clear_keyspaces(storage, metadata).await?;
    let mut transaction = storage.begin(TxnOptions::durable())?;
    let removed = catalog.remove_index(&mut transaction, metadata).await?;
    transaction.commit().await?;
    Ok(removed)
}

async fn clear_keyspaces(storage: &Db, metadata: &IndexMetadata) -> Result<()> {
    clear_keyspace(storage, metadata, false).await?;
    clear_keyspace(storage, metadata, true).await
}

async fn clear_keyspace(storage: &Db, metadata: &IndexMetadata, unique: bool) -> Result<()> {
    let mut after = None;
    loop {
        let mut transaction = storage.begin(TxnOptions::durable())?;
        let next = IndexStore::clear_index_range_batch(
            &mut transaction,
            metadata,
            unique,
            after.as_deref(),
            INDEX_DROP_BATCH_KEYS,
        )
        .await?;
        transaction.commit().await?;
        let Some(next) = next else {
            return Ok(());
        };
        after = Some(next);
    }
}

/// A cooperative gate shared by document database clones.
///
/// Offline builds keep their collection lock for the full build. One-shot
/// mutations keep the same collection-scoped exclusion, while explicit
/// sessions hold a global build inhibitor. The gate is local to one
/// single-threaded runtime and therefore uses no cross-thread synchronization.
pub(crate) struct BuildGate {
    state: RefCell<GateState>,
}

#[derive(Default)]
struct GateState {
    next_waiter: u64,
    sessions: usize,
    held: BTreeSet<CollectionName>,
    builds: BTreeSet<CollectionName>,
    waiters: VecDeque<Waiter>,
}

struct Waiter {
    id: u64,
    kind: LockKind,
    waker: Waker,
}

#[derive(Clone)]
enum LockKind {
    Build(CollectionName),
    Mutation(CollectionName),
    Session,
}

impl LockKind {
    fn conflicts(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Session, Self::Build(_)) | (Self::Build(_), Self::Session) => true,
            (Self::Build(left), Self::Build(right))
            | (Self::Build(left), Self::Mutation(right))
            | (Self::Mutation(left), Self::Build(right))
            | (Self::Mutation(left), Self::Mutation(right)) => left == right,
            (Self::Session, Self::Session)
            | (Self::Session, Self::Mutation(_))
            | (Self::Mutation(_), Self::Session) => false,
        }
    }
}

impl GateState {
    fn can_acquire(&self, kind: &LockKind) -> bool {
        match kind {
            LockKind::Build(collection) => self.sessions == 0 && !self.held.contains(collection),
            LockKind::Mutation(collection) => !self.held.contains(collection),
            LockKind::Session => self.builds.is_empty(),
        }
    }

    fn has_earlier_conflict(&self, id: u64, kind: &LockKind) -> bool {
        self.waiters
            .iter()
            .take_while(|waiter| waiter.id != id)
            .any(|waiter| waiter.kind.conflicts(kind))
    }

    fn acquire(&mut self, kind: &LockKind) {
        match kind {
            LockKind::Build(collection) => {
                self.held.insert(collection.clone());
                self.builds.insert(collection.clone());
            }
            LockKind::Mutation(collection) => {
                self.held.insert(collection.clone());
            }
            LockKind::Session => self.sessions = self.sessions.saturating_add(1),
        }
    }
}

impl BuildGate {
    pub(crate) fn new() -> Self {
        Self {
            state: RefCell::new(GateState::default()),
        }
    }

    pub(crate) async fn lock_build(
        self: &Rc<Self>,
        collection: &CollectionName,
    ) -> CollectionGuard {
        GateAcquire::new(Rc::clone(self), LockKind::Build(collection.clone())).await;
        CollectionGuard {
            gate: Rc::clone(self),
            collection: collection.clone(),
            build: true,
        }
    }

    pub(crate) async fn lock_mutation(
        self: &Rc<Self>,
        collection: &CollectionName,
    ) -> CollectionGuard {
        GateAcquire::new(Rc::clone(self), LockKind::Mutation(collection.clone())).await;
        CollectionGuard {
            gate: Rc::clone(self),
            collection: collection.clone(),
            build: false,
        }
    }

    pub(crate) async fn inhibit_builds(self: &Rc<Self>) -> SessionBuildGuard {
        GateAcquire::new(Rc::clone(self), LockKind::Session).await;
        SessionBuildGuard {
            gate: Rc::clone(self),
        }
    }

    fn wake_waiters(&self) {
        let wakers = self
            .state
            .borrow()
            .waiters
            .iter()
            .map(|waiter| waiter.waker.clone())
            .collect::<Vec<_>>();
        for waker in wakers {
            waker.wake();
        }
    }
}

impl fmt::Debug for BuildGate {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state.borrow();
        formatter
            .debug_struct("BuildGate")
            .field("sessions", &state.sessions)
            .field("held", &state.held)
            .field("builds", &state.builds)
            .field("waiters", &state.waiters.len())
            .finish()
    }
}

struct GateAcquire {
    gate: Rc<BuildGate>,
    kind: LockKind,
    id: Option<u64>,
    acquired: bool,
}

impl GateAcquire {
    fn new(gate: Rc<BuildGate>, kind: LockKind) -> Self {
        Self {
            gate,
            kind,
            id: None,
            acquired: false,
        }
    }
}

impl Future for GateAcquire {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let gate = Rc::clone(&self.gate);
        let mut acquired = false;
        let id = {
            let mut state = gate.state.borrow_mut();
            let id = match self.id {
                Some(id) => id,
                None => {
                    let id = state.next_waiter;
                    state.next_waiter = state.next_waiter.wrapping_add(1);
                    self.id = Some(id);
                    state.waiters.push_back(Waiter {
                        id,
                        kind: self.kind.clone(),
                        waker: context.waker().clone(),
                    });
                    id
                }
            };
            if let Some(waiter) = state.waiters.iter_mut().find(|waiter| waiter.id == id)
                && !waiter.waker.will_wake(context.waker())
            {
                waiter.waker = context.waker().clone();
            }
            if state.can_acquire(&self.kind) && !state.has_earlier_conflict(id, &self.kind) {
                if let Some(position) = state.waiters.iter().position(|waiter| waiter.id == id) {
                    state.waiters.remove(position);
                }
                state.acquire(&self.kind);
                acquired = true;
            }
            id
        };
        if acquired {
            self.id = None;
            self.acquired = true;
            gate.wake_waiters();
            Poll::Ready(())
        } else {
            debug_assert_eq!(self.id, Some(id));
            Poll::Pending
        }
    }
}

impl Drop for GateAcquire {
    fn drop(&mut self) {
        if self.acquired {
            return;
        }
        let Some(id) = self.id else {
            return;
        };
        {
            let mut state = self.gate.state.borrow_mut();
            if let Some(position) = state.waiters.iter().position(|waiter| waiter.id == id) {
                state.waiters.remove(position);
            }
        }
        self.gate.wake_waiters();
    }
}

/// An owned collection lock released when a one-shot operation ends.
pub(crate) struct CollectionGuard {
    gate: Rc<BuildGate>,
    collection: CollectionName,
    build: bool,
}

impl Drop for CollectionGuard {
    fn drop(&mut self) {
        {
            let mut state = self.gate.state.borrow_mut();
            state.held.remove(&self.collection);
            if self.build {
                state.builds.remove(&self.collection);
            }
        }
        self.gate.wake_waiters();
    }
}

/// An owned global build inhibitor held for an explicit transaction.
pub(crate) struct SessionBuildGuard {
    gate: Rc<BuildGate>,
}

impl Drop for SessionBuildGuard {
    fn drop(&mut self) {
        {
            let mut state = self.gate.state.borrow_mut();
            if state.sessions > 0 {
                state.sessions -= 1;
            }
        }
        self.gate.wake_waiters();
    }
}

#[cfg(test)]
mod tests {
    use std::{
        path::PathBuf,
        sync::atomic::{AtomicU64, Ordering},
    };

    use super::*;
    use crate::{
        Options,
        document::{Document, IndexField, Value},
    };

    static TEST_ID: AtomicU64 = AtomicU64::new(0);

    fn test_dir(name: &str) -> PathBuf {
        let id = TEST_ID.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "crave_index_build_{}_{}_{}",
            std::process::id(),
            id,
            name,
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    #[compio::test]
    async fn global_session_inhibition_is_owned_and_fair_to_builds() {
        let gate = Rc::new(BuildGate::new());
        let collection = CollectionName::new("events").expect("valid collection");
        let active_build = gate.lock_build(&collection).await;

        let mut session = Box::pin(gate.inhibit_builds());
        let mut context = Context::from_waker(Waker::noop());
        assert!(matches!(session.as_mut().poll(&mut context), Poll::Pending));

        drop(active_build);
        let session_guard = match session.as_mut().poll(&mut context) {
            Poll::Ready(guard) => guard,
            Poll::Pending => panic!("session must start after the active build ends"),
        };

        let mutation_guard = gate.lock_mutation(&collection).await;
        drop(mutation_guard);

        let mut build = Box::pin(gate.lock_build(&collection));
        assert!(matches!(build.as_mut().poll(&mut context), Poll::Pending));
        let mut later_session = Box::pin(gate.inhibit_builds());
        assert!(matches!(
            later_session.as_mut().poll(&mut context),
            Poll::Pending
        ));

        drop(session_guard);
        assert!(matches!(
            later_session.as_mut().poll(&mut context),
            Poll::Pending
        ));
        let build_guard = match build.as_mut().poll(&mut context) {
            Poll::Ready(guard) => guard,
            Poll::Pending => panic!("queued build must acquire before a later session"),
        };
        drop(build_guard);
        assert!(matches!(
            later_session.as_mut().poll(&mut context),
            Poll::Ready(_)
        ));
    }

    fn definition(name: &str, unique: bool) -> IndexDefinition {
        IndexDefinition::new(name, [IndexField::ascending("email").expect("valid path")])
            .expect("valid definition")
            .with_unique(unique)
    }

    fn document(id: i64, email: &str) -> Document {
        Document::from_fields([
            ("_id".into(), Value::Int(id)),
            ("email".into(), Value::String(email.into())),
        ])
        .expect("valid document")
    }

    async fn seed(db: &Db, catalog: &Catalog, collection: &CollectionMetadata, count: usize) {
        let store = DocumentStore::new(collection.clone());
        let mut transaction = db.begin(TxnOptions::durable()).expect("begin");
        for id in 0..count {
            store
                .insert(
                    &mut transaction,
                    document(
                        i64::try_from(id).expect("seed document ID must fit in i64"),
                        &format!("user-{id}"),
                    ),
                )
                .await
                .expect("insert");
        }
        transaction.commit().await.expect("commit");
        let transaction = db.begin(TxnOptions::durable()).expect("begin");
        assert_eq!(
            catalog
                .list_indexes(&transaction, collection)
                .await
                .expect("list")
                .len(),
            0
        );
    }

    #[compio::test]
    async fn recovery_restarts_building_after_durable_batches() {
        let dir = test_dir("restart_building");
        let db = Db::open(&dir, Options::default()).await.expect("open");
        let mut transaction = db.begin(TxnOptions::durable()).expect("begin");
        let catalog = Catalog::create_database(
            &mut transaction,
            super::super::DatabaseName::new("index-build").expect("name"),
        )
        .await
        .expect("database");
        let collection = catalog
            .create_collection(
                &mut transaction,
                CollectionName::new("users").expect("name"),
                None,
            )
            .await
            .expect("collection");
        transaction.commit().await.expect("commit");
        seed(&db, &catalog, &collection, INDEX_BUILD_BATCH_DOCUMENTS + 3).await;

        let mut transaction = db.begin(TxnOptions::durable()).expect("begin");
        let metadata = catalog
            .create_index(&mut transaction, &collection, definition("email", false))
            .await
            .expect("building");
        transaction.commit().await.expect("commit");
        let store = DocumentStore::new(collection.clone());
        let index = IndexStore::one(metadata.clone());
        let mut transaction = db.begin(TxnOptions::durable()).expect("begin");
        let (batch, _) = store
            .scan_batch(&transaction, None, INDEX_BUILD_BATCH_DOCUMENTS)
            .await
            .expect("batch");
        for document in &batch {
            index
                .stage_insert(&mut transaction, document.document())
                .await
                .expect("index");
        }
        transaction.commit().await.expect("commit");

        recover(&db, &catalog, &Rc::new(BuildGate::new()))
            .await
            .expect("recover");
        let transaction = db.begin(TxnOptions::durable()).expect("begin");
        let indexes = catalog
            .list_indexes(&transaction, &collection)
            .await
            .expect("list");
        assert_eq!(indexes.len(), 1);
        assert_eq!(indexes[0].state(), IndexState::Ready);
        let range = if indexes[0].definition().unique() {
            super::super::LogicalKeyRange::unique_index(indexes[0].id())
        } else {
            super::super::LogicalKeyRange::non_unique_index(indexes[0].id())
        };
        assert_eq!(
            transaction
                .range(range.start(), range.end())
                .await
                .expect("entries")
                .len(),
            INDEX_BUILD_BATCH_DOCUMENTS + 3
        );
        transaction.commit().await.expect("commit");
        db.close().await.expect("close");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[compio::test]
    async fn recovery_handles_state_only_and_fully_backfilled_interruptions() {
        let dir = test_dir("restart_boundaries");
        let db = Db::open(&dir, Options::default()).await.expect("open");
        let mut transaction = db.begin(TxnOptions::durable()).expect("begin");
        let catalog = Catalog::create_database(
            &mut transaction,
            super::super::DatabaseName::new("index-boundaries").expect("name"),
        )
        .await
        .expect("database");
        let collection = catalog
            .create_collection(
                &mut transaction,
                CollectionName::new("users").expect("name"),
                None,
            )
            .await
            .expect("collection");
        transaction.commit().await.expect("commit");
        seed(&db, &catalog, &collection, INDEX_BUILD_BATCH_DOCUMENTS + 1).await;

        let mut transaction = db.begin(TxnOptions::durable()).expect("begin");
        catalog
            .create_index(
                &mut transaction,
                &collection,
                definition("state-only", false),
            )
            .await
            .expect("building");
        transaction.commit().await.expect("commit");
        recover(&db, &catalog, &Rc::new(BuildGate::new()))
            .await
            .expect("recover state-only");

        let mut transaction = db.begin(TxnOptions::durable()).expect("begin");
        let fully_backfilled = catalog
            .create_index(
                &mut transaction,
                &collection,
                definition("before-ready", false),
            )
            .await
            .expect("building");
        transaction.commit().await.expect("commit");
        assert_eq!(
            backfill(&db, &collection, &fully_backfilled)
                .await
                .expect("backfill"),
            2
        );
        recover(&db, &catalog, &Rc::new(BuildGate::new()))
            .await
            .expect("recover before ready");

        let transaction = db.begin(TxnOptions::durable()).expect("begin");
        let indexes = catalog
            .list_indexes(&transaction, &collection)
            .await
            .expect("list");
        assert_eq!(indexes.len(), 2);
        assert!(
            indexes
                .iter()
                .all(|metadata| metadata.state() == IndexState::Ready)
        );
        for metadata in indexes {
            let range = super::super::LogicalKeyRange::non_unique_index(metadata.id());
            assert_eq!(
                transaction
                    .range(range.start(), range.end())
                    .await
                    .expect("entries")
                    .len(),
                INDEX_BUILD_BATCH_DOCUMENTS + 1
            );
        }
        transaction.commit().await.expect("commit");
        db.close().await.expect("close");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[compio::test]
    async fn recovery_finishes_partially_deleted_dropping_index() {
        let dir = test_dir("restart_dropping");
        let db = Db::open(&dir, Options::default()).await.expect("open");
        let mut transaction = db.begin(TxnOptions::durable()).expect("begin");
        let catalog = Catalog::create_database(
            &mut transaction,
            super::super::DatabaseName::new("index-dropping").expect("name"),
        )
        .await
        .expect("database");
        let collection = catalog
            .create_collection(
                &mut transaction,
                CollectionName::new("users").expect("name"),
                None,
            )
            .await
            .expect("collection");
        transaction.commit().await.expect("commit");
        seed(&db, &catalog, &collection, 3).await;
        let ready = create(&db, &catalog, collection.name(), definition("email", false))
            .await
            .expect("ready");

        let mut transaction = db.begin(TxnOptions::durable()).expect("begin");
        let dropping = catalog
            .set_index_state(&mut transaction, &ready, IndexState::Dropping)
            .await
            .expect("dropping");
        transaction.commit().await.expect("commit");
        let mut transaction = db.begin(TxnOptions::durable()).expect("begin");
        assert!(
            IndexStore::clear_index_range_batch(&mut transaction, &dropping, false, None, 1)
                .await
                .expect("partial clear")
                .is_some()
        );
        transaction.commit().await.expect("commit");

        recover(&db, &catalog, &Rc::new(BuildGate::new()))
            .await
            .expect("recover drop");
        let transaction = db.begin(TxnOptions::durable()).expect("begin");
        assert!(
            catalog
                .list_indexes(&transaction, &collection)
                .await
                .expect("list")
                .is_empty()
        );
        for range in [
            super::super::LogicalKeyRange::non_unique_index(dropping.id()),
            super::super::LogicalKeyRange::unique_index(dropping.id()),
        ] {
            assert!(
                transaction
                    .range(range.start(), range.end())
                    .await
                    .expect("entries")
                    .is_empty()
            );
        }
        transaction.commit().await.expect("commit");
        db.close().await.expect("close");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[compio::test]
    async fn duplicate_unique_build_never_becomes_ready() {
        let dir = test_dir("duplicate_unique");
        let db = Db::open(&dir, Options::default()).await.expect("open");
        let mut transaction = db.begin(TxnOptions::durable()).expect("begin");
        let catalog = Catalog::create_database(
            &mut transaction,
            super::super::DatabaseName::new("index-build").expect("name"),
        )
        .await
        .expect("database");
        let collection = catalog
            .create_collection(
                &mut transaction,
                CollectionName::new("users").expect("name"),
                None,
            )
            .await
            .expect("collection");
        transaction.commit().await.expect("commit");
        let store = DocumentStore::new(collection.clone());
        let mut transaction = db.begin(TxnOptions::durable()).expect("begin");
        store
            .insert(&mut transaction, document(1, "same"))
            .await
            .expect("insert");
        store
            .insert(&mut transaction, document(2, "same"))
            .await
            .expect("insert");
        transaction.commit().await.expect("commit");

        let error = create(
            &db,
            &catalog,
            collection.name(),
            definition("unique-email", true),
        )
        .await
        .expect_err("duplicate build");
        assert!(matches!(
            error,
            super::super::Error::DuplicateIndexKey { .. }
        ));
        let transaction = db.begin(TxnOptions::durable()).expect("begin");
        let indexes = catalog
            .list_indexes(&transaction, &collection)
            .await
            .expect("list");
        assert_eq!(indexes.len(), 1);
        assert_eq!(indexes[0].state(), IndexState::Building);
        transaction.commit().await.expect("commit");
        db.close().await.expect("close");
        let _ = std::fs::remove_dir_all(dir);
    }
}
