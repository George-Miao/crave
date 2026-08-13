//! Embedded document-database command execution.

use std::{fmt, rc::Rc};

use super::{
    Catalog, CollectionName, Command, DatabaseName, Error, Reply, Result, Session, SessionOptions,
    executor::{delete_one, get, insert_one, replace_one, update_one},
    index_build::{self, BuildGate, SessionBuildGuard},
};
use crate::{Db, Transaction, TxnOptions};

const DEFAULT_DATABASE_NAME: &str = "default";

/// An embedded document database over one Crave storage handle.
///
/// Ordinary commands use one durable transaction. Offline index creation and
/// deletion use bounded durable transactions while a collection-scoped build
/// gate excludes mutations for that collection. Conditional writes retain the
/// exact record version observed by the transaction and report a concurrent
/// change as [`Error::Conflict`].
///
/// # Example
///
/// ```no_run
/// use crave::{
///     Db, Options,
///     document::{CreateCollection, Document, DocumentDatabase, Get, InsertOne, Reply, Value},
/// };
///
/// # async fn example() -> Result<(), crave::document::Error> {
/// let storage = Db::open("./documents", Options::default()).await?;
/// let database = DocumentDatabase::open(storage).await?;
/// database
///     .execute(CreateCollection::new("users")?.into())
///     .await?;
///
/// let document = Document::from_fields([
///     ("_id".into(), Value::String("ada".into())),
///     ("name".into(), Value::String("Ada".into())),
/// ])?;
/// database
///     .execute(InsertOne::new("users", document)?.into())
///     .await?;
///
/// let reply = database
///     .execute(Get::new("users", Value::String("ada".into()))?.into())
///     .await?;
/// let Reply::Document(Some(user)) = reply else {
///     panic!("inserted user was not found");
/// };
/// assert_eq!(user.get("name"), Some(&Value::String("Ada".into())));
/// database.close().await?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct DocumentDatabase {
    storage: Db,
    catalog: Catalog,
    builds: Rc<BuildGate>,
}

impl fmt::Debug for DocumentDatabase {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DocumentDatabase")
            .field("name", self.name())
            .finish_non_exhaustive()
    }
}

impl DocumentDatabase {
    /// Opens the default logical document database on `storage`.
    ///
    /// The logical database catalog is created durably on first use and reused
    /// by later opens of the same storage directory.
    pub async fn open(storage: Db) -> Result<Self> {
        Self::open_named(storage, DatabaseName::new(DEFAULT_DATABASE_NAME)?).await
    }

    /// Opens or creates a named logical document database on `storage`.
    ///
    /// # Errors
    ///
    /// Returns storage errors or a conditional conflict when another opener
    /// concurrently creates the same logical database.
    pub async fn open_named(storage: Db, name: DatabaseName) -> Result<Self> {
        let mut transaction = storage.begin(TxnOptions::durable())?;
        let catalog = match Catalog::open_database(&transaction, &name).await {
            Ok(catalog) => catalog,
            Err(Error::NotFound {
                kind: "database", ..
            }) => Catalog::create_database(&mut transaction, name).await?,
            Err(error) => return Err(error),
        };
        transaction.commit().await.map_err(Error::from_commit)?;
        let database = Self {
            storage,
            catalog,
            builds: Rc::new(BuildGate::new()),
        };
        index_build::recover(&database.storage, &database.catalog, &database.builds).await?;
        Ok(database)
    }

    /// Returns the logical database name.
    #[must_use]
    pub const fn name(&self) -> &DatabaseName {
        self.catalog.name()
    }

    /// Creates an idle reusable session with validated resource limits.
    ///
    /// The returned session can execute any number of sequential transactions.
    /// Dropping it rolls back an active transaction.
    #[must_use]
    pub fn session(&self, options: SessionOptions) -> Session {
        Session::new(self.clone(), options)
    }

    /// Executes one validated command.
    ///
    /// A successful reply is returned only after every required durable
    /// transaction commits. Read-only commands commit an empty transaction so
    /// lifecycle errors are handled through the same seam as writes.
    pub async fn execute(&self, command: Command) -> Result<Reply> {
        match command {
            Command::CreateIndex(command) => {
                let collection = command.collection().clone();
                let _guard = self.builds.lock_build(&collection).await;
                let (_, definition) = command.into_parts();
                let metadata =
                    index_build::create(&self.storage, &self.catalog, &collection, definition)
                        .await?;
                Ok(Reply::IndexCreated(metadata))
            }
            Command::DropIndex(command) => {
                let collection = command.collection().clone();
                let _guard = self.builds.lock_build(&collection).await;
                let metadata = index_build::drop_index(
                    &self.storage,
                    &self.catalog,
                    &collection,
                    command.name(),
                )
                .await?;
                Ok(Reply::IndexDropped(metadata))
            }
            command => {
                let collection = mutation_collection(&command).cloned();
                let _guard = if let Some(collection) = collection.as_ref() {
                    Some(self.builds.lock_mutation(collection).await)
                } else {
                    None
                };
                let mut transaction = self.storage.begin(TxnOptions::durable())?;
                let reply = self
                    .dispatch(&mut transaction, command, super::MAX_FIND_LIMIT)
                    .await?;
                transaction.commit().await.map_err(Error::from_commit)?;
                Ok(reply)
            }
        }
    }

    /// Closes the underlying storage handle.
    ///
    /// Closing is idempotent. All clones observe the same closed state.
    pub async fn close(&self) -> Result<()> {
        self.storage.close().await.map_err(Error::from)
    }

    pub(crate) async fn begin_session_transaction(
        &self,
        options: TxnOptions,
    ) -> Result<(Transaction, SessionBuildGuard)> {
        let guard = self.builds.inhibit_builds().await;
        let transaction = self.storage.begin(options)?;
        Ok((transaction, guard))
    }

    pub(crate) async fn dispatch(
        &self,
        transaction: &mut Transaction,
        command: Command,
        default_find_limit: usize,
    ) -> Result<Reply> {
        match command {
            Command::CreateCollection(command) => {
                let (name, validator) = command.into_parts();
                let collection = self
                    .catalog
                    .create_collection(transaction, name, validator)
                    .await?;
                Ok(Reply::CollectionCreated(collection))
            }
            Command::DropCollection(command) => {
                let collection = self
                    .catalog
                    .drop_collection(transaction, command.name())
                    .await?;
                Ok(Reply::CollectionDropped(collection))
            }
            Command::ListCollections => {
                let mut collections = self.catalog.list_collections(transaction).await?;
                collections.sort_by(|left, right| left.name().cmp(right.name()));
                Ok(Reply::Collections(collections))
            }
            Command::ListIndexes(command) => {
                let collection = self
                    .catalog
                    .open_collection(transaction, command.collection())
                    .await?;
                let mut indexes = self.catalog.list_indexes(transaction, &collection).await?;
                indexes.sort_by(|left, right| left.name().cmp(right.name()));
                Ok(Reply::Indexes(indexes))
            }
            Command::InsertOne(command) => Ok(Reply::Inserted(
                insert_one(transaction, &self.catalog, &command).await?,
            )),
            Command::Get(command) => Ok(Reply::Document(
                get(transaction, &self.catalog, &command).await?,
            )),
            Command::ReplaceOne(command) => Ok(Reply::Replaced(
                replace_one(transaction, &self.catalog, &command).await?,
            )),
            Command::UpdateOne(command) => Ok(Reply::Updated(
                update_one(transaction, &self.catalog, &command).await?,
            )),
            Command::DeleteOne(command) => Ok(Reply::Deleted(
                delete_one(transaction, &self.catalog, &command).await?,
            )),
            Command::Find(command) => Ok(Reply::Found(
                super::planner::find_with_default_limit(
                    transaction,
                    &self.catalog,
                    &command,
                    false,
                    default_find_limit,
                )
                .await?,
            )),
            Command::CreateIndex(_) | Command::DropIndex(_) => Err(Error::InvalidCommand {
                reason: "offline index command reached transactional dispatch".into(),
            }),
        }
    }
}

fn mutation_collection(command: &Command) -> Option<&CollectionName> {
    match command {
        Command::DropCollection(command) => Some(command.name()),
        Command::InsertOne(command) => Some(command.collection()),
        Command::ReplaceOne(command) => Some(command.collection()),
        Command::UpdateOne(command) => Some(command.collection()),
        Command::DeleteOne(command) => Some(command.collection()),
        Command::CreateCollection(_)
        | Command::ListCollections
        | Command::CreateIndex(_)
        | Command::DropIndex(_)
        | Command::ListIndexes(_)
        | Command::Get(_)
        | Command::Find(_) => None,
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
        document::{CreateCollection, DropCollection},
    };

    static TEST_ID: AtomicU64 = AtomicU64::new(0);

    fn test_dir(name: &str) -> PathBuf {
        let id = TEST_ID.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "crave_document_database_{}_{}_{}",
            std::process::id(),
            id,
            name,
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    #[compio::test]
    async fn dispatches_catalog_commands_and_close_is_idempotent() {
        let dir = test_dir("catalog_dispatch");
        let storage = Db::open(&dir, Options::default()).await.unwrap();
        let database = DocumentDatabase::open(storage).await.unwrap();

        let created = database
            .execute(CreateCollection::new("events").unwrap().into())
            .await
            .unwrap();
        assert!(matches!(created, Reply::CollectionCreated(_)));

        let listed = database.execute(Command::ListCollections).await.unwrap();
        let Reply::Collections(collections) = listed else {
            panic!("wrong reply variant");
        };
        assert_eq!(collections.len(), 1);
        assert_eq!(collections[0].name().as_str(), "events");

        let dropped = database
            .execute(DropCollection::new("events").unwrap().into())
            .await
            .unwrap();
        assert!(matches!(dropped, Reply::CollectionDropped(_)));

        database.close().await.unwrap();
        database.close().await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }
}
