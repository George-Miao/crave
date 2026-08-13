//! Snapshot transactions with conditional atomic commits.

use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    fmt,
    future::poll_fn,
    task::{Poll, Waker},
};

use snafu::Snafu;

use crate::{
    db::{Db, Error, WriteBatch},
    snapshot::Snapshot,
    types::SequenceNumber,
};

/// Options that control a transaction commit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TxnOptions {
    sync: bool,
}

impl TxnOptions {
    /// Creates options that require the commit WAL record to be synchronized.
    pub const fn durable() -> Self {
        Self { sync: true }
    }

    /// Creates options that explicitly permit an unsynchronized acknowledgment.
    ///
    /// An unsynchronized commit is visible to this process after it succeeds,
    /// but it is not guaranteed to survive a power loss.
    pub const fn unsynced() -> Self {
        Self { sync: false }
    }

    /// Returns whether the commit requires durable acknowledgment.
    pub const fn is_durable(self) -> bool {
        self.sync
    }
}

impl Default for TxnOptions {
    fn default() -> Self {
        Self::durable()
    }
}

/// An opaque version of a stored record.
///
/// Versions can be compared and supplied to [`ExpectedVersion::Exact`], but the
/// underlying storage sequence is intentionally not exposed.
#[derive(Clone, Copy, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct RecordVersion(SequenceNumber);

impl RecordVersion {
    pub(crate) const fn from_sequence(sequence: SequenceNumber) -> Self {
        Self(sequence)
    }
}

impl fmt::Debug for RecordVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("RecordVersion").field(&"opaque").finish()
    }
}

/// A value read from a transaction snapshot.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Record {
    value: Vec<u8>,
    version: Option<RecordVersion>,
}

impl Record {
    pub(crate) fn persisted(value: Vec<u8>, version: RecordVersion) -> Self {
        Self {
            value,
            version: Some(version),
        }
    }

    fn staged(value: Vec<u8>) -> Self {
        Self {
            value,
            version: None,
        }
    }

    /// Returns the record bytes.
    pub fn value(&self) -> &[u8] {
        &self.value
    }

    /// Consumes the record and returns its bytes.
    pub fn into_value(self) -> Vec<u8> {
        self.value
    }

    /// Returns the persisted version, or `None` for a staged value.
    pub const fn version(&self) -> Option<RecordVersion> {
        self.version
    }
}

/// One key and record returned by a transaction range read.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecordEntry {
    key: Vec<u8>,
    record: Record,
}

impl RecordEntry {
    fn new(key: Vec<u8>, record: Record) -> Self {
        Self { key, record }
    }

    /// Returns the entry key.
    pub fn key(&self) -> &[u8] {
        &self.key
    }

    /// Returns the entry record.
    pub const fn record(&self) -> &Record {
        &self.record
    }

    /// Consumes the entry and returns its key and record.
    pub fn into_parts(self) -> (Vec<u8>, Record) {
        (self.key, self.record)
    }
}

/// A condition checked against the latest record during commit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExpectedVersion {
    /// Accept the current record regardless of whether it exists or changed.
    Any,
    /// Require that no live record exists for the key.
    Missing,
    /// Require that the live record has exactly this version.
    Exact(RecordVersion),
}

/// The durability level acknowledged for a successful commit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Commit {
    /// The full write batch was synchronized to the WAL before acknowledgment.
    Durable,
    /// The full write batch was appended but was explicitly not synchronized.
    Unsynced,
}

/// An error returned while committing a transaction.
#[derive(Debug, Snafu)]
pub enum CommitError {
    /// A staged condition no longer matches the latest stored record.
    #[snafu(display("transaction conflict for key {key:?}: expected {expected:?}"))]
    Conflict {
        /// The key whose condition failed.
        key: Vec<u8>,
        /// The condition that did not match.
        expected: ExpectedVersion,
    },

    /// The storage engine failed before it could acknowledge the commit.
    #[snafu(display("transaction storage error: {source}"))]
    Storage {
        /// The underlying storage error.
        source: Error,
    },
}

impl CommitError {
    /// Returns whether retrying the transaction from a new snapshot can
    /// succeed.
    pub const fn is_retryable(&self) -> bool {
        matches!(self, Self::Conflict { .. })
    }
}

impl From<Error> for CommitError {
    fn from(source: Error) -> Self {
        Self::Storage { source }
    }
}

#[derive(Clone, Debug)]
enum StagedWrite {
    Put {
        value: Vec<u8>,
        expected: ExpectedVersion,
    },
    Delete {
        expected: ExpectedVersion,
    },
}

impl StagedWrite {
    const fn expected(&self) -> ExpectedVersion {
        match self {
            Self::Put { expected, .. } | Self::Delete { expected } => *expected,
        }
    }

    fn staged_bytes(&self, key_bytes: usize) -> usize {
        let value_bytes = match self {
            Self::Put { value, .. } => value.len(),
            Self::Delete { .. } => 0,
        };
        key_bytes.saturating_add(value_bytes)
    }
}

/// A transaction that owns one pinned snapshot and a staged write set.
///
/// Reads are repeatable at the transaction snapshot and observe staged puts and
/// deletes. Dropping a transaction without calling [`commit`](Self::commit)
/// discards all staged writes.
pub struct Transaction {
    db: Db,
    snapshot: Snapshot,
    options: TxnOptions,
    writes: BTreeMap<Vec<u8>, StagedWrite>,
}

impl fmt::Debug for Transaction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Transaction")
            .field("options", &self.options)
            .field("staged_writes", &self.writes.len())
            .finish_non_exhaustive()
    }
}

impl Transaction {
    pub(crate) fn new(db: Db, snapshot: Snapshot, options: TxnOptions) -> Self {
        Self {
            db,
            snapshot,
            options,
            writes: BTreeMap::new(),
        }
    }

    /// Reads a key from the staged write set or the pinned snapshot.
    ///
    /// A record read from storage carries a version suitable for
    /// [`ExpectedVersion::Exact`]. A staged put has no persisted version.
    ///
    /// # Errors
    ///
    /// Returns [`Error`] when a snapshot SSTable cannot be read.
    pub async fn get(&self, key: &[u8]) -> Result<Option<Record>, Error> {
        self.db.ensure_open()?;
        if let Some(write) = self.writes.get(key) {
            return Ok(match write {
                StagedWrite::Put { value, .. } => Some(Record::staged(value.clone())),
                StagedWrite::Delete { .. } => None,
            });
        }

        self.db
            .record_at(
                key,
                self.snapshot.sequence(),
                self.snapshot.version(),
                self.snapshot.memtable(),
                self.snapshot.imm_memtable(),
            )
            .await
    }

    /// Reads the key range `[start, end)` from the pinned snapshot.
    ///
    /// Staged puts, replacements, and deletes are merged into the result, which
    /// is ordered by ascending key and contains each key at most once.
    ///
    /// # Errors
    ///
    /// Returns [`Error`] when a snapshot SSTable cannot be read.
    pub async fn range(&self, start: &[u8], end: &[u8]) -> Result<Vec<RecordEntry>, Error> {
        self.range_limited(start, end, None, usize::MAX).await
    }

    /// Reads at most `limit` keys from `[start, end)` after an optional cursor.
    ///
    /// `after` is exclusive. Snapshot records and staged writes are merged
    /// before the limit is applied, so staged deletes do not consume the limit
    /// and staged puts retain read-your-writes ordering. A zero limit returns
    /// an empty result without opening a storage cursor.
    ///
    /// # Errors
    ///
    /// Returns [`Error`] when the database is closed or poisoned, a range bound
    /// is invalid, the live-cursor limit is exhausted, or a snapshot SSTable
    /// cannot be read.
    pub async fn range_limited(
        &self,
        start: &[u8],
        end: &[u8],
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<RecordEntry>, Error> {
        self.db.ensure_open()?;
        if limit == 0 || start >= end || after.is_some_and(|after| after >= end) {
            return Ok(Vec::new());
        }

        let scan_start = after.filter(|after| *after > start).unwrap_or(start);
        let mut snapshot = self.snapshot.range(scan_start, end).await?;
        let mut snapshot_key = None;
        let mut snapshot_done = false;
        let mut staged = self
            .writes
            .range(scan_start.to_vec()..end.to_vec())
            .peekable();
        let mut records = Vec::new();

        while records.len() < limit {
            if snapshot_key.is_none() && !snapshot_done {
                if snapshot.next().await? {
                    snapshot_key = Some(snapshot.key().to_vec());
                } else {
                    snapshot_done = true;
                }
            }

            let staged_entry = staged
                .peek()
                .map(|(key, write)| ((*key).clone(), (*write).clone()));
            let (key, write, consume_snapshot, consume_staged) =
                match (snapshot_key.as_deref(), staged_entry.as_ref()) {
                    (Some(snapshot_key), Some((staged_key, _)))
                        if snapshot_key < staged_key.as_slice() =>
                    {
                        (snapshot_key.to_vec(), None, true, false)
                    }
                    (Some(snapshot_key), Some((staged_key, write)))
                        if snapshot_key == staged_key.as_slice() =>
                    {
                        (snapshot_key.to_vec(), Some(write.clone()), true, true)
                    }
                    (_, Some((staged_key, write))) => {
                        (staged_key.clone(), Some(write.clone()), false, true)
                    }
                    (Some(snapshot_key), None) => (snapshot_key.to_vec(), None, true, false),
                    (None, None) => break,
                };

            if consume_snapshot {
                snapshot_key = None;
            }
            if consume_staged {
                staged.next();
            }
            if after.is_some_and(|after| key.as_slice() <= after) {
                continue;
            }

            match write {
                Some(StagedWrite::Put { value, .. }) => {
                    records.push(RecordEntry::new(key, Record::staged(value)));
                }
                Some(StagedWrite::Delete { .. }) => {}
                None => {
                    if let Some(record) = self
                        .db
                        .record_at(
                            &key,
                            self.snapshot.sequence(),
                            self.snapshot.version(),
                            self.snapshot.memtable(),
                            self.snapshot.imm_memtable(),
                        )
                        .await?
                    {
                        records.push(RecordEntry::new(key, record));
                    }
                }
            }
        }

        Ok(records)
    }

    /// Stages a put whose condition is checked atomically during commit.
    ///
    /// Staging the same key again replaces its earlier staged operation.
    pub fn put(
        &mut self,
        key: impl Into<Vec<u8>>,
        value: impl Into<Vec<u8>>,
        expected: ExpectedVersion,
    ) {
        self.writes.insert(
            key.into(),
            StagedWrite::Put {
                value: value.into(),
                expected,
            },
        );
    }

    /// Stages a delete whose condition is checked atomically during commit.
    ///
    /// Staging the same key again replaces its earlier staged operation.
    pub fn delete(&mut self, key: impl Into<Vec<u8>>, expected: ExpectedVersion) {
        self.writes
            .insert(key.into(), StagedWrite::Delete { expected });
    }

    /// Stages a put while retaining the first condition staged for `key`.
    ///
    /// This is used by higher-level transactional state machines that can
    /// replace the same logical record more than once before commit. The last
    /// value wins, but commit still validates the condition under which the
    /// record first entered the write set.
    pub(crate) fn put_preserving_expected(
        &mut self,
        key: impl Into<Vec<u8>>,
        value: impl Into<Vec<u8>>,
        expected: ExpectedVersion,
    ) {
        let key = key.into();
        let expected = self
            .writes
            .get(&key)
            .map_or(expected, StagedWrite::expected);
        self.writes.insert(
            key,
            StagedWrite::Put {
                value: value.into(),
                expected,
            },
        );
    }

    /// Stages a delete while retaining the first condition staged for `key`.
    ///
    /// The last operation wins, but commit still validates the condition under
    /// which the record first entered the write set.
    pub(crate) fn delete_preserving_expected(
        &mut self,
        key: impl Into<Vec<u8>>,
        expected: ExpectedVersion,
    ) {
        let key = key.into();
        let expected = self
            .writes
            .get(&key)
            .map_or(expected, StagedWrite::expected);
        self.writes.insert(key, StagedWrite::Delete { expected });
    }

    /// Validates every staged condition and publishes one atomic write batch.
    ///
    /// Validation and publication share the database commit lock. If any
    /// condition conflicts, no part of the write set is appended or published.
    ///
    /// # Errors
    ///
    /// Returns [`CommitError::Conflict`] when an expectation does not match.
    /// Storage and lifecycle failures are returned as [`CommitError::Storage`].
    pub async fn commit(self) -> Result<Commit, CommitError> {
        self.db.ensure_open()?;
        if self.writes.is_empty() {
            return Ok(if self.options.is_durable() {
                Commit::Durable
            } else {
                Commit::Unsynced
            });
        }

        let staged_bytes = self.writes.iter().fold(0usize, |total, (key, write)| {
            total.saturating_add(write.staged_bytes(key.len()))
        });
        self.db.validate_transaction_staged_bytes(staged_bytes)?;

        let _guard = self.db.lock_commit().await;
        self.db.ensure_open()?;
        let latest_sequence = self.db.latest_sequence();
        let latest_version = self.db.current_version();
        let (latest_memtable, latest_imm_memtable) = self.db.current_memtables();

        for (key, write) in &self.writes {
            let current = self
                .db
                .record_at(
                    key,
                    latest_sequence,
                    &latest_version,
                    &latest_memtable,
                    latest_imm_memtable.as_deref(),
                )
                .await?;
            let expected = write.expected();
            let matches = match expected {
                ExpectedVersion::Any => true,
                ExpectedVersion::Missing => current.is_none(),
                ExpectedVersion::Exact(version) => {
                    current.as_ref().and_then(Record::version) == Some(version)
                }
            };

            if !matches {
                return Err(CommitError::Conflict {
                    key: key.clone(),
                    expected,
                });
            }
        }

        let mut batch = WriteBatch::new();
        for (key, write) in self.writes {
            match write {
                StagedWrite::Put { value, .. } => batch.put(key, value),
                StagedWrite::Delete { .. } => batch.delete(key),
            }
        }

        self.db
            .write_locked(batch, self.options.is_durable())
            .await?;

        Ok(if self.options.is_durable() {
            Commit::Durable
        } else {
            Commit::Unsynced
        })
    }
}

/// A cooperative single-thread commit gate.
///
/// Every database clone shares one gate, so validation, sequence allocation,
/// WAL extraction, and memtable publication cannot interleave across writers.
pub(crate) struct CommitGate {
    locked: Cell<bool>,
    waiters: RefCell<Vec<Waker>>,
}

impl CommitGate {
    pub(crate) fn new() -> Self {
        Self {
            locked: Cell::new(false),
            waiters: RefCell::new(Vec::new()),
        }
    }

    pub(crate) async fn lock(&self) -> CommitGuard<'_> {
        poll_fn(|cx| {
            if !self.locked.replace(true) {
                return Poll::Ready(());
            }

            self.locked.set(true);
            let mut waiters = self.waiters.borrow_mut();
            if !waiters.iter().any(|waker| waker.will_wake(cx.waker())) {
                waiters.push(cx.waker().clone());
            }
            Poll::Pending
        })
        .await;

        CommitGuard { gate: self }
    }
}

impl fmt::Debug for CommitGate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CommitGate")
            .field("locked", &self.locked.get())
            .field("waiters", &self.waiters.borrow().len())
            .finish()
    }
}

pub(crate) struct CommitGuard<'a> {
    gate: &'a CommitGate,
}

impl Drop for CommitGuard<'_> {
    fn drop(&mut self) {
        self.gate.locked.set(false);
        let waiters = self.gate.waiters.take();
        for waker in waiters {
            waker.wake();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        path::PathBuf,
        sync::atomic::{AtomicU64, Ordering},
    };

    use super::*;
    use crate::Options;

    static TEST_ID: AtomicU64 = AtomicU64::new(0);

    fn test_dir(name: &str) -> PathBuf {
        let id = TEST_ID.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "crave_transaction_{}_{}_{}",
            std::process::id(),
            id,
            name,
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    #[compio::test]
    async fn limited_range_merges_staged_writes_before_resuming() {
        let dir = test_dir("limited_range");
        let db = Db::open(&dir, Options::default()).await.unwrap();
        let mut seed = db.begin(TxnOptions::durable()).unwrap();
        for key in [b"a", b"b", b"c", b"d"] {
            seed.put(key.to_vec(), key.to_vec(), ExpectedVersion::Missing);
        }
        seed.commit().await.unwrap();

        let mut transaction = db.begin(TxnOptions::durable()).unwrap();
        transaction.delete(b"b".to_vec(), ExpectedVersion::Any);
        transaction.put(b"bb".to_vec(), b"staged".to_vec(), ExpectedVersion::Missing);
        transaction.put(b"c".to_vec(), b"changed".to_vec(), ExpectedVersion::Any);
        transaction.put(b"e".to_vec(), b"outside".to_vec(), ExpectedVersion::Missing);

        let first = transaction
            .range_limited(b"a", b"e", None, 2)
            .await
            .unwrap();
        assert_eq!(
            first.iter().map(RecordEntry::key).collect::<Vec<_>>(),
            [b"a".as_slice(), b"bb".as_slice()]
        );
        assert!(first[0].record().version().is_some());
        assert_eq!(first[1].record().version(), None);

        let second = transaction
            .range_limited(b"a", b"e", Some(first[1].key()), 2)
            .await
            .unwrap();
        assert_eq!(
            second.iter().map(RecordEntry::key).collect::<Vec<_>>(),
            [b"c".as_slice(), b"d".as_slice()]
        );
        assert_eq!(second[0].record().value(), b"changed");
        assert_eq!(second[0].record().version(), None);
        assert!(second[1].record().version().is_some());

        drop(transaction);
        db.close().await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[compio::test]
    async fn limited_range_honors_zero_limit_and_exclusive_cursor_boundaries() {
        let dir = test_dir("limited_boundaries");
        let db = Db::open(&dir, Options::default()).await.unwrap();
        let mut transaction = db.begin(TxnOptions::durable()).unwrap();
        transaction.put(b"a".to_vec(), b"one".to_vec(), ExpectedVersion::Missing);
        transaction.put(b"aa".to_vec(), b"two".to_vec(), ExpectedVersion::Missing);

        assert!(
            transaction
                .range_limited(b"a", b"b", None, 0)
                .await
                .unwrap()
                .is_empty()
        );
        let resumed = transaction
            .range_limited(b"a", b"b", Some(b"a"), 1)
            .await
            .unwrap();
        assert_eq!(resumed.len(), 1);
        assert_eq!(resumed[0].key(), b"aa");
        assert!(
            transaction
                .range_limited(b"a", b"b", Some(b"b"), 1)
                .await
                .unwrap()
                .is_empty()
        );

        drop(transaction);
        db.close().await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[compio::test]
    async fn preserved_staging_keeps_the_first_commit_condition() {
        let dir = test_dir("preserved_expected");
        let db = Db::open(&dir, Options::default()).await.unwrap();
        db.put(b"put_put", b"persisted").await.unwrap();
        db.put(b"put_delete", b"persisted").await.unwrap();
        db.put(b"delete_put", b"first").await.unwrap();

        let mut put_put = db.begin(TxnOptions::durable()).unwrap();
        put_put.put_preserving_expected(b"put_put", b"staged", ExpectedVersion::Missing);
        put_put.put_preserving_expected(b"put_put", b"replacement", ExpectedVersion::Any);
        assert!(matches!(
            put_put.commit().await,
            Err(CommitError::Conflict {
                expected: ExpectedVersion::Missing,
                ..
            })
        ));

        let mut put_delete = db.begin(TxnOptions::durable()).unwrap();
        put_delete.put_preserving_expected(b"put_delete", b"staged", ExpectedVersion::Missing);
        put_delete.delete_preserving_expected(b"put_delete", ExpectedVersion::Any);
        assert!(matches!(
            put_delete.commit().await,
            Err(CommitError::Conflict {
                expected: ExpectedVersion::Missing,
                ..
            })
        ));

        let mut delete_put = db.begin(TxnOptions::durable()).unwrap();
        let version = delete_put
            .get(b"delete_put")
            .await
            .unwrap()
            .unwrap()
            .version()
            .unwrap();
        db.put(b"delete_put", b"winner").await.unwrap();
        delete_put.delete_preserving_expected(b"delete_put", ExpectedVersion::Exact(version));
        delete_put.put_preserving_expected(b"delete_put", b"replacement", ExpectedVersion::Missing);
        assert!(matches!(
            delete_put.commit().await,
            Err(CommitError::Conflict {
                expected: ExpectedVersion::Exact(_),
                ..
            })
        ));

        assert_eq!(
            db.get(b"put_put").await.unwrap().as_deref(),
            Some(b"persisted".as_slice()),
        );
        assert_eq!(
            db.get(b"put_delete").await.unwrap().as_deref(),
            Some(b"persisted".as_slice()),
        );
        assert_eq!(
            db.get(b"delete_put").await.unwrap().as_deref(),
            Some(b"winner".as_slice()),
        );

        db.close().await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }
}
