//! Core database engine.
//!
//! This module implements the main [`Db`] type that integrates the memtable,
//! WAL, SSTable, and manifest components into a complete LSM-tree key-value
//! store.

use std::{
    cell::{Cell, RefCell},
    collections::HashSet,
    io::{Read, Write},
    num::NonZeroUsize,
    path::{Path, PathBuf},
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use compio::dispatcher::Dispatcher;
use snafu::Snafu;

use crate::{
    compaction::DeferredSstDeletion,
    error::{Lifecycle, Limit, Poison},
    iter::AsyncKvIterator,
    manifest::{ManifestError, ManifestReader, ManifestWriter, StoreLock, Version, VersionEdit},
    memtable::MemTable,
    sstable::{SsTableError, SsTableMeta, SsTableWriter},
    table_cache::TableCache,
    transaction::{Record, RecordVersion, Transaction, TxnOptions},
    types::{InternalKey, LookupResult, Options, SequenceNumber, ValueType},
    wal::{WalEntry, WalError, WalReader, WalWriter},
};

const FORMAT_FILE: &str = "FORMAT";
const FORMAT_MAGIC: &[u8; 4] = b"CRAV";
const FORMAT_VERSION: u32 = 1;

/// Top-level database errors.
#[derive(Debug, Snafu)]
pub enum Error {
    /// An I/O error occurred.
    #[snafu(display("I/O error: {source}"))]
    Io {
        /// The underlying I/O error.
        source: std::io::Error,
    },

    /// Data corruption detected.
    #[snafu(display("corruption: {message}"))]
    Corruption {
        /// Description of the corruption.
        message: String,
    },

    /// Invalid argument.
    #[snafu(display("invalid argument: {message}"))]
    InvalidArgument {
        /// Description of the invalid argument.
        message: String,
    },

    /// An input size exceeds its configured limit.
    #[snafu(display("{resource} has size {actual}, configured limit is {limit}"))]
    InvalidSize {
        /// The resource whose byte size is invalid.
        resource: Limit,
        /// The supplied size.
        actual: usize,
        /// The configured maximum size.
        limit: usize,
    },

    /// A counted resource exceeds its configured limit.
    #[snafu(display("{resource} count is {actual}, configured limit is {limit}"))]
    ResourceExhausted {
        /// The resource whose count was exhausted.
        resource: Limit,
        /// The requested count.
        actual: usize,
        /// The configured maximum count.
        limit: usize,
    },

    /// The sequence-number space cannot hold a write batch.
    #[snafu(display(
        "sequence space exhausted: last sequence {last}, requested {requested}, maximum {max}"
    ))]
    SequenceExhausted {
        /// The most recently assigned sequence.
        last: u64,
        /// The number of new sequences requested.
        requested: usize,
        /// The largest supported sequence.
        max: u64,
    },

    /// The database uses a newer or otherwise unsupported persisted format.
    #[snafu(display(
        "unsupported database format version {found}; maximum supported version is {max_supported}"
    ))]
    UnsupportedFormatVersion {
        /// The version found in the database.
        found: u32,
        /// The newest version understood by this build.
        max_supported: u32,
    },

    /// Another process or handle owns this database directory.
    #[snafu(display("database is already open: {}", path.display()))]
    AlreadyOpen {
        /// Database directory that is already owned.
        path: PathBuf,
    },

    /// The database is closing or closed.
    #[snafu(display("database is closed"))]
    Closed,

    /// An earlier I/O failure made further database access unsafe.
    #[snafu(display("database is poisoned after I/O failure: {message}"))]
    Poisoned {
        /// The first I/O failure observed by the database.
        message: String,
    },
}

impl From<WalError> for Error {
    fn from(e: WalError) -> Self {
        match e {
            WalError::Io { source } => Error::Io { source },
            WalError::ChecksumMismatch {
                offset,
                expected,
                actual,
            } => Error::Corruption {
                message: format!(
                    "WAL checksum mismatch at offset {offset}: expected {expected:#010x}, got \
                     {actual:#010x}"
                ),
            },
            WalError::Corruption { message } => Error::Corruption {
                message: format!("WAL: {message}"),
            },
            WalError::InvalidSize {
                resource,
                actual,
                limit,
            } => Error::InvalidSize {
                resource,
                actual,
                limit,
            },
            WalError::ResourceExhausted {
                resource,
                actual,
                limit,
            } => Error::ResourceExhausted {
                resource,
                actual,
                limit,
            },
            WalError::Poisoned => Error::Poisoned {
                message: "WAL writer is poisoned after an earlier I/O failure".to_string(),
            },
        }
    }
}

impl From<SsTableError> for Error {
    fn from(e: SsTableError) -> Self {
        match e {
            SsTableError::Io { source } => Error::Io { source },
            other => Error::Corruption {
                message: other.to_string(),
            },
        }
    }
}

impl From<ManifestError> for Error {
    fn from(e: ManifestError) -> Self {
        match e {
            ManifestError::Io { source } => Error::Io { source },
            ManifestError::AlreadyOpen { path } => Error::AlreadyOpen { path },
            ManifestError::Poisoned => Error::Poisoned {
                message: "manifest writer is poisoned after an earlier I/O failure".to_string(),
            },
            other => Error::Corruption {
                message: other.to_string(),
            },
        }
    }
}

/// A batch of write operations applied atomically.
#[derive(Debug, Clone, Default)]
pub struct WriteBatch {
    entries: Vec<BatchEntry>,
}

/// A single operation within a [`WriteBatch`].
#[derive(Debug, Clone)]
enum BatchEntry {
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
}

impl WriteBatch {
    /// Create a new, empty write batch.
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a put (insert/update) operation to the batch.
    pub fn put(&mut self, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) {
        self.entries.push(BatchEntry::Put {
            key: key.into(),
            value: value.into(),
        });
    }

    /// Add a delete operation to the batch.
    pub fn delete(&mut self, key: impl Into<Vec<u8>>) {
        self.entries.push(BatchEntry::Delete { key: key.into() });
    }

    /// Returns the number of operations in the batch.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns `true` if the batch contains no operations.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Clear all operations from the batch.
    pub fn clear(&mut self) {
        self.entries.clear();
    }
}

/// The main database handle. Cheaply cloneable (shared via `Rc`).
///
/// All public methods take `&self` and use interior mutability. This is safe
/// because CraveDB runs on a single-threaded compio runtime (`Rc` + `RefCell`
/// instead of `Arc` + `Mutex`).
#[derive(Clone)]
pub struct Db {
    inner: Rc<DbInner>,
    commit_gate: Rc<crate::transaction::CommitGate>,
}

impl std::fmt::Debug for Db {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Db").finish_non_exhaustive()
    }
}

pub(crate) struct DbInner {
    /// Database directory path.
    path: PathBuf,
    /// Lifecycle state shared by every clone of this handle.
    lifecycle: RefCell<Lifecycle>,
    /// Configuration.
    pub(crate) options: Options,
    /// Active memtable, reference-counted so scans can pin its contents.
    pub(crate) memtable: RefCell<Rc<MemTable>>,
    /// Immutable memtable being flushed (if any), also pinnable by scans.
    pub(crate) imm_memtable: RefCell<Option<Rc<MemTable>>>,
    /// Current version (SSTable layout).
    pub(crate) version: RefCell<Rc<Version>>,
    /// Installed versions and SSTables awaiting safe reclamation.
    pub(crate) obsolete_ssts: RefCell<DeferredSstDeletion>,
    /// Active WAL writer. Wrapped in `Option` so it can be temporarily taken
    /// out of the `RefCell` across await points without holding a borrow guard.
    wal: RefCell<Option<WalWriter>>,
    /// Manifest writer. Same `Option` pattern as WAL.
    manifest: RefCell<Option<ManifestWriter>>,
    /// LRU cache of open SSTable readers, bounded by `options.max_open_files`.
    pub(crate) table_cache: TableCache,
    /// Monotonically increasing sequence number counter.
    pub(crate) last_sequence: Cell<u64>,
    /// Next file number.
    next_file_number: Cell<u64>,
    /// Snapshot registry tracking live point-in-time snapshots.
    pub(crate) snapshots: crate::snapshot::SnapshotRegistry,
    /// Number of currently live scan cursors.
    pub(crate) live_cursors: Cell<usize>,
    /// Dispatcher for running compaction on worker threads.
    dispatcher: RefCell<Option<Dispatcher>>,
    /// Shared cancellation flag for graceful compaction shutdown.
    compaction_cancelled: Arc<AtomicBool>,
    /// Exclusive operating-system ownership of the database directory.
    lock: RefCell<Option<StoreLock>>,
}

impl DbInner {
    /// Reclaim obsolete SSTables that have no live version or iterator pin.
    pub(crate) fn reclaim_obsolete_ssts(&self) -> Result<usize, Error> {
        self.obsolete_ssts
            .borrow_mut()
            .reclaim(&self.table_cache)
            .map_err(|source| Error::Io { source })
    }

    /// Reject access unless the database is fully open.
    pub(crate) fn ensure_open(&self) -> Result<(), Error> {
        match &*self.lifecycle.borrow() {
            Lifecycle::Open => Ok(()),
            Lifecycle::Closing | Lifecycle::Closed => Err(Error::Closed),
            Lifecycle::Poisoned(poison) => Err(Error::Poisoned {
                message: poison.message().to_string(),
            }),
        }
    }

    /// Preserve the first I/O error that makes further access unsafe.
    pub(crate) fn record_failure(&self, error: &Error) {
        if !matches!(error, Error::Io { .. }) {
            return;
        }

        let mut lifecycle = self.lifecycle.borrow_mut();
        if matches!(&*lifecycle, Lifecycle::Open | Lifecycle::Closing) {
            *lifecycle = Lifecycle::Poisoned(Poison::new(error.to_string()));
        }
    }

    /// Return a typed terminal error when an owned writer is unavailable.
    fn unavailable(&self, component: &str) -> Error {
        let poison = Poison::new(format!("{component} is unavailable"));
        let error = Error::Poisoned {
            message: poison.message().to_string(),
        };
        let mut lifecycle = self.lifecycle.borrow_mut();
        if matches!(&*lifecycle, Lifecycle::Open | Lifecycle::Closing) {
            *lifecycle = Lifecycle::Poisoned(poison);
        }
        error
    }

    fn take_wal(&self) -> Result<WalWriter, Error> {
        self.wal
            .borrow_mut()
            .take()
            .ok_or_else(|| self.unavailable("WAL writer"))
    }

    fn take_manifest(&self) -> Result<ManifestWriter, Error> {
        self.manifest
            .borrow_mut()
            .take()
            .ok_or_else(|| self.unavailable("manifest writer"))
    }
}

impl Db {
    /// Reject access unless the database is fully open.
    pub(crate) fn ensure_open(&self) -> Result<(), Error> {
        self.inner.ensure_open()
    }

    /// Acquire the cooperative gate shared by every writer and close.
    pub(crate) async fn lock_commit(&self) -> crate::transaction::CommitGuard<'_> {
        self.commit_gate.lock().await
    }

    /// Record an I/O failure before returning it to the caller.
    fn finish<T>(&self, result: Result<T, Error>) -> Result<T, Error> {
        if let Err(error) = &result {
            self.inner.record_failure(error);
        }
        result
    }

    /// Open or create a database at the given path.
    ///
    /// If the directory does not exist, it is created. If a `MANIFEST` file
    /// exists, the database is recovered from it (replaying any WAL files).
    /// Otherwise a fresh database is initialized.
    ///
    /// # Errors
    ///
    /// Returns [`Error`] on I/O failure or data corruption during recovery.
    pub async fn open(path: impl AsRef<Path>, options: Options) -> Result<Self, Error> {
        validate_options(&options)?;

        let path = path.as_ref().to_path_buf();
        let parents_to_sync = missing_directory_parents(&path);
        std::fs::create_dir_all(&path).map_err(|source| Error::Io { source })?;
        for parent in parents_to_sync {
            crate::io::sync_dir(parent)
                .await
                .map_err(|source| Error::Io { source })?;
        }
        let lock = StoreLock::acquire(&path)?;
        ensure_format_version(&path)?;
        crate::io::sync_dir(&path)
            .await
            .map_err(|source| Error::Io { source })?;

        let manifest_path = path.join("MANIFEST");
        if manifest_path.exists() {
            Self::recover(path, options, lock).await
        } else {
            Self::create_fresh(path, options, lock).await
        }
    }

    /// Get the value for a key. Returns `Ok(None)` if not found or deleted.
    ///
    /// The read path searches: active memtable → immutable memtable → SSTables
    /// (L0 newest-first, then L1+ via key-range binary search).
    ///
    /// # Errors
    ///
    /// Returns [`Error`] on I/O failure when reading SSTables.
    pub async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        self.ensure_open()?;
        self.validate_key(key)?;
        let seq = SequenceNumber::new(self.inner.last_sequence.get());
        let lookup_key = InternalKey::lookup_key(key.to_vec(), seq);

        // 1. Search active memtable.
        let result = self.inner.memtable.borrow().get(key, seq);
        match result {
            LookupResult::Found(v) => return Ok(Some(v)),
            LookupResult::Deleted => return Ok(None),
            LookupResult::NotFound => {}
        }

        // 2. Search immutable memtable (if any).
        let imm_result = {
            let imm = self.inner.imm_memtable.borrow();
            imm.as_ref().map(|m| m.get(key, seq))
        };
        if let Some(result) = imm_result {
            match result {
                LookupResult::Found(v) => return Ok(Some(v)),
                LookupResult::Deleted => return Ok(None),
                LookupResult::NotFound => {}
            }
        }

        // 3. Search SSTables via version.
        let version = self.inner.version.borrow().clone();
        let result = self.search_sstables(&version, &lookup_key).await;
        self.finish(result)
    }

    /// Insert or update a key-value pair.
    ///
    /// # Errors
    ///
    /// Returns [`Error`] on WAL write failure or flush failure.
    pub async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), Error> {
        self.ensure_open()?;
        self.validate_key(key)?;
        self.validate_value(value)?;

        let mut batch = WriteBatch::new();
        batch.put(key.to_vec(), value.to_vec());
        self.write(batch).await
    }

    /// Delete a key (writes a tombstone).
    ///
    /// Subsequent reads will return `Ok(None)` until a new value is written.
    ///
    /// # Errors
    ///
    /// Returns [`Error`] on WAL write failure or flush failure.
    pub async fn delete(&self, key: &[u8]) -> Result<(), Error> {
        self.ensure_open()?;
        self.validate_key(key)?;

        let mut batch = WriteBatch::new();
        batch.delete(key.to_vec());
        self.write(batch).await
    }

    /// Apply a batch of writes atomically.
    ///
    /// All entries in the batch are assigned consecutive sequence numbers and
    /// written to the WAL before being applied to the memtable. If the
    /// memtable exceeds its size threshold after the write, a flush is
    /// triggered.
    ///
    /// # Errors
    ///
    /// Returns [`Error`] on WAL write failure, flush failure, or if writes are
    /// stalled due to excessive L0 file count.
    pub async fn write(&self, batch: WriteBatch) -> Result<(), Error> {
        self.ensure_open()?;
        if batch.is_empty() {
            return Ok(());
        }

        let _guard = self.lock_commit().await;
        self.ensure_open()?;
        self.write_locked(batch, self.inner.options.sync_writes)
            .await
    }

    /// Publish a batch while the caller holds the database commit gate.
    pub(crate) async fn write_locked(&self, batch: WriteBatch, sync: bool) -> Result<(), Error> {
        self.ensure_open()?;
        if batch.is_empty() {
            return Ok(());
        }

        let (base_seq, last_seq) = self.validate_batch(&batch)?;

        // Check write stall condition before accepting the write.
        if self.should_stall() {
            return Err(Error::Corruption {
                message: "write stall: too many L0 files".to_string(),
            });
        }

        let base_sequence = SequenceNumber::new(base_seq);

        // Convert batch entries only after all size and sequence checks pass.
        let wal_entries: Vec<WalEntry> = batch
            .entries
            .iter()
            .map(|entry| match entry {
                BatchEntry::Put { key, value } => WalEntry {
                    value_type: ValueType::Put,
                    user_key: key.clone(),
                    value: value.clone(),
                },
                BatchEntry::Delete { key } => WalEntry {
                    value_type: ValueType::Delete,
                    user_key: key.clone(),
                    value: Vec::new(),
                },
            })
            .collect();

        // Write to WAL. We cannot hold a RefCell borrow across await points,
        // so we take the writer out, use it, and put it back.
        let mut wal = self.inner.take_wal()?;
        let checkpoint = wal.checkpoint();
        let wal_result = match wal.append(base_sequence, &wal_entries).await {
            Ok(()) if sync => wal.sync().await,
            result => result,
        };
        if wal_result.is_err() {
            let _ = wal.discard_after(checkpoint).await;
        }
        // A failed writer remains owned by the database in its explicit
        // poisoned state. No later call can mistake it for a closed handle.
        *self.inner.wal.borrow_mut() = Some(wal);
        if let Err(error) = wal_result {
            return self.finish(Err(error.into()));
        }

        // Publish the sequence only after the entire WAL batch succeeds.
        self.inner.last_sequence.set(last_seq);

        // Insert into memtable.
        {
            let memtable = self.inner.memtable.borrow();
            for (i, entry) in batch.entries.iter().enumerate() {
                let offset = u64::try_from(i).map_err(|_| Error::SequenceExhausted {
                    last: base_seq,
                    requested: batch.len(),
                    max: SequenceNumber::MAX,
                })?;
                let seq = SequenceNumber::new(base_seq + offset);
                match entry {
                    BatchEntry::Put { key, value } => {
                        let ikey = InternalKey {
                            user_key: key.clone(),
                            sequence: seq,
                            value_type: ValueType::Put,
                        };
                        memtable.insert(ikey, value.clone());
                    }
                    BatchEntry::Delete { key } => {
                        let ikey = InternalKey {
                            user_key: key.clone(),
                            sequence: seq,
                            value_type: ValueType::Delete,
                        };
                        memtable.insert(ikey, Vec::new());
                    }
                }
            }
        }

        // Check if flush is needed.
        let needs_flush = {
            let memtable = self.inner.memtable.borrow();
            memtable.approximate_size() >= self.inner.options.memtable_size
        };
        if needs_flush {
            let result = self.flush_inner().await;
            self.finish(result)?;
        }

        Ok(())
    }

    pub(crate) fn validate_key(&self, key: &[u8]) -> Result<(), Error> {
        check_size(
            Limit::UserKeyBytes,
            key.len(),
            self.inner.options.max_user_key_bytes,
        )
    }

    pub(crate) fn validate_transaction_staged_bytes(&self, bytes: usize) -> Result<(), Error> {
        check_size(
            Limit::TransactionStagedBytes,
            bytes,
            self.inner.options.max_transaction_staged_bytes,
        )
    }

    fn validate_value(&self, value: &[u8]) -> Result<(), Error> {
        check_size(
            Limit::ValueBytes,
            value.len(),
            self.inner.options.max_value_bytes,
        )
    }

    pub(crate) fn validate_batch(&self, batch: &WriteBatch) -> Result<(u64, u64), Error> {
        check_count(
            Limit::BatchEntries,
            batch.len(),
            self.inner.options.max_batch_entries,
        )?;
        check_count(Limit::BatchEntries, batch.len(), wal_u32_limit())?;

        let mut encoded_bytes = 12usize;
        for entry in &batch.entries {
            let (key, value) = match entry {
                BatchEntry::Put { key, value } => (key, value.as_slice()),
                BatchEntry::Delete { key } => (key, &[][..]),
            };
            self.validate_key(key)?;
            self.validate_value(value)?;
            check_size(Limit::UserKeyBytes, key.len(), wal_u32_limit())?;
            check_size(Limit::ValueBytes, value.len(), wal_u32_limit())?;

            encoded_bytes = encoded_bytes
                .checked_add(9)
                .and_then(|size| size.checked_add(key.len()))
                .and_then(|size| size.checked_add(value.len()))
                .ok_or(Error::InvalidSize {
                    resource: Limit::BatchBytes,
                    actual: usize::MAX,
                    limit: self.inner.options.max_batch_bytes,
                })?;
        }
        check_size(
            Limit::BatchBytes,
            encoded_bytes,
            self.inner.options.max_batch_bytes,
        )?;

        let count = u64::try_from(batch.len()).map_err(|_| Error::SequenceExhausted {
            last: self.inner.last_sequence.get(),
            requested: batch.len(),
            max: SequenceNumber::MAX,
        })?;
        let last = self.inner.last_sequence.get();
        let final_seq = last
            .checked_add(count)
            .filter(|seq| *seq <= SequenceNumber::MAX)
            .ok_or(Error::SequenceExhausted {
                last,
                requested: batch.len(),
                max: SequenceNumber::MAX,
            })?;
        let base_seq = last.checked_add(1).ok_or(Error::SequenceExhausted {
            last,
            requested: batch.len(),
            max: SequenceNumber::MAX,
        })?;

        Ok((base_seq, final_seq))
    }

    /// Force flush the active memtable to an SSTable.
    ///
    /// Freezes the current memtable, creates a new WAL, writes the frozen
    /// memtable to an SSTable file at L0, updates the manifest, and cleans
    /// up the old WAL.
    ///
    /// # Errors
    ///
    /// Returns [`Error`] on I/O failure during any step.
    pub async fn flush(&self) -> Result<(), Error> {
        self.ensure_open()?;
        let _guard = self.lock_commit().await;
        self.ensure_open()?;
        let result = self.flush_inner().await;
        self.finish(result)
    }

    async fn flush_inner(&self) -> Result<(), Error> {
        if self.inner.memtable.borrow().is_empty() {
            return Ok(());
        }
        if self.inner.imm_memtable.borrow().is_some() {
            return Ok(());
        }

        // Existing scans retain the frozen table through their own `Rc`.
        let frozen = {
            let mut memtable = self.inner.memtable.borrow_mut();
            std::mem::replace(&mut *memtable, Rc::new(MemTable::new()))
        };
        *self.inner.imm_memtable.borrow_mut() = Some(frozen);

        let result = self.flush_immutable().await;
        if result.is_err() {
            // Before manifest publication, the old WAL is still authoritative.
            // Restore its memtable so a retry cannot hide acknowledged data.
            let frozen = self.inner.imm_memtable.borrow_mut().take();
            if let Some(frozen) = frozen {
                let mut memtable = self.inner.memtable.borrow_mut();
                if memtable.is_empty() {
                    *memtable = frozen;
                } else {
                    *self.inner.imm_memtable.borrow_mut() = Some(frozen);
                }
            }
        }
        result
    }

    async fn flush_immutable(&self) -> Result<(), Error> {
        let old_wal_num = self.inner.version.borrow().log_number;
        let new_wal_num = alloc_file_number(&self.inner);
        let mut new_wal = WalWriter::create(wal_path(&self.inner.path, new_wal_num)).await?;
        new_wal.sync().await?;

        let sst_file_num = alloc_file_number(&self.inner);
        let table_path = sst_path(&self.inner.path, sst_file_num);
        let imm = self
            .inner
            .imm_memtable
            .borrow()
            .as_ref()
            .cloned()
            .ok_or_else(|| Error::Corruption {
                message: "immutable memtable missing during flush".to_string(),
            })?;
        let meta =
            write_memtable_to_sst(&imm, &table_path, sst_file_num, &self.inner.options).await?;

        // `SsTableWriter::finish` synced file contents. This directory sync
        // persists both the new table and the replacement WAL entries before
        // the manifest is allowed to reference either file.
        crate::io::sync_dir(&self.inner.path)
            .await
            .map_err(|source| Error::Io { source })?;

        let edit = VersionEdit {
            new_files: vec![(0, meta)],
            deleted_files: Vec::new(),
            last_sequence: Some(SequenceNumber::new(self.inner.last_sequence.get())),
            next_file_number: Some(self.inner.next_file_number.get()),
            log_number: Some(new_wal_num),
            prev_log_number: Some(0),
            is_snapshot: false,
        };
        let mut manifest = self.inner.take_manifest()?;
        let manifest_result = match manifest.add_edit(&edit).await {
            Ok(()) => manifest.sync().await,
            error => error,
        };
        // Append and sync failures leave the owned writer explicitly poisoned.
        *self.inner.manifest.borrow_mut() = Some(manifest);
        manifest_result?;

        {
            let mut version_ref = self.inner.version.borrow_mut();
            let new_version = Rc::new(version_ref.apply(&edit));
            self.inner
                .obsolete_ssts
                .borrow_mut()
                .track_version(&new_version);
            *version_ref = new_version;
        }
        *self.inner.wal.borrow_mut() = Some(new_wal);
        *self.inner.imm_memtable.borrow_mut() = None;

        let old_wal_path = wal_path(&self.inner.path, old_wal_num);
        match crate::io::remove_file(old_wal_path) {
            Ok(()) => {
                crate::io::sync_dir(&self.inner.path)
                    .await
                    .map_err(|source| Error::Io { source })?;
            }
            Err(source) if source.kind() == std::io::ErrorKind::NotFound => {}
            Err(source) => return Err(Error::Io { source }),
        }

        self.maybe_compact().await
    }

    /// Run compaction if needed. Called after flush.
    ///
    /// Checks whether any level exceeds its compaction threshold and, if so,
    /// dispatches the compaction to a worker thread via [`Dispatcher`]. The
    /// manifest/version update is applied on the main thread after the worker
    /// completes.
    ///
    /// # Errors
    ///
    /// Returns [`Error`] on I/O failure during compaction or dispatch failure.
    async fn maybe_compact(&self) -> Result<(), Error> {
        // Skip compaction if shutdown has been signalled.
        if self.inner.compaction_cancelled.load(Ordering::Relaxed) {
            return Ok(());
        }

        let task = {
            let version = self.inner.version.borrow();
            crate::compaction::pick_compaction(&version, &self.inner.options)
        };
        // RefCell borrow dropped — safe to await.

        let Some(mut task) = task else {
            self.inner.reclaim_obsolete_ssts()?;
            return Ok(());
        };

        // Use the smallest live snapshot as the compaction floor so that
        // entries visible to any snapshot are preserved.
        let smallest_snapshot = self
            .inner
            .snapshots
            .smallest(SequenceNumber::new(self.inner.last_sequence.get()));
        task.smallest_snapshot = smallest_snapshot;

        // Pre-allocate file numbers on the main thread for output files (up to
        // 100). The worker thread uses these without contention.
        let file_num_start = alloc_file_number(&self.inner);
        let reserved = 99u64;
        self.inner
            .next_file_number
            .set(self.inner.next_file_number.get() + reserved);

        // Gather owned data for the dispatch closure.
        let db_path = self.inner.path.clone();
        let options = self.inner.options.clone();
        let cancelled = self.inner.compaction_cancelled.clone();
        let target_level = task.target_level;

        // Dispatch compaction to a worker thread.
        let rx = {
            let dispatcher_ref = self.inner.dispatcher.borrow();
            let Some(dispatcher) = dispatcher_ref.as_ref() else {
                // Dispatcher already shut down (close was called).
                return Ok(());
            };
            dispatcher
                .dispatch(move || async move {
                    crate::compaction::execute_compaction_standalone(
                        task,
                        db_path,
                        options,
                        file_num_start,
                        cancelled,
                    )
                    .await
                })
                .map_err(|_| Error::Io {
                    source: std::io::Error::other("compaction dispatcher closed"),
                })?
        };
        // RefCell borrow dropped before await.

        // Wait for the worker thread result.
        let result = rx.await.map_err(|_| Error::Io {
            source: std::io::Error::other("compaction worker cancelled or panicked"),
        })??;

        if result.new_files.is_empty() && result.deleted_files.is_empty() {
            return Ok(());
        }

        // Each output file synced its contents before completion. Persist the
        // directory entries before manifest publication.
        crate::io::sync_dir(&self.inner.path)
            .await
            .map_err(|source| Error::Io { source })?;

        // Apply result as a VersionEdit.
        let edit = VersionEdit {
            new_files: result
                .new_files
                .iter()
                .map(|m| (target_level, m.clone()))
                .collect(),
            deleted_files: result.deleted_files.clone(),
            next_file_number: Some(self.inner.next_file_number.get()),
            ..Default::default()
        };

        // Write edit to manifest.
        let mut manifest = self.inner.take_manifest()?;
        let edit_result = manifest.add_edit(&edit).await;
        if let Err(e) = edit_result {
            *self.inner.manifest.borrow_mut() = Some(manifest);
            return Err(e.into());
        }
        let sync_result = manifest.sync().await;
        if let Err(e) = sync_result {
            *self.inner.manifest.borrow_mut() = Some(manifest);
            return Err(e.into());
        }
        *self.inner.manifest.borrow_mut() = Some(manifest);

        // Install the new version before queueing its obsolete inputs. All
        // previously installed versions remain tracked weakly, so a snapshot
        // can keep any shared input file alive.
        {
            let mut version_ref = self.inner.version.borrow_mut();
            let new_version = Rc::new(version_ref.apply(&edit));
            self.inner
                .obsolete_ssts
                .borrow_mut()
                .track_version(&new_version);
            *version_ref = new_version;
        }
        self.inner
            .obsolete_ssts
            .borrow_mut()
            .queue(&self.inner.path, &result.deleted_files);

        // Compact the manifest: append a snapshot so future recovery is faster.
        let current_version = self.inner.version.borrow().clone();
        let mut manifest = self.inner.take_manifest()?;
        let compact_result = manifest.compact(&current_version).await;
        if let Err(e) = compact_result {
            *self.inner.manifest.borrow_mut() = Some(manifest);
            return Err(e.into());
        }
        *self.inner.manifest.borrow_mut() = Some(manifest);

        self.inner.reclaim_obsolete_ssts()?;
        Ok(())
    }

    /// Check if writes should be stalled due to backpressure.
    ///
    /// Stalling conditions:
    /// - L0 file count >= `l0_compaction_trigger * 2` (hard limit to prevent
    ///   unbounded L0 growth when compaction cannot keep up).
    fn should_stall(&self) -> bool {
        let version = self.inner.version.borrow();
        let l0_count = version.levels.first().map_or(0, |l| l.len());
        l0_count >= self.inner.options.l0_compaction_trigger * 2
    }

    /// Create a fresh database (no existing MANIFEST).
    async fn create_fresh(path: PathBuf, options: Options, lock: StoreLock) -> Result<Self, Error> {
        let version = Version::new(options.max_levels);
        let file_num = 1u64;
        let wal_file = wal_path(&path, file_num);
        let manifest_tmp = path.join("MANIFEST.tmp");

        // A missing MANIFEST means these names can only be unpublished debris
        // from an interrupted first creation.
        remove_if_exists(&manifest_tmp)?;
        remove_if_exists(&wal_file)?;

        let mut wal = WalWriter::create(&wal_file).await?;
        wal.sync().await?;

        let mut initial_version = version.clone();
        initial_version.log_number = file_num;
        initial_version.next_file_number = file_num + 1;
        initial_version.last_sequence = SequenceNumber::new(1);

        let mut manifest = ManifestWriter::create(&manifest_tmp, &initial_version).await?;
        manifest.sync().await?;

        // First persist all newly created directory entries, then atomically
        // publish the synced manifest and persist that rename.
        crate::io::sync_dir(&path)
            .await
            .map_err(|source| Error::Io { source })?;
        crate::io::rename(&manifest_tmp, path.join("MANIFEST"))
            .map_err(|source| Error::Io { source })?;
        crate::io::sync_dir(&path)
            .await
            .map_err(|source| Error::Io { source })?;

        let dispatcher = Dispatcher::builder()
            .worker_threads(NonZeroUsize::new(2).expect("non-zero"))
            .concurrent(false)
            .thread_names(|i| format!("crave-compact-{i}"))
            .build()
            .map_err(|e| Error::Io { source: e })?;

        let initial_version = Rc::new(initial_version);
        let inner = DbInner {
            table_cache: TableCache::new(path.clone(), options.max_open_files),
            path,
            lock: RefCell::new(Some(lock)),
            lifecycle: RefCell::new(Lifecycle::Open),
            options,
            memtable: RefCell::new(Rc::new(MemTable::new())),
            imm_memtable: RefCell::new(None),
            version: RefCell::new(Rc::clone(&initial_version)),
            obsolete_ssts: RefCell::new(DeferredSstDeletion::new(&initial_version)),
            wal: RefCell::new(Some(wal)),
            manifest: RefCell::new(Some(manifest)),
            last_sequence: Cell::new(initial_version.last_sequence.get()),
            next_file_number: Cell::new(initial_version.next_file_number),
            snapshots: crate::snapshot::SnapshotRegistry::new(),
            live_cursors: Cell::new(0),
            dispatcher: RefCell::new(Some(dispatcher)),
            compaction_cancelled: Arc::new(AtomicBool::new(false)),
        };

        Ok(Self {
            inner: Rc::new(inner),
            commit_gate: Rc::new(crate::transaction::CommitGate::new()),
        })
    }

    /// Recover an existing database from MANIFEST and WAL files.
    async fn recover(path: PathBuf, options: Options, lock: StoreLock) -> Result<Self, Error> {
        crate::io::check_reopen().map_err(|source| Error::Io { source })?;
        let recovered_version = ManifestReader::recover(path.join("MANIFEST")).await?;

        // Replay WALs into a fresh memtable.
        let memtable = MemTable::new();
        let mut max_seq = recovered_version.last_sequence.get();

        if recovered_version.prev_log_number > 0 {
            let seq = replay_wal_into(&path, recovered_version.prev_log_number, &memtable).await?;
            if seq > max_seq {
                max_seq = seq;
            }
        }
        if recovered_version.log_number > 0 {
            let seq = replay_wal_into(&path, recovered_version.log_number, &memtable).await?;
            if seq > max_seq {
                max_seq = seq;
            }
        }

        // Remove files from an earlier interrupted recovery before reusing the
        // manifest's next file number.
        cleanup_orphans(&path, &recovered_version)?;
        crate::io::sync_dir(&path)
            .await
            .map_err(|source| Error::Io { source })?;

        // Allocate a new WAL for continued writes.
        let new_wal_num = recovered_version.next_file_number;
        let next_file_number = new_wal_num + 1;
        let mut wal = WalWriter::create(wal_path(&path, new_wal_num)).await?;
        wal.sync().await?;
        crate::io::sync_dir(&path)
            .await
            .map_err(|source| Error::Io { source })?;

        // Open manifest for appending.
        let manifest = ManifestWriter::open_existing(path.join("MANIFEST")).await?;

        // Update manifest with new log number.
        let edit = VersionEdit {
            log_number: Some(new_wal_num),
            next_file_number: Some(next_file_number),
            last_sequence: Some(SequenceNumber::new(max_seq)),
            ..Default::default()
        };
        let mut manifest = manifest;
        manifest.add_edit(&edit).await?;
        manifest.sync().await?;

        let mut current_version = recovered_version.apply(&edit);
        current_version.next_file_number = next_file_number;

        // Remove orphan files left by incomplete operations or crashes.
        cleanup_orphans(&path, &current_version)?;
        crate::io::sync_dir(&path)
            .await
            .map_err(|source| Error::Io { source })?;

        let dispatcher = Dispatcher::builder()
            .worker_threads(NonZeroUsize::new(2).expect("non-zero"))
            .concurrent(false)
            .thread_names(|i| format!("crave-compact-{i}"))
            .build()
            .map_err(|e| Error::Io { source: e })?;

        let current_version = Rc::new(current_version);
        let inner = DbInner {
            table_cache: TableCache::new(path.clone(), options.max_open_files),
            path,
            lock: RefCell::new(Some(lock)),
            lifecycle: RefCell::new(Lifecycle::Open),
            options,
            memtable: RefCell::new(Rc::new(memtable)),
            imm_memtable: RefCell::new(None),
            version: RefCell::new(Rc::clone(&current_version)),
            obsolete_ssts: RefCell::new(DeferredSstDeletion::new(&current_version)),
            wal: RefCell::new(Some(wal)),
            manifest: RefCell::new(Some(manifest)),
            last_sequence: Cell::new(max_seq),
            next_file_number: Cell::new(next_file_number),
            snapshots: crate::snapshot::SnapshotRegistry::new(),
            live_cursors: Cell::new(0),
            dispatcher: RefCell::new(Some(dispatcher)),
            compaction_cancelled: Arc::new(AtomicBool::new(false)),
        };

        Ok(Self {
            inner: Rc::new(inner),
            commit_gate: Rc::new(crate::transaction::CommitGate::new()),
        })
    }

    /// Search SSTables in the version for the given lookup key.
    async fn search_sstables(
        &self,
        version: &Version,
        lookup_key: &InternalKey,
    ) -> Result<Option<Vec<u8>>, Error> {
        // L0: check each file newest-first (sorted by file_number desc).
        if let Some(l0_files) = version.levels.first() {
            for meta in l0_files {
                // Check key range overlap.
                if lookup_key.user_key < meta.smallest_key.user_key
                    || lookup_key.user_key > meta.largest_key.user_key
                {
                    continue;
                }
                let result = self.search_sst(meta, lookup_key).await?;
                match result {
                    LookupResult::Found(v) => return Ok(Some(v)),
                    LookupResult::Deleted => return Ok(None),
                    LookupResult::NotFound => {}
                }
            }
        }

        // L1+: binary search for the file whose key range covers the key.
        for level_files in version.levels.iter().skip(1) {
            if level_files.is_empty() {
                continue;
            }

            // Binary search: find the last file whose smallest_key.user_key <=
            // lookup user_key.
            let idx =
                level_files.partition_point(|m| m.smallest_key.user_key <= lookup_key.user_key);
            if idx == 0 {
                continue;
            }
            let meta = &level_files[idx - 1];

            // Verify the key is within range.
            if lookup_key.user_key > meta.largest_key.user_key {
                continue;
            }

            let result = self.search_sst(meta, lookup_key).await?;
            match result {
                LookupResult::Found(v) => return Ok(Some(v)),
                LookupResult::Deleted => return Ok(None),
                LookupResult::NotFound => {}
            }
        }

        Ok(None)
    }

    /// Open an SSTable (via the table cache) and perform a point lookup.
    async fn search_sst(
        &self,
        meta: &SsTableMeta,
        lookup_key: &InternalKey,
    ) -> Result<LookupResult, Error> {
        let reader = self.inner.table_cache.get_reader(meta.file_number).await?;
        let result = reader.get(lookup_key).await?;
        Ok(result)
    }

    /// Starts a transaction with one pinned snapshot and an empty write set.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Closed`] or [`Error::Poisoned`] when the database no
    /// longer accepts access, and [`Error::ResourceExhausted`] when the live
    /// snapshot limit has been reached.
    pub fn begin(&self, options: TxnOptions) -> Result<Transaction, Error> {
        let snapshot = self.snapshot()?;
        Ok(Transaction::new(self.clone(), snapshot, options))
    }

    pub(crate) fn latest_sequence(&self) -> SequenceNumber {
        SequenceNumber::new(self.inner.last_sequence.get())
    }

    pub(crate) fn current_version(&self) -> Rc<Version> {
        self.inner.version.borrow().clone()
    }

    pub(crate) fn current_memtables(&self) -> (Rc<MemTable>, Option<Rc<MemTable>>) {
        (
            self.inner.memtable.borrow().clone(),
            self.inner.imm_memtable.borrow().clone(),
        )
    }

    /// Read a value and its opaque record version from one pinned view.
    pub(crate) async fn record_at(
        &self,
        key: &[u8],
        sequence: SequenceNumber,
        version: &Version,
        memtable: &MemTable,
        imm_memtable: Option<&MemTable>,
    ) -> Result<Option<Record>, Error> {
        self.ensure_open()?;
        self.validate_key(key)?;
        let result = self
            .record_at_inner(key, sequence, version, memtable, imm_memtable)
            .await;
        self.finish(result)
    }

    async fn record_at_inner(
        &self,
        key: &[u8],
        sequence: SequenceNumber,
        version: &Version,
        memtable: &MemTable,
        imm_memtable: Option<&MemTable>,
    ) -> Result<Option<Record>, Error> {
        let mut newest = newest_memtable_record(memtable, key, sequence);
        if let Some(memtable) = imm_memtable {
            retain_newer_record(&mut newest, newest_memtable_record(memtable, key, sequence));
        }

        for level in &version.levels {
            for meta in level {
                if key < meta.smallest_key.user_key.as_slice()
                    || key > meta.largest_key.user_key.as_slice()
                {
                    continue;
                }

                let reader = self.inner.table_cache.get_reader(meta.file_number).await?;
                let mut iter = crate::iter::SsTableIter::new(reader);
                while let Some(entry) = iter.next().await? {
                    match entry.key.user_key.as_slice().cmp(key) {
                        std::cmp::Ordering::Less => continue,
                        std::cmp::Ordering::Greater => break,
                        std::cmp::Ordering::Equal if entry.key.sequence > sequence => continue,
                        std::cmp::Ordering::Equal => {
                            retain_newer_record(
                                &mut newest,
                                Some((entry.key.sequence, entry.key.value_type, entry.value)),
                            );
                            break;
                        }
                    }
                }
            }
        }

        Ok(match newest {
            Some((_, ValueType::Delete, _)) | None => None,
            Some((version, ValueType::Put, value)) => Some(Record::persisted(
                value,
                RecordVersion::from_sequence(version),
            )),
            Some((_, ValueType::Seek, _)) => None,
        })
    }

    /// Create a point-in-time snapshot of the database.
    ///
    /// The snapshot pins the current sequence number, memtables, and SSTable
    /// version. Point reads and scans through it therefore share one view even
    /// if later writes, flushes, or compactions change the live database.
    ///
    /// The snapshot is released when it is dropped.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Closed`] or [`Error::Poisoned`] when the database no
    /// longer accepts access, or [`Error::ResourceExhausted`] at the configured
    /// live-snapshot limit.
    pub fn snapshot(&self) -> Result<crate::snapshot::Snapshot, Error> {
        self.ensure_open()?;
        let live = self.inner.snapshots.len();
        let limit = self.inner.options.max_live_snapshots;
        if live >= limit {
            return Err(Error::ResourceExhausted {
                resource: Limit::LiveSnapshots,
                actual: live.saturating_add(1),
                limit,
            });
        }
        let seq = SequenceNumber::new(self.inner.last_sequence.get());
        self.inner.snapshots.acquire(seq);
        let version = self.inner.version.borrow().clone();
        let memtable = self.inner.memtable.borrow().clone();
        let imm_memtable = self.inner.imm_memtable.borrow().clone();
        Ok(crate::snapshot::Snapshot::new(
            seq,
            version,
            memtable,
            imm_memtable,
            Rc::clone(&self.inner),
        ))
    }

    /// Create an iterator over all entries in the database.
    ///
    /// The iterator yields entries in ascending user-key order. Each user key
    /// appears at most once (the newest visible version), and deleted keys are
    /// skipped. It uses one sequence, memtable set, and SSTable version
    /// captured when this method is called.
    ///
    /// # Errors
    ///
    /// Returns [`Error`] if the database is closed or poisoned, the live-cursor
    /// limit is exhausted, or an overlapping SSTable cannot be opened.
    pub async fn iter(&self) -> Result<crate::db_iter::DbIterator, Error> {
        let result = self.range_inner(None, None).await;
        self.finish(result)
    }

    /// Create an iterator over the key range `[start, end)`.
    ///
    /// The lower bound is inclusive and the upper bound is exclusive. Results
    /// are in ascending user-key order, each visible user key appears once, and
    /// tombstones are omitted. If `start >= end`, the iterator is empty.
    ///
    /// The scan uses one sequence, memtable set, and SSTable version captured
    /// when this method is called.
    ///
    /// # Errors
    ///
    /// Returns [`Error`] if a bound exceeds the configured key-size limit, the
    /// database is closed or poisoned, the live-cursor limit is exhausted, or
    /// an overlapping SSTable cannot be opened.
    pub async fn range(
        &self,
        start: &[u8],
        end: &[u8],
    ) -> Result<crate::db_iter::DbIterator, Error> {
        let result = self.range_inner(Some(start), Some(end)).await;
        self.finish(result)
    }

    /// Build a database iterator from one captured read view.
    async fn range_inner(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> Result<crate::db_iter::DbIterator, Error> {
        self.ensure_open()?;
        let sequence = SequenceNumber::new(self.inner.last_sequence.get());
        let version = self.inner.version.borrow().clone();
        let memtable = self.inner.memtable.borrow().clone();
        let imm_memtable = self.inner.imm_memtable.borrow().clone();
        build_iterator(
            &self.inner,
            &version,
            sequence,
            memtable,
            imm_memtable,
            start,
            end,
        )
        .await
    }

    /// Close the database gracefully.
    ///
    /// Closing is idempotent. It prevents new commits, signals cancellation
    /// to compaction, flushes accepted writes, shuts down background work,
    /// releases file handles, and finally releases exclusive directory
    /// ownership. A poisoned database skips the unsafe final flush but still
    /// releases its resources.
    ///
    /// # Errors
    ///
    /// Returns the first failure observed during shutdown. Resources are still
    /// released, and repeated calls succeed.
    pub async fn close(&self) -> Result<(), Error> {
        let _guard = self.lock_commit().await;
        let was_poisoned = {
            let mut lifecycle = self.inner.lifecycle.borrow_mut();
            match std::mem::replace(&mut *lifecycle, Lifecycle::Closing) {
                Lifecycle::Open => false,
                Lifecycle::Closing => return Ok(()),
                Lifecycle::Closed => {
                    *lifecycle = Lifecycle::Closed;
                    return Ok(());
                }
                poisoned @ Lifecycle::Poisoned(_) => {
                    *lifecycle = poisoned;
                    true
                }
            }
        };

        self.inner
            .compaction_cancelled
            .store(true, Ordering::Relaxed);

        let mut failure = None;
        if !was_poisoned
            && !self.inner.memtable.borrow().is_empty()
            && let Err(error) = self.flush_inner().await
        {
            self.inner.record_failure(&error);
            failure = Some(error);
        }

        let dispatcher = self.inner.dispatcher.borrow_mut().take();
        if let Some(dispatcher) = dispatcher
            && let Err(source) = dispatcher.join().await
        {
            let error = Error::Io { source };
            self.inner.record_failure(&error);
            if failure.is_none() {
                failure = Some(error);
            }
        }

        let _ = self.inner.wal.borrow_mut().take();

        let manifest = self.inner.manifest.borrow_mut().take();
        if let Some(mut manifest) = manifest
            && let Err(source) = manifest.sync().await
        {
            let error = Error::from(source);
            self.inner.record_failure(&error);
            if failure.is_none() {
                failure = Some(error);
            }
        }

        if let Err(error) = self.inner.reclaim_obsolete_ssts() {
            self.inner.record_failure(&error);
            if failure.is_none() {
                failure = Some(error);
            }
        }

        // The OS lock is released only after every owned writer and worker.
        let _ = self.inner.lock.borrow_mut().take();

        if was_poisoned {
            return Ok(());
        }

        let poisoned = {
            let lifecycle = self.inner.lifecycle.borrow();
            matches!(&*lifecycle, Lifecycle::Poisoned(_))
        };
        if !poisoned {
            *self.inner.lifecycle.borrow_mut() = Lifecycle::Closed;
        }

        if let Some(error) = failure {
            Err(error)
        } else {
            Ok(())
        }
    }
}

type VersionedRecord = (SequenceNumber, ValueType, Vec<u8>);

fn newest_memtable_record(
    memtable: &MemTable,
    key: &[u8],
    sequence: SequenceNumber,
) -> Option<VersionedRecord> {
    let mut iter = memtable.iter();
    while let Some((internal_key, value)) = iter.next_entry() {
        match internal_key.user_key.as_slice().cmp(key) {
            std::cmp::Ordering::Less => continue,
            std::cmp::Ordering::Greater => return None,
            std::cmp::Ordering::Equal if internal_key.sequence > sequence => continue,
            std::cmp::Ordering::Equal => {
                return Some((
                    internal_key.sequence,
                    internal_key.value_type,
                    value.to_vec(),
                ));
            }
        }
    }
    None
}

fn retain_newer_record(current: &mut Option<VersionedRecord>, candidate: Option<VersionedRecord>) {
    let Some(candidate) = candidate else {
        return;
    };
    if current
        .as_ref()
        .is_none_or(|(sequence, ..)| candidate.0 > *sequence)
    {
        *current = Some(candidate);
    }
}

/// Build a bounded iterator from a pinned sequence, version, and memtable set.
///
/// Sources are bounded before they enter the merge iterator. SSTables with
/// disjoint user-key ranges are not opened.
pub(crate) async fn build_iterator(
    inner: &Rc<DbInner>,
    version: &Version,
    sequence: SequenceNumber,
    memtable: Rc<MemTable>,
    imm_memtable: Option<Rc<MemTable>>,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
) -> Result<crate::db_iter::DbIterator, Error> {
    for bound in [start, end].into_iter().flatten() {
        check_size(
            Limit::UserKeyBytes,
            bound.len(),
            inner.options.max_user_key_bytes,
        )?;
    }
    let guard = crate::db_iter::CursorGuard::acquire(inner, inner.options.max_live_cursors)?;
    if start.zip(end).is_some_and(|(start, end)| start >= end) {
        return Ok(crate::db_iter::DbIterator::bounded(
            crate::merge_iter::MergeIterator::new(Vec::new()),
            sequence,
            start.map(<[u8]>::to_vec),
            end.map(<[u8]>::to_vec),
        )
        .with_guard(guard));
    }

    let lower = start.map(|start| InternalKey::lookup_key(start.to_vec(), sequence));
    let mut sources = Vec::new();
    sources.push(crate::merge_iter::IterSource::MemTable(
        crate::merge_iter::MemTableIteratorAdapter::bounded(
            memtable,
            lower.clone(),
            end.map(<[u8]>::to_vec),
        ),
    ));
    if let Some(memtable) = imm_memtable {
        sources.push(crate::merge_iter::IterSource::MemTable(
            crate::merge_iter::MemTableIteratorAdapter::bounded(
                memtable,
                lower.clone(),
                end.map(<[u8]>::to_vec),
            ),
        ));
    }

    for level in &version.levels {
        for meta in level {
            let after_start =
                start.is_none_or(|start| meta.largest_key.user_key.as_slice() >= start);
            let before_end = end.is_none_or(|end| meta.smallest_key.user_key.as_slice() < end);
            if !after_start || !before_end {
                continue;
            }

            let reader = inner.table_cache.get_reader(meta.file_number).await?;
            sources.push(crate::merge_iter::IterSource::SsTable(
                crate::iter::SsTableIter::bounded(reader, lower.as_ref(), end),
            ));
        }
    }

    let merge = crate::merge_iter::MergeIterator::new(sources);
    Ok(crate::db_iter::DbIterator::bounded(
        merge,
        sequence,
        start.map(<[u8]>::to_vec),
        end.map(<[u8]>::to_vec),
    )
    .with_guard(guard))
}

fn wal_u32_limit() -> usize {
    usize::try_from(u32::MAX).unwrap_or(usize::MAX)
}

fn allocation_limit() -> usize {
    usize::try_from(isize::MAX).unwrap_or(usize::MAX)
}

fn check_size(resource: Limit, actual: usize, limit: usize) -> Result<(), Error> {
    if actual > limit {
        return Err(Error::InvalidSize {
            resource,
            actual,
            limit,
        });
    }
    Ok(())
}

fn check_count(resource: Limit, actual: usize, limit: usize) -> Result<(), Error> {
    if actual > limit {
        return Err(Error::ResourceExhausted {
            resource,
            actual,
            limit,
        });
    }
    Ok(())
}

fn validate_options(options: &Options) -> Result<(), Error> {
    let wal_limit = wal_u32_limit();
    check_size(Limit::UserKeyBytes, options.max_user_key_bytes, wal_limit)?;
    check_size(Limit::ValueBytes, options.max_value_bytes, wal_limit)?;
    check_count(Limit::BatchEntries, options.max_batch_entries, wal_limit)?;
    check_size(
        Limit::BatchBytes,
        options.max_batch_bytes,
        allocation_limit(),
    )
}
fn missing_directory_parents(path: &Path) -> Vec<PathBuf> {
    let mut parents = Vec::new();
    let mut child = path;
    while !child.exists() {
        let Some(parent) = child.parent() else {
            break;
        };
        if parent.as_os_str().is_empty() {
            parents.push(PathBuf::from("."));
            break;
        }
        parents.push(parent.to_path_buf());
        child = parent;
    }
    parents
}

fn ensure_format_version(db_path: &Path) -> Result<(), Error> {
    let path = db_path.join(FORMAT_FILE);
    match std::fs::File::open(&path) {
        Ok(mut file) => {
            let len = file
                .metadata()
                .map_err(|source| Error::Io { source })?
                .len();
            if len != 8 {
                return Err(Error::Corruption {
                    message: format!("invalid database format marker length {len}"),
                });
            }

            let mut data = [0_u8; 8];
            file.read_exact(&mut data)
                .map_err(|source| Error::Io { source })?;
            if &data[..4] != FORMAT_MAGIC {
                return Err(Error::Corruption {
                    message: "invalid database format marker".to_string(),
                });
            }
            let found = u32::from_le_bytes([data[4], data[5], data[6], data[7]]);
            if found != FORMAT_VERSION {
                return Err(Error::UnsupportedFormatVersion {
                    found,
                    max_supported: FORMAT_VERSION,
                });
            }
            Ok(())
        }
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => {
            let mut file = std::fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(path)
                .map_err(|source| Error::Io { source })?;
            file.write_all(FORMAT_MAGIC)
                .and_then(|()| file.write_all(&FORMAT_VERSION.to_le_bytes()))
                .and_then(|()| file.sync_all())
                .map_err(|source| Error::Io { source })
        }
        Err(source) => Err(Error::Io { source }),
    }
}

/// Format a WAL file path.
fn wal_path(db_path: &Path, file_number: u64) -> PathBuf {
    db_path.join(format!("{:06}.wal", file_number))
}

/// Format an SSTable file path.
fn sst_path(db_path: &Path, file_number: u64) -> PathBuf {
    db_path.join(format!("{:06}.sst", file_number))
}

fn remove_if_exists(path: &Path) -> Result<(), Error> {
    match crate::io::remove_file(path) {
        Ok(()) => Ok(()),
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(source) => Err(Error::Io { source }),
    }
}

/// Allocate the next file number from `DbInner`.
fn alloc_file_number(inner: &DbInner) -> u64 {
    let num = inner.next_file_number.get();
    inner.next_file_number.set(num + 1);
    num
}

/// Replay a WAL file into a memtable. Returns the maximum sequence number
/// encountered.
///
/// If the WAL file does not exist, returns `Ok(0)` (no entries to replay).
async fn replay_wal_into(
    db_path: &Path,
    file_number: u64,
    memtable: &MemTable,
) -> Result<u64, Error> {
    let path = wal_path(db_path, file_number);
    if !path.exists() {
        return Ok(0);
    }

    let reader = WalReader::open(&path).await?;
    let entries = reader.read_all()?;

    let mut max_seq = 0u64;
    for entry in entries {
        let seq = entry.key.sequence.get();
        if seq > max_seq {
            max_seq = seq;
        }
        memtable.insert(entry.key, entry.value);
    }

    Ok(max_seq)
}

/// Write all entries from a memtable to a new SSTable file.
async fn write_memtable_to_sst(
    memtable: &MemTable,
    path: &Path,
    file_number: u64,
    options: &Options,
) -> Result<SsTableMeta, Error> {
    let mut writer = SsTableWriter::create(path, options).await?;

    let mut iter = memtable.iter();
    while let Some((key, value)) = iter.next_entry() {
        writer.add(key, value).await?;
    }

    let meta = writer.finish(file_number).await?;
    Ok(meta)
}

/// Clean up orphan files left by crashes (e.g., half-written SSTables or
/// stale WAL files).
///
/// Deletes any `*.sst` or `*.wal` file in the database directory that is not
/// referenced by the recovered Version or is not a live WAL.
fn cleanup_orphans(db_path: &Path, version: &Version) -> Result<(), Error> {
    let live_sst_numbers: HashSet<u64> = version
        .levels
        .iter()
        .flatten()
        .map(|m| m.file_number)
        .collect();

    let live_wal_numbers: HashSet<u64> = {
        let mut s = HashSet::new();
        if version.log_number > 0 {
            s.insert(version.log_number);
        }
        if version.prev_log_number > 0 {
            s.insert(version.prev_log_number);
        }
        s
    };

    let entries = std::fs::read_dir(db_path).map_err(|e| Error::Io { source: e })?;
    for entry in entries {
        let entry = entry.map_err(|e| Error::Io { source: e })?;
        let path = entry.path();
        let Some(ext) = path.extension().and_then(|e| e.to_str()) else {
            continue;
        };
        let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        let Ok(file_number) = stem.parse::<u64>() else {
            continue;
        };

        match ext {
            "sst" if !live_sst_numbers.contains(&file_number) => {
                remove_if_exists(&path)?;
            }
            "wal" if !live_wal_numbers.contains(&file_number) => {
                remove_if_exists(&path)?;
            }
            _ => {}
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transaction::{CommitError, ExpectedVersion};

    /// Create a unique temp directory for a test.
    fn test_dir(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("cravedb_test_{}_{}", std::process::id(), name));
        // Clean up any leftover from a previous run.
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    #[compio::test]
    async fn open_fresh_db() {
        let dir = test_dir("open_fresh");
        let db = Db::open(&dir, Options::default()).await.unwrap();
        // Should be able to get a non-existent key.
        let result = db.get(b"nonexistent").await.unwrap();
        assert_eq!(result, None);
        let marker = std::fs::read(dir.join(FORMAT_FILE)).unwrap();
        assert_eq!(&marker[..4], FORMAT_MAGIC);
        assert_eq!(
            u32::from_le_bytes([marker[4], marker[5], marker[6], marker[7]]),
            FORMAT_VERSION
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn put_and_get() {
        let dir = test_dir("put_and_get");
        let db = Db::open(&dir, Options::default()).await.unwrap();

        db.put(b"hello", b"world").await.unwrap();
        let result = db.get(b"hello").await.unwrap();
        assert_eq!(result, Some(b"world".to_vec()));

        // Overwrite.
        db.put(b"hello", b"updated").await.unwrap();
        let result = db.get(b"hello").await.unwrap();
        assert_eq!(result, Some(b"updated".to_vec()));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn delete_key() {
        let dir = test_dir("delete_key");
        let db = Db::open(&dir, Options::default()).await.unwrap();

        db.put(b"key", b"value").await.unwrap();
        assert_eq!(db.get(b"key").await.unwrap(), Some(b"value".to_vec()));

        db.delete(b"key").await.unwrap();
        assert_eq!(db.get(b"key").await.unwrap(), None);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn write_batch() {
        let dir = test_dir("write_batch");
        let db = Db::open(&dir, Options::default()).await.unwrap();

        let mut batch = WriteBatch::new();
        batch.put(b"k1", b"v1");
        batch.put(b"k2", b"v2");
        batch.put(b"k3", b"v3");
        db.write(batch).await.unwrap();

        assert_eq!(db.get(b"k1").await.unwrap(), Some(b"v1".to_vec()));
        assert_eq!(db.get(b"k2").await.unwrap(), Some(b"v2".to_vec()));
        assert_eq!(db.get(b"k3").await.unwrap(), Some(b"v3".to_vec()));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn flush_and_get() {
        let dir = test_dir("flush_and_get");
        let db = Db::open(&dir, Options::default()).await.unwrap();

        db.put(b"key1", b"val1").await.unwrap();
        db.put(b"key2", b"val2").await.unwrap();

        // Force flush to SSTable.
        db.flush().await.unwrap();

        // Data should still be readable from SSTable.
        assert_eq!(db.get(b"key1").await.unwrap(), Some(b"val1".to_vec()));
        assert_eq!(db.get(b"key2").await.unwrap(), Some(b"val2".to_vec()));

        // Non-existent key should still return None.
        assert_eq!(db.get(b"missing").await.unwrap(), None);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn reopen_db() {
        let dir = test_dir("reopen_db");

        // Write data and drop the Db.
        {
            let db = Db::open(&dir, Options::default()).await.unwrap();
            db.put(b"persist_key", b"persist_val").await.unwrap();
        }

        // Reopen — data should be recovered from WAL.
        {
            let db = Db::open(&dir, Options::default()).await.unwrap();
            let result = db.get(b"persist_key").await.unwrap();
            assert_eq!(result, Some(b"persist_val".to_vec()));
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn reopen_after_flush() {
        let dir = test_dir("reopen_after_flush");

        {
            let db = Db::open(&dir, Options::default()).await.unwrap();
            db.put(b"flushed_key", b"flushed_val").await.unwrap();
            db.flush().await.unwrap();
        }

        // Reopen — data should be readable from SSTable via recovered version.
        {
            let db = Db::open(&dir, Options::default()).await.unwrap();
            let result = db.get(b"flushed_key").await.unwrap();
            assert_eq!(result, Some(b"flushed_val".to_vec()));
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn empty_batch_is_noop() {
        let dir = test_dir("empty_batch");
        let db = Db::open(&dir, Options::default()).await.unwrap();
        let sequence = db.inner.last_sequence.get();
        let wal_len = std::fs::metadata(wal_path(&dir, db.inner.version.borrow().log_number))
            .unwrap()
            .len();

        db.write(WriteBatch::new()).await.unwrap();

        assert_eq!(db.inner.last_sequence.get(), sequence);
        assert_eq!(
            std::fs::metadata(wal_path(&dir, db.inner.version.borrow().log_number,))
                .unwrap()
                .len(),
            wal_len
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn close_flushes_and_releases() {
        let dir = test_dir("close");
        let db = Db::open(&dir, Options::default()).await.unwrap();

        db.put(b"before_close", b"val").await.unwrap();
        db.close().await.unwrap();

        // WAL and manifest handles should be released.
        assert!(db.inner.wal.borrow().is_none());
        assert!(db.inner.manifest.borrow().is_none());

        // Reopen and verify the flushed data.
        let db2 = Db::open(&dir, Options::default()).await.unwrap();
        let result = db2.get(b"before_close").await.unwrap();
        assert_eq!(result, Some(b"val".to_vec()));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn close_empty_db_is_noop() {
        let dir = test_dir("close_empty");
        let db = Db::open(&dir, Options::default()).await.unwrap();

        // Closing an empty database should succeed without error.
        db.close().await.unwrap();

        assert!(db.inner.wal.borrow().is_none());
        assert!(db.inner.manifest.borrow().is_none());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn snapshot_and_iterator_pin_compacted_sstable() {
        let dir = test_dir("pinned_compaction");
        let options = Options {
            l0_compaction_trigger: 2,
            ..Options::default()
        };
        let db = Db::open(&dir, options).await.unwrap();

        db.put(b"key", b"old").await.unwrap();
        db.flush().await.unwrap();
        let old_file_number = db.inner.version.borrow().levels[0][0].file_number;
        let old_path = sst_path(&dir, old_file_number);

        let snapshot = db.snapshot().unwrap();
        let mut cursor = db.iter().await.unwrap();

        db.put(b"key", b"new").await.unwrap();
        db.flush().await.unwrap();

        assert!(old_path.exists(), "compaction removed a pinned SSTable");
        assert_eq!(snapshot.get(b"key").await.unwrap(), Some(b"old".to_vec()));
        assert!(cursor.next().await.unwrap());
        assert_eq!(cursor.key(), b"key");
        assert_eq!(cursor.value(), b"old");

        drop(snapshot);
        assert_eq!(db.inner.reclaim_obsolete_ssts().unwrap(), 0);
        assert!(old_path.exists(), "iterator pin did not retain SSTable");

        drop(cursor);
        assert!(!old_path.exists());
        assert_eq!(db.inner.obsolete_ssts.borrow().pending_len(), 0);

        db.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn range_bounds_versions_and_tombstones_in_memtable() {
        let dir = test_dir("range_memtable");
        let db = Db::open(&dir, Options::default()).await.unwrap();

        let mut empty = db.iter().await.unwrap();
        assert!(!empty.next().await.unwrap());

        db.put(b"a", b"a1").await.unwrap();
        db.put(b"b", b"b1").await.unwrap();
        db.put(b"b", b"b2").await.unwrap();
        db.put(b"c", b"c1").await.unwrap();
        db.delete(b"c").await.unwrap();
        db.put(b"d", b"d1").await.unwrap();

        let mut equal = db.range(b"b", b"b").await.unwrap();
        assert!(!equal.next().await.unwrap());

        let mut range = db.range(b"b", b"d").await.unwrap();
        assert!(range.next().await.unwrap());
        assert_eq!(range.key(), b"b");
        assert_eq!(range.value(), b"b2");
        assert!(!range.next().await.unwrap());

        db.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn range_merges_memtable_and_sstable_with_source_bounds() {
        let dir = test_dir("range_mixed");
        let db = Db::open(&dir, Options::default()).await.unwrap();

        db.put(b"a", b"sst-a").await.unwrap();
        db.put(b"c", b"sst-c").await.unwrap();
        db.put(b"e", b"sst-e").await.unwrap();
        db.flush().await.unwrap();
        db.put(b"b", b"mem-b").await.unwrap();
        db.delete(b"c").await.unwrap();
        db.put(b"d", b"mem-d").await.unwrap();

        let mut range = db.range(b"b", b"e").await.unwrap();
        assert!(range.next().await.unwrap());
        assert_eq!(
            (range.key(), range.value()),
            (b"b".as_slice(), b"mem-b".as_slice())
        );
        assert!(range.next().await.unwrap());
        assert_eq!(
            (range.key(), range.value()),
            (b"d".as_slice(), b"mem-d".as_slice())
        );
        assert!(!range.next().await.unwrap());

        drop(range);
        db.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn range_does_not_open_disjoint_sstables() {
        let dir = test_dir("range_prunes_sst");
        let db = Db::open(&dir, Options::default()).await.unwrap();

        db.put(b"a", b"low").await.unwrap();
        db.flush().await.unwrap();
        db.put(b"z", b"high").await.unwrap();
        db.flush().await.unwrap();
        assert!(db.inner.table_cache.is_empty());

        let mut range = db.range(b"y", b"zz").await.unwrap();
        assert_eq!(db.inner.table_cache.len(), 1);
        assert!(range.next().await.unwrap());
        assert_eq!(range.key(), b"z");
        assert!(!range.next().await.unwrap());

        drop(range);
        db.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn snapshot_point_and_range_reads_stay_at_one_sequence() {
        let dir = test_dir("snapshot_range_stability");
        let db = Db::open(&dir, Options::default()).await.unwrap();

        db.put(b"a", b"old-a").await.unwrap();
        db.put(b"b", b"old-b").await.unwrap();
        let snapshot = db.snapshot().unwrap();
        db.flush().await.unwrap();
        db.put(b"a", b"new-a").await.unwrap();
        db.delete(b"b").await.unwrap();
        db.put(b"c", b"new-c").await.unwrap();

        assert_eq!(snapshot.get(b"a").await.unwrap(), Some(b"old-a".to_vec()));
        assert_eq!(snapshot.get(b"b").await.unwrap(), Some(b"old-b".to_vec()));
        assert_eq!(snapshot.get(b"c").await.unwrap(), None);

        let mut range = snapshot.range(b"a", b"c").await.unwrap();
        assert!(range.next().await.unwrap());
        assert_eq!(
            (range.key(), range.value()),
            (b"a".as_slice(), b"old-a".as_slice())
        );
        assert!(range.next().await.unwrap());
        assert_eq!(
            (range.key(), range.value()),
            (b"b".as_slice(), b"old-b".as_slice())
        );
        assert!(!range.next().await.unwrap());

        drop(range);
        drop(snapshot);
        db.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn write_limits_accept_boundary_and_reject_one_over_without_publication() {
        let dir = test_dir("write_limits");
        let options = Options {
            max_user_key_bytes: 3,
            max_value_bytes: 4,
            max_batch_entries: 2,
            max_batch_bytes: 28,
            ..Options::default()
        };
        let db = Db::open(&dir, options).await.unwrap();

        // The one-entry WAL payload is 12 + 9 + 3 + 4 = 28 bytes.
        db.put(b"key", b"1234").await.unwrap();
        let sequence = db.inner.last_sequence.get();

        let error = db.put(b"four", b"x").await.unwrap_err();
        assert!(matches!(
            error,
            Error::InvalidSize {
                resource: Limit::UserKeyBytes,
                actual: 4,
                limit: 3,
            }
        ));
        assert_eq!(db.inner.last_sequence.get(), sequence);

        let error = db.put(b"new", b"12345").await.unwrap_err();
        assert!(matches!(
            error,
            Error::InvalidSize {
                resource: Limit::ValueBytes,
                actual: 5,
                limit: 4,
            }
        ));
        assert_eq!(db.inner.last_sequence.get(), sequence);
        assert_eq!(db.get(b"new").await.unwrap(), None);

        let mut too_many = WriteBatch::new();
        too_many.put(b"a", b"");
        too_many.put(b"b", b"");
        too_many.put(b"c", b"");
        let error = db.write(too_many).await.unwrap_err();
        assert!(matches!(
            error,
            Error::ResourceExhausted {
                resource: Limit::BatchEntries,
                actual: 3,
                limit: 2,
            }
        ));
        assert_eq!(db.inner.last_sequence.get(), sequence);

        let mut too_large = WriteBatch::new();
        too_large.put(b"a", b"");
        too_large.put(b"b", b"");
        let error = db.write(too_large).await.unwrap_err();
        assert!(matches!(
            error,
            Error::InvalidSize {
                resource: Limit::BatchBytes,
                actual: 32,
                limit: 28,
            }
        ));
        assert_eq!(db.inner.last_sequence.get(), sequence);
        assert_eq!(db.get(b"a").await.unwrap(), None);
        assert_eq!(db.get(b"b").await.unwrap(), None);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn batch_entry_limit_accepts_boundary() {
        let dir = test_dir("batch_entry_boundary");
        let options = Options {
            max_batch_entries: 2,
            ..Options::default()
        };
        let db = Db::open(&dir, options).await.unwrap();
        let mut batch = WriteBatch::new();
        batch.put(b"a", b"1");
        batch.put(b"b", b"2");

        db.write(batch).await.unwrap();

        assert_eq!(db.get(b"a").await.unwrap(), Some(b"1".to_vec()));
        assert_eq!(db.get(b"b").await.unwrap(), Some(b"2".to_vec()));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn sequence_maximum_rejects_next_batch_without_publication() {
        let dir = test_dir("sequence_maximum");
        let db = Db::open(&dir, Options::default()).await.unwrap();
        db.inner.last_sequence.set(SequenceNumber::MAX);

        let error = db.put(b"key", b"value").await.unwrap_err();

        assert!(matches!(
            error,
            Error::SequenceExhausted {
                last: SequenceNumber::MAX,
                requested: 1,
                max: SequenceNumber::MAX,
            }
        ));
        assert_eq!(db.inner.last_sequence.get(), SequenceNumber::MAX);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn unknown_format_version_is_rejected_before_open() {
        let dir = test_dir("unknown_format");
        std::fs::create_dir_all(&dir).unwrap();
        let mut marker = Vec::from(FORMAT_MAGIC.as_slice());
        marker.extend_from_slice(&(FORMAT_VERSION + 1).to_le_bytes());
        std::fs::write(dir.join(FORMAT_FILE), marker).unwrap();

        let error = Db::open(&dir, Options::default()).await.unwrap_err();

        assert!(matches!(
            error,
            Error::UnsupportedFormatVersion {
                found,
                max_supported,
            } if found == FORMAT_VERSION + 1 && max_supported == FORMAT_VERSION
        ));
        assert!(!dir.join("MANIFEST").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn fresh_manifest_rename_failure_is_retryable() {
        let dir = test_dir("fresh_rename_failure");
        crate::io::fault::fail_next_rename();

        let error = Db::open(&dir, Options::default()).await.unwrap_err();
        assert!(matches!(error, Error::Io { .. }));
        assert!(!dir.join("MANIFEST").exists());
        assert!(dir.join("MANIFEST.tmp").exists());

        let db = Db::open(&dir, Options::default()).await.unwrap();
        assert!(dir.join("MANIFEST").exists());
        db.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn fresh_directory_sync_failure_is_reported() {
        let dir = test_dir("fresh_directory_sync_failure");
        crate::io::fault::fail_next_directory_sync();

        let error = Db::open(&dir, Options::default()).await.unwrap_err();
        assert!(matches!(error, Error::Io { .. }));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn stale_creation_delete_failure_is_reported() {
        let dir = test_dir("stale_creation_delete_failure");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("MANIFEST.tmp"), b"torn").unwrap();
        crate::io::fault::fail_next_delete();

        let error = Db::open(&dir, Options::default()).await.unwrap_err();
        assert!(matches!(error, Error::Io { .. }));
        assert!(dir.join("MANIFEST.tmp").exists());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn injected_reopen_failure_is_reported() {
        let dir = test_dir("injected_reopen_failure");
        let db = Db::open(&dir, Options::default()).await.unwrap();
        db.close().await.unwrap();
        drop(db);
        crate::io::fault::fail_next_reopen();

        let error = Db::open(&dir, Options::default()).await.unwrap_err();
        assert!(matches!(error, Error::Io { .. }));

        let _ = std::fs::remove_dir_all(&dir);
    }
    #[compio::test]
    async fn failed_wal_commit_poisons_later_access() {
        let dir = test_dir("poisoned_wal");
        let db = Db::open(&dir, Options::default()).await.unwrap();
        crate::wal::fault::fail_next_append();

        let error = db.put(b"key", b"value").await.unwrap_err();
        assert!(matches!(error, Error::Io { .. }));

        let error = db.get(b"key").await.unwrap_err();
        assert!(matches!(
            error,
            Error::Poisoned { message } if message.contains("injected WAL append failure")
        ));
        assert!(matches!(
            db.write(WriteBatch::new()).await,
            Err(Error::Poisoned { .. })
        ));

        db.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn failed_wal_sync_never_publishes_batch() {
        let dir = test_dir("failed_wal_sync");
        let db = Db::open(&dir, Options::default()).await.unwrap();
        let sequence = db.inner.last_sequence.get();
        crate::wal::fault::fail_next_sync();

        let error = db.put(b"key", b"value").await.unwrap_err();
        assert!(matches!(error, Error::Io { .. }));
        assert_eq!(db.inner.last_sequence.get(), sequence);
        assert!(db.inner.memtable.borrow().is_empty());

        db.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn storage_full_append_poisons_db_and_recovers_only_prior_durable_data() {
        let dir = test_dir("storage_full_append");
        let db = Db::open(&dir, Options::default()).await.unwrap();
        db.put(b"durable", b"before").await.unwrap();
        let mut batch = WriteBatch::new();
        batch.put(b"failed-a", b"one");
        batch.put(b"failed-b", b"two");
        crate::wal::fault::fail_next_append_with(std::io::ErrorKind::StorageFull);

        let error = db.write(batch).await.unwrap_err();
        assert!(matches!(
            error,
            Error::Io { source } if source.kind() == std::io::ErrorKind::StorageFull
        ));
        assert!(matches!(
            db.get(b"durable").await,
            Err(Error::Poisoned { .. })
        ));

        db.close().await.unwrap();
        drop(db);
        let reopened = Db::open(&dir, Options::default()).await.unwrap();
        assert_eq!(
            reopened.get(b"durable").await.unwrap().as_deref(),
            Some(b"before" as &[u8])
        );
        assert_eq!(reopened.get(b"failed-a").await.unwrap(), None);
        assert_eq!(reopened.get(b"failed-b").await.unwrap(), None);
        reopened.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn storage_full_sync_poisons_db_and_discards_entire_transaction() {
        let dir = test_dir("storage_full_sync");
        let db = Db::open(&dir, Options::default()).await.unwrap();
        db.put(b"durable", b"before").await.unwrap();
        let mut transaction = db.begin(TxnOptions::durable()).unwrap();
        transaction.put(b"failed-a", b"one", ExpectedVersion::Missing);
        transaction.put(b"failed-b", b"two", ExpectedVersion::Missing);
        crate::wal::fault::fail_next_sync_with(std::io::ErrorKind::StorageFull);

        let error = transaction.commit().await.unwrap_err();
        assert!(matches!(
            error,
            CommitError::Storage {
                source: Error::Io { source },
            } if source.kind() == std::io::ErrorKind::StorageFull
        ));
        assert!(matches!(
            db.get(b"durable").await,
            Err(Error::Poisoned { .. })
        ));

        db.close().await.unwrap();
        drop(db);
        let reopened = Db::open(&dir, Options::default()).await.unwrap();
        assert_eq!(
            reopened.get(b"durable").await.unwrap().as_deref(),
            Some(b"before" as &[u8])
        );
        assert_eq!(reopened.get(b"failed-a").await.unwrap(), None);
        assert_eq!(reopened.get(b"failed-b").await.unwrap(), None);
        reopened.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn live_cursor_limit_releases_on_drop() {
        let dir = test_dir("live_cursor_limit");
        let options = Options {
            max_live_cursors: 1,
            ..Options::default()
        };
        let db = Db::open(&dir, options).await.unwrap();

        let first = db.iter().await.unwrap();
        let error = db.iter().await.unwrap_err();
        assert!(matches!(
            error,
            Error::ResourceExhausted {
                resource: Limit::LiveCursors,
                actual: 2,
                limit: 1,
            }
        ));

        drop(first);
        let second = db.iter().await.unwrap();
        drop(second);
        db.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn range_rejects_oversized_bound_before_reserving_cursor() {
        let dir = test_dir("range_bound_limit");
        let options = Options {
            max_user_key_bytes: 2,
            ..Options::default()
        };
        let db = Db::open(&dir, options).await.unwrap();

        let error = db.range(b"abc", b"z").await.unwrap_err();
        assert!(matches!(
            error,
            Error::InvalidSize {
                resource: Limit::UserKeyBytes,
                actual: 3,
                limit: 2,
            }
        ));
        assert_eq!(db.inner.live_cursors.get(), 0);

        db.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
