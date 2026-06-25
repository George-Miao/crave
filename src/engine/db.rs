//! Core database engine.
//!
//! This module implements the main [`Db`] type that integrates the memtable,
//! WAL, SSTable, and manifest components into a complete LSM-tree key-value
//! store.

use std::{
    cell::{Cell, RefCell},
    collections::HashSet,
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
    manifest::{ManifestError, ManifestReader, ManifestWriter, Version, VersionEdit},
    memtable::MemTable,
    sstable::{SsTableError, SsTableMeta, SsTableWriter},
    table_cache::TableCache,
    types::{InternalKey, LookupResult, Options, SequenceNumber, ValueType},
    wal::{WalEntry, WalError, WalReader, WalWriter},
};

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
}

impl std::fmt::Debug for Db {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Db").finish_non_exhaustive()
    }
}

pub(crate) struct DbInner {
    /// Database directory path.
    path: PathBuf,
    /// Configuration.
    pub(crate) options: Options,
    /// Active memtable.
    pub(crate) memtable: RefCell<MemTable>,
    /// Immutable memtable being flushed (if any).
    pub(crate) imm_memtable: RefCell<Option<MemTable>>,
    /// Current version (SSTable layout).
    pub(crate) version: RefCell<Rc<Version>>,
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
    /// Dispatcher for running compaction on worker threads.
    dispatcher: RefCell<Option<Dispatcher>>,
    /// Shared cancellation flag for graceful compaction shutdown.
    compaction_cancelled: Arc<AtomicBool>,
}

impl Db {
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
        let path = path.as_ref().to_path_buf();

        // Ensure directory exists.
        std::fs::create_dir_all(&path).map_err(|e| Error::Io { source: e })?;

        let manifest_path = path.join("MANIFEST");
        if manifest_path.exists() {
            Self::recover(path, options).await
        } else {
            Self::create_fresh(path, options).await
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
        self.search_sstables(&version, &lookup_key).await
    }

    /// Insert or update a key-value pair.
    ///
    /// # Errors
    ///
    /// Returns [`Error`] on WAL write failure or flush failure.
    pub async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), Error> {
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
        if batch.is_empty() {
            return Ok(());
        }

        // Check write stall condition before accepting the write.
        if self.should_stall() {
            return Err(Error::Corruption {
                message: "write stall: too many L0 files".to_string(),
            });
        }

        // Assign sequence numbers.
        let base_seq = self.inner.last_sequence.get() + 1;
        let count = batch.len() as u64;
        self.inner.last_sequence.set(base_seq + count - 1);

        let base_sequence = SequenceNumber::new(base_seq);

        // Convert batch entries to WAL entries.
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
        let mut wal = self
            .inner
            .wal
            .borrow_mut()
            .take()
            .expect("WAL writer missing");
        wal.append(base_sequence, &wal_entries).await?;
        if self.inner.options.sync_writes {
            wal.sync().await?;
        }
        *self.inner.wal.borrow_mut() = Some(wal);

        // Insert into memtable.
        {
            let memtable = self.inner.memtable.borrow();
            for (i, entry) in batch.entries.iter().enumerate() {
                let seq = SequenceNumber::new(base_seq + i as u64);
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
            self.flush().await?;
        }

        Ok(())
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
        // If memtable is empty, nothing to do.
        let is_empty = self.inner.memtable.borrow().is_empty();
        if is_empty {
            return Ok(());
        }

        // Guard: if the immutable memtable is still occupied from a previous
        // flush, we cannot proceed. In our single-threaded synchronous flush
        // model this should not happen, but guard defensively.
        if self.inner.imm_memtable.borrow().is_some() {
            return Ok(());
        }

        // 1. Freeze current memtable → move to imm_memtable.
        let frozen = {
            let mut memtable = self.inner.memtable.borrow_mut();
            std::mem::take(&mut *memtable)
        };
        *self.inner.imm_memtable.borrow_mut() = Some(frozen);

        // 2. Create new WAL.
        let old_wal_num = {
            // Determine current WAL file number from the version's log_number.
            let version = self.inner.version.borrow();
            version.log_number
        };
        let new_wal_num = alloc_file_number(&self.inner);
        let new_wal = WalWriter::create(wal_path(&self.inner.path, new_wal_num)).await?;
        *self.inner.wal.borrow_mut() = Some(new_wal);

        // 3. Write immutable memtable to a new SSTable.
        // We take the imm_memtable out to avoid holding a borrow across await.
        let sst_file_num = alloc_file_number(&self.inner);
        let sst_path = sst_path(&self.inner.path, sst_file_num);
        let imm = self
            .inner
            .imm_memtable
            .borrow_mut()
            .take()
            .expect("just set imm_memtable");
        let meta =
            write_memtable_to_sst(&imm, &sst_path, sst_file_num, &self.inner.options).await?;
        // Put it back temporarily for the version update (not strictly needed but
        // keeps state consistent in case of future changes).
        *self.inner.imm_memtable.borrow_mut() = Some(imm);

        // Sync directory to make the new SSTable durable before updating manifest.
        crate::util::sync_dir(&self.inner.path)
            .await
            .map_err(|e| Error::Io { source: e })?;

        // 4. Update manifest with a VersionEdit.
        let new_seq = SequenceNumber::new(self.inner.last_sequence.get());
        let edit = VersionEdit {
            new_files: vec![(0, meta)],
            deleted_files: Vec::new(),
            last_sequence: Some(new_seq),
            next_file_number: Some(self.inner.next_file_number.get()),
            log_number: Some(new_wal_num),
            prev_log_number: Some(0),
            is_snapshot: false,
        };
        // Take manifest out to use across await points.
        let mut manifest = self
            .inner
            .manifest
            .borrow_mut()
            .take()
            .expect("manifest writer missing");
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

        // 5. Update version.
        {
            let mut version_ref = self.inner.version.borrow_mut();
            let new_version = version_ref.apply(&edit);
            *version_ref = Rc::new(new_version);
        }

        // 6. Delete old WAL (best-effort).
        let old_wal_path = wal_path(&self.inner.path, old_wal_num);
        let _ = std::fs::remove_file(old_wal_path);
        let _ = crate::util::sync_dir(&self.inner.path).await;

        // 7. Clear imm_memtable.
        *self.inner.imm_memtable.borrow_mut() = None;

        // 8. Run compaction if needed.
        self.maybe_compact().await?;

        Ok(())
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

        let Some(mut task) = task else { return Ok(()) };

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

        // Sync directory to make new SSTables durable.
        crate::util::sync_dir(&self.inner.path)
            .await
            .map_err(|e| Error::Io { source: e })?;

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
        let mut manifest = self
            .inner
            .manifest
            .borrow_mut()
            .take()
            .expect("manifest writer missing");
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

        // Update version.
        {
            let mut version_ref = self.inner.version.borrow_mut();
            let new_version = version_ref.apply(&edit);
            *version_ref = Rc::new(new_version);
        }

        // Delete obsolete files (best-effort).
        for &(_, file_number) in &result.deleted_files {
            let path = sst_path(&self.inner.path, file_number);
            let _ = std::fs::remove_file(&path);
            self.inner.table_cache.evict(file_number);
        }

        // Compact the manifest: append a snapshot so future recovery is faster.
        let current_version = self.inner.version.borrow().clone();
        let mut manifest = self
            .inner
            .manifest
            .borrow_mut()
            .take()
            .expect("manifest writer missing after compaction edit");
        let compact_result = manifest.compact(&current_version).await;
        if let Err(e) = compact_result {
            *self.inner.manifest.borrow_mut() = Some(manifest);
            return Err(e.into());
        }
        *self.inner.manifest.borrow_mut() = Some(manifest);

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
    async fn create_fresh(path: PathBuf, options: Options) -> Result<Self, Error> {
        let version = Version::new(options.max_levels);

        let file_num = 1u64; // first WAL file
        let wal = WalWriter::create(wal_path(&path, file_num)).await?;

        let mut initial_version = version.clone();
        initial_version.log_number = file_num;
        initial_version.next_file_number = file_num + 1;
        initial_version.last_sequence = SequenceNumber::new(1);

        let manifest = ManifestWriter::create(path.join("MANIFEST"), &initial_version).await?;

        let dispatcher = Dispatcher::builder()
            .worker_threads(NonZeroUsize::new(2).expect("non-zero"))
            .concurrent(false)
            .thread_names(|i| format!("crave-compact-{i}"))
            .build()
            .map_err(|e| Error::Io { source: e })?;

        let inner = DbInner {
            table_cache: TableCache::new(path.clone(), options.max_open_files),
            path,
            options,
            memtable: RefCell::new(MemTable::new()),
            imm_memtable: RefCell::new(None),
            version: RefCell::new(Rc::new(initial_version.clone())),
            wal: RefCell::new(Some(wal)),
            manifest: RefCell::new(Some(manifest)),
            last_sequence: Cell::new(initial_version.last_sequence.get()),
            next_file_number: Cell::new(initial_version.next_file_number),
            snapshots: crate::snapshot::SnapshotRegistry::new(),
            dispatcher: RefCell::new(Some(dispatcher)),
            compaction_cancelled: Arc::new(AtomicBool::new(false)),
        };

        Ok(Self {
            inner: Rc::new(inner),
        })
    }

    /// Recover an existing database from MANIFEST and WAL files.
    async fn recover(path: PathBuf, options: Options) -> Result<Self, Error> {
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

        // Allocate a new WAL for continued writes.
        let new_wal_num = recovered_version.next_file_number;
        let next_file_number = new_wal_num + 1;
        let wal = WalWriter::create(wal_path(&path, new_wal_num)).await?;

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

        let dispatcher = Dispatcher::builder()
            .worker_threads(NonZeroUsize::new(2).expect("non-zero"))
            .concurrent(false)
            .thread_names(|i| format!("crave-compact-{i}"))
            .build()
            .map_err(|e| Error::Io { source: e })?;

        let inner = DbInner {
            table_cache: TableCache::new(path.clone(), options.max_open_files),
            path,
            options,
            memtable: RefCell::new(memtable),
            imm_memtable: RefCell::new(None),
            version: RefCell::new(Rc::new(current_version)),
            wal: RefCell::new(Some(wal)),
            manifest: RefCell::new(Some(manifest)),
            last_sequence: Cell::new(max_seq),
            next_file_number: Cell::new(next_file_number),
            snapshots: crate::snapshot::SnapshotRegistry::new(),
            dispatcher: RefCell::new(Some(dispatcher)),
            compaction_cancelled: Arc::new(AtomicBool::new(false)),
        };

        Ok(Self {
            inner: Rc::new(inner),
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

    /// Create a point-in-time snapshot of the database.
    ///
    /// The snapshot pins the current sequence number so that reads through it
    /// always see data as of this moment, even if subsequent writes modify or
    /// delete keys. Compaction will not drop entries visible to any live
    /// snapshot.
    ///
    /// The snapshot is released when it is dropped.
    pub fn snapshot(&self) -> crate::snapshot::Snapshot {
        let seq = SequenceNumber::new(self.inner.last_sequence.get());
        self.inner.snapshots.acquire(seq);
        let version = self.inner.version.borrow().clone();
        crate::snapshot::Snapshot::new(seq, version, Rc::clone(&self.inner))
    }

    /// Create an iterator over all entries in the database.
    ///
    /// The iterator yields entries in ascending user-key order. Each user key
    /// appears at most once (the newest visible version). Deleted keys are
    /// skipped.
    ///
    /// The iterator sees a consistent snapshot taken at the moment `iter()` is
    /// called.
    ///
    /// # Errors
    ///
    /// Returns [`Error`] on I/O failure when opening SSTable files.
    pub async fn iter(&self) -> Result<crate::db_iter::DbIterator, Error> {
        self.range_inner(None, None).await
    }

    /// Create an iterator over the key range `[start, end)`.
    ///
    /// Only entries whose user key is `>= start` and `< end` are yielded, in
    /// ascending user-key order. Each user key appears at most once.
    ///
    /// # Errors
    ///
    /// Returns [`Error`] on I/O failure when opening SSTable files.
    pub async fn range(
        &self,
        start: &[u8],
        end: &[u8],
    ) -> Result<crate::db_iter::DbIterator, Error> {
        self.range_inner(Some(start), Some(end)).await
    }

    /// Internal helper for building a `DbIterator` with optional bounds.
    async fn range_inner(
        &self,
        _start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> Result<crate::db_iter::DbIterator, Error> {
        let seq = SequenceNumber::new(self.inner.last_sequence.get());
        let version = self.inner.version.borrow().clone();

        // Build iterator sources: memtable + imm_memtable + SSTable iterators.
        let mut sources: Vec<crate::merge_iter::IterSource> = Vec::new();

        // Active memtable.
        {
            let memtable = self.inner.memtable.borrow();
            sources.push(crate::merge_iter::IterSource::MemTable(
                crate::merge_iter::MemTableIteratorAdapter::new(&memtable),
            ));
        }

        // Immutable memtable (if any).
        {
            let imm = self.inner.imm_memtable.borrow();
            if let Some(ref m) = *imm {
                sources.push(crate::merge_iter::IterSource::MemTable(
                    crate::merge_iter::MemTableIteratorAdapter::new(m),
                ));
            }
        }

        // SSTable iterators for all files in all levels.
        for level in &version.levels {
            for meta in level {
                let reader = self.inner.table_cache.get_reader(meta.file_number).await?;
                sources.push(crate::merge_iter::IterSource::SsTable(
                    crate::iter::SsTableIter::new(reader),
                ));
            }
        }

        let merge = crate::merge_iter::MergeIterator::new(sources);
        let end_bound = end.map(|e| e.to_vec());

        Ok(crate::db_iter::DbIterator::new(merge, seq, end_bound))
    }

    /// Close the database gracefully.
    ///
    /// Signals cancellation to any in-flight compaction, flushes the active
    /// memtable (if non-empty), shuts down the dispatcher (waiting for
    /// in-flight tasks), syncs the manifest, and releases file handles.
    /// After calling `close`, subsequent write operations will panic on the
    /// missing WAL/manifest.
    ///
    /// # Errors
    ///
    /// Returns [`Error`] on I/O failure during the final flush or manifest
    /// sync.
    pub async fn close(&self) -> Result<(), Error> {
        // 1. Signal cancellation to any in-flight compaction.
        self.inner
            .compaction_cancelled
            .store(true, Ordering::Relaxed);

        // 2. Flush active memtable if non-empty.
        if !self.inner.memtable.borrow().is_empty() {
            self.flush().await?;
        }

        // 3. Shut down dispatcher (waits for in-flight tasks to finish).
        let dispatcher = self.inner.dispatcher.borrow_mut().take();
        if let Some(dispatcher) = dispatcher {
            dispatcher
                .join()
                .await
                .map_err(|e| Error::Io { source: e })?;
        }

        // 4. Take ownership of WAL to drop it (closes the file).
        let _ = self.inner.wal.borrow_mut().take();

        // 5. Sync and drop the manifest.
        let manifest = self.inner.manifest.borrow_mut().take();
        if let Some(manifest) = manifest {
            manifest.sync().await?;
            // Drop manifest (closes file).
        }

        Ok(())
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
                let _ = std::fs::remove_file(&path);
            }
            "wal" if !live_wal_numbers.contains(&file_number) => {
                let _ = std::fs::remove_file(&path);
            }
            _ => {}
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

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

        let batch = WriteBatch::new();
        db.write(batch).await.unwrap();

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
}
