//! Leveled compaction scheduler and executor.
//!
//! This module implements the compaction logic for the LSM-tree:
//! - **Scheduling**: determining when and what to compact
//!   ([`pick_compaction`]).
//! - **Execution**: merge-sorting input files, applying version/tombstone
//!   dropping rules, and writing output SSTables ([`execute_compaction`]).
//!
//! # Compaction triggers
//!
//! - **L0 → L1**: When L0 file count ≥ `l0_compaction_trigger`.
//! - **Li → Li+1**: When level size exceeds target (base 10 MiB × multiplier).
//!
//! # Version/tombstone dropping
//!
//! During compaction, old versions and tombstones are dropped according to the
//! rules implemented in [`CompactionFilter`]. Entries visible to any live
//! snapshot are always preserved.

use std::{
    io,
    path::{Path, PathBuf},
    rc::{Rc, Weak},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use crate::{
    db::Error,
    iter::SsTableIter,
    manifest::Version,
    merge_iter::{IterSource, MergeIterator},
    sstable::{SsTableMeta, SsTableReader, SsTableWriter},
    table_cache::TableCache,
    types::{Entry, Options, SequenceNumber, ValueType},
};

/// Maximum output SSTable size before splitting (2 MiB).
const MAX_OUTPUT_FILE_SIZE: u64 = 2 * 1024 * 1024;

// ---------------------------------------------------------------------------
// CompactionTask
// ---------------------------------------------------------------------------

/// Describes a compaction task to execute.
#[derive(Debug)]
pub struct CompactionTask {
    /// Source level.
    pub source_level: usize,
    /// Files from the source level to compact.
    pub source_files: Vec<SsTableMeta>,
    /// Target level.
    pub target_level: usize,
    /// Files from the target level that overlap with source key range.
    pub target_files: Vec<SsTableMeta>,
    /// Smallest live snapshot sequence. Versions/tombstones with seq below
    /// this may be dropped.
    pub smallest_snapshot: SequenceNumber,
    /// Whether target_level is the lowest level containing data.
    pub is_bottom_level: bool,
}

// ---------------------------------------------------------------------------
// CompactionResult
// ---------------------------------------------------------------------------

/// Result of a compaction, to be applied as a VersionEdit.
#[derive(Debug)]
pub struct CompactionResult {
    /// New SSTables written at the target level.
    pub new_files: Vec<SsTableMeta>,
    /// Input files that are now obsolete: `(level, file_number)`.
    pub deleted_files: Vec<(usize, u64)>,
}

/// Deferred deletion queue for SSTables removed from the current version.
///
/// Every version installed by the database is tracked weakly. An obsolete file
/// remains queued while any live version still references it, or while a table
/// reader is owned outside the cache by an iterator.
#[derive(Debug, Default)]
pub(crate) struct DeferredSstDeletion {
    versions: Vec<Weak<Version>>,
    pending: Vec<(u64, PathBuf)>,
}

impl DeferredSstDeletion {
    /// Create an empty queue tracking the initial database version.
    pub(crate) fn new(version: &Rc<Version>) -> Self {
        Self {
            versions: vec![Rc::downgrade(version)],
            pending: Vec::new(),
        }
    }

    /// Track a newly installed version.
    pub(crate) fn track_version(&mut self, version: &Rc<Version>) {
        self.versions.push(Rc::downgrade(version));
    }

    /// Queue files made obsolete by an installed version edit.
    pub(crate) fn queue(&mut self, db_path: &Path, deleted_files: &[(usize, u64)]) {
        self.pending.extend(
            deleted_files
                .iter()
                .map(|&(_, file_number)| (file_number, sst_path(db_path, file_number))),
        );
    }

    /// Remove every queued file that has no live version or reader pin.
    ///
    /// Successfully removed and already-absent files leave the queue. Failed
    /// removals stay queued so a later explicit cleanup can report or retry
    /// them.
    pub(crate) fn reclaim(&mut self, table_cache: &TableCache) -> io::Result<usize> {
        self.versions.retain(|version| version.strong_count() > 0);
        let mut removed = 0;
        let mut first_error = None;
        let mut index = 0;

        while index < self.pending.len() {
            let (file_number, path) = &self.pending[index];
            let referenced = self.versions.iter().any(|version| {
                version.upgrade().is_some_and(|version| {
                    version
                        .levels
                        .iter()
                        .flatten()
                        .any(|meta| meta.file_number == *file_number)
                })
            });
            if referenced || table_cache.is_pinned(*file_number) {
                index += 1;
                continue;
            }

            table_cache.evict(*file_number);
            match crate::io::remove_file(path) {
                Ok(()) => {
                    table_cache.forget(*file_number);
                    self.pending.swap_remove(index);
                    removed += 1;
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    table_cache.forget(*file_number);
                    self.pending.swap_remove(index);
                    removed += 1;
                }
                Err(error) => {
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                    index += 1;
                }
            }
        }

        match first_error {
            Some(error) => Err(error),
            None => Ok(removed),
        }
    }

    /// Number of files awaiting reclamation.
    #[cfg(test)]
    pub(crate) fn pending_len(&self) -> usize {
        self.pending.len()
    }
}

// ---------------------------------------------------------------------------
// pick_compaction
// ---------------------------------------------------------------------------

/// Determine if compaction is needed and return a task.
///
/// Checks L0 count vs trigger, then level sizes vs targets. Returns `None` if
/// no compaction is needed.
pub fn pick_compaction(version: &Version, options: &Options) -> Option<CompactionTask> {
    // Check L0 trigger.
    let l0_files = &version.levels[0];
    if l0_files.len() >= options.l0_compaction_trigger {
        return pick_l0_compaction(version, options);
    }

    // Check L1+ levels: find the first exceeding its target size.
    for level in 1..version.levels.len().saturating_sub(1) {
        let level_size: u64 = version.levels[level].iter().map(|f| f.file_size).sum();
        let target = level_target_size(level, options);
        if level_size > target {
            return pick_level_compaction(version, level, options);
        }
    }

    None
}

/// Compute the target size for a level.
///
/// L1 base = 10 MiB, each subsequent level is multiplied by
/// `level_size_multiplier`.
fn level_target_size(level: usize, options: &Options) -> u64 {
    let base: u64 = 10 * 1024 * 1024;
    let mut size = base;
    for _ in 1..level {
        size = size.saturating_mul(options.level_size_multiplier as u64);
    }
    size
}

/// Pick an L0 → L1 compaction.
///
/// Takes all L0 files, computes the union key range, and finds all L1 files
/// overlapping that range.
fn pick_l0_compaction(version: &Version, _options: &Options) -> Option<CompactionTask> {
    let l0_files = &version.levels[0];
    if l0_files.is_empty() {
        return None;
    }

    // Compute union key range of all L0 files.
    let mut smallest = &l0_files[0].smallest_key;
    let mut largest = &l0_files[0].largest_key;
    for f in l0_files.iter().skip(1) {
        if f.smallest_key.user_key < smallest.user_key {
            smallest = &f.smallest_key;
        }
        if f.largest_key.user_key > largest.user_key {
            largest = &f.largest_key;
        }
    }

    // Find overlapping L1 files.
    let target_files =
        find_overlapping_files(&version.levels[1], &smallest.user_key, &largest.user_key);

    let is_bottom_level = is_bottom(version, 1);

    Some(CompactionTask {
        source_level: 0,
        source_files: l0_files.clone(),
        target_level: 1,
        target_files,
        smallest_snapshot: SequenceNumber::new(1),
        is_bottom_level,
    })
}

/// Pick a level compaction for the given level.
///
/// Selects the first file in the source level and finds overlapping files in
/// level+1.
fn pick_level_compaction(
    version: &Version,
    level: usize,
    _options: &Options,
) -> Option<CompactionTask> {
    let source_files_all = &version.levels[level];
    if source_files_all.is_empty() {
        return None;
    }

    // Pick the first file (simple strategy; round-robin can be added later).
    let source_file = source_files_all[0].clone();
    let target_level = level + 1;

    let target_files = if target_level < version.levels.len() {
        find_overlapping_files(
            &version.levels[target_level],
            &source_file.smallest_key.user_key,
            &source_file.largest_key.user_key,
        )
    } else {
        Vec::new()
    };

    let is_bottom_level = is_bottom(version, target_level);

    Some(CompactionTask {
        source_level: level,
        source_files: vec![source_file],
        target_level,
        target_files,
        smallest_snapshot: SequenceNumber::new(1),
        is_bottom_level,
    })
}

/// Find all files in `level_files` whose key range overlaps `[smallest,
/// largest]` (user key comparison).
fn find_overlapping_files(
    level_files: &[SsTableMeta],
    smallest_user_key: &[u8],
    largest_user_key: &[u8],
) -> Vec<SsTableMeta> {
    level_files
        .iter()
        .filter(|f| {
            // Overlap: file.largest >= query.smallest AND file.smallest <=
            // query.largest
            f.largest_key.user_key.as_slice() >= smallest_user_key
                && f.smallest_key.user_key.as_slice() <= largest_user_key
        })
        .cloned()
        .collect()
}

/// Check whether `target_level` is the lowest level containing data (or any
/// level below it is empty).
fn is_bottom(version: &Version, target_level: usize) -> bool {
    for level in (target_level + 1)..version.levels.len() {
        if !version.levels[level].is_empty() {
            return false;
        }
    }
    true
}

// ---------------------------------------------------------------------------
// CompactionFilter
// ---------------------------------------------------------------------------

/// Applies version/tombstone dropping rules during compaction.
///
/// For each entry from the merged iterator, determines whether it should be
/// kept in the output or dropped.
struct CompactionFilter {
    /// Smallest live snapshot sequence. Entries with seq below this that are
    /// not the newest for their user key may be dropped.
    smallest_snapshot: SequenceNumber,
    /// Whether the target level is the bottommost level with data.
    is_bottom_level: bool,
    /// The previous user key seen.
    prev_user_key: Vec<u8>,
    /// Whether we have seen any entry for the current user key.
    has_current_user_key: bool,
    /// Whether we've emitted a visible entry for the current user key
    /// (one with seq >= smallest_snapshot, or the first entry below it).
    visible_emitted: bool,
}

impl CompactionFilter {
    /// Create a new compaction filter.
    fn new(smallest_snapshot: SequenceNumber, is_bottom_level: bool) -> Self {
        Self {
            smallest_snapshot,
            is_bottom_level,
            prev_user_key: Vec::new(),
            has_current_user_key: false,
            visible_emitted: false,
        }
    }

    /// Determine whether the given entry should be kept in compaction output.
    fn should_keep(&mut self, entry: &Entry) -> bool {
        let user_key = &entry.key.user_key;

        // New user key group?
        if !self.has_current_user_key || *user_key != self.prev_user_key {
            self.prev_user_key = user_key.clone();
            self.has_current_user_key = true;
            self.visible_emitted = false;
        }

        let seq = entry.key.sequence;

        // Entries visible to a snapshot are always kept.
        if seq >= self.smallest_snapshot {
            self.visible_emitted = true;
            return true;
        }

        // seq < smallest_snapshot from here on.

        // If we've already emitted a visible entry for this user key, this is
        // an older version → drop.
        if self.visible_emitted {
            return false;
        }

        // This is the first entry below the snapshot for this user key.
        // It's the "effective" value visible to readers without a snapshot.
        self.visible_emitted = true;

        // If it's a tombstone at the bottom level, we can drop it — there's
        // nothing below that could be unmasked.
        if entry.key.value_type == ValueType::Delete && self.is_bottom_level {
            return false;
        }

        true
    }
}

// ---------------------------------------------------------------------------
// execute_compaction_standalone (worker-thread variant)
// ---------------------------------------------------------------------------

/// Execute compaction on a worker thread without a shared `TableCache`.
///
/// Opens input SSTable files directly from paths (each worker thread has its
/// own compio runtime), merge-sorts entries, applies the compaction filter, and
/// writes output SSTables. Checks `cancelled` periodically (after each output
/// SSTable is finished) and returns early if set.
///
/// # Parameters
///
/// - `task`: The compaction task describing inputs and parameters.
/// - `db_path`: Database directory for reading input and writing output files.
/// - `options`: Database options (for SSTable writer configuration).
/// - `file_number_start`: First file number to assign to output files.
/// - `cancelled`: Shared cancellation flag; checked after each output file.
///
/// # Errors
///
/// Returns [`Error`] on I/O failure during reads or writes, or if cancelled
/// mid-compaction (in which case partially written files are left for cleanup).
pub async fn execute_compaction_standalone(
    task: CompactionTask,
    db_path: PathBuf,
    options: Options,
    file_number_start: u64,
    cancelled: Arc<AtomicBool>,
) -> Result<CompactionResult, Error> {
    // 1. Open iterators for all input files directly from disk.
    //
    // TODO: Use `AsyncReadMultiAt` for streaming sequential block reads during
    // compaction. This would issue a single SQE per file and receive a stream
    // of buffers as data becomes available, reducing syscall overhead for the
    // sequential read pattern in compaction. Currently each block read is a
    // separate `read_at` call.
    let mut sources = Vec::new();

    for meta in &task.source_files {
        let path = sst_path(&db_path, meta.file_number);
        let reader = Rc::new(SsTableReader::open(&path).await?);
        sources.push(IterSource::SsTable(SsTableIter::new(reader)));
    }
    for meta in &task.target_files {
        let path = sst_path(&db_path, meta.file_number);
        let reader = Rc::new(SsTableReader::open(&path).await?);
        sources.push(IterSource::SsTable(SsTableIter::new(reader)));
    }

    // 2. Create merge iterator.
    let mut merge_iter = MergeIterator::new(sources);

    // 3. Iterate, filter, and write output SSTables.
    let mut filter = CompactionFilter::new(task.smallest_snapshot, task.is_bottom_level);
    let mut new_files: Vec<SsTableMeta> = Vec::new();
    let mut current_file_number = file_number_start;
    let mut writer: Option<SsTableWriter> = None;
    let mut last_output_user_key: Option<Vec<u8>> = None;
    let mut was_cancelled = false;

    while let Some(entry) = merge_iter.next().await.map_err(|e| Error::Corruption {
        message: format!("compaction merge iterator error: {e}"),
    })? {
        // Check cancellation before processing more entries.
        if cancelled.load(Ordering::Relaxed) {
            was_cancelled = true;
            break;
        }

        if !filter.should_keep(&entry) {
            continue;
        }

        // Split only between user-key groups. A group may make one output file
        // exceed the target, but keeping it intact prevents overlapping file
        // boundaries and preserves point/range lookup assumptions.
        let starts_new_user_key = last_output_user_key
            .as_deref()
            .is_some_and(|last| last != entry.key.user_key.as_slice());
        let should_split = writer.as_ref().is_some_and(|current| {
            starts_new_user_key && current.current_size() >= MAX_OUTPUT_FILE_SIZE
        });
        if should_split {
            let Some(finished_writer) = writer.take() else {
                return Err(Error::Corruption {
                    message: "compaction output writer disappeared before split".to_string(),
                });
            };
            let meta = finished_writer.finish(current_file_number).await?;
            new_files.push(meta);
            current_file_number += 1;

            // Check cancellation after finishing each output file.
            if cancelled.load(Ordering::Relaxed) {
                was_cancelled = true;
                break;
            }
        }

        // Ensure we have an open writer.
        if writer.is_none() {
            let path = sst_path(&db_path, current_file_number);
            writer = Some(SsTableWriter::create(&path, &options).await?);
        }

        let Some(current_writer) = writer.as_mut() else {
            return Err(Error::Corruption {
                message: "compaction output writer was not created".to_string(),
            });
        };
        current_writer.add(&entry.key, &entry.value).await?;
        last_output_user_key = Some(entry.key.user_key.clone());
    }

    // On cancellation, clean up any partial output files and return a no-op
    // result so the caller does not delete input files without replacements.
    if was_cancelled {
        // Drop the in-progress writer (discards incomplete file).
        drop(writer);
        // Remove any fully-written output files.
        for meta in &new_files {
            let path = sst_path(&db_path, meta.file_number);
            let _ = std::fs::remove_file(&path);
        }
        return Ok(CompactionResult {
            new_files: Vec::new(),
            deleted_files: Vec::new(),
        });
    }

    // Finish the last writer if it has data.
    if let Some(w) = writer.take() {
        let meta = w.finish(current_file_number).await?;
        new_files.push(meta);
    }

    // 4. Build deleted_files list from inputs.
    let mut deleted_files: Vec<(usize, u64)> = Vec::new();
    for meta in &task.source_files {
        deleted_files.push((task.source_level, meta.file_number));
    }
    for meta in &task.target_files {
        deleted_files.push((task.target_level, meta.file_number));
    }

    Ok(CompactionResult {
        new_files,
        deleted_files,
    })
}

/// Format an SSTable file path.
fn sst_path(db_path: &Path, file_number: u64) -> std::path::PathBuf {
    db_path.join(format!("{:06}.sst", file_number))
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{manifest::Version, types::InternalKey};

    /// Helper to build an SsTableMeta with the given parameters.
    fn make_meta(file_number: u64, file_size: u64, smallest: &[u8], largest: &[u8]) -> SsTableMeta {
        SsTableMeta {
            file_number,
            file_size,
            smallest_key: InternalKey {
                user_key: smallest.to_vec(),
                sequence: SequenceNumber::new(1),
                value_type: ValueType::Put,
            },
            largest_key: InternalKey {
                user_key: largest.to_vec(),
                sequence: SequenceNumber::new(1),
                value_type: ValueType::Put,
            },
            entry_count: 10,
        }
    }

    #[test]
    fn pick_compaction_l0_trigger() {
        let mut version = Version::new(7);
        let opts = Options {
            l0_compaction_trigger: 4,
            ..Options::default()
        };

        // Add 4 L0 files.
        for i in 1..=4 {
            version.levels[0].push(make_meta(i, 1000, b"a", b"z"));
        }

        let task = pick_compaction(&version, &opts);
        assert!(task.is_some());
        let task = task.unwrap();
        assert_eq!(task.source_level, 0);
        assert_eq!(task.target_level, 1);
        assert_eq!(task.source_files.len(), 4);
    }

    #[test]
    fn pick_compaction_none() {
        let mut version = Version::new(7);
        let opts = Options {
            l0_compaction_trigger: 4,
            ..Options::default()
        };

        // Only 2 L0 files — below trigger.
        version.levels[0].push(make_meta(1, 1000, b"a", b"m"));
        version.levels[0].push(make_meta(2, 1000, b"n", b"z"));

        let task = pick_compaction(&version, &opts);
        assert!(task.is_none());
    }

    #[test]
    fn pick_compaction_level_size_trigger() {
        let mut version = Version::new(7);
        let opts = Options {
            l0_compaction_trigger: 100, // high to avoid L0 trigger
            level_size_multiplier: 10,
            ..Options::default()
        };

        // L1 target is 10 MiB. Put 11 MiB worth of files.
        let file_size = 6 * 1024 * 1024; // 6 MiB each
        version.levels[1].push(make_meta(1, file_size, b"a", b"m"));
        version.levels[1].push(make_meta(2, file_size, b"n", b"z"));

        let task = pick_compaction(&version, &opts);
        assert!(task.is_some());
        let task = task.unwrap();
        assert_eq!(task.source_level, 1);
        assert_eq!(task.target_level, 2);
    }

    #[test]
    fn compaction_filter_keeps_newest() {
        let mut filter = CompactionFilter::new(SequenceNumber::new(5), false);

        let entry = Entry {
            key: InternalKey {
                user_key: b"key".to_vec(),
                sequence: SequenceNumber::new(10),
                value_type: ValueType::Put,
            },
            value: b"val".to_vec(),
        };

        assert!(filter.should_keep(&entry));
    }

    #[test]
    fn compaction_filter_drops_old_versions() {
        let mut filter = CompactionFilter::new(SequenceNumber::new(5), false);

        // First entry: seq 10 >= snapshot 5 → keep.
        let e1 = Entry {
            key: InternalKey {
                user_key: b"key".to_vec(),
                sequence: SequenceNumber::new(10),
                value_type: ValueType::Put,
            },
            value: b"new".to_vec(),
        };
        assert!(filter.should_keep(&e1));

        // Second entry: same user key, seq 3 < snapshot 5, visible already
        // emitted → drop.
        let e2 = Entry {
            key: InternalKey {
                user_key: b"key".to_vec(),
                sequence: SequenceNumber::new(3),
                value_type: ValueType::Put,
            },
            value: b"old".to_vec(),
        };
        assert!(!filter.should_keep(&e2));
    }

    #[test]
    fn compaction_filter_drops_tombstone_at_bottom() {
        let mut filter = CompactionFilter::new(SequenceNumber::new(5), true);

        // Delete entry at seq 3 < snapshot, bottom level → drop.
        let entry = Entry {
            key: InternalKey {
                user_key: b"key".to_vec(),
                sequence: SequenceNumber::new(3),
                value_type: ValueType::Delete,
            },
            value: Vec::new(),
        };
        assert!(!filter.should_keep(&entry));
    }

    #[test]
    fn compaction_filter_keeps_tombstone_not_bottom() {
        let mut filter = CompactionFilter::new(SequenceNumber::new(5), false);

        // Delete entry at seq 3 < snapshot, NOT bottom level → keep
        // (tombstone might still mask entries below).
        let entry = Entry {
            key: InternalKey {
                user_key: b"key".to_vec(),
                sequence: SequenceNumber::new(3),
                value_type: ValueType::Delete,
            },
            value: Vec::new(),
        };
        assert!(filter.should_keep(&entry));
    }

    #[test]
    fn compaction_filter_new_user_key_resets() {
        let mut filter = CompactionFilter::new(SequenceNumber::new(5), false);

        // First key group.
        let e1 = Entry {
            key: InternalKey {
                user_key: b"aaa".to_vec(),
                sequence: SequenceNumber::new(10),
                value_type: ValueType::Put,
            },
            value: b"v1".to_vec(),
        };
        assert!(filter.should_keep(&e1));

        // Old version of "aaa" → drop.
        let e2 = Entry {
            key: InternalKey {
                user_key: b"aaa".to_vec(),
                sequence: SequenceNumber::new(2),
                value_type: ValueType::Put,
            },
            value: b"v0".to_vec(),
        };
        assert!(!filter.should_keep(&e2));

        // New key group "bbb" → keep.
        let e3 = Entry {
            key: InternalKey {
                user_key: b"bbb".to_vec(),
                sequence: SequenceNumber::new(3),
                value_type: ValueType::Put,
            },
            value: b"vb".to_vec(),
        };
        assert!(filter.should_keep(&e3));
    }

    #[test]
    fn level_target_sizes() {
        let opts = Options {
            level_size_multiplier: 10,
            ..Options::default()
        };

        // L1 = 10 MiB
        assert_eq!(level_target_size(1, &opts), 10 * 1024 * 1024);
        // L2 = 100 MiB
        assert_eq!(level_target_size(2, &opts), 100 * 1024 * 1024);
        // L3 = 1000 MiB
        assert_eq!(level_target_size(3, &opts), 1000 * 1024 * 1024);
    }

    #[test]
    fn find_overlapping_files_basic() {
        let files = vec![
            make_meta(1, 100, b"a", b"d"),
            make_meta(2, 100, b"e", b"h"),
            make_meta(3, 100, b"i", b"l"),
            make_meta(4, 100, b"m", b"p"),
        ];

        // Query range [c, f] should overlap files 1 (a-d) and 2 (e-h).
        let result = find_overlapping_files(&files, b"c", b"f");
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].file_number, 1);
        assert_eq!(result[1].file_number, 2);
    }

    #[test]
    fn is_bottom_level_check() {
        let mut version = Version::new(7);
        // Only L0 and L1 have data.
        version.levels[0].push(make_meta(1, 100, b"a", b"z"));
        version.levels[1].push(make_meta(2, 100, b"a", b"z"));

        // L1 is bottom because L2..L6 are empty.
        assert!(is_bottom(&version, 1));
        // L0 is not bottom because L1 has data.
        assert!(!is_bottom(&version, 0));
    }

    // -----------------------------------------------------------------------
    // execute_compaction_standalone tests
    // -----------------------------------------------------------------------

    fn test_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "cravedb_compact_test_{}_{}",
            std::process::id(),
            name
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create test dir");
        dir
    }

    /// Write an SSTable with the given entries and return its metadata.
    async fn write_test_sst(
        dir: &Path,
        file_number: u64,
        entries: &[(Vec<u8>, SequenceNumber, ValueType, Vec<u8>)],
    ) -> SsTableMeta {
        let path = sst_path(dir, file_number);
        let opts = Options::default();
        let mut writer = SsTableWriter::create(&path, &opts)
            .await
            .expect("create writer");
        for (user_key, seq, vt, value) in entries {
            let key = InternalKey {
                user_key: user_key.clone(),
                sequence: *seq,
                value_type: *vt,
            };
            writer.add(&key, value).await.expect("add entry");
        }
        writer.finish(file_number).await.expect("finish writer")
    }

    #[compio::test]
    async fn standalone_compaction_basic() {
        let dir = test_dir("standalone_basic");

        // Write two input SSTables with overlapping key ranges.
        let meta1 = write_test_sst(
            &dir,
            1,
            &[
                (
                    b"a".to_vec(),
                    SequenceNumber::new(1),
                    ValueType::Put,
                    b"v1".to_vec(),
                ),
                (
                    b"c".to_vec(),
                    SequenceNumber::new(2),
                    ValueType::Put,
                    b"v2".to_vec(),
                ),
            ],
        )
        .await;
        let meta2 = write_test_sst(
            &dir,
            2,
            &[
                (
                    b"b".to_vec(),
                    SequenceNumber::new(3),
                    ValueType::Put,
                    b"v3".to_vec(),
                ),
                (
                    b"d".to_vec(),
                    SequenceNumber::new(4),
                    ValueType::Put,
                    b"v4".to_vec(),
                ),
            ],
        )
        .await;

        let task = CompactionTask {
            source_level: 0,
            source_files: vec![meta1],
            target_level: 1,
            target_files: vec![meta2],
            smallest_snapshot: SequenceNumber::new(1),
            is_bottom_level: true,
        };

        let cancelled = Arc::new(AtomicBool::new(false));
        let result =
            execute_compaction_standalone(task, dir.clone(), Options::default(), 10, cancelled)
                .await
                .expect("compaction should succeed");

        // Should produce at least one output file.
        assert!(!result.new_files.is_empty());
        // Should mark both input files as deleted.
        assert_eq!(result.deleted_files.len(), 2);
        assert!(result.deleted_files.contains(&(0, 1)));
        assert!(result.deleted_files.contains(&(1, 2)));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn standalone_compaction_keeps_user_key_groups_in_output_files() {
        let dir = test_dir("standalone_grouped_outputs");
        let large_value = vec![b'x'; 512 * 1024];
        let mut entries = Vec::new();
        for user_key in [b"a".as_slice(), b"b", b"c", b"d"] {
            for sequence in (1..=5).rev() {
                let mut value = large_value.clone();
                value[0] = user_key[0];
                value[1] = u8::try_from(sequence).expect("test sequence number must fit in a u8");
                entries.push((
                    user_key.to_vec(),
                    SequenceNumber::new(sequence),
                    ValueType::Put,
                    value,
                ));
            }
        }
        let input = write_test_sst(&dir, 1, &entries).await;
        let task = CompactionTask {
            source_level: 0,
            source_files: vec![input],
            target_level: 1,
            target_files: Vec::new(),
            smallest_snapshot: SequenceNumber::new(1),
            is_bottom_level: false,
        };

        let result = execute_compaction_standalone(
            task,
            dir.clone(),
            Options::default(),
            10,
            Arc::new(AtomicBool::new(false)),
        )
        .await
        .expect("compaction should succeed");
        assert!(
            result.new_files.len() >= 3,
            "expected several output files, got {}",
            result.new_files.len(),
        );

        for boundary in result.new_files.windows(2) {
            assert_ne!(
                boundary[0].largest_key.user_key, boundary[1].smallest_key.user_key,
                "output boundary divided one user key",
            );
        }

        let start = InternalKey::lookup_key(b"b".to_vec(), SequenceNumber::new(5));
        let mut sources = Vec::new();
        for meta in &result.new_files {
            let path = sst_path(&dir, meta.file_number);
            let reader = Rc::new(
                SsTableReader::open(&path)
                    .await
                    .expect("open compaction output"),
            );
            sources.push(IterSource::SsTable(SsTableIter::bounded(
                reader,
                Some(&start),
                Some(b"d"),
            )));
        }
        let mut merged = MergeIterator::new(sources);
        let mut range = Vec::new();
        let mut previous_user_key = None;
        while let Some(entry) = merged.next().await.expect("read compaction output") {
            assert!(entry.key.user_key.as_slice() >= b"b".as_slice());
            assert!(entry.key.user_key.as_slice() < b"d".as_slice());
            if previous_user_key.as_deref() == Some(entry.key.user_key.as_slice()) {
                continue;
            }
            previous_user_key = Some(entry.key.user_key.clone());
            range.push((entry.key.user_key, entry.key.sequence, entry.value[1]));
        }
        assert_eq!(
            range,
            vec![
                (b"b".to_vec(), SequenceNumber::new(5), 5),
                (b"c".to_vec(), SequenceNumber::new(5), 5),
            ],
        );

        let meta = result
            .new_files
            .iter()
            .find(|meta| {
                meta.smallest_key.user_key.as_slice() <= b"b".as_slice()
                    && meta.largest_key.user_key.as_slice() >= b"b".as_slice()
            })
            .expect("output containing b");
        let reader = SsTableReader::open(sst_path(&dir, meta.file_number))
            .await
            .expect("open point lookup output");
        let lookup = InternalKey::lookup_key(b"b".to_vec(), SequenceNumber::new(5));
        let point = reader.get(&lookup).await.expect("point lookup");
        assert_eq!(
            point,
            crate::types::LookupResult::Found(entries[5].3.clone())
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn standalone_compaction_cancelled_immediately() {
        let dir = test_dir("standalone_cancel");

        // Write an input SSTable.
        let meta = write_test_sst(
            &dir,
            1,
            &[
                (
                    b"a".to_vec(),
                    SequenceNumber::new(1),
                    ValueType::Put,
                    b"v1".to_vec(),
                ),
                (
                    b"b".to_vec(),
                    SequenceNumber::new(2),
                    ValueType::Put,
                    b"v2".to_vec(),
                ),
            ],
        )
        .await;

        let task = CompactionTask {
            source_level: 0,
            source_files: vec![meta],
            target_level: 1,
            target_files: vec![],
            smallest_snapshot: SequenceNumber::new(1),
            is_bottom_level: true,
        };

        // Set cancelled before running.
        let cancelled = Arc::new(AtomicBool::new(true));
        let result =
            execute_compaction_standalone(task, dir.clone(), Options::default(), 10, cancelled)
                .await
                .expect("compaction should succeed even when cancelled");

        // Cancelled immediately — returns a no-op result so the caller does
        // not delete input files without replacements.
        assert!(result.new_files.is_empty());
        assert!(result.deleted_files.is_empty());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn deferred_deletion_waits_for_last_version_pin() {
        let dir = test_dir("deferred_version");
        let file_number = 7;
        let path = sst_path(&dir, file_number);
        std::fs::write(&path, b"old table").expect("create obsolete table");

        let mut version = Version::new(3);
        version.levels[0].push(make_meta(file_number, 9, b"a", b"z"));
        let version = Rc::new(version);
        let mut deferred = DeferredSstDeletion::new(&version);
        deferred.queue(&dir, &[(0, file_number)]);
        let cache = TableCache::new(dir.clone(), 4);

        assert_eq!(deferred.reclaim(&cache).expect("defer pinned file"), 0);
        assert!(path.exists());
        assert_eq!(deferred.pending_len(), 1);

        drop(version);
        assert_eq!(deferred.reclaim(&cache).expect("reclaim unpinned file"), 1);
        assert!(!path.exists());
        assert_eq!(deferred.pending_len(), 0);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn deferred_deletion_reports_and_retries_io_failure() {
        let dir = test_dir("deferred_error");
        let file_number = 8;
        let path = sst_path(&dir, file_number);
        std::fs::write(&path, b"obsolete table").expect("create obsolete table");

        let version = Rc::new(Version::new(3));
        let mut deferred = DeferredSstDeletion::new(&version);
        deferred.queue(&dir, &[(0, file_number)]);
        let cache = TableCache::new(dir.clone(), 4);

        crate::io::fault::fail_next_delete();
        assert!(deferred.reclaim(&cache).is_err());
        assert!(path.exists());
        assert_eq!(deferred.pending_len(), 1);

        assert_eq!(deferred.reclaim(&cache).expect("retry deletion"), 1);
        assert!(!path.exists());
        assert_eq!(deferred.pending_len(), 0);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
