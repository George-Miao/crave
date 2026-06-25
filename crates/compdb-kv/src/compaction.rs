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

use std::path::Path;

use compdb_algo::types::{Entry, Options, SequenceNumber, ValueType};
use compdb_io::sstable::{SsTableMeta, SsTableWriter};

use crate::{
    db::Error,
    iter::SsTableIter,
    merge_iter::{IterSource, MergeIterator},
    table_cache::TableCache,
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

// ---------------------------------------------------------------------------
// pick_compaction
// ---------------------------------------------------------------------------

/// Determine if compaction is needed and return a task.
///
/// Checks L0 count vs trigger, then level sizes vs targets. Returns `None` if
/// no compaction is needed.
pub fn pick_compaction(
    version: &compdb_io::manifest::Version,
    options: &Options,
) -> Option<CompactionTask> {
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
fn pick_l0_compaction(
    version: &compdb_io::manifest::Version,
    _options: &Options,
) -> Option<CompactionTask> {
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
    version: &compdb_io::manifest::Version,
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
fn is_bottom(version: &compdb_io::manifest::Version, target_level: usize) -> bool {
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
// execute_compaction
// ---------------------------------------------------------------------------

/// Execute a compaction task: merge inputs, drop versions/tombstones, write
/// output SSTables.
///
/// Opens iterators over all input files via `table_cache`, merge-sorts them,
/// applies the compaction filter, and writes output SSTables (splitting at
/// [`MAX_OUTPUT_FILE_SIZE`]).
///
/// # Parameters
///
/// - `task`: The compaction task describing inputs and parameters.
/// - `table_cache`: Cache for opening SSTable readers.
/// - `db_path`: Database directory for writing new SSTable files.
/// - `options`: Database options (for SSTable writer configuration).
/// - `file_number_start`: First file number to assign to output files.
///
/// # Errors
///
/// Returns [`Error`] on I/O failure during reads or writes.
pub async fn execute_compaction(
    task: &CompactionTask,
    table_cache: &TableCache,
    db_path: &Path,
    options: &Options,
    file_number_start: u64,
) -> Result<CompactionResult, Error> {
    // 1. Build iterators for all input files.
    let mut sources = Vec::new();

    for meta in &task.source_files {
        let reader = table_cache.get_reader(meta.file_number).await?;
        sources.push(IterSource::SsTable(SsTableIter::new(reader)));
    }
    for meta in &task.target_files {
        let reader = table_cache.get_reader(meta.file_number).await?;
        sources.push(IterSource::SsTable(SsTableIter::new(reader)));
    }

    // 2. Create merge iterator.
    let mut merge_iter = MergeIterator::new(sources);

    // 3. Iterate, filter, and write output SSTables.
    let mut filter = CompactionFilter::new(task.smallest_snapshot, task.is_bottom_level);
    let mut new_files: Vec<SsTableMeta> = Vec::new();
    let mut current_file_number = file_number_start;
    let mut writer: Option<SsTableWriter> = None;

    while let Some(entry) = merge_iter.next().await.map_err(|e| Error::Corruption {
        message: format!("compaction merge iterator error: {e}"),
    })? {
        if !filter.should_keep(&entry) {
            continue;
        }

        // Ensure we have an open writer.
        if writer.is_none() {
            let path = sst_path(db_path, current_file_number);
            let w = SsTableWriter::create(&path, options).await?;
            writer = Some(w);
        }

        let w = writer.as_mut().expect("writer just created");
        w.add(&entry.key, &entry.value).await?;

        // Split if output exceeds max size.
        if w.current_size() >= MAX_OUTPUT_FILE_SIZE {
            let finished_writer = writer.take().expect("writer present");
            let meta = finished_writer.finish(current_file_number).await?;
            new_files.push(meta);
            current_file_number += 1;
        }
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
    use compdb_algo::types::InternalKey;
    use compdb_io::manifest::Version;

    use super::*;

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
}
