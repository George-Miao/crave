# Compaction

## Purpose

Compaction merges SSTables to:

1. Reduce read amplification (fewer files to search)
2. Reclaim space from tombstones and overwritten values
3. Maintain the leveled structure

## Leveled Compaction Strategy

### Level Structure

- **L0**: Receives flushed memtables directly. Files may have overlapping key ranges. Max `l0_compaction_trigger` files.
- **L1..Lmax**: Files within a level have non-overlapping key ranges. Each level is ~10x larger than the previous (configurable via `level_size_multiplier`).

### Target Level Sizes

```plain
L1: 10 MiB (base)
L2: 100 MiB
L3: 1 GiB
L4: 10 GiB
L5: 100 GiB
L6: 1 TiB
```

### Compaction Triggers

1. **L0 → L1**: When L0 file count >= `l0_compaction_trigger`
2. **Li → Li+1**: When level i's total size exceeds its target

### Compaction Process

```plain
1. Pick source level and files to compact
2. Find overlapping files in the target level
3. Merge-sort all selected files
4. Write new SSTable(s) at the target level
5. Update the manifest
6. Delete obsolete files
```

### File Selection

- **L0 compaction**: Pick all L0 files (they overlap), find all L1 files overlapping with the L0 key range
- **Li compaction (i > 0)**: Pick the file with the most "debt" (or round-robin), find overlapping files at Li+1

## Interface

```rust
pub struct CompactionScheduler {
    options: Options,
}

/// Describes a compaction task.
pub struct CompactionTask {
    /// Source level.
    pub source_level: usize,
    /// Files from the source level.
    pub source_files: Vec<SsTableMeta>,
    /// Files from the target level that overlap.
    pub target_files: Vec<SsTableMeta>,
    /// Target level.
    pub target_level: usize,
    /// Smallest live snapshot sequence at the time the task was created
    /// (captured on the main thread from `SnapshotRegistry::smallest`).
    /// Versions/tombstones with `seq` below this floor may be dropped.
    pub smallest_snapshot: SequenceNumber,
    /// Whether `target_level` is the lowest level containing data
    /// (i.e. no level below it could hold an older version of these keys).
    /// Required for the tombstone-drop rule below.
    pub is_bottom_level: bool,
}

impl CompactionScheduler {
    /// Determine if compaction is needed and return the task.
    pub fn pick_compaction(&self, version: &Version) -> Option<CompactionTask>;
}

/// Executes a compaction task by merge-sorting inputs and writing new SSTables.
pub struct CompactionExecutor {
    options: Options,
}

impl CompactionExecutor {
    /// Run the compaction: read inputs, merge, write outputs.
    ///
    /// Takes a pre-allocated range of file numbers (by value, not `&mut u64`)
    /// so this method is `'static`-safe for dispatch to a worker thread.
    /// Returns the new SSTable metadata for the main thread to apply as a `VersionEdit`.
    pub async fn compact(
        &self,
        task: CompactionTask,
        db_path: PathBuf,
        file_numbers: Range<u64>,
    ) -> Result<CompactionResult>;
}

/// Result of a compaction, returned to the main thread.
pub struct CompactionResult {
    /// New SSTables written at the target level.
    pub new_files: Vec<SsTableMeta>,
    /// Input files that are now obsolete (source + target).
    pub deleted_files: Vec<(usize /* level */, u64 /* file_number */)>,
}
```

## Merge Iterator

A key component is the merge iterator that combines multiple sorted iterators.
Because SSTable reads are async (reading blocks requires `await`), the merge
iterator **cannot** implement `std::iter::Iterator`. Instead it uses the same
async-next pattern as `DbIterator`:

```rust
/// Merges multiple sorted async iterators into one sorted stream.
/// Uses a binary heap to efficiently pick the smallest key.
pub struct MergeIterator {
    /// Each source is an async iterator with an async `next()` method.
    /// The heap holds (current_entry, source_index) pairs.
    heap: BinaryHeap<Reverse<HeapEntry>>,
    sources: Vec<Box<dyn AsyncKvIterator>>,
}

/// Trait for async key-value iteration (SSTable iterators, memtable iterators).
pub trait AsyncKvIterator {
    /// Advance to the next entry. Returns `Ok(None)` when exhausted.
    async fn next(&mut self) -> Result<Option<Entry>>;
}
```

## Merge Output: Version & Tombstone Dropping

As the merge iterator yields entries in sorted order, the executor decides for
each entry whether to **keep** or **drop** it. Entries for the same `user_key`
arrive grouped together, newest sequence first (per the comparator). For each
group:

1. **Always keep** the first (newest) entry whose `seq <= smallest_snapshot`,
   plus *every* entry with `seq >= smallest_snapshot` (those are still visible to
   a live snapshot and must survive).

2. **Drop older versions**: once a visible newest version has been emitted for a
   user_key, any subsequent (older) entry of the same user_key with
   `seq < smallest_snapshot` is redundant and is dropped.

3. **Drop tombstones**: a `Delete` entry may be dropped *only if both* hold:
   - its `seq < smallest_snapshot` (no live snapshot needs it), **and**
   - `is_bottom_level` is true (no lower level can contain an older value of this
     key that the tombstone is needed to mask).

   If the tombstone is not at the bottom level, it must be **kept** even though it
   has no value — dropping it would resurrect an older value sitting in a deeper
   level.

> Dropping a tombstone or an old version while either condition is unmet is a
> silent data-corruption bug (deleted/overwritten keys reappear). Both conditions
> are mandatory.

The `smallest_snapshot` floor is captured on the main thread when the task is
built; see [09-public-api.md](09-public-api.md) "Snapshot registry & the
compaction floor".

## Compaction and Async

Compaction runs as a background async task:

- Reads from multiple SSTable files (can leverage `read_at` for parallel block reads in the future)
- Writes sequentially to new SSTable files
- Non-blocking — the database continues serving reads/writes during compaction

## File-Number Allocation

The executor receives a **pre-allocated** `Range<u64>` of file numbers (moved in
by value, see the `compact` signature). The main thread reserves this range
before dispatching and advances its own `next_file_number` past the end of the
range immediately — it does *not* wait for or read back a value from the worker.
`CompactionResult` therefore carries no file-number field; any numbers the worker
left unused are simply skipped (gaps in file numbering are harmless).

## Garbage Collection

After compaction:

1. New version is installed (atomically via manifest)
2. Old SSTable files become unreferenced
3. Unreferenced files are deleted

Files are not deleted until no active iterator or snapshot references them. This
is tracked via `Rc<Version>`: obsolete files go into a pending-deletion set and
are removed only once no live `Rc<Version>` references them (see
[10-read-write-paths.md](10-read-write-paths.md) "File Reference Counting").
