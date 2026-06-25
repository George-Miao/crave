# Manifest (Version Management)

## Purpose

The manifest tracks the current state of the database:

- Which SSTable files exist and at which level
- The current sequence number
- The next file number to assign
- Log of version edits (additions/deletions of files)

This enables atomic state transitions and crash recovery.

## Concepts

### Version

A **Version** is a point-in-time snapshot of the database's file layout:

```rust
/// A snapshot of the database's SSTable layout.
#[derive(Debug, Clone)]
pub struct Version {
    /// SSTables at each level.
    ///
    /// **Invariants** (relied on by the read path):
    /// - **L0** (`levels[0]`): files may have overlapping key ranges. Ordered by
    ///   file number descending (newest first) so point lookups check newest data first.
    /// - **L1..Lmax** (`levels[i]`, i >= 1): files have *non-overlapping* key ranges
    ///   and are sorted by `smallest_key` ascending. This is what lets `get` binary-search
    ///   a level to find the single file whose range covers the key.
    pub levels: Vec<Vec<SsTableMeta>>,
    /// Next file number to assign.
    pub next_file_number: u64,
    /// Current sequence number.
    pub last_sequence: SequenceNumber,
    /// WAL file number for the current memtable.
    pub log_number: u64,
    /// WAL file number for an immutable memtable being flushed (0 if none).
    pub prev_log_number: u64,
}
```

### VersionEdit

A **VersionEdit** describes a delta to apply to a Version:

```rust
/// A set of changes to apply to a Version to produce a new Version.
#[derive(Debug, Clone, Default)]
pub struct VersionEdit {
    /// New files added (from flush or compaction).
    pub new_files: Vec<(usize /* level */, SsTableMeta)>,
    /// Files removed (from compaction).
    pub deleted_files: Vec<(usize /* level */, u64 /* file_number */)>,
    /// Updated sequence number (if changed).
    pub last_sequence: Option<SequenceNumber>,
    /// Updated next file number.
    pub next_file_number: Option<u64>,
    /// Updated log number (active WAL for the current memtable).
    pub log_number: Option<u64>,
    /// Previous log number (WAL for an immutable memtable being flushed).
    /// During a flush-in-progress crash, recovery needs both WALs.
    pub prev_log_number: Option<u64>,
}
```

## Manifest File Format

The manifest is an append-only log of VersionEdits, using the same record format as the WAL.

```mermaid
block-beta
    columns 1
    block:ve0["VersionEdit 0 (initial snapshot)"]
    end
    block:ve1["VersionEdit 1 (flush: add L0 file)"]
    end
    block:ve2["VersionEdit 2 (compaction: add L1 files, remove L0 files)"]
    end
    block:veN["..."]
    end
```

### VersionEdit Encoding

Simple tag-length-value encoding:

```plain
Tag (1 byte) | Payload (variable)

Tags:
  1 = NewFile: level(4) + file_number(8) + file_size(8) + smallest_key + largest_key + entry_count(8)
  2 = DeleteFile: level(4) + file_number(8)
  3 = LastSequence: seq(8)
  4 = NextFileNumber: num(8)
  5 = LogNumber: num(8)
  6 = PrevLogNumber: num(8)
  7 = Snapshot: marks the start of a full version snapshot (used during compaction)
```

## Interface

```rust
pub struct ManifestWriter {
    /// Uses the same record-based writer as WAL.
    writer: RecordWriter,
}

impl ManifestWriter {
    /// Open (or create) the MANIFEST file, acquiring an exclusive flock.
    pub async fn open(path: impl AsRef<Path>, initial: &Version) -> Result<Self>;
    pub async fn add_edit(&mut self, edit: &VersionEdit) -> Result<()>;
    pub async fn sync(&mut self) -> Result<()>;
    /// Compact the manifest in place: append a snapshot record, sync, truncate
    /// preceding records, sync again. Preserves the flock on the same inode.
    pub async fn compact(&mut self, current: &Version) -> Result<()>;
}

pub struct ManifestReader;

impl ManifestReader {
    /// Read all version edits from MANIFEST and reconstruct the current version.
    pub async fn recover(path: impl AsRef<Path>) -> Result<Version>;
}
```

## Manifest File Lifecycle

There is a single `MANIFEST` file in the database directory (no `CURRENT` pointer file). On startup, the database opens `MANIFEST` directly. Exclusive access is enforced via `flock()` on this file, eliminating the need for a separate `LOCK` file.

**Compaction (in-place, preserving flock):** Because `flock()` is tied to the
file *inode*, renaming a new file over `MANIFEST` would release the lock (the
new file is a different inode). Instead, the manifest is compacted **in place**:

1. Append a `Snapshot` tag record containing a full serialization of the current `Version`
2. `fdatasync` to ensure the snapshot is durable
3. `ftruncate` the file to remove all records before the snapshot
4. `fdatasync` again

During recovery, the reader scans for the last `Snapshot` tag and replays only
edits after it. If a crash occurs between steps 2 and 3, the file simply has
redundant older records — recovery still works correctly.

## Multi-WAL During Flush

When a memtable is being flushed, two WAL files may exist simultaneously:

- The **previous** WAL (`prev_log_number`) for the immutable memtable being flushed
- The **current** WAL (`log_number`) for the new active memtable

On recovery, both WALs are replayed in order. After a successful flush, a
`VersionEdit` clears `prev_log_number` and the old WAL file is deleted.

## Durability of File Creation & Rename

Syncing a file's *contents* (`fdatasync`) does not make the file's *existence*
durable — the containing directory entry must also be synced. After any of these
operations, the database directory itself must be opened and `sync_all`'d:

- Creating a new SSTable (after `finish` + content sync, before its `VersionEdit`)
- Creating a new WAL file
- Deleting obsolete SSTable/WAL files (so the deletion is durable)

Without the directory fsync, a crash immediately after a flush "commits" can lose
the new file's directory entry even though its bytes were synced, leaving the
manifest referencing a file that no longer appears in the directory.

> compio note: fsyncing a directory may require opening it as a `File` and
> calling `sync_all`; confirm the platform path during Phase 5.

## Recovery Flow

```mermaid
flowchart TD
    A["1. Open & flock MANIFEST"] --> B["2. Replay edits from last Snapshot tag → Version"]
    B --> C["3. Find WAL files: log_number + prev_log_number"]
    C --> D["4. Replay WALs in order → reconstruct memtable(s)"]
    D --> S["5. last_sequence = max(manifest.last_sequence,\nmax seq seen across all replayed WAL entries)"]
    S --> O["6. Orphan cleanup: delete *.sst / *.wal not referenced\nby the recovered Version (and below next_file_number)"]
    O --> E["7. Database is ready"]
```

### Sequence-Number Reconciliation

The manifest's `last_sequence` reflects only what was durable in the manifest at
the last edit — but the WALs replayed in step 4 contain writes *newer* than that.
After replay, the engine must advance the in-memory counter to
`max(manifest.last_sequence, highest sequence observed in any replayed WAL entry)`.
Resuming sequence assignment from the manifest value alone would reissue numbers
already present in the recovered memtable, breaking MVCC ordering.

### Orphan-File Cleanup

A crash mid-flush or mid-compaction leaves `*.sst` (and stale `*.wal`) files on
disk that the committed `MANIFEST` never references. After rebuilding the
`Version` and identifying the live WALs (`log_number`, `prev_log_number`), the
recovery process enumerates the database directory and **deletes every
`*.sst`/`*.wal` file that is neither referenced by the recovered `Version` nor a
live WAL**. This prevents unbounded disk growth across repeated crashes and
avoids a half-written file later colliding with a reused file number. The
directory is fsynced after the deletions (see above).
