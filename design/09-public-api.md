# Public API

## Interaction Modes

1. **Embedded library** (`cravedb` crate) — link directly into your application. Reads and writes go straight to the database directory via compio async I/O. Exposes the async interface defined below.

2. **Standalone binary** (`cravedb-server`, TBD) — a separate process that wraps the embedded library and exposes it over a wire protocol. Clients communicate via network. Details to be discussed later.

---

## Core Database Handle

Since compio is single-threaded per core, `Db` uses `Rc<DbInner>` with interior mutability (`RefCell`/`Cell`) for mutable state. **All public methods take `&self`** — this allows concurrent reads and writes within the same async task without borrow-checker conflicts.

```rust
/// The main database handle. Cheaply cloneable (shared via `Rc`).
#[derive(Clone)]
pub struct Db {
    inner: Rc<DbInner>,
}

/// Internal state, not exposed publicly.
struct DbInner {
    options: Options,
    memtable: RefCell<MemTable>,
    imm_memtable: RefCell<Option<MemTable>>,
    version: RefCell<Rc<Version>>,
    wal: RefCell<WalWriter>,
    cache: BlockCache,
    // ...
}

impl Db {
    /// Open or create a database at the given path.
    pub async fn open(path: impl AsRef<Path>, options: Options) -> Result<Self, Error>;

    /// Get the value associated with a key.
    /// Returns `Ok(None)` if the key does not exist.
    pub async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, Error>;

    /// Insert or update a key-value pair.
    pub async fn put(&self, key: &[u8], value: &[u8]) -> Result<(), Error>;

    /// Delete a key (writes a tombstone).
    pub async fn delete(&self, key: &[u8]) -> Result<(), Error>;

    /// Apply a batch of operations atomically.
    pub async fn write(&self, batch: WriteBatch) -> Result<(), Error>;

    /// Create a point-in-time snapshot for consistent reads.
    pub fn snapshot(&self) -> Snapshot;

    /// Create an iterator over the entire database (at current sequence).
    pub async fn iter(&self) -> Result<DbIterator, Error>;

    /// Create an iterator over the half-open key range `[start, end)`:
    /// `start` is inclusive, `end` is exclusive. An empty `start` means "from
    /// the first key"; for an unbounded upper end pass a key that sorts after
    /// all others. The scan never yields `end` itself.
    pub async fn range(&self, start: &[u8], end: &[u8]) -> Result<DbIterator, Error>;

    /// Force a memtable flush (for testing/maintenance).
    pub async fn flush(&self) -> Result<(), Error>;

    /// Close the database gracefully.
    pub async fn close(&self) -> Result<(), Error>;
}
```

## WriteBatch

```rust
/// A batch of write operations applied atomically.
pub struct WriteBatch {
    entries: Vec<BatchEntry>,
}

enum BatchEntry {
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
}

impl WriteBatch {
    pub fn new() -> Self;
    pub fn put(&mut self, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>);
    pub fn delete(&mut self, key: impl Into<Vec<u8>>);
    pub fn len(&self) -> usize;
    pub fn is_empty(&self) -> bool;
    pub fn clear(&mut self);
}
```

## Snapshot

```rust
/// A consistent point-in-time view of the database.
///
/// Holds an `Rc<Version>` to prevent the referenced SSTables from being
/// deleted during compaction while this snapshot is alive.
pub struct Snapshot {
    sequence: SequenceNumber,
    /// Pinned version — keeps SSTable files alive via reference counting.
    version: Rc<Version>,
    /// Reference to DB internals for reads.
    inner: Rc<DbInner>,
}

impl Snapshot {
    pub async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, Error>;
    pub async fn iter(&self) -> Result<DbIterator, Error>;
    pub async fn range(&self, start: &[u8], end: &[u8]) -> Result<DbIterator, Error>;
}

impl Drop for Snapshot {
    /// Release this snapshot's pinned sequence so compaction can resume
    /// dropping older versions/tombstones below it.
    fn drop(&mut self) { /* inner.snapshots.release(self.sequence) */ }
}
```

### Snapshot registry & the compaction floor

`DbInner` holds a registry of live snapshot sequences:

```rust
/// Reference-counted multiset of pinned snapshot sequences.
struct SnapshotRegistry {
    /// sequence -> number of live snapshots pinned at that sequence.
    counts: RefCell<BTreeMap<SequenceNumber, usize>>,
}

impl SnapshotRegistry {
    fn acquire(&self, seq: SequenceNumber) { /* counts[seq] += 1 */ }
    fn release(&self, seq: SequenceNumber) { /* counts[seq] -= 1; remove if 0 */ }

    /// Smallest live snapshot sequence, or `last_sequence` if none are live.
    /// This is the floor passed to `CompactionTask::smallest_snapshot`:
    /// versions/tombstones with `seq` below it may be dropped during compaction.
    fn smallest(&self, last_sequence: SequenceNumber) -> SequenceNumber { /* ... */ }
}
```

`snapshot()` calls `acquire`; `Snapshot::drop` calls `release`. Without this
registry the compaction floor cannot be computed, so compaction could never
safely drop any version (see compaction doc, "tombstone & version dropping").

## Iterator

```rust
/// An iterator over database entries.
pub struct DbIterator {
    // merge iterator over memtable + SSTables
}

impl DbIterator {
    /// Advance to the next entry. Returns false if exhausted.
    pub async fn next(&mut self) -> Result<bool, Error>;

    /// Current key (valid after next() returns true).
    pub fn key(&self) -> &[u8];

    /// Current value (valid after next() returns true).
    pub fn value(&self) -> &[u8];

    /// Seek to the first key >= target.
    pub async fn seek(&mut self, target: &[u8]) -> Result<bool, Error>;

    /// Whether the iterator is valid (has a current entry).
    pub fn valid(&self) -> bool;
}
```

## Error Type

```rust
use snafu::Snafu;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("I/O error: {source}"))]
    Io { source: std::io::Error },

    #[snafu(display("Corruption: {message}"))]
    Corruption { message: String },

    #[snafu(display("Invalid argument: {message}"))]
    InvalidArgument { message: String },

    #[snafu(display("Database is closed"))]
    Closed,
}
```

## Usage Example

```rust
use cravedb::{Db, Options, WriteBatch};

#[compio::main]
async fn main() -> Result<(), cravedb::Error> {
    let db = Db::open("./my_database", Options::default()).await?;

    // Point operations (all &self — no mut needed)
    db.put(b"hello", b"world").await?;
    let val = db.get(b"hello").await?;
    assert_eq!(val.as_deref(), Some(b"world".as_slice()));

    // Batch
    let mut batch = WriteBatch::new();
    batch.put(b"key1", b"value1");
    batch.put(b"key2", b"value2");
    batch.delete(b"old_key");
    db.write(batch).await?;

    // Iteration
    let mut iter = db.range(b"key1", b"key3").await?;
    while iter.next().await? {
        println!("{:?} => {:?}", iter.key(), iter.value());
    }

    db.close().await?;
    Ok(())
}
```
