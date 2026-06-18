# MemTable

## Purpose

The memtable is an in-memory sorted data structure that buffers writes before they are flushed to SSTables on disk. It provides fast point lookups and range scans over recently written data.

## Data Structure: Skip List

Use a skip list because:

- O(log n) insert, lookup, and ordered iteration
- No rebalancing needed (simpler than B-tree for in-memory use)
- Good cache locality for sequential scans
- Well-suited for concurrent reads during flush (immutable snapshot)

## Interface

```rust
/// Result of a point lookup in the memtable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LookupResult {
    /// Key was found with a value.
    Found(Vec<u8>),
    /// Key was explicitly deleted (tombstone).
    Deleted,
    /// Key was not found in this memtable.
    NotFound,
}

pub struct MemTable {
    /// The underlying skip list storing entries.
    entries: SkipList<InternalKey, Vec<u8>>,
    /// Approximate memory usage in bytes.
    approximate_size: Cell<usize>,
}

impl MemTable {
    /// Create a new empty memtable.
    pub fn new() -> Self;

    /// Insert a key-value pair. For deletes, value is empty and type is Delete.
    ///
    /// Takes `&self` (not `&mut self`) because the DB handle uses `Rc<DbInner>`
    /// with interior mutability. The skip list uses an internal arena that
    /// supports insert-only mutation through shared references.
    pub fn insert(&self, key: InternalKey, value: Vec<u8>);

    /// Look up the latest value for a user key at or below a given sequence number.
    ///
    /// Returns an **owned** `LookupResult` (with `Vec<u8>` for found values).
    /// This is required because the memtable lives inside a `RefCell` in `DbInner`;
    /// you cannot return a reference borrowed from inside a `RefCell::borrow()` guard
    /// — the guard drops at the end of scope, invalidating any interior reference.
    pub fn get(&self, user_key: &[u8], sequence: SequenceNumber) -> LookupResult;

    /// Returns an iterator over all entries in sorted order.
    pub fn iter(&self) -> MemTableIter<'_>;

    /// Approximate memory usage in bytes.
    pub fn approximate_size(&self) -> usize;

    /// Number of entries.
    pub fn len(&self) -> usize;

    pub fn is_empty(&self) -> bool;
}
```

## Skip List Implementation

We use an **arena-based** skip list to avoid the `Box<Node>` ownership problem
(a skip list requires multiple predecessors at different levels to point at the
same successor — `Box` enforces unique ownership, which can only express a tree).

The arena (`Vec<Node>`) owns all nodes; links are `usize` indices into the arena.
This is safe (no `unsafe`), `'static`-friendly for compio's owned-buffer I/O,
and avoids reference-counting overhead.

```rust
/// A probabilistic skip list with max height 12, backed by an arena.
pub(crate) struct SkipList<K: Ord, V> {
    /// Arena owning all nodes. Index 0 is the head sentinel.
    arena: Vec<Node<K, V>>,
    len: usize,
    max_height: usize,
    // Random number generator for level assignment
}

/// Index into `SkipList::arena`. `usize::MAX` represents "no next node."
type NodeIdx = usize;

struct Node<K, V> {
    key: Option<K>,   // None for head sentinel
    value: Option<V>, // None for head sentinel
    /// Next pointers per level — indices into the arena.
    next: Vec<NodeIdx>,
}
```

Insert is append-only (new node pushed to end of `arena`, predecessors' `next`
entries updated). This allows `insert(&self)` through interior mutability
(`RefCell<Vec<Node>>` or `UnsafeCell` with single-writer invariant).

## RefCell Invariant

**The `RefCell` borrow guard on the memtable must NEVER be held across an `.await` point.**

Since compio is single-threaded, async tasks interleave at `.await` boundaries.
If a `Ref` or `RefMut` guard is alive when the task yields, another task (e.g. a
flush) attempting to borrow the same `RefCell` will panic with `BorrowMutError`
at runtime. The correct pattern:

```rust
// CORRECT: borrow is dropped before await
let result = self.inner.memtable.borrow().get(user_key, seq);
// guard is dropped here
let block = self.read_sstable(handle).await; // safe to await
```

```rust
// WRONG: guard lives across await — compiles but panics at runtime
let guard = self.inner.memtable.borrow();
let result = guard.get(user_key, seq);
let block = self.read_sstable(handle).await; // BorrowMutError if flush interleaves
```

This applies equally to the block cache and version `RefCell`s.

## Lifecycle

1. **Active MemTable**: Accepts writes (one at a time, single-writer model)
2. **Immutable MemTable**: When active reaches `memtable_size`, it becomes immutable
3. **Flush**: Immutable memtable is written to an SSTable (L0)
4. **Discard**: After flush completes and WAL is truncated, memtable is dropped

## Memory Accounting

Track approximate size on each insert:

```plain
size += key.user_key.len() + 8 (trailer) + value.len() + skip_list_overhead (~96 bytes per entry)
```

When `approximate_size >= options.memtable_size`, trigger a switch to a new active memtable.
