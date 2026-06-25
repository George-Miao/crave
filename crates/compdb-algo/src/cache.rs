//! LRU block cache for SSTable data blocks.
//!
//! Provides a bounded, in-memory cache that evicts the least-recently-used
//! blocks when capacity is exceeded. Uses interior mutability ([`RefCell`]) so
//! that both [`BlockCache::get`] and [`BlockCache::insert`] take `&self`.
//!
//! The implementation uses an arena-indexed doubly-linked list for O(1) LRU
//! operations (promotion, eviction) combined with a [`HashMap`] for O(1)
//! lookups by key.

use std::{cell::RefCell, collections::HashMap};

use crate::types::Block;

// ---------------------------------------------------------------------------
// CacheKey
// ---------------------------------------------------------------------------

/// Uniquely identifies a block within the database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CacheKey {
    /// The SSTable file number.
    pub file_number: u64,
    /// The block offset within the file.
    pub block_offset: u64,
}

// ---------------------------------------------------------------------------
// Internal node
// ---------------------------------------------------------------------------

/// Sentinel value indicating "no link" in the doubly-linked list.
const NONE: usize = usize::MAX;

/// A node in the arena-backed doubly-linked list.
struct LruNode {
    key: CacheKey,
    block: Block,
    /// Estimated memory cost of this entry (used for capacity accounting).
    size: usize,
    /// Index of the more-recently-used node, or [`NONE`].
    prev: usize,
    /// Index of the less-recently-used node, or [`NONE`].
    next: usize,
}

// ---------------------------------------------------------------------------
// CacheInner
// ---------------------------------------------------------------------------

/// The mutable interior of the block cache.
struct CacheInner {
    /// Maximum total size in bytes.
    capacity: usize,
    /// Current total size in bytes.
    current_size: usize,
    /// Map from cache key to arena index.
    map: HashMap<CacheKey, usize>,
    /// Arena of nodes.
    nodes: Vec<Option<LruNode>>,
    /// Head of list (most-recently-used). [`NONE`] when empty.
    head: usize,
    /// Tail of list (least-recently-used). [`NONE`] when empty.
    tail: usize,
    /// Reusable arena slots (indices of `None` entries in `nodes`).
    free_list: Vec<usize>,
}

impl CacheInner {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            current_size: 0,
            map: HashMap::new(),
            nodes: Vec::new(),
            head: NONE,
            tail: NONE,
            free_list: Vec::new(),
        }
    }

    /// Detach a node from the linked list without removing it from the arena.
    fn detach(&mut self, idx: usize) {
        let (prev, next) = {
            let node = self.nodes[idx].as_ref().expect("detach on live node");
            (node.prev, node.next)
        };

        if prev != NONE {
            self.nodes[prev].as_mut().expect("prev is live").next = next;
        } else {
            self.head = next;
        }

        if next != NONE {
            self.nodes[next].as_mut().expect("next is live").prev = prev;
        } else {
            self.tail = prev;
        }

        let node = self.nodes[idx].as_mut().expect("detach on live node");
        node.prev = NONE;
        node.next = NONE;
    }

    /// Push a node to the front (MRU position) of the list.
    fn push_front(&mut self, idx: usize) {
        let node = self.nodes[idx].as_mut().expect("push_front on live node");
        node.prev = NONE;
        node.next = self.head;

        if self.head != NONE {
            self.nodes[self.head].as_mut().expect("head is live").prev = idx;
        }

        self.head = idx;

        if self.tail == NONE {
            self.tail = idx;
        }
    }

    /// Allocate a slot in the arena, reusing a free slot if available.
    fn alloc(&mut self, node: LruNode) -> usize {
        if let Some(idx) = self.free_list.pop() {
            self.nodes[idx] = Some(node);
            idx
        } else {
            let idx = self.nodes.len();
            self.nodes.push(Some(node));
            idx
        }
    }

    /// Remove a node entirely: detach from list, remove from map, free slot.
    fn remove(&mut self, idx: usize) {
        self.detach(idx);
        let node = self.nodes[idx].take().expect("remove on live node");
        self.current_size -= node.size;
        self.map.remove(&node.key);
        self.free_list.push(idx);
    }

    /// Evict LRU entries until `current_size <= capacity`.
    fn evict_to_capacity(&mut self) {
        while self.current_size > self.capacity && self.tail != NONE {
            let victim = self.tail;
            self.remove(victim);
        }
    }

    /// Get a block by key, promoting it to MRU.
    fn get(&mut self, key: &CacheKey) -> Option<Block> {
        let &idx = self.map.get(key)?;
        // Promote to front.
        self.detach(idx);
        self.push_front(idx);
        let node = self.nodes[idx].as_ref().expect("get on live node");
        Some(node.block.clone())
    }

    /// Insert a block into the cache. Replaces existing entry with same key.
    fn insert(&mut self, key: CacheKey, block: Block) {
        let size = block_size(&block);

        // If the single block exceeds capacity, don't cache it.
        if size > self.capacity && self.capacity > 0 {
            // Still remove old entry for this key if present.
            if let Some(&idx) = self.map.get(&key) {
                self.remove(idx);
            }
            return;
        }

        // Replace existing entry.
        if let Some(&idx) = self.map.get(&key) {
            self.detach(idx);
            let node = self.nodes[idx].as_mut().expect("existing node is live");
            self.current_size -= node.size;
            node.block = block;
            node.size = size;
            self.current_size += size;
            self.push_front(idx);
            self.evict_to_capacity();
            return;
        }

        // New entry.
        let node = LruNode {
            key,
            block,
            size,
            prev: NONE,
            next: NONE,
        };
        let idx = self.alloc(node);
        self.map.insert(key, idx);
        self.current_size += size;
        self.push_front(idx);
        self.evict_to_capacity();
    }

    /// Evict all blocks belonging to a specific file number.
    fn evict_file(&mut self, file_number: u64) {
        // Collect indices to remove (can't mutate while iterating map).
        let indices: Vec<usize> = self
            .map
            .iter()
            .filter(|(k, _)| k.file_number == file_number)
            .map(|(_, &idx)| idx)
            .collect();

        for idx in indices {
            self.remove(idx);
        }
    }
}

// ---------------------------------------------------------------------------
// BlockCache (public API)
// ---------------------------------------------------------------------------

/// LRU block cache with bounded memory capacity.
///
/// Uses interior mutability ([`RefCell`]) to allow [`get`](Self::get) and
/// [`insert`](Self::insert) via `&self`, since cached blocks are shared
/// cheaply through [`bytes::Bytes`] reference counting.
///
/// This cache is **not** `Send`/`Sync` — it is designed for use within a
/// single-threaded async runtime (compio).
pub struct BlockCache {
    inner: RefCell<CacheInner>,
}

impl std::fmt::Debug for BlockCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let inner = self.inner.borrow();
        f.debug_struct("BlockCache")
            .field("capacity", &inner.capacity)
            .field("current_size", &inner.current_size)
            .field("len", &inner.map.len())
            .finish()
    }
}

impl BlockCache {
    /// Create a new block cache with the given capacity in bytes.
    ///
    /// A capacity of 0 means no blocks will be cached (all inserts are
    /// effectively no-ops).
    pub fn new(capacity: usize) -> Self {
        Self {
            inner: RefCell::new(CacheInner::new(capacity)),
        }
    }

    /// Look up a block by key, promoting it to the most-recently-used position.
    ///
    /// Returns an owned [`Block`] on hit (cheap due to [`bytes::Bytes`]
    /// reference counting), or `None` on miss.
    pub fn get(&self, key: &CacheKey) -> Option<Block> {
        self.inner.borrow_mut().get(key)
    }

    /// Insert a block into the cache.
    ///
    /// If the key already exists, the block is replaced and promoted to MRU.
    /// If the cache exceeds capacity after insertion, the least-recently-used
    /// entries are evicted until the size constraint is satisfied.
    ///
    /// If a single block's estimated size exceeds the cache capacity, it is
    /// not stored (but any previous entry with the same key is still removed).
    pub fn insert(&self, key: CacheKey, block: Block) {
        self.inner.borrow_mut().insert(key, block);
    }

    /// Evict all cached blocks belonging to the given file number.
    ///
    /// This is useful when an SSTable is deleted (e.g., after compaction).
    pub fn evict_file(&self, file_number: u64) {
        self.inner.borrow_mut().evict_file(file_number);
    }

    /// Returns the current estimated memory usage in bytes.
    pub fn size(&self) -> usize {
        self.inner.borrow().current_size
    }

    /// Returns the number of blocks currently in the cache.
    pub fn len(&self) -> usize {
        self.inner.borrow().map.len()
    }

    /// Returns `true` if the cache contains no blocks.
    pub fn is_empty(&self) -> bool {
        self.inner.borrow().map.is_empty()
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Estimate the in-memory size of a cached block entry.
///
/// Formula: `data.len() + restarts.len() * 4 + 64` (64 bytes of per-node
/// overhead for pointers, key, size fields, and HashMap entry).
fn block_size(block: &Block) -> usize {
    block.data.len() + block.restarts.len() * 4 + 64
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    /// Helper to create a block with a given data size and no restart points.
    fn make_block(data_size: usize) -> Block {
        Block {
            data: Bytes::from(vec![0u8; data_size]),
            restarts: Vec::new(),
        }
    }

    /// Helper to create a block with specific data content.
    fn make_block_with(data: &[u8]) -> Block {
        Block {
            data: Bytes::copy_from_slice(data),
            restarts: Vec::new(),
        }
    }

    fn key(file: u64, offset: u64) -> CacheKey {
        CacheKey {
            file_number: file,
            block_offset: offset,
        }
    }

    #[test]
    fn empty_cache() {
        let cache = BlockCache::new(1024);
        assert!(cache.is_empty());
        assert_eq!(cache.len(), 0);
        assert_eq!(cache.size(), 0);
        assert!(cache.get(&key(1, 0)).is_none());
    }

    #[test]
    fn insert_and_get() {
        let cache = BlockCache::new(4096);
        let block = make_block_with(b"hello world");
        cache.insert(key(1, 0), block.clone());

        assert_eq!(cache.len(), 1);
        assert!(!cache.is_empty());

        let retrieved = cache.get(&key(1, 0)).expect("block should be cached");
        assert_eq!(retrieved.data, block.data);
        assert_eq!(retrieved.restarts, block.restarts);
    }

    #[test]
    fn lru_eviction() {
        // Each block has data_size=100, so estimated size = 100 + 0 + 64 = 164.
        // Capacity for exactly 2 blocks: 164 * 2 = 328.
        let cache = BlockCache::new(328);

        cache.insert(key(1, 0), make_block(100)); // A
        cache.insert(key(1, 100), make_block(100)); // B

        assert_eq!(cache.len(), 2);

        // Insert C — should evict A (oldest).
        cache.insert(key(1, 200), make_block(100)); // C

        assert_eq!(cache.len(), 2);
        assert!(cache.get(&key(1, 0)).is_none(), "A should be evicted");
        assert!(cache.get(&key(1, 100)).is_some(), "B should remain");
        assert!(cache.get(&key(1, 200)).is_some(), "C should remain");
    }

    #[test]
    fn get_promotes_to_mru() {
        // Capacity for exactly 2 blocks (164 each).
        let cache = BlockCache::new(328);

        cache.insert(key(1, 0), make_block(100)); // A (LRU)
        cache.insert(key(1, 100), make_block(100)); // B (MRU)

        // Access A — promotes A to MRU, B becomes LRU.
        let _ = cache.get(&key(1, 0));

        // Insert C — should evict B (now LRU), not A.
        cache.insert(key(1, 200), make_block(100)); // C

        assert_eq!(cache.len(), 2);
        assert!(
            cache.get(&key(1, 0)).is_some(),
            "A should remain (was promoted)"
        );
        assert!(cache.get(&key(1, 100)).is_none(), "B should be evicted");
        assert!(cache.get(&key(1, 200)).is_some(), "C should remain");
    }

    #[test]
    fn evict_file() {
        let cache = BlockCache::new(4096);

        cache.insert(key(1, 0), make_block(10));
        cache.insert(key(1, 100), make_block(10));
        cache.insert(key(2, 0), make_block(10));
        cache.insert(key(2, 200), make_block(10));

        assert_eq!(cache.len(), 4);

        cache.evict_file(1);

        assert_eq!(cache.len(), 2);
        assert!(cache.get(&key(1, 0)).is_none());
        assert!(cache.get(&key(1, 100)).is_none());
        assert!(cache.get(&key(2, 0)).is_some());
        assert!(cache.get(&key(2, 200)).is_some());
    }

    #[test]
    fn duplicate_key_replaces() {
        let cache = BlockCache::new(4096);

        let block_a = make_block_with(b"first");
        let block_b = make_block_with(b"second");

        cache.insert(key(1, 0), block_a);
        assert_eq!(cache.len(), 1);

        cache.insert(key(1, 0), block_b.clone());
        assert_eq!(cache.len(), 1);

        let retrieved = cache.get(&key(1, 0)).expect("should exist");
        assert_eq!(retrieved.data, block_b.data);
    }

    #[test]
    fn capacity_zero() {
        let cache = BlockCache::new(0);

        cache.insert(key(1, 0), make_block(10));

        // Nothing should be cached with zero capacity.
        assert_eq!(cache.len(), 0);
        assert_eq!(cache.size(), 0);
        assert!(cache.get(&key(1, 0)).is_none());
    }

    #[test]
    fn block_larger_than_capacity_not_cached() {
        // Capacity fits a 100-byte data block (size=164) but not a 200-byte one
        // (size=264).
        let cache = BlockCache::new(200);

        cache.insert(key(1, 0), make_block(200)); // size = 264, exceeds 200
        assert_eq!(cache.len(), 0);
        assert!(cache.get(&key(1, 0)).is_none());
    }

    #[test]
    fn multiple_evictions_in_one_insert() {
        // Two small blocks fit, one large block requires evicting both.
        // Small: data=50, size=114. Two = 228.
        // Large: data=200, size=264.
        // Capacity = 280 (fits two smalls or one large).
        let cache = BlockCache::new(280);

        cache.insert(key(1, 0), make_block(50)); // 114
        cache.insert(key(1, 100), make_block(50)); // 114, total=228

        assert_eq!(cache.len(), 2);

        // Insert large block — both small blocks must be evicted.
        cache.insert(key(2, 0), make_block(200)); // 264

        assert_eq!(cache.len(), 1);
        assert!(cache.get(&key(1, 0)).is_none());
        assert!(cache.get(&key(1, 100)).is_none());
        assert!(cache.get(&key(2, 0)).is_some());
    }
}
