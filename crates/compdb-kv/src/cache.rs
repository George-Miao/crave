//! Block cache for SSTable data blocks.
//!
//! The block cache stores decoded and verified SSTable data blocks in memory to
//! avoid repeated disk I/O. It uses an LRU eviction policy bounded by total
//! bytes capacity.
//!
//! # Design
//!
//! The implementation uses a safe, pointer-free doubly-linked list backed by a
//! `Vec<Node>` (node index == node identity), combined with a `HashMap` for
//! O(1) key lookups. There is no `unsafe` code.
//!
//! Since CompDB runs on a single compio thread, `BlockCache` is NOT `Send` /
//! `Sync` and wraps its mutable state in a `RefCell`. Every public method
//! acquires and releases the `RefCell` borrow entirely within the call — the
//! borrow is NEVER held across an `.await` point.
//!
//! # Example
//!
//! ```rust
//! use bytes::Bytes;
//! use compdb_algo::types::Block;
//! use compdb_kv::cache::{BlockCache, CacheKey};
//!
//! let cache = BlockCache::new(1024 * 1024); // 1 MiB
//! let key = CacheKey {
//!     file_number: 1,
//!     block_offset: 0,
//! };
//! let block = Block {
//!     data: Bytes::from(vec![0u8; 128]),
//!     restarts: vec![0],
//! };
//! cache.insert(key, block.clone());
//! assert!(cache.get(&key).is_some());
//! ```

use std::{cell::RefCell, collections::HashMap};

use compdb_algo::types::Block;

// ---------------------------------------------------------------------------
// CacheKey
// ---------------------------------------------------------------------------

/// Uniquely identifies a block within the database.
///
/// Combines the SSTable file number with the block's byte offset in that file,
/// giving a globally unique address for every cached block.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CacheKey {
    /// Unique identifier of the SSTable file.
    pub file_number: u64,
    /// Byte offset of the block within the file (start of block data,
    /// excluding the 5-byte trailer).
    pub block_offset: u64,
}

// ---------------------------------------------------------------------------
// Internal LRU node
// ---------------------------------------------------------------------------

/// A node in the doubly-linked LRU list, stored inside `Vec<Node>` by index.
struct Node {
    key: CacheKey,
    block: Block,
    /// Byte size of this block (`block.data.len()`).
    size: usize,
    /// Index of the more-recently-used neighbour (or `usize::MAX` if head).
    prev: usize,
    /// Index of the less-recently-used neighbour (or `usize::MAX` if tail).
    next: usize,
}

// ---------------------------------------------------------------------------
// Inner state
// ---------------------------------------------------------------------------

struct Inner {
    /// Maximum bytes of block data to cache.
    capacity: usize,
    /// Current total bytes of all cached blocks.
    current_size: usize,
    /// Nodes stored by index; indices are never reused (we use a free-list
    /// slot approach: freed nodes are overwritten on the next insert).
    nodes: Vec<Node>,
    /// Reusable slots freed by eviction.
    free: Vec<usize>,
    /// Maps `CacheKey` -> node index.
    map: HashMap<CacheKey, usize>,
    /// Index of the most-recently-used node (head of the list), or
    /// `usize::MAX` when the list is empty.
    head: usize,
    /// Index of the least-recently-used node (tail of the list), or
    /// `usize::MAX` when the list is empty.
    tail: usize,
}

impl Inner {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            current_size: 0,
            nodes: Vec::new(),
            free: Vec::new(),
            map: HashMap::new(),
            head: usize::MAX,
            tail: usize::MAX,
        }
    }

    /// Detach a node from the linked list (without freeing it).
    fn detach(&mut self, idx: usize) {
        let prev = self.nodes[idx].prev;
        let next = self.nodes[idx].next;

        if prev != usize::MAX {
            self.nodes[prev].next = next;
        } else {
            // idx was the head
            self.head = next;
        }

        if next != usize::MAX {
            self.nodes[next].prev = prev;
        } else {
            // idx was the tail
            self.tail = prev;
        }

        self.nodes[idx].prev = usize::MAX;
        self.nodes[idx].next = usize::MAX;
    }

    /// Attach a node as the new head (most recently used).
    fn attach_head(&mut self, idx: usize) {
        self.nodes[idx].prev = usize::MAX;
        self.nodes[idx].next = self.head;

        if self.head != usize::MAX {
            self.nodes[self.head].prev = idx;
        } else {
            // List was empty — this node is also the tail.
            self.tail = idx;
        }

        self.head = idx;
    }

    /// Promote an existing node to the head (MRU position).
    fn promote(&mut self, idx: usize) {
        if self.head == idx {
            return; // Already the head.
        }
        self.detach(idx);
        self.attach_head(idx);
    }

    /// Evict the LRU (tail) node. Returns `true` if something was evicted.
    fn evict_lru(&mut self) -> bool {
        let tail = self.tail;
        if tail == usize::MAX {
            return false;
        }
        let key = self.nodes[tail].key;
        let size = self.nodes[tail].size;
        self.detach(tail);
        self.map.remove(&key);
        self.current_size -= size;
        self.free.push(tail); // Slot is available for reuse.
        true
    }

    /// Allocate a slot for a new node (reuse a freed slot or append).
    fn alloc_slot(&mut self, key: CacheKey, block: Block, size: usize) -> usize {
        let node = Node {
            key,
            block,
            size,
            prev: usize::MAX,
            next: usize::MAX,
        };
        if let Some(slot) = self.free.pop() {
            self.nodes[slot] = node;
            slot
        } else {
            self.nodes.push(node);
            self.nodes.len() - 1
        }
    }

    fn get(&mut self, key: &CacheKey) -> Option<Block> {
        let &idx = self.map.get(key)?;
        self.promote(idx);
        // Block.data is Bytes — clone is O(1) reference-count bump.
        Some(self.nodes[idx].block.clone())
    }

    fn insert(&mut self, key: CacheKey, block: Block) {
        let size = block.data.len();

        // If the block is larger than the entire cache, skip caching.
        if size > self.capacity {
            return;
        }

        // If the key is already cached, remove the old entry first.
        if let Some(&old_idx) = self.map.get(&key) {
            let old_size = self.nodes[old_idx].size;
            self.detach(old_idx);
            self.current_size -= old_size;
            self.free.push(old_idx);
            self.map.remove(&key);
        }

        // Evict LRU entries until there is enough room.
        while self.current_size + size > self.capacity {
            if !self.evict_lru() {
                break;
            }
        }

        let idx = self.alloc_slot(key, block, size);
        self.map.insert(key, idx);
        self.attach_head(idx);
        self.current_size += size;
    }

    fn evict_file(&mut self, file_number: u64) {
        // Collect indices for the given file number.
        let to_remove: Vec<usize> = self
            .map
            .iter()
            .filter(|(k, _)| k.file_number == file_number)
            .map(|(_, &idx)| idx)
            .collect();

        for idx in to_remove {
            let key = self.nodes[idx].key;
            let size = self.nodes[idx].size;
            self.detach(idx);
            self.map.remove(&key);
            self.current_size -= size;
            self.free.push(idx);
        }
    }

    fn size(&self) -> usize {
        self.current_size
    }
}

// ---------------------------------------------------------------------------
// BlockCache
// ---------------------------------------------------------------------------

/// LRU block cache for SSTable data blocks.
///
/// Stores decoded, verified [`Block`] values keyed by [`CacheKey`]. Capacity is
/// measured in bytes (`block.data.len()`). When the cache is full, the
/// least-recently-used block is evicted.
///
/// # Thread safety
///
/// `BlockCache` is intended for use on a single compio runtime thread. It wraps
/// its mutable state in a [`RefCell`] so that `&self` methods can mutate the
/// LRU order without requiring `&mut self`. The `RefCell` borrow is **always**
/// acquired and released within a single synchronous call — it is never held
/// across an `.await`.
pub struct BlockCache {
    inner: RefCell<Inner>,
}

impl std::fmt::Debug for BlockCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlockCache").finish_non_exhaustive()
    }
}

impl BlockCache {
    /// Create a new `BlockCache` with the given byte capacity.
    ///
    /// Blocks whose `data.len()` exceeds `capacity` are silently not cached.
    pub fn new(capacity: usize) -> Self {
        Self {
            inner: RefCell::new(Inner::new(capacity)),
        }
    }

    /// Look up a block by key, promoting it to most-recently-used on hit.
    ///
    /// Returns an owned [`Block`] on cache hit. Because [`Block::data`] is a
    /// [`bytes::Bytes`] (reference-counted), the clone is O(1). Returns `None`
    /// on cache miss.
    ///
    /// # Panics
    ///
    /// Panics if called while another borrow of the inner state is active (i.e.
    /// if this is called re-entrantly). This should never happen in normal use.
    pub fn get(&self, key: &CacheKey) -> Option<Block> {
        self.inner.borrow_mut().get(key)
    }

    /// Insert a block into the cache.
    ///
    /// If the key is already present, the old entry is replaced. LRU entries
    /// are evicted until enough space is available. Blocks larger than the
    /// total capacity are silently dropped (not cached).
    ///
    /// # Panics
    ///
    /// Panics if called re-entrantly (same invariant as [`Self::get`]).
    pub fn insert(&self, key: CacheKey, block: Block) {
        self.inner.borrow_mut().insert(key, block);
    }

    /// Evict all cached blocks belonging to the given SSTable file.
    ///
    /// Called when a file is deleted (e.g., after compaction) to free its
    /// cache entries and ensure no stale blocks remain.
    ///
    /// # Panics
    ///
    /// Panics if called re-entrantly.
    pub fn evict_file(&self, file_number: u64) {
        self.inner.borrow_mut().evict_file(file_number);
    }

    /// Returns the total bytes currently held in the cache.
    pub fn size(&self) -> usize {
        self.inner.borrow().size()
    }

    /// Returns the maximum byte capacity of this cache.
    pub fn capacity(&self) -> usize {
        self.inner.borrow().capacity
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    fn make_block(size: usize) -> Block {
        Block {
            data: Bytes::from(vec![0u8; size]),
            restarts: vec![0],
        }
    }

    fn key(file: u64, offset: u64) -> CacheKey {
        CacheKey {
            file_number: file,
            block_offset: offset,
        }
    }

    #[test]
    fn cache_miss_returns_none() {
        let cache = BlockCache::new(4096);
        assert!(cache.get(&key(1, 0)).is_none());
    }

    #[test]
    fn cache_hit_after_insert() {
        let cache = BlockCache::new(4096);
        let k = key(1, 0);
        let block = make_block(128);
        cache.insert(k, block.clone());
        let result = cache.get(&k);
        assert!(result.is_some());
        assert_eq!(result.unwrap().data, block.data);
    }

    #[test]
    fn size_accounting() {
        let cache = BlockCache::new(4096);
        assert_eq!(cache.size(), 0);
        cache.insert(key(1, 0), make_block(100));
        assert_eq!(cache.size(), 100);
        cache.insert(key(1, 100), make_block(200));
        assert_eq!(cache.size(), 300);
    }

    #[test]
    fn lru_eviction_when_over_capacity() {
        // Capacity = 300 bytes. Insert three 100-byte blocks.
        let cache = BlockCache::new(300);
        cache.insert(key(1, 0), make_block(100)); // LRU after next inserts
        cache.insert(key(1, 1), make_block(100));
        cache.insert(key(1, 2), make_block(100));
        assert_eq!(cache.size(), 300);

        // Inserting a 4th block should evict the LRU (key(1,0)).
        cache.insert(key(1, 3), make_block(100));
        assert_eq!(cache.size(), 300);
        assert!(
            cache.get(&key(1, 0)).is_none(),
            "LRU block should be evicted"
        );
        assert!(cache.get(&key(1, 1)).is_some());
        assert!(cache.get(&key(1, 2)).is_some());
        assert!(cache.get(&key(1, 3)).is_some());
    }

    #[test]
    fn get_promotes_to_mru() {
        // Capacity = 200. Insert A then B (B is MRU, A is LRU).
        let cache = BlockCache::new(200);
        let ka = key(1, 0);
        let kb = key(1, 1);
        cache.insert(ka, make_block(100));
        cache.insert(kb, make_block(100));

        // Promote A by accessing it — A becomes MRU, B becomes LRU.
        cache.get(&ka);

        // Inserting a new 100-byte block should evict B (now LRU), not A.
        cache.insert(key(1, 2), make_block(100));
        assert!(cache.get(&ka).is_some(), "A should still be in cache (MRU)");
        assert!(
            cache.get(&kb).is_none(),
            "B should be evicted (demoted to LRU)"
        );
    }

    #[test]
    fn overwrite_existing_key() {
        let cache = BlockCache::new(4096);
        let k = key(1, 0);
        cache.insert(k, make_block(100));
        assert_eq!(cache.size(), 100);
        cache.insert(k, make_block(200));
        assert_eq!(cache.size(), 200, "old entry should be replaced");
        let result = cache.get(&k).unwrap();
        assert_eq!(result.data.len(), 200);
    }

    #[test]
    fn evict_file_removes_all_blocks_for_file() {
        let cache = BlockCache::new(4096);
        cache.insert(key(1, 0), make_block(100));
        cache.insert(key(1, 1), make_block(100));
        cache.insert(key(2, 0), make_block(100));
        assert_eq!(cache.size(), 300);

        cache.evict_file(1);
        assert_eq!(cache.size(), 100);
        assert!(cache.get(&key(1, 0)).is_none());
        assert!(cache.get(&key(1, 1)).is_none());
        assert!(
            cache.get(&key(2, 0)).is_some(),
            "file 2 should be unaffected"
        );
    }

    #[test]
    fn block_larger_than_capacity_is_not_cached() {
        let cache = BlockCache::new(100);
        cache.insert(key(1, 0), make_block(200)); // 200 > capacity 100
        assert_eq!(cache.size(), 0);
        assert!(cache.get(&key(1, 0)).is_none());
    }

    #[test]
    fn empty_evict_file_is_a_no_op() {
        let cache = BlockCache::new(4096);
        cache.evict_file(99); // Nothing cached for file 99 — should not panic.
        assert_eq!(cache.size(), 0);
    }

    #[test]
    fn capacity_reported_correctly() {
        let cache = BlockCache::new(65536);
        assert_eq!(cache.capacity(), 65536);
    }
}
