//! Table cache for open SSTable reader handles.
//!
//! The table cache bounds the number of simultaneously open SSTable files (and
//! thus file descriptors) by evicting least-recently-used readers when the
//! count exceeds a configured maximum.
//!
//! # Design
//!
//! Uses a safe, pointer-free LRU built from a `Vec<CacheNode>` arena for O(1)
//! indexed access, a `HashMap` for O(1) lookups, and a doubly-linked list for
//! O(1) promotion and eviction.
//!
//! Since CraveDB runs on a single compio thread, `TableCache` is NOT `Send` /
//! `Sync`. Mutable state lives behind a `RefCell` and borrows are **never**
//! held across `.await` points.
//!
//! Readers are returned as `Rc<SsTableReader>` so callers can hold a reader
//! across await points without preventing future eviction of the cache slot
//! (the `Rc` keeps the reader alive even after eviction).

use std::{
    cell::RefCell,
    collections::HashMap,
    path::PathBuf,
    rc::{Rc, Weak},
};

use crate::{db::Error, sstable::SsTableReader};

// Sentinel value for "no link" in the doubly-linked list.
const NONE: usize = usize::MAX;

/// A node in the doubly-linked LRU list.
struct CacheNode {
    file_number: u64,
    reader: Rc<SsTableReader>,
    /// Index of the more-recently-used neighbour (or `NONE` if head).
    prev: usize,
    /// Index of the less-recently-used neighbour (or `NONE` if tail).
    next: usize,
}

struct Inner {
    /// Maximum number of open file handles to cache.
    max_open_files: usize,
    /// Maps file_number → node index.
    map: HashMap<u64, usize>,
    /// All reader handles opened for each file, including handles evicted from
    /// the LRU while an iterator still owns them.
    handles: HashMap<u64, Vec<Weak<SsTableReader>>>,
    /// Arena of nodes.
    nodes: Vec<CacheNode>,
    /// Free list of reusable node slots.
    free: Vec<usize>,
    /// Index of the most-recently-used node (head), or `NONE` if empty.
    head: usize,
    /// Index of the least-recently-used node (tail), or `NONE` if empty.
    tail: usize,
}

impl Inner {
    fn new(max_open_files: usize) -> Self {
        Self {
            max_open_files,
            map: HashMap::new(),
            handles: HashMap::new(),
            nodes: Vec::new(),
            free: Vec::new(),
            head: NONE,
            tail: NONE,
        }
    }

    /// Detach a node from the linked list without freeing it.
    fn detach(&mut self, idx: usize) {
        let prev = self.nodes[idx].prev;
        let next = self.nodes[idx].next;

        if prev != NONE {
            self.nodes[prev].next = next;
        } else {
            self.head = next;
        }

        if next != NONE {
            self.nodes[next].prev = prev;
        } else {
            self.tail = prev;
        }

        self.nodes[idx].prev = NONE;
        self.nodes[idx].next = NONE;
    }

    /// Attach a node as the new head (most recently used).
    fn attach_head(&mut self, idx: usize) {
        self.nodes[idx].prev = NONE;
        self.nodes[idx].next = self.head;

        if self.head != NONE {
            self.nodes[self.head].prev = idx;
        } else {
            self.tail = idx;
        }

        self.head = idx;
    }

    /// Promote an existing node to the head (MRU position).
    fn promote(&mut self, idx: usize) {
        if self.head == idx {
            return;
        }
        self.detach(idx);
        self.attach_head(idx);
    }

    /// Evict the LRU (tail) node. Returns `true` if something was evicted.
    fn evict_lru(&mut self) -> bool {
        let tail = self.tail;
        if tail == NONE {
            return false;
        }
        let file_number = self.nodes[tail].file_number;
        self.detach(tail);
        self.map.remove(&file_number);
        self.free.push(tail);
        true
    }

    /// Allocate a slot for a new node (reuse freed slot or append).
    fn alloc_slot(&mut self, file_number: u64, reader: Rc<SsTableReader>) -> usize {
        let node = CacheNode {
            file_number,
            reader,
            prev: NONE,
            next: NONE,
        };
        if let Some(slot) = self.free.pop() {
            self.nodes[slot] = node;
            slot
        } else {
            self.nodes.push(node);
            self.nodes.len() - 1
        }
    }

    /// Insert a reader into the cache, evicting LRU entries if at capacity.
    fn insert(&mut self, file_number: u64, reader: Rc<SsTableReader>) {
        // Evict until we have room.
        while self.map.len() >= self.max_open_files {
            if !self.evict_lru() {
                break;
            }
        }

        let idx = self.alloc_slot(file_number, reader);
        self.map.insert(file_number, idx);
        self.handles
            .entry(file_number)
            .or_default()
            .push(Rc::downgrade(&self.nodes[idx].reader));
        self.attach_head(idx);
    }

    /// Remove a specific file from the cache.
    fn evict(&mut self, file_number: u64) {
        if let Some(idx) = self.map.remove(&file_number) {
            self.detach(idx);
            self.free.push(idx);
        }
    }

    /// Return whether a reader outside the cache still owns this file.
    fn is_pinned(&mut self, file_number: u64) -> bool {
        let cached_reader = self
            .map
            .get(&file_number)
            .map(|&idx| Rc::downgrade(&self.nodes[idx].reader));
        let Some(handles) = self.handles.get_mut(&file_number) else {
            return false;
        };

        let mut pinned = false;
        handles.retain(|handle| {
            let Some(reader) = handle.upgrade() else {
                return false;
            };
            let cache_owns_reader = cached_reader
                .as_ref()
                .is_some_and(|cached| Weak::ptr_eq(cached, handle));
            // `reader` itself is one temporary strong reference. The cache may
            // own one more; every other strong reference belongs to a caller.
            if Rc::strong_count(&reader) > 1 + usize::from(cache_owns_reader) {
                pinned = true;
            }
            true
        });
        pinned
    }

    /// Forget reader tracking after an obsolete file has been removed.
    fn forget(&mut self, file_number: u64) {
        self.handles.remove(&file_number);
    }

    /// Number of currently cached entries.
    #[cfg(test)]
    fn len(&self) -> usize {
        self.map.len()
    }
}

/// An LRU cache of open SSTable readers, bounded by file count.
///
/// Limits file descriptor usage by evicting least-recently-used readers when
/// the count exceeds `max_open_files`. Returns [`Rc<SsTableReader>`] so callers
/// can hold a reader across await points without preventing eviction of the
/// cache slot.
///
/// # Thread safety
///
/// `TableCache` is intended for use on a single compio runtime thread. It wraps
/// its mutable state in a [`RefCell`] so that `&self` methods can mutate the
/// LRU order without requiring `&mut self`. The `RefCell` borrow is **always**
/// acquired and released within a single synchronous scope — it is never held
/// across an `.await`.
pub struct TableCache {
    inner: RefCell<Inner>,
    db_path: PathBuf,
}

impl std::fmt::Debug for TableCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TableCache")
            .field("db_path", &self.db_path)
            .finish_non_exhaustive()
    }
}

impl TableCache {
    /// Create a new table cache.
    ///
    /// # Parameters
    ///
    /// - `db_path`: The directory containing SSTable files.
    /// - `max_open_files`: Maximum number of reader handles to keep open.
    pub fn new(db_path: PathBuf, max_open_files: usize) -> Self {
        Self {
            inner: RefCell::new(Inner::new(max_open_files)),
            db_path,
        }
    }

    /// Get (or open and cache) the reader for a given file number.
    ///
    /// On cache hit, the reader is promoted to most-recently-used and an
    /// `Rc` clone is returned. On cache miss, the SSTable file is opened
    /// asynchronously, the reader is inserted into the cache (possibly evicting
    /// the LRU entry), and a reference is returned.
    ///
    /// # Errors
    ///
    /// Returns [`Error`] if the file cannot be opened or is corrupted.
    ///
    /// # RefCell safety
    ///
    /// The `RefCell` borrow is released before the `.await` (file open), then
    /// re-acquired for insertion, preventing runtime borrow panics.
    pub async fn get_reader(&self, file_number: u64) -> Result<Rc<SsTableReader>, Error> {
        // Step 1: Check cache (borrow + release).
        {
            let mut inner = self.inner.borrow_mut();
            if let Some(&idx) = inner.map.get(&file_number) {
                inner.promote(idx);
                return Ok(Rc::clone(&inner.nodes[idx].reader));
            }
        }
        // RefCell borrow dropped — safe to await.

        // Step 2: Open file (async I/O).
        let path = self.db_path.join(format!("{:06}.sst", file_number));
        let reader = SsTableReader::open(&path).await?;
        let reader = Rc::new(reader);

        // Step 3: Insert into cache (borrow + release).
        {
            let mut inner = self.inner.borrow_mut();
            // Another code path may have inserted while we were opening.
            if let Some(&idx) = inner.map.get(&file_number) {
                inner.promote(idx);
                return Ok(Rc::clone(&inner.nodes[idx].reader));
            }
            inner.insert(file_number, Rc::clone(&reader));
        }

        Ok(reader)
    }

    /// Evict a specific file from the cache.
    ///
    /// Typically called after compaction deletes an SSTable file so the cache
    /// does not hold a stale reader. If the file is not cached, this is a
    /// no-op.
    pub fn evict(&self, file_number: u64) {
        self.inner.borrow_mut().evict(file_number);
    }

    /// Return whether an iterator or other caller owns a reader for
    /// `file_number`.
    pub(crate) fn is_pinned(&self, file_number: u64) -> bool {
        self.inner.borrow_mut().is_pinned(file_number)
    }

    /// Evict and forget a reader after its obsolete file has been removed.
    pub(crate) fn forget(&self, file_number: u64) {
        let mut inner = self.inner.borrow_mut();
        inner.evict(file_number);
        inner.forget(file_number);
    }

    /// Returns the number of currently cached readers.
    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.inner.borrow().len()
    }

    /// Returns `true` if the cache contains no readers.
    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {
    use std::{
        path::Path,
        rc::Rc,
        sync::atomic::{AtomicU64, Ordering},
    };

    use super::*;
    use crate::{
        sstable::SsTableWriter,
        types::{InternalKey, Options, SequenceNumber, ValueType},
    };

    /// Monotonic counter for unique test directory names.
    static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

    /// Helper: create a unique temp directory for a test.
    fn test_dir(name: &str) -> PathBuf {
        let id = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "cravedb_table_cache_test_{}_{}_{name}",
            std::process::id(),
            id
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// Helper: create an SSTable file in the given directory with the given
    /// file number, writing a few key-value entries.
    async fn create_sst(dir: &Path, file_number: u64) {
        let path = dir.join(format!("{:06}.sst", file_number));
        let options = Options::default();
        let mut writer = SsTableWriter::create(&path, &options).await.unwrap();
        // Write a few entries to make a valid SSTable.
        for i in 0u64..5 {
            let key = InternalKey {
                user_key: format!("key-{file_number:06}-{i:04}").into(),
                sequence: SequenceNumber::new(i + 1),
                value_type: ValueType::Put,
            };
            writer.add(&key, b"value").await.unwrap();
        }
        writer.finish(file_number).await.unwrap();
    }

    #[compio::test]
    async fn open_and_cache() {
        let dir = test_dir("x");
        create_sst(&dir, 1).await;

        let cache = TableCache::new(dir.clone(), 10);
        assert!(cache.is_empty());

        let r1 = cache.get_reader(1).await.unwrap();
        assert_eq!(cache.len(), 1);

        // Second call should return the same Rc (cache hit).
        let r2 = cache.get_reader(1).await.unwrap();
        assert!(Rc::ptr_eq(&r1, &r2));
        assert_eq!(cache.len(), 1);
    }

    #[compio::test]
    async fn eviction_on_capacity() {
        let dir = test_dir("x");
        create_sst(&dir, 1).await;
        create_sst(&dir, 2).await;
        create_sst(&dir, 3).await;

        let cache = TableCache::new(dir.clone(), 2);

        let _r1 = cache.get_reader(1).await.unwrap();
        let _r2 = cache.get_reader(2).await.unwrap();
        assert_eq!(cache.len(), 2);

        // Opening a 3rd file should evict the LRU (file 1).
        let _r3 = cache.get_reader(3).await.unwrap();
        assert_eq!(cache.len(), 2);

        // File 1 should have been evicted from cache.
        assert!(!cache.inner.borrow().map.contains_key(&1));
        // Files 2 and 3 should still be cached.
        assert!(cache.inner.borrow().map.contains_key(&2));
        assert!(cache.inner.borrow().map.contains_key(&3));
    }

    #[compio::test]
    async fn evict_explicit() {
        let dir = test_dir("x");
        create_sst(&dir, 1).await;

        let cache = TableCache::new(dir.clone(), 10);
        let _r = cache.get_reader(1).await.unwrap();
        assert_eq!(cache.len(), 1);

        cache.evict(1);
        assert_eq!(cache.len(), 0);
        assert!(cache.is_empty());

        // Evicting non-existent file is a no-op.
        cache.evict(99);
        assert!(cache.is_empty());
    }

    #[compio::test]
    async fn get_after_eviction_reopens() {
        let dir = test_dir("x");
        create_sst(&dir, 1).await;

        let cache = TableCache::new(dir.clone(), 10);
        let r1 = cache.get_reader(1).await.unwrap();

        cache.evict(1);
        assert!(cache.is_empty());

        // Re-opening should succeed with a fresh reader (different Rc).
        let r2 = cache.get_reader(1).await.unwrap();
        assert_eq!(cache.len(), 1);
        assert!(!Rc::ptr_eq(&r1, &r2));
    }

    #[compio::test]
    async fn tracks_pins_after_lru_eviction() {
        let dir = test_dir("pins");
        create_sst(&dir, 1).await;
        create_sst(&dir, 2).await;

        let cache = TableCache::new(dir.clone(), 1);
        let reader = cache.get_reader(1).await.unwrap();
        let _other = cache.get_reader(2).await.unwrap();

        assert!(cache.is_pinned(1));
        drop(reader);
        assert!(!cache.is_pinned(1));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
