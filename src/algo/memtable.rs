//! In-memory sorted store for recent writes.
//!
//! The [`MemTable`] buffers writes before they are flushed to SSTables. It uses
//! an arena-based skip list internally for O(log n) operations.

use std::cell::Cell;

use crate::{
    skiplist::{SkipList, SkipListIter},
    types::{InternalKey, LookupResult, SequenceNumber, ValueType},
};

/// Approximate overhead per skip list entry in bytes (node struct, pointers,
/// etc.).
const ENTRY_OVERHEAD: usize = 96;

/// An in-memory sorted store for recent writes.
///
/// The memtable buffers writes before they are flushed to SSTables. It uses an
/// arena-based skip list internally for O(log n) operations. All mutations use
/// `&self` through interior mutability, supporting the single-writer model with
/// `Rc<DbInner>`.
pub struct MemTable {
    /// The underlying skip list. Key is `InternalKey`, value is `Vec<u8>`.
    entries: SkipList<InternalKey, Vec<u8>>,
    /// Approximate memory usage in bytes.
    approximate_size: Cell<usize>,
}

impl std::fmt::Debug for MemTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemTable")
            .field("len", &self.entries.len())
            .field("approximate_size", &self.approximate_size.get())
            .finish()
    }
}

impl MemTable {
    /// Creates a new, empty memtable.
    pub fn new() -> Self {
        Self {
            entries: SkipList::new(),
            approximate_size: Cell::new(0),
        }
    }

    /// Inserts an entry into the memtable.
    ///
    /// Updates the approximate memory usage accounting for key bytes, the
    /// 8-byte trailer, value bytes, and per-entry overhead.
    pub fn insert(&self, key: InternalKey, value: Vec<u8>) {
        let added = key.user_key.len() + 8 + value.len() + ENTRY_OVERHEAD;
        self.entries.insert(key, value);
        self.approximate_size
            .set(self.approximate_size.get() + added);
    }

    /// Performs a point lookup for the given user key at the specified sequence
    /// number.
    ///
    /// Constructs a lookup key with [`ValueType::Seek`] and uses `find_ge` to
    /// locate the first matching entry. Due to `InternalKey` ordering
    /// (user_key ASC, sequence DESC, value_type DESC), this finds the most
    /// recent version of the key with sequence ≤ the query sequence.
    ///
    /// Returns:
    /// - [`LookupResult::Found`] if a put entry is found
    /// - [`LookupResult::Deleted`] if a delete tombstone is found
    /// - [`LookupResult::NotFound`] if no matching entry exists
    pub fn get(&self, user_key: &[u8], sequence: SequenceNumber) -> LookupResult {
        let lookup = InternalKey::lookup_key(user_key.to_vec(), sequence);

        let Some((found_key, found_value)) = self.entries.find_ge(&lookup) else {
            return LookupResult::NotFound;
        };

        // The found key must have the same user_key.
        if found_key.user_key != user_key {
            return LookupResult::NotFound;
        }

        // Due to ordering (seq DESC), find_ge guarantees found_key.sequence <=
        // sequence.
        match found_key.value_type {
            ValueType::Put => LookupResult::Found(found_value),
            ValueType::Delete => LookupResult::Deleted,
            ValueType::Seek => LookupResult::NotFound,
        }
    }

    /// Returns an iterator over memtable entries in internal key order.
    pub fn iter(&self) -> MemTableIter<'_> {
        MemTableIter {
            inner: self.entries.iter(),
        }
    }

    /// Returns the approximate memory usage in bytes.
    pub fn approximate_size(&self) -> usize {
        self.approximate_size.get()
    }

    /// Returns the number of entries in the memtable.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns `true` if the memtable contains no entries.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

impl Default for MemTable {
    fn default() -> Self {
        Self::new()
    }
}

/// Iterator over memtable entries in internal key order.
pub struct MemTableIter<'a> {
    /// The underlying skip list iterator.
    inner: SkipListIter<'a, InternalKey, Vec<u8>>,
}

impl std::fmt::Debug for MemTableIter<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemTableIter").finish_non_exhaustive()
    }
}

impl<'a> MemTableIter<'a> {
    /// Advances to the next entry.
    ///
    /// Returns the internal key and value reference, or `None` when exhausted.
    pub fn next_entry(&mut self) -> Option<(&InternalKey, &[u8])> {
        self.inner.next_entry().map(|(k, v)| (k, v.as_slice()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_key(user_key: &[u8], seq: u64, vt: ValueType) -> InternalKey {
        InternalKey {
            user_key: user_key.to_vec(),
            sequence: SequenceNumber::new(seq),
            value_type: vt,
        }
    }

    #[test]
    fn insert_put_and_get() {
        let mt = MemTable::new();
        mt.insert(make_key(b"hello", 1, ValueType::Put), b"world".to_vec());

        let result = mt.get(b"hello", SequenceNumber::new(1));
        assert_eq!(result, LookupResult::Found(b"world".to_vec()));
    }

    #[test]
    fn insert_delete_and_get() {
        let mt = MemTable::new();
        mt.insert(make_key(b"gone", 2, ValueType::Delete), Vec::new());

        let result = mt.get(b"gone", SequenceNumber::new(2));
        assert_eq!(result, LookupResult::Deleted);
    }

    #[test]
    fn get_nonexistent_key() {
        let mt = MemTable::new();
        mt.insert(make_key(b"exists", 1, ValueType::Put), b"val".to_vec());

        let result = mt.get(b"missing", SequenceNumber::new(1));
        assert_eq!(result, LookupResult::NotFound);
    }

    #[test]
    fn multiple_versions_get_correct_one() {
        let mt = MemTable::new();
        mt.insert(make_key(b"key", 5, ValueType::Put), b"old".to_vec());
        mt.insert(make_key(b"key", 10, ValueType::Put), b"new".to_vec());

        // Query at seq=10 should get the new value.
        assert_eq!(
            mt.get(b"key", SequenceNumber::new(10)),
            LookupResult::Found(b"new".to_vec())
        );

        // Query at seq=7 should get the old value (seq=5 is visible, seq=10 is not).
        assert_eq!(
            mt.get(b"key", SequenceNumber::new(7)),
            LookupResult::Found(b"old".to_vec())
        );

        // Query at seq=3 should find nothing (seq=5 is not yet visible).
        assert_eq!(
            mt.get(b"key", SequenceNumber::new(3)),
            LookupResult::NotFound
        );
    }

    #[test]
    fn tombstone_hides_earlier_put() {
        let mt = MemTable::new();
        mt.insert(make_key(b"key", 5, ValueType::Put), b"val".to_vec());
        mt.insert(make_key(b"key", 10, ValueType::Delete), Vec::new());

        // Query at seq=10 sees the delete.
        assert_eq!(
            mt.get(b"key", SequenceNumber::new(10)),
            LookupResult::Deleted
        );

        // Query at seq=7 sees the put at seq=5.
        assert_eq!(
            mt.get(b"key", SequenceNumber::new(7)),
            LookupResult::Found(b"val".to_vec())
        );
    }

    #[test]
    fn iterator_yields_entries_in_internal_key_order() {
        let mt = MemTable::new();
        mt.insert(make_key(b"bbb", 1, ValueType::Put), b"b1".to_vec());
        mt.insert(make_key(b"aaa", 3, ValueType::Put), b"a3".to_vec());
        mt.insert(make_key(b"aaa", 1, ValueType::Put), b"a1".to_vec());
        mt.insert(make_key(b"bbb", 5, ValueType::Put), b"b5".to_vec());

        let mut iter = mt.iter();
        let mut entries = Vec::new();
        while let Some((k, v)) = iter.next_entry() {
            entries.push((k.user_key.clone(), k.sequence.get(), v.to_vec()));
        }

        // Expected: aaa@3, aaa@1, bbb@5, bbb@1 (user_key ASC, seq DESC)
        assert_eq!(
            entries,
            vec![
                (b"aaa".to_vec(), 3, b"a3".to_vec()),
                (b"aaa".to_vec(), 1, b"a1".to_vec()),
                (b"bbb".to_vec(), 5, b"b5".to_vec()),
                (b"bbb".to_vec(), 1, b"b1".to_vec()),
            ]
        );
    }

    #[test]
    fn approximate_size_increases_with_inserts() {
        let mt = MemTable::new();
        assert_eq!(mt.approximate_size(), 0);

        mt.insert(make_key(b"key", 1, ValueType::Put), b"value".to_vec());
        let size_after_one = mt.approximate_size();
        assert!(size_after_one > 0);

        mt.insert(make_key(b"key2", 2, ValueType::Put), b"value2".to_vec());
        assert!(mt.approximate_size() > size_after_one);
    }

    #[test]
    fn len_and_is_empty() {
        let mt = MemTable::new();
        assert!(mt.is_empty());
        assert_eq!(mt.len(), 0);

        mt.insert(make_key(b"a", 1, ValueType::Put), b"v".to_vec());
        assert!(!mt.is_empty());
        assert_eq!(mt.len(), 1);

        mt.insert(make_key(b"b", 2, ValueType::Put), b"v".to_vec());
        assert_eq!(mt.len(), 2);
    }
}
