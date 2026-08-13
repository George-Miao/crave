//! Merge iterator combining multiple sorted async key-value streams.
//!
//! This module provides:
//! - [`MemTableIteratorAdapter`]: wraps a memtable's entries into an
//!   [`AsyncKvIterator`].
//! - [`IterSource`]: enum-based dispatch for different iterator types (avoids
//!   dyn incompatibility of async traits).
//! - [`MergeIterator`]: merges multiple [`IterSource`]s into a single sorted
//!   stream using a binary min-heap.
//!
//! # Ordering
//!
//! All sources must yield entries in ascending internal-key order. The merge
//! iterator maintains this invariant across the combined stream, so duplicate
//! user keys from different sources are interleaved correctly (newest sequence
//! number first for the same user key).

use std::{
    cmp::Ordering,
    collections::{BinaryHeap, VecDeque},
    rc::Rc,
};

use crate::{
    iter::{AsyncKvIterator, SsTableIter},
    memtable::MemTable,
    sstable::SsTableError,
    types::{Entry, InternalKey},
};

/// Lazily cloned, bounded adapter over a pinned memtable.
///
/// The adapter keeps the memtable alive and copies at most a small batch of
/// entries at a time. This avoids copying a complete memtable before a scan can
/// return its first result.
#[derive(Debug)]
pub struct MemTableIteratorAdapter {
    /// Pinned memtable backing this source.
    memtable: Rc<MemTable>,
    /// Inclusive internal-key lower bound for the first batch.
    start: Option<InternalKey>,
    /// Exclusive user-key upper bound.
    end: Option<Vec<u8>>,
    /// Last internal key copied into a completed batch.
    cursor: Option<InternalKey>,
    /// Small owned batch that can live across asynchronous merge calls.
    buffered: VecDeque<Entry>,
    /// Whether the bounded source has been exhausted.
    done: bool,
}

impl MemTableIteratorAdapter {
    /// Maximum entries copied from the memtable in one batch.
    const BATCH_SIZE: usize = 64;

    /// Create an adapter for an inclusive internal-key lower bound and an
    /// exclusive user-key upper bound.
    pub fn bounded(
        memtable: Rc<MemTable>,
        start: Option<InternalKey>,
        end: Option<Vec<u8>>,
    ) -> Self {
        Self {
            memtable,
            start,
            end,
            cursor: None,
            buffered: VecDeque::with_capacity(Self::BATCH_SIZE),
            done: false,
        }
    }

    /// Copy the next small batch from the pinned memtable.
    fn refill(&mut self) {
        if self.done {
            return;
        }

        let mut iter = self.memtable.iter();
        while let Some((key, value)) = iter.next_entry() {
            let after_cursor = self.cursor.as_ref().is_none_or(|cursor| key > cursor);
            let after_start = self.start.as_ref().is_none_or(|start| key >= start);
            if !after_cursor || !after_start {
                continue;
            }
            if self
                .end
                .as_ref()
                .is_some_and(|end| key.user_key.as_slice() >= end.as_slice())
            {
                self.done = true;
                break;
            }

            self.buffered.push_back(Entry {
                key: key.clone(),
                value: value.to_vec(),
            });
            if self.buffered.len() == Self::BATCH_SIZE {
                break;
            }
        }

        if let Some(entry) = self.buffered.back() {
            self.cursor = Some(entry.key.clone());
        } else {
            self.done = true;
        }
    }
}

impl AsyncKvIterator for MemTableIteratorAdapter {
    async fn next(&mut self) -> Result<Option<Entry>, SsTableError> {
        if self.buffered.is_empty() {
            self.refill();
        }
        Ok(self.buffered.pop_front())
    }
}

/// Enum-based dispatch for different iterator types.
///
/// Since [`AsyncKvIterator`] uses `async fn` and is not dyn-compatible, this
/// enum provides concrete dispatch over the known iterator types.
#[derive(Debug)]
pub enum IterSource {
    /// A memtable iterator adapter.
    MemTable(MemTableIteratorAdapter),
    /// An SSTable iterator.
    SsTable(SsTableIter),
    /// A pre-collected vec of entries (useful for testing).
    #[cfg(test)]
    Vec(VecIterator),
}

/// A simple in-memory iterator over a pre-built entry vector.
#[cfg(test)]
#[derive(Debug)]
pub struct VecIterator {
    entries: Vec<Entry>,
    pos: usize,
}

#[cfg(test)]
impl VecIterator {
    /// Create a new iterator over the given entries.
    pub fn new(entries: Vec<Entry>) -> Self {
        Self { entries, pos: 0 }
    }
}

#[cfg(test)]
impl AsyncKvIterator for VecIterator {
    async fn next(&mut self) -> Result<Option<Entry>, SsTableError> {
        if self.pos >= self.entries.len() {
            return Ok(None);
        }
        let entry = self.entries[self.pos].clone();
        self.pos += 1;
        Ok(Some(entry))
    }
}

impl IterSource {
    /// Advance to the next entry, dispatching to the concrete type.
    pub async fn next(&mut self) -> Result<Option<Entry>, SsTableError> {
        match self {
            Self::MemTable(it) => it.next().await,
            Self::SsTable(it) => it.next().await,
            #[cfg(test)]
            Self::Vec(it) => it.next().await,
        }
    }
}

/// An entry held in the merge heap, tagged with its source index.
struct HeapEntry {
    /// The entry from the source iterator.
    entry: Entry,
    /// Index into `MergeIterator::sources` identifying which iterator produced
    /// this entry.
    source_idx: usize,
}

impl PartialEq for HeapEntry {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for HeapEntry {}

impl PartialOrd for HeapEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for HeapEntry {
    /// Compare by internal key order. Ties are broken by source index so that
    /// lower-indexed sources (higher priority) sort first.
    fn cmp(&self, other: &Self) -> Ordering {
        self.entry
            .key
            .cmp(&other.entry.key)
            .then_with(|| self.source_idx.cmp(&other.source_idx))
    }
}

use std::cmp::Reverse;

/// Merges multiple sorted [`IterSource`]s into a single sorted stream.
///
/// Uses a binary min-heap (via [`BinaryHeap<Reverse<HeapEntry>>`]) to
/// efficiently select the smallest key across all sources at each step.
///
/// # Ordering Guarantees
///
/// Given that each source yields entries in ascending internal-key order, the
/// merged output is also in ascending `InternalKey` order. For entries with the
/// same `InternalKey` across sources, the one from the lower-indexed source is
/// yielded first.
pub struct MergeIterator {
    /// The source iterators.
    sources: Vec<IterSource>,
    /// Min-heap: smallest `InternalKey` at the top (via `Reverse`).
    heap: BinaryHeap<Reverse<HeapEntry>>,
    /// Whether we have loaded the first entry from each source.
    initialized: bool,
}

impl std::fmt::Debug for MergeIterator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MergeIterator")
            .field("sources", &self.sources.len())
            .field("initialized", &self.initialized)
            .finish_non_exhaustive()
    }
}

impl MergeIterator {
    /// Create a new merge iterator over the given sources.
    ///
    /// No I/O is performed until the first call to [`next`](Self::next).
    pub fn new(sources: Vec<IterSource>) -> Self {
        let capacity = sources.len();
        Self {
            sources,
            heap: BinaryHeap::with_capacity(capacity),
            initialized: false,
        }
    }

    /// Initialize the heap by loading the first entry from each source.
    async fn init(&mut self) -> Result<(), SsTableError> {
        for (idx, source) in self.sources.iter_mut().enumerate() {
            if let Some(entry) = source.next().await? {
                self.heap.push(Reverse(HeapEntry {
                    entry,
                    source_idx: idx,
                }));
            }
        }
        Ok(())
    }

    /// Advance to the next entry in merged order.
    ///
    /// On the first call, initializes by loading one entry from each source.
    /// Subsequent calls pop the smallest entry and refill from the
    /// corresponding source.
    pub async fn next(&mut self) -> Result<Option<Entry>, SsTableError> {
        if !self.initialized {
            self.init().await?;
            self.initialized = true;
        }

        let Reverse(heap_entry) = match self.heap.pop() {
            Some(e) => e,
            None => return Ok(None),
        };

        let source_idx = heap_entry.source_idx;
        if let Some(next) = self.sources[source_idx].next().await? {
            self.heap.push(Reverse(HeapEntry {
                entry: next,
                source_idx,
            }));
        }

        Ok(Some(heap_entry.entry))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{InternalKey, SequenceNumber, ValueType};

    fn put(user_key: &[u8], seq: u64, value: &[u8]) -> Entry {
        Entry {
            key: InternalKey {
                user_key: user_key.to_vec(),
                sequence: SequenceNumber::new(seq),
                value_type: ValueType::Put,
            },
            value: value.to_vec(),
        }
    }

    async fn collect_all(iter: &mut MergeIterator) -> Vec<Entry> {
        let mut result = Vec::new();
        while let Ok(Some(entry)) = iter.next().await {
            result.push(entry);
        }
        result
    }

    #[compio::test]
    async fn memtable_iterator_adapter_basic() {
        let mt = Rc::new(MemTable::new());
        mt.insert(
            InternalKey {
                user_key: b"bbb".to_vec(),
                sequence: SequenceNumber::new(2),
                value_type: ValueType::Put,
            },
            b"val_b".to_vec(),
        );
        mt.insert(
            InternalKey {
                user_key: b"aaa".to_vec(),
                sequence: SequenceNumber::new(1),
                value_type: ValueType::Put,
            },
            b"val_a".to_vec(),
        );

        let mut adapter = MemTableIteratorAdapter::bounded(mt, None, None);
        let mut entries = Vec::new();
        while let Ok(Some(e)) = adapter.next().await {
            entries.push(e);
        }

        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].key.user_key, b"aaa");
        assert_eq!(entries[1].key.user_key, b"bbb");
    }

    #[compio::test]
    async fn memtable_adapter_is_bounded_and_lazy() {
        const ENTRY_COUNT: usize = 1_000;
        let mt = Rc::new(MemTable::new());
        for i in 0..ENTRY_COUNT {
            let user_key = format!("key-{i:04}").into_bytes();
            mt.insert(
                InternalKey {
                    user_key,
                    sequence: SequenceNumber::new(1),
                    value_type: ValueType::Put,
                },
                vec![b'v'; 32],
            );
        }

        let start = InternalKey::lookup_key(
            b"key-0400".to_vec(),
            SequenceNumber::new(SequenceNumber::MAX),
        );
        let mut adapter = MemTableIteratorAdapter::bounded(
            Rc::clone(&mt),
            Some(start),
            Some(b"key-0410".to_vec()),
        );

        let first = adapter.next().await.unwrap().unwrap();
        assert_eq!(first.key.user_key, b"key-0400");
        assert!(adapter.buffered.len() < ENTRY_COUNT);

        let mut keys = vec![first.key.user_key];
        while let Some(entry) = adapter.next().await.unwrap() {
            keys.push(entry.key.user_key);
        }
        assert_eq!(keys.len(), 10);
        assert_eq!(keys.last().unwrap().as_slice(), b"key-0409");
    }

    #[compio::test]
    async fn merge_single_source() {
        let entries = vec![
            put(b"a", 1, b"v1"),
            put(b"b", 2, b"v2"),
            put(b"c", 3, b"v3"),
        ];
        let source = IterSource::Vec(VecIterator::new(entries));
        let mut merge = MergeIterator::new(vec![source]);

        let result = collect_all(&mut merge).await;
        assert_eq!(result.len(), 3);
        assert_eq!(result[0].key.user_key, b"a");
        assert_eq!(result[1].key.user_key, b"b");
        assert_eq!(result[2].key.user_key, b"c");
    }

    #[compio::test]
    async fn merge_multiple_sources_interleaved() {
        let s0 = IterSource::Vec(VecIterator::new(vec![
            put(b"a", 1, b"v1"),
            put(b"c", 3, b"v3"),
            put(b"e", 5, b"v5"),
        ]));
        let s1 = IterSource::Vec(VecIterator::new(vec![
            put(b"b", 2, b"v2"),
            put(b"d", 4, b"v4"),
            put(b"f", 6, b"v6"),
        ]));
        let s2 = IterSource::Vec(VecIterator::new(vec![
            put(b"aa", 7, b"v7"),
            put(b"cc", 8, b"v8"),
        ]));

        let mut merge = MergeIterator::new(vec![s0, s1, s2]);
        let result = collect_all(&mut merge).await;

        let keys: Vec<&[u8]> = result.iter().map(|e| e.key.user_key.as_slice()).collect();
        assert_eq!(
            keys,
            vec![b"a" as &[u8], b"aa", b"b", b"c", b"cc", b"d", b"e", b"f"]
        );
    }

    #[compio::test]
    async fn merge_duplicates_ordered_by_sequence() {
        let s0 = IterSource::Vec(VecIterator::new(vec![put(b"x", 5, b"newest")]));
        let s1 = IterSource::Vec(VecIterator::new(vec![put(b"x", 3, b"middle")]));
        let s2 = IterSource::Vec(VecIterator::new(vec![put(b"x", 1, b"oldest")]));

        let mut merge = MergeIterator::new(vec![s0, s1, s2]);
        let result = collect_all(&mut merge).await;

        assert_eq!(result.len(), 3);
        assert_eq!(result[0].value, b"newest");
        assert_eq!(result[1].value, b"middle");
        assert_eq!(result[2].value, b"oldest");
    }

    #[compio::test]
    async fn merge_with_empty_sources() {
        let s0 = IterSource::Vec(VecIterator::new(vec![]));
        let s1 = IterSource::Vec(VecIterator::new(vec![
            put(b"a", 1, b"v1"),
            put(b"b", 2, b"v2"),
        ]));
        let s2 = IterSource::Vec(VecIterator::new(vec![]));

        let mut merge = MergeIterator::new(vec![s0, s1, s2]);
        let result = collect_all(&mut merge).await;

        assert_eq!(result.len(), 2);
        assert_eq!(result[0].key.user_key, b"a");
        assert_eq!(result[1].key.user_key, b"b");
    }

    #[compio::test]
    async fn merge_all_empty() {
        let s0 = IterSource::Vec(VecIterator::new(vec![]));
        let s1 = IterSource::Vec(VecIterator::new(vec![]));

        let mut merge = MergeIterator::new(vec![s0, s1]);
        let result = merge.next().await.unwrap();
        assert!(result.is_none());
    }
}
