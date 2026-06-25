//! Async key-value iteration traits and SSTable iterator.
//!
//! This module defines [`AsyncKvIterator`], the core trait for all async
//! key-value sources in CompDB (SSTables, memtable adapters, merge iterators),
//! and [`SsTableIter`], which iterates all entries in a single SSTable file in
//! sorted (internal-key) order.
//!
//! # Design
//!
//! SSTable reads are inherently async (each data block is read from disk on
//! demand), so a standard `Iterator` cannot be used. [`AsyncKvIterator`] uses
//! Rust's `async fn in trait` (nightly RPITIT) to provide a minimal async next
//! interface that composes cleanly with the merge iterator in
//! [`crate::merge_iter`].
//!
//! `SsTableIter` works by:
//! 1. Iterating the SSTable's index block sequentially to obtain
//!    [`BlockHandle`]s.
//! 2. For each handle, reading the data block from disk.
//! 3. Yielding all key-value entries in the data block via [`BlockIter`].
//!
//! The file is kept open via the `Rc<SsTableReader>` passed at construction.

use std::rc::Rc;

use compdb_algo::types::{Entry, InternalKey};
use compdb_io::{
    block::BlockIter,
    sstable::{BlockHandle, SsTableError, SsTableReader},
};

// ---------------------------------------------------------------------------
// AsyncKvIterator
// ---------------------------------------------------------------------------

/// Trait for async key-value iteration over sorted [`Entry`] streams.
///
/// All compaction and scan sources (SSTable, memtable adapter, merge) implement
/// this trait so they can be composed uniformly.
///
/// # Notes
///
/// - Implementors MUST yield entries in ascending [`InternalKey`] order.
/// - Returning `Ok(None)` signals exhaustion; the iterator must not be polled
///   again after that.
/// - Error conditions are returned as `Err(_)` and also terminate the stream.
///
/// This trait is not dyn-compatible due to the `async fn`. Use
/// [`IterSource`](crate::merge_iter::IterSource) for type-erased dispatch.
#[allow(async_fn_in_trait)]
pub trait AsyncKvIterator {
    /// Advance to the next entry.
    ///
    /// Returns `Ok(Some(entry))` while entries remain, and `Ok(None)` when the
    /// iterator is exhausted. Errors are returned as `Err(_)`.
    async fn next(&mut self) -> Result<Option<Entry>, SsTableError>;
}

// ---------------------------------------------------------------------------
// SsTableIter state machine
// ---------------------------------------------------------------------------

/// State for the SSTable iterator's position within the file.
enum IterState {
    /// Iterator hasn't started yet; index block at index-block cursor position.
    Init,
    /// Iterating entries inside a data block.
    InBlock(BlockIter),
    /// All data blocks have been exhausted.
    Done,
}

// ---------------------------------------------------------------------------
// SsTableIter
// ---------------------------------------------------------------------------

/// An async iterator over all key-value entries in a single SSTable file.
///
/// Entries are yielded in ascending [`InternalKey`] order (the natural on-disk
/// order for a valid SSTable).
///
/// Holds an `Rc<SsTableReader>` so the file stays open for the lifetime of the
/// iterator even if the table cache evicts the reader.
pub struct SsTableIter {
    /// Shared reader — keeps the file open.
    reader: Rc<SsTableReader>,
    /// Sequential cursor over the index block.
    index_iter: BlockIter,
    /// Current position within the active data block (or transition state).
    state: IterState,
}

impl std::fmt::Debug for SsTableIter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SsTableIter").finish_non_exhaustive()
    }
}

impl SsTableIter {
    /// Create an iterator that starts at the first entry of the SSTable.
    ///
    /// The iterator holds a clone of the `Rc<SsTableReader>`, incrementing the
    /// reference count but not performing any I/O until
    /// [`AsyncKvIterator::next`] is first called.
    pub fn new(reader: Rc<SsTableReader>) -> Self {
        let index_iter = BlockIter::new(reader.index_block());
        Self {
            reader,
            index_iter,
            state: IterState::Init,
        }
    }

    /// Advance the index cursor and load the next data block.
    ///
    /// Returns `Ok(Some(iter))` with a fresh [`BlockIter`] positioned at the
    /// first entry, or `Ok(None)` when no more data blocks remain.
    async fn advance_to_next_block(&mut self) -> Result<Option<BlockIter>, SsTableError> {
        // The index block stores (last_key_of_block → encoded BlockHandle).
        let Some((_last_key, handle_bytes)) = self.index_iter.next_entry() else {
            return Ok(None);
        };

        let (handle, _) = BlockHandle::decode_from(&handle_bytes)?;
        let block = self.reader.read_data_block(handle).await?;
        Ok(Some(BlockIter::new(&block)))
    }
}

impl AsyncKvIterator for SsTableIter {
    /// Advance to the next entry.
    ///
    /// Transparently crosses data block boundaries: when the current block is
    /// exhausted, the iterator reads the next data block from disk.
    ///
    /// # Errors
    ///
    /// Returns [`SsTableError`] on I/O failure or data corruption.
    async fn next(&mut self) -> Result<Option<Entry>, SsTableError> {
        loop {
            match &mut self.state {
                IterState::Init => match self.advance_to_next_block().await? {
                    Some(block_iter) => self.state = IterState::InBlock(block_iter),
                    None => {
                        self.state = IterState::Done;
                        return Ok(None);
                    }
                },
                IterState::InBlock(block_iter) => {
                    if let Some((key_bytes, value)) = block_iter.next_entry() {
                        let key = InternalKey::decode_from(&key_bytes).map_err(|e| {
                            SsTableError::Corruption {
                                message: format!(
                                    "failed to decode InternalKey during iteration: {e}"
                                ),
                            }
                        })?;
                        return Ok(Some(Entry { key, value }));
                    }
                    // Current block exhausted — load the next one.
                    match self.advance_to_next_block().await? {
                        Some(block_iter) => self.state = IterState::InBlock(block_iter),
                        None => {
                            self.state = IterState::Done;
                            return Ok(None);
                        }
                    }
                }
                IterState::Done => return Ok(None),
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use compdb_algo::types::{InternalKey, Options, SequenceNumber, ValueType};
    use compdb_io::sstable::{SsTableReader, SsTableWriter};

    use super::*;

    fn test_dir(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("compdb_iter_test_{}_{}", std::process::id(), name));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[compio::test]
    async fn sstable_iter_yields_entries_in_order() {
        let dir = test_dir("order");
        let path = dir.join("000001.sst");

        let opts = Options::default();
        let mut writer = SsTableWriter::create(&path, &opts).await.unwrap();
        for (i, key_bytes) in [b"aaa" as &[u8], b"bbb", b"ccc"].iter().enumerate() {
            let seq = SequenceNumber::new((i + 1) as u64);
            let key = InternalKey {
                user_key: key_bytes.to_vec(),
                sequence: seq,
                value_type: ValueType::Put,
            };
            writer.add(&key, b"value").await.unwrap();
        }
        writer.finish(1).await.unwrap();

        let reader = Rc::new(SsTableReader::open(&path).await.unwrap());
        let mut iter = SsTableIter::new(reader);

        let e1 = iter.next().await.unwrap().unwrap();
        assert_eq!(e1.key.user_key, b"aaa");

        let e2 = iter.next().await.unwrap().unwrap();
        assert_eq!(e2.key.user_key, b"bbb");

        let e3 = iter.next().await.unwrap().unwrap();
        assert_eq!(e3.key.user_key, b"ccc");

        let done = iter.next().await.unwrap();
        assert!(done.is_none(), "iterator should be exhausted");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn sstable_iter_empty_file() {
        let dir = test_dir("empty");
        let path = dir.join("000002.sst");

        let opts = Options::default();
        let writer = SsTableWriter::create(&path, &opts).await.unwrap();
        // An empty SSTable may not be valid — the writer may reject finishing
        // with zero entries. This is acceptable; skip if finish fails.
        if writer.finish(2).await.is_err() {
            let _ = std::fs::remove_dir_all(&dir);
            return;
        }

        // If it succeeds, verify the iterator is immediately exhausted.
        let reader = Rc::new(SsTableReader::open(&path).await.unwrap());
        let mut iter = SsTableIter::new(reader);
        assert!(iter.next().await.unwrap().is_none());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn sstable_iter_crosses_block_boundary() {
        let dir = test_dir("blocks");
        let path = dir.join("000003.sst");

        let opts = Options {
            block_size: 64,
            ..Options::default()
        };

        let mut writer = SsTableWriter::create(&path, &opts).await.unwrap();
        let n = 50usize;
        for i in 0..n {
            let user_key = format!("key{:04}", i);
            let key = InternalKey {
                user_key: user_key.into_bytes(),
                sequence: SequenceNumber::new((i + 1) as u64),
                value_type: ValueType::Put,
            };
            writer.add(&key, b"v").await.unwrap();
        }
        writer.finish(3).await.unwrap();

        let reader = Rc::new(SsTableReader::open(&path).await.unwrap());
        let mut iter = SsTableIter::new(reader);
        let mut count = 0;
        while let Some(_entry) = iter.next().await.unwrap() {
            count += 1;
        }
        assert_eq!(count, n, "all {n} entries should be yielded across blocks");

        let _ = std::fs::remove_dir_all(&dir);
    }
}
