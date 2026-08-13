//! Database-level iterator that deduplicates user keys and handles tombstones.
//!
//! [`DbIterator`] wraps a [`MergeIterator`]
//! and applies snapshot visibility and deduplication logic:
//!
//! - Only the newest version of each user key visible at the iterator's
//!   sequence number is yielded.
//! - Deleted keys (tombstones) are skipped entirely.
//! - Optional inclusive start and exclusive end bounds provide range scan
//!   semantics.

use std::rc::{Rc, Weak};

use crate::{
    db::{DbInner, Error},
    error::Limit,
    merge_iter::MergeIterator,
    types::{Entry, SequenceNumber, ValueType},
};

/// RAII reservation for one live database cursor.
pub(crate) struct CursorGuard {
    inner: Weak<DbInner>,
}

impl CursorGuard {
    /// Reserve one cursor slot or return the configured resource error.
    pub(crate) fn acquire(inner: &Rc<DbInner>, limit: usize) -> Result<Self, Error> {
        let current = inner.live_cursors.get();
        if current >= limit {
            return Err(Error::ResourceExhausted {
                resource: Limit::LiveCursors,
                actual: current.saturating_add(1),
                limit,
            });
        }
        inner.live_cursors.set(current + 1);
        Ok(Self {
            inner: Rc::downgrade(inner),
        })
    }

    /// Reject cursor access after its database closes or is poisoned.
    fn ensure_open(&self) -> Result<(), Error> {
        self.inner.upgrade().ok_or(Error::Closed)?.ensure_open()
    }

    /// Poison the database after an iterator I/O failure.
    fn record_failure(&self, error: &Error) {
        if let Some(inner) = self.inner.upgrade() {
            inner.record_failure(error);
        }
    }
}

impl Drop for CursorGuard {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.upgrade() {
            inner
                .live_cursors
                .set(inner.live_cursors.get().saturating_sub(1));
            if inner.ensure_open().is_ok() {
                let _ = inner.reclaim_obsolete_ssts();
            }
        }
    }
}

/// An iterator over database entries that deduplicates user keys.
///
/// Yields only the newest version of each user key visible at the iterator's
/// sequence number. Tombstones cause the key to be skipped (not yielded).
///
/// Created via [`Db::iter`](crate::db::Db::iter) or
/// [`Db::range`](crate::db::Db::range).
///
/// # Usage
///
/// ```ignore
/// let mut iter = db.iter().await?;
/// while iter.next().await? {
///     println!("{:?} => {:?}", iter.key(), iter.value());
/// }
/// ```
pub struct DbIterator {
    /// The underlying merge iterator over all sources.
    merge: MergeIterator,
    /// Snapshot sequence: only entries with seq ≤ this are visible.
    sequence: SequenceNumber,
    /// Current entry (user_key, value) — valid after `next()` returns `true`.
    current: Option<(Vec<u8>, Vec<u8>)>,
    /// Inclusive start bound for range iteration. `None` = unbounded.
    start_bound: Option<Vec<u8>>,
    /// Exclusive end bound for range iteration. `None` = unbounded.
    end_bound: Option<Vec<u8>>,
    /// Buffered entry consumed from the merge iterator but not yet processed.
    /// Used to implement "peek" semantics without modifying `MergeIterator`.
    pending: Option<Entry>,
    /// Reservation in the database's live-cursor budget.
    _guard: Option<CursorGuard>,
    /// Whether the iterator has been exhausted.
    done: bool,
}

impl std::fmt::Debug for DbIterator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DbIterator")
            .field("done", &self.done)
            .finish_non_exhaustive()
    }
}

impl DbIterator {
    /// Create a `DbIterator` with inclusive start and exclusive end bounds.
    pub(crate) fn bounded(
        merge: MergeIterator,
        sequence: SequenceNumber,
        start_bound: Option<Vec<u8>>,
        end_bound: Option<Vec<u8>>,
    ) -> Self {
        Self {
            merge,
            sequence,
            current: None,
            start_bound,
            end_bound,
            pending: None,
            _guard: None,
            done: false,
        }
    }

    /// Attach a live-cursor reservation to this iterator.
    pub(crate) fn with_guard(mut self, guard: CursorGuard) -> Self {
        self._guard = Some(guard);
        self
    }

    /// Pull the next raw entry from the merge iterator (or the pending buffer).
    async fn pull(&mut self) -> Result<Option<Entry>, Error> {
        if let Some(entry) = self.pending.take() {
            return Ok(Some(entry));
        }
        let result = self.merge.next().await.map_err(Into::into);
        if let Err(error) = &result
            && let Some(guard) = &self._guard
        {
            guard.record_failure(error);
        }
        result
    }

    /// Advance to the next visible entry.
    ///
    /// Returns `Ok(true)` if a new entry is available (accessible via
    /// [`key`](Self::key) and [`value`](Self::value)), or `Ok(false)` when
    /// the iterator is exhausted.
    ///
    /// # Errors
    ///
    /// Returns [`Error`] if the database is closed or poisoned, or if an
    /// SSTable data block cannot be read.
    pub async fn next(&mut self) -> Result<bool, Error> {
        if let Some(guard) = &self._guard {
            guard.ensure_open()?;
        }
        if self.done {
            return Ok(false);
        }

        loop {
            let entry = match self.pull().await? {
                Some(e) => e,
                None => {
                    self.done = true;
                    self.current = None;
                    return Ok(false);
                }
            };

            let user_key = &entry.key.user_key;
            // Source iterators seek to this bound. Keep the check here as the
            // final public-cursor guarantee.
            if self
                .start_bound
                .as_ref()
                .is_some_and(|start| user_key.as_slice() < start.as_slice())
            {
                continue;
            }

            // Check end bound (exclusive).
            if let Some(end) = &self.end_bound
                && user_key.as_slice() >= end.as_slice()
            {
                self.done = true;
                self.current = None;
                return Ok(false);
            }

            let seq = entry.key.sequence;
            let value_type = entry.key.value_type;

            // Skip entries not visible at our snapshot sequence.
            if seq > self.sequence {
                continue;
            }

            // This is the newest visible entry for this user_key (because
            // InternalKey ordering yields higher sequences first for the same
            // user_key). We need to skip all subsequent entries with the same
            // user_key.
            let current_user_key = entry.key.user_key.clone();

            // Drain remaining versions of this user_key from the merge
            // iterator. After this, either `self.pending` holds the first entry
            // of a different user_key, or the iterator is exhausted.
            self.skip_same_user_key(&current_user_key).await?;

            // If it's a tombstone, skip to the next user_key.
            if value_type == ValueType::Delete {
                continue;
            }

            // It's a Put — yield it.
            self.current = Some((current_user_key, entry.value));
            return Ok(true);
        }
    }

    /// Consume and discard entries from the merge iterator that share the given
    /// user key. Stops when a different user key is encountered (buffered into
    /// `self.pending`) or when the iterator is exhausted.
    async fn skip_same_user_key(&mut self, user_key: &[u8]) -> Result<(), Error> {
        loop {
            let entry = match self.pull().await? {
                Some(e) => e,
                None => return Ok(()),
            };
            if entry.key.user_key != user_key {
                // Different user_key — buffer it for the next iteration.
                self.pending = Some(entry);
                return Ok(());
            }
            // Same user_key — discard and continue.
        }
    }

    /// Current user key (valid after [`next`](Self::next) returns `Ok(true)`).
    ///
    /// # Panics
    ///
    /// Panics if called when no valid entry is available.
    pub fn key(&self) -> &[u8] {
        self.current
            .as_ref()
            .expect("key() called on invalid iterator")
            .0
            .as_slice()
    }

    /// Current value (valid after [`next`](Self::next) returns `Ok(true)`).
    ///
    /// # Panics
    ///
    /// Panics if called when no valid entry is available.
    pub fn value(&self) -> &[u8] {
        self.current
            .as_ref()
            .expect("value() called on invalid iterator")
            .1
            .as_slice()
    }

    /// Whether the iterator has a valid current entry.
    pub fn valid(&self) -> bool {
        self.current.is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        merge_iter::{IterSource, MergeIterator, VecIterator},
        types::{InternalKey, SequenceNumber, ValueType},
    };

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

    fn del(user_key: &[u8], seq: u64) -> Entry {
        Entry {
            key: InternalKey {
                user_key: user_key.to_vec(),
                sequence: SequenceNumber::new(seq),
                value_type: ValueType::Delete,
            },
            value: Vec::new(),
        }
    }

    #[compio::test]
    async fn deduplicates_user_keys() {
        // Two versions of "a": seq 5 (newest visible) and seq 2.
        let entries = vec![
            put(b"a", 5, b"v5"),
            put(b"a", 2, b"v2"),
            put(b"b", 3, b"vb"),
        ];
        let source = IterSource::Vec(VecIterator::new(entries));
        let merge = MergeIterator::new(vec![source]);
        let mut iter = DbIterator::bounded(merge, SequenceNumber::new(10), None, None);

        assert!(iter.next().await.unwrap());
        assert_eq!(iter.key(), b"a");
        assert_eq!(iter.value(), b"v5");

        assert!(iter.next().await.unwrap());
        assert_eq!(iter.key(), b"b");
        assert_eq!(iter.value(), b"vb");

        assert!(!iter.next().await.unwrap());
    }

    #[compio::test]
    async fn skips_tombstones() {
        // "a" is deleted (newest visible is a Delete).
        let entries = vec![del(b"a", 5), put(b"a", 2, b"old"), put(b"b", 3, b"vb")];
        let source = IterSource::Vec(VecIterator::new(entries));
        let merge = MergeIterator::new(vec![source]);
        let mut iter = DbIterator::bounded(merge, SequenceNumber::new(10), None, None);

        assert!(iter.next().await.unwrap());
        assert_eq!(iter.key(), b"b");
        assert_eq!(iter.value(), b"vb");

        assert!(!iter.next().await.unwrap());
    }

    #[compio::test]
    async fn respects_snapshot_sequence() {
        // "a" has seq 10 (invisible at snapshot 5) and seq 3 (visible).
        let entries = vec![
            put(b"a", 10, b"future"),
            put(b"a", 3, b"visible"),
            put(b"b", 8, b"invisible_b"),
            put(b"b", 4, b"visible_b"),
        ];
        let source = IterSource::Vec(VecIterator::new(entries));
        let merge = MergeIterator::new(vec![source]);
        let mut iter = DbIterator::bounded(merge, SequenceNumber::new(5), None, None);

        assert!(iter.next().await.unwrap());
        assert_eq!(iter.key(), b"a");
        assert_eq!(iter.value(), b"visible");

        assert!(iter.next().await.unwrap());
        assert_eq!(iter.key(), b"b");
        assert_eq!(iter.value(), b"visible_b");

        assert!(!iter.next().await.unwrap());
    }

    #[compio::test]
    async fn end_bound_exclusive() {
        let entries = vec![
            put(b"a", 1, b"va"),
            put(b"b", 2, b"vb"),
            put(b"c", 3, b"vc"),
            put(b"d", 4, b"vd"),
        ];
        let source = IterSource::Vec(VecIterator::new(entries));
        let merge = MergeIterator::new(vec![source]);
        let mut iter =
            DbIterator::bounded(merge, SequenceNumber::new(10), None, Some(b"c".to_vec()));

        assert!(iter.next().await.unwrap());
        assert_eq!(iter.key(), b"a");

        assert!(iter.next().await.unwrap());
        assert_eq!(iter.key(), b"b");

        assert!(!iter.next().await.unwrap());
    }

    #[compio::test]
    async fn empty_iterator() {
        let source = IterSource::Vec(VecIterator::new(Vec::new()));
        let merge = MergeIterator::new(vec![source]);
        let mut iter = DbIterator::bounded(merge, SequenceNumber::new(10), None, None);

        assert!(!iter.next().await.unwrap());
        assert!(!iter.valid());
    }

    #[compio::test]
    async fn start_bound_is_inclusive() {
        let entries = vec![
            put(b"a", 1, b"va"),
            put(b"b", 2, b"vb"),
            put(b"c", 3, b"vc"),
        ];
        let source = IterSource::Vec(VecIterator::new(entries));
        let merge = MergeIterator::new(vec![source]);
        let mut iter = DbIterator::bounded(
            merge,
            SequenceNumber::new(10),
            Some(b"b".to_vec()),
            Some(b"c".to_vec()),
        );

        assert!(iter.next().await.unwrap());
        assert_eq!(iter.key(), b"b");
        assert!(!iter.next().await.unwrap());
    }
}
