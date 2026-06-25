//! Snapshot registry and point-in-time snapshot types.
//!
//! This module provides:
//! - [`SnapshotRegistry`]: a reference-counted multiset tracking which sequence
//!   numbers have live snapshots, used to determine the compaction floor.
//! - [`Snapshot`]: a consistent point-in-time view of the database that pins a
//!   sequence number and version so that reads always see data as of the moment
//!   the snapshot was taken.

use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use compdb_algo::types::{InternalKey, LookupResult, SequenceNumber};
use compdb_io::{manifest::Version, sstable::SsTableMeta};

use crate::db::{DbInner, Error};

// ---------------------------------------------------------------------------
// SnapshotRegistry
// ---------------------------------------------------------------------------

/// Reference-counted multiset of pinned snapshot sequences.
///
/// Tracks which sequence numbers have live snapshots. The smallest live
/// sequence determines the compaction floor — entries below that sequence
/// visible only to the snapshot must not be dropped by compaction.
pub(crate) struct SnapshotRegistry {
    counts: RefCell<BTreeMap<u64, usize>>,
}

impl SnapshotRegistry {
    /// Create an empty registry.
    pub(crate) fn new() -> Self {
        Self {
            counts: RefCell::new(BTreeMap::new()),
        }
    }

    /// Register a new snapshot at the given sequence.
    pub(crate) fn acquire(&self, seq: SequenceNumber) {
        let mut counts = self.counts.borrow_mut();
        *counts.entry(seq.get()).or_insert(0) += 1;
    }

    /// Release a snapshot at the given sequence.
    ///
    /// Decrements the reference count; removes the entry when it reaches zero.
    pub(crate) fn release(&self, seq: SequenceNumber) {
        let mut counts = self.counts.borrow_mut();
        if let Some(count) = counts.get_mut(&seq.get()) {
            *count -= 1;
            if *count == 0 {
                counts.remove(&seq.get());
            }
        }
    }

    /// Smallest live snapshot sequence, or `fallback` if no snapshots are live.
    ///
    /// Used to determine the compaction floor: entries with sequence numbers
    /// below this value (and not the newest version of a user key) may be
    /// dropped during compaction.
    pub(crate) fn smallest(&self, fallback: SequenceNumber) -> SequenceNumber {
        let counts = self.counts.borrow();
        counts
            .keys()
            .next()
            .map(|&s| SequenceNumber::new(s))
            .unwrap_or(fallback)
    }
}

// ---------------------------------------------------------------------------
// Snapshot
// ---------------------------------------------------------------------------

/// A consistent point-in-time view of the database.
///
/// Holds a pinned sequence number and version so that:
/// - Reads via [`Snapshot::get`] always see data as of the snapshot's sequence.
/// - Compaction does not delete entries visible at this snapshot's sequence
///   (the registry keeps the sequence alive until the snapshot is dropped).
///
/// Created via [`Db::snapshot`](crate::db::Db::snapshot). Dropping the snapshot
/// releases the pinned sequence from the registry.
pub struct Snapshot {
    sequence: SequenceNumber,
    version: Rc<Version>,
    inner: Rc<DbInner>,
}

impl std::fmt::Debug for Snapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Snapshot")
            .field("sequence", &self.sequence)
            .finish_non_exhaustive()
    }
}

impl Snapshot {
    /// Create a new snapshot (called by `Db::snapshot`).
    pub(crate) fn new(sequence: SequenceNumber, version: Rc<Version>, inner: Rc<DbInner>) -> Self {
        Self {
            sequence,
            version,
            inner,
        }
    }

    /// The sequence number at which this snapshot was taken.
    pub fn sequence(&self) -> SequenceNumber {
        self.sequence
    }

    /// Get the value for a key at this snapshot's point in time.
    ///
    /// Searches: active memtable → immutable memtable → SSTables, but only
    /// considers entries with sequence ≤ this snapshot's sequence.
    ///
    /// # Errors
    ///
    /// Returns [`Error`] on I/O failure when reading SSTables.
    pub async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        let lookup_key = InternalKey::lookup_key(key.to_vec(), self.sequence);

        // 1. Active memtable.
        let result = self.inner.memtable.borrow().get(key, self.sequence);
        match result {
            LookupResult::Found(v) => return Ok(Some(v)),
            LookupResult::Deleted => return Ok(None),
            LookupResult::NotFound => {}
        }

        // 2. Immutable memtable.
        let imm_result = {
            let imm = self.inner.imm_memtable.borrow();
            imm.as_ref().map(|m| m.get(key, self.sequence))
        };
        if let Some(result) = imm_result {
            match result {
                LookupResult::Found(v) => return Ok(Some(v)),
                LookupResult::Deleted => return Ok(None),
                LookupResult::NotFound => {}
            }
        }

        // 3. SSTables via the pinned version.
        self.search_sstables(&lookup_key).await
    }

    /// Search SSTables in the pinned version for the given lookup key.
    async fn search_sstables(&self, lookup_key: &InternalKey) -> Result<Option<Vec<u8>>, Error> {
        // L0: check each file newest-first.
        if let Some(l0_files) = self.version.levels.first() {
            for meta in l0_files {
                if lookup_key.user_key < meta.smallest_key.user_key
                    || lookup_key.user_key > meta.largest_key.user_key
                {
                    continue;
                }
                let result = self.search_sst(meta, lookup_key).await?;
                match result {
                    LookupResult::Found(v) => return Ok(Some(v)),
                    LookupResult::Deleted => return Ok(None),
                    LookupResult::NotFound => {}
                }
            }
        }

        // L1+: binary search.
        for level_files in self.version.levels.iter().skip(1) {
            if level_files.is_empty() {
                continue;
            }
            let idx =
                level_files.partition_point(|m| m.smallest_key.user_key <= lookup_key.user_key);
            if idx == 0 {
                continue;
            }
            let meta = &level_files[idx - 1];
            if lookup_key.user_key > meta.largest_key.user_key {
                continue;
            }
            let result = self.search_sst(meta, lookup_key).await?;
            match result {
                LookupResult::Found(v) => return Ok(Some(v)),
                LookupResult::Deleted => return Ok(None),
                LookupResult::NotFound => {}
            }
        }

        Ok(None)
    }

    /// Point-lookup in a single SSTable via the table cache.
    async fn search_sst(
        &self,
        meta: &SsTableMeta,
        lookup_key: &InternalKey,
    ) -> Result<LookupResult, Error> {
        let reader = self.inner.table_cache.get_reader(meta.file_number).await?;
        let result = reader.get(lookup_key).await?;
        Ok(result)
    }
}

impl Drop for Snapshot {
    fn drop(&mut self) {
        self.inner.snapshots.release(self.sequence);
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_acquire_release() {
        let reg = SnapshotRegistry::new();
        let fallback = SequenceNumber::new(100);

        // No snapshots — smallest returns fallback.
        assert_eq!(reg.smallest(fallback).get(), 100);

        // Acquire two at seq 5, one at seq 10.
        let s5 = SequenceNumber::new(5);
        let s10 = SequenceNumber::new(10);
        reg.acquire(s5);
        reg.acquire(s5);
        reg.acquire(s10);

        assert_eq!(reg.smallest(fallback).get(), 5);

        // Release one of the seq-5 refs.
        reg.release(s5);
        assert_eq!(reg.smallest(fallback).get(), 5);

        // Release the second.
        reg.release(s5);
        assert_eq!(reg.smallest(fallback).get(), 10);

        // Release seq 10.
        reg.release(s10);
        assert_eq!(reg.smallest(fallback).get(), 100);
    }

    #[test]
    fn registry_release_missing_is_safe() {
        let reg = SnapshotRegistry::new();
        // Releasing a sequence that was never acquired should not panic.
        reg.release(SequenceNumber::new(42));
    }
}
