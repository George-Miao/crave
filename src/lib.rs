//! Crave is an embedded LSM-tree key-value database built on compio.
//!
//! The byte-oriented API opens a [`Db`], configures it with [`Options`], writes
//! with [`WriteBatch`] or a conditional [`Transaction`], creates point-in-time
//! [`Snapshot`]s, and scans with [`DbIterator`]. [`DocumentDatabase`] provides
//! typed, durable document commands and replies over the same embedded storage
//! handle. WAL handling, SSTables, caches, compaction, and other storage
//! internals remain private implementation details.
//!
//! An open [`Db`] exclusively owns its database directory. Closing a handle is
//! idempotent, releases that ownership, and makes later access return
//! [`Error::Closed`]. A durable I/O failure instead leaves the handle poisoned,
//! so later access returns [`Error::Poisoned`] with the first failure context.
//!
//! # Example
//!
//! ```no_run
//! use crave::{Db, Options, WriteBatch};
//!
//! # async fn demo() -> Result<(), crave::Error> {
//! let db = Db::open("./example-db", Options::default()).await?;
//! db.put(b"hello", b"world").await?;
//!
//! let mut batch = WriteBatch::new();
//! batch.put(b"key1", b"value1");
//! batch.delete(b"old-key");
//! db.write(batch).await?;
//!
//! let value = db.get(b"hello").await?;
//! assert_eq!(value.as_deref(), Some(b"world".as_slice()));
//!
//! db.close().await?;
//! # Ok(())
//! # }
//! ```

mod algo;
/// Canonical document values, logical storage keys, and persistent document
/// data.
pub mod document;
mod engine;
mod io;

pub(crate) use self::{
    algo::{bloom, error, memtable, skiplist, types, varint},
    engine::{compaction, db, db_iter, iter, merge_iter, snapshot, table_cache, transaction},
    io::{block, manifest, sstable, wal},
};
#[doc(inline)]
pub use self::{
    algo::{error::Limit, types::Options},
    document::{
        Command, CreateIndex, CursorBatch, CursorId, DEFAULT_MAX_BATCH_BYTES,
        DEFAULT_MAX_BATCH_DOCUMENTS, DEFAULT_MAX_CURSOR_RESULT_BYTES,
        DEFAULT_MAX_CURSOR_RESULT_DOCUMENTS, DEFAULT_MAX_OPEN_CURSORS,
        DEFAULT_MAX_TRANSACTION_COMMANDS, DocumentDatabase, DropIndex, INDEX_BUILD_BATCH_DOCUMENTS,
        INDEX_DROP_BATCH_KEYS, IndexDefinition, IndexField, IndexMetadata, IndexName, IndexState,
        ListIndexes, Reply, Session, SessionOptions,
    },
    engine::db::{Db, Error, WriteBatch},
    engine::db_iter::DbIterator,
    engine::snapshot::Snapshot,
    engine::transaction::{
        Commit, CommitError, ExpectedVersion, Record, RecordEntry, RecordVersion, Transaction,
        TxnOptions,
    },
};

#[cfg(feature = "remote")]
pub mod cli;
#[cfg(feature = "remote")]
pub mod remote;
