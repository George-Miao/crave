//! Embedded document commands and canonical BSON values.
//!
//! [`DocumentDatabase`] is the public command/reply seam over Crave's
//! byte-oriented storage engine. [`Document`](crate::document::Document)
//! provides canonical BSON values, while the lower-level
//! [`Catalog`](crate::document::Catalog),
//! [`DocumentStore`](crate::document::DocumentStore), and
//! [`LogicalKey`](crate::document::LogicalKey) types support custom
//! transactional integrations. All operations report failures through
//! [`Error`].

mod catalog;
mod command;
mod cursor;
mod database;
mod error;
mod executor;
mod index;
mod index_build;
mod index_codec;
mod index_store;
mod key;
mod planner;
mod query;
mod session;
mod store;
mod update;
mod value;

#[doc(inline)]
pub use self::{
    catalog::{Catalog, CollectionMetadata, CollectionName, DatabaseName, Validator, ValueKind},
    command::{
        Command, CreateCollection, CreateIndex, DeleteOne, DeleteOneResult, DropCollection,
        DropIndex, Find, FindOptions, Get, InsertOne, InsertOneResult, ListIndexes, MAX_FIND_LIMIT,
        ReplaceOne, ReplaceOneResult, Reply, UpdateOne, UpdateOneResult,
    },
    cursor::{CursorBatch, CursorId},
    database::DocumentDatabase,
    error::{Error, Result},
    index::{IndexDefinition, IndexField, IndexMetadata, IndexName, IndexState},
    index_build::{INDEX_BUILD_BATCH_DOCUMENTS, INDEX_DROP_BATCH_KEYS},
    key::{
        CollectionId, DatabaseId, EncodedKey, IdKind, IndexId, KEY_FORMAT_VERSION, KeyCodecError,
        KeyComponent, LogicalKey, LogicalKeyPrefix, LogicalKeyRange, MAX_ENCODED_KEY_BYTES,
        MAX_KEY_COMPONENT_BYTES,
    },
    query::{Filter, Predicate, Projection, Sort, SortDirection, SortField},
    session::{
        DEFAULT_MAX_BATCH_BYTES, DEFAULT_MAX_BATCH_DOCUMENTS, DEFAULT_MAX_CURSOR_RESULT_BYTES,
        DEFAULT_MAX_CURSOR_RESULT_DOCUMENTS, DEFAULT_MAX_OPEN_CURSORS,
        DEFAULT_MAX_TRANSACTION_COMMANDS, Session, SessionOptions,
    },
    store::{DocumentStore, StoredDocument},
    update::{Update, UpdateOperator},
    value::{Binary, BinarySubtype, CODEC_VERSION, CodecError, CodecLimits, Document, Value},
};
pub(crate) use self::{cursor::Cursors, index_store::IndexStore};
