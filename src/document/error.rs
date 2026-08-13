//! Errors returned by the persistent document layer.

use snafu::Snafu;

use super::{CodecError, CursorId, KeyCodecError};
use crate::{CommitError, ExpectedVersion};

/// A result returned by the document layer.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// A persistent catalog or document-store failure.
#[derive(Debug, Snafu)]
#[non_exhaustive]
pub enum Error {
    /// A database or collection name is empty or otherwise invalid.
    #[snafu(display("invalid {kind} name {name:?}: {reason}"))]
    InvalidName {
        /// The named object category.
        kind: &'static str,
        /// The rejected name.
        name: String,
        /// Why the name was rejected.
        reason: &'static str,
    },

    /// A named catalog object already exists.
    #[snafu(display("{kind} {name:?} already exists"))]
    AlreadyExists {
        /// The catalog object category.
        kind: &'static str,
        /// The duplicate name.
        name: String,
    },

    /// A named catalog object or primary document was not found.
    #[snafu(display("{kind} {name:?} was not found"))]
    NotFound {
        /// The missing object category.
        kind: &'static str,
        /// The missing object's printable identity.
        name: String,
    },

    /// An insert used a primary key that already exists in the collection.
    #[snafu(display("duplicate primary key in collection {collection:?}"))]
    DuplicatePrimaryKey {
        /// The collection containing the existing primary key.
        collection: String,
    },

    /// A document or deterministic upsert seed has no `_id` field.
    #[snafu(display("document is missing required _id field"))]
    MissingId,

    /// A replacement attempted to change a document's `_id` field.
    #[snafu(display("replacement cannot change the immutable _id field"))]
    ImmutableId,

    /// A command option failed validation before execution.
    #[snafu(display("invalid document command: {reason}"))]
    InvalidCommand {
        /// Why the command is invalid.
        reason: String,
    },

    /// A transaction was begun while this reusable session was already active.
    #[snafu(display("the session already has an active transaction"))]
    AlreadyActive,

    /// A transactional operation was requested while the session was idle.
    #[snafu(display("the session has no active transaction"))]
    NoActiveTransaction,

    /// A session-owned resource exceeded its configured hard limit.
    #[snafu(display("{resource} uses {actual} items; limit is {limit}"))]
    ResourceLimit {
        /// The resource that cannot accept another item.
        resource: &'static str,
        /// The number of items requested.
        actual: usize,
        /// The configured hard limit.
        limit: usize,
    },

    /// A cursor identifier is not open in the active transaction.
    #[snafu(display("cursor {id} was not found"))]
    CursorNotFound {
        /// The unknown or already closed cursor identifier.
        id: CursorId,
    },

    /// A command cannot run inside an explicit transaction.
    #[snafu(display("unsupported operation {operation}: {reason}"))]
    UnsupportedOperation {
        /// The operation that is not supported in this context.
        operation: &'static str,
        /// Why this operation cannot run here.
        reason: &'static str,
    },

    /// A dotted query path is malformed.
    #[snafu(display("invalid query path {path:?}: {reason}"))]
    InvalidQueryPath {
        /// The rejected path.
        path: String,
        /// Why the path is invalid.
        reason: &'static str,
    },

    /// A projection specification is empty or mixes incompatible modes.
    #[snafu(display("invalid projection: {reason}"))]
    InvalidProjection {
        /// Why the projection is invalid.
        reason: &'static str,
    },

    /// A sort specification has no fields.
    #[snafu(display("invalid sort: {reason}"))]
    InvalidSort {
        /// Why the sort is invalid.
        reason: &'static str,
    },

    /// A secondary-index definition violates a structural invariant.
    #[snafu(display("invalid index definition: {reason}"))]
    InvalidIndexDefinition {
        /// Why the definition is invalid.
        reason: String,
    },

    /// A requested persistent index lifecycle transition is not allowed.
    #[snafu(display("cannot transition index from {from} to {to}"))]
    InvalidIndexStateTransition {
        /// The current state name.
        from: &'static str,
        /// The requested state name.
        to: &'static str,
    },

    /// More than one indexed field produced an array for one multikey document.
    #[snafu(display("multikey index paths {first:?} and {second:?} both contain arrays"))]
    ParallelIndexArrays {
        /// The first array-valued path.
        first: String,
        /// The second array-valued path.
        second: String,
    },

    /// One encoded index tuple exceeds the supported key-component limit.
    #[snafu(display("encoded index tuple uses {actual} bytes; limit is {limit}"))]
    IndexTupleTooLarge {
        /// The encoded byte length.
        actual: usize,
        /// The supported byte limit.
        limit: usize,
    },

    /// One document expands into more index tuples than supported.
    #[snafu(display("document produces {actual} index tuples; limit is {limit}"))]
    TooManyIndexTuples {
        /// The generated tuple count.
        actual: usize,
        /// The supported tuple-count limit.
        limit: usize,
    },

    /// Persisted tuple bytes use an unsupported codec version.
    #[snafu(display(
        "unsupported index tuple codec version {found}; supported version is {supported}"
    ))]
    UnsupportedIndexCodecVersion {
        /// The version found in persisted bytes.
        found: u8,
        /// The only version supported by this build.
        supported: u8,
    },

    /// Persisted tuple bytes are malformed.
    #[snafu(display("malformed index tuple at byte {offset}: {reason}"))]
    MalformedIndexTuple {
        /// The byte offset where decoding failed.
        offset: usize,
        /// The deterministic decoding failure.
        reason: &'static str,
    },

    /// A unique secondary-index tuple already belongs to another document.
    #[snafu(display("duplicate key for unique index {index:?}"))]
    DuplicateIndexKey {
        /// The unique index name.
        index: String,
    },

    /// A persisted secondary-index entry is malformed or inconsistent.
    #[snafu(display("corrupt index {index:?}: {reason}"))]
    CorruptIndex {
        /// The affected index name.
        index: String,
        /// The detected storage invariant violation.
        reason: String,
    },

    /// An update has no operators.
    #[snafu(display("update must contain at least one operator"))]
    EmptyUpdate,

    /// An update path is malformed or targets immutable `_id`.
    #[snafu(display("invalid update path {path:?}: {reason}"))]
    InvalidUpdatePath {
        /// The rejected path.
        path: String,
        /// Why the path is invalid.
        reason: &'static str,
    },

    /// Two update paths overlap and cannot be applied deterministically.
    #[snafu(display("conflicting update paths {first:?} and {second:?}"))]
    ConflictingUpdatePaths {
        /// The first conflicting path.
        first: String,
        /// The second conflicting path.
        second: String,
    },

    /// An increment operand or current field value is not numeric.
    #[snafu(display("increment requires numeric values at path {path:?}"))]
    NonNumericIncrement {
        /// The field being incremented.
        path: String,
    },

    /// An integer increment exceeded the supported `i64` range.
    #[snafu(display("integer increment overflow at path {path:?}"))]
    IncrementOverflow {
        /// The field being incremented.
        path: String,
    },

    /// An upsert filter cannot be converted into one deterministic document.
    #[snafu(display("invalid upsert filter: {reason}"))]
    InvalidUpsertFilter {
        /// Why the filter cannot seed an upsert.
        reason: &'static str,
    },

    /// A conditional mutation was attempted with a staged document.
    #[snafu(display("a staged document has no persisted version for a conditional mutation"))]
    UnversionedDocument,

    /// A document does not satisfy its collection's persisted validator.
    #[snafu(display("document validation failed for field {field:?}: {reason}"))]
    Validation {
        /// The field that failed validation.
        field: String,
        /// The failed rule.
        reason: String,
    },

    /// A versioned catalog record is malformed or unsupported.
    #[snafu(display("corrupt catalog record {record:?}: {reason}"))]
    CorruptCatalog {
        /// The physical catalog record name.
        record: String,
        /// The deterministic format error.
        reason: String,
    },

    /// A stored primary document is malformed or disagrees with its key.
    #[snafu(display("corrupt stored document: {reason}"))]
    CorruptDocument {
        /// The detected storage invariant violation.
        reason: String,
    },

    /// A persistent identifier counter cannot allocate another identifier.
    #[snafu(display("{kind} identifier space is exhausted"))]
    IdExhausted {
        /// The exhausted identifier category.
        kind: &'static str,
    },

    /// A canonical BSON value could not be encoded or decoded.
    #[snafu(display("document codec error: {source}"))]
    Codec {
        /// The exact codec failure.
        source: CodecError,
    },

    /// A logical storage key could not be encoded or decoded.
    #[snafu(display("document key codec error: {source}"))]
    KeyCodec {
        /// The exact key-codec failure.
        source: KeyCodecError,
    },

    /// The underlying storage engine failed.
    #[snafu(display("document storage error: {source}"))]
    Storage {
        /// The storage-engine failure.
        source: crate::Error,
    },

    /// A conditional transaction commit observed a concurrent write.
    #[snafu(display("document transaction conflict for key {key:?}: expected {expected:?}"))]
    Conflict {
        /// The physical key whose condition failed.
        key: Vec<u8>,
        /// The condition that did not match.
        expected: ExpectedVersion,
    },
}

impl Error {
    /// Converts a storage transaction commit failure without hiding conflicts.
    pub fn from_commit(error: CommitError) -> Self {
        match error {
            CommitError::Conflict { key, expected } => Self::Conflict { key, expected },
            CommitError::Storage { source } => Self::Storage { source },
        }
    }

    /// Returns whether retrying from a new transaction snapshot can succeed.
    #[must_use]
    pub const fn is_retryable(&self) -> bool {
        matches!(self, Self::Conflict { .. })
    }
}

impl From<CodecError> for Error {
    fn from(source: CodecError) -> Self {
        Self::Codec { source }
    }
}

impl From<KeyCodecError> for Error {
    fn from(source: KeyCodecError) -> Self {
        Self::KeyCodec { source }
    }
}

impl From<crate::Error> for Error {
    fn from(source: crate::Error) -> Self {
        Self::Storage { source }
    }
}

impl From<CommitError> for Error {
    fn from(error: CommitError) -> Self {
        Self::from_commit(error)
    }
}
