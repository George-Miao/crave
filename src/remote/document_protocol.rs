//! Versioned typed payloads for remote document database operations.
//!
//! Frame headers remain in [`super::protocol`]. This module owns the bounded
//! payload codec used by document, transaction, cursor, and structured-error
//! frames. Every payload begins with [`DOCUMENT_PAYLOAD_VERSION`].

use std::fmt;

use snafu::Snafu;

use super::protocol::{Opcode, Status};
use crate::{
    Commit, TxnOptions,
    document::{
        CodecLimits, CollectionId, CollectionMetadata, CollectionName, Command, CreateCollection,
        CreateIndex, CursorBatch, CursorId, DatabaseId, DeleteOne, DeleteOneResult, Document,
        DropCollection, DropIndex, Error, Filter, Find, FindOptions, Get, IndexDefinition,
        IndexField, IndexId, IndexMetadata, IndexState, InsertOne, InsertOneResult, ListIndexes,
        Predicate, Projection, ReplaceOne, ReplaceOneResult, Reply, Sort, SortDirection, SortField,
        Update, UpdateOne, UpdateOneResult, UpdateOperator, Validator, Value, ValueKind,
    },
};

/// Version of the typed document payload format.
pub const DOCUMENT_PAYLOAD_VERSION: u8 = 1;
/// Largest typed payload accepted or produced by the codec.
pub const MAX_DOCUMENT_PAYLOAD_BYTES: usize = 64 * 1024 * 1024;
/// Largest UTF-8 string accepted in a typed payload.
pub const MAX_WIRE_STRING_BYTES: usize = 1024 * 1024;
/// Largest structured error message accepted in a typed payload.
pub const MAX_WIRE_ERROR_BYTES: usize = 64 * 1024;
/// Largest collection encoded in one typed payload.
pub const MAX_WIRE_ITEMS: usize = 10_000;
/// Largest nested filter depth accepted by the codec.
pub const MAX_FILTER_DEPTH: usize = 64;

const MAX_DOCUMENT_BYTES: usize = CodecLimits::DEFAULT_MAX_BYTES;
const DOCUMENT_LIMITS: CodecLimits =
    CodecLimits::new(CodecLimits::DEFAULT_MAX_DEPTH, MAX_DOCUMENT_BYTES);

/// One typed request carried by a document protocol frame.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum DocumentRequest {
    /// Executes one embedded document command.
    Execute(Command),
    /// Begins an explicit transaction with the supplied durability options.
    Begin(TxnOptions),
    /// Commits the active transaction.
    Commit,
    /// Rolls back the active transaction.
    Rollback,
    /// Opens a cursor for a validated find command.
    OpenCursor {
        /// Query whose complete result is owned by the cursor.
        find: Find,
        /// Maximum documents requested in the first batch.
        batch_documents: usize,
    },
    /// Fetches another bounded cursor batch.
    GetMore {
        /// Open session cursor identifier.
        cursor_id: CursorId,
        /// Maximum documents requested in this batch.
        batch_documents: usize,
    },
    /// Closes one open cursor.
    CloseCursor {
        /// Open session cursor identifier.
        cursor_id: CursorId,
    },
}

impl DocumentRequest {
    /// Returns the frame opcode that carries this request.
    #[must_use]
    pub const fn opcode(&self) -> Opcode {
        match self {
            Self::Execute(_) => Opcode::DocumentCommand,
            Self::Begin(_) => Opcode::TransactionBegin,
            Self::Commit => Opcode::TransactionCommit,
            Self::Rollback => Opcode::TransactionRollback,
            Self::OpenCursor { .. } => Opcode::CursorOpen,
            Self::GetMore { .. } => Opcode::CursorNext,
            Self::CloseCursor { .. } => Opcode::CursorClose,
        }
    }
}

/// One typed successful response carried by a document protocol frame.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum DocumentResponse {
    /// Reply to an embedded document command.
    Reply(Reply),
    /// An explicit transaction was begun.
    Begun,
    /// An explicit transaction committed at the reported durability level.
    Committed(Commit),
    /// An explicit transaction was rolled back.
    RolledBack,
    /// One bounded cursor result batch.
    CursorBatch(CursorBatch),
    /// One cursor was closed.
    CursorClosed,
}

/// Stable machine-readable category in a structured wire error.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ErrorCode {
    /// The frame or payload version is unsupported.
    UnsupportedVersion,
    /// The request or payload is malformed or invalid.
    InvalidArgument,
    /// The requested object or cursor does not exist.
    NotFound,
    /// A uniqueness or snapshot condition conflicted.
    Conflict,
    /// Persisted data failed an integrity check.
    Corruption,
    /// Storage input/output failed.
    Io,
    /// The database or connection is closed.
    Closed,
    /// A configured hard resource limit was exceeded.
    ResourceExhausted,
    /// The operation is not valid in the current session state.
    InvalidState,
    /// The request exceeded its deadline.
    Timeout,
    /// The request was cancelled.
    Cancelled,
    /// The server failed without a more specific public category.
    Internal,
}

impl ErrorCode {
    /// Returns the frame status corresponding to this structured code.
    #[must_use]
    pub const fn status(self) -> Status {
        match self {
            Self::UnsupportedVersion => Status::UnsupportedVersion,
            Self::InvalidArgument => Status::InvalidArgument,
            Self::NotFound => Status::NotFound,
            Self::Conflict => Status::Conflict,
            Self::Corruption => Status::Corruption,
            Self::Io => Status::IoError,
            Self::Closed => Status::Closed,
            Self::ResourceExhausted => Status::ResourceExhausted,
            Self::InvalidState => Status::InvalidState,
            Self::Timeout => Status::Timeout,
            Self::Cancelled => Status::Cancelled,
            Self::Internal => Status::ServerError,
        }
    }

    const fn tag(self) -> u8 {
        match self {
            Self::UnsupportedVersion => 0,
            Self::InvalidArgument => 1,
            Self::NotFound => 2,
            Self::Conflict => 3,
            Self::Corruption => 4,
            Self::Io => 5,
            Self::Closed => 6,
            Self::ResourceExhausted => 7,
            Self::InvalidState => 8,
            Self::Timeout => 9,
            Self::Cancelled => 10,
            Self::Internal => 11,
        }
    }

    fn from_tag(tag: u8) -> Result<Self, WireError> {
        match tag {
            0 => Ok(Self::UnsupportedVersion),
            1 => Ok(Self::InvalidArgument),
            2 => Ok(Self::NotFound),
            3 => Ok(Self::Conflict),
            4 => Ok(Self::Corruption),
            5 => Ok(Self::Io),
            6 => Ok(Self::Closed),
            7 => Ok(Self::ResourceExhausted),
            8 => Ok(Self::InvalidState),
            9 => Ok(Self::Timeout),
            10 => Ok(Self::Cancelled),
            11 => Ok(Self::Internal),
            _ => Err(invalid(format!("unknown error code tag {tag}"))),
        }
    }
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            Self::UnsupportedVersion => "unsupported version",
            Self::InvalidArgument => "invalid argument",
            Self::NotFound => "not found",
            Self::Conflict => "conflict",
            Self::Corruption => "corruption",
            Self::Io => "I/O error",
            Self::Closed => "closed",
            Self::ResourceExhausted => "resource exhausted",
            Self::InvalidState => "invalid state",
            Self::Timeout => "timeout",
            Self::Cancelled => "cancelled",
            Self::Internal => "internal error",
        };
        formatter.write_str(name)
    }
}

/// Structured error transported between a document client and server.
#[derive(Clone, Debug, PartialEq, Eq, Snafu)]
#[snafu(display("{code}: {message}"))]
pub struct WireError {
    code: ErrorCode,
    retryable: bool,
    message: String,
}

impl WireError {
    /// Creates a structured wire error.
    #[must_use]
    pub fn new(code: ErrorCode, retryable: bool, message: impl Into<String>) -> Self {
        Self {
            code,
            retryable,
            message: message.into(),
        }
    }

    /// Returns the machine-readable error category.
    #[must_use]
    pub const fn code(&self) -> ErrorCode {
        self.code
    }

    /// Returns whether the caller may retry the operation.
    #[must_use]
    pub const fn is_retryable(&self) -> bool {
        self.retryable
    }

    /// Returns the human-readable error message.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }

    /// Consumes the error and returns its human-readable message.
    #[must_use]
    pub fn into_message(self) -> String {
        self.message
    }

    /// Returns the frame status corresponding to this error.
    #[must_use]
    pub const fn status(&self) -> Status {
        self.code.status()
    }
}

impl From<Error> for WireError {
    fn from(error: Error) -> Self {
        let retryable = error.is_retryable();
        let code = match &error {
            Error::NotFound { .. } | Error::CursorNotFound { .. } => ErrorCode::NotFound,
            Error::AlreadyExists { .. }
            | Error::DuplicatePrimaryKey { .. }
            | Error::DuplicateIndexKey { .. }
            | Error::Conflict { .. } => ErrorCode::Conflict,
            Error::AlreadyActive
            | Error::NoActiveTransaction
            | Error::UnsupportedOperation { .. }
            | Error::InvalidIndexStateTransition { .. } => ErrorCode::InvalidState,
            Error::ResourceLimit { .. }
            | Error::IndexTupleTooLarge { .. }
            | Error::TooManyIndexTuples { .. }
            | Error::IdExhausted { .. } => ErrorCode::ResourceExhausted,
            Error::CorruptIndex { .. }
            | Error::CorruptCatalog { .. }
            | Error::CorruptDocument { .. }
            | Error::UnsupportedIndexCodecVersion { .. }
            | Error::MalformedIndexTuple { .. }
            | Error::KeyCodec { .. } => ErrorCode::Corruption,
            Error::Storage { source } => match source {
                crate::Error::Io { .. } | crate::Error::Poisoned { .. } => ErrorCode::Io,
                crate::Error::Corruption { .. } | crate::Error::UnsupportedFormatVersion { .. } => {
                    ErrorCode::Corruption
                }
                crate::Error::InvalidArgument { .. } => ErrorCode::InvalidArgument,
                crate::Error::InvalidSize { .. }
                | crate::Error::ResourceExhausted { .. }
                | crate::Error::SequenceExhausted { .. } => ErrorCode::ResourceExhausted,
                crate::Error::AlreadyOpen { .. } => ErrorCode::InvalidState,
                crate::Error::Closed => ErrorCode::Closed,
            },
            Error::InvalidName { .. }
            | Error::MissingId
            | Error::ImmutableId
            | Error::InvalidCommand { .. }
            | Error::InvalidQueryPath { .. }
            | Error::InvalidProjection { .. }
            | Error::InvalidSort { .. }
            | Error::InvalidIndexDefinition { .. }
            | Error::ParallelIndexArrays { .. }
            | Error::EmptyUpdate
            | Error::InvalidUpdatePath { .. }
            | Error::ConflictingUpdatePaths { .. }
            | Error::NonNumericIncrement { .. }
            | Error::IncrementOverflow { .. }
            | Error::InvalidUpsertFilter { .. }
            | Error::UnversionedDocument
            | Error::Validation { .. }
            | Error::Codec { .. } => ErrorCode::InvalidArgument,
        };
        Self::new(code, retryable, error.to_string())
    }
}

/// Stateless bounded encoder and decoder for typed document payloads.
#[derive(Clone, Copy, Debug, Default)]
pub struct DocumentWireCodec;

impl DocumentWireCodec {
    /// Encodes one typed request body.
    pub fn encode_request(request: &DocumentRequest) -> Result<Vec<u8>, WireError> {
        let mut encoder = Encoder::new();
        encoder.byte(DOCUMENT_PAYLOAD_VERSION)?;
        match request {
            DocumentRequest::Execute(command) => encoder.command(command)?,
            DocumentRequest::Begin(options) => encoder.boolean(options.is_durable())?,
            DocumentRequest::Commit | DocumentRequest::Rollback => {}
            DocumentRequest::OpenCursor {
                find,
                batch_documents,
            } => {
                encoder.find(find)?;
                validate_batch_documents(*batch_documents)?;
                encoder.count(*batch_documents, MAX_WIRE_ITEMS, "cursor batch documents")?;
            }
            DocumentRequest::GetMore {
                cursor_id,
                batch_documents,
            } => {
                encoder.u64(cursor_id.get())?;
                validate_batch_documents(*batch_documents)?;
                encoder.count(*batch_documents, MAX_WIRE_ITEMS, "cursor batch documents")?;
            }
            DocumentRequest::CloseCursor { cursor_id } => encoder.u64(cursor_id.get())?,
        }
        Ok(encoder.finish())
    }

    /// Decodes one typed request body for `opcode`.
    pub fn decode_request(opcode: Opcode, bytes: &[u8]) -> Result<DocumentRequest, WireError> {
        let mut decoder = Decoder::new(bytes)?;
        decoder.version()?;
        let request = match opcode {
            Opcode::DocumentCommand => DocumentRequest::Execute(decoder.command()?),
            Opcode::TransactionBegin => {
                let options = if decoder.boolean()? {
                    TxnOptions::durable()
                } else {
                    TxnOptions::unsynced()
                };
                DocumentRequest::Begin(options)
            }
            Opcode::TransactionCommit => DocumentRequest::Commit,
            Opcode::TransactionRollback => DocumentRequest::Rollback,
            Opcode::CursorOpen => DocumentRequest::OpenCursor {
                find: decoder.find()?,
                batch_documents: {
                    let count = decoder.count(MAX_WIRE_ITEMS, 0, "cursor batch documents")?;
                    validate_batch_documents(count)?;
                    count
                },
            },
            Opcode::CursorNext => DocumentRequest::GetMore {
                cursor_id: decoder.cursor_id()?,
                batch_documents: {
                    let count = decoder.count(MAX_WIRE_ITEMS, 0, "cursor batch documents")?;
                    validate_batch_documents(count)?;
                    count
                },
            },
            Opcode::CursorClose => DocumentRequest::CloseCursor {
                cursor_id: decoder.cursor_id()?,
            },
            _ => {
                return Err(invalid(format!(
                    "opcode {opcode:?} has no document request payload"
                )));
            }
        };
        decoder.finish()?;
        Ok(request)
    }

    /// Encodes one typed successful response body.
    pub fn encode_response(response: &DocumentResponse) -> Result<Vec<u8>, WireError> {
        let mut encoder = Encoder::new();
        encoder.byte(DOCUMENT_PAYLOAD_VERSION)?;
        match response {
            DocumentResponse::Reply(reply) => encoder.reply(reply)?,
            DocumentResponse::Begun
            | DocumentResponse::RolledBack
            | DocumentResponse::CursorClosed => {}
            DocumentResponse::Committed(commit) => {
                encoder.boolean(matches!(commit, Commit::Durable))?;
            }
            DocumentResponse::CursorBatch(batch) => encoder.cursor_batch(batch)?,
        }
        Ok(encoder.finish())
    }

    /// Decodes one typed successful response body for the request `opcode`.
    pub fn decode_response(opcode: Opcode, bytes: &[u8]) -> Result<DocumentResponse, WireError> {
        let mut decoder = Decoder::new(bytes)?;
        decoder.version()?;
        let response = match opcode {
            Opcode::DocumentCommand => DocumentResponse::Reply(decoder.reply()?),
            Opcode::TransactionBegin => DocumentResponse::Begun,
            Opcode::TransactionCommit => DocumentResponse::Committed(if decoder.boolean()? {
                Commit::Durable
            } else {
                Commit::Unsynced
            }),
            Opcode::TransactionRollback => DocumentResponse::RolledBack,
            Opcode::CursorOpen | Opcode::CursorNext => {
                DocumentResponse::CursorBatch(decoder.cursor_batch()?)
            }
            Opcode::CursorClose => DocumentResponse::CursorClosed,
            _ => {
                return Err(invalid(format!(
                    "opcode {opcode:?} has no document response payload"
                )));
            }
        };
        decoder.finish()?;
        Ok(response)
    }

    /// Encodes one structured error body.
    pub fn encode_error(error: &WireError) -> Result<Vec<u8>, WireError> {
        let mut encoder = Encoder::new();
        encoder.byte(DOCUMENT_PAYLOAD_VERSION)?;
        encoder.byte(error.code.tag())?;
        encoder.boolean(error.retryable)?;
        encoder.string_bounded(&error.message, MAX_WIRE_ERROR_BYTES, "error message")?;
        Ok(encoder.finish())
    }

    /// Decodes one structured error body.
    pub fn decode_error(bytes: &[u8]) -> Result<WireError, WireError> {
        let mut decoder = Decoder::new(bytes)?;
        decoder.version()?;
        let code = ErrorCode::from_tag(decoder.byte()?)?;
        let retryable = decoder.boolean()?;
        let message = decoder.string_bounded(MAX_WIRE_ERROR_BYTES, "error message")?;
        decoder.finish()?;
        Ok(WireError::new(code, retryable, message))
    }
}

struct Encoder {
    bytes: Vec<u8>,
}

impl Encoder {
    fn new() -> Self {
        Self {
            bytes: Vec::with_capacity(128),
        }
    }

    fn finish(self) -> Vec<u8> {
        self.bytes
    }

    fn reserve(&self, additional: usize) -> Result<(), WireError> {
        let total = self
            .bytes
            .len()
            .checked_add(additional)
            .ok_or_else(|| exhausted("document payload byte length overflow"))?;
        if total > MAX_DOCUMENT_PAYLOAD_BYTES {
            return Err(exhausted(format!(
                "document payload uses {total} bytes; limit is {MAX_DOCUMENT_PAYLOAD_BYTES}"
            )));
        }
        Ok(())
    }

    fn byte(&mut self, value: u8) -> Result<(), WireError> {
        self.reserve(1)?;
        self.bytes.push(value);
        Ok(())
    }

    fn boolean(&mut self, value: bool) -> Result<(), WireError> {
        self.byte(u8::from(value))
    }

    fn u32(&mut self, value: u32) -> Result<(), WireError> {
        self.put(&value.to_be_bytes())
    }

    fn u64(&mut self, value: u64) -> Result<(), WireError> {
        self.put(&value.to_be_bytes())
    }

    fn put(&mut self, bytes: &[u8]) -> Result<(), WireError> {
        self.reserve(bytes.len())?;
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }

    fn count(&mut self, count: usize, limit: usize, name: &str) -> Result<(), WireError> {
        if count > limit {
            return Err(exhausted(format!(
                "{name} uses {count} items; limit is {limit}"
            )));
        }
        let count = u32::try_from(count)
            .map_err(|_| exhausted(format!("{name} cannot be represented on the wire")))?;
        self.u32(count)
    }

    fn string(&mut self, value: &str) -> Result<(), WireError> {
        self.string_bounded(value, MAX_WIRE_STRING_BYTES, "wire string")
    }

    fn string_bounded(&mut self, value: &str, limit: usize, name: &str) -> Result<(), WireError> {
        if value.len() > limit {
            return Err(exhausted(format!(
                "{name} uses {} bytes; limit is {limit}",
                value.len()
            )));
        }
        let len = u32::try_from(value.len())
            .map_err(|_| exhausted(format!("{name} cannot be represented on the wire")))?;
        self.u32(len)?;
        self.put(value.as_bytes())
    }

    fn document(&mut self, document: &Document) -> Result<(), WireError> {
        let bytes = document
            .encode_with_limits(DOCUMENT_LIMITS)
            .map_err(|error| invalid(error.to_string()))?;
        self.count(bytes.len(), MAX_DOCUMENT_BYTES, "encoded document bytes")?;
        self.put(&bytes)
    }

    fn value(&mut self, value: &Value) -> Result<(), WireError> {
        let document = Document::from_fields([("v".into(), value.clone())])
            .map_err(|error| invalid(error.to_string()))?;
        self.document(&document)
    }

    fn filter(&mut self, filter: &Filter, depth: usize) -> Result<(), WireError> {
        if depth > MAX_FILTER_DEPTH {
            return Err(exhausted(format!(
                "filter depth {depth} exceeds limit {MAX_FILTER_DEPTH}"
            )));
        }
        match filter {
            Filter::All => self.byte(0),
            Filter::Predicate(predicate) => {
                self.byte(1)?;
                self.predicate(predicate)
            }
            Filter::And(filters) => {
                self.byte(2)?;
                self.count(filters.len(), MAX_WIRE_ITEMS, "filter children")?;
                for filter in filters {
                    self.filter(filter, depth + 1)?;
                }
                Ok(())
            }
            Filter::Or(filters) => {
                self.byte(3)?;
                self.count(filters.len(), MAX_WIRE_ITEMS, "filter children")?;
                for filter in filters {
                    self.filter(filter, depth + 1)?;
                }
                Ok(())
            }
            Filter::Not(filter) => {
                self.byte(4)?;
                self.filter(filter, depth + 1)
            }
        }
    }

    fn predicate(&mut self, predicate: &Predicate) -> Result<(), WireError> {
        match predicate {
            Predicate::Eq { path, value } => {
                self.byte(0)?;
                self.string(path)?;
                self.value(value)
            }
            Predicate::Lt { path, value } => {
                self.byte(1)?;
                self.string(path)?;
                self.value(value)
            }
            Predicate::Lte { path, value } => {
                self.byte(2)?;
                self.string(path)?;
                self.value(value)
            }
            Predicate::Gt { path, value } => {
                self.byte(3)?;
                self.string(path)?;
                self.value(value)
            }
            Predicate::Gte { path, value } => {
                self.byte(4)?;
                self.string(path)?;
                self.value(value)
            }
            Predicate::Exists { path, exists } => {
                self.byte(5)?;
                self.string(path)?;
                self.boolean(*exists)
            }
        }
    }

    fn projection(&mut self, projection: &Projection) -> Result<(), WireError> {
        self.boolean(projection.is_inclusion())?;
        self.boolean(projection.includes_id())?;
        self.count(projection.paths().len(), MAX_WIRE_ITEMS, "projection paths")?;
        for path in projection.paths() {
            self.string(path)?;
        }
        Ok(())
    }

    fn sort(&mut self, sort: &Sort) -> Result<(), WireError> {
        self.count(sort.fields().len(), MAX_WIRE_ITEMS, "sort fields")?;
        for field in sort.fields() {
            self.string(field.path())?;
            self.direction(field.direction())?;
        }
        Ok(())
    }

    fn direction(&mut self, direction: SortDirection) -> Result<(), WireError> {
        self.byte(match direction {
            SortDirection::Ascending => 0,
            SortDirection::Descending => 1,
        })
    }

    fn find_options(&mut self, options: &FindOptions) -> Result<(), WireError> {
        self.boolean(options.projection().is_some())?;
        if let Some(projection) = options.projection() {
            self.projection(projection)?;
        }
        self.boolean(options.sort().is_some())?;
        if let Some(sort) = options.sort() {
            self.sort(sort)?;
        }
        self.boolean(options.limit().is_some())?;
        if let Some(limit) = options.limit() {
            self.count(limit, MAX_WIRE_ITEMS, "find limit")?;
        }
        Ok(())
    }

    fn find(&mut self, find: &Find) -> Result<(), WireError> {
        self.string(find.collection().as_str())?;
        self.filter(find.filter(), 1)?;
        self.find_options(find.options())
    }

    fn update(&mut self, update: &Update) -> Result<(), WireError> {
        self.count(update.operators().len(), MAX_WIRE_ITEMS, "update operators")?;
        for operator in update.operators() {
            match operator {
                UpdateOperator::Set { path, value } => {
                    self.byte(0)?;
                    self.string(path)?;
                    self.value(value)?;
                }
                UpdateOperator::Unset { path } => {
                    self.byte(1)?;
                    self.string(path)?;
                }
                UpdateOperator::Increment { path, operand } => {
                    self.byte(2)?;
                    self.string(path)?;
                    self.value(operand)?;
                }
                UpdateOperator::SetOnInsert { path, value } => {
                    self.byte(3)?;
                    self.string(path)?;
                    self.value(value)?;
                }
            }
        }
        Ok(())
    }

    fn validator(&mut self, validator: &Validator) -> Result<(), WireError> {
        self.count(
            validator.required().len(),
            MAX_WIRE_ITEMS,
            "validator required fields",
        )?;
        for field in validator.required() {
            self.string(field)?;
        }
        self.count(
            validator.expected().len(),
            MAX_WIRE_ITEMS,
            "validator expected fields",
        )?;
        for (field, kind) in validator.expected() {
            self.string(field)?;
            self.value_kind(kind)?;
        }
        Ok(())
    }

    fn value_kind(&mut self, kind: ValueKind) -> Result<(), WireError> {
        self.byte(match kind {
            ValueKind::Null => 0,
            ValueKind::Bool => 1,
            ValueKind::Int => 2,
            ValueKind::Double => 3,
            ValueKind::String => 4,
            ValueKind::Binary => 5,
            ValueKind::DateTime => 6,
            ValueKind::Array => 7,
            ValueKind::Document => 8,
        })
    }

    fn index_definition(&mut self, definition: &IndexDefinition) -> Result<(), WireError> {
        self.string(definition.name().as_str())?;
        self.count(definition.fields().len(), MAX_WIRE_ITEMS, "index fields")?;
        for field in definition.fields() {
            self.string(field.path())?;
            self.direction(field.direction())?;
        }
        self.boolean(definition.unique())?;
        self.boolean(definition.multikey())
    }

    fn collection_metadata(&mut self, metadata: &CollectionMetadata) -> Result<(), WireError> {
        self.u64(metadata.database_id().get())?;
        self.u64(metadata.id().get())?;
        self.string(metadata.name().as_str())?;
        self.boolean(metadata.validator().is_some())?;
        if let Some(validator) = metadata.validator() {
            self.validator(validator)?;
        }
        Ok(())
    }

    fn index_metadata(&mut self, metadata: &IndexMetadata) -> Result<(), WireError> {
        self.u64(metadata.collection_id().get())?;
        self.u64(metadata.id().get())?;
        self.index_definition(metadata.definition())?;
        self.byte(match metadata.state() {
            IndexState::Building => 0,
            IndexState::Ready => 1,
            IndexState::Dropping => 2,
        })
    }

    fn command(&mut self, command: &Command) -> Result<(), WireError> {
        match command {
            Command::CreateCollection(command) => {
                self.byte(0)?;
                self.string(command.name().as_str())?;
                self.boolean(command.validator().is_some())?;
                if let Some(validator) = command.validator() {
                    self.validator(validator)?;
                }
            }
            Command::DropCollection(command) => {
                self.byte(1)?;
                self.string(command.name().as_str())?;
            }
            Command::ListCollections => self.byte(2)?,
            Command::CreateIndex(command) => {
                self.byte(3)?;
                self.string(command.collection().as_str())?;
                self.index_definition(command.definition())?;
            }
            Command::DropIndex(command) => {
                self.byte(4)?;
                self.string(command.collection().as_str())?;
                self.string(command.name().as_str())?;
            }
            Command::ListIndexes(command) => {
                self.byte(5)?;
                self.string(command.collection().as_str())?;
            }
            Command::InsertOne(command) => {
                self.byte(6)?;
                self.string(command.collection().as_str())?;
                self.document(command.document())?;
            }
            Command::Get(command) => {
                self.byte(7)?;
                self.string(command.collection().as_str())?;
                self.value(command.id())?;
            }
            Command::ReplaceOne(command) => {
                self.byte(8)?;
                self.string(command.collection().as_str())?;
                self.filter(command.filter(), 1)?;
                self.document(command.replacement())?;
            }
            Command::UpdateOne(command) => {
                self.byte(9)?;
                self.string(command.collection().as_str())?;
                self.filter(command.filter(), 1)?;
                self.update(command.update())?;
                self.boolean(command.upsert())?;
            }
            Command::DeleteOne(command) => {
                self.byte(10)?;
                self.string(command.collection().as_str())?;
                self.filter(command.filter(), 1)?;
            }
            Command::Find(command) => {
                self.byte(11)?;
                self.find(command)?;
            }
        }
        Ok(())
    }

    fn documents(&mut self, documents: &[Document]) -> Result<(), WireError> {
        self.count(documents.len(), MAX_WIRE_ITEMS, "documents")?;
        for document in documents {
            self.document(document)?;
        }
        Ok(())
    }

    fn collection_metadata_list(
        &mut self,
        metadata: &[CollectionMetadata],
    ) -> Result<(), WireError> {
        self.count(metadata.len(), MAX_WIRE_ITEMS, "collections")?;
        for metadata in metadata {
            self.collection_metadata(metadata)?;
        }
        Ok(())
    }

    fn index_metadata_list(&mut self, metadata: &[IndexMetadata]) -> Result<(), WireError> {
        self.count(metadata.len(), MAX_WIRE_ITEMS, "indexes")?;
        for metadata in metadata {
            self.index_metadata(metadata)?;
        }
        Ok(())
    }

    fn optional_document(&mut self, document: Option<&Document>) -> Result<(), WireError> {
        self.boolean(document.is_some())?;
        if let Some(document) = document {
            self.document(document)?;
        }
        Ok(())
    }

    fn optional_value(&mut self, value: Option<&Value>) -> Result<(), WireError> {
        self.boolean(value.is_some())?;
        if let Some(value) = value {
            self.value(value)?;
        }
        Ok(())
    }

    fn reply(&mut self, reply: &Reply) -> Result<(), WireError> {
        match reply {
            Reply::CollectionCreated(metadata) => {
                self.byte(0)?;
                self.collection_metadata(metadata)?;
            }
            Reply::CollectionDropped(metadata) => {
                self.byte(1)?;
                self.collection_metadata(metadata)?;
            }
            Reply::Collections(metadata) => {
                self.byte(2)?;
                self.collection_metadata_list(metadata)?;
            }
            Reply::IndexCreated(metadata) => {
                self.byte(3)?;
                self.index_metadata(metadata)?;
            }
            Reply::IndexDropped(metadata) => {
                self.byte(4)?;
                self.index_metadata(metadata)?;
            }
            Reply::Indexes(metadata) => {
                self.byte(5)?;
                self.index_metadata_list(metadata)?;
            }
            Reply::Inserted(result) => {
                self.byte(6)?;
                self.value(result.inserted_id())?;
                self.document(result.document())?;
            }
            Reply::Document(document) => {
                self.byte(7)?;
                self.optional_document(document.as_ref())?;
            }
            Reply::Replaced(result) => {
                self.byte(8)?;
                self.u64(result.matched_count())?;
                self.u64(result.modified_count())?;
                self.optional_document(result.document())?;
            }
            Reply::Updated(result) => {
                self.byte(9)?;
                self.u64(result.matched_count())?;
                self.u64(result.modified_count())?;
                self.optional_value(result.upserted_id())?;
                self.optional_document(result.document())?;
            }
            Reply::Deleted(result) => {
                self.byte(10)?;
                self.u64(result.deleted_count())?;
                self.optional_document(result.document())?;
            }
            Reply::Found(documents) => {
                self.byte(11)?;
                self.documents(documents)?;
            }
        }
        Ok(())
    }

    fn cursor_batch(&mut self, batch: &CursorBatch) -> Result<(), WireError> {
        self.boolean(batch.cursor_id().is_some())?;
        if let Some(cursor_id) = batch.cursor_id() {
            self.u64(cursor_id.get())?;
        }
        self.documents(batch.documents())
    }
}

struct Decoder<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> Decoder<'a> {
    fn new(bytes: &'a [u8]) -> Result<Self, WireError> {
        if bytes.len() > MAX_DOCUMENT_PAYLOAD_BYTES {
            return Err(exhausted(format!(
                "document payload uses {} bytes; limit is {MAX_DOCUMENT_PAYLOAD_BYTES}",
                bytes.len()
            )));
        }
        Ok(Self { bytes, offset: 0 })
    }

    fn remaining(&self) -> usize {
        self.bytes.len() - self.offset
    }

    fn finish(self) -> Result<(), WireError> {
        if self.offset != self.bytes.len() {
            return Err(invalid(format!(
                "document payload has {} trailing bytes",
                self.bytes.len() - self.offset
            )));
        }
        Ok(())
    }

    fn version(&mut self) -> Result<(), WireError> {
        let found = self.byte()?;
        if found != DOCUMENT_PAYLOAD_VERSION {
            return Err(WireError::new(
                ErrorCode::UnsupportedVersion,
                false,
                format!(
                    "unsupported document payload version {found}; supported version is \
                     {DOCUMENT_PAYLOAD_VERSION}"
                ),
            ));
        }
        Ok(())
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], WireError> {
        if len > self.remaining() {
            return Err(invalid(format!(
                "truncated document payload at byte {}: need {len} bytes, have {}",
                self.offset,
                self.remaining()
            )));
        }
        let start = self.offset;
        self.offset += len;
        Ok(&self.bytes[start..start + len])
    }

    fn byte(&mut self) -> Result<u8, WireError> {
        Ok(self.take(1)?[0])
    }

    fn boolean(&mut self) -> Result<bool, WireError> {
        match self.byte()? {
            0 => Ok(false),
            1 => Ok(true),
            tag => Err(invalid(format!("invalid boolean tag {tag}"))),
        }
    }

    fn u32(&mut self) -> Result<u32, WireError> {
        let bytes: [u8; 4] = self
            .take(4)?
            .try_into()
            .map_err(|_| invalid("truncated u32"))?;
        Ok(u32::from_be_bytes(bytes))
    }

    fn u64(&mut self) -> Result<u64, WireError> {
        let bytes: [u8; 8] = self
            .take(8)?
            .try_into()
            .map_err(|_| invalid("truncated u64"))?;
        Ok(u64::from_be_bytes(bytes))
    }

    fn count(
        &mut self,
        limit: usize,
        minimum_item_bytes: usize,
        name: &str,
    ) -> Result<usize, WireError> {
        let count = usize::try_from(self.u32()?)
            .map_err(|_| exhausted(format!("{name} count cannot fit this platform")))?;
        if count > limit {
            return Err(exhausted(format!(
                "{name} uses {count} items; limit is {limit}"
            )));
        }
        if minimum_item_bytes != 0 && count > self.remaining() / minimum_item_bytes {
            return Err(invalid(format!("truncated {name} entries")));
        }
        Ok(count)
    }

    fn string(&mut self) -> Result<String, WireError> {
        self.string_bounded(MAX_WIRE_STRING_BYTES, "wire string")
    }

    fn string_bounded(&mut self, limit: usize, name: &str) -> Result<String, WireError> {
        let len = usize::try_from(self.u32()?)
            .map_err(|_| exhausted(format!("{name} length cannot fit this platform")))?;
        if len > limit {
            return Err(exhausted(format!(
                "{name} uses {len} bytes; limit is {limit}"
            )));
        }
        let bytes = self.take(len)?;
        let value = std::str::from_utf8(bytes)
            .map_err(|error| invalid(format!("{name} is not UTF-8: {error}")))?;
        Ok(value.to_owned())
    }

    fn document(&mut self) -> Result<Document, WireError> {
        let len = self.count(MAX_DOCUMENT_BYTES, 0, "encoded document bytes")?;
        let bytes = self.take(len)?;
        Document::decode_with_limits(bytes, DOCUMENT_LIMITS)
            .map_err(|error| invalid(error.to_string()))
    }

    fn value(&mut self) -> Result<Value, WireError> {
        let mut document = self.document()?;
        if document.len() != 1 || document.get("v").is_none() {
            return Err(invalid("wire value wrapper must contain only field v"));
        }
        document
            .remove("v")
            .ok_or_else(|| invalid("wire value wrapper is missing field v"))
    }

    fn filter(&mut self, depth: usize) -> Result<Filter, WireError> {
        if depth > MAX_FILTER_DEPTH {
            return Err(exhausted(format!(
                "filter depth {depth} exceeds limit {MAX_FILTER_DEPTH}"
            )));
        }
        match self.byte()? {
            0 => Ok(Filter::all()),
            1 => Ok(Filter::Predicate(self.predicate()?)),
            2 => {
                let count = self.count(MAX_WIRE_ITEMS, 1, "filter children")?;
                let mut filters = Vec::with_capacity(count);
                for _ in 0..count {
                    filters.push(self.filter(depth + 1)?);
                }
                Ok(Filter::and(filters))
            }
            3 => {
                let count = self.count(MAX_WIRE_ITEMS, 1, "filter children")?;
                let mut filters = Vec::with_capacity(count);
                for _ in 0..count {
                    filters.push(self.filter(depth + 1)?);
                }
                Ok(Filter::or(filters))
            }
            4 => Ok(self.filter(depth + 1)?.negate()),
            tag => Err(invalid(format!("unknown filter tag {tag}"))),
        }
    }

    fn predicate(&mut self) -> Result<Predicate, WireError> {
        let tag = self.byte()?;
        let path = self.string()?;
        let predicate = match tag {
            0 => Predicate::eq(path, self.value()?),
            1 => Predicate::lt(path, self.value()?),
            2 => Predicate::lte(path, self.value()?),
            3 => Predicate::gt(path, self.value()?),
            4 => Predicate::gte(path, self.value()?),
            5 => Predicate::exists(path, self.boolean()?),
            _ => return Err(invalid(format!("unknown predicate tag {tag}"))),
        };
        predicate.map_err(WireError::from)
    }

    fn projection(&mut self) -> Result<Projection, WireError> {
        let inclusion = self.boolean()?;
        let include_id = self.boolean()?;
        let count = self.count(MAX_WIRE_ITEMS, 4, "projection paths")?;
        let mut specs = Vec::with_capacity(count.saturating_add(1));
        for _ in 0..count {
            specs.push((self.string()?, inclusion));
        }
        if inclusion || !include_id {
            specs.push(("_id".into(), include_id));
        }
        Projection::new(specs).map_err(WireError::from)
    }

    fn direction(&mut self) -> Result<SortDirection, WireError> {
        match self.byte()? {
            0 => Ok(SortDirection::Ascending),
            1 => Ok(SortDirection::Descending),
            tag => Err(invalid(format!("unknown sort direction tag {tag}"))),
        }
    }

    fn sort(&mut self) -> Result<Sort, WireError> {
        let count = self.count(MAX_WIRE_ITEMS, 5, "sort fields")?;
        let mut fields = Vec::with_capacity(count);
        for _ in 0..count {
            fields
                .push(SortField::new(self.string()?, self.direction()?).map_err(WireError::from)?);
        }
        Sort::new(fields).map_err(WireError::from)
    }

    fn find_options(&mut self) -> Result<FindOptions, WireError> {
        let mut options = FindOptions::new();
        if self.boolean()? {
            options = options.with_projection(self.projection()?);
        }
        if self.boolean()? {
            options = options.with_sort(self.sort()?);
        }
        if self.boolean()? {
            let limit = self.count(MAX_WIRE_ITEMS, 0, "find limit")?;
            let limit = i64::try_from(limit).map_err(|_| invalid("find limit cannot fit i64"))?;
            options = options.with_limit(limit).map_err(WireError::from)?;
        }
        Ok(options)
    }

    fn find(&mut self) -> Result<Find, WireError> {
        let collection = self.string()?;
        let filter = self.filter(1)?;
        let options = self.find_options()?;
        Ok(Find::new(collection, filter)
            .map_err(WireError::from)?
            .with_options(options))
    }

    fn update(&mut self) -> Result<Update, WireError> {
        let count = self.count(MAX_WIRE_ITEMS, 1, "update operators")?;
        let mut operators = Vec::with_capacity(count);
        for _ in 0..count {
            let tag = self.byte()?;
            let path = self.string()?;
            let operator = match tag {
                0 => UpdateOperator::Set {
                    path,
                    value: self.value()?,
                },
                1 => UpdateOperator::Unset { path },
                2 => UpdateOperator::Increment {
                    path,
                    operand: self.value()?,
                },
                3 => UpdateOperator::SetOnInsert {
                    path,
                    value: self.value()?,
                },
                _ => return Err(invalid(format!("unknown update operator tag {tag}"))),
            };
            operators.push(operator);
        }
        Update::from_operators(operators).map_err(WireError::from)
    }

    fn value_kind(&mut self) -> Result<ValueKind, WireError> {
        match self.byte()? {
            0 => Ok(ValueKind::Null),
            1 => Ok(ValueKind::Bool),
            2 => Ok(ValueKind::Int),
            3 => Ok(ValueKind::Double),
            4 => Ok(ValueKind::String),
            5 => Ok(ValueKind::Binary),
            6 => Ok(ValueKind::DateTime),
            7 => Ok(ValueKind::Array),
            8 => Ok(ValueKind::Document),
            tag => Err(invalid(format!("unknown validator value-kind tag {tag}"))),
        }
    }

    fn validator(&mut self) -> Result<Validator, WireError> {
        let required_count = self.count(MAX_WIRE_ITEMS, 4, "validator required fields")?;
        let mut required = Vec::with_capacity(required_count);
        for _ in 0..required_count {
            required.push(self.string()?);
        }
        let expected_count = self.count(MAX_WIRE_ITEMS, 5, "validator expected fields")?;
        let mut expected = Vec::with_capacity(expected_count);
        for _ in 0..expected_count {
            expected.push((self.string()?, self.value_kind()?));
        }
        Validator::new(required, expected).map_err(WireError::from)
    }

    fn index_definition(&mut self) -> Result<IndexDefinition, WireError> {
        let name = self.string()?;
        let count = self.count(MAX_WIRE_ITEMS, 5, "index fields")?;
        let mut fields = Vec::with_capacity(count);
        for _ in 0..count {
            fields
                .push(IndexField::new(self.string()?, self.direction()?).map_err(WireError::from)?);
        }
        let unique = self.boolean()?;
        let multikey = self.boolean()?;
        Ok(IndexDefinition::new(name, fields)
            .map_err(WireError::from)?
            .with_unique(unique)
            .with_multikey(multikey))
    }

    fn collection_metadata(&mut self) -> Result<CollectionMetadata, WireError> {
        let database_id =
            DatabaseId::new(self.u64()?).map_err(|error| invalid(error.to_string()))?;
        let id = CollectionId::new(self.u64()?).map_err(|error| invalid(error.to_string()))?;
        let name = CollectionName::new(self.string()?).map_err(WireError::from)?;
        let validator = if self.boolean()? {
            Some(self.validator()?)
        } else {
            None
        };
        Ok(CollectionMetadata::from_wire(
            database_id,
            id,
            name,
            validator,
        ))
    }

    fn index_metadata(&mut self) -> Result<IndexMetadata, WireError> {
        let collection_id =
            CollectionId::new(self.u64()?).map_err(|error| invalid(error.to_string()))?;
        let id = IndexId::new(self.u64()?).map_err(|error| invalid(error.to_string()))?;
        let definition = self.index_definition()?;
        let state = match self.byte()? {
            0 => IndexState::Building,
            1 => IndexState::Ready,
            2 => IndexState::Dropping,
            tag => return Err(invalid(format!("unknown index state tag {tag}"))),
        };
        Ok(index_metadata(collection_id, id, definition, state))
    }

    fn command(&mut self) -> Result<Command, WireError> {
        match self.byte()? {
            0 => {
                let mut command = CreateCollection::new(self.string()?).map_err(WireError::from)?;
                if self.boolean()? {
                    command = command.with_validator(self.validator()?);
                }
                Ok(Command::CreateCollection(command))
            }
            1 => Ok(Command::DropCollection(
                DropCollection::new(self.string()?).map_err(WireError::from)?,
            )),
            2 => Ok(Command::ListCollections),
            3 => Ok(Command::CreateIndex(
                CreateIndex::new(self.string()?, self.index_definition()?)
                    .map_err(WireError::from)?,
            )),
            4 => Ok(Command::DropIndex(
                DropIndex::new(self.string()?, self.string()?).map_err(WireError::from)?,
            )),
            5 => Ok(Command::ListIndexes(
                ListIndexes::new(self.string()?).map_err(WireError::from)?,
            )),
            6 => Ok(Command::InsertOne(
                InsertOne::new(self.string()?, self.document()?).map_err(WireError::from)?,
            )),
            7 => Ok(Command::Get(
                Get::new(self.string()?, self.value()?).map_err(WireError::from)?,
            )),
            8 => Ok(Command::ReplaceOne(
                ReplaceOne::new(self.string()?, self.filter(1)?, self.document()?)
                    .map_err(WireError::from)?,
            )),
            9 => {
                let collection = self.string()?;
                let filter = self.filter(1)?;
                let update = self.update()?;
                let upsert = self.boolean()?;
                Ok(Command::UpdateOne(
                    UpdateOne::new(collection, filter, update)
                        .map_err(WireError::from)?
                        .with_upsert(upsert),
                ))
            }
            10 => Ok(Command::DeleteOne(
                DeleteOne::new(self.string()?, self.filter(1)?).map_err(WireError::from)?,
            )),
            11 => Ok(Command::Find(self.find()?)),
            tag => Err(invalid(format!("unknown command tag {tag}"))),
        }
    }

    fn documents(&mut self) -> Result<Vec<Document>, WireError> {
        let count = self.count(MAX_WIRE_ITEMS, 4, "documents")?;
        let mut documents = Vec::with_capacity(count);
        for _ in 0..count {
            documents.push(self.document()?);
        }
        Ok(documents)
    }

    fn collection_metadata_list(&mut self) -> Result<Vec<CollectionMetadata>, WireError> {
        let count = self.count(MAX_WIRE_ITEMS, 18, "collections")?;
        let mut metadata = Vec::with_capacity(count);
        for _ in 0..count {
            metadata.push(self.collection_metadata()?);
        }
        Ok(metadata)
    }

    fn index_metadata_list(&mut self) -> Result<Vec<IndexMetadata>, WireError> {
        let count = self.count(MAX_WIRE_ITEMS, 23, "indexes")?;
        let mut metadata = Vec::with_capacity(count);
        for _ in 0..count {
            metadata.push(self.index_metadata()?);
        }
        Ok(metadata)
    }

    fn optional_document(&mut self) -> Result<Option<Document>, WireError> {
        if self.boolean()? {
            Ok(Some(self.document()?))
        } else {
            Ok(None)
        }
    }

    fn optional_value(&mut self) -> Result<Option<Value>, WireError> {
        if self.boolean()? {
            Ok(Some(self.value()?))
        } else {
            Ok(None)
        }
    }

    fn reply(&mut self) -> Result<Reply, WireError> {
        match self.byte()? {
            0 => Ok(Reply::CollectionCreated(self.collection_metadata()?)),
            1 => Ok(Reply::CollectionDropped(self.collection_metadata()?)),
            2 => Ok(Reply::Collections(self.collection_metadata_list()?)),
            3 => Ok(Reply::IndexCreated(self.index_metadata()?)),
            4 => Ok(Reply::IndexDropped(self.index_metadata()?)),
            5 => Ok(Reply::Indexes(self.index_metadata_list()?)),
            6 => Ok(Reply::Inserted(InsertOneResult::new(
                self.value()?,
                self.document()?,
            ))),
            7 => Ok(Reply::Document(self.optional_document()?)),
            8 => Ok(Reply::Replaced(ReplaceOneResult::new(
                self.u64()?,
                self.u64()?,
                self.optional_document()?,
            ))),
            9 => Ok(Reply::Updated(UpdateOneResult::new(
                self.u64()?,
                self.u64()?,
                self.optional_value()?,
                self.optional_document()?,
            ))),
            10 => Ok(Reply::Deleted(DeleteOneResult::new(
                self.u64()?,
                self.optional_document()?,
            ))),
            11 => Ok(Reply::Found(self.documents()?)),
            tag => Err(invalid(format!("unknown reply tag {tag}"))),
        }
    }

    fn cursor_id(&mut self) -> Result<CursorId, WireError> {
        CursorId::from_wire(self.u64()?).map_err(WireError::from)
    }

    fn cursor_batch(&mut self) -> Result<CursorBatch, WireError> {
        let cursor_id = if self.boolean()? {
            Some(self.cursor_id()?)
        } else {
            None
        };
        Ok(CursorBatch::from_wire(cursor_id, self.documents()?))
    }
}

fn invalid(message: impl Into<String>) -> WireError {
    WireError::new(ErrorCode::InvalidArgument, false, message)
}

fn index_metadata(
    collection_id: CollectionId,
    id: IndexId,
    definition: IndexDefinition,
    state: IndexState,
) -> IndexMetadata {
    IndexMetadata {
        collection_id,
        id,
        definition,
        state,
    }
}

fn validate_batch_documents(count: usize) -> Result<(), WireError> {
    if count == 0 {
        return Err(invalid("cursor batch documents must be nonzero"));
    }
    if count > MAX_WIRE_ITEMS {
        return Err(exhausted(format!(
            "cursor batch documents uses {count} items; limit is {MAX_WIRE_ITEMS}"
        )));
    }
    Ok(())
}

fn exhausted(message: impl Into<String>) -> WireError {
    WireError::new(ErrorCode::ResourceExhausted, false, message)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn document(id: i64) -> Document {
        Document::from_fields([
            ("_id".into(), Value::Int(id)),
            ("name".into(), Value::String("Ada".into())),
        ])
        .unwrap()
    }

    fn find() -> Find {
        let projection = Projection::include(["name"]).unwrap();
        let sort = Sort::new([SortField::descending("name").unwrap()]).unwrap();
        let options = FindOptions::new()
            .with_projection(projection)
            .with_sort(sort)
            .with_limit(7)
            .unwrap();
        Find::new(
            "people",
            Filter::and([
                Filter::gte("age", Value::Int(18)).unwrap(),
                Filter::exists("name", true).unwrap().negate(),
            ]),
        )
        .unwrap()
        .with_options(options)
    }

    fn definition() -> IndexDefinition {
        IndexDefinition::new(
            "by_name",
            [
                IndexField::ascending("name").unwrap(),
                IndexField::descending("age").unwrap(),
            ],
        )
        .unwrap()
        .with_unique(true)
        .with_multikey(false)
    }

    fn metadata() -> (CollectionMetadata, IndexMetadata) {
        let validator = Validator::new(["name"], [("age", ValueKind::Int)]).unwrap();
        let collection = CollectionMetadata::from_wire(
            DatabaseId::new(1).unwrap(),
            CollectionId::new(2).unwrap(),
            CollectionName::new("people").unwrap(),
            Some(validator),
        );
        let index = index_metadata(
            CollectionId::new(2).unwrap(),
            IndexId::new(3).unwrap(),
            definition(),
            IndexState::Ready,
        );
        (collection, index)
    }

    fn assert_request_round_trip(request: DocumentRequest) {
        let opcode = request.opcode();
        let bytes = DocumentWireCodec::encode_request(&request).unwrap();
        assert_eq!(
            DocumentWireCodec::decode_request(opcode, &bytes).unwrap(),
            request
        );
    }

    fn assert_response_round_trip(opcode: Opcode, response: DocumentResponse) {
        let bytes = DocumentWireCodec::encode_response(&response).unwrap();
        assert_eq!(
            DocumentWireCodec::decode_response(opcode, &bytes).unwrap(),
            response
        );
    }

    #[test]
    fn requests_round_trip_every_family() {
        let validator = Validator::new(
            ["required"],
            [
                ("null", ValueKind::Null),
                ("bool", ValueKind::Bool),
                ("int", ValueKind::Int),
                ("double", ValueKind::Double),
                ("string", ValueKind::String),
                ("binary", ValueKind::Binary),
                ("datetime", ValueKind::DateTime),
                ("array", ValueKind::Array),
                ("document", ValueKind::Document),
            ],
        )
        .unwrap();
        let update = Update::new()
            .set("name", Value::String("Grace".into()))
            .unwrap()
            .unset("old")
            .unwrap()
            .increment("visits", Value::Int(1))
            .unwrap()
            .set_on_insert("created", Value::Bool(true))
            .unwrap();
        let commands = vec![
            Command::CreateCollection(
                CreateCollection::new("people")
                    .unwrap()
                    .with_validator(validator),
            ),
            Command::DropCollection(DropCollection::new("people").unwrap()),
            Command::ListCollections,
            Command::CreateIndex(CreateIndex::new("people", definition()).unwrap()),
            Command::DropIndex(DropIndex::new("people", "by_name").unwrap()),
            Command::ListIndexes(ListIndexes::new("people").unwrap()),
            Command::InsertOne(InsertOne::new("people", document(1)).unwrap()),
            Command::Get(Get::new("people", Value::Int(1)).unwrap()),
            Command::ReplaceOne(
                ReplaceOne::new(
                    "people",
                    Filter::eq("_id", Value::Int(1)).unwrap(),
                    document(1),
                )
                .unwrap(),
            ),
            Command::UpdateOne(
                UpdateOne::new("people", Filter::all(), update)
                    .unwrap()
                    .with_upsert(true),
            ),
            Command::DeleteOne(DeleteOne::new("people", Filter::all()).unwrap()),
            Command::Find(find()),
        ];
        for command in commands {
            assert_request_round_trip(DocumentRequest::Execute(command));
        }
        assert_request_round_trip(DocumentRequest::Begin(TxnOptions::durable()));
        assert_request_round_trip(DocumentRequest::Begin(TxnOptions::unsynced()));
        assert_request_round_trip(DocumentRequest::Commit);
        assert_request_round_trip(DocumentRequest::Rollback);
        assert_request_round_trip(DocumentRequest::OpenCursor {
            find: find(),
            batch_documents: 10,
        });
        let cursor_id = CursorId::from_wire(9).unwrap();
        assert_request_round_trip(DocumentRequest::GetMore {
            cursor_id,
            batch_documents: 5,
        });
        assert_request_round_trip(DocumentRequest::CloseCursor { cursor_id });
    }

    #[test]
    fn query_predicate_and_projection_shapes_round_trip() {
        let filter = Filter::or([
            Filter::eq("a", Value::Int(1)).unwrap(),
            Filter::lt("b", Value::Int(2)).unwrap(),
            Filter::lte("c", Value::Int(3)).unwrap(),
            Filter::gt("d", Value::Int(4)).unwrap(),
            Filter::gte("e", Value::Int(5)).unwrap(),
            Filter::exists("f", false).unwrap(),
        ]);
        let options =
            FindOptions::new().with_projection(Projection::exclude(["secret", "_id"]).unwrap());
        let find = Find::new("people", filter).unwrap().with_options(options);
        assert_request_round_trip(DocumentRequest::Execute(Command::Find(find)));
    }

    #[test]
    fn responses_round_trip_every_family() {
        let (collection, index) = metadata();
        let building = index_metadata(
            CollectionId::new(2).unwrap(),
            IndexId::new(4).unwrap(),
            definition(),
            IndexState::Building,
        );
        let dropping = index_metadata(
            CollectionId::new(2).unwrap(),
            IndexId::new(5).unwrap(),
            definition(),
            IndexState::Dropping,
        );
        let replies = vec![
            Reply::CollectionCreated(collection.clone()),
            Reply::CollectionDropped(collection.clone()),
            Reply::Collections(vec![collection]),
            Reply::IndexCreated(index.clone()),
            Reply::IndexDropped(index.clone()),
            Reply::Indexes(vec![index, building, dropping]),
            Reply::Inserted(InsertOneResult::new(Value::Int(1), document(1))),
            Reply::Document(Some(document(1))),
            Reply::Replaced(ReplaceOneResult::new(1, 1, Some(document(1)))),
            Reply::Updated(UpdateOneResult::new(
                0,
                0,
                Some(Value::Int(1)),
                Some(document(1)),
            )),
            Reply::Deleted(DeleteOneResult::new(1, Some(document(1)))),
            Reply::Found(vec![document(1), document(2)]),
        ];
        for reply in replies {
            assert_response_round_trip(Opcode::DocumentCommand, DocumentResponse::Reply(reply));
        }
        assert_response_round_trip(Opcode::TransactionBegin, DocumentResponse::Begun);
        assert_response_round_trip(
            Opcode::TransactionCommit,
            DocumentResponse::Committed(Commit::Durable),
        );
        assert_response_round_trip(
            Opcode::TransactionCommit,
            DocumentResponse::Committed(Commit::Unsynced),
        );
        assert_response_round_trip(Opcode::TransactionRollback, DocumentResponse::RolledBack);
        assert_response_round_trip(
            Opcode::CursorOpen,
            DocumentResponse::CursorBatch(CursorBatch::from_wire(
                Some(CursorId::from_wire(8).unwrap()),
                vec![document(1)],
            )),
        );
        assert_response_round_trip(Opcode::CursorClose, DocumentResponse::CursorClosed);
    }

    #[test]
    fn structured_errors_round_trip_and_preserve_retryability() {
        let codes = [
            ErrorCode::UnsupportedVersion,
            ErrorCode::InvalidArgument,
            ErrorCode::NotFound,
            ErrorCode::Conflict,
            ErrorCode::Corruption,
            ErrorCode::Io,
            ErrorCode::Closed,
            ErrorCode::ResourceExhausted,
            ErrorCode::InvalidState,
            ErrorCode::Timeout,
            ErrorCode::Cancelled,
            ErrorCode::Internal,
        ];
        for code in codes {
            let error = WireError::new(code, code == ErrorCode::Conflict, "wire failure");
            let bytes = DocumentWireCodec::encode_error(&error).unwrap();
            assert_eq!(DocumentWireCodec::decode_error(&bytes).unwrap(), error);
            assert_eq!(error.status(), code.status());
        }

        let conflict = WireError::from(Error::Conflict {
            key: b"key".to_vec(),
            expected: crate::ExpectedVersion::Missing,
        });
        assert_eq!(conflict.code(), ErrorCode::Conflict);
        assert!(conflict.is_retryable());
    }

    #[test]
    fn malformed_payloads_are_rejected() {
        let valid =
            DocumentWireCodec::encode_request(&DocumentRequest::Begin(TxnOptions::durable()))
                .unwrap();
        for end in 0..valid.len() {
            assert!(
                DocumentWireCodec::decode_request(Opcode::TransactionBegin, &valid[..end]).is_err()
            );
        }
        let mut trailing = valid.clone();
        trailing.push(0);
        assert!(DocumentWireCodec::decode_request(Opcode::TransactionBegin, &trailing).is_err());
        assert_eq!(
            DocumentWireCodec::decode_request(Opcode::TransactionBegin, &[99, 1])
                .unwrap_err()
                .code(),
            ErrorCode::UnsupportedVersion,
        );
        assert!(DocumentWireCodec::decode_request(Opcode::DocumentCommand, &[1, 255]).is_err());
        assert!(DocumentWireCodec::decode_error(&[1, 255, 0, 0, 0, 0, 0]).is_err());
    }

    #[test]
    fn decoder_checks_count_bytes_and_depth_before_allocation() {
        let excessive_count_bytes = u32::MAX.to_be_bytes();
        let mut excessive_count = Decoder::new(&excessive_count_bytes).unwrap();
        assert_eq!(
            excessive_count
                .count(MAX_WIRE_ITEMS, 1, "items")
                .unwrap_err()
                .code(),
            ErrorCode::ResourceExhausted,
        );

        let truncated_count_bytes = [0, 0, 0, 2, 0];
        let mut truncated_count = Decoder::new(&truncated_count_bytes).unwrap();
        assert_eq!(
            truncated_count
                .count(MAX_WIRE_ITEMS, 1, "items")
                .unwrap_err()
                .code(),
            ErrorCode::InvalidArgument,
        );

        let excessive_string = u32::try_from(MAX_WIRE_STRING_BYTES + 1)
            .unwrap()
            .to_be_bytes();
        let mut decoder = Decoder::new(&excessive_string).unwrap();
        assert_eq!(
            decoder.string().unwrap_err().code(),
            ErrorCode::ResourceExhausted,
        );

        let deep_filter = vec![4; MAX_FILTER_DEPTH];
        let mut decoder = Decoder::new(&deep_filter).unwrap();
        assert_eq!(
            decoder.filter(1).unwrap_err().code(),
            ErrorCode::ResourceExhausted,
        );
    }

    #[test]
    fn stable_representative_fixtures() {
        assert_eq!(
            DocumentWireCodec::encode_request(&DocumentRequest::Begin(TxnOptions::unsynced()))
                .unwrap(),
            [1, 0],
        );
        assert_eq!(
            DocumentWireCodec::encode_response(&DocumentResponse::Committed(Commit::Durable))
                .unwrap(),
            [1, 1],
        );
        let error = WireError::new(ErrorCode::Conflict, true, "x");
        assert_eq!(
            DocumentWireCodec::encode_error(&error).unwrap(),
            [1, 3, 1, 0, 0, 0, 1, b'x'],
        );
    }
}
