//! Versioned, memcomparable logical keys for document storage.

use std::{fmt, num::NonZeroU64};

use snafu::Snafu;

/// The logical-key format emitted by this codec.
pub const KEY_FORMAT_VERSION: u8 = 1;

/// The maximum decoded byte length of one variable key component.
///
/// Escaped key components can be larger because each zero byte occupies two
/// encoded bytes.
pub const MAX_KEY_COMPONENT_BYTES: usize = 256 * 1024;

/// The maximum physical byte length of one encoded logical key.
///
/// This matches the storage engine's default user-key limit.
pub const MAX_ENCODED_KEY_BYTES: usize = 1024 * 1024;

const CATALOG_PREFIX: u8 = 0x00;
const DOCUMENT_PREFIX: u8 = 0x10;
const NON_UNIQUE_INDEX_PREFIX: u8 = 0x20;
const UNIQUE_INDEX_PREFIX: u8 = 0x21;
const HEADER_LEN: usize = 2;
const ID_LEN: usize = 8;
const SCOPED_PREFIX_LEN: usize = HEADER_LEN + ID_LEN;

/// The identifier category reported by a key-codec error.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum IdKind {
    /// A database identifier.
    Database,
    /// A collection identifier.
    Collection,
    /// An index identifier.
    Index,
}

impl fmt::Display for IdKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Database => "database",
            Self::Collection => "collection",
            Self::Index => "index",
        })
    }
}

/// A variable component reported by a key-codec error.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum KeyComponent {
    /// A catalog record name.
    CatalogRecord,
    /// A document identifier.
    DocumentId,
    /// An encoded secondary-index tuple.
    IndexKey,
}

impl fmt::Display for KeyComponent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::CatalogRecord => "catalog record",
            Self::DocumentId => "document identifier",
            Self::IndexKey => "index key",
        })
    }
}

/// Errors produced while constructing, encoding, or decoding logical keys.
#[derive(Clone, Debug, PartialEq, Eq, Snafu)]
#[snafu(module(key_codec_error), visibility(pub(crate)))]
pub enum KeyCodecError {
    /// An identifier was zero, which is not a valid persisted identifier.
    #[snafu(display("{kind} identifier must be nonzero"))]
    ZeroId {
        /// The category of the invalid identifier.
        kind: IdKind,
    },

    /// The key belongs to an unsupported logical-key format version.
    #[snafu(display(
        "unsupported logical-key format version {found}; supported version is {supported}"
    ))]
    UnsupportedVersion {
        /// The version found in the encoded key.
        found: u8,
        /// The version understood by this codec.
        supported: u8,
    },

    /// The physical keyspace prefix is not assigned to a logical key type.
    #[snafu(display("unknown logical-key prefix {found:#04x}"))]
    UnknownPrefix {
        /// The unrecognized physical prefix.
        found: u8,
    },

    /// The input ended before a complete key could be decoded.
    #[snafu(display("truncated logical key: expected at least {expected} bytes, got {actual}"))]
    Truncated {
        /// The minimum byte length needed at the failure point.
        expected: usize,
        /// The available byte length.
        actual: usize,
    },

    /// A zero byte was followed by an invalid escape marker.
    #[snafu(display(
        "malformed zero escape at byte {offset}: expected 0x00 or 0xff, got {found:#04x}"
    ))]
    MalformedEscape {
        /// The offset of the invalid escape marker.
        offset: usize,
        /// The invalid marker byte.
        found: u8,
    },

    /// Bytes remain after the complete logical key.
    #[snafu(display("logical key has {trailing} trailing bytes"))]
    TrailingBytes {
        /// The number of unconsumed bytes.
        trailing: usize,
    },

    /// A decoded or supplied component exceeds the codec limit.
    #[snafu(display("{component} has {actual} bytes, codec limit is {limit} bytes"))]
    ComponentTooLarge {
        /// The component that exceeded the limit.
        component: KeyComponent,
        /// The decoded component length.
        actual: usize,
        /// The configured codec limit.
        limit: usize,
    },

    /// The complete physical key exceeds the codec limit.
    #[snafu(display("encoded logical key has {actual} bytes, codec limit is {limit} bytes"))]
    EncodedKeyTooLarge {
        /// The physical encoded length.
        actual: usize,
        /// The configured codec limit.
        limit: usize,
    },
}

/// A stable, nonzero database identifier.
#[repr(transparent)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DatabaseId(NonZeroU64);

/// A stable, nonzero collection identifier.
#[repr(transparent)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CollectionId(NonZeroU64);

/// A stable, nonzero secondary-index identifier.
#[repr(transparent)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct IndexId(NonZeroU64);

macro_rules! impl_id {
    ($id:ident, $kind:expr) => {
        impl $id {
            /// Creates an identifier, rejecting zero.
            pub fn new(value: u64) -> Result<Self, KeyCodecError> {
                NonZeroU64::new(value)
                    .map(Self)
                    .ok_or(KeyCodecError::ZeroId { kind: $kind })
            }

            /// Returns the identifier as a primitive integer.
            pub const fn get(self) -> u64 {
                self.0.get()
            }
        }

        impl TryFrom<u64> for $id {
            type Error = KeyCodecError;

            fn try_from(value: u64) -> Result<Self, Self::Error> {
                Self::new(value)
            }
        }

        impl From<$id> for u64 {
            fn from(value: $id) -> Self {
                value.get()
            }
        }

        impl fmt::Display for $id {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.get().fmt(f)
            }
        }
    };
}

impl_id!(DatabaseId, IdKind::Database);
impl_id!(CollectionId, IdKind::Collection);
impl_id!(IndexId, IdKind::Index);

/// A logical record address in the document database.
///
/// Variable components contain their unescaped bytes. Encoding escapes zero
/// bytes and terminates each component, so component boundaries cannot alias.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum LogicalKey {
    /// A versioned catalog record within one database.
    CatalogRecord {
        /// The database that owns the catalog record.
        database: DatabaseId,
        /// The catalog record's logical name.
        record: Vec<u8>,
    },

    /// A canonical document stored in one collection.
    CollectionDocument {
        /// The collection that owns the document.
        collection: CollectionId,
        /// The canonical encoded document identifier.
        document_id: Vec<u8>,
    },

    /// A non-unique secondary-index entry and its document tie-breaker.
    NonUniqueIndexEntry {
        /// The index that owns the entry.
        index: IndexId,
        /// The canonical encoded index tuple.
        index_key: Vec<u8>,
        /// The canonical encoded document identifier.
        document_id: Vec<u8>,
    },

    /// The ownership record for one unique secondary-index tuple.
    UniqueIndexOwner {
        /// The index that owns the entry.
        index: IndexId,
        /// The canonical encoded index tuple.
        index_key: Vec<u8>,
    },
}

impl LogicalKey {
    /// Encodes this logical key using [`KEY_FORMAT_VERSION`].
    ///
    /// The returned bytes compare in the same order as the raw components.
    ///
    /// # Errors
    ///
    /// Returns [`KeyCodecError::ComponentTooLarge`] if a variable component
    /// exceeds [`MAX_KEY_COMPONENT_BYTES`], or
    /// [`KeyCodecError::EncodedKeyTooLarge`] if escaping would exceed
    /// [`MAX_ENCODED_KEY_BYTES`].
    pub fn encode(&self) -> Result<EncodedKey, KeyCodecError> {
        let mut bytes = Vec::with_capacity(self.encoded_len()?);

        match self {
            Self::CatalogRecord { database, record } => {
                encode_header(&mut bytes, CATALOG_PREFIX);
                encode_id(&mut bytes, database.get());
                encode_component(&mut bytes, record);
            }
            Self::CollectionDocument {
                collection,
                document_id,
            } => {
                encode_header(&mut bytes, DOCUMENT_PREFIX);
                encode_id(&mut bytes, collection.get());
                encode_component(&mut bytes, document_id);
            }
            Self::NonUniqueIndexEntry {
                index,
                index_key,
                document_id,
            } => {
                encode_header(&mut bytes, NON_UNIQUE_INDEX_PREFIX);
                encode_id(&mut bytes, index.get());
                encode_component(&mut bytes, index_key);
                encode_component(&mut bytes, document_id);
            }
            Self::UniqueIndexOwner { index, index_key } => {
                encode_header(&mut bytes, UNIQUE_INDEX_PREFIX);
                encode_id(&mut bytes, index.get());
                encode_component(&mut bytes, index_key);
            }
        }

        Ok(EncodedKey(bytes))
    }

    /// Decodes one complete logical key.
    ///
    /// This operation is exact: bytes after the final component are rejected.
    ///
    /// # Errors
    ///
    /// Returns a scoped [`KeyCodecError`] for an unknown prefix or version, a
    /// zero identifier, truncation, malformed escaping, an oversized component,
    /// or trailing bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self, KeyCodecError> {
        if bytes.len() < HEADER_LEN {
            return Err(KeyCodecError::Truncated {
                expected: HEADER_LEN,
                actual: bytes.len(),
            });
        }

        if bytes.len() > MAX_ENCODED_KEY_BYTES {
            return Err(KeyCodecError::EncodedKeyTooLarge {
                actual: bytes.len(),
                limit: MAX_ENCODED_KEY_BYTES,
            });
        }

        let prefix = bytes[0];
        if !matches!(
            prefix,
            CATALOG_PREFIX | DOCUMENT_PREFIX | NON_UNIQUE_INDEX_PREFIX | UNIQUE_INDEX_PREFIX
        ) {
            return Err(KeyCodecError::UnknownPrefix { found: prefix });
        }

        let version = bytes[1];
        if version != KEY_FORMAT_VERSION {
            return Err(KeyCodecError::UnsupportedVersion {
                found: version,
                supported: KEY_FORMAT_VERSION,
            });
        }

        let mut offset = HEADER_LEN;
        match prefix {
            CATALOG_PREFIX => {
                let database = DatabaseId::new(decode_id(bytes, &mut offset)?)?;
                let record = decode_component(bytes, &mut offset, KeyComponent::CatalogRecord)?;
                finish_decode(bytes, offset)?;
                Ok(Self::CatalogRecord { database, record })
            }
            DOCUMENT_PREFIX => {
                let collection = CollectionId::new(decode_id(bytes, &mut offset)?)?;
                let document_id = decode_component(bytes, &mut offset, KeyComponent::DocumentId)?;
                finish_decode(bytes, offset)?;
                Ok(Self::CollectionDocument {
                    collection,
                    document_id,
                })
            }
            NON_UNIQUE_INDEX_PREFIX => {
                let index = IndexId::new(decode_id(bytes, &mut offset)?)?;
                let index_key = decode_component(bytes, &mut offset, KeyComponent::IndexKey)?;
                let document_id = decode_component(bytes, &mut offset, KeyComponent::DocumentId)?;
                finish_decode(bytes, offset)?;
                Ok(Self::NonUniqueIndexEntry {
                    index,
                    index_key,
                    document_id,
                })
            }
            UNIQUE_INDEX_PREFIX => {
                let index = IndexId::new(decode_id(bytes, &mut offset)?)?;
                let index_key = decode_component(bytes, &mut offset, KeyComponent::IndexKey)?;
                finish_decode(bytes, offset)?;
                Ok(Self::UniqueIndexOwner { index, index_key })
            }
            _ => Err(KeyCodecError::UnknownPrefix { found: prefix }),
        }
    }

    fn encoded_len(&self) -> Result<usize, KeyCodecError> {
        let components = match self {
            Self::CatalogRecord { record, .. } => {
                encoded_component_len(record, KeyComponent::CatalogRecord)?
            }
            Self::CollectionDocument { document_id, .. } => {
                encoded_component_len(document_id, KeyComponent::DocumentId)?
            }
            Self::NonUniqueIndexEntry {
                index_key,
                document_id,
                ..
            } => {
                encoded_component_len(index_key, KeyComponent::IndexKey)?
                    + encoded_component_len(document_id, KeyComponent::DocumentId)?
            }
            Self::UniqueIndexOwner { index_key, .. } => {
                encoded_component_len(index_key, KeyComponent::IndexKey)?
            }
        };
        let encoded = SCOPED_PREFIX_LEN + components;
        if encoded > MAX_ENCODED_KEY_BYTES {
            return Err(KeyCodecError::EncodedKeyTooLarge {
                actual: encoded,
                limit: MAX_ENCODED_KEY_BYTES,
            });
        }
        Ok(encoded)
    }
}

/// An owned, exactly encoded logical key.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EncodedKey(Vec<u8>);

impl EncodedKey {
    /// Returns the physical storage bytes.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// Consumes this key and returns its physical storage bytes.
    pub fn into_bytes(self) -> Vec<u8> {
        self.0
    }

    /// Decodes this key back into its logical representation.
    ///
    /// # Errors
    ///
    /// Returns a scoped [`KeyCodecError`] if the owned bytes are not a complete
    /// supported logical key.
    pub fn decode(&self) -> Result<LogicalKey, KeyCodecError> {
        LogicalKey::decode(&self.0)
    }
}

impl AsRef<[u8]> for EncodedKey {
    fn as_ref(&self) -> &[u8] {
        self.as_bytes()
    }
}

impl TryFrom<&LogicalKey> for EncodedKey {
    type Error = KeyCodecError;

    fn try_from(value: &LogicalKey) -> Result<Self, Self::Error> {
        value.encode()
    }
}
impl TryFrom<&[u8]> for LogicalKey {
    type Error = KeyCodecError;

    fn try_from(value: &[u8]) -> Result<Self, Self::Error> {
        Self::decode(value)
    }
}

impl From<EncodedKey> for Vec<u8> {
    fn from(value: EncodedKey) -> Self {
        value.into_bytes()
    }
}

impl std::borrow::Borrow<[u8]> for EncodedKey {
    fn borrow(&self) -> &[u8] {
        self.as_bytes()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct KeyBound {
    bytes: [u8; SCOPED_PREFIX_LEN],
    len: usize,
}

impl KeyBound {
    fn header(prefix: u8, version: u8) -> Self {
        let mut bytes = [0; SCOPED_PREFIX_LEN];
        bytes[0] = prefix;
        bytes[1] = version;
        Self {
            bytes,
            len: HEADER_LEN,
        }
    }

    fn scoped(prefix: u8, id: u64) -> Self {
        let mut bound = Self::header(prefix, KEY_FORMAT_VERSION);
        bound.bytes[HEADER_LEN..SCOPED_PREFIX_LEN].copy_from_slice(&id.to_be_bytes());
        bound.len = SCOPED_PREFIX_LEN;
        bound
    }

    fn as_bytes(&self) -> &[u8] {
        &self.bytes[..self.len]
    }
}

/// A typed physical prefix for one contiguous logical-key scan.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct LogicalKeyPrefix {
    start: KeyBound,
    end: KeyBound,
}

impl LogicalKeyPrefix {
    /// Returns the prefix for all catalog records in the current format.
    pub fn catalog() -> Self {
        format_prefix(CATALOG_PREFIX)
    }

    /// Returns the prefix for all catalog records owned by `database`.
    pub fn database(database: DatabaseId) -> Self {
        scoped_prefix(CATALOG_PREFIX, database.get())
    }

    /// Returns the prefix for all documents in `collection`.
    pub fn collection(collection: CollectionId) -> Self {
        scoped_prefix(DOCUMENT_PREFIX, collection.get())
    }

    /// Returns the prefix for all entries in a non-unique `index`.
    pub fn non_unique_index(index: IndexId) -> Self {
        scoped_prefix(NON_UNIQUE_INDEX_PREFIX, index.get())
    }

    /// Returns the prefix for all owners in a unique `index`.
    pub fn unique_index(index: IndexId) -> Self {
        scoped_prefix(UNIQUE_INDEX_PREFIX, index.get())
    }

    /// Returns the physical bytes that begin every key in this scan.
    pub fn as_bytes(&self) -> &[u8] {
        self.start.as_bytes()
    }

    /// Converts this prefix into its inclusive-start, exclusive-end range.
    pub fn into_range(self) -> LogicalKeyRange {
        LogicalKeyRange {
            start: self.start,
            end: self.end,
        }
    }
}

/// An inclusive-start, exclusive-end physical range for logical keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct LogicalKeyRange {
    start: KeyBound,
    end: KeyBound,
}

impl LogicalKeyRange {
    /// Returns the range containing all current-format catalog records.
    pub fn catalog() -> Self {
        LogicalKeyPrefix::catalog().into_range()
    }

    /// Returns the range containing one database's catalog records.
    pub fn database(database: DatabaseId) -> Self {
        LogicalKeyPrefix::database(database).into_range()
    }

    /// Returns the range containing all documents in `collection`.
    pub fn collection(collection: CollectionId) -> Self {
        LogicalKeyPrefix::collection(collection).into_range()
    }

    /// Returns the range containing all entries in a non-unique `index`.
    pub fn non_unique_index(index: IndexId) -> Self {
        LogicalKeyPrefix::non_unique_index(index).into_range()
    }

    /// Returns the range containing all owners in a unique `index`.
    pub fn unique_index(index: IndexId) -> Self {
        LogicalKeyPrefix::unique_index(index).into_range()
    }

    /// Returns the inclusive lower bound.
    pub fn start(&self) -> &[u8] {
        self.start.as_bytes()
    }

    /// Returns the exclusive upper bound.
    pub fn end(&self) -> &[u8] {
        self.end.as_bytes()
    }

    /// Reports whether physical `key` is inside this range.
    pub fn contains(&self, key: &[u8]) -> bool {
        self.start() <= key && key < self.end()
    }
}

fn format_prefix(prefix: u8) -> LogicalKeyPrefix {
    LogicalKeyPrefix {
        start: KeyBound::header(prefix, KEY_FORMAT_VERSION),
        end: KeyBound::header(prefix, KEY_FORMAT_VERSION + 1),
    }
}

fn scoped_prefix(prefix: u8, id: u64) -> LogicalKeyPrefix {
    let start = KeyBound::scoped(prefix, id);
    let end = if id == u64::MAX {
        KeyBound::header(prefix, KEY_FORMAT_VERSION + 1)
    } else {
        KeyBound::scoped(prefix, id + 1)
    };
    LogicalKeyPrefix { start, end }
}

fn encode_header(bytes: &mut Vec<u8>, prefix: u8) {
    bytes.extend_from_slice(&[prefix, KEY_FORMAT_VERSION]);
}

fn encode_id(bytes: &mut Vec<u8>, id: u64) {
    bytes.extend_from_slice(&id.to_be_bytes());
}

fn encoded_component_len(bytes: &[u8], component: KeyComponent) -> Result<usize, KeyCodecError> {
    check_component_len(bytes.len(), component)?;
    Ok(bytes.len() + bytes.iter().filter(|byte| **byte == 0).count() + 2)
}

fn encode_component(encoded: &mut Vec<u8>, component: &[u8]) {
    for byte in component {
        if *byte == 0 {
            encoded.extend_from_slice(&[0x00, 0xff]);
        } else {
            encoded.push(*byte);
        }
    }
    encoded.extend_from_slice(&[0x00, 0x00]);
}

fn decode_id(bytes: &[u8], offset: &mut usize) -> Result<u64, KeyCodecError> {
    let end = *offset + ID_LEN;
    if bytes.len() < end {
        return Err(KeyCodecError::Truncated {
            expected: end,
            actual: bytes.len(),
        });
    }

    let mut encoded = [0; ID_LEN];
    encoded.copy_from_slice(&bytes[*offset..end]);
    *offset = end;
    Ok(u64::from_be_bytes(encoded))
}

fn decode_component(
    bytes: &[u8],
    offset: &mut usize,
    component: KeyComponent,
) -> Result<Vec<u8>, KeyCodecError> {
    let mut decoded = Vec::new();

    while *offset < bytes.len() {
        let byte = bytes[*offset];
        *offset += 1;
        if byte != 0 {
            check_component_len(decoded.len() + 1, component)?;
            decoded.push(byte);
            continue;
        }

        if *offset == bytes.len() {
            return Err(KeyCodecError::Truncated {
                expected: *offset + 1,
                actual: bytes.len(),
            });
        }

        let marker_offset = *offset;
        let marker = bytes[*offset];
        *offset += 1;
        match marker {
            0x00 => return Ok(decoded),
            0xff => {
                check_component_len(decoded.len() + 1, component)?;
                decoded.push(0);
            }
            found => {
                return Err(KeyCodecError::MalformedEscape {
                    offset: marker_offset,
                    found,
                });
            }
        }
    }

    Err(KeyCodecError::Truncated {
        expected: bytes.len() + 1,
        actual: bytes.len(),
    })
}

fn check_component_len(len: usize, component: KeyComponent) -> Result<(), KeyCodecError> {
    if len > MAX_KEY_COMPONENT_BYTES {
        return Err(KeyCodecError::ComponentTooLarge {
            component,
            actual: len,
            limit: MAX_KEY_COMPONENT_BYTES,
        });
    }
    Ok(())
}

fn finish_decode(bytes: &[u8], offset: usize) -> Result<(), KeyCodecError> {
    if offset != bytes.len() {
        return Err(KeyCodecError::TrailingBytes {
            trailing: bytes.len() - offset,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn database(value: u64) -> DatabaseId {
        DatabaseId::new(value).unwrap()
    }

    fn collection(value: u64) -> CollectionId {
        CollectionId::new(value).unwrap()
    }

    fn index(value: u64) -> IndexId {
        IndexId::new(value).unwrap()
    }

    fn assert_round_trip(key: LogicalKey) {
        let encoded = key.encode().unwrap();
        assert_eq!(encoded.decode().unwrap(), key);
        assert_eq!(LogicalKey::decode(encoded.as_bytes()).unwrap(), key);
    }

    #[test]
    fn every_key_kind_round_trips_arbitrary_component_bytes() {
        let bytes = vec![0x00, 0xff, 0x10, 0x20, 0x21, 0x00, 0x01];
        assert_round_trip(LogicalKey::CatalogRecord {
            database: database(1),
            record: bytes.clone(),
        });
        assert_round_trip(LogicalKey::CollectionDocument {
            collection: collection(2),
            document_id: bytes.clone(),
        });
        assert_round_trip(LogicalKey::NonUniqueIndexEntry {
            index: index(3),
            index_key: bytes.clone(),
            document_id: vec![0x00, 0x00, 0xff],
        });
        assert_round_trip(LogicalKey::UniqueIndexOwner {
            index: index(4),
            index_key: bytes,
        });
    }

    #[test]
    fn encoded_order_matches_logical_order() {
        let mut keys = vec![
            LogicalKey::UniqueIndexOwner {
                index: index(2),
                index_key: vec![0],
            },
            LogicalKey::CatalogRecord {
                database: database(2),
                record: vec![],
            },
            LogicalKey::NonUniqueIndexEntry {
                index: index(1),
                index_key: vec![0],
                document_id: vec![1],
            },
            LogicalKey::CollectionDocument {
                collection: collection(1),
                document_id: vec![0, 1],
            },
            LogicalKey::CollectionDocument {
                collection: collection(1),
                document_id: vec![0],
            },
            LogicalKey::CollectionDocument {
                collection: collection(1),
                document_id: vec![1],
            },
            LogicalKey::NonUniqueIndexEntry {
                index: index(1),
                index_key: vec![0],
                document_id: vec![0],
            },
        ];
        let mut encoded = keys
            .iter()
            .map(|key| key.encode().unwrap())
            .collect::<Vec<_>>();

        keys.sort();
        encoded.sort();

        let decoded = encoded
            .iter()
            .map(|key| key.decode().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(decoded, keys);
    }

    #[test]
    fn escaped_components_cannot_alias_boundaries_or_keyspaces() {
        let split = LogicalKey::NonUniqueIndexEntry {
            index: index(9),
            index_key: vec![1],
            document_id: vec![2, 0, 3],
        }
        .encode()
        .unwrap();
        let joined = LogicalKey::NonUniqueIndexEntry {
            index: index(9),
            index_key: vec![1, 0, 2],
            document_id: vec![3],
        }
        .encode()
        .unwrap();
        assert_ne!(split, joined);

        let prefix_bytes = vec![CATALOG_PREFIX, DOCUMENT_PREFIX, NON_UNIQUE_INDEX_PREFIX];
        let document = LogicalKey::CollectionDocument {
            collection: collection(9),
            document_id: prefix_bytes.clone(),
        }
        .encode()
        .unwrap();
        let catalog = LogicalKey::CatalogRecord {
            database: database(9),
            record: prefix_bytes.clone(),
        }
        .encode()
        .unwrap();
        let secondary = LogicalKey::UniqueIndexOwner {
            index: index(9),
            index_key: prefix_bytes,
        }
        .encode()
        .unwrap();
        assert_ne!(document, catalog);
        assert_ne!(document, secondary);
        assert_ne!(catalog, secondary);
    }

    #[test]
    fn scan_ranges_are_contiguous_and_isolated() {
        let db_one = LogicalKey::CatalogRecord {
            database: database(1),
            record: vec![0],
        }
        .encode()
        .unwrap();
        let db_two = LogicalKey::CatalogRecord {
            database: database(2),
            record: vec![0],
        }
        .encode()
        .unwrap();
        let collection_one = LogicalKey::CollectionDocument {
            collection: collection(1),
            document_id: vec![0],
        }
        .encode()
        .unwrap();
        let collection_two = LogicalKey::CollectionDocument {
            collection: collection(2),
            document_id: vec![0],
        }
        .encode()
        .unwrap();
        let non_unique_one = LogicalKey::NonUniqueIndexEntry {
            index: index(1),
            index_key: vec![0],
            document_id: vec![0],
        }
        .encode()
        .unwrap();
        let unique_one = LogicalKey::UniqueIndexOwner {
            index: index(1),
            index_key: vec![0],
        }
        .encode()
        .unwrap();

        assert!(LogicalKeyRange::catalog().contains(db_one.as_bytes()));
        assert!(LogicalKeyRange::catalog().contains(db_two.as_bytes()));
        assert!(!LogicalKeyRange::catalog().contains(collection_one.as_bytes()));

        assert!(LogicalKeyRange::database(database(1)).contains(db_one.as_bytes()));
        assert!(!LogicalKeyRange::database(database(1)).contains(db_two.as_bytes()));

        assert!(LogicalKeyRange::collection(collection(1)).contains(collection_one.as_bytes()));
        assert!(!LogicalKeyRange::collection(collection(1)).contains(collection_two.as_bytes()));

        assert!(LogicalKeyRange::non_unique_index(index(1)).contains(non_unique_one.as_bytes()));
        assert!(!LogicalKeyRange::non_unique_index(index(1)).contains(unique_one.as_bytes()));
        assert!(LogicalKeyRange::unique_index(index(1)).contains(unique_one.as_bytes()));
        assert!(!LogicalKeyRange::unique_index(index(1)).contains(non_unique_one.as_bytes()));
    }

    #[test]
    fn maximum_identifier_scope_has_a_valid_exclusive_end() {
        let key = LogicalKey::CollectionDocument {
            collection: collection(u64::MAX),
            document_id: vec![0xff],
        }
        .encode()
        .unwrap();
        let range = LogicalKeyRange::collection(collection(u64::MAX));
        assert!(range.contains(key.as_bytes()));
        assert_eq!(range.end(), &[DOCUMENT_PREFIX, KEY_FORMAT_VERSION + 1]);
    }

    #[test]
    fn zero_identifiers_are_rejected() {
        assert_eq!(
            DatabaseId::new(0),
            Err(KeyCodecError::ZeroId {
                kind: IdKind::Database
            })
        );
        assert_eq!(
            CollectionId::new(0),
            Err(KeyCodecError::ZeroId {
                kind: IdKind::Collection
            })
        );
        assert_eq!(
            IndexId::new(0),
            Err(KeyCodecError::ZeroId {
                kind: IdKind::Index
            })
        );

        let mut encoded = vec![DOCUMENT_PREFIX, KEY_FORMAT_VERSION];
        encoded.extend_from_slice(&0_u64.to_be_bytes());
        encoded.extend_from_slice(&[0, 0]);
        assert_eq!(
            LogicalKey::decode(&encoded),
            Err(KeyCodecError::ZeroId {
                kind: IdKind::Collection
            })
        );
    }

    #[test]
    fn unknown_versions_and_prefixes_fail_explicitly() {
        assert_eq!(
            LogicalKey::decode(&[0x7f, KEY_FORMAT_VERSION]),
            Err(KeyCodecError::UnknownPrefix { found: 0x7f })
        );

        for prefix in [
            CATALOG_PREFIX,
            DOCUMENT_PREFIX,
            NON_UNIQUE_INDEX_PREFIX,
            UNIQUE_INDEX_PREFIX,
        ] {
            assert_eq!(
                LogicalKey::decode(&[prefix, KEY_FORMAT_VERSION + 1]),
                Err(KeyCodecError::UnsupportedVersion {
                    found: KEY_FORMAT_VERSION + 1,
                    supported: KEY_FORMAT_VERSION,
                })
            );
        }
    }

    #[test]
    fn truncation_malformed_escaping_and_trailing_bytes_are_rejected() {
        assert_eq!(
            LogicalKey::decode(&[]),
            Err(KeyCodecError::Truncated {
                expected: HEADER_LEN,
                actual: 0,
            })
        );

        let mut truncated_id = vec![DOCUMENT_PREFIX, KEY_FORMAT_VERSION];
        truncated_id.extend_from_slice(&1_u64.to_be_bytes()[..7]);
        assert!(matches!(
            LogicalKey::decode(&truncated_id),
            Err(KeyCodecError::Truncated { .. })
        ));

        let mut unterminated = vec![DOCUMENT_PREFIX, KEY_FORMAT_VERSION];
        unterminated.extend_from_slice(&1_u64.to_be_bytes());
        unterminated.push(1);
        assert!(matches!(
            LogicalKey::decode(&unterminated),
            Err(KeyCodecError::Truncated { .. })
        ));

        let mut dangling_zero = vec![DOCUMENT_PREFIX, KEY_FORMAT_VERSION];
        dangling_zero.extend_from_slice(&1_u64.to_be_bytes());
        dangling_zero.push(0);
        assert!(matches!(
            LogicalKey::decode(&dangling_zero),
            Err(KeyCodecError::Truncated { .. })
        ));

        let mut malformed = vec![DOCUMENT_PREFIX, KEY_FORMAT_VERSION];
        malformed.extend_from_slice(&1_u64.to_be_bytes());
        malformed.extend_from_slice(&[0, 0x01]);
        assert!(matches!(
            LogicalKey::decode(&malformed),
            Err(KeyCodecError::MalformedEscape { found: 0x01, .. })
        ));

        let mut trailing = LogicalKey::CollectionDocument {
            collection: collection(1),
            document_id: vec![1],
        }
        .encode()
        .unwrap()
        .into_bytes();
        trailing.push(1);
        assert_eq!(
            LogicalKey::decode(&trailing),
            Err(KeyCodecError::TrailingBytes { trailing: 1 })
        );
    }

    #[test]
    fn oversized_components_are_rejected_on_encode_and_decode() {
        let oversized = vec![1; MAX_KEY_COMPONENT_BYTES + 1];
        let key = LogicalKey::CollectionDocument {
            collection: collection(1),
            document_id: oversized.clone(),
        };
        assert_eq!(
            key.encode(),
            Err(KeyCodecError::ComponentTooLarge {
                component: KeyComponent::DocumentId,
                actual: MAX_KEY_COMPONENT_BYTES + 1,
                limit: MAX_KEY_COMPONENT_BYTES,
            })
        );

        let mut encoded = vec![DOCUMENT_PREFIX, KEY_FORMAT_VERSION];
        encoded.extend_from_slice(&1_u64.to_be_bytes());
        encoded.extend_from_slice(&oversized);
        encoded.extend_from_slice(&[0, 0]);
        assert_eq!(
            LogicalKey::decode(&encoded),
            Err(KeyCodecError::ComponentTooLarge {
                component: KeyComponent::DocumentId,
                actual: MAX_KEY_COMPONENT_BYTES + 1,
                limit: MAX_KEY_COMPONENT_BYTES,
            })
        );
    }

    #[test]
    fn escaped_key_size_limit_is_enforced_before_allocation() {
        let key = LogicalKey::NonUniqueIndexEntry {
            index: index(1),
            index_key: vec![0; MAX_KEY_COMPONENT_BYTES],
            document_id: vec![0; MAX_KEY_COMPONENT_BYTES],
        };
        assert_eq!(
            key.encode(),
            Err(KeyCodecError::EncodedKeyTooLarge {
                actual: SCOPED_PREFIX_LEN + 4 * MAX_KEY_COMPONENT_BYTES + 4,
                limit: MAX_ENCODED_KEY_BYTES,
            })
        );
    }
}
