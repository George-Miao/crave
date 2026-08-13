//! Canonical BSON values and their versioned storage codec.
//!
//! The codec implements the BSON 1.1 types used by the document database. It
//! deliberately does not model query-only values such as "missing".

use std::{
    cmp::Ordering,
    collections::{BTreeMap, btree_map},
    fmt,
    hash::{Hash, Hasher},
};

use snafu::Snafu;

/// The storage format version written before a canonical BSON document.
pub const CODEC_VERSION: u8 = 1;

const CANONICAL_NAN_BITS: u64 = 0x7ff8_0000_0000_0000;
const TAG_DOUBLE: u8 = 0x01;
const TAG_STRING: u8 = 0x02;
const TAG_DOCUMENT: u8 = 0x03;
const TAG_ARRAY: u8 = 0x04;
const TAG_BINARY: u8 = 0x05;
const TAG_BOOL: u8 = 0x08;
const TAG_DATETIME: u8 = 0x09;
const TAG_NULL: u8 = 0x0a;
const TAG_INT64: u8 = 0x12;

/// Limits applied while encoding or decoding one document.
///
/// Depth counts the root document. A limit of one permits scalar fields in the
/// root but rejects nested arrays and documents. The byte limit includes the
/// version byte for [`Document::encode_with_limits`] and excludes it for raw
/// BSON operations.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct CodecLimits {
    max_depth: usize,
    max_bytes: usize,
}

impl CodecLimits {
    /// The default maximum encoded document size: 16 MiB.
    pub const DEFAULT_MAX_BYTES: usize = 16 * 1024 * 1024;
    /// The default maximum number of nested containers, including the root.
    pub const DEFAULT_MAX_DEPTH: usize = 100;

    /// Creates codec limits.
    ///
    /// Zero is a valid limit and rejects every document.
    #[must_use]
    pub const fn new(max_depth: usize, max_bytes: usize) -> Self {
        Self {
            max_depth,
            max_bytes,
        }
    }

    /// Returns the maximum number of containers, including the root document.
    #[must_use]
    pub const fn max_depth(self) -> usize {
        self.max_depth
    }

    /// Returns the maximum number of bytes accepted or produced.
    #[must_use]
    pub const fn max_bytes(self) -> usize {
        self.max_bytes
    }
}

impl Default for CodecLimits {
    fn default() -> Self {
        Self::new(Self::DEFAULT_MAX_DEPTH, Self::DEFAULT_MAX_BYTES)
    }
}

/// A canonical BSON codec failure.
#[derive(Clone, Debug, PartialEq, Eq, Snafu)]
#[snafu(module(codec_error), visibility(pub(crate)))]
#[non_exhaustive]
pub enum CodecError {
    /// A versioned document uses an unsupported codec version.
    #[snafu(display("unsupported document codec version {version}"))]
    UnsupportedVersion {
        /// The unsupported version byte.
        version: u8,
    },

    /// A BSON element uses a type outside the supported subset.
    #[snafu(display("unsupported BSON type {tag:#04x} at byte {offset}"))]
    UnsupportedType {
        /// The unsupported BSON tag.
        tag: u8,
        /// The byte offset of the tag.
        offset: usize,
    },

    /// A binary value uses an unsupported BSON subtype.
    #[snafu(display("unsupported BSON binary subtype {subtype:#04x}"))]
    UnsupportedBinarySubtype {
        /// The unsupported subtype byte.
        subtype: u8,
    },

    /// The input ends before a complete value can be read.
    #[snafu(display(
        "truncated BSON at byte {offset}: need {needed} bytes, only {remaining} remain"
    ))]
    Truncated {
        /// The byte offset at which the read started.
        offset: usize,
        /// The number of bytes required by the read.
        needed: usize,
        /// The bytes available inside the current container.
        remaining: usize,
    },

    /// A BSON length is negative, too small, or otherwise invalid.
    #[snafu(display("invalid {kind} length {length} at byte {offset}"))]
    InvalidLength {
        /// The kind of value carrying the length.
        kind: &'static str,
        /// The byte offset of the length.
        offset: usize,
        /// The invalid signed length.
        length: i64,
    },

    /// An in-memory value is too large for BSON's signed 32-bit lengths.
    #[snafu(display("{kind} length {length} exceeds BSON's signed 32-bit limit"))]
    LengthOverflow {
        /// The kind of value that is too large.
        kind: &'static str,
        /// The attempted length.
        length: usize,
    },

    /// A document or array does not end at its declared terminator.
    #[snafu(display("missing {kind} terminator at byte {offset}"))]
    MissingTerminator {
        /// The kind of value missing its terminator.
        kind: &'static str,
        /// The byte offset at which the terminator was required.
        offset: usize,
    },

    /// A zero element tag appears before the declared end of a container.
    #[snafu(display("unexpected container terminator at byte {offset}"))]
    UnexpectedTerminator {
        /// The byte offset of the early terminator.
        offset: usize,
    },

    /// Bytes remain after the root BSON document.
    #[snafu(display("{remaining} trailing bytes after the root BSON document"))]
    TrailingBytes {
        /// The number of unconsumed bytes.
        remaining: usize,
    },

    /// A field name or string is not valid UTF-8.
    #[snafu(display("invalid UTF-8 in {kind} at byte {offset}"))]
    InvalidUtf8 {
        /// Whether the invalid bytes belong to a field name or string value.
        kind: &'static str,
        /// The byte offset of the invalid UTF-8.
        offset: usize,
    },

    /// An in-memory field name contains a zero byte and cannot be a BSON
    /// cstring.
    #[snafu(display("field name contains a zero byte: {name:?}"))]
    InteriorNul {
        /// The rejected field name.
        name: String,
    },

    /// A decoded document contains the same field name more than once.
    #[snafu(display("duplicate BSON field name {name:?}"))]
    DuplicateField {
        /// The duplicate field name.
        name: String,
    },

    /// A BSON array does not use canonical consecutive decimal field names.
    #[snafu(display(
        "invalid BSON array index {found:?} at element {expected}; expected its decimal form"
    ))]
    InvalidArrayIndex {
        /// The expected zero-based array index.
        expected: usize,
        /// The field name found in the array document.
        found: String,
    },

    /// A BSON boolean has a byte other than zero or one.
    #[snafu(display("invalid BSON boolean byte {value:#04x} at byte {offset}"))]
    InvalidBoolean {
        /// The invalid boolean byte.
        value: u8,
        /// The byte offset of the value.
        offset: usize,
    },

    /// Deprecated BSON binary subtype 2 carries inconsistent outer and inner
    /// lengths.
    #[snafu(display(
        "old BSON binary length mismatch at byte {offset}: outer data length {outer}, inner \
         length {inner}"
    ))]
    OldBinaryLengthMismatch {
        /// The byte offset of the outer length.
        offset: usize,
        /// The data length implied by the outer length.
        outer: usize,
        /// The nested data length.
        inner: usize,
    },

    /// A codec nesting limit was exceeded.
    #[snafu(display("BSON nesting depth {depth} exceeds maximum {max_depth}"))]
    DepthExceeded {
        /// The attempted container depth, counting the root as one.
        depth: usize,
        /// The configured maximum depth.
        max_depth: usize,
    },

    /// A codec byte limit was exceeded.
    #[snafu(display("encoded BSON size {actual} exceeds maximum {max_bytes}"))]
    SizeExceeded {
        /// The input or attempted output size.
        actual: usize,
        /// The configured maximum size.
        max_bytes: usize,
    },
}

/// A BSON binary subtype supported by this codec.
///
/// Standard BSON 1.1 subtypes 0 through 9 and user-defined subtypes 128 through
/// 255 are accepted. Values in the reserved range 10 through 127 are rejected.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BinarySubtype(u8);

impl BinarySubtype {
    /// Compressed BSON column data (subtype 7).
    pub const COMPRESSED_COLUMN: Self = Self(0x07);
    /// Encrypted BSON data (subtype 6).
    pub const ENCRYPTED: Self = Self(0x06);
    /// Executable function data (subtype 1).
    pub const FUNCTION: Self = Self(0x01);
    /// Generic binary data (subtype 0).
    pub const GENERIC: Self = Self(0x00);
    /// MD5 digest data (subtype 5).
    pub const MD5: Self = Self(0x05);
    /// Deprecated binary data with a nested length (subtype 2).
    pub const OLD_BINARY: Self = Self(0x02);
    /// Deprecated UUID data (subtype 3).
    pub const OLD_UUID: Self = Self(0x03);
    /// Sensitive data (subtype 8).
    pub const SENSITIVE: Self = Self(0x08);
    /// UUID data (subtype 4).
    pub const UUID: Self = Self(0x04);
    /// Packed vector data (subtype 9).
    pub const VECTOR: Self = Self(0x09);

    /// Converts a BSON subtype byte into a supported subtype.
    ///
    /// Bytes from 128 through 255 are retained as user-defined subtypes.
    pub fn from_byte(byte: u8) -> Result<Self, CodecError> {
        if byte <= Self::VECTOR.0 || byte >= 0x80 {
            Ok(Self(byte))
        } else {
            Err(CodecError::UnsupportedBinarySubtype { subtype: byte })
        }
    }

    /// Returns the BSON subtype byte.
    #[must_use]
    pub const fn as_byte(self) -> u8 {
        self.0
    }

    /// Returns whether this subtype is in BSON's user-defined range.
    #[must_use]
    pub const fn is_user_defined(self) -> bool {
        self.0 >= 0x80
    }
}

impl fmt::Debug for BinarySubtype {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match *self {
            Self::GENERIC => Some("Generic"),
            Self::FUNCTION => Some("Function"),
            Self::OLD_BINARY => Some("OldBinary"),
            Self::OLD_UUID => Some("OldUuid"),
            Self::UUID => Some("Uuid"),
            Self::MD5 => Some("Md5"),
            Self::ENCRYPTED => Some("Encrypted"),
            Self::COMPRESSED_COLUMN => Some("CompressedColumn"),
            Self::SENSITIVE => Some("Sensitive"),
            Self::VECTOR => Some("Vector"),
            _ => None,
        };
        if let Some(name) = name {
            f.write_str(name)
        } else {
            write!(f, "UserDefined({:#04x})", self.0)
        }
    }
}

/// A BSON binary value.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Binary {
    subtype: BinarySubtype,
    data: Vec<u8>,
}

impl Binary {
    /// Creates a binary value without copying an owned byte vector.
    #[must_use]
    pub fn new(subtype: BinarySubtype, data: impl Into<Vec<u8>>) -> Self {
        Self {
            subtype,
            data: data.into(),
        }
    }

    /// Returns the BSON binary subtype.
    #[must_use]
    pub const fn subtype(&self) -> BinarySubtype {
        self.subtype
    }

    /// Borrows the binary payload.
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        &self.data
    }

    /// Consumes the value and returns its payload.
    #[must_use]
    pub fn into_bytes(self) -> Vec<u8> {
        self.data
    }
}

/// A canonical document whose fields are stored in UTF-8 byte order.
///
/// Insertion order does not affect equality or encoding. Field names must not
/// contain a zero byte because BSON names are cstrings.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Document {
    fields: BTreeMap<String, Value>,
}

impl Document {
    /// Creates an empty document.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            fields: BTreeMap::new(),
        }
    }

    /// Builds a document and rejects invalid or duplicate field names.
    pub fn from_fields(
        fields: impl IntoIterator<Item = (String, Value)>,
    ) -> Result<Self, CodecError> {
        let mut document = Self::new();
        for (name, value) in fields {
            if name.as_bytes().contains(&0) {
                return Err(CodecError::InteriorNul { name });
            }
            match document.fields.entry(name) {
                btree_map::Entry::Vacant(entry) => {
                    entry.insert(value);
                }
                btree_map::Entry::Occupied(entry) => {
                    return Err(CodecError::DuplicateField {
                        name: entry.key().clone(),
                    });
                }
            }
        }
        Ok(document)
    }

    /// Inserts or replaces a field and returns the previous value.
    ///
    /// # Errors
    ///
    /// Returns [`CodecError::InteriorNul`] when the field name contains a zero
    /// byte.
    pub fn insert(
        &mut self,
        name: impl Into<String>,
        value: Value,
    ) -> Result<Option<Value>, CodecError> {
        let name = name.into();
        if name.as_bytes().contains(&0) {
            return Err(CodecError::InteriorNul { name });
        }
        Ok(self.fields.insert(name, value))
    }

    /// Returns a field by its exact name.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&Value> {
        self.fields.get(name)
    }

    /// Returns a mutable field by its exact name.
    #[must_use]
    pub fn get_mut(&mut self, name: &str) -> Option<&mut Value> {
        self.fields.get_mut(name)
    }

    /// Looks up a path through nested documents without cloning values.
    ///
    /// The first segment names a field in this document. Remaining segments
    /// traverse only [`Value::Document`] values. An empty path has no field and
    /// returns `None`.
    ///
    /// ```no_run
    /// use crave::document::{Document, Value};
    ///
    /// let mut address = Document::new();
    /// address.insert("city", Value::String("Oslo".into()))?;
    /// let mut user = Document::new();
    /// user.insert("address", Value::Document(address))?;
    /// assert_eq!(
    ///     user.get_path(&["address", "city"]),
    ///     Some(&Value::String("Oslo".into())),
    /// );
    /// # Ok::<(), crave::document::CodecError>(())
    /// ```
    #[must_use]
    pub fn get_path(&self, path: &[&str]) -> Option<&Value> {
        let (first, rest) = path.split_first()?;
        self.get(first)?.get_path(rest)
    }

    /// Looks up a validated dotted path without cloning or allocating.
    ///
    /// Empty paths and paths with empty segments return `None`. Path syntax is
    /// validated by query and update constructors before this lookup is used.
    #[must_use]
    pub fn get_dotted(&self, path: &str) -> Option<&Value> {
        let mut segments = path.split('.');
        let first = segments.next()?;
        if first.is_empty() {
            return None;
        }
        let mut value = self.get(first)?;
        for segment in segments {
            if segment.is_empty() {
                return None;
            }
            let Value::Document(document) = value else {
                return None;
            };
            value = document.get(segment)?;
        }
        Some(value)
    }

    /// Removes and returns a field by its exact name.
    pub fn remove(&mut self, name: &str) -> Option<Value> {
        self.fields.remove(name)
    }

    /// Returns fields in canonical UTF-8 byte order.
    pub fn iter(&self) -> btree_map::Iter<'_, String, Value> {
        self.fields.iter()
    }

    /// Returns the number of fields.
    #[must_use]
    pub fn len(&self) -> usize {
        self.fields.len()
    }

    /// Returns whether the document has no fields.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.fields.is_empty()
    }

    /// Encodes the version byte followed by canonical BSON using default
    /// limits.
    ///
    /// Use [`Self::to_bson`] when a raw BSON 1.1 document without Crave's
    /// version byte is required.
    ///
    /// ```no_run
    /// use crave::document::{Document, Value};
    ///
    /// let mut document = Document::new();
    /// document.insert("name", Value::String("Ada".into()))?;
    /// document.insert("active", Value::Bool(true))?;
    /// let bytes = document.encode()?;
    /// assert_eq!(Document::decode(&bytes)?, document);
    /// # Ok::<(), crave::document::CodecError>(())
    /// ```
    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        self.encode_with_limits(CodecLimits::default())
    }

    /// Encodes the version byte followed by canonical BSON using explicit
    /// limits.
    pub fn encode_with_limits(&self, limits: CodecLimits) -> Result<Vec<u8>, CodecError> {
        let mut encoder = Encoder::new(limits);
        encoder.byte(CODEC_VERSION)?;
        encoder.document(self, 1)?;
        Ok(encoder.finish())
    }

    /// Decodes one versioned canonical BSON document using default limits.
    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        Self::decode_with_limits(bytes, CodecLimits::default())
    }

    /// Decodes one versioned canonical BSON document using explicit limits.
    ///
    /// Decoding requires the input to contain exactly one document. Accepted
    /// noncanonical field order and NaN payloads are normalized in memory, so a
    /// subsequent encode is canonical.
    pub fn decode_with_limits(bytes: &[u8], limits: CodecLimits) -> Result<Self, CodecError> {
        check_input_size(bytes, limits)?;
        let Some((&version, _)) = bytes.split_first() else {
            return Err(CodecError::Truncated {
                offset: 0,
                needed: 1,
                remaining: 0,
            });
        };
        if version != CODEC_VERSION {
            return Err(CodecError::UnsupportedVersion { version });
        }
        decode_root(bytes, 1, limits)
    }

    /// Encodes this document as raw canonical BSON 1.1 using default limits.
    pub fn to_bson(&self) -> Result<Vec<u8>, CodecError> {
        self.to_bson_with_limits(CodecLimits::default())
    }

    /// Encodes this document as raw canonical BSON 1.1 using explicit limits.
    pub fn to_bson_with_limits(&self, limits: CodecLimits) -> Result<Vec<u8>, CodecError> {
        let mut encoder = Encoder::new(limits);
        encoder.document(self, 1)?;
        Ok(encoder.finish())
    }

    /// Decodes exactly one raw BSON 1.1 document using default limits.
    pub fn from_bson(bytes: &[u8]) -> Result<Self, CodecError> {
        Self::from_bson_with_limits(bytes, CodecLimits::default())
    }

    /// Decodes exactly one raw BSON 1.1 document using explicit limits.
    pub fn from_bson_with_limits(bytes: &[u8], limits: CodecLimits) -> Result<Self, CodecError> {
        check_input_size(bytes, limits)?;
        decode_root(bytes, 0, limits)
    }
}

impl<'a> IntoIterator for &'a Document {
    type IntoIter = btree_map::Iter<'a, String, Value>;
    type Item = (&'a String, &'a Value);

    fn into_iter(self) -> Self::IntoIter {
        self.fields.iter()
    }
}

impl IntoIterator for Document {
    type IntoIter = btree_map::IntoIter<String, Value>;
    type Item = (String, Value);

    fn into_iter(self) -> Self::IntoIter {
        self.fields.into_iter()
    }
}

/// A value in Crave's supported canonical BSON subset.
///
/// The total order is null, numbers, strings, documents, arrays, binary values,
/// booleans, then datetimes. Integers and doubles compare by exact mathematical
/// value; equal cross-type numbers use `Int` before `Double` as a stable type
/// tie-break. Every NaN payload compares equal and before all other numbers.
/// Strings and document field names use UTF-8 byte collation. Missing fields
/// are query state and intentionally have no variant here.
#[derive(Clone, Debug)]
pub enum Value {
    /// BSON null.
    Null,
    /// A boolean.
    Bool(bool),
    /// A signed 64-bit integer.
    Int(i64),
    /// An IEEE-754 binary64 value. All NaNs encode with one quiet-NaN bit
    /// pattern.
    Double(f64),
    /// A UTF-8 string.
    String(String),
    /// Binary data and its BSON subtype.
    Binary(Binary),
    /// A UTC instant represented as milliseconds since the Unix epoch.
    DateTime(i64),
    /// An ordered sequence of values.
    Array(Vec<Value>),
    /// A nested canonical document.
    Document(Document),
}

impl Value {
    /// Looks up a path through nested documents without cloning.
    ///
    /// An empty path returns this value. A nonempty path requires the current
    /// value to be a document at each step.
    #[must_use]
    pub fn get_path(&self, path: &[&str]) -> Option<&Value> {
        let Some((first, rest)) = path.split_first() else {
            return Some(self);
        };
        let Self::Document(document) = self else {
            return None;
        };
        document.get(first)?.get_path(rest)
    }

    fn rank(&self) -> u8 {
        match self {
            Self::Null => 0,
            Self::Int(_) | Self::Double(_) => 1,
            Self::String(_) => 2,
            Self::Document(_) => 3,
            Self::Array(_) => 4,
            Self::Binary(_) => 5,
            Self::Bool(_) => 6,
            Self::DateTime(_) => 7,
        }
    }
}

impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Value {}

impl PartialOrd for Value {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Value {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Int(left), Self::Int(right)) => left.cmp(right),
            (Self::Double(left), Self::Double(right)) => cmp_float(*left, *right),
            (Self::Int(left), Self::Double(right)) => {
                cmp_int_float(*left, *right).then(Ordering::Less)
            }
            (Self::Double(left), Self::Int(right)) => cmp_int_float(*right, *left)
                .reverse()
                .then(Ordering::Greater),
            _ => self
                .rank()
                .cmp(&other.rank())
                .then_with(|| match (self, other) {
                    (Self::Null, Self::Null) => Ordering::Equal,
                    (Self::Bool(left), Self::Bool(right)) => left.cmp(right),
                    (Self::String(left), Self::String(right)) => {
                        left.as_bytes().cmp(right.as_bytes())
                    }
                    (Self::Binary(left), Self::Binary(right)) => left.cmp(right),
                    (Self::DateTime(left), Self::DateTime(right)) => left.cmp(right),
                    (Self::Array(left), Self::Array(right)) => left.cmp(right),
                    (Self::Document(left), Self::Document(right)) => left.cmp(right),
                    _ => Ordering::Equal,
                }),
        }
    }
}

impl Hash for Value {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Self::Null => 0_u8.hash(state),
            Self::Bool(value) => {
                1_u8.hash(state);
                value.hash(state);
            }
            Self::Int(value) => {
                2_u8.hash(state);
                value.hash(state);
            }
            Self::Double(value) => {
                3_u8.hash(state);
                canonical_float_bits(*value).hash(state);
            }
            Self::String(value) => {
                4_u8.hash(state);
                value.hash(state);
            }
            Self::Binary(value) => {
                5_u8.hash(state);
                value.hash(state);
            }
            Self::DateTime(value) => {
                6_u8.hash(state);
                value.hash(state);
            }
            Self::Array(value) => {
                7_u8.hash(state);
                value.hash(state);
            }
            Self::Document(value) => {
                8_u8.hash(state);
                value.hash(state);
            }
        }
    }
}

fn canonical_float_bits(value: f64) -> u64 {
    if value.is_nan() {
        CANONICAL_NAN_BITS
    } else {
        value.to_bits()
    }
}

fn cmp_float(left: f64, right: f64) -> Ordering {
    match (left.is_nan(), right.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Less,
        (false, true) => Ordering::Greater,
        (false, false) => left.total_cmp(&right),
    }
}

fn cmp_int_float(integer: i64, float: f64) -> Ordering {
    if float.is_nan() {
        return Ordering::Greater;
    }
    if integer < 0 {
        if !float.is_sign_negative() || float == 0.0 {
            return Ordering::Less;
        }
        return cmp_u64_positive_float(integer.unsigned_abs(), -float).reverse();
    }
    if float.is_sign_negative() && float != 0.0 {
        return Ordering::Greater;
    }
    cmp_u64_positive_float(integer.unsigned_abs(), float)
}

fn cmp_u64_positive_float(integer: u64, float: f64) -> Ordering {
    if float == 0.0 {
        return integer.cmp(&0);
    }

    let bits = float.to_bits();
    let exponent_bits = (bits >> 52) & 0x7ff;
    let Ok(exponent_bits) = i64::try_from(exponent_bits) else {
        return Ordering::Less;
    };
    if exponent_bits == 0 {
        return if integer == 0 {
            Ordering::Less
        } else {
            Ordering::Greater
        };
    }

    let exponent = exponent_bits - 1023;
    if exponent < 0 {
        return if integer == 0 {
            Ordering::Less
        } else {
            Ordering::Greater
        };
    }
    if exponent > 63 {
        return Ordering::Less;
    }

    let significand = (1_u64 << 52) | (bits & ((1_u64 << 52) - 1));
    if exponent >= 52 {
        let Ok(shift) = u32::try_from(exponent - 52) else {
            return Ordering::Less;
        };
        let Some(float_integer) = significand.checked_shl(shift) else {
            return Ordering::Less;
        };
        return integer.cmp(&float_integer);
    }

    let Ok(shift) = u32::try_from(52 - exponent) else {
        return Ordering::Greater;
    };
    let integral = significand >> shift;
    match integer.cmp(&integral) {
        Ordering::Equal => {
            let fractional_mask = (1_u64 << shift) - 1;
            if significand & fractional_mask == 0 {
                Ordering::Equal
            } else {
                Ordering::Less
            }
        }
        ordering => ordering,
    }
}

struct Encoder {
    bytes: Vec<u8>,
    limits: CodecLimits,
}

impl Encoder {
    fn new(limits: CodecLimits) -> Self {
        Self {
            bytes: Vec::new(),
            limits,
        }
    }

    fn finish(self) -> Vec<u8> {
        self.bytes
    }

    fn check_depth(&self, depth: usize) -> Result<(), CodecError> {
        if depth > self.limits.max_depth {
            Err(CodecError::DepthExceeded {
                depth,
                max_depth: self.limits.max_depth,
            })
        } else {
            Ok(())
        }
    }

    fn reserve(&self, additional: usize) -> Result<(), CodecError> {
        let actual = self
            .bytes
            .len()
            .checked_add(additional)
            .ok_or(CodecError::SizeExceeded {
                actual: usize::MAX,
                max_bytes: self.limits.max_bytes,
            })?;
        if actual > self.limits.max_bytes {
            Err(CodecError::SizeExceeded {
                actual,
                max_bytes: self.limits.max_bytes,
            })
        } else {
            Ok(())
        }
    }

    fn byte(&mut self, byte: u8) -> Result<(), CodecError> {
        self.reserve(1)?;
        self.bytes.push(byte);
        Ok(())
    }

    fn bytes(&mut self, bytes: &[u8]) -> Result<(), CodecError> {
        self.reserve(bytes.len())?;
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }

    fn i32(&mut self, value: i32) -> Result<(), CodecError> {
        self.bytes(&value.to_le_bytes())
    }

    fn i64(&mut self, value: i64) -> Result<(), CodecError> {
        self.bytes(&value.to_le_bytes())
    }

    fn cstring(&mut self, name: &str) -> Result<(), CodecError> {
        if name.as_bytes().contains(&0) {
            return Err(CodecError::InteriorNul {
                name: name.to_owned(),
            });
        }
        self.bytes(name.as_bytes())?;
        self.byte(0)
    }

    fn document(&mut self, document: &Document, depth: usize) -> Result<(), CodecError> {
        self.check_depth(depth)?;
        let start = self.bytes.len();
        self.bytes(&[0; 4])?;
        for (name, value) in document {
            self.byte(value_tag(value))?;
            self.cstring(name)?;
            self.value(value, depth)?;
        }
        self.byte(0)?;
        self.patch_container_length(start, "document")
    }

    fn array(&mut self, values: &[Value], depth: usize) -> Result<(), CodecError> {
        self.check_depth(depth)?;
        let start = self.bytes.len();
        self.bytes(&[0; 4])?;
        for (index, value) in values.iter().enumerate() {
            self.byte(value_tag(value))?;
            self.array_index(index)?;
            self.value(value, depth)?;
        }
        self.byte(0)?;
        self.patch_container_length(start, "array")
    }

    fn patch_container_length(
        &mut self,
        start: usize,
        kind: &'static str,
    ) -> Result<(), CodecError> {
        let length = self.bytes.len() - start;
        let length =
            i32::try_from(length).map_err(|_| CodecError::LengthOverflow { kind, length })?;
        self.bytes[start..start + 4].copy_from_slice(&length.to_le_bytes());
        Ok(())
    }

    fn array_index(&mut self, index: usize) -> Result<(), CodecError> {
        let mut storage = [0_u8; 40];
        let digits = decimal_bytes(index, &mut storage);
        self.bytes(digits)?;
        self.byte(0)
    }

    fn value(&mut self, value: &Value, parent_depth: usize) -> Result<(), CodecError> {
        match value {
            Value::Null => Ok(()),
            Value::Bool(value) => self.byte(u8::from(*value)),
            Value::Int(value) | Value::DateTime(value) => self.i64(*value),
            Value::Double(value) => self.bytes(&canonical_float_bits(*value).to_le_bytes()),
            Value::String(value) => {
                let length = value
                    .len()
                    .checked_add(1)
                    .ok_or(CodecError::LengthOverflow {
                        kind: "string",
                        length: usize::MAX,
                    })?;
                let bson_length =
                    i32::try_from(length).map_err(|_| CodecError::LengthOverflow {
                        kind: "string",
                        length,
                    })?;
                self.i32(bson_length)?;
                self.bytes(value.as_bytes())?;
                self.byte(0)
            }
            Value::Binary(value) => self.binary(value),
            Value::Array(value) => self.array(value, parent_depth + 1),
            Value::Document(value) => self.document(value, parent_depth + 1),
        }
    }

    fn binary(&mut self, binary: &Binary) -> Result<(), CodecError> {
        let old_overhead = usize::from(binary.subtype == BinarySubtype::OLD_BINARY) * 4;
        let length =
            binary
                .data
                .len()
                .checked_add(old_overhead)
                .ok_or(CodecError::LengthOverflow {
                    kind: "binary",
                    length: usize::MAX,
                })?;
        let bson_length = i32::try_from(length).map_err(|_| CodecError::LengthOverflow {
            kind: "binary",
            length,
        })?;
        self.i32(bson_length)?;
        self.byte(binary.subtype.as_byte())?;
        if binary.subtype == BinarySubtype::OLD_BINARY {
            let data_length =
                i32::try_from(binary.data.len()).map_err(|_| CodecError::LengthOverflow {
                    kind: "old binary",
                    length: binary.data.len(),
                })?;
            self.i32(data_length)?;
        }
        self.bytes(&binary.data)
    }
}

fn value_tag(value: &Value) -> u8 {
    match value {
        Value::Double(_) => TAG_DOUBLE,
        Value::String(_) => TAG_STRING,
        Value::Document(_) => TAG_DOCUMENT,
        Value::Array(_) => TAG_ARRAY,
        Value::Binary(_) => TAG_BINARY,
        Value::Bool(_) => TAG_BOOL,
        Value::DateTime(_) => TAG_DATETIME,
        Value::Null => TAG_NULL,
        Value::Int(_) => TAG_INT64,
    }
}

fn decimal_bytes(mut value: usize, storage: &mut [u8; 40]) -> &[u8] {
    let mut start = storage.len();
    loop {
        start -= 1;
        storage[start] = b"0123456789"[value % 10];
        value /= 10;
        if value == 0 {
            return &storage[start..];
        }
    }
}

fn check_input_size(bytes: &[u8], limits: CodecLimits) -> Result<(), CodecError> {
    if bytes.len() > limits.max_bytes {
        Err(CodecError::SizeExceeded {
            actual: bytes.len(),
            max_bytes: limits.max_bytes,
        })
    } else {
        Ok(())
    }
}

fn decode_root(bytes: &[u8], offset: usize, limits: CodecLimits) -> Result<Document, CodecError> {
    let mut decoder = Decoder {
        bytes,
        offset,
        limits,
    };
    let document = decoder.document(1, bytes.len())?;
    if decoder.offset != bytes.len() {
        return Err(CodecError::TrailingBytes {
            remaining: bytes.len() - decoder.offset,
        });
    }
    Ok(document)
}

struct Decoder<'a> {
    bytes: &'a [u8],
    offset: usize,
    limits: CodecLimits,
}

impl<'a> Decoder<'a> {
    fn check_depth(&self, depth: usize) -> Result<(), CodecError> {
        if depth > self.limits.max_depth {
            Err(CodecError::DepthExceeded {
                depth,
                max_depth: self.limits.max_depth,
            })
        } else {
            Ok(())
        }
    }

    fn exact(&mut self, length: usize, limit: usize) -> Result<&'a [u8], CodecError> {
        let remaining = limit.saturating_sub(self.offset);
        let end = self
            .offset
            .checked_add(length)
            .filter(|end| *end <= limit)
            .ok_or(CodecError::Truncated {
                offset: self.offset,
                needed: length,
                remaining,
            })?;
        let bytes = &self.bytes[self.offset..end];
        self.offset = end;
        Ok(bytes)
    }

    fn byte(&mut self, limit: usize) -> Result<u8, CodecError> {
        Ok(self.exact(1, limit)?[0])
    }

    fn i32(&mut self, limit: usize) -> Result<i32, CodecError> {
        let bytes = self.exact(4, limit)?;
        Ok(i32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    fn i64(&mut self, limit: usize) -> Result<i64, CodecError> {
        let bytes = self.exact(8, limit)?;
        Ok(i64::from_le_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]))
    }

    fn cstring(&mut self, limit: usize) -> Result<&'a str, CodecError> {
        let start = self.offset;
        let remaining = &self.bytes[start..limit];
        let Some(relative_end) = remaining.iter().position(|byte| *byte == 0) else {
            return Err(CodecError::MissingTerminator {
                kind: "field name",
                offset: limit,
            });
        };
        let end = start + relative_end;
        self.offset = end + 1;
        std::str::from_utf8(&self.bytes[start..end]).map_err(|_| CodecError::InvalidUtf8 {
            kind: "field name",
            offset: start,
        })
    }

    fn container_end(
        &mut self,
        kind: &'static str,
        parent_limit: usize,
    ) -> Result<usize, CodecError> {
        let start = self.offset;
        let signed_length = self.i32(parent_limit)?;
        if signed_length < 5 {
            return Err(CodecError::InvalidLength {
                kind,
                offset: start,
                length: i64::from(signed_length),
            });
        }
        let Ok(length) = usize::try_from(signed_length) else {
            return Err(CodecError::InvalidLength {
                kind,
                offset: start,
                length: i64::from(signed_length),
            });
        };
        let remaining = parent_limit.saturating_sub(start);
        let end = start
            .checked_add(length)
            .filter(|end| *end <= parent_limit)
            .ok_or(CodecError::Truncated {
                offset: start,
                needed: length,
                remaining,
            })?;
        if self.bytes[end - 1] != 0 {
            return Err(CodecError::MissingTerminator {
                kind,
                offset: end - 1,
            });
        }
        Ok(end)
    }

    fn document(&mut self, depth: usize, parent_limit: usize) -> Result<Document, CodecError> {
        self.check_depth(depth)?;
        let end = self.container_end("document", parent_limit)?;
        let content_end = end - 1;
        let mut fields = BTreeMap::new();
        while self.offset < content_end {
            let tag_offset = self.offset;
            let tag = self.byte(content_end)?;
            if tag == 0 {
                return Err(CodecError::UnexpectedTerminator { offset: tag_offset });
            }
            let name = self.cstring(content_end)?;
            if fields.contains_key(name) {
                return Err(CodecError::DuplicateField {
                    name: name.to_owned(),
                });
            }
            let value = self.value(tag, tag_offset, depth, content_end)?;
            fields.insert(name.to_owned(), value);
        }
        self.offset = end;
        Ok(Document { fields })
    }

    fn array(&mut self, depth: usize, parent_limit: usize) -> Result<Vec<Value>, CodecError> {
        self.check_depth(depth)?;
        let end = self.container_end("array", parent_limit)?;
        let content_end = end - 1;
        let mut values = Vec::new();
        while self.offset < content_end {
            let tag_offset = self.offset;
            let tag = self.byte(content_end)?;
            if tag == 0 {
                return Err(CodecError::UnexpectedTerminator { offset: tag_offset });
            }
            let name = self.cstring(content_end)?;
            let mut storage = [0_u8; 40];
            if name.as_bytes() != decimal_bytes(values.len(), &mut storage) {
                return Err(CodecError::InvalidArrayIndex {
                    expected: values.len(),
                    found: name.to_owned(),
                });
            }
            values.push(self.value(tag, tag_offset, depth, content_end)?);
        }
        self.offset = end;
        Ok(values)
    }

    fn value(
        &mut self,
        tag: u8,
        tag_offset: usize,
        parent_depth: usize,
        limit: usize,
    ) -> Result<Value, CodecError> {
        match tag {
            TAG_DOUBLE => {
                let bytes = self.exact(8, limit)?;
                let value = f64::from_bits(u64::from_le_bytes([
                    bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
                ]));
                Ok(Value::Double(f64::from_bits(canonical_float_bits(value))))
            }
            TAG_STRING => self.string(limit).map(Value::String),
            TAG_DOCUMENT => self.document(parent_depth + 1, limit).map(Value::Document),
            TAG_ARRAY => self.array(parent_depth + 1, limit).map(Value::Array),
            TAG_BINARY => self.binary(limit).map(Value::Binary),
            TAG_BOOL => {
                let offset = self.offset;
                match self.byte(limit)? {
                    0 => Ok(Value::Bool(false)),
                    1 => Ok(Value::Bool(true)),
                    value => Err(CodecError::InvalidBoolean { value, offset }),
                }
            }
            TAG_DATETIME => self.i64(limit).map(Value::DateTime),
            TAG_NULL => Ok(Value::Null),
            TAG_INT64 => self.i64(limit).map(Value::Int),
            tag => Err(CodecError::UnsupportedType {
                tag,
                offset: tag_offset,
            }),
        }
    }

    fn string(&mut self, limit: usize) -> Result<String, CodecError> {
        let length_offset = self.offset;
        let signed_length = self.i32(limit)?;
        if signed_length < 1 {
            return Err(CodecError::InvalidLength {
                kind: "string",
                offset: length_offset,
                length: i64::from(signed_length),
            });
        }
        let Ok(length) = usize::try_from(signed_length) else {
            return Err(CodecError::InvalidLength {
                kind: "string",
                offset: length_offset,
                length: i64::from(signed_length),
            });
        };
        let start = self.offset;
        let bytes = self.exact(length, limit)?;
        if bytes[length - 1] != 0 {
            return Err(CodecError::MissingTerminator {
                kind: "string",
                offset: start + length - 1,
            });
        }
        let value =
            std::str::from_utf8(&bytes[..length - 1]).map_err(|_| CodecError::InvalidUtf8 {
                kind: "string",
                offset: start,
            })?;
        Ok(value.to_owned())
    }

    fn binary(&mut self, limit: usize) -> Result<Binary, CodecError> {
        let length_offset = self.offset;
        let signed_length = self.i32(limit)?;
        if signed_length < 0 {
            return Err(CodecError::InvalidLength {
                kind: "binary",
                offset: length_offset,
                length: i64::from(signed_length),
            });
        }
        let Ok(length) = usize::try_from(signed_length) else {
            return Err(CodecError::InvalidLength {
                kind: "binary",
                offset: length_offset,
                length: i64::from(signed_length),
            });
        };
        let subtype = BinarySubtype::from_byte(self.byte(limit)?)?;
        if subtype == BinarySubtype::OLD_BINARY {
            if length < 4 {
                return Err(CodecError::InvalidLength {
                    kind: "old binary",
                    offset: length_offset,
                    length: i64::from(signed_length),
                });
            }
            let inner_signed = self.i32(limit)?;
            if inner_signed < 0 {
                return Err(CodecError::InvalidLength {
                    kind: "old binary inner",
                    offset: self.offset - 4,
                    length: i64::from(inner_signed),
                });
            }
            let Ok(inner) = usize::try_from(inner_signed) else {
                return Err(CodecError::InvalidLength {
                    kind: "old binary inner",
                    offset: self.offset - 4,
                    length: i64::from(inner_signed),
                });
            };
            let outer = length - 4;
            if inner != outer {
                return Err(CodecError::OldBinaryLengthMismatch {
                    offset: length_offset,
                    outer,
                    inner,
                });
            }
            return Ok(Binary::new(subtype, self.exact(inner, limit)?.to_vec()));
        }
        Ok(Binary::new(subtype, self.exact(length, limit)?.to_vec()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn document(fields: Vec<(&str, Value)>) -> Document {
        Document::from_fields(
            fields
                .into_iter()
                .map(|(name, value)| (name.to_owned(), value)),
        )
        .unwrap()
    }

    #[test]
    fn raw_bson_matches_little_endian_fixture() {
        let value = document(vec![
            ("b", Value::String("x".to_owned())),
            ("a", Value::Int(42)),
        ]);
        let expected = vec![
            25, 0, 0, 0, TAG_INT64, b'a', 0, 42, 0, 0, 0, 0, 0, 0, 0, TAG_STRING, b'b', 0, 2, 0, 0,
            0, b'x', 0, 0,
        ];
        assert_eq!(value.to_bson().unwrap(), expected);
        assert_eq!(Document::from_bson(&expected).unwrap(), value);
    }

    #[test]
    fn versioned_round_trip_covers_every_supported_value() {
        let nested = document(vec![("answer", Value::Int(42))]);
        let value = document(vec![
            ("null", Value::Null),
            ("bool", Value::Bool(true)),
            ("int", Value::Int(i64::MIN)),
            ("double", Value::Double(f64::NEG_INFINITY)),
            ("nan", Value::Double(f64::NAN)),
            ("string", Value::String("snowman: ☃\0allowed".to_owned())),
            (
                "binary",
                Value::Binary(Binary::new(BinarySubtype::UUID, [7_u8; 16])),
            ),
            ("date", Value::DateTime(-1_234_567)),
            ("array", Value::Array(vec![Value::Null, Value::Int(3)])),
            ("document", Value::Document(nested)),
        ]);
        let encoded = value.encode().unwrap();
        assert_eq!(encoded[0], CODEC_VERSION);
        let decoded = Document::decode(&encoded).unwrap();
        assert_eq!(decoded, value);
        assert_eq!(decoded.encode().unwrap(), encoded);
    }

    #[test]
    fn canonicalizes_field_order_and_nan_payloads() {
        let first_nan = f64::from_bits(0x7ff0_0000_0000_0001);
        let second_nan = f64::from_bits(0xfff8_dead_beef_0001);
        let first = document(vec![("z", Value::Double(first_nan)), ("a", Value::Int(1))]);
        let second = document(vec![("a", Value::Int(1)), ("z", Value::Double(second_nan))]);
        assert_eq!(first, second);
        assert_eq!(first.encode().unwrap(), second.encode().unwrap());
        let encoded = first.to_bson().unwrap();
        assert_eq!(
            &encoded[encoded.len() - 9..encoded.len() - 1],
            &CANONICAL_NAN_BITS.to_le_bytes(),
        );
    }

    #[test]
    fn decoding_noncanonical_nan_reencodes_quiet_nan() {
        let payload = 0x7ff0_0000_0000_0001_u64;
        let mut encoded = vec![16, 0, 0, 0, TAG_DOUBLE, b'n', 0];
        encoded.extend_from_slice(&payload.to_le_bytes());
        encoded.push(0);

        let decoded = Document::from_bson(&encoded).unwrap();
        let canonical = decoded.to_bson().unwrap();
        assert_eq!(&canonical[7..15], &CANONICAL_NAN_BITS.to_le_bytes());
        assert_eq!(Document::from_bson(&canonical).unwrap(), decoded);
    }

    #[test]
    fn noncanonical_input_reencodes_canonically() {
        let unsorted = vec![
            25, 0, 0, 0, TAG_STRING, b'b', 0, 2, 0, 0, 0, b'x', 0, TAG_INT64, b'a', 0, 42, 0, 0, 0,
            0, 0, 0, 0, 0,
        ];
        let decoded = Document::from_bson(&unsorted).unwrap();
        assert_ne!(decoded.to_bson().unwrap(), unsorted);
        assert_eq!(
            decoded.to_bson().unwrap(),
            document(vec![
                ("a", Value::Int(42)),
                ("b", Value::String("x".to_owned())),
            ])
            .to_bson()
            .unwrap(),
        );
    }

    #[test]
    fn rejects_truncated_and_trailing_input() {
        let encoded = Document::new().to_bson().unwrap();
        for end in 0..encoded.len() {
            assert!(matches!(
                Document::from_bson(&encoded[..end]),
                Err(CodecError::Truncated { .. }) | Err(CodecError::InvalidLength { .. })
            ));
        }
        let mut trailing = encoded;
        trailing.push(0);
        assert!(matches!(
            Document::from_bson(&trailing),
            Err(CodecError::TrailingBytes { remaining: 1 })
        ));
    }

    #[test]
    fn rejects_duplicate_field_names() {
        let duplicate = [11, 0, 0, 0, TAG_NULL, b'x', 0, TAG_NULL, b'x', 0, 0];
        assert!(matches!(
            Document::from_bson(&duplicate),
            Err(CodecError::DuplicateField { name }) if name == "x"
        ));
        assert!(matches!(
            Document::from_fields(vec![
                ("x".to_owned(), Value::Null),
                ("x".to_owned(), Value::Bool(false)),
            ]),
            Err(CodecError::DuplicateField { .. })
        ));
    }

    #[test]
    fn rejects_malformed_lengths_terminators_and_types() {
        assert!(matches!(
            Document::from_bson(&[4, 0, 0, 0]),
            Err(CodecError::InvalidLength {
                kind: "document",
                ..
            })
        ));
        assert!(matches!(
            Document::from_bson(&[5, 0, 0, 0, 1]),
            Err(CodecError::MissingTerminator {
                kind: "document",
                ..
            })
        ));
        let unterminated_string = [14, 0, 0, 0, TAG_STRING, b'x', 0, 2, 0, 0, 0, b'a', b'b', 0];
        assert!(matches!(
            Document::from_bson(&unterminated_string),
            Err(CodecError::MissingTerminator { kind: "string", .. })
        ));
        let invalid_string = [14, 0, 0, 0, TAG_STRING, b'x', 0, 2, 0, 0, 0, 0xff, 0, 0];
        assert!(matches!(
            Document::from_bson(&invalid_string),
            Err(CodecError::InvalidUtf8 { kind: "string", .. })
        ));
        let invalid_name = [8, 0, 0, 0, TAG_NULL, 0xff, 0, 0];
        assert!(matches!(
            Document::from_bson(&invalid_name),
            Err(CodecError::InvalidUtf8 {
                kind: "field name",
                ..
            })
        ));
        let unsupported = [8, 0, 0, 0, 0x07, b'x', 0, 0];
        assert!(matches!(
            Document::from_bson(&unsupported),
            Err(CodecError::UnsupportedType { tag: 0x07, .. })
        ));
        assert!(matches!(
            BinarySubtype::from_byte(0x40),
            Err(CodecError::UnsupportedBinarySubtype { subtype: 0x40 })
        ));
    }

    #[test]
    fn rejects_invalid_boolean_array_index_and_old_binary_length() {
        let boolean = [9, 0, 0, 0, TAG_BOOL, b'x', 0, 2, 0];
        assert!(matches!(
            Document::from_bson(&boolean),
            Err(CodecError::InvalidBoolean { value: 2, .. })
        ));

        let bad_array = [
            24, 0, 0, 0, TAG_ARRAY, b'a', 0, 16, 0, 0, 0, TAG_INT64, b'1', 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0,
        ];
        assert!(matches!(
            Document::from_bson(&bad_array),
            Err(CodecError::InvalidArrayIndex { expected: 0, .. })
        ));

        let bad_old_binary = [
            20, 0, 0, 0, TAG_BINARY, b'x', 0, 8, 0, 0, 0, 2, 3, 0, 0, 0, 1, 2, 3, 0,
        ];
        assert!(matches!(
            Document::from_bson(&bad_old_binary),
            Err(CodecError::OldBinaryLengthMismatch { .. })
        ));
    }

    #[test]
    fn enforces_depth_and_size_on_encode_and_decode() {
        let nested = document(vec![(
            "outer",
            Value::Document(document(vec![("inner", Value::Null)])),
        )]);
        let depth_limit = CodecLimits::new(1, 1024);
        assert!(matches!(
            nested.to_bson_with_limits(depth_limit),
            Err(CodecError::DepthExceeded { depth: 2, .. })
        ));
        let encoded = nested.to_bson().unwrap();
        assert!(matches!(
            Document::from_bson_with_limits(&encoded, depth_limit),
            Err(CodecError::DepthExceeded { depth: 2, .. })
        ));

        let size_limit = CodecLimits::new(10, 4);
        assert!(matches!(
            Document::new().to_bson_with_limits(size_limit),
            Err(CodecError::SizeExceeded { .. })
        ));
        assert!(matches!(
            Document::from_bson_with_limits(&[5, 0, 0, 0, 0], size_limit),
            Err(CodecError::SizeExceeded { actual: 5, .. })
        ));
    }

    #[test]
    fn numeric_order_is_exact_across_types() {
        assert!(Value::Double(f64::NAN) < Value::Int(i64::MIN));
        assert!(Value::Double(f64::NEG_INFINITY) < Value::Int(i64::MIN));
        assert!(Value::Int(i64::MAX) < Value::Double(f64::INFINITY));
        assert!(Value::Int(9_007_199_254_740_993) > Value::Double(9_007_199_254_740_992.0));
        assert!(Value::Int(-9_007_199_254_740_993) < Value::Double(-9_007_199_254_740_992.0));
        assert!(Value::Int(1) < Value::Double(1.0));
        assert!(Value::Int(1) > Value::Double(0.999_999_999_999));
        assert!(Value::Int(1) < Value::Double(1.000_000_000_001));
        assert_eq!(
            Value::Double(f64::from_bits(0x7ff0_0000_0000_0001)),
            Value::Double(f64::from_bits(0xfff8_0000_0000_0001)),
        );
    }

    #[test]
    fn null_array_and_document_order_is_total() {
        assert!(Value::Null < Value::Int(0));
        assert!(Value::String(String::new()) < Value::Document(Document::new()));
        assert!(Value::Document(Document::new()) < Value::Array(Vec::new()));
        assert!(Value::Array(vec![Value::Int(1)]) < Value::Array(vec![Value::Int(2)]));
        assert!(Value::Binary(Binary::new(BinarySubtype::GENERIC, [])) < Value::Bool(false));
        assert!(Value::Bool(true) < Value::DateTime(i64::MIN));
    }

    #[test]
    fn nested_path_lookup_borrows_values() {
        let value = document(vec![(
            "profile",
            Value::Document(document(vec![("name", Value::String("Lin".to_owned()))])),
        )]);
        let found = value.get_path(&["profile", "name"]);
        assert_eq!(found, Some(&Value::String("Lin".to_owned())));
        assert_eq!(value.get_path(&["profile", "missing"]), None);
        assert_eq!(value.get_path(&[]), None);
        assert_eq!(
            value.get_dotted("profile.name"),
            Some(&Value::String("Lin".to_owned())),
        );
        assert_eq!(value.get_dotted("profile.missing"), None);
        assert_eq!(value.get_dotted(""), None);
        assert_eq!(value.get_dotted("profile..name"), None);
    }

    #[test]
    fn rejects_unknown_storage_version() {
        let bytes = [CODEC_VERSION + 1, 5, 0, 0, 0, 0];
        assert!(matches!(
            Document::decode(&bytes),
            Err(CodecError::UnsupportedVersion { version: 2 })
        ));
    }

    #[test]
    fn binary_subtypes_round_trip_including_old_and_user_defined() {
        let user = BinarySubtype::from_byte(0x80).unwrap();
        for subtype in [BinarySubtype::GENERIC, BinarySubtype::OLD_BINARY, user] {
            let value = document(vec![(
                "data",
                Value::Binary(Binary::new(subtype, [1, 2, 3])),
            )]);
            let encoded = value.to_bson().unwrap();
            assert_eq!(Document::from_bson(&encoded).unwrap(), value);
        }
    }
}
