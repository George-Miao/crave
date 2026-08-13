//! Versioned memcomparable secondary-index tuples.
//!
//! Each value starts with its [`Value`] total-order rank and uses a
//! self-delimiting payload. Numeric payloads use a shared exact binary
//! magnitude for integers and doubles, so cross-type byte order is the same as
//! numeric value order. Strings use UTF-8 bytes, documents use their canonical
//! field order, and arrays use element order. A descending field complements
//! every byte of its complete value encoding; complete value encodings are
//! never prefixes of one another, so complementation reverses their order.
//! Tuple values are then concatenated. Consequently, a compound prefix is also
//! a byte prefix and can be used directly to form an index range.

use std::collections::BTreeSet;

use super::{
    Binary, BinarySubtype, Document, Error, IndexDefinition, IndexField, Result, SortDirection,
    Value, key::MAX_KEY_COMPONENT_BYTES,
};

/// The tuple format emitted by this codec.
pub(crate) const INDEX_CODEC_VERSION: u8 = 1;
/// The largest encoded tuple accepted by the logical-key codec.
pub(crate) const MAX_INDEX_TUPLE_BYTES: usize = MAX_KEY_COMPONENT_BYTES;
/// The largest number of distinct tuples generated for one document.
pub(crate) const MAX_INDEX_TUPLES_PER_DOCUMENT: usize = 1024;

const MAX_VALUE_DEPTH: usize = 100;

const TAG_MISSING: u8 = 0x10;
const TAG_NULL: u8 = 0x20;
const TAG_NUMBER: u8 = 0x30;
const TAG_STRING: u8 = 0x40;
const TAG_DOCUMENT: u8 = 0x50;
const TAG_ARRAY: u8 = 0x60;
const TAG_BINARY: u8 = 0x70;
const TAG_BOOL: u8 = 0x80;
const TAG_DATETIME: u8 = 0x90;

const NUMBER_NAN: u8 = 0x10;
const NUMBER_NEG_INFINITY: u8 = 0x20;
const NUMBER_NEG_FINITE: u8 = 0x30;
const NUMBER_ZERO: u8 = 0x40;
const NUMBER_POS_FINITE: u8 = 0x50;
const NUMBER_POS_INFINITY: u8 = 0x60;
const NUMBER_INT: u8 = 0x10;
const NUMBER_DOUBLE: u8 = 0x20;
const ZERO_INT: u8 = 0x10;
const ZERO_NEG_DOUBLE: u8 = 0x20;
const ZERO_POS_DOUBLE: u8 = 0x30;

/// Generates the distinct encoded tuples contributed by one document.
///
/// A missing path is encoded separately from [`Value::Null`]. Without
/// `multikey`, arrays remain exact scalar array values. With `multikey`, one
/// array-valued indexed path expands into one tuple per element. Two such paths
/// are rejected because their Cartesian product has no defined index meaning.
pub(crate) fn tuples(definition: &IndexDefinition, document: &Document) -> Result<Vec<Vec<u8>>> {
    let fields: Vec<_> = definition.fields().collect();
    let mut values: Vec<_> = fields
        .iter()
        .map(|field| document.get_dotted(field.path()))
        .collect();

    if !definition.multikey() {
        return Ok(vec![encode_tuple(&values, &fields)?]);
    }

    let arrays: Vec<_> = fields
        .iter()
        .enumerate()
        .filter_map(|(offset, field)| match document.get_dotted(field.path()) {
            Some(Value::Array(elements)) => Some((offset, elements)),
            _ => None,
        })
        .collect();
    if arrays.len() > 1 {
        return Err(Error::ParallelIndexArrays {
            first: fields[arrays[0].0].path().into(),
            second: fields[arrays[1].0].path().into(),
        });
    }

    let mut encoded = BTreeSet::new();
    if let Some((offset, elements)) = arrays.first().copied() {
        for element in elements {
            values[offset] = Some(element);
            encoded.insert(encode_tuple(&values, &fields)?);
            if encoded.len() > MAX_INDEX_TUPLES_PER_DOCUMENT {
                return Err(Error::TooManyIndexTuples {
                    actual: encoded.len(),
                    limit: MAX_INDEX_TUPLES_PER_DOCUMENT,
                });
            }
        }
    } else {
        encoded.insert(encode_tuple(&values, &fields)?);
    }
    Ok(encoded.into_iter().collect())
}

/// Encodes a complete tuple or a leading compound prefix.
///
/// `None` is the missing sentinel. `values` may contain fewer entries than
/// `fields`, but not more. The direction of each corresponding field is applied
/// while bytes are written.
pub(crate) fn encode_tuple(values: &[Option<&Value>], fields: &[&IndexField]) -> Result<Vec<u8>> {
    if values.len() > fields.len() {
        return Err(malformed(0, "tuple has more values than index fields"));
    }

    let mut bytes = Vec::new();
    bytes.push(INDEX_CODEC_VERSION);
    for (value, field) in values.iter().zip(fields) {
        let descending = field.direction() == SortDirection::Descending;
        let mut writer = Writer::new(&mut bytes, descending);
        writer.index_value(*value, 0)?;
    }
    Ok(bytes)
}

/// Encodes a canonical document identifier for index ownership and tie-breaks.
pub(crate) fn encode_document_id(id: &Value) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    bytes.push(INDEX_CODEC_VERSION);
    let mut writer = Writer::new(&mut bytes, false);
    writer.value(id, 0)?;
    Ok(bytes)
}

/// Decodes one canonical document identifier from an index entry.
pub(crate) fn decode_document_id(bytes: &[u8]) -> Result<Value> {
    check_version_and_size(bytes)?;
    let mut reader = Reader::new(bytes, 1, false);
    let value = reader.value(0)?;
    if reader.offset() != bytes.len() {
        return Err(malformed(
            reader.offset(),
            "document identifier has trailing bytes",
        ));
    }
    if encode_document_id(&value)? != bytes {
        return Err(malformed(
            0,
            "document identifier is not canonically encoded",
        ));
    }
    Ok(value)
}

fn check_version_and_size(bytes: &[u8]) -> Result<()> {
    let Some(&version) = bytes.first() else {
        return Err(malformed(0, "missing index codec version"));
    };
    if version != INDEX_CODEC_VERSION {
        return Err(Error::UnsupportedIndexCodecVersion {
            found: version,
            supported: INDEX_CODEC_VERSION,
        });
    }
    if bytes.len() > MAX_INDEX_TUPLE_BYTES {
        return Err(Error::IndexTupleTooLarge {
            actual: bytes.len(),
            limit: MAX_INDEX_TUPLE_BYTES,
        });
    }
    Ok(())
}

fn malformed(offset: usize, reason: &'static str) -> Error {
    Error::MalformedIndexTuple { offset, reason }
}

struct Writer<'a> {
    bytes: &'a mut Vec<u8>,
    invert: u8,
}

impl<'a> Writer<'a> {
    fn new(bytes: &'a mut Vec<u8>, descending: bool) -> Self {
        Self {
            bytes,
            invert: if descending { u8::MAX } else { 0 },
        }
    }

    fn index_value(&mut self, value: Option<&Value>, depth: usize) -> Result<()> {
        match value {
            Some(value) => self.value(value, depth),
            None => self.byte(TAG_MISSING),
        }
    }

    fn value(&mut self, value: &Value, depth: usize) -> Result<()> {
        if depth > MAX_VALUE_DEPTH {
            return Err(malformed(
                self.bytes.len(),
                "index value nesting is too deep",
            ));
        }
        match value {
            Value::Null => self.byte(TAG_NULL),
            Value::Int(value) => self.number_int(*value),
            Value::Double(value) => self.number_double(*value),
            Value::String(value) => {
                self.byte(TAG_STRING)?;
                self.escaped(value.as_bytes())
            }
            Value::Document(value) => {
                self.byte(TAG_DOCUMENT)?;
                for (name, value) in value {
                    self.byte(1)?;
                    self.escaped(name.as_bytes())?;
                    self.value(value, depth + 1)?;
                }
                self.byte(0)
            }
            Value::Array(value) => {
                self.byte(TAG_ARRAY)?;
                for value in value {
                    self.byte(1)?;
                    self.value(value, depth + 1)?;
                }
                self.byte(0)
            }
            Value::Binary(value) => {
                self.byte(TAG_BINARY)?;
                self.byte(value.subtype().as_byte())?;
                self.escaped(value.as_slice())
            }
            Value::Bool(value) => {
                self.byte(TAG_BOOL)?;
                self.byte(u8::from(*value))
            }
            Value::DateTime(value) => {
                self.byte(TAG_DATETIME)?;
                let unsigned = u64::from_be_bytes(value.to_be_bytes());
                self.fixed(&(unsigned ^ (1_u64 << 63)).to_be_bytes())
            }
        }
    }

    fn number_int(&mut self, value: i64) -> Result<()> {
        self.byte(TAG_NUMBER)?;
        if value == 0 {
            self.byte(NUMBER_ZERO)?;
            return self.byte(ZERO_INT);
        }
        let negative = value.is_negative();
        self.byte(if negative {
            NUMBER_NEG_FINITE
        } else {
            NUMBER_POS_FINITE
        })?;
        let (exponent, significand) = magnitude_parts(value.unsigned_abs())
            .ok_or_else(|| malformed(self.bytes.len(), "integer magnitude is out of range"))?;
        self.finite_parts(exponent, significand, negative)?;
        self.byte(NUMBER_INT)
    }

    fn number_double(&mut self, value: f64) -> Result<()> {
        self.byte(TAG_NUMBER)?;
        if value.is_nan() {
            return self.byte(NUMBER_NAN);
        }
        if value == f64::NEG_INFINITY {
            return self.byte(NUMBER_NEG_INFINITY);
        }
        if value == f64::INFINITY {
            return self.byte(NUMBER_POS_INFINITY);
        }
        if value == 0.0 {
            self.byte(NUMBER_ZERO)?;
            return self.byte(if value.is_sign_negative() {
                ZERO_NEG_DOUBLE
            } else {
                ZERO_POS_DOUBLE
            });
        }

        let negative = value.is_sign_negative();
        self.byte(if negative {
            NUMBER_NEG_FINITE
        } else {
            NUMBER_POS_FINITE
        })?;
        let (exponent, significand) = double_magnitude_parts(value.abs())
            .ok_or_else(|| malformed(self.bytes.len(), "double magnitude is out of range"))?;
        self.finite_parts(exponent, significand, negative)?;
        self.byte(NUMBER_DOUBLE)
    }

    fn finite_parts(&mut self, exponent: i16, significand: u64, negative: bool) -> Result<()> {
        let biased = u16::try_from(i32::from(exponent) + 1074)
            .map_err(|_| malformed(self.bytes.len(), "numeric exponent is out of range"))?;
        let mut bytes = [0; 10];
        bytes[..2].copy_from_slice(&biased.to_be_bytes());
        bytes[2..].copy_from_slice(&significand.to_be_bytes());
        if negative {
            for byte in &mut bytes {
                *byte ^= u8::MAX;
            }
        }
        self.fixed(&bytes)
    }

    fn escaped(&mut self, value: &[u8]) -> Result<()> {
        for &byte in value {
            if byte == 0 {
                self.byte(0)?;
                self.byte(u8::MAX)?;
            } else {
                self.byte(byte)?;
            }
        }
        self.byte(0)?;
        self.byte(0)
    }

    fn fixed(&mut self, bytes: &[u8]) -> Result<()> {
        for &byte in bytes {
            self.byte(byte)?;
        }
        Ok(())
    }

    fn byte(&mut self, byte: u8) -> Result<()> {
        let actual = self.bytes.len() + 1;
        if actual > MAX_INDEX_TUPLE_BYTES {
            return Err(Error::IndexTupleTooLarge {
                actual,
                limit: MAX_INDEX_TUPLE_BYTES,
            });
        }
        self.bytes.push(byte ^ self.invert);
        Ok(())
    }
}

struct Reader<'a> {
    bytes: &'a [u8],
    offset: usize,
    invert: u8,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8], offset: usize, descending: bool) -> Self {
        Self {
            bytes,
            offset,
            invert: if descending { u8::MAX } else { 0 },
        }
    }

    fn offset(&self) -> usize {
        self.offset
    }

    fn value(&mut self, depth: usize) -> Result<Value> {
        if depth > MAX_VALUE_DEPTH {
            return Err(malformed(self.offset, "index value nesting is too deep"));
        }
        let tag_offset = self.offset;
        match self.byte()? {
            TAG_NULL => Ok(Value::Null),
            TAG_NUMBER => self.number(),
            TAG_STRING => Ok(Value::String(self.string()?)),
            TAG_DOCUMENT => self.document(depth + 1).map(Value::Document),
            TAG_ARRAY => self.array(depth + 1).map(Value::Array),
            TAG_BINARY => {
                let subtype = self.byte()?;
                let subtype = BinarySubtype::from_byte(subtype)
                    .map_err(|_| malformed(self.offset - 1, "unsupported binary subtype"))?;
                Ok(Value::Binary(Binary::new(subtype, self.escaped()?)))
            }
            TAG_BOOL => match self.byte()? {
                0 => Ok(Value::Bool(false)),
                1 => Ok(Value::Bool(true)),
                _ => Err(malformed(self.offset - 1, "invalid boolean byte")),
            },
            TAG_DATETIME => {
                let bytes = self.array_bytes::<8>()?;
                let unsigned = u64::from_be_bytes(bytes) ^ (1_u64 << 63);
                Ok(Value::DateTime(i64::from_be_bytes(unsigned.to_be_bytes())))
            }
            TAG_MISSING => Err(malformed(
                tag_offset,
                "missing sentinel appears inside a value",
            )),
            _ => Err(malformed(tag_offset, "unknown index value tag")),
        }
    }

    fn number(&mut self) -> Result<Value> {
        let kind_offset = self.offset;
        match self.byte()? {
            NUMBER_NAN => Ok(Value::Double(f64::NAN)),
            NUMBER_NEG_INFINITY => Ok(Value::Double(f64::NEG_INFINITY)),
            NUMBER_POS_INFINITY => Ok(Value::Double(f64::INFINITY)),
            NUMBER_ZERO => match self.byte()? {
                ZERO_INT => Ok(Value::Int(0)),
                ZERO_NEG_DOUBLE => Ok(Value::Double(-0.0)),
                ZERO_POS_DOUBLE => Ok(Value::Double(0.0)),
                _ => Err(malformed(self.offset - 1, "invalid numeric zero kind")),
            },
            NUMBER_NEG_FINITE => self.finite(true),
            NUMBER_POS_FINITE => self.finite(false),
            _ => Err(malformed(kind_offset, "unknown numeric kind")),
        }
    }

    fn finite(&mut self, negative: bool) -> Result<Value> {
        let mut bytes = self.array_bytes::<10>()?;
        if negative {
            for byte in &mut bytes {
                *byte ^= u8::MAX;
            }
        }
        let biased = u16::from_be_bytes([bytes[0], bytes[1]]);
        if biased > 2097 {
            return Err(malformed(
                self.offset - 10,
                "numeric exponent is out of range",
            ));
        }
        let exponent = i16::try_from(i32::from(biased) - 1074)
            .map_err(|_| malformed(self.offset - 10, "numeric exponent is out of range"))?;
        let significand = u64::from_be_bytes(
            bytes[2..]
                .try_into()
                .map_err(|_| malformed(self.offset - 8, "invalid numeric significand"))?,
        );
        if significand.leading_zeros() != 0 {
            return Err(malformed(
                self.offset - 8,
                "numeric significand is not normalized",
            ));
        }
        match self.byte()? {
            NUMBER_INT => decode_int(exponent, significand, negative)
                .ok_or_else(|| malformed(self.offset - 1, "invalid integer magnitude"))
                .map(Value::Int),
            NUMBER_DOUBLE => decode_double(exponent, significand, negative)
                .ok_or_else(|| malformed(self.offset - 1, "invalid double magnitude"))
                .map(Value::Double),
            _ => Err(malformed(self.offset - 1, "invalid finite numeric type")),
        }
    }

    fn document(&mut self, depth: usize) -> Result<Document> {
        let mut fields = Vec::new();
        let mut previous: Option<String> = None;
        loop {
            match self.byte()? {
                0 => break,
                1 => {}
                _ => return Err(malformed(self.offset - 1, "invalid document field marker")),
            }
            let name = self.string()?;
            if name.as_bytes().contains(&0) {
                return Err(malformed(
                    self.offset,
                    "document field name contains a zero byte",
                ));
            }
            if previous.as_ref().is_some_and(|prior| prior >= &name) {
                return Err(malformed(
                    self.offset,
                    "document fields are not in canonical order",
                ));
            }
            let value = self.value(depth)?;
            previous = Some(name.clone());
            fields.push((name, value));
        }
        Document::from_fields(fields)
            .map_err(|_| malformed(self.offset, "invalid canonical document"))
    }

    fn array(&mut self, depth: usize) -> Result<Vec<Value>> {
        let mut values = Vec::new();
        loop {
            match self.byte()? {
                0 => break,
                1 => values.push(self.value(depth)?),
                _ => return Err(malformed(self.offset - 1, "invalid array element marker")),
            }
        }
        Ok(values)
    }

    fn string(&mut self) -> Result<String> {
        String::from_utf8(self.escaped()?)
            .map_err(|_| malformed(self.offset, "string is not valid UTF-8"))
    }

    fn escaped(&mut self) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        loop {
            let offset = self.offset;
            let byte = self.byte()?;
            if byte != 0 {
                bytes.push(byte);
                continue;
            }
            match self.byte()? {
                0 => return Ok(bytes),
                u8::MAX => bytes.push(0),
                _ => return Err(malformed(offset, "invalid zero escape")),
            }
        }
    }

    fn array_bytes<const N: usize>(&mut self) -> Result<[u8; N]> {
        let mut bytes = [0; N];
        for byte in &mut bytes {
            *byte = self.byte()?;
        }
        Ok(bytes)
    }

    fn peek(&self) -> Result<u8> {
        self.bytes
            .get(self.offset)
            .map(|byte| *byte ^ self.invert)
            .ok_or_else(|| malformed(self.offset, "truncated index tuple"))
    }

    fn byte(&mut self) -> Result<u8> {
        let byte = self.peek()?;
        self.offset += 1;
        Ok(byte)
    }
}

fn magnitude_parts(value: u64) -> Option<(i16, u64)> {
    let shift = value.leading_zeros();
    let exponent = i16::try_from(63 - shift).ok()?;
    Some((exponent, value << shift))
}

fn double_magnitude_parts(value: f64) -> Option<(i16, u64)> {
    let bits = value.to_bits();
    let exponent_bits = (bits >> 52) & 0x7ff;
    let fraction = bits & ((1_u64 << 52) - 1);
    if exponent_bits == 0 {
        let highest = 63 - fraction.leading_zeros();
        let exponent = i16::try_from(highest).ok()? - 1074;
        Some((exponent, fraction << (63 - highest)))
    } else {
        let exponent = i16::try_from(exponent_bits).ok()? - 1023;
        Some((exponent, ((1_u64 << 52) | fraction) << 11))
    }
}

fn decode_int(exponent: i16, significand: u64, negative: bool) -> Option<i64> {
    if !(0..=63).contains(&exponent) {
        return None;
    }
    let shift = u32::try_from(63 - exponent).ok()?;
    if shift != 0 && significand & ((1_u64 << shift) - 1) != 0 {
        return None;
    }
    let magnitude = significand >> shift;
    if magnitude_parts(magnitude) != Some((exponent, significand)) {
        return None;
    }
    if negative {
        if magnitude == 1_u64 << 63 {
            Some(i64::MIN)
        } else {
            i64::try_from(magnitude).ok()?.checked_neg()
        }
    } else {
        i64::try_from(magnitude).ok()
    }
}

fn decode_double(exponent: i16, significand: u64, negative: bool) -> Option<f64> {
    let sign = u64::from(negative) << 63;
    let bits = if exponent >= -1022 {
        if exponent > 1023 || significand & ((1_u64 << 11) - 1) != 0 {
            return None;
        }
        let raw = significand >> 11;
        if raw >> 52 != 1 {
            return None;
        }
        let exponent_bits = u64::try_from(i32::from(exponent) + 1023).ok()?;
        sign | (exponent_bits << 52) | (raw & ((1_u64 << 52) - 1))
    } else {
        if exponent < -1074 {
            return None;
        }
        let highest = u32::try_from(i32::from(exponent) + 1074).ok()?;
        let shift = 63 - highest;
        if shift != 0 && significand & ((1_u64 << shift) - 1) != 0 {
            return None;
        }
        let fraction = significand >> shift;
        if 63 - fraction.leading_zeros() != highest {
            return None;
        }
        sign | fraction
    };
    Some(f64::from_bits(bits))
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;

    use super::*;

    fn fields(paths: &[(&str, SortDirection)]) -> Vec<IndexField> {
        paths
            .iter()
            .map(|(path, direction)| IndexField::new(*path, *direction).expect("valid index field"))
            .collect()
    }

    fn field_refs(fields: &[IndexField]) -> Vec<&IndexField> {
        fields.iter().collect()
    }

    fn document(fields: impl IntoIterator<Item = (&'static str, Value)>) -> Document {
        Document::from_fields(fields.into_iter().map(|(name, value)| (name.into(), value)))
            .expect("valid document")
    }

    fn encoded(value: Option<&Value>, direction: SortDirection) -> Vec<u8> {
        let fields = fields(&[("value", direction)]);
        encode_tuple(&[value], &field_refs(&fields)).expect("encodable tuple")
    }

    #[test]
    fn byte_order_matches_complete_value_order_in_both_directions() {
        let values = vec![
            Value::Null,
            Value::Double(f64::NAN),
            Value::Double(f64::NEG_INFINITY),
            Value::Int(i64::MIN),
            Value::Double(-9_007_199_254_740_992.0),
            Value::Int(-1),
            Value::Int(0),
            Value::Double(-0.0),
            Value::Double(0.0),
            Value::Double(f64::from_bits(1)),
            Value::Double(0.5),
            Value::Int(1),
            Value::Double(1.0),
            Value::Double(9_007_199_254_740_992.0),
            Value::Int(9_007_199_254_740_993),
            Value::Int(i64::MAX),
            Value::Double(f64::INFINITY),
            Value::String(String::new()),
            Value::String("a\0b".into()),
            Value::Document(Document::new()),
            Value::Document(document([("a", Value::Int(1))])),
            Value::Array(vec![]),
            Value::Array(vec![Value::Null]),
            Value::Binary(Binary::new(BinarySubtype::GENERIC, [0, 1, 0])),
            Value::Binary(Binary::new(BinarySubtype::UUID, [])),
            Value::Bool(false),
            Value::Bool(true),
            Value::DateTime(i64::MIN),
            Value::DateTime(0),
            Value::DateTime(i64::MAX),
        ];

        for left in 0..=values.len() {
            for right in 0..=values.len() {
                let left_value = left.checked_sub(1).and_then(|index| values.get(index));
                let right_value = right.checked_sub(1).and_then(|index| values.get(index));
                let expected = match (left_value, right_value) {
                    (None, None) => Ordering::Equal,
                    (None, Some(_)) => Ordering::Less,
                    (Some(_), None) => Ordering::Greater,
                    (Some(left), Some(right)) => left.cmp(right),
                };
                assert_eq!(
                    encoded(left_value, SortDirection::Ascending)
                        .cmp(&encoded(right_value, SortDirection::Ascending)),
                    expected,
                );
                assert_eq!(
                    encoded(left_value, SortDirection::Descending)
                        .cmp(&encoded(right_value, SortDirection::Descending)),
                    expected.reverse(),
                );
            }
        }
    }

    #[test]
    fn compound_prefix_sorts_before_complete_tuple() {
        let fields = fields(&[
            ("first", SortDirection::Ascending),
            ("second", SortDirection::Descending),
        ]);
        let refs = field_refs(&fields);
        let prefix = encode_tuple(&[Some(&Value::Int(1))], &refs).expect("encodable prefix");
        let complete = encode_tuple(
            &[Some(&Value::Int(1)), Some(&Value::String("tail".into()))],
            &refs,
        )
        .expect("encodable tuple");
        assert!(complete.starts_with(&prefix));
        assert!(prefix < complete);
    }

    #[test]
    fn compound_bytes_follow_each_field_direction() {
        let fields = fields(&[
            ("a", SortDirection::Ascending),
            ("b", SortDirection::Descending),
        ]);
        let refs = field_refs(&fields);
        let one = Value::Int(1);
        let two = Value::Int(2);
        let left = encode_tuple(&[Some(&one), Some(&one)], &refs).expect("tuple");
        let later_first = encode_tuple(&[Some(&two), Some(&two)], &refs).expect("tuple");
        let earlier_second = encode_tuple(&[Some(&one), Some(&two)], &refs).expect("tuple");
        assert!(left < later_first);
        assert!(earlier_second < left);
    }

    #[test]
    fn multikey_expands_deduplicates_and_keeps_exact_arrays() {
        let definition = IndexDefinition::new(
            "tags",
            [
                IndexField::ascending("tenant").expect("field"),
                IndexField::descending("tags").expect("field"),
            ],
        )
        .expect("definition")
        .with_multikey(true);
        let source = document([
            ("tenant", Value::String("acme".into())),
            (
                "tags",
                Value::Array(vec![
                    Value::String("b".into()),
                    Value::String("a".into()),
                    Value::String("b".into()),
                ]),
            ),
        ]);
        let generated = tuples(&definition, &source).expect("generated tuples");
        assert_eq!(generated.len(), 2);

        let exact = IndexDefinition::new(
            "tags_exact",
            [IndexField::ascending("tags").expect("field")],
        )
        .expect("definition");
        let exact_tuples = tuples(&exact, &source).expect("generated tuple");
        let refs: Vec<_> = exact.fields().collect();
        let expected = encode_tuple(&[source.get("tags")], &refs).expect("encoded tuple");
        assert_eq!(exact_tuples, vec![expected]);
    }

    #[test]
    fn multikey_rejects_parallel_arrays_and_bounds_distinct_tuples() {
        let parallel = IndexDefinition::new(
            "parallel",
            [
                IndexField::ascending("left").expect("field"),
                IndexField::ascending("right").expect("field"),
            ],
        )
        .expect("definition")
        .with_multikey(true);
        let source = document([
            ("left", Value::Array(vec![Value::Int(1)])),
            ("right", Value::Array(vec![])),
        ]);
        assert!(matches!(
            tuples(&parallel, &source),
            Err(Error::ParallelIndexArrays { .. })
        ));

        let bounded =
            IndexDefinition::new("bounded", [IndexField::ascending("values").expect("field")])
                .expect("definition")
                .with_multikey(true);
        let source = document([(
            "values",
            Value::Array(
                (0..=MAX_INDEX_TUPLES_PER_DOCUMENT)
                    .map(|value| Value::Int(i64::try_from(value).expect("small integer")))
                    .collect(),
            ),
        )]);
        assert!(matches!(
            tuples(&bounded, &source),
            Err(Error::TooManyIndexTuples { .. })
        ));
    }

    #[test]
    fn rejects_oversized_tuples() {
        let fields = fields(&[("value", SortDirection::Ascending)]);
        let refs = field_refs(&fields);
        let oversized = Value::String("x".repeat(MAX_INDEX_TUPLE_BYTES));
        assert!(matches!(
            encode_tuple(&[Some(&oversized)], &refs),
            Err(Error::IndexTupleTooLarge { .. })
        ));
    }

    #[test]
    fn document_ids_are_canonical_values() {
        let id = Value::Document(document([
            ("kind", Value::String("user\0id".into())),
            ("serial", Value::Int(i64::MAX)),
        ]));
        let bytes = encode_document_id(&id).expect("encodable id");
        assert_eq!(decode_document_id(&bytes).expect("decodable id"), id);

        let mut trailing = bytes;
        trailing.push(TAG_NULL);
        assert!(matches!(
            decode_document_id(&trailing),
            Err(Error::MalformedIndexTuple { .. })
        ));
    }
}
