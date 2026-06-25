//! Variable-length integer (varint) encoding and decoding.
//!
//! Uses LEB128-style encoding where each byte stores 7 data bits with the MSB
//! serving as a continuation flag (1 = more bytes follow, 0 = final byte).

use snafu::ensure;

use crate::error::{self, DecodeError};

/// Maximum number of bytes a varint-encoded `u64` can occupy.
const MAX_VARINT_LEN_U64: usize = 10;

/// Encodes a `u64` value as a variable-length integer into the given buffer.
///
/// Uses LEB128 encoding: each byte has 7 data bits; MSB=1 means more bytes
/// follow, MSB=0 means this is the final byte.
///
/// # Examples
///
/// ```rust
/// use compdb_algo::varint::encode_varint;
///
/// let mut buf = Vec::new();
/// encode_varint(300, &mut buf);
/// assert_eq!(buf, &[0xAC, 0x02]);
/// ```
pub fn encode_varint(mut value: u64, buf: &mut Vec<u8>) {
    loop {
        let mut byte = (value & 0x7F) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        buf.push(byte);
        if value == 0 {
            break;
        }
    }
}

/// Decodes a varint from the start of the given buffer.
///
/// Returns `(decoded_value, bytes_consumed)` on success.
///
/// # Errors
///
/// - [`DecodeError::BufferTooShort`] if `buf` is empty.
/// - [`DecodeError::VarintOverflow`] if the varint is unterminated or would
///   overflow a `u64`.
pub fn decode_varint(buf: &[u8]) -> Result<(u64, usize), DecodeError> {
    ensure!(
        !buf.is_empty(),
        error::BufferTooShortSnafu {
            expected: 1_usize,
            actual: 0_usize,
        }
    );

    let mut result: u64 = 0;
    let mut shift: u32 = 0;

    for (i, &byte) in buf.iter().enumerate().take(MAX_VARINT_LEN_U64) {
        let data = u64::from(byte & 0x7F);

        // Check for overflow before shifting
        if shift >= 64 || (shift == 63 && data > 1) {
            return Err(DecodeError::VarintOverflow);
        }

        result |= data << shift;
        shift += 7;

        if byte & 0x80 == 0 {
            return Ok((result, i + 1));
        }
    }

    // All bytes had continuation bit set — unterminated
    Err(DecodeError::VarintOverflow)
}

/// Returns the number of bytes needed to encode the given value as a varint.
///
/// This avoids actually performing the encoding, which is useful for
/// pre-calculating buffer sizes.
///
/// # Examples
///
/// ```rust
/// use compdb_algo::varint::varint_len;
///
/// assert_eq!(varint_len(0), 1);
/// assert_eq!(varint_len(127), 1);
/// assert_eq!(varint_len(128), 2);
/// ```
pub fn varint_len(value: u64) -> usize {
    if value == 0 {
        return 1;
    }
    // Number of bits needed, divided by 7, rounded up
    let bits = 64 - value.leading_zeros() as usize;
    bits.div_ceil(7)
}

/// Encodes a `u32` value as a variable-length integer into the given buffer.
///
/// This is a convenience wrapper that casts to `u64` internally.
pub fn encode_varint_u32(value: u32, buf: &mut Vec<u8>) {
    encode_varint(u64::from(value), buf);
}

/// Decodes a varint from the start of the buffer and checks it fits in a
/// `u32`.
///
/// Returns `(decoded_value, bytes_consumed)` on success.
///
/// # Errors
///
/// - [`DecodeError::BufferTooShort`] if `buf` is empty.
/// - [`DecodeError::VarintOverflow`] if the decoded value exceeds [`u32::MAX`].
pub fn decode_varint_u32(buf: &[u8]) -> Result<(u32, usize), DecodeError> {
    let (value, len) = decode_varint(buf)?;
    let value_u32 = u32::try_from(value).map_err(|_| DecodeError::VarintOverflow)?;
    Ok((value_u32, len))
}

#[cfg(test)]
mod tests {
    use super::*;

    const ROUND_TRIP_VALUES: &[u64] = &[
        0,
        1,
        127,
        128,
        255,
        256,
        16383,
        16384,
        u32::MAX as u64,
        u64::MAX,
    ];

    #[test]
    fn encode_decode_round_trip() {
        for &value in ROUND_TRIP_VALUES {
            let mut buf = Vec::new();
            encode_varint(value, &mut buf);
            let (decoded, consumed) = decode_varint(&buf).unwrap();
            assert_eq!(decoded, value, "round-trip failed for {value}");
            assert_eq!(consumed, buf.len(), "consumed mismatch for {value}");
        }
    }

    #[test]
    fn varint_len_matches_encoded_length() {
        for &value in ROUND_TRIP_VALUES {
            let mut buf = Vec::new();
            encode_varint(value, &mut buf);
            assert_eq!(
                varint_len(value),
                buf.len(),
                "varint_len mismatch for {value}"
            );
        }
    }

    #[test]
    fn decode_empty_buffer_returns_buffer_too_short() {
        let result = decode_varint(&[]);
        assert!(matches!(result, Err(DecodeError::BufferTooShort { .. })));
    }

    #[test]
    fn decode_unterminated_varint_returns_overflow() {
        // 10 bytes all with continuation bit set
        let buf = [0x80u8; 10];
        let result = decode_varint(&buf);
        assert!(matches!(result, Err(DecodeError::VarintOverflow)));
    }

    #[test]
    fn decode_varint_u32_overflow_for_large_values() {
        let mut buf = Vec::new();
        encode_varint(u64::from(u32::MAX) + 1, &mut buf);
        let result = decode_varint_u32(&buf);
        assert!(matches!(result, Err(DecodeError::VarintOverflow)));
    }

    #[test]
    fn encode_multiple_sequential_varints() {
        let values: &[u64] = &[0, 128, 16384, u64::MAX];
        let mut buf = Vec::new();

        for &v in values {
            encode_varint(v, &mut buf);
        }

        let mut offset = 0;
        for &expected in values {
            let (decoded, consumed) = decode_varint(&buf[offset..]).unwrap();
            assert_eq!(decoded, expected);
            offset += consumed;
        }
        assert_eq!(offset, buf.len());
    }

    #[test]
    fn encode_decode_u32_round_trip() {
        let mut buf = Vec::new();
        encode_varint_u32(u32::MAX, &mut buf);
        let (decoded, consumed) = decode_varint_u32(&buf).unwrap();
        assert_eq!(decoded, u32::MAX);
        assert_eq!(consumed, buf.len());
    }

    #[test]
    fn known_encoding_values() {
        // 0 encodes as single byte 0x00
        let mut buf = Vec::new();
        encode_varint(0, &mut buf);
        assert_eq!(buf, &[0x00]);

        // 127 encodes as single byte 0x7F
        buf.clear();
        encode_varint(127, &mut buf);
        assert_eq!(buf, &[0x7F]);

        // 128 encodes as [0x80, 0x01]
        buf.clear();
        encode_varint(128, &mut buf);
        assert_eq!(buf, &[0x80, 0x01]);

        // 300 encodes as [0xAC, 0x02]
        buf.clear();
        encode_varint(300, &mut buf);
        assert_eq!(buf, &[0xAC, 0x02]);
    }
}
