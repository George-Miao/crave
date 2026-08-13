//! Shared error types for the CraveDB project.
//!
//! This module defines error enums for decoding, I/O, and top-level database
//! operations using [`snafu`] for ergonomic error handling and context
//! selectors.

use snafu::Snafu;

/// A configured resource whose limit was exceeded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Limit {
    /// Bytes in one user key.
    UserKeyBytes,
    /// Bytes in one value.
    ValueBytes,
    /// Entries in one atomic write batch.
    BatchEntries,
    /// Encoded bytes in one atomic write batch.
    BatchBytes,
    /// Point-in-time snapshots held at once.
    LiveSnapshots,
    /// Database cursors held at once.
    LiveCursors,
    /// Bytes staged by one transaction.
    TransactionStagedBytes,
}

impl std::fmt::Display for Limit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::UserKeyBytes => "user key bytes",
            Self::ValueBytes => "value bytes",
            Self::BatchEntries => "batch entries",
            Self::BatchBytes => "batch bytes",
            Self::LiveSnapshots => "live snapshots",
            Self::LiveCursors => "live cursors",
            Self::TransactionStagedBytes => "transaction staged bytes",
        })
    }
}

/// Runtime state of an open database handle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Lifecycle {
    /// Normal operations are accepted.
    Open,
    /// Shutdown has started and no new operations are accepted.
    Closing,
    /// Shutdown completed successfully.
    Closed,
    /// An I/O failure made the in-memory and durable state unsafe to use.
    Poisoned(Poison),
}

/// The first I/O failure that poisoned a database handle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Poison {
    message: String,
}

impl Poison {
    /// Preserve the failure text for later operations.
    pub(crate) fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    /// Describe the failure that poisoned the database.
    pub(crate) fn message(&self) -> &str {
        &self.message
    }
}

/// Errors from key/type decoding operations.
#[derive(Debug, Clone, PartialEq, Eq, Snafu)]
#[snafu(visibility(pub(crate)))]
pub enum DecodeError {
    /// The input buffer is too short to decode the expected data.
    #[snafu(display("buffer too short: expected at least {expected} bytes, got {actual}"))]
    BufferTooShort {
        /// The minimum number of bytes expected.
        expected: usize,
        /// The actual number of bytes available.
        actual: usize,
    },

    /// An invalid value type discriminant was encountered.
    #[snafu(display("invalid value type discriminant: {value}"))]
    InvalidValueType {
        /// The invalid discriminant byte.
        value: u8,
    },

    /// The sequence number extracted from a trailer is zero (invalid).
    #[snafu(display("sequence number in trailer is zero"))]
    ZeroSequence,

    /// A sequence number exceeds the maximum allowed value.
    #[snafu(display("sequence number {value} exceeds maximum {max}"))]
    SequenceOverflow {
        /// The sequence number that was too large.
        value: u64,
        /// The maximum allowed sequence number.
        max: u64,
    },

    /// Varint decoding encountered an unterminated sequence (no byte with MSB
    /// clear).
    #[snafu(display("varint is unterminated or overflows u64"))]
    VarintOverflow,
}

/// Errors from I/O operations (WAL, SSTable, Manifest).
///
/// Will be extended in later phases.
#[cfg(test)]
#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)))]
pub enum IoError {
    /// An underlying I/O operation failed.
    #[snafu(display("I/O error: {source}"))]
    Io {
        /// The underlying [`std::io::Error`].
        source: std::io::Error,
    },

    /// CRC checksum mismatch detected.
    #[snafu(display("checksum mismatch: expected {expected:#010x}, got {actual:#010x}"))]
    ChecksumMismatch {
        /// The expected checksum value.
        expected: u32,
        /// The actual computed checksum value.
        actual: u32,
    },

    /// Data corruption detected during reading.
    #[snafu(display("data corruption: {message}"))]
    Corruption {
        /// A description of the corruption.
        message: String,
    },
}

/// Top-level database errors.
///
/// Will be extended in later phases.
#[cfg(test)]
#[derive(Debug, Snafu)]
#[snafu(module(db_error), visibility(pub(crate)))]
pub enum DbError {
    /// An error occurred during key/type decoding.
    #[snafu(display("decode error: {source}"))]
    Decode {
        /// The underlying [`DecodeError`].
        source: DecodeError,
    },

    /// An I/O error occurred.
    #[snafu(display("I/O error: {source}"))]
    Io {
        /// The underlying [`IoError`].
        source: IoError,
    },
}

#[cfg(test)]
mod tests {
    use std::io;

    use snafu::ResultExt;

    use super::*;

    #[test]
    fn decode_error_buffer_too_short_display() {
        let err = DecodeError::BufferTooShort {
            expected: 8,
            actual: 3,
        };
        assert_eq!(
            err.to_string(),
            "buffer too short: expected at least 8 bytes, got 3"
        );
    }

    #[test]
    fn decode_error_invalid_value_type_display() {
        let err = DecodeError::InvalidValueType { value: 0xFF };
        assert_eq!(err.to_string(), "invalid value type discriminant: 255");
    }

    #[test]
    fn decode_error_sequence_overflow_display() {
        let err = DecodeError::SequenceOverflow {
            value: 100,
            max: 50,
        };
        assert_eq!(err.to_string(), "sequence number 100 exceeds maximum 50");
    }

    #[test]
    fn decode_error_varint_overflow_display() {
        let err = DecodeError::VarintOverflow;
        assert_eq!(err.to_string(), "varint is unterminated or overflows u64");
    }

    #[test]
    fn db_error_wraps_decode_error() {
        fn fallible() -> Result<(), DecodeError> {
            BufferTooShortSnafu {
                expected: 16_usize,
                actual: 4_usize,
            }
            .fail()
        }

        let result: Result<(), DbError> = fallible().context(db_error::DecodeSnafu);
        let err = result.unwrap_err();
        assert!(err.to_string().contains("decode error"));
        assert!(err.to_string().contains("buffer too short"));
    }

    #[test]
    fn io_error_wraps_std_io_error() {
        fn fallible() -> Result<(), io::Error> {
            Err(io::Error::new(io::ErrorKind::NotFound, "file missing"))
        }

        let result: Result<(), IoError> = fallible().context(IoSnafu);
        let err = result.unwrap_err();
        assert!(err.to_string().contains("I/O error"));
        assert!(err.to_string().contains("file missing"));
    }

    #[test]
    fn io_error_checksum_mismatch_display() {
        let err = IoError::ChecksumMismatch {
            expected: 0xDEAD_BEEF,
            actual: 0xCAFE_BABE,
        };
        assert!(err.to_string().contains("0xdeadbeef"));
        assert!(err.to_string().contains("0xcafebabe"));
    }

    #[test]
    fn io_error_corruption_display() {
        let err = IoError::Corruption {
            message: "bad bytes".to_string(),
        };
        assert!(err.to_string().contains("data corruption"));
    }

    #[test]
    fn db_error_wraps_io_error() {
        let err = DbError::Io {
            source: IoError::ChecksumMismatch {
                expected: 1,
                actual: 2,
            },
        };
        assert!(err.to_string().contains("I/O error"));
    }
}
