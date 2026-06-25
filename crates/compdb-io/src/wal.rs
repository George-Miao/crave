//! Write-Ahead Log (WAL) implementation.
//!
//! The WAL provides crash recovery by durably logging every write batch before
//! it is applied to the memtable. The format is block-based (32 KiB blocks)
//! with CRC32-protected records that may be fragmented across block boundaries.
//!
//! # Record Format
//!
//! Each physical record has a 7-byte header:
//! - CRC32 (4 bytes): checksum over type byte + payload
//! - Length (2 bytes, little-endian): payload length
//! - Type (1 byte): Full(1), First(2), Middle(3), Last(4)
//! - Payload (variable, up to block remainder minus header)
//!
//! # Payload Format (Unified Batch)
//!
//! - `seq` (8 bytes LE): base sequence number
//! - `count` (4 bytes LE): number of entries
//! - Entries repeated `count` times:
//!   - `type` (1 byte): [`ValueType`] as u8
//!   - `key_len` (4 bytes LE): user key length
//!   - `key` (key_len bytes)
//!   - `val_len` (4 bytes LE): value length
//!   - `value` (val_len bytes)

use std::path::Path;

use compdb_algo::types::{Entry, InternalKey, SequenceNumber, ValueType};
use compio::{
    fs::{File, OpenOptions},
    io::AsyncWriteAtExt,
};
use snafu::Snafu;

/// WAL block size (32 KiB).
const BLOCK_SIZE: usize = 32 * 1024;

/// Record header size: CRC32(4) + Length(2) + Type(1) = 7 bytes.
const HEADER_SIZE: usize = 7;

/// Record type discriminants.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RecordType {
    Full   = 1,
    First  = 2,
    Middle = 3,
    Last   = 4,
}

impl RecordType {
    /// Try to convert from a raw byte.
    fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Full),
            2 => Some(Self::First),
            3 => Some(Self::Middle),
            4 => Some(Self::Last),
            _ => None,
        }
    }
}

// ---------------------------------------------------------------------------
// Error type
// ---------------------------------------------------------------------------

/// Errors that can occur during WAL operations.
#[derive(Debug, Snafu)]
pub enum WalError {
    /// An I/O operation failed.
    #[snafu(display("WAL I/O error: {source}"))]
    Io {
        /// The underlying I/O error.
        source: std::io::Error,
    },

    /// CRC checksum mismatch.
    #[snafu(display(
        "WAL checksum mismatch at offset {offset}: expected {expected:#010x}, got {actual:#010x}"
    ))]
    ChecksumMismatch {
        /// Byte offset in the file where the mismatch occurred.
        offset: usize,
        /// The expected CRC32 value (stored in file).
        expected: u32,
        /// The actual CRC32 computed from the data.
        actual: u32,
    },

    /// Record is corrupted or truncated.
    #[snafu(display("WAL corruption: {message}"))]
    Corruption {
        /// Description of the corruption.
        message: String,
    },
}

// ---------------------------------------------------------------------------
// WalEntry
// ---------------------------------------------------------------------------

/// An entry to be written to the WAL.
///
/// This is a simplified representation that decouples the WAL from
/// [`InternalKey`] — the WAL stores the base sequence number separately and
/// assigns per-entry sequences during recovery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalEntry {
    /// The operation type (Put or Delete).
    pub value_type: ValueType,
    /// The user key.
    pub user_key: Vec<u8>,
    /// The value (empty for deletes).
    pub value: Vec<u8>,
}

// ---------------------------------------------------------------------------
// WalWriter
// ---------------------------------------------------------------------------

/// Writes entries to a WAL file using the block-based record format.
///
/// The writer tracks position within the current block and fragments records
/// that do not fit in the remaining block space.
///
/// # Concurrency
///
/// `WalWriter` is NOT thread-safe and assumes a single writer.
pub struct WalWriter {
    /// The underlying file handle.
    file: File,
    /// Current absolute write position in the file (used for `write_at`).
    file_offset: u64,
    /// Current offset within the current 32 KiB block.
    block_offset: usize,
}

impl std::fmt::Debug for WalWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WalWriter")
            .field("file_offset", &self.file_offset)
            .field("block_offset", &self.block_offset)
            .finish_non_exhaustive()
    }
}

impl WalWriter {
    /// Create a new WAL file at the given path.
    ///
    /// The file is created exclusively (fails if it already exists).
    ///
    /// # Errors
    ///
    /// Returns [`WalError::Io`] if the file cannot be created.
    pub async fn create(path: impl AsRef<Path>) -> Result<Self, WalError> {
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(path)
            .await
            .map_err(|e| WalError::Io { source: e })?;

        Ok(Self {
            file,
            file_offset: 0,
            block_offset: 0,
        })
    }

    /// Append a batch of entries to the WAL.
    ///
    /// Encodes entries in the unified batch format, then writes as one or more
    /// physical records (fragmenting across blocks as needed).
    ///
    /// # Errors
    ///
    /// Returns [`WalError::Io`] if the write fails.
    pub async fn append(
        &mut self,
        seq: SequenceNumber,
        entries: &[WalEntry],
    ) -> Result<(), WalError> {
        let payload = encode_batch_payload(seq, entries);
        self.emit_record(&payload).await
    }

    /// Sync WAL data to disk (fdatasync).
    ///
    /// # Errors
    ///
    /// Returns [`WalError::Io`] if the sync fails.
    pub async fn sync(&self) -> Result<(), WalError> {
        self.file
            .sync_data()
            .await
            .map_err(|e| WalError::Io { source: e })
    }

    /// Write a payload as one or more physical records, fragmenting across
    /// blocks as needed.
    async fn emit_record(&mut self, payload: &[u8]) -> Result<(), WalError> {
        let mut remaining = payload;
        let mut is_first = true;

        while !remaining.is_empty() {
            let avail = BLOCK_SIZE - self.block_offset;

            // If we can't fit even a header in this block, pad with zeros and
            // advance to the next block.
            if avail < HEADER_SIZE {
                if avail > 0 {
                    let padding = vec![0u8; avail];
                    self.write_bytes(&padding).await?;
                }
                self.block_offset = 0;
            }

            let space_for_payload = BLOCK_SIZE - self.block_offset - HEADER_SIZE;
            let fragment_len = remaining.len().min(space_for_payload);
            let is_last = fragment_len == remaining.len();

            let record_type = match (is_first, is_last) {
                (true, true) => RecordType::Full,
                (true, false) => RecordType::First,
                (false, true) => RecordType::Last,
                (false, false) => RecordType::Middle,
            };

            let fragment = &remaining[..fragment_len];
            let header = encode_record_header(record_type, fragment);

            // Write header + fragment as a single I/O.
            let mut record_buf = Vec::with_capacity(HEADER_SIZE + fragment_len);
            record_buf.extend_from_slice(&header);
            record_buf.extend_from_slice(fragment);
            self.write_bytes(&record_buf).await?;

            remaining = &remaining[fragment_len..];
            is_first = false;
        }

        Ok(())
    }

    /// Write raw bytes at the current file offset and advance positions.
    async fn write_bytes(&mut self, data: &[u8]) -> Result<(), WalError> {
        let buf = data.to_vec();
        let len = buf.len();
        let pos = self.file_offset;

        let result = self.file.write_all_at(buf, pos).await;
        result.0.map_err(|e| WalError::Io { source: e })?;

        self.file_offset += len as u64;
        self.block_offset += len;
        // Normalize block_offset modulo BLOCK_SIZE.
        if self.block_offset >= BLOCK_SIZE {
            self.block_offset %= BLOCK_SIZE;
        }

        Ok(())
    }
}

// ---------------------------------------------------------------------------
// WalReader
// ---------------------------------------------------------------------------

/// Reads and reconstructs entries from an existing WAL file.
///
/// The reader loads the entire WAL into memory and then parses all records
/// sequentially. This is appropriate because WAL files are bounded by the
/// memtable size (typically ≤ 64 MiB).
#[derive(Debug)]
pub struct WalReader {
    /// Complete file contents.
    data: Vec<u8>,
}

impl WalReader {
    /// Open and read the entire contents of a WAL file.
    ///
    /// # Errors
    ///
    /// Returns [`WalError::Io`] if the file cannot be read.
    pub async fn open(path: impl AsRef<Path>) -> Result<Self, WalError> {
        let data = compio::fs::read(path)
            .await
            .map_err(|e| WalError::Io { source: e })?;
        Ok(Self { data })
    }

    /// Parse all records from the WAL and reconstruct [`Entry`] values.
    ///
    /// Entries are returned in file order with sequence numbers assigned as
    /// `[seq, seq + count)` for each batch.
    ///
    /// # Errors
    ///
    /// Returns [`WalError`] on CRC mismatch, corruption, or malformed data.
    pub fn read_all(&self) -> Result<Vec<Entry>, WalError> {
        let payloads = self.read_payloads()?;
        let mut entries = Vec::new();

        for payload in payloads {
            let batch = decode_batch_payload(&payload)?;
            entries.extend(batch);
        }

        Ok(entries)
    }

    /// Read all physical records and reassemble fragmented logical payloads.
    fn read_payloads(&self) -> Result<Vec<Vec<u8>>, WalError> {
        let mut payloads = Vec::new();
        let mut current_payload: Option<Vec<u8>> = None;
        let mut offset = 0;

        while offset < self.data.len() {
            let block_start = (offset / BLOCK_SIZE) * BLOCK_SIZE;
            let block_remaining = BLOCK_SIZE - (offset - block_start);

            // If we can't fit a header in the remaining block space, skip to
            // next block.
            if block_remaining < HEADER_SIZE {
                offset = block_start + BLOCK_SIZE;
                continue;
            }

            // Check if there's enough data for a header.
            if offset + HEADER_SIZE > self.data.len() {
                break;
            }

            let header = &self.data[offset..offset + HEADER_SIZE];
            let stored_crc = u32::from_le_bytes([header[0], header[1], header[2], header[3]]);
            let length = u16::from_le_bytes([header[4], header[5]]) as usize;
            let type_byte = header[6];

            // A zero-length record with zero type at a block boundary is
            // treated as padding / end-of-data.
            if type_byte == 0 && length == 0 {
                // Skip to next block.
                offset = block_start + BLOCK_SIZE;
                continue;
            }

            let record_type =
                RecordType::from_u8(type_byte).ok_or_else(|| WalError::Corruption {
                    message: format!("invalid record type {type_byte} at offset {offset}"),
                })?;

            // Verify we have enough data for the payload.
            if offset + HEADER_SIZE + length > self.data.len() {
                return Err(WalError::Corruption {
                    message: format!(
                        "truncated record at offset {offset}: need {} bytes but only {} available",
                        HEADER_SIZE + length,
                        self.data.len() - offset
                    ),
                });
            }

            let payload_slice = &self.data[offset + HEADER_SIZE..offset + HEADER_SIZE + length];

            // Verify CRC: checksum covers type byte + payload.
            let mut hasher = crc32fast::Hasher::new();
            hasher.update(&[type_byte]);
            hasher.update(payload_slice);
            let computed_crc = hasher.finalize();

            if computed_crc != stored_crc {
                return Err(WalError::ChecksumMismatch {
                    offset,
                    expected: stored_crc,
                    actual: computed_crc,
                });
            }

            match record_type {
                RecordType::Full => {
                    if current_payload.is_some() {
                        return Err(WalError::Corruption {
                            message: format!(
                                "Full record at offset {offset} while assembling a fragment"
                            ),
                        });
                    }
                    payloads.push(payload_slice.to_vec());
                }
                RecordType::First => {
                    if current_payload.is_some() {
                        return Err(WalError::Corruption {
                            message: format!(
                                "First record at offset {offset} while assembling a fragment"
                            ),
                        });
                    }
                    current_payload = Some(payload_slice.to_vec());
                }
                RecordType::Middle => {
                    let buf = current_payload
                        .as_mut()
                        .ok_or_else(|| WalError::Corruption {
                            message: format!(
                                "Middle record at offset {offset} without preceding First"
                            ),
                        })?;
                    buf.extend_from_slice(payload_slice);
                }
                RecordType::Last => {
                    let mut buf = current_payload.take().ok_or_else(|| WalError::Corruption {
                        message: format!("Last record at offset {offset} without preceding First"),
                    })?;
                    buf.extend_from_slice(payload_slice);
                    payloads.push(buf);
                }
            }

            offset += HEADER_SIZE + length;
        }

        if current_payload.is_some() {
            return Err(WalError::Corruption {
                message: "incomplete fragmented record at end of file".to_string(),
            });
        }

        Ok(payloads)
    }
}

// ---------------------------------------------------------------------------
// Encoding helpers
// ---------------------------------------------------------------------------

/// Encode a batch of entries into the WAL payload format.
fn encode_batch_payload(seq: SequenceNumber, entries: &[WalEntry]) -> Vec<u8> {
    // Pre-calculate size for efficiency.
    let mut size = 8 + 4; // seq + count
    for entry in entries {
        size += 1 + 4 + entry.user_key.len() + 4 + entry.value.len();
    }

    let mut buf = Vec::with_capacity(size);
    buf.extend_from_slice(&seq.get().to_le_bytes());
    // Entry count is bounded by batch size which fits in u32.
    #[allow(clippy::cast_possible_truncation)]
    buf.extend_from_slice(&(entries.len() as u32).to_le_bytes());

    for entry in entries {
        buf.push(entry.value_type as u8);
        // Key and value lengths are bounded by the memtable size, fitting in u32.
        #[allow(clippy::cast_possible_truncation)]
        buf.extend_from_slice(&(entry.user_key.len() as u32).to_le_bytes());
        buf.extend_from_slice(&entry.user_key);
        #[allow(clippy::cast_possible_truncation)]
        buf.extend_from_slice(&(entry.value.len() as u32).to_le_bytes());
        buf.extend_from_slice(&entry.value);
    }

    buf
}

/// Decode a batch payload into a vector of [`Entry`] with assigned sequence
/// numbers.
fn decode_batch_payload(data: &[u8]) -> Result<Vec<Entry>, WalError> {
    if data.len() < 12 {
        return Err(WalError::Corruption {
            message: format!(
                "batch payload too short: {} bytes, need at least 12",
                data.len()
            ),
        });
    }

    let seq_raw = u64::from_le_bytes(data[0..8].try_into().expect("8 bytes"));
    let count = u32::from_le_bytes(data[8..12].try_into().expect("4 bytes")) as usize;

    let mut entries = Vec::with_capacity(count);
    let mut offset = 12;

    for i in 0..count {
        // type (1 byte)
        if offset >= data.len() {
            return Err(WalError::Corruption {
                message: format!("truncated entry {i} at offset {offset}"),
            });
        }
        let vt_byte = data[offset];
        offset += 1;

        let value_type = ValueType::try_from(vt_byte).map_err(|_| WalError::Corruption {
            message: format!("invalid value type {vt_byte} in entry {i}"),
        })?;

        // key_len (4 bytes)
        if offset + 4 > data.len() {
            return Err(WalError::Corruption {
                message: format!("truncated key_len for entry {i} at offset {offset}"),
            });
        }
        let key_len =
            u32::from_le_bytes(data[offset..offset + 4].try_into().expect("4 bytes")) as usize;
        offset += 4;

        // key
        if offset + key_len > data.len() {
            return Err(WalError::Corruption {
                message: format!("truncated key for entry {i} at offset {offset}"),
            });
        }
        let user_key = data[offset..offset + key_len].to_vec();
        offset += key_len;

        // val_len (4 bytes)
        if offset + 4 > data.len() {
            return Err(WalError::Corruption {
                message: format!("truncated val_len for entry {i} at offset {offset}"),
            });
        }
        let val_len =
            u32::from_le_bytes(data[offset..offset + 4].try_into().expect("4 bytes")) as usize;
        offset += 4;

        // value
        if offset + val_len > data.len() {
            return Err(WalError::Corruption {
                message: format!("truncated value for entry {i} at offset {offset}"),
            });
        }
        let value = data[offset..offset + val_len].to_vec();
        offset += val_len;

        // Assign sequence number: seq + i
        let entry_seq = seq_raw + i as u64;
        let sequence = SequenceNumber::new(entry_seq);

        entries.push(Entry {
            key: InternalKey {
                user_key,
                sequence,
                value_type,
            },
            value,
        });
    }

    Ok(entries)
}

/// Encode a 7-byte record header for the given type and payload fragment.
///
/// Returns the header bytes: CRC32(4 LE) + length(2 LE) + type(1).
fn encode_record_header(record_type: RecordType, payload: &[u8]) -> [u8; HEADER_SIZE] {
    let type_byte = record_type as u8;
    // Payload length is bounded by BLOCK_SIZE (32 KiB) which fits in u16.
    #[allow(clippy::cast_possible_truncation)]
    let length = payload.len() as u16;

    // CRC covers type byte + payload.
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&[type_byte]);
    hasher.update(payload);
    let crc = hasher.finalize();

    let mut header = [0u8; HEADER_SIZE];
    header[0..4].copy_from_slice(&crc.to_le_bytes());
    header[4..6].copy_from_slice(&length.to_le_bytes());
    header[6] = type_byte;
    header
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    /// Create a unique temporary directory for a test.
    fn test_dir(name: &str) -> std::path::PathBuf {
        let dir =
            std::env::temp_dir().join(format!("compdb_wal_test_{}_{}", std::process::id(), name));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// Clean up a test directory.
    fn cleanup(dir: &std::path::Path) {
        let _ = std::fs::remove_dir_all(dir);
    }

    #[compio::test]
    async fn write_read_roundtrip() {
        let dir = test_dir("roundtrip");
        let path = dir.join("test.wal");

        let entries = vec![
            WalEntry {
                value_type: ValueType::Put,
                user_key: b"hello".to_vec(),
                value: b"world".to_vec(),
            },
            WalEntry {
                value_type: ValueType::Put,
                user_key: b"foo".to_vec(),
                value: b"bar".to_vec(),
            },
            WalEntry {
                value_type: ValueType::Delete,
                user_key: b"gone".to_vec(),
                value: Vec::new(),
            },
        ];

        {
            let mut writer = WalWriter::create(&path).await.unwrap();
            writer
                .append(SequenceNumber::new(1), &entries)
                .await
                .unwrap();
            writer.sync().await.unwrap();
        }

        let reader = WalReader::open(&path).await.unwrap();
        let recovered = reader.read_all().unwrap();

        assert_eq!(recovered.len(), 3);

        assert_eq!(recovered[0].key.user_key, b"hello");
        assert_eq!(recovered[0].key.sequence.get(), 1);
        assert_eq!(recovered[0].key.value_type, ValueType::Put);
        assert_eq!(recovered[0].value, b"world");

        assert_eq!(recovered[1].key.user_key, b"foo");
        assert_eq!(recovered[1].key.sequence.get(), 2);
        assert_eq!(recovered[1].key.value_type, ValueType::Put);
        assert_eq!(recovered[1].value, b"bar");

        assert_eq!(recovered[2].key.user_key, b"gone");
        assert_eq!(recovered[2].key.sequence.get(), 3);
        assert_eq!(recovered[2].key.value_type, ValueType::Delete);
        assert_eq!(recovered[2].value, b"");

        cleanup(&dir);
    }

    #[compio::test]
    async fn multi_block_record() {
        let dir = test_dir("multi_block");
        let path = dir.join("test.wal");

        // Create a single entry with a value larger than one block (32 KiB),
        // forcing fragmentation.
        let big_value = vec![0xABu8; BLOCK_SIZE + 1000];
        let entries = vec![WalEntry {
            value_type: ValueType::Put,
            user_key: b"big_key".to_vec(),
            value: big_value.clone(),
        }];

        {
            let mut writer = WalWriter::create(&path).await.unwrap();
            writer
                .append(SequenceNumber::new(42), &entries)
                .await
                .unwrap();
            writer.sync().await.unwrap();
        }

        let reader = WalReader::open(&path).await.unwrap();
        let recovered = reader.read_all().unwrap();

        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].key.user_key, b"big_key");
        assert_eq!(recovered[0].key.sequence.get(), 42);
        assert_eq!(recovered[0].value, big_value);

        cleanup(&dir);
    }

    #[compio::test]
    async fn single_entry_as_batch_of_one() {
        let dir = test_dir("single_entry");
        let path = dir.join("test.wal");

        let entries = vec![WalEntry {
            value_type: ValueType::Put,
            user_key: b"only".to_vec(),
            value: b"one".to_vec(),
        }];

        {
            let mut writer = WalWriter::create(&path).await.unwrap();
            writer
                .append(SequenceNumber::new(100), &entries)
                .await
                .unwrap();
            writer.sync().await.unwrap();
        }

        let reader = WalReader::open(&path).await.unwrap();
        let recovered = reader.read_all().unwrap();

        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].key.user_key, b"only");
        assert_eq!(recovered[0].key.sequence.get(), 100);
        assert_eq!(recovered[0].value, b"one");

        cleanup(&dir);
    }

    #[compio::test]
    async fn multiple_appends() {
        let dir = test_dir("multiple_appends");
        let path = dir.join("test.wal");

        {
            let mut writer = WalWriter::create(&path).await.unwrap();

            writer
                .append(
                    SequenceNumber::new(1),
                    &[WalEntry {
                        value_type: ValueType::Put,
                        user_key: b"a".to_vec(),
                        value: b"1".to_vec(),
                    }],
                )
                .await
                .unwrap();

            writer
                .append(
                    SequenceNumber::new(2),
                    &[
                        WalEntry {
                            value_type: ValueType::Put,
                            user_key: b"b".to_vec(),
                            value: b"2".to_vec(),
                        },
                        WalEntry {
                            value_type: ValueType::Put,
                            user_key: b"c".to_vec(),
                            value: b"3".to_vec(),
                        },
                    ],
                )
                .await
                .unwrap();

            writer.sync().await.unwrap();
        }

        let reader = WalReader::open(&path).await.unwrap();
        let recovered = reader.read_all().unwrap();

        assert_eq!(recovered.len(), 3);

        // First batch: seq=1, count=1
        assert_eq!(recovered[0].key.user_key, b"a");
        assert_eq!(recovered[0].key.sequence.get(), 1);

        // Second batch: seq=2, count=2
        assert_eq!(recovered[1].key.user_key, b"b");
        assert_eq!(recovered[1].key.sequence.get(), 2);

        assert_eq!(recovered[2].key.user_key, b"c");
        assert_eq!(recovered[2].key.sequence.get(), 3);

        cleanup(&dir);
    }

    #[compio::test]
    async fn delete_entry() {
        let dir = test_dir("delete_entry");
        let path = dir.join("test.wal");

        let entries = vec![WalEntry {
            value_type: ValueType::Delete,
            user_key: b"removed".to_vec(),
            value: Vec::new(),
        }];

        {
            let mut writer = WalWriter::create(&path).await.unwrap();
            writer
                .append(SequenceNumber::new(7), &entries)
                .await
                .unwrap();
            writer.sync().await.unwrap();
        }

        let reader = WalReader::open(&path).await.unwrap();
        let recovered = reader.read_all().unwrap();

        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].key.user_key, b"removed");
        assert_eq!(recovered[0].key.sequence.get(), 7);
        assert_eq!(recovered[0].key.value_type, ValueType::Delete);
        assert!(recovered[0].value.is_empty());

        cleanup(&dir);
    }

    #[test]
    fn crc_verification() {
        // Construct a valid record manually, then corrupt it and verify the
        // reader detects the mismatch.
        let payload = encode_batch_payload(
            SequenceNumber::new(1),
            &[WalEntry {
                value_type: ValueType::Put,
                user_key: b"key".to_vec(),
                value: b"val".to_vec(),
            }],
        );

        let header = encode_record_header(RecordType::Full, &payload);
        let mut data = Vec::new();
        data.extend_from_slice(&header);
        data.extend_from_slice(&payload);

        // Corrupt one byte of the payload.
        let corrupt_idx = HEADER_SIZE + 1;
        data[corrupt_idx] ^= 0xFF;

        let reader = WalReader { data };
        let result = reader.read_all();
        assert!(result.is_err());

        let err = result.unwrap_err();
        assert!(
            matches!(err, WalError::ChecksumMismatch { .. }),
            "expected ChecksumMismatch, got: {err:?}"
        );
    }

    #[test]
    fn encode_decode_batch_roundtrip() {
        let entries = vec![
            WalEntry {
                value_type: ValueType::Put,
                user_key: b"k1".to_vec(),
                value: b"v1".to_vec(),
            },
            WalEntry {
                value_type: ValueType::Delete,
                user_key: b"k2".to_vec(),
                value: Vec::new(),
            },
        ];

        let payload = encode_batch_payload(SequenceNumber::new(10), &entries);
        let decoded = decode_batch_payload(&payload).unwrap();

        assert_eq!(decoded.len(), 2);
        assert_eq!(decoded[0].key.user_key, b"k1");
        assert_eq!(decoded[0].key.sequence.get(), 10);
        assert_eq!(decoded[0].key.value_type, ValueType::Put);
        assert_eq!(decoded[0].value, b"v1");

        assert_eq!(decoded[1].key.user_key, b"k2");
        assert_eq!(decoded[1].key.sequence.get(), 11);
        assert_eq!(decoded[1].key.value_type, ValueType::Delete);
        assert!(decoded[1].value.is_empty());
    }

    #[compio::test]
    async fn crash_recovery_wal_replay() {
        let dir = test_dir("crash_recovery");
        let path = dir.join("test.wal");

        // Write entries.
        let entries = vec![
            WalEntry {
                value_type: ValueType::Put,
                user_key: b"key1".to_vec(),
                value: b"val1".to_vec(),
            },
            WalEntry {
                value_type: ValueType::Put,
                user_key: b"key2".to_vec(),
                value: b"val2".to_vec(),
            },
        ];
        {
            let mut writer = WalWriter::create(&path).await.unwrap();
            writer
                .append(SequenceNumber::new(1), &entries)
                .await
                .unwrap();
            writer.sync().await.unwrap();
            // "crash" by dropping without any further cleanup
        }

        // Recovery: reopen and read.
        let reader = WalReader::open(&path).await.unwrap();
        let recovered = reader.read_all().unwrap();
        assert_eq!(recovered.len(), 2);
        assert_eq!(recovered[0].key.user_key, b"key1");
        assert_eq!(recovered[1].key.user_key, b"key2");

        cleanup(&dir);
    }
}
