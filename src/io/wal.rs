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
//!
//! # Recovery
//!
//! Recovery ignores an incomplete final physical record and any unfinished
//! fragmented logical record that contains it. Such a tail was never
//! acknowledged as durable. Every complete physical record is checksum
//! verified, including the final one, and checksum corruption is rejected.

use std::path::Path;

use compio::{
    fs::{File, OpenOptions},
    io::AsyncWriteAtExt,
};
use snafu::Snafu;

use crate::{
    error::Limit,
    types::{Entry, InternalKey, SequenceNumber, ValueType},
};

#[cfg(test)]
pub(crate) mod fault {
    use std::{cell::Cell, io::ErrorKind};

    thread_local! {
        static APPEND: Cell<Option<ErrorKind>> = const { Cell::new(None) };
        static SYNC: Cell<Option<ErrorKind>> = const { Cell::new(None) };
    }

    /// Fail the next WAL append on this test thread.
    pub(crate) fn fail_next_append() {
        fail_next_append_with(ErrorKind::Other);
    }

    /// Fail the next WAL append with `kind` on this test thread.
    pub(crate) fn fail_next_append_with(kind: ErrorKind) {
        APPEND.with(|fail| fail.set(Some(kind)));
    }

    /// Fail the next WAL sync on this test thread.
    pub(crate) fn fail_next_sync() {
        fail_next_sync_with(ErrorKind::Other);
    }

    /// Fail the next WAL sync with `kind` on this test thread.
    pub(crate) fn fail_next_sync_with(kind: ErrorKind) {
        SYNC.with(|fail| fail.set(Some(kind)));
    }

    pub(super) fn take_append() -> Option<ErrorKind> {
        APPEND.with(|fail| fail.take())
    }

    pub(super) fn take_sync() -> Option<ErrorKind> {
        SYNC.with(|fail| fail.take())
    }
}

fn injected_append_failure() -> Option<std::io::ErrorKind> {
    #[cfg(test)]
    {
        fault::take_append()
    }
    #[cfg(not(test))]
    {
        None
    }
}

fn injected_sync_failure() -> Option<std::io::ErrorKind> {
    #[cfg(test)]
    {
        fault::take_sync()
    }
    #[cfg(not(test))]
    {
        None
    }
}

fn injected_io_error(operation: &'static str, kind: std::io::ErrorKind) -> WalError {
    WalError::Io {
        source: std::io::Error::new(kind, format!("injected WAL {operation} failure")),
    }
}

/// WAL block size (32 KiB).
const BLOCK_SIZE: usize = 32 * 1024;
const BLOCK_SIZE_U64: u64 = 32 * 1024;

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

    fn to_u8(self) -> u8 {
        match self {
            Self::Full => 1,
            Self::First => 2,
            Self::Middle => 3,
            Self::Last => 4,
        }
    }
}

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

    /// A complete record is structurally corrupted.
    #[snafu(display("WAL corruption: {message}"))]
    Corruption {
        /// Description of the corruption.
        message: String,
    },

    /// An encoded byte length exceeds the persisted format limit.
    #[snafu(display("{resource} has size {actual}, format limit is {limit}"))]
    InvalidSize {
        /// The resource whose byte size is invalid.
        resource: Limit,
        /// The supplied size.
        actual: usize,
        /// The maximum representable size.
        limit: usize,
    },

    /// A counted resource exceeds the persisted format limit.
    #[snafu(display("{resource} count is {actual}, format limit is {limit}"))]
    ResourceExhausted {
        /// The resource whose count was exhausted.
        resource: Limit,
        /// The supplied count.
        actual: usize,
        /// The maximum representable count.
        limit: usize,
    },

    /// The writer cannot be used because an earlier append or sync failed.
    #[snafu(display("WAL writer is poisoned after an earlier I/O failure"))]
    Poisoned,
}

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
    /// Whether an append or sync failure made the file tail uncertain.
    poisoned: bool,
}

impl std::fmt::Debug for WalWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WalWriter")
            .field("file_offset", &self.file_offset)
            .field("block_offset", &self.block_offset)
            .field("poisoned", &self.poisoned)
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
            poisoned: false,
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
        if self.poisoned {
            return Err(WalError::Poisoned);
        }
        if let Some(kind) = injected_append_failure() {
            self.poisoned = true;
            return Err(injected_io_error("append", kind));
        }

        let payload = encode_batch_payload(seq, entries)?;
        if let Err(error) = self.emit_record(&payload).await {
            self.poisoned = true;
            return Err(error);
        }
        Ok(())
    }

    /// Sync WAL data to disk (fdatasync).
    ///
    /// # Errors
    ///
    /// Returns [`WalError::Io`] if the sync fails.
    pub async fn sync(&mut self) -> Result<(), WalError> {
        if self.poisoned {
            return Err(WalError::Poisoned);
        }
        if let Some(kind) = injected_sync_failure() {
            self.poisoned = true;
            return Err(injected_io_error("sync", kind));
        }

        if let Err(source) = self.file.sync_data().await {
            self.poisoned = true;
            return Err(WalError::Io { source });
        }
        Ok(())
    }

    /// Return the file boundary before an append that may need to be discarded.
    pub(crate) const fn checkpoint(&self) -> u64 {
        self.file_offset
    }

    /// Remove an unacknowledged tail while retaining the poisoned state.
    pub(crate) async fn discard_after(&mut self, checkpoint: u64) -> Result<(), WalError> {
        self.file
            .set_len(checkpoint)
            .await
            .map_err(|source| WalError::Io { source })?;
        self.file
            .sync_data()
            .await
            .map_err(|source| WalError::Io { source })?;
        self.file_offset = checkpoint;
        self.block_offset =
            usize::try_from(checkpoint % BLOCK_SIZE_U64).map_err(|_| WalError::Corruption {
                message: "WAL block offset does not fit usize".to_string(),
            })?;
        Ok(())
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
        let len = data.len();
        let len_u64 = u64::try_from(len).map_err(|_| WalError::InvalidSize {
            resource: Limit::BatchBytes,
            actual: len,
            limit: usize::MAX,
        })?;
        let next_file_offset =
            self.file_offset
                .checked_add(len_u64)
                .ok_or(WalError::InvalidSize {
                    resource: Limit::BatchBytes,
                    actual: len,
                    limit: usize::try_from(u64::MAX - self.file_offset).unwrap_or(usize::MAX),
                })?;
        let next_block_offset =
            self.block_offset
                .checked_add(len)
                .ok_or(WalError::InvalidSize {
                    resource: Limit::BatchBytes,
                    actual: len,
                    limit: usize::MAX - self.block_offset,
                })?;

        let buf = data.to_vec();
        let result = self.file.write_all_at(buf, self.file_offset).await;
        result.0.map_err(|source| WalError::Io { source })?;

        self.file_offset = next_file_offset;
        self.block_offset = next_block_offset % BLOCK_SIZE;
        Ok(())
    }
}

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
    /// A truncated final physical record is treated as an unacknowledged torn
    /// tail. Complete records, including the last complete record, are always
    /// checksum verified.
    ///
    /// # Errors
    ///
    /// Returns [`WalError`] on checksum mismatch, corruption in a complete
    /// record, or malformed data in a complete logical batch.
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

            // An incomplete final header is an unacknowledged torn tail. Any
            // fragments for that logical batch are discarded.
            if offset + HEADER_SIZE > self.data.len() {
                current_payload = None;
                break;
            }

            let header = &self.data[offset..offset + HEADER_SIZE];
            let stored_crc = u32::from_le_bytes([header[0], header[1], header[2], header[3]]);
            let length = usize::from(u16::from_le_bytes([header[4], header[5]]));
            let type_byte = header[6];

            // A zero-length record with zero type at a block boundary is
            // treated as padding / end-of-data.
            if type_byte == 0 && length == 0 {
                // Skip to next block.
                offset = block_start + BLOCK_SIZE;
                continue;
            }

            // A final physical record whose declared payload extends beyond
            // EOF is an unacknowledged torn tail. Earlier complete batches
            // remain recoverable, but no fragment of this batch is exposed.
            if offset + HEADER_SIZE + length > self.data.len() {
                current_payload = None;
                break;
            }

            let record_type =
                RecordType::from_u8(type_byte).ok_or_else(|| WalError::Corruption {
                    message: format!("invalid record type {type_byte} at offset {offset}"),
                })?;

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

        // A complete First/Middle fragment without a final Last is also a torn
        // tail. The logical batch is not published until Last is present.
        drop(current_payload);

        Ok(payloads)
    }
}

/// Encode a batch of entries into the WAL payload format.
fn encode_batch_payload(seq: SequenceNumber, entries: &[WalEntry]) -> Result<Vec<u8>, WalError> {
    let wal_limit = usize::try_from(u32::MAX).unwrap_or(usize::MAX);
    let count = u32::try_from(entries.len()).map_err(|_| WalError::ResourceExhausted {
        resource: Limit::BatchEntries,
        actual: entries.len(),
        limit: wal_limit,
    })?;

    // Validate every persisted length and the full payload before allocating.
    let mut size = 12usize;
    for entry in entries {
        u32::try_from(entry.user_key.len()).map_err(|_| WalError::InvalidSize {
            resource: Limit::UserKeyBytes,
            actual: entry.user_key.len(),
            limit: wal_limit,
        })?;
        u32::try_from(entry.value.len()).map_err(|_| WalError::InvalidSize {
            resource: Limit::ValueBytes,
            actual: entry.value.len(),
            limit: wal_limit,
        })?;
        size = size
            .checked_add(9)
            .and_then(|len| len.checked_add(entry.user_key.len()))
            .and_then(|len| len.checked_add(entry.value.len()))
            .ok_or(WalError::InvalidSize {
                resource: Limit::BatchBytes,
                actual: usize::MAX,
                limit: usize::MAX,
            })?;
    }
    let allocation_limit = usize::try_from(isize::MAX).unwrap_or(usize::MAX);
    if size > allocation_limit {
        return Err(WalError::InvalidSize {
            resource: Limit::BatchBytes,
            actual: size,
            limit: allocation_limit,
        });
    }

    let mut buf = Vec::new();
    buf.try_reserve_exact(size)
        .map_err(|_| WalError::ResourceExhausted {
            resource: Limit::BatchBytes,
            actual: size,
            limit: allocation_limit,
        })?;
    buf.extend_from_slice(&seq.get().to_le_bytes());
    buf.extend_from_slice(&count.to_le_bytes());

    for entry in entries {
        let key_len = u32::try_from(entry.user_key.len()).map_err(|_| WalError::InvalidSize {
            resource: Limit::UserKeyBytes,
            actual: entry.user_key.len(),
            limit: wal_limit,
        })?;
        let value_len = u32::try_from(entry.value.len()).map_err(|_| WalError::InvalidSize {
            resource: Limit::ValueBytes,
            actual: entry.value.len(),
            limit: wal_limit,
        })?;

        buf.push(entry.value_type.to_u8());
        buf.extend_from_slice(&key_len.to_le_bytes());
        buf.extend_from_slice(&entry.user_key);
        buf.extend_from_slice(&value_len.to_le_bytes());
        buf.extend_from_slice(&entry.value);
    }

    Ok(buf)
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
    if seq_raw == 0 || seq_raw > SequenceNumber::MAX {
        return Err(WalError::Corruption {
            message: format!("invalid batch base sequence {seq_raw}"),
        });
    }
    let count_raw = u32::from_le_bytes(data[8..12].try_into().expect("4 bytes"));
    let count = usize::try_from(count_raw).map_err(|_| WalError::Corruption {
        message: format!("batch entry count {count_raw} does not fit in memory"),
    })?;
    let maximum_encoded_count = (data.len() - 12) / 9;
    if count > maximum_encoded_count {
        return Err(WalError::Corruption {
            message: format!(
                "batch entry count {count} exceeds payload capacity {maximum_encoded_count}"
            ),
        });
    }
    if count > 0 {
        let sequence_offset = u64::from(count_raw) - 1;
        if seq_raw
            .checked_add(sequence_offset)
            .is_none_or(|last| last > SequenceNumber::MAX)
        {
            return Err(WalError::Corruption {
                message: format!(
                    "batch sequence range starting at {seq_raw} with {count} entries overflows"
                ),
            });
        }
    }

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
        let key_len_raw = u32::from_le_bytes(data[offset..offset + 4].try_into().expect("4 bytes"));
        let key_len = usize::try_from(key_len_raw).map_err(|_| WalError::Corruption {
            message: format!("key length {key_len_raw} does not fit in memory"),
        })?;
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
        let val_len_raw = u32::from_le_bytes(data[offset..offset + 4].try_into().expect("4 bytes"));
        let val_len = usize::try_from(val_len_raw).map_err(|_| WalError::Corruption {
            message: format!("value length {val_len_raw} does not fit in memory"),
        })?;
        offset += 4;

        // value
        if offset + val_len > data.len() {
            return Err(WalError::Corruption {
                message: format!("truncated value for entry {i} at offset {offset}"),
            });
        }
        let value = data[offset..offset + val_len].to_vec();
        offset += val_len;

        // The complete sequence range was checked before allocation.
        let entry_seq = seq_raw
            + u64::from(u32::try_from(i).map_err(|_| WalError::Corruption {
                message: format!("entry index {i} exceeds the WAL count format"),
            })?);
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

    if offset != data.len() {
        return Err(WalError::Corruption {
            message: format!("batch payload has {} trailing bytes", data.len() - offset),
        });
    }

    Ok(entries)
}

/// Encode a 7-byte record header for the given type and payload fragment.
///
/// Returns the header bytes: CRC32(4 LE) + length(2 LE) + type(1).
fn encode_record_header(record_type: RecordType, payload: &[u8]) -> [u8; HEADER_SIZE] {
    let type_byte = record_type.to_u8();
    let length = match u16::try_from(payload.len()) {
        Ok(length) => length,
        Err(_) => unreachable!("WAL fragments are smaller than one 32 KiB block"),
    };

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

#[cfg(test)]
mod tests {
    use super::*;

    /// Create a unique temporary directory for a test.
    fn test_dir(name: &str) -> std::path::PathBuf {
        let dir =
            std::env::temp_dir().join(format!("cravedb_wal_test_{}_{}", std::process::id(), name));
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
        )
        .unwrap();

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

        let payload = encode_batch_payload(SequenceNumber::new(10), &entries).unwrap();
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

    #[test]
    fn truncated_final_record_discards_only_its_batch() {
        let first = encode_batch_payload(
            SequenceNumber::new(1),
            &[WalEntry {
                value_type: ValueType::Put,
                user_key: b"first".to_vec(),
                value: b"durable".to_vec(),
            }],
        )
        .unwrap();
        let second = encode_batch_payload(
            SequenceNumber::new(2),
            &[
                WalEntry {
                    value_type: ValueType::Put,
                    user_key: b"second".to_vec(),
                    value: b"torn".to_vec(),
                },
                WalEntry {
                    value_type: ValueType::Put,
                    user_key: b"third".to_vec(),
                    value: b"also torn".to_vec(),
                },
            ],
        )
        .unwrap();

        let mut data = Vec::new();
        data.extend_from_slice(&encode_record_header(RecordType::Full, &first));
        data.extend_from_slice(&first);
        data.extend_from_slice(&encode_record_header(RecordType::Full, &second));
        data.extend_from_slice(&second[..second.len() - 1]);

        let recovered = WalReader { data }.read_all().unwrap();
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].key.user_key, b"first");
    }

    #[test]
    fn truncated_final_header_discards_only_its_batch() {
        let payload = encode_batch_payload(
            SequenceNumber::new(1),
            &[WalEntry {
                value_type: ValueType::Put,
                user_key: b"first".to_vec(),
                value: b"durable".to_vec(),
            }],
        )
        .unwrap();
        let mut data = Vec::new();
        data.extend_from_slice(&encode_record_header(RecordType::Full, &payload));
        data.extend_from_slice(&payload);
        data.extend_from_slice(&[1, 2, 3]);

        let recovered = WalReader { data }.read_all().unwrap();
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].key.user_key, b"first");
    }

    #[compio::test]
    async fn append_failure_poisons_wal_writer() {
        let dir = test_dir("append_failure");
        let path = dir.join("test.wal");
        let mut writer = WalWriter::create(&path).await.unwrap();
        let entries = [WalEntry {
            value_type: ValueType::Put,
            user_key: b"key".to_vec(),
            value: b"value".to_vec(),
        }];

        fault::fail_next_append();
        let error = writer
            .append(SequenceNumber::new(1), &entries)
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            WalError::Io { source } if source.kind() == std::io::ErrorKind::Other
        ));
        let error = writer
            .append(SequenceNumber::new(1), &entries)
            .await
            .unwrap_err();
        assert!(matches!(error, WalError::Poisoned));

        cleanup(&dir);
    }

    #[compio::test]
    async fn sync_failure_poisons_wal_writer() {
        let dir = test_dir("sync_failure");
        let path = dir.join("test.wal");
        let mut writer = WalWriter::create(&path).await.unwrap();

        fault::fail_next_sync();
        let error = writer.sync().await.unwrap_err();
        assert!(matches!(
            error,
            WalError::Io { source } if source.kind() == std::io::ErrorKind::Other
        ));
        let error = writer.sync().await.unwrap_err();
        assert!(matches!(error, WalError::Poisoned));

        cleanup(&dir);
    }

    #[compio::test]
    async fn reopen_ignores_truncated_final_batch() {
        let dir = test_dir("truncated_reopen");
        let path = dir.join("test.wal");
        let mut writer = WalWriter::create(&path).await.unwrap();
        writer
            .append(
                SequenceNumber::new(1),
                &[WalEntry {
                    value_type: ValueType::Put,
                    user_key: b"first".to_vec(),
                    value: b"durable".to_vec(),
                }],
            )
            .await
            .unwrap();
        writer.sync().await.unwrap();
        writer
            .append(
                SequenceNumber::new(2),
                &[
                    WalEntry {
                        value_type: ValueType::Put,
                        user_key: b"second".to_vec(),
                        value: b"torn".to_vec(),
                    },
                    WalEntry {
                        value_type: ValueType::Put,
                        user_key: b"third".to_vec(),
                        value: b"also torn".to_vec(),
                    },
                ],
            )
            .await
            .unwrap();
        drop(writer);

        let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        let len = file.metadata().unwrap().len();
        file.set_len(len - 1).unwrap();

        let recovered = WalReader::open(&path).await.unwrap().read_all().unwrap();
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].key.user_key, b"first");

        cleanup(&dir);
    }
}
