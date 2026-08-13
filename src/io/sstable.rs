//! SSTable (Sorted String Table) writer and reader.
//!
//! An SSTable is an immutable on-disk file containing sorted key-value entries
//! organized into blocks. The file layout is:
//!
//! ```text
//! Data Block 0 | Data Block 1 | ... | Data Block N | Meta Block (Bloom) | Meta Index Block | Index Block | Footer (40 bytes)
//! ```
//!
//! Each block on disk has a 5-byte trailer: `compression_type(1) + crc32(4)`.
//!
//! The footer (40 bytes) encodes handles to the meta index block and the index
//! block as varints, padded to 32 bytes, followed by an 8-byte little-endian
//! magic number.

use std::path::Path;

use bytes::Bytes;
use compio::{
    fs::{File, OpenOptions},
    io::{AsyncReadAtExt, AsyncWriteAtExt},
};
use snafu::{ResultExt, Snafu};

use crate::{
    block::{BlockBuilder, BlockError, BlockIter, block_search, decode_block},
    bloom::{BloomFilter, BloomFilterBuilder},
    types::{Block, InternalKey, LookupResult, Options, ValueType},
    varint::{decode_varint, encode_varint},
};

#[cfg(test)]
pub(crate) mod fault {
    use std::cell::Cell;

    thread_local! {
        static WRITE: Cell<bool> = const { Cell::new(false) };
        static SYNC: Cell<bool> = const { Cell::new(false) };
    }

    /// Fail the next SSTable write on this test thread.
    pub(crate) fn fail_next_write() {
        WRITE.with(|fail| fail.set(true));
    }

    /// Fail the next SSTable contents sync on this test thread.
    pub(crate) fn fail_next_sync() {
        SYNC.with(|fail| fail.set(true));
    }

    pub(super) fn take_write() -> bool {
        WRITE.with(|fail| fail.replace(false))
    }

    pub(super) fn take_sync() -> bool {
        SYNC.with(|fail| fail.replace(false))
    }
}

fn injected_write_failure() -> bool {
    #[cfg(test)]
    {
        fault::take_write()
    }
    #[cfg(not(test))]
    {
        false
    }
}

fn injected_sync_failure() -> bool {
    #[cfg(test)]
    {
        fault::take_sync()
    }
    #[cfg(not(test))]
    {
        false
    }
}

fn injected_io_error(operation: &'static str) -> SsTableError {
    SsTableError::Io {
        source: std::io::Error::other(format!("injected SSTable {operation} failure")),
    }
}

/// Magic number identifying SSTables with order-preserving internal keys.
///
/// The prior magic is intentionally not accepted because its little-endian
/// internal-key encoding did not match [`InternalKey`] ordering.
const FOOTER_MAGIC: u64 = 0x11_45_14_19_19_81_00_01;

/// Footer size in bytes.
const FOOTER_SIZE: usize = 40;

/// Block trailer size: compression(1) + CRC32(4) = 5 bytes.
const BLOCK_TRAILER_SIZE: usize = 5;

/// Errors that can occur during SSTable operations.
#[derive(Debug, Snafu)]
pub enum SsTableError {
    /// An I/O operation failed.
    #[snafu(display("SSTable I/O error: {source}"))]
    Io {
        /// The underlying I/O error.
        source: std::io::Error,
    },

    /// Data corruption was detected.
    #[snafu(display("SSTable corruption: {message}"))]
    Corruption {
        /// Description of the corruption.
        message: String,
    },

    /// The footer magic number is invalid.
    #[snafu(display("invalid footer magic"))]
    InvalidMagic,

    /// A block decoding error occurred.
    #[snafu(display("block error: {source}"))]
    Block {
        /// The underlying block error.
        source: BlockError,
    },
}

/// Points to a block within an SSTable file.
///
/// Encodes as two varints: offset followed by size.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockHandle {
    /// Byte offset in the file.
    pub offset: u64,
    /// Size of the block data (excluding the 5-byte trailer).
    pub size: u64,
}

impl BlockHandle {
    /// Encode this handle as two varints (offset, size) and append to `buf`.
    pub fn encode_to(&self, buf: &mut Vec<u8>) {
        encode_varint(self.offset, buf);
        encode_varint(self.size, buf);
    }

    /// Decode a handle from the start of `buf`.
    ///
    /// Returns the decoded handle and the number of bytes consumed.
    ///
    /// # Errors
    ///
    /// Returns [`SsTableError::Corruption`] if the buffer is too short or
    /// contains invalid varints.
    pub fn decode_from(buf: &[u8]) -> Result<(Self, usize), SsTableError> {
        let (offset, n1) = decode_varint(buf).map_err(|e| SsTableError::Corruption {
            message: format!("failed to decode block handle offset: {e}"),
        })?;
        let (size, n2) = decode_varint(&buf[n1..]).map_err(|e| SsTableError::Corruption {
            message: format!("failed to decode block handle size: {e}"),
        })?;
        Ok((Self { offset, size }, n1 + n2))
    }
}

/// Metadata about an SSTable file.
#[derive(Debug, Clone)]
pub struct SsTableMeta {
    /// Unique file number.
    pub file_number: u64,
    /// File size in bytes.
    pub file_size: u64,
    /// Smallest internal key in this SSTable.
    pub smallest_key: InternalKey,
    /// Largest internal key in this SSTable.
    pub largest_key: InternalKey,
    /// Number of entries.
    pub entry_count: u64,
}

/// Writes sorted key-value entries to an SSTable file.
///
/// Entries must be added in ascending order (by encoded InternalKey bytewise
/// comparison). The writer accumulates entries into data blocks, flushes them
/// when they reach the target block size, and on [`Self::finish`] writes the
/// bloom filter, meta index block, index block, and footer.
///
/// # Concurrency
///
/// `SsTableWriter` is NOT thread-safe and assumes a single writer.
pub struct SsTableWriter {
    /// The underlying file handle.
    file: File,
    /// Current write offset in the file.
    offset: u64,
    /// Builder for the current data block.
    data_block: BlockBuilder,
    /// Builder for the index block.
    index_block: BlockBuilder,
    /// Bloom filter builder (hashes user keys).
    bloom_builder: BloomFilterBuilder,
    /// Target block size.
    block_size: usize,
    /// Whether we need to emit an index entry for the previous block.
    pending_index_entry: bool,
    /// Handle of the last flushed data block.
    pending_handle: BlockHandle,
    /// Last key added (encoded bytes, for index entry).
    last_key: Vec<u8>,
    /// First key ever added (encoded bytes).
    first_key: Option<Vec<u8>>,
    /// Number of entries written.
    entry_count: u64,
}

impl std::fmt::Debug for SsTableWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SsTableWriter")
            .field("offset", &self.offset)
            .field("block_size", &self.block_size)
            .field("entry_count", &self.entry_count)
            .finish_non_exhaustive()
    }
}

impl SsTableWriter {
    /// Create a new SSTable file at the given path.
    ///
    /// # Errors
    ///
    /// Returns [`SsTableError::Io`] if the file cannot be created.
    pub async fn create(path: impl AsRef<Path>, options: &Options) -> Result<Self, SsTableError> {
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .read(true)
            .open(path)
            .await
            .context(IoSnafu)?;

        Ok(Self {
            file,
            offset: 0,
            data_block: BlockBuilder::new(),
            index_block: BlockBuilder::new(),
            bloom_builder: BloomFilterBuilder::new(options.bloom_bits_per_key),
            block_size: options.block_size,
            pending_index_entry: false,
            pending_handle: BlockHandle { offset: 0, size: 0 },
            last_key: Vec::new(),
            first_key: None,
            entry_count: 0,
        })
    }

    /// Returns the current byte offset (approximate file size so far).
    ///
    /// Useful for deciding when to split output during compaction.
    pub fn current_size(&self) -> u64 {
        self.offset
    }

    /// Add a key-value entry to the SSTable.
    ///
    /// Keys MUST be added in ascending encoded bytewise order. The value should
    /// be empty for delete tombstones.
    ///
    /// # Errors
    ///
    /// Returns [`SsTableError::Io`] if a block flush fails.
    pub async fn add(&mut self, key: &InternalKey, value: &[u8]) -> Result<(), SsTableError> {
        // Encode the key.
        let mut encoded_key = Vec::with_capacity(key.encoded_len());
        key.encode_to(&mut encoded_key);

        // If there's a pending index entry from the previous block, emit it.
        if self.pending_index_entry {
            let mut handle_buf = Vec::new();
            self.pending_handle.encode_to(&mut handle_buf);
            // The exact last key is the bytewise upper bound of the previous
            // block. This is important when versions of one user key span data
            // blocks: an older lookup must advance past blocks containing only
            // newer versions.
            let index_key = make_index_key(&self.last_key);
            self.index_block.add(&index_key, &handle_buf);
            self.pending_index_entry = false;
        }

        // Add user key (without 8-byte trailer) to bloom filter.
        if encoded_key.len() >= 8 {
            self.bloom_builder
                .add_key(&encoded_key[..encoded_key.len() - 8]);
        }

        // Add to data block.
        self.data_block.add(&encoded_key, value);

        // Flush if the block is full.
        if self.data_block.estimated_size() >= self.block_size {
            self.flush_data_block().await?;
        }

        // Update bookkeeping.
        if self.first_key.is_none() {
            self.first_key = Some(encoded_key.clone());
        }
        self.last_key = encoded_key;
        self.entry_count += 1;

        Ok(())
    }

    /// Finish writing the SSTable. Flushes remaining data, writes metadata and
    /// the footer, then syncs all file contents before returning metadata that
    /// can be published in the manifest.
    ///
    /// # Errors
    ///
    /// Returns [`SsTableError::Io`] if any write fails, or
    /// [`SsTableError::Corruption`] if the table has no entries.
    pub async fn finish(mut self, file_number: u64) -> Result<SsTableMeta, SsTableError> {
        // Flush remaining data block if non-empty.
        if !self.data_block.is_empty() {
            self.flush_data_block().await?;
        }

        // Emit the final index entry for the last data block.
        if self.pending_index_entry {
            let mut handle_buf = Vec::new();
            self.pending_handle.encode_to(&mut handle_buf);
            let index_key = make_index_key(&self.last_key);
            self.index_block.add(&index_key, &handle_buf);
            self.pending_index_entry = false;
        }

        // Write bloom filter meta block.
        let bloom_builder = std::mem::replace(&mut self.bloom_builder, BloomFilterBuilder::new(0));
        let bloom_data = bloom_builder.finish();
        let bloom_handle = self.write_block(&bloom_data).await?;

        // Write meta index block: one entry mapping "filter.bloom" to the bloom
        // block handle.
        let mut meta_index_builder = BlockBuilder::new();
        let mut bloom_handle_buf = Vec::new();
        bloom_handle.encode_to(&mut bloom_handle_buf);
        meta_index_builder.add(b"filter.bloom", &bloom_handle_buf);
        let meta_index_data = meta_index_builder.finish();
        let meta_index_handle = self.write_block(&meta_index_data).await?;

        // Write index block.
        let mut index_builder = BlockBuilder::new();
        std::mem::swap(&mut self.index_block, &mut index_builder);
        let index_data = index_builder.finish();
        let index_handle = self.write_block(&index_data).await?;

        // Write footer (40 bytes).
        let mut footer = Vec::with_capacity(FOOTER_SIZE);
        meta_index_handle.encode_to(&mut footer);
        index_handle.encode_to(&mut footer);
        // Pad to 32 bytes.
        footer.resize(FOOTER_SIZE - 8, 0);
        // Append 8-byte magic (little-endian).
        footer.extend_from_slice(&FOOTER_MAGIC.to_le_bytes());
        debug_assert_eq!(footer.len(), FOOTER_SIZE);

        self.write_raw(&footer).await?;

        let file_size = self.offset;

        // The table must be durable before its metadata can be published in
        // the manifest.
        if injected_sync_failure() {
            return Err(injected_io_error("sync"));
        }
        self.file
            .sync_data()
            .await
            .map_err(|source| SsTableError::Io { source })?;

        // Decode first and last keys.
        let first_key_bytes = self.first_key.ok_or_else(|| SsTableError::Corruption {
            message: "SSTable has no entries".to_string(),
        })?;
        let smallest_key =
            InternalKey::decode_from(&first_key_bytes).map_err(|e| SsTableError::Corruption {
                message: format!("failed to decode smallest key: {e}"),
            })?;
        let largest_key =
            InternalKey::decode_from(&self.last_key).map_err(|e| SsTableError::Corruption {
                message: format!("failed to decode largest key: {e}"),
            })?;

        Ok(SsTableMeta {
            file_number,
            file_size,
            smallest_key,
            largest_key,
            entry_count: self.entry_count,
        })
    }

    /// Flush the current data block to disk.
    async fn flush_data_block(&mut self) -> Result<(), SsTableError> {
        let mut builder = BlockBuilder::new();
        std::mem::swap(&mut self.data_block, &mut builder);
        let block_data = builder.finish();
        let handle = self.write_block(&block_data).await?;
        self.pending_index_entry = true;
        self.pending_handle = handle;
        Ok(())
    }

    /// Write a block with its 5-byte trailer (compression + CRC32) and return
    /// the handle.
    async fn write_block(&mut self, block_data: &[u8]) -> Result<BlockHandle, SsTableError> {
        let offset = self.offset;

        // Compute CRC over block data + compression byte.
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(block_data);
        hasher.update(&[0u8]); // compression_type = None
        let crc = hasher.finalize();

        // Build trailer: compression(1) + crc32(4).
        let mut trailer = [0u8; BLOCK_TRAILER_SIZE];
        trailer[0] = 0; // CompressionType::None
        trailer[1..5].copy_from_slice(&crc.to_le_bytes());

        // Write block data + trailer as one I/O.
        let mut buf = Vec::with_capacity(block_data.len() + BLOCK_TRAILER_SIZE);
        buf.extend_from_slice(block_data);
        buf.extend_from_slice(&trailer);

        self.write_raw(&buf).await?;

        Ok(BlockHandle {
            offset,
            size: block_data.len() as u64,
        })
    }

    /// Write raw bytes at the current offset and advance.
    async fn write_raw(&mut self, data: &[u8]) -> Result<(), SsTableError> {
        if injected_write_failure() {
            return Err(injected_io_error("write"));
        }
        let buf = data.to_vec();
        let len = buf.len() as u64;
        let pos = self.offset;
        let result = self.file.write_all_at(buf, pos).await;
        result.0.map_err(|e| SsTableError::Io { source: e })?;
        self.offset += len;
        Ok(())
    }
}

/// Reads key-value entries from an SSTable file.
///
/// On open, the reader parses the footer to locate the index block and bloom
/// filter. Point queries use the bloom filter for fast negative lookups, then
/// binary-search the index to find the correct data block.
pub struct SsTableReader {
    /// The underlying file handle.
    file: File,
    /// Total file size in bytes.
    file_size: u64,
    /// Parsed index block for locating data blocks.
    index_block: Block,
    /// Bloom filter for quick negative lookups.
    bloom_filter: Option<BloomFilter>,
}

impl std::fmt::Debug for SsTableReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SsTableReader")
            .field("file_size", &self.file_size)
            .field("has_bloom_filter", &self.bloom_filter.is_some())
            .finish_non_exhaustive()
    }
}

impl SsTableReader {
    /// Open an existing SSTable file for reading.
    ///
    /// Reads and validates the footer, then loads the index block and bloom
    /// filter into memory.
    ///
    /// # Errors
    ///
    /// Returns [`SsTableError`] if the file cannot be read, the footer is
    /// invalid, or any metadata block is corrupted.
    pub async fn open(path: impl AsRef<Path>) -> Result<Self, SsTableError> {
        let file = OpenOptions::new()
            .read(true)
            .open(path)
            .await
            .map_err(|e| SsTableError::Io { source: e })?;

        let metadata = file
            .metadata()
            .await
            .map_err(|e| SsTableError::Io { source: e })?;
        let file_size = metadata.len();

        // FOOTER_SIZE is small (40 bytes); file_size is u64. On 32-bit targets
        // this could truncate, but we only target 64-bit.
        #[allow(clippy::cast_possible_truncation)]
        if (file_size as usize) < FOOTER_SIZE {
            return Err(SsTableError::Corruption {
                message: format!(
                    "file too small for footer: {file_size} bytes, need at least {FOOTER_SIZE}"
                ),
            });
        }

        // Read footer.
        let footer_offset = file_size - FOOTER_SIZE as u64;
        let footer_buf = Self::read_bytes_at(&file, footer_offset, FOOTER_SIZE).await?;

        // Verify magic.
        let magic = u64::from_le_bytes(
            footer_buf[FOOTER_SIZE - 8..FOOTER_SIZE]
                .try_into()
                .expect("slice is exactly 8 bytes"),
        );
        if magic != FOOTER_MAGIC {
            return Err(SsTableError::InvalidMagic);
        }

        // Decode meta_index_handle and index_handle from footer.
        let (meta_index_handle, n1) = BlockHandle::decode_from(&footer_buf)?;
        let (index_handle, _) = BlockHandle::decode_from(&footer_buf[n1..])?;

        // Read index block.
        let index_block = Self::read_block_at(&file, index_handle).await?;

        // Read meta index block and extract bloom filter.
        let meta_index_block = Self::read_block_at(&file, meta_index_handle).await?;
        let bloom_filter = Self::load_bloom_filter(&file, &meta_index_block).await?;

        Ok(Self {
            file,
            file_size,
            index_block,
            bloom_filter,
        })
    }

    /// Perform a point lookup for the given key.
    ///
    /// Returns [`LookupResult::Found`] with the value if a Put entry is found,
    /// [`LookupResult::Deleted`] if a delete tombstone is found, or
    /// [`LookupResult::NotFound`] if the key is not present.
    ///
    /// # Errors
    ///
    /// Returns [`SsTableError`] if reading a data block fails.
    pub async fn get(&self, key: &InternalKey) -> Result<LookupResult, SsTableError> {
        // Encode the lookup key.
        let mut encoded_key = Vec::with_capacity(key.encoded_len());
        key.encode_to(&mut encoded_key);

        // Check bloom filter.
        if let Some(ref bloom) = self.bloom_filter {
            let user_key = &encoded_key[..encoded_key.len() - 8];
            if !bloom.may_contain(user_key) {
                return Ok(LookupResult::NotFound);
            }
        }

        // Search index block: find the first index entry whose key >= target.
        // The index stores the last key of each data block.
        let mut iter = BlockIter::new(&self.index_block);
        iter.seek(&encoded_key);

        // The index entry at this position points to the data block that might
        // contain our key.
        let Some((_, handle_bytes)) = iter.next_entry() else {
            return Ok(LookupResult::NotFound);
        };

        // Decode the block handle from the index entry value.
        let (data_handle, _) = BlockHandle::decode_from(&handle_bytes)?;

        // Read the data block.
        let data_block = Self::read_block_at(&self.file, data_handle).await?;

        // Scan the data block for entries matching the user key.
        self.scan_block_for_key(&data_block, key)
    }

    /// Returns a reference to the parsed index block.
    ///
    /// Callers (e.g., `SsTableIter` in `cravedb`) can create a [`BlockIter`]
    /// over this block to enumerate data block handles in sorted key order.
    pub fn index_block(&self) -> &Block {
        &self.index_block
    }

    /// Read a single data block by its [`BlockHandle`].
    ///
    /// This is the same read-CRC-verify-decode path used by [`Self::get`], but
    /// exposed publicly so iterators can load blocks on demand.
    ///
    /// # Errors
    ///
    /// Returns [`SsTableError`] on I/O failure or CRC / decode error.
    pub async fn read_data_block(&self, handle: BlockHandle) -> Result<Block, SsTableError> {
        Self::read_block_at(&self.file, handle).await
    }

    /// Scan a data block for the first entry matching the lookup key's user
    /// key with a sequence number <= the lookup sequence.
    ///
    /// Iterates through all entries in the block linearly. Since blocks are
    /// small (typically 4 KiB), this is efficient.
    fn scan_block_for_key(
        &self,
        block: &Block,
        lookup_key: &InternalKey,
    ) -> Result<LookupResult, SsTableError> {
        let mut iter = BlockIter::new(block);

        while let Some((found_key_bytes, found_value)) = iter.next_entry() {
            let found_key = InternalKey::decode_from(&found_key_bytes).map_err(|e| {
                SsTableError::Corruption {
                    message: format!("failed to decode key in data block: {e}"),
                }
            })?;

            // Skip entries with different user keys.
            if found_key.user_key != lookup_key.user_key {
                continue;
            }

            // For the entry to be visible, its sequence must be <= lookup
            // sequence.
            if found_key.sequence.get() <= lookup_key.sequence.get() {
                return Ok(match found_key.value_type {
                    ValueType::Put => LookupResult::Found(found_value),
                    ValueType::Delete => LookupResult::Deleted,
                    ValueType::Seek => LookupResult::NotFound,
                });
            }

            // This entry has a higher sequence number — skip it (we want the
            // newest version visible at our sequence).
        }

        Ok(LookupResult::NotFound)
    }

    /// Load the bloom filter from the meta index block.
    async fn load_bloom_filter(
        file: &File,
        meta_index: &Block,
    ) -> Result<Option<BloomFilter>, SsTableError> {
        // Search for "filter.bloom" in the meta index block.
        let Some(handle_bytes) = block_search(meta_index, b"filter.bloom") else {
            return Ok(None);
        };

        let (bloom_handle, _) = BlockHandle::decode_from(&handle_bytes)?;
        let bloom_data = Self::read_raw_block(file, bloom_handle).await?;

        Ok(BloomFilter::from_bytes(bloom_data))
    }

    /// Read a block at the given handle, verify CRC, and decode.
    async fn read_block_at(file: &File, handle: BlockHandle) -> Result<Block, SsTableError> {
        // Block sizes are bounded by target block size (typically 4 KiB),
        // which fits in usize on all supported platforms.
        #[allow(clippy::cast_possible_truncation)]
        let block_size = handle.size as usize;
        let total_size = block_size + BLOCK_TRAILER_SIZE;
        let raw = Self::read_bytes_at(file, handle.offset, total_size).await?;

        let block_data = &raw[..block_size];
        let trailer = &raw[block_size..];

        // Verify CRC: crc32(block_data + compression_byte)
        let compression_byte = trailer[0];
        let stored_crc =
            u32::from_le_bytes(trailer[1..5].try_into().expect("slice is exactly 4 bytes"));

        let mut hasher = crc32fast::Hasher::new();
        hasher.update(block_data);
        hasher.update(&[compression_byte]);
        let computed_crc = hasher.finalize();

        if stored_crc != computed_crc {
            return Err(SsTableError::Corruption {
                message: format!(
                    "block CRC mismatch at offset {}: stored {stored_crc:#010x}, computed \
                     {computed_crc:#010x}",
                    handle.offset
                ),
            });
        }

        let block = decode_block(Bytes::from(block_data.to_vec()))
            .map_err(|e| SsTableError::Block { source: e })?;
        Ok(block)
    }

    /// Read raw block data without the trailer (for bloom filter data).
    async fn read_raw_block(file: &File, handle: BlockHandle) -> Result<Vec<u8>, SsTableError> {
        #[allow(clippy::cast_possible_truncation)]
        let block_size = handle.size as usize;
        let total_size = block_size + BLOCK_TRAILER_SIZE;
        let raw = Self::read_bytes_at(file, handle.offset, total_size).await?;

        let block_data = &raw[..block_size];
        let trailer = &raw[block_size..];

        // Verify CRC.
        let compression_byte = trailer[0];
        let stored_crc =
            u32::from_le_bytes(trailer[1..5].try_into().expect("slice is exactly 4 bytes"));

        let mut hasher = crc32fast::Hasher::new();
        hasher.update(block_data);
        hasher.update(&[compression_byte]);
        let computed_crc = hasher.finalize();

        if stored_crc != computed_crc {
            return Err(SsTableError::Corruption {
                message: format!(
                    "block CRC mismatch at offset {}: stored {stored_crc:#010x}, computed \
                     {computed_crc:#010x}",
                    handle.offset
                ),
            });
        }

        Ok(block_data.to_vec())
    }

    /// Read `size` bytes from the file at the given offset.
    async fn read_bytes_at(file: &File, offset: u64, size: usize) -> Result<Vec<u8>, SsTableError> {
        let buf = vec![0u8; size];
        let result = file.read_exact_at(buf, offset).await;
        result.0.map_err(|e| SsTableError::Io { source: e })?;
        Ok(result.1)
    }
}

/// Construct an index key from the last key of a data block.
///
/// The exact last key is the block's inclusive bytewise upper bound. Using a
/// maximal trailer here would incorrectly route an older-version lookup to the
/// first block for a user key even when its visible version is in a later
/// block.
fn make_index_key(last_key: &[u8]) -> Vec<u8> {
    last_key.to_vec()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::SequenceNumber;

    /// Create a unique temporary directory for a test.
    fn test_dir(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "cravedb_sstable_test_{}_{}",
            std::process::id(),
            name
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// Clean up a test directory.
    fn cleanup(dir: &std::path::Path) {
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Helper to create an InternalKey for a Put entry.
    fn put_key(user_key: &[u8], seq: u64) -> InternalKey {
        InternalKey {
            user_key: user_key.to_vec(),
            sequence: SequenceNumber::new(seq),
            value_type: ValueType::Put,
        }
    }

    /// Helper to create an InternalKey for a Delete entry.
    fn delete_key(user_key: &[u8], seq: u64) -> InternalKey {
        InternalKey {
            user_key: user_key.to_vec(),
            sequence: SequenceNumber::new(seq),
            value_type: ValueType::Delete,
        }
    }

    /// Helper to create a lookup key.
    fn lookup(user_key: &[u8], seq: u64) -> InternalKey {
        InternalKey::lookup_key(user_key.to_vec(), SequenceNumber::new(seq))
    }

    #[compio::test]
    async fn write_read_roundtrip() {
        let dir = test_dir("roundtrip");
        let path = dir.join("test.sst");
        let options = Options::default();

        // Write entries.
        let mut writer = SsTableWriter::create(&path, &options).await.unwrap();
        let entries: Vec<(InternalKey, Vec<u8>)> = vec![
            (put_key(b"apple", 3), b"red".to_vec()),
            (put_key(b"banana", 2), b"yellow".to_vec()),
            (put_key(b"cherry", 1), b"dark_red".to_vec()),
        ];

        for (key, value) in &entries {
            writer.add(key, value).await.unwrap();
        }

        let meta = writer.finish(1).await.unwrap();
        assert_eq!(meta.file_number, 1);
        assert_eq!(meta.entry_count, 3);

        // Read entries back.
        let reader = SsTableReader::open(&path).await.unwrap();

        // Lookup each key.
        let result = reader.get(&lookup(b"apple", 3)).await.unwrap();
        assert_eq!(result, LookupResult::Found(b"red".to_vec()));

        let result = reader.get(&lookup(b"banana", 2)).await.unwrap();
        assert_eq!(result, LookupResult::Found(b"yellow".to_vec()));

        let result = reader.get(&lookup(b"cherry", 1)).await.unwrap();
        assert_eq!(result, LookupResult::Found(b"dark_red".to_vec()));

        // Key that doesn't exist.
        let result = reader.get(&lookup(b"date", 5)).await.unwrap();
        assert_eq!(result, LookupResult::NotFound);

        cleanup(&dir);
    }

    #[compio::test]
    async fn bloom_filter_negative() {
        let dir = test_dir("bloom_neg");
        let path = dir.join("test.sst");
        let options = Options::default();

        let mut writer = SsTableWriter::create(&path, &options).await.unwrap();
        writer.add(&put_key(b"exists", 1), b"val").await.unwrap();
        writer.finish(1).await.unwrap();

        let reader = SsTableReader::open(&path).await.unwrap();

        // Query for a key that was never written — bloom filter should reject.
        let result = reader.get(&lookup(b"not_here", 100)).await.unwrap();
        assert_eq!(result, LookupResult::NotFound);

        cleanup(&dir);
    }

    #[compio::test]
    async fn multi_block_sstable() {
        let dir = test_dir("multi_block");
        let path = dir.join("test.sst");

        // Use a small block size to force multiple data blocks.
        let options = Options {
            block_size: 64,
            ..Options::default()
        };

        let mut writer = SsTableWriter::create(&path, &options).await.unwrap();

        // Write enough entries to span multiple blocks.
        let num_entries = 100u32;
        for i in 0..num_entries {
            let key_bytes = format!("key_{i:05}");
            let val_bytes = format!("value_{i:05}");
            writer
                .add(
                    &put_key(key_bytes.as_bytes(), (i + 1) as u64),
                    val_bytes.as_bytes(),
                )
                .await
                .unwrap();
        }

        let meta = writer.finish(2).await.unwrap();
        assert_eq!(meta.entry_count, num_entries as u64);

        // Verify all entries are readable.
        let reader = SsTableReader::open(&path).await.unwrap();

        for i in 0..num_entries {
            let key_bytes = format!("key_{i:05}");
            let val_bytes = format!("value_{i:05}");
            let result = reader
                .get(&lookup(key_bytes.as_bytes(), (i + 1) as u64))
                .await
                .unwrap();
            assert_eq!(
                result,
                LookupResult::Found(val_bytes.into_bytes()),
                "failed to find key_{i:05}"
            );
        }

        cleanup(&dir);
    }

    #[compio::test]
    async fn deleted_entry() {
        let dir = test_dir("deleted");
        let path = dir.join("test.sst");
        let options = Options::default();

        let mut writer = SsTableWriter::create(&path, &options).await.unwrap();
        // Write a delete tombstone.
        writer.add(&delete_key(b"removed", 5), b"").await.unwrap();
        // Write a normal Put so the file isn't just one entry.
        writer
            .add(&put_key(b"still_here", 3), b"yes")
            .await
            .unwrap();
        writer.finish(1).await.unwrap();

        let reader = SsTableReader::open(&path).await.unwrap();

        let result = reader.get(&lookup(b"removed", 5)).await.unwrap();
        assert_eq!(result, LookupResult::Deleted);

        let result = reader.get(&lookup(b"still_here", 3)).await.unwrap();
        assert_eq!(result, LookupResult::Found(b"yes".to_vec()));

        cleanup(&dir);
    }

    #[compio::test]
    async fn first_last_middle_entries() {
        let dir = test_dir("first_last_mid");
        let path = dir.join("test.sst");
        let options = Options {
            block_size: 128,
            ..Options::default()
        };

        let mut writer = SsTableWriter::create(&path, &options).await.unwrap();

        let keys: Vec<String> = (0..50u32).map(|i| format!("k_{i:04}")).collect();
        for (i, k) in keys.iter().enumerate() {
            writer
                .add(&put_key(k.as_bytes(), (i + 1) as u64), b"v")
                .await
                .unwrap();
        }
        writer.finish(1).await.unwrap();

        let reader = SsTableReader::open(&path).await.unwrap();

        // First entry.
        let result = reader.get(&lookup(b"k_0000", 1)).await.unwrap();
        assert_eq!(result, LookupResult::Found(b"v".to_vec()));

        // Last entry.
        let result = reader.get(&lookup(b"k_0049", 50)).await.unwrap();
        assert_eq!(result, LookupResult::Found(b"v".to_vec()));

        // Middle entry.
        let result = reader.get(&lookup(b"k_0025", 26)).await.unwrap();
        assert_eq!(result, LookupResult::Found(b"v".to_vec()));

        cleanup(&dir);
    }

    #[compio::test]
    async fn versions_spanning_blocks_route_by_full_internal_key() {
        let dir = test_dir("version_block_routing");
        let path = dir.join("test.sst");
        let options = Options {
            block_size: 48,
            ..Options::default()
        };
        let mut writer = SsTableWriter::create(&path, &options).await.unwrap();

        for sequence in (1..=12).rev() {
            let value = format!("value-{sequence}");
            writer
                .add(&put_key(b"same\0key", sequence), value.as_bytes())
                .await
                .unwrap();
        }
        writer
            .add(&put_key(b"same\0key-next", 1), b"next")
            .await
            .unwrap();
        writer.finish(1).await.unwrap();

        let reader = SsTableReader::open(&path).await.unwrap();
        for sequence in 1..=12 {
            let result = reader.get(&lookup(b"same\0key", sequence)).await.unwrap();
            assert_eq!(
                result,
                LookupResult::Found(format!("value-{sequence}").into_bytes()),
            );
        }
        assert_eq!(
            reader.get(&lookup(b"same\0key-next", 1)).await.unwrap(),
            LookupResult::Found(b"next".to_vec()),
        );

        cleanup(&dir);
    }

    #[test]
    fn index_key_is_exact_block_upper_bound() {
        let key = put_key(b"key\0with-prefix", 7);
        let mut encoded = Vec::new();
        key.encode_to(&mut encoded);

        assert_eq!(make_index_key(&encoded), encoded);
    }

    #[compio::test]
    async fn legacy_internal_key_sstable_is_rejected() {
        const LEGACY_FOOTER_MAGIC: u64 = 0x11_45_14_19_19_81_00_00;

        let dir = test_dir("legacy_key_encoding");
        let path = dir.join("test.sst");
        let mut writer = SsTableWriter::create(&path, &Options::default())
            .await
            .unwrap();
        writer.add(&put_key(b"key", 1), b"value").await.unwrap();
        writer.finish(1).await.unwrap();

        let mut data = std::fs::read(&path).unwrap();
        let magic_offset = data.len() - 8;
        data[magic_offset..].copy_from_slice(&LEGACY_FOOTER_MAGIC.to_le_bytes());
        std::fs::write(&path, data).unwrap();

        assert!(matches!(
            SsTableReader::open(&path).await,
            Err(SsTableError::InvalidMagic),
        ));
        cleanup(&dir);
    }

    #[compio::test]
    async fn empty_sstable() {
        let dir = test_dir("empty");
        let path = dir.join("test.sst");
        let options = Options::default();

        let writer = SsTableWriter::create(&path, &options).await.unwrap();
        // Finishing with no entries should fail.
        let result = writer.finish(1).await;
        assert!(result.is_err());

        cleanup(&dir);
    }

    #[compio::test]
    async fn injected_write_failure_is_reported() {
        let dir = test_dir("injected_write");
        let path = dir.join("test.sst");
        let options = Options::default();
        let mut writer = SsTableWriter::create(&path, &options).await.unwrap();
        writer.add(&put_key(b"key", 1), b"value").await.unwrap();

        fault::fail_next_write();
        let error = writer.finish(1).await.unwrap_err();
        assert!(matches!(error, SsTableError::Io { .. }));

        cleanup(&dir);
    }

    #[compio::test]
    async fn injected_sync_failure_prevents_table_publication() {
        let dir = test_dir("injected_sync");
        let path = dir.join("test.sst");
        let options = Options::default();
        let mut writer = SsTableWriter::create(&path, &options).await.unwrap();
        writer.add(&put_key(b"key", 1), b"value").await.unwrap();

        fault::fail_next_sync();
        let error = writer.finish(1).await.unwrap_err();
        assert!(matches!(error, SsTableError::Io { .. }));

        cleanup(&dir);
    }
}
