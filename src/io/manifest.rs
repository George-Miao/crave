//! Manifest file persistence for CraveDB.
//!
//! The manifest records the database's SSTable layout across levels. It uses
//! the same block-based, CRC32-protected record format as the WAL (32 KiB
//! blocks, 7-byte headers with fragmentation). Each logical record contains a
//! [`VersionEdit`] encoded in a tag-value format.
//!
//! # Recovery
//!
//! On startup, [`ManifestReader::recover`] reads all records, finds the last
//! snapshot edit, and replays subsequent edits to reconstruct the current
//! [`Version`].

use std::{
    cmp::Reverse,
    fs::{File as LockFile, OpenOptions as LockOptions, TryLockError},
    path::{Path, PathBuf},
};

use compio::{
    fs::{File, OpenOptions},
    io::AsyncWriteAtExt,
};
use snafu::Snafu;

#[cfg(test)]
pub(crate) mod fault {
    use std::cell::Cell;

    thread_local! {
        static APPEND: Cell<bool> = const { Cell::new(false) };
        static SYNC: Cell<bool> = const { Cell::new(false) };
    }

    /// Fail the next manifest append on this test thread.
    pub(crate) fn fail_next_append() {
        APPEND.with(|fail| fail.set(true));
    }

    /// Fail the next manifest sync on this test thread.
    pub(crate) fn fail_next_sync() {
        SYNC.with(|fail| fail.set(true));
    }

    pub(super) fn take_append() -> bool {
        APPEND.with(|fail| fail.replace(false))
    }

    pub(super) fn take_sync() -> bool {
        SYNC.with(|fail| fail.replace(false))
    }
}

fn injected_append_failure() -> bool {
    #[cfg(test)]
    {
        fault::take_append()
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

fn injected_io_error(operation: &'static str) -> ManifestError {
    ManifestError::Io {
        source: std::io::Error::other(format!("injected manifest {operation} failure")),
    }
}

use crate::{
    sstable::SsTableMeta,
    types::{InternalKey, SequenceNumber},
};

/// Block size for the record format (32 KiB).
const BLOCK_SIZE: usize = 32 * 1024;

/// Record header size: CRC32(4) + Length(2) + Type(1) = 7 bytes.
const HEADER_SIZE: usize = 7;

/// Default number of levels in the LSM tree.
const DEFAULT_MAX_LEVELS: usize = 7;

/// Physical record type discriminant.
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

/// Tag for a new file entry.
const TAG_NEW_FILE: u8 = 1;
/// Tag for a deleted file entry.
const TAG_DELETE_FILE: u8 = 2;
/// Tag for last sequence number.
const TAG_LAST_SEQUENCE: u8 = 3;
/// Tag for next file number.
const TAG_NEXT_FILE_NUMBER: u8 = 4;
/// Tag for current log number.
const TAG_LOG_NUMBER: u8 = 5;
/// Tag for previous log number.
const TAG_PREV_LOG_NUMBER: u8 = 6;
/// Tag marking this edit as a full snapshot.
const TAG_SNAPSHOT: u8 = 7;

/// Errors that can occur during manifest operations.
#[derive(Debug, Snafu)]
pub enum ManifestError {
    /// An I/O operation failed.
    #[snafu(display("manifest I/O error: {source}"))]
    Io {
        /// The underlying I/O error.
        source: std::io::Error,
    },

    /// Another process or handle owns the database directory.
    #[snafu(display("database is already open: {}", path.display()))]
    AlreadyOpen {
        /// Database directory that is already owned.
        path: PathBuf,
    },

    /// Data corruption was detected.
    #[snafu(display("manifest corruption: {message}"))]
    Corruption {
        /// Description of the corruption.
        message: String,
    },

    /// CRC checksum mismatch.
    #[snafu(display("manifest checksum mismatch at offset {offset}"))]
    ChecksumMismatch {
        /// Byte offset where the mismatch was detected.
        offset: usize,
    },

    /// No snapshot record found during recovery.
    #[snafu(display("no snapshot found in manifest"))]
    NoSnapshot,

    /// The writer cannot be used because an earlier append or sync failed.
    #[snafu(display("manifest writer is poisoned after an earlier I/O failure"))]
    Poisoned,
}

/// Exclusive ownership of a database directory.
///
/// The persistent `LOCK` file is only an inode on which the operating system
/// holds an advisory lock. Its presence alone does not imply ownership.
#[derive(Debug)]
pub(crate) struct StoreLock {
    _file: LockFile,
}

impl StoreLock {
    /// Acquire exclusive ownership of `path` until this value is dropped.
    pub(crate) fn acquire(path: &Path) -> Result<Self, ManifestError> {
        let lock_path = path.join("LOCK");
        let file = LockOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(lock_path)
            .map_err(|source| ManifestError::Io { source })?;

        match file.try_lock() {
            Ok(()) => Ok(Self { _file: file }),
            Err(TryLockError::WouldBlock) => Err(ManifestError::AlreadyOpen {
                path: path.to_path_buf(),
            }),
            Err(TryLockError::Error(source)) => Err(ManifestError::Io { source }),
        }
    }
}

/// A point-in-time snapshot of the database's SSTable layout.
///
/// Contains the SSTable files at each level plus metadata needed to continue
/// normal operation (file numbering, sequence numbers, WAL references).
#[derive(Debug, Clone)]
pub struct Version {
    /// SSTables at each level. L0 ordered by file number desc, L1+ by
    /// smallest_key.
    pub levels: Vec<Vec<SsTableMeta>>,
    /// Next file number to assign.
    pub next_file_number: u64,
    /// Current sequence number.
    pub last_sequence: SequenceNumber,
    /// WAL file number for the current memtable.
    pub log_number: u64,
    /// WAL file number for immutable memtable being flushed (0 if none).
    pub prev_log_number: u64,
}

impl Version {
    /// Create an empty version with the given number of levels.
    pub fn new(max_levels: usize) -> Self {
        Self {
            levels: vec![Vec::new(); max_levels],
            next_file_number: 1,
            last_sequence: SequenceNumber::new(1),
            log_number: 0,
            prev_log_number: 0,
        }
    }

    /// Apply a [`VersionEdit`] to produce a new version.
    ///
    /// If the edit is a snapshot, the resulting version is built entirely from
    /// the edit's contents. Otherwise, the edit's changes are applied
    /// incrementally to a clone of `self`.
    pub fn apply(&self, edit: &VersionEdit) -> Self {
        if edit.is_snapshot {
            return Self::from_snapshot_edit(edit);
        }

        let mut new = self.clone();

        // Apply metadata updates.
        if let Some(seq) = edit.last_sequence {
            new.last_sequence = seq;
        }
        if let Some(n) = edit.next_file_number {
            new.next_file_number = n;
        }
        if let Some(n) = edit.log_number {
            new.log_number = n;
        }
        if let Some(n) = edit.prev_log_number {
            new.prev_log_number = n;
        }

        // Remove deleted files.
        for &(level, file_number) in &edit.deleted_files {
            if level < new.levels.len() {
                new.levels[level].retain(|m| m.file_number != file_number);
            }
        }

        // Add new files.
        for (level, meta) in &edit.new_files {
            let level = *level;
            // Ensure level exists.
            while new.levels.len() <= level {
                new.levels.push(Vec::new());
            }
            new.levels[level].push(meta.clone());
        }

        // Sort: L0 by file_number desc, L1+ by smallest_key.
        if !new.levels.is_empty() {
            new.levels[0].sort_by_key(|m| Reverse(m.file_number));
        }
        for level_files in new.levels.iter_mut().skip(1) {
            level_files.sort_by(|a, b| a.smallest_key.cmp(&b.smallest_key));
        }

        new
    }

    /// Create a [`VersionEdit`] that is a full snapshot of this version.
    ///
    /// The resulting edit, when applied to any base version, will reproduce
    /// exactly this version's state.
    pub fn to_snapshot_edit(&self) -> VersionEdit {
        let mut edit = VersionEdit {
            is_snapshot: true,
            last_sequence: Some(self.last_sequence),
            next_file_number: Some(self.next_file_number),
            log_number: Some(self.log_number),
            prev_log_number: Some(self.prev_log_number),
            ..Default::default()
        };

        for (level, files) in self.levels.iter().enumerate() {
            for meta in files {
                edit.new_files.push((level, meta.clone()));
            }
        }

        edit
    }

    /// Construct a version from a snapshot edit.
    fn from_snapshot_edit(edit: &VersionEdit) -> Self {
        let max_levels = edit
            .new_files
            .iter()
            .map(|(l, _)| *l + 1)
            .max()
            .unwrap_or(DEFAULT_MAX_LEVELS)
            .max(DEFAULT_MAX_LEVELS);

        let mut levels = vec![Vec::new(); max_levels];
        for (level, meta) in &edit.new_files {
            levels[*level].push(meta.clone());
        }

        // Sort: L0 by file_number desc, L1+ by smallest_key.
        if !levels.is_empty() {
            levels[0].sort_by_key(|m| Reverse(m.file_number));
        }
        for level_files in levels.iter_mut().skip(1) {
            level_files.sort_by(|a, b| a.smallest_key.cmp(&b.smallest_key));
        }

        Self {
            levels,
            next_file_number: edit.next_file_number.unwrap_or(1),
            last_sequence: edit.last_sequence.unwrap_or(SequenceNumber::new(1)),
            log_number: edit.log_number.unwrap_or(0),
            prev_log_number: edit.prev_log_number.unwrap_or(0),
        }
    }
}

/// A set of changes to apply to a [`Version`].
///
/// Each edit is serialized as a sequence of tag-value pairs and stored as a
/// single logical record in the manifest file.
#[derive(Debug, Clone, Default)]
pub struct VersionEdit {
    /// New SSTable files to add: `(level, metadata)`.
    pub new_files: Vec<(usize, SsTableMeta)>,
    /// Files to remove: `(level, file_number)`.
    pub deleted_files: Vec<(usize, u64)>,
    /// Updated last sequence number.
    pub last_sequence: Option<SequenceNumber>,
    /// Updated next file number.
    pub next_file_number: Option<u64>,
    /// Updated WAL log number.
    pub log_number: Option<u64>,
    /// Updated previous WAL log number.
    pub prev_log_number: Option<u64>,
    /// If true, this edit is a full snapshot of the database state.
    pub is_snapshot: bool,
}

impl VersionEdit {
    /// Encode this edit into a byte buffer using the tag-value format.
    ///
    /// See module-level documentation for the tag definitions.
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::new();

        if self.is_snapshot {
            buf.push(TAG_SNAPSHOT);
        }

        if let Some(seq) = self.last_sequence {
            buf.push(TAG_LAST_SEQUENCE);
            buf.extend_from_slice(&seq.get().to_le_bytes());
        }

        if let Some(n) = self.next_file_number {
            buf.push(TAG_NEXT_FILE_NUMBER);
            buf.extend_from_slice(&n.to_le_bytes());
        }

        if let Some(n) = self.log_number {
            buf.push(TAG_LOG_NUMBER);
            buf.extend_from_slice(&n.to_le_bytes());
        }

        if let Some(n) = self.prev_log_number {
            buf.push(TAG_PREV_LOG_NUMBER);
            buf.extend_from_slice(&n.to_le_bytes());
        }

        for (level, meta) in &self.new_files {
            buf.push(TAG_NEW_FILE);
            // Level number is bounded by MAX_LEVELS (small constant), fits in u32.
            #[allow(clippy::cast_possible_truncation)]
            buf.extend_from_slice(&(*level as u32).to_le_bytes());
            buf.extend_from_slice(&meta.file_number.to_le_bytes());
            buf.extend_from_slice(&meta.file_size.to_le_bytes());

            // Encode smallest key.
            let mut key_buf = Vec::new();
            meta.smallest_key.encode_to(&mut key_buf);
            // Encoded key length is bounded by key size limits, fits in u32.
            #[allow(clippy::cast_possible_truncation)]
            buf.extend_from_slice(&(key_buf.len() as u32).to_le_bytes());
            buf.extend_from_slice(&key_buf);

            // Encode largest key.
            key_buf.clear();
            meta.largest_key.encode_to(&mut key_buf);
            #[allow(clippy::cast_possible_truncation)]
            buf.extend_from_slice(&(key_buf.len() as u32).to_le_bytes());
            buf.extend_from_slice(&key_buf);

            buf.extend_from_slice(&meta.entry_count.to_le_bytes());
        }

        for &(level, file_number) in &self.deleted_files {
            buf.push(TAG_DELETE_FILE);
            #[allow(clippy::cast_possible_truncation)]
            buf.extend_from_slice(&(level as u32).to_le_bytes());
            buf.extend_from_slice(&file_number.to_le_bytes());
        }

        buf
    }

    /// Decode a [`VersionEdit`] from a byte buffer.
    ///
    /// # Errors
    ///
    /// Returns [`ManifestError::Corruption`] if the data is malformed.
    pub fn decode(data: &[u8]) -> Result<Self, ManifestError> {
        let mut edit = Self::default();
        let mut offset = 0;

        while offset < data.len() {
            let tag = data[offset];
            offset += 1;

            match tag {
                TAG_SNAPSHOT => {
                    edit.is_snapshot = true;
                }
                TAG_LAST_SEQUENCE => {
                    let val = read_u64(data, &mut offset)?;
                    edit.last_sequence = Some(SequenceNumber::new(val));
                }
                TAG_NEXT_FILE_NUMBER => {
                    let val = read_u64(data, &mut offset)?;
                    edit.next_file_number = Some(val);
                }
                TAG_LOG_NUMBER => {
                    let val = read_u64(data, &mut offset)?;
                    edit.log_number = Some(val);
                }
                TAG_PREV_LOG_NUMBER => {
                    let val = read_u64(data, &mut offset)?;
                    edit.prev_log_number = Some(val);
                }
                TAG_NEW_FILE => {
                    let level = read_u32(data, &mut offset)? as usize;
                    let file_number = read_u64(data, &mut offset)?;
                    let file_size = read_u64(data, &mut offset)?;

                    let smallest_key_len = read_u32(data, &mut offset)? as usize;
                    let smallest_key = read_internal_key(data, &mut offset, smallest_key_len)?;

                    let largest_key_len = read_u32(data, &mut offset)? as usize;
                    let largest_key = read_internal_key(data, &mut offset, largest_key_len)?;

                    let entry_count = read_u64(data, &mut offset)?;

                    edit.new_files.push((
                        level,
                        SsTableMeta {
                            file_number,
                            file_size,
                            smallest_key,
                            largest_key,
                            entry_count,
                        },
                    ));
                }
                TAG_DELETE_FILE => {
                    let level = read_u32(data, &mut offset)? as usize;
                    let file_number = read_u64(data, &mut offset)?;
                    edit.deleted_files.push((level, file_number));
                }
                _ => {
                    return Err(ManifestError::Corruption {
                        message: format!("unknown tag {tag} at offset {}", offset - 1),
                    });
                }
            }
        }

        Ok(edit)
    }
}

/// Read a little-endian u32 from `data` at `offset`, advancing `offset`.
fn read_u32(data: &[u8], offset: &mut usize) -> Result<u32, ManifestError> {
    if *offset + 4 > data.len() {
        return Err(ManifestError::Corruption {
            message: format!("truncated u32 at offset {offset}"),
        });
    }
    let val = u32::from_le_bytes(
        data[*offset..*offset + 4]
            .try_into()
            .expect("slice is exactly 4 bytes"),
    );
    *offset += 4;
    Ok(val)
}

/// Read a little-endian u64 from `data` at `offset`, advancing `offset`.
fn read_u64(data: &[u8], offset: &mut usize) -> Result<u64, ManifestError> {
    if *offset + 8 > data.len() {
        return Err(ManifestError::Corruption {
            message: format!("truncated u64 at offset {offset}"),
        });
    }
    let val = u64::from_le_bytes(
        data[*offset..*offset + 8]
            .try_into()
            .expect("slice is exactly 8 bytes"),
    );
    *offset += 8;
    Ok(val)
}

/// Read and decode an [`InternalKey`] of the given length from `data`.
fn read_internal_key(
    data: &[u8],
    offset: &mut usize,
    len: usize,
) -> Result<InternalKey, ManifestError> {
    if *offset + len > data.len() {
        return Err(ManifestError::Corruption {
            message: format!("truncated internal key at offset {offset}, need {len} bytes"),
        });
    }
    let key_data = &data[*offset..*offset + len];
    *offset += len;
    InternalKey::decode_from(key_data).map_err(|e| ManifestError::Corruption {
        message: format!("invalid internal key: {e}"),
    })
}

/// Writes version edits to a manifest file using the block-based record format.
///
/// The manifest file uses the same physical record format as the WAL (32 KiB
/// blocks, 7-byte CRC-protected headers, fragmentation across block
/// boundaries).
///
/// # Concurrency
///
/// `ManifestWriter` is NOT thread-safe and assumes a single writer.
pub struct ManifestWriter {
    /// The underlying file handle.
    file: File,
    /// Current absolute write position in the file.
    file_offset: u64,
    /// Current offset within the current 32 KiB block.
    block_offset: usize,
    /// Whether an append or sync failure made the file tail uncertain.
    poisoned: bool,
}

impl std::fmt::Debug for ManifestWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ManifestWriter")
            .field("file_offset", &self.file_offset)
            .field("block_offset", &self.block_offset)
            .field("poisoned", &self.poisoned)
            .finish_non_exhaustive()
    }
}

impl ManifestWriter {
    /// Create a new manifest file, writing the initial version as a snapshot.
    ///
    /// The file is created exclusively (fails if it already exists).
    ///
    /// # Errors
    ///
    /// Returns [`ManifestError::Io`] if the file cannot be created or written.
    pub async fn create(path: impl AsRef<Path>, initial: &Version) -> Result<Self, ManifestError> {
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(path)
            .await
            .map_err(|e| ManifestError::Io { source: e })?;

        let mut writer = Self {
            file,
            file_offset: 0,
            block_offset: 0,
            poisoned: false,
        };

        let snapshot_edit = initial.to_snapshot_edit();
        writer.add_edit(&snapshot_edit).await?;

        Ok(writer)
    }

    /// Open an existing manifest file for appending.
    ///
    /// The writer positions itself at the end of the file, computing the
    /// correct block offset.
    ///
    /// # Errors
    ///
    /// Returns [`ManifestError::Io`] if the file cannot be opened or its
    /// metadata cannot be read.
    pub async fn open_existing(path: impl AsRef<Path>) -> Result<Self, ManifestError> {
        let file = OpenOptions::new()
            .write(true)
            .open(path)
            .await
            .map_err(|e| ManifestError::Io { source: e })?;

        let metadata = file
            .metadata()
            .await
            .map_err(|e| ManifestError::Io { source: e })?;
        let file_size = metadata.len();

        Ok(Self {
            file,
            file_offset: file_size,
            // File size modulo BLOCK_SIZE always fits in usize.
            #[allow(clippy::cast_possible_truncation)]
            block_offset: (file_size as usize) % BLOCK_SIZE,
            poisoned: false,
        })
    }

    /// Append a version edit to the manifest file.
    ///
    /// The edit is encoded and written as one or more physical records.
    ///
    /// # Errors
    ///
    /// Returns [`ManifestError::Io`] if the write fails.
    pub async fn add_edit(&mut self, edit: &VersionEdit) -> Result<(), ManifestError> {
        if self.poisoned {
            return Err(ManifestError::Poisoned);
        }
        if injected_append_failure() {
            self.poisoned = true;
            return Err(injected_io_error("append"));
        }

        let payload = edit.encode();
        if let Err(error) = self.emit_record(&payload).await {
            self.poisoned = true;
            return Err(error);
        }
        Ok(())
    }

    /// Compact the manifest by appending a full snapshot of the current
    /// version.
    ///
    /// The [`ManifestReader`] scans for the last snapshot record and replays
    /// only subsequent edits, so appending a snapshot makes future recovery
    /// faster by allowing the reader to skip all prior records.
    ///
    /// The file grows but never shrinks. Truncation is not performed because
    /// the same inode (and any associated flock) must be preserved. If a crash
    /// occurs after the snapshot is synced, recovery still works because it
    /// finds the latest snapshot.
    ///
    /// # Errors
    ///
    /// Returns [`ManifestError::Io`] if the write or sync fails.
    pub async fn compact(&mut self, current: &Version) -> Result<(), ManifestError> {
        let snapshot_edit = current.to_snapshot_edit();
        self.add_edit(&snapshot_edit).await?;
        self.sync().await?;
        Ok(())
    }

    /// Sync the manifest file to disk.
    ///
    /// # Errors
    ///
    /// Returns [`ManifestError::Io`] if the sync fails.
    pub async fn sync(&mut self) -> Result<(), ManifestError> {
        if self.poisoned {
            return Err(ManifestError::Poisoned);
        }
        if injected_sync_failure() {
            self.poisoned = true;
            return Err(injected_io_error("sync"));
        }

        if let Err(source) = self.file.sync_data().await {
            self.poisoned = true;
            return Err(ManifestError::Io { source });
        }
        Ok(())
    }

    /// Write a payload as one or more physical records, fragmenting across
    /// blocks as needed.
    async fn emit_record(&mut self, payload: &[u8]) -> Result<(), ManifestError> {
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
    async fn write_bytes(&mut self, data: &[u8]) -> Result<(), ManifestError> {
        let buf = data.to_vec();
        let len = buf.len();
        let pos = self.file_offset;

        let result = self.file.write_all_at(buf, pos).await;
        result.0.map_err(|e| ManifestError::Io { source: e })?;

        self.file_offset += len as u64;
        self.block_offset += len;
        if self.block_offset >= BLOCK_SIZE {
            self.block_offset %= BLOCK_SIZE;
        }

        Ok(())
    }
}

/// Reads a manifest file and reconstructs the current [`Version`].
///
/// The reader loads the entire manifest into memory, parses all records,
/// identifies the last snapshot, and replays subsequent edits.
#[derive(Debug)]
pub struct ManifestReader;

impl ManifestReader {
    /// Read all version edits from a manifest file and reconstruct the current
    /// [`Version`].
    ///
    /// Scans for the last edit with `is_snapshot = true`, constructs a base
    /// version from it, then applies all subsequent edits in order.
    ///
    /// # Errors
    ///
    /// Returns [`ManifestError`] on I/O failure, corruption, checksum mismatch,
    /// or if no snapshot record is found.
    pub async fn recover(path: impl AsRef<Path>) -> Result<Version, ManifestError> {
        let data = compio::fs::read(path)
            .await
            .map_err(|e| ManifestError::Io { source: e })?;

        let payloads = read_payloads(&data)?;

        let mut edits = Vec::with_capacity(payloads.len());
        for payload in &payloads {
            edits.push(VersionEdit::decode(payload)?);
        }

        // Find the last snapshot edit.
        let snapshot_idx = edits
            .iter()
            .rposition(|e| e.is_snapshot)
            .ok_or(ManifestError::NoSnapshot)?;

        // Build base version from the snapshot edit.
        let mut version = Version::from_snapshot_edit(&edits[snapshot_idx]);

        // Apply subsequent edits.
        for edit in &edits[snapshot_idx + 1..] {
            version = version.apply(edit);
        }

        Ok(version)
    }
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

/// Read all physical records from raw file data and reassemble fragmented
/// logical payloads.
fn read_payloads(data: &[u8]) -> Result<Vec<Vec<u8>>, ManifestError> {
    let mut payloads = Vec::new();
    let mut current_payload: Option<Vec<u8>> = None;
    let mut offset = 0;

    while offset < data.len() {
        let block_start = (offset / BLOCK_SIZE) * BLOCK_SIZE;
        let block_remaining = BLOCK_SIZE - (offset - block_start);

        // If we can't fit a header in the remaining block space, skip to next
        // block.
        if block_remaining < HEADER_SIZE {
            offset = block_start + BLOCK_SIZE;
            continue;
        }

        // Check if there's enough data for a header.
        if offset + HEADER_SIZE > data.len() {
            break;
        }

        let header = &data[offset..offset + HEADER_SIZE];
        let stored_crc = u32::from_le_bytes([header[0], header[1], header[2], header[3]]);
        let length = u16::from_le_bytes([header[4], header[5]]) as usize;
        let type_byte = header[6];

        // A zero-length record with zero type is treated as padding.
        if type_byte == 0 && length == 0 {
            offset = block_start + BLOCK_SIZE;
            continue;
        }

        let record_type =
            RecordType::from_u8(type_byte).ok_or_else(|| ManifestError::Corruption {
                message: format!("invalid record type {type_byte} at offset {offset}"),
            })?;

        // Verify we have enough data for the payload.
        if offset + HEADER_SIZE + length > data.len() {
            return Err(ManifestError::Corruption {
                message: format!(
                    "truncated record at offset {offset}: need {} bytes but only {} available",
                    HEADER_SIZE + length,
                    data.len() - offset
                ),
            });
        }

        let payload_slice = &data[offset + HEADER_SIZE..offset + HEADER_SIZE + length];

        // Verify CRC: checksum covers type byte + payload.
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&[type_byte]);
        hasher.update(payload_slice);
        let computed_crc = hasher.finalize();

        if computed_crc != stored_crc {
            return Err(ManifestError::ChecksumMismatch { offset });
        }

        match record_type {
            RecordType::Full => {
                if current_payload.is_some() {
                    return Err(ManifestError::Corruption {
                        message: format!(
                            "Full record at offset {offset} while assembling a fragment"
                        ),
                    });
                }
                payloads.push(payload_slice.to_vec());
            }
            RecordType::First => {
                if current_payload.is_some() {
                    return Err(ManifestError::Corruption {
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
                    .ok_or_else(|| ManifestError::Corruption {
                        message: format!(
                            "Middle record at offset {offset} without preceding First"
                        ),
                    })?;
                buf.extend_from_slice(payload_slice);
            }
            RecordType::Last => {
                let mut buf = current_payload
                    .take()
                    .ok_or_else(|| ManifestError::Corruption {
                        message: format!("Last record at offset {offset} without preceding First"),
                    })?;
                buf.extend_from_slice(payload_slice);
                payloads.push(buf);
            }
        }

        offset += HEADER_SIZE + length;
    }

    if current_payload.is_some() {
        return Err(ManifestError::Corruption {
            message: "incomplete fragmented record at end of file".to_string(),
        });
    }

    Ok(payloads)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::ValueType;

    /// Create a unique temporary directory for a test.
    fn test_dir(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "cravedb_manifest_test_{}_{}",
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

    /// Helper to create a test SsTableMeta.
    fn make_meta(file_number: u64, smallest: &[u8], largest: &[u8]) -> SsTableMeta {
        SsTableMeta {
            file_number,
            file_size: file_number * 1000,
            smallest_key: InternalKey {
                user_key: smallest.to_vec(),
                sequence: SequenceNumber::new(1),
                value_type: ValueType::Put,
            },
            largest_key: InternalKey {
                user_key: largest.to_vec(),
                sequence: SequenceNumber::new(1),
                value_type: ValueType::Put,
            },
            entry_count: file_number * 10,
        }
    }

    #[test]
    fn version_edit_encode_decode_roundtrip() {
        let edit = VersionEdit {
            new_files: vec![
                (0, make_meta(1, b"aaa", b"ccc")),
                (1, make_meta(2, b"ddd", b"fff")),
            ],
            deleted_files: vec![(0, 5), (1, 3)],
            last_sequence: Some(SequenceNumber::new(42)),
            next_file_number: Some(10),
            log_number: Some(7),
            prev_log_number: Some(6),
            is_snapshot: true,
        };

        let encoded = edit.encode();
        let decoded = VersionEdit::decode(&encoded).unwrap();

        assert_eq!(decoded.is_snapshot, edit.is_snapshot);
        assert_eq!(decoded.last_sequence.unwrap().get(), 42);
        assert_eq!(decoded.next_file_number, edit.next_file_number);
        assert_eq!(decoded.log_number, edit.log_number);
        assert_eq!(decoded.prev_log_number, edit.prev_log_number);
        assert_eq!(decoded.new_files.len(), 2);
        assert_eq!(decoded.deleted_files.len(), 2);

        // Verify file metadata.
        assert_eq!(decoded.new_files[0].0, 0);
        assert_eq!(decoded.new_files[0].1.file_number, 1);
        assert_eq!(decoded.new_files[0].1.smallest_key.user_key, b"aaa");
        assert_eq!(decoded.new_files[0].1.largest_key.user_key, b"ccc");
        assert_eq!(decoded.new_files[1].0, 1);
        assert_eq!(decoded.new_files[1].1.file_number, 2);

        assert_eq!(decoded.deleted_files[0], (0, 5));
        assert_eq!(decoded.deleted_files[1], (1, 3));
    }

    #[test]
    fn version_edit_empty_roundtrip() {
        let edit = VersionEdit::default();
        let encoded = edit.encode();
        let decoded = VersionEdit::decode(&encoded).unwrap();

        assert!(!decoded.is_snapshot);
        assert!(decoded.new_files.is_empty());
        assert!(decoded.deleted_files.is_empty());
        assert!(decoded.last_sequence.is_none());
        assert!(decoded.next_file_number.is_none());
        assert!(decoded.log_number.is_none());
        assert!(decoded.prev_log_number.is_none());
    }

    #[test]
    fn version_apply_new_and_deleted_files() {
        let mut version = Version::new(DEFAULT_MAX_LEVELS);
        version.levels[0].push(make_meta(1, b"a", b"c"));
        version.levels[0].push(make_meta(2, b"d", b"f"));
        version.levels[1].push(make_meta(3, b"a", b"z"));

        let edit = VersionEdit {
            new_files: vec![(0, make_meta(4, b"g", b"i"))],
            deleted_files: vec![(0, 1), (1, 3)],
            last_sequence: Some(SequenceNumber::new(100)),
            next_file_number: Some(5),
            ..Default::default()
        };

        let new_version = version.apply(&edit);

        // L0: file 2 and 4 remain (file 1 deleted), sorted by file_number desc.
        assert_eq!(new_version.levels[0].len(), 2);
        assert_eq!(new_version.levels[0][0].file_number, 4);
        assert_eq!(new_version.levels[0][1].file_number, 2);

        // L1: file 3 deleted.
        assert!(new_version.levels[1].is_empty());

        assert_eq!(new_version.last_sequence.get(), 100);
        assert_eq!(new_version.next_file_number, 5);
    }

    #[test]
    fn version_to_snapshot_edit_roundtrip() {
        let mut version = Version::new(DEFAULT_MAX_LEVELS);
        version.levels[0].push(make_meta(1, b"a", b"c"));
        version.levels[1].push(make_meta(2, b"d", b"f"));
        version.last_sequence = SequenceNumber::new(50);
        version.next_file_number = 3;
        version.log_number = 2;
        version.prev_log_number = 1;

        let snapshot_edit = version.to_snapshot_edit();
        assert!(snapshot_edit.is_snapshot);

        let recovered = Version::from_snapshot_edit(&snapshot_edit);
        assert_eq!(recovered.levels[0].len(), 1);
        assert_eq!(recovered.levels[0][0].file_number, 1);
        assert_eq!(recovered.levels[1].len(), 1);
        assert_eq!(recovered.levels[1][0].file_number, 2);
        assert_eq!(recovered.last_sequence.get(), 50);
        assert_eq!(recovered.next_file_number, 3);
        assert_eq!(recovered.log_number, 2);
        assert_eq!(recovered.prev_log_number, 1);
    }

    #[compio::test]
    async fn create_and_recover() {
        let dir = test_dir("create_recover");
        let path = dir.join("MANIFEST");

        let mut version = Version::new(DEFAULT_MAX_LEVELS);
        version.levels[0].push(make_meta(1, b"aaa", b"zzz"));
        version.last_sequence = SequenceNumber::new(10);
        version.next_file_number = 2;
        version.log_number = 1;

        let mut writer = ManifestWriter::create(&path, &version).await.unwrap();
        writer.sync().await.unwrap();
        drop(writer);

        let recovered = ManifestReader::recover(&path).await.unwrap();
        assert_eq!(recovered.levels[0].len(), 1);
        assert_eq!(recovered.levels[0][0].file_number, 1);
        assert_eq!(recovered.levels[0][0].smallest_key.user_key, b"aaa");
        assert_eq!(recovered.levels[0][0].largest_key.user_key, b"zzz");
        assert_eq!(recovered.last_sequence.get(), 10);
        assert_eq!(recovered.next_file_number, 2);
        assert_eq!(recovered.log_number, 1);

        cleanup(&dir);
    }

    #[compio::test]
    async fn add_edits_and_recover() {
        let dir = test_dir("add_edits");
        let path = dir.join("MANIFEST");

        let version = Version::new(DEFAULT_MAX_LEVELS);
        let mut writer = ManifestWriter::create(&path, &version).await.unwrap();

        // Add a few edits.
        let edit1 = VersionEdit {
            new_files: vec![(0, make_meta(1, b"a", b"m"))],
            last_sequence: Some(SequenceNumber::new(5)),
            next_file_number: Some(2),
            log_number: Some(1),
            ..Default::default()
        };
        writer.add_edit(&edit1).await.unwrap();

        let edit2 = VersionEdit {
            new_files: vec![(0, make_meta(2, b"n", b"z"))],
            last_sequence: Some(SequenceNumber::new(10)),
            next_file_number: Some(3),
            ..Default::default()
        };
        writer.add_edit(&edit2).await.unwrap();
        writer.sync().await.unwrap();
        drop(writer);

        let recovered = ManifestReader::recover(&path).await.unwrap();
        // Should have both files in L0.
        assert_eq!(recovered.levels[0].len(), 2);
        // Sorted by file_number desc.
        assert_eq!(recovered.levels[0][0].file_number, 2);
        assert_eq!(recovered.levels[0][1].file_number, 1);
        assert_eq!(recovered.last_sequence.get(), 10);
        assert_eq!(recovered.next_file_number, 3);
        assert_eq!(recovered.log_number, 1);

        cleanup(&dir);
    }

    #[compio::test]
    async fn snapshot_recovery() {
        let dir = test_dir("snapshot_recovery");
        let path = dir.join("MANIFEST");

        // Create initial manifest with an empty version.
        let version = Version::new(DEFAULT_MAX_LEVELS);
        let mut writer = ManifestWriter::create(&path, &version).await.unwrap();

        // Add some edits.
        let edit1 = VersionEdit {
            new_files: vec![(0, make_meta(1, b"a", b"m"))],
            last_sequence: Some(SequenceNumber::new(5)),
            next_file_number: Some(2),
            ..Default::default()
        };
        writer.add_edit(&edit1).await.unwrap();

        // Write a new snapshot (simulating compaction checkpoint).
        let mut checkpoint = Version::new(DEFAULT_MAX_LEVELS);
        checkpoint.levels[1].push(make_meta(3, b"a", b"z"));
        checkpoint.last_sequence = SequenceNumber::new(20);
        checkpoint.next_file_number = 4;
        checkpoint.log_number = 3;
        let snapshot_edit = checkpoint.to_snapshot_edit();
        writer.add_edit(&snapshot_edit).await.unwrap();

        // Add more edits after the snapshot.
        let edit3 = VersionEdit {
            new_files: vec![(0, make_meta(4, b"b", b"c"))],
            last_sequence: Some(SequenceNumber::new(25)),
            next_file_number: Some(5),
            ..Default::default()
        };
        writer.add_edit(&edit3).await.unwrap();
        writer.sync().await.unwrap();
        drop(writer);

        // Recovery should start from the second snapshot, not the initial one.
        let recovered = ManifestReader::recover(&path).await.unwrap();
        // L1 has file 3 from the snapshot.
        assert_eq!(recovered.levels[1].len(), 1);
        assert_eq!(recovered.levels[1][0].file_number, 3);
        // L0 has file 4 from edit after snapshot.
        assert_eq!(recovered.levels[0].len(), 1);
        assert_eq!(recovered.levels[0][0].file_number, 4);
        // File 1 from before snapshot should NOT be present.
        assert_eq!(recovered.last_sequence.get(), 25);
        assert_eq!(recovered.next_file_number, 5);
        assert_eq!(recovered.log_number, 3);

        cleanup(&dir);
    }

    #[test]
    fn decode_invalid_tag_returns_error() {
        let data = [255u8]; // Unknown tag.
        let result = VersionEdit::decode(&data);
        assert!(result.is_err());
    }

    #[test]
    fn decode_truncated_data_returns_error() {
        // TAG_LAST_SEQUENCE followed by only 4 bytes (need 8).
        let mut data = vec![TAG_LAST_SEQUENCE];
        data.extend_from_slice(&[0u8; 4]);
        let result = VersionEdit::decode(&data);
        assert!(result.is_err());
    }

    #[compio::test]
    async fn append_failure_poisons_manifest_writer() {
        let dir = test_dir("append_failure");
        let path = dir.join("MANIFEST");
        let version = Version::new(DEFAULT_MAX_LEVELS);
        let mut writer = ManifestWriter::create(&path, &version).await.unwrap();

        fault::fail_next_append();
        let error = writer.add_edit(&VersionEdit::default()).await.unwrap_err();
        assert!(matches!(error, ManifestError::Io { .. }));
        let error = writer.add_edit(&VersionEdit::default()).await.unwrap_err();
        assert!(matches!(error, ManifestError::Poisoned));

        cleanup(&dir);
    }

    #[compio::test]
    async fn sync_failure_poisons_manifest_writer() {
        let dir = test_dir("sync_failure");
        let path = dir.join("MANIFEST");
        let version = Version::new(DEFAULT_MAX_LEVELS);
        let mut writer = ManifestWriter::create(&path, &version).await.unwrap();

        fault::fail_next_sync();
        let error = writer.sync().await.unwrap_err();
        assert!(matches!(error, ManifestError::Io { .. }));
        let error = writer.sync().await.unwrap_err();
        assert!(matches!(error, ManifestError::Poisoned));

        cleanup(&dir);
    }
}
