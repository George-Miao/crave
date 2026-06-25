# Write-Ahead Log (WAL)

## Purpose

The WAL ensures durability. Every write is appended to the WAL *before* being applied to the memtable. On crash recovery, the WAL is replayed to reconstruct the memtable state.

## Format

The WAL uses a simple record-based format inspired by LevelDB:

```mermaid
---
title: WAL File
---
packet-beta
  0-15: "Record 0"
  16-31: "Record 1"
  32-47: "Record 2"
  48-63: "..."
```

### Record Format

```mermaid
---
title: Record Format
---
packet-beta
  0-31: "CRC32 (4 bytes)"
  32-47: "Length (2)"
  48-55: "Type (1)"
  56-95: "Payload (Length bytes)"
```

- **CRC32** (4 bytes): Checksum of Type + Payload
- **Length** (2 bytes, little-endian): Length of payload
- **Type** (1 byte): Record type
  - `Full = 1`: Complete record in one fragment
  - `First = 2`: First fragment of a multi-fragment record
  - `Middle = 3`: Middle fragment
  - `Last = 4`: Last fragment
- **Payload**: The actual data

### Block-Based Writing

WAL is divided into fixed-size blocks (32 KiB). Records that don't fit in the remaining space of a block are split across blocks using the fragment types above.

### Payload Format

All writes (single and batch) use a **unified** format following LevelDB convention.
A single put/delete is simply a batch with `count = 1`. This avoids needing a
discriminator to distinguish single vs batch records during recovery.

```mermaid
---
title: Payload (unified batch format)
---
packet-beta
  0-63: "seq (8 bytes, base sequence number)"
  64-95: "count (4 bytes)"
  96-127: "entries (repeated count times)"
```

Each entry within the payload:

```mermaid
---
title: Payload Entry
---
packet-beta
  0-7: "type (1)"
  8-39: "key_len (4)"
  40-71: "key (key_len bytes)"
  72-103: "val_len (4)"
  104-135: "val (val_len bytes)"
```

Sequence numbers for individual entries in a batch are `[seq, seq + count)`.
During recovery, the reader reconstructs `InternalKey` for entry `i` using
sequence `seq + i`.

## Interface

```rust
pub struct WalWriter {
    file: compio::fs::File,
    block_offset: usize, // current position within the block
    block_buf: Vec<u8>,  // buffer for the current block
}

impl WalWriter {
    /// Create a new WAL file at the given path.
    pub async fn create(path: impl AsRef<Path>) -> Result<Self>;

    /// Append entries to the WAL. A single put/delete is a batch of size 1.
    /// The `seq` is the base sequence number; entries get `[seq, seq + entries.len())`.
    pub async fn append(&mut self, seq: SequenceNumber, entries: &[Entry]) -> Result<()>;

    /// Sync the WAL to disk (fdatasync).
    pub async fn sync(&mut self) -> Result<()>;
}

pub struct WalReader {
    file: compio::fs::File,
    file_size: u64,
}

impl WalReader {
    /// Open an existing WAL file for recovery.
    pub async fn open(path: impl AsRef<Path>) -> Result<Self>;

    /// Read all records from the WAL for replay.
    pub async fn read_all(&mut self) -> Result<Vec<Entry>>;
}
```

## Sync Strategy

- If `options.sync_writes == true`: call `fdatasync` after every write/batch
- If `options.sync_writes == false`: buffer writes and sync periodically (risk of recent data loss on crash)

## WAL Lifecycle

1. A new WAL is created when a new active memtable is created (fsync the database
   directory afterward so the new file's existence is durable — see the manifest
   doc, "Durability of File Creation & Rename")
2. The WAL accumulates writes until the memtable is full
3. When the memtable becomes immutable and is being flushed, the WAL remains until flush completes
4. After successful flush, the WAL file is deleted (and the directory fsynced so
   the deletion is durable)
5. On recovery, any WAL files found are replayed in order
