---
name: compdb-io-manifest-implementation
description: Manifest module implemented in compdb-io using WAL record format, tag-value VersionEdit encoding, Version/VersionEdit/ManifestWriter/ManifestReader
metadata:
  type: project
---

Phase 5 manifest implementation completed. Key details:
- `crates/compdb-io/src/manifest.rs` implements Version, VersionEdit, ManifestWriter, ManifestReader
- Reuses WAL block-based record format (32KiB blocks, 7-byte CRC headers, fragmentation) — duplicated rather than shared
- VersionEdit uses tag-value encoding (tags 1-7)
- ManifestReader::recover finds last snapshot edit and replays subsequent edits
- compio async I/O with `write_all_at` pattern (same as WAL)
- SsTableMeta from `crate::sstable`, InternalKey/SequenceNumber from `compdb_algo::types`

**Why:** Manifest persistence needed for crash recovery of SSTable layout.
**How to apply:** If refactoring record format into shared module later, both wal.rs and manifest.rs have identical logic to consolidate.
