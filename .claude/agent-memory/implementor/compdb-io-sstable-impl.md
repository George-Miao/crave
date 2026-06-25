---
name: compdb-io-sstable-impl
description: SSTable writer/reader implementation details - index key encoding uses max trailer (0xFF*8) to handle bytewise vs logical ordering mismatch
metadata:
  type: project
---

SSTable module implemented in `crates/compdb-io/src/sstable.rs`.

Key implementation detail: Index entries use a "ceiling key" — the last key of each data block with its 8-byte trailer replaced by `[0xFF; 8]`. This is necessary because the InternalKey logical ordering (user_key ASC, seq DESC, vt DESC) differs from the bytewise ordering of the encoded form (where LE trailer bytes sort differently). The ceiling key ensures any lookup key (including Seek-type with 0xFF value_type byte) is bytewise <= the index entry for the correct block.

**Why:** The encoded InternalKey uses LE trailer bytes (`(seq << 8) | vt` as u64 LE). A lookup key with ValueType::Seek (0xFF) produces a larger first trailer byte than stored Put(1) or Delete(2) entries, causing bytewise comparison to overshoot the index entry if it stores the raw last key.

**How to apply:** When modifying SSTable index logic or adding iterator/seek functionality, remember that block_search and BlockIter use bytewise comparison, while the data is stored in InternalKey logical order. The scan_block_for_key method in SsTableReader iterates linearly and compares user_key + sequence semantically.

compio I/O patterns:
- `file.write_all_at(buf, pos).await` returns `BufResult<(), Vec<u8>>` where `.0` is `io::Result<()>`
- `file.read_exact_at(buf, pos).await` returns `BufResult<(), Vec<u8>>` where `.1` is the buffer with data
- Both consume the buffer (owned buffer I/O)
