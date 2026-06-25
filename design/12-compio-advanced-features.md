# Leveraging Compio's Advanced Features

## Overview

Compio provides several advanced features beyond basic `AsyncReadAt`/`AsyncWriteAt` that map extremely well to a KV database's access patterns. This document details how CraveDB will use them.

---

## 1. Buffer Pool & Managed I/O (`BufferPool`, `AsyncReadManagedAt`)

Compio's `BufferPool` is backed by io_uring's **provided buffers** (on Linux). Instead of the user allocating a buffer, passing it to the kernel, and getting it back filled, the *kernel* picks a buffer from a pre-registered pool and fills it directly. This eliminates:

- One syscall parameter (buffer address)
- Buffer lifecycle coordination between user and kernel
- The need for the user to pre-allocate a buffer of the "right" size

The `AsyncReadManagedAt` trait exposes this:

```rust
pub trait AsyncReadManagedAt {
    type Buffer: IoBuf;
    async fn read_managed_at(&self, len: usize, pos: u64) -> Result<Option<Self::Buffer>>;
}
```

**SSTable Block Reads**: The hot read path reads fixed-size blocks (4 KiB default) from SSTable files. This is the perfect use case for buffer pools:

```rust
/// SSTable reader using managed I/O
impl SsTableReader {
    /// Read a data block using the kernel-managed buffer pool.
    /// The kernel selects a buffer, fills it at the given offset, and returns a BufferRef.
    async fn read_block_managed(&self, handle: BlockHandle) -> Result<BufferRef> {
        // Kernel picks buffer from pool, reads directly into it
        self.file.read_managed_at(handle.size as usize, handle.offset).await?
            .ok_or(Error::UnexpectedEof)
    }
}
```

**Configuration**: The buffer pool is configured at runtime startup via `ProactorBuilder`:

```rust
RuntimeBuilder::new()
    .proactor_builder(
        ProactorBuilder::new()
            .buffer_pool_size(NonZero::new(64).unwrap())   // 64 buffers in pool
            .buffer_pool_buffer_len(4096)                  // Each buffer = block size
    )
    .build()
```

**Block Size Alignment**: We align SSTable block size with `buffer_pool_buffer_len` so every managed read fills exactly one buffer — no waste, no partial reads.

### Fallback

On non-io_uring platforms (macOS/Windows), managed I/O falls back to normal read semantics. We design the SSTable reader to work with both:

```rust
/// Trait abstracting over managed vs owned buffer reads
trait BlockReader {
    type Buf: IoBuf;
    async fn read_block(&self, handle: BlockHandle) -> Result<Self::Buf>;
}
```

---

## 2. Multishot Reads (`AsyncReadMultiAt`)

`AsyncReadMultiAt` issues a *single* operation that returns a **Stream** of buffers as data becomes available:

```rust
pub trait AsyncReadMultiAt: AsyncReadManagedAt {
    fn read_multi_at(&self, len: usize, pos: u64)
        -> impl Stream<Item = Result<Self::Buffer>>;
}
```

This maps to io_uring's multishot read — one SQE produces multiple CQEs, each with a filled buffer from the pool.

**Sequential SSTable Scan**: During compaction or range iteration, we read many consecutive blocks. Instead of issuing N separate reads, we issue one multishot read:

```rust
/// Stream consecutive blocks from an SSTable for compaction
async fn stream_blocks(&self, start_offset: u64, total_len: u64) -> impl Stream<Item = Result<Block>> {
    self.file.read_multi_at(self.block_size, start_offset)
        .take_while(|_| /* haven't exceeded total_len */)
        .map(|buf| Block::decode(buf?))
}
```

**WAL Replay**: Reading the entire WAL during recovery benefits from streaming reads rather than individual block reads.

---

## 4. ProactorBuilder Tuning

### io_uring Optimizations

```rust
ProactorBuilder::new()
    // Submission queue size — enough for concurrent reads during compaction
    .capacity(2048)
    // Completion queue larger than SQ for bursty completions
    .cqsize(4096)
    // Single-threaded runtime hint
    .single_issuer(true)
    // Cooperative task run — reduces kernel transitions
    .coop_taskrun(true)
    .taskrun_flag(true)
    // Defer task processing to wait point — batch completions
    .defer_taskrun(true)
    // Buffer pool: 128 buffers of 4096 bytes each for block reads
    .buffer_pool_size(NonZero::new(128).unwrap())
    .buffer_pool_buffer_len(4096)
```

### SQPOLL Mode (Optional, for Ultra-Low Latency)

For latency-critical deployments, SQPOLL offloads submission to a kernel thread:

```rust
ProactorBuilder::new()
    .sqpoll_idle(Duration::from_millis(10))
    .sqpoll_cpu(3) // pin to a specific CPU
```

This is opt-in via `Options` because it consumes CPU even when idle.

---

## 5. Dispatcher for Multi-Core Scaling

`compio-dispatcher` manages a pool of threads, each with its own compio runtime. Tasks are dispatched to worker threads:

```rust
let dispatcher = Dispatcher::builder()
    .worker_threads(NonZero::new(4).unwrap())
    .proactor_builder(builder)
    .build()?;

let result = dispatcher.dispatch(|| async {
    // Runs on a worker thread's compio runtime
    heavy_compaction_work().await
}).await?;
```

**Compaction on Separate Threads**: Compaction is CPU + I/O intensive. We dispatch compaction tasks to background worker threads so the main DB thread stays responsive for reads/writes.

The main thread pre-allocates a file-number range and moves it (by value) into
the `'static` closure — no `&mut` references across thread boundaries:

```rust
impl Db {
    async fn schedule_compaction(&self, task: CompactionTask) -> Result<()> {
        let db_path = self.path.clone();
        let options = self.options.clone();

        // Pre-allocate file numbers on main thread
        let file_numbers = self.alloc_file_numbers(task.estimated_output_count());

        // Everything moved into the closure is owned ('static)
        let result = self.dispatcher.dispatch(move || async move {
            let executor = CompactionExecutor::new(options);
            executor.compact(task, db_path, file_numbers).await
        }).await??;

        // Apply version edit on main thread
        self.apply_compaction_result(result).await
    }
}
```

**Parallel Flush**: When multiple memtables are frozen, each can be flushed on a different worker thread.

---

## 6. CancelToken for Graceful Shutdown

`CancelToken` cancels in-flight async operations cooperatively:

```rust
let token = CancelToken::new();
let future = token.wrap(long_running_io());
// Later:
token.cancel();
```

- **Compaction cancellation**: When the DB is closing, cancel in-progress compaction
- **Iterator invalidation**: If a snapshot is dropped, cancel any pending reads from its iterators
- **Timeout for stalled operations**: Wrap block reads with a cancel token + timeout

```rust
impl Db {
    pub async fn close(&self) -> Result<()> {
        // Cancel all background work
        self.inner.compaction_cancel.cancel();
        // Wait for in-flight operations to finish
        self.inner.dispatcher.borrow_mut().join().await?;
        // Flush final memtable
        self.flush().await?;
        Ok(())
    }
}
```

---

## 7. Buffer Ownership Model (`IoBuf` / `IoBufMut`)

### Key Insight

In completion-based I/O, buffers are **owned by the kernel** during the operation. The `IoBuf`/`IoBufMut` traits enforce this via the `'static` bound — no borrows allowed during I/O.

### Design Implications for CraveDB

1. **Block Cache stores owned buffers**: Cache entries hold `Vec<u8>` or `Bytes` (both impl `IoBuf`), not references

2. **WAL writer accumulates into owned Vec**: Build the record in a `Vec<u8>`, then pass ownership to the write operation

3. **SSTable writer uses `BufWriter`**: compio's `BufWriter` already handles buffered async writes with proper ownership

4. **`Slice<T>` for sub-buffer access**: When only part of a buffer is needed (e.g., reading a block then extracting a key), use `IoBuf::slice()`:

```rust
let block_data: Vec<u8> = read_block(handle).await?;
// Zero-copy sub-view for a specific entry
let entry_slice = block_data.slice(offset..offset + len);
```

---

## 8. Vectored I/O (`IoVectoredBuf`)

`IoVectoredBuf` enables scatter/gather I/O — reading into or writing from multiple non-contiguous buffers in a single syscall.

**WAL Batch Writes**: A write batch contains multiple records. Instead of copying them into a single buffer, use vectored write:

```rust
async fn write_batch_vectored(&mut self, records: &[Vec<u8>]) -> Result<()> {
    // Each record is a separate buffer; kernel gathers them in one write
    let bufs: Vec<&[u8]> = records.iter().map(|r| r.as_slice()).collect();
    self.file.write_vectored_at(bufs, self.offset).await?;
    Ok(())
}
```

---

## 9. `BufReader` / `BufWriter` (compio-io)

### Usage

- **WAL Writer**: Wrap with `BufWriter` to batch small WAL appends into larger writes. Flush/sync at transaction boundaries.
- **SSTable Sequential Read** (non-managed path): `BufReader` for iterator-style sequential access on non-io_uring platforms.

---

## Summary: Feature → Component Mapping

| Compio Feature | CraveDB Component | Benefit |
| --- | --- | --- |
| `BufferPool` + `AsyncReadManagedAt` | SSTable block reads | Zero-allocation reads, kernel buffer selection |
| `AsyncReadMultiAt` | Compaction, range scan | Single SQE → stream of blocks |
| `ProactorBuilder` tuning | Runtime initialization | SQPOLL, defer_taskrun, coop_taskrun |
| `Dispatcher` | Compaction, parallel flush | Background work on other cores |
| `CancelToken` | Shutdown, timeout | Graceful cancellation |
| `IoBuf::slice()` | Block parsing | Zero-copy sub-views |
| `IoVectoredBuf` | WAL batch writes | Scatter-gather I/O |
| `BufWriter` | WAL writer | Batched small writes |
