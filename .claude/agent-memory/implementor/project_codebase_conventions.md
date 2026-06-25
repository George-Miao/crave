---
name: codebase-conventions
description: Key conventions and patterns in the CompDB codebase for idiomatic implementation
metadata:
  type: feedback
---

RefCell borrow across await points is forbidden by clippy (`await_holding_refcell_ref`). The codebase uses a take-and-put-back pattern: `let val = cell.borrow_mut().take()`, use across await, then `*cell.borrow_mut() = Some(val)`. When only syncing before drop, take into a local variable with a separate statement (not inline in `if let`) so the `RefMut` temporary is dropped before the await.

**Why:** compio is single-threaded (Rc + RefCell, not Arc + Mutex), but clippy still enforces no RefCell borrows held across await points.

**How to apply:** Always separate `borrow_mut().take()` into its own `let` binding before using the value across await points. See WAL and manifest access patterns in `db.rs`.

Error types use `snafu` (not thiserror/anyhow). Each crate has its own error enum. `compdb-kv` has `db::Error`, `compdb-io` has `ManifestError`, `SsTableError`, `WalError`. Conversions via `From` impls.

The project uses `compio` async runtime, not tokio. Tests use `#[compio::test]`.

`DbInner` fields like `wal` and `manifest` are `RefCell<Option<T>>` to allow taking ownership across await points.
