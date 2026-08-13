//! On-disk formats and persistence helpers.

use std::path::Path;

#[cfg(test)]
pub(crate) mod fault {
    use std::cell::Cell;

    thread_local! {
        static DIRECTORY_SYNC: Cell<bool> = const { Cell::new(false) };
        static RENAME: Cell<bool> = const { Cell::new(false) };
        static DELETE: Cell<bool> = const { Cell::new(false) };
        static REOPEN: Cell<bool> = const { Cell::new(false) };
    }

    /// Fail the next directory sync on this test thread.
    pub(crate) fn fail_next_directory_sync() {
        DIRECTORY_SYNC.with(|fail| fail.set(true));
    }

    /// Fail the next file rename on this test thread.
    pub(crate) fn fail_next_rename() {
        RENAME.with(|fail| fail.set(true));
    }

    /// Fail the next file deletion on this test thread.
    pub(crate) fn fail_next_delete() {
        DELETE.with(|fail| fail.set(true));
    }

    /// Fail the next database reopen on this test thread.
    pub(crate) fn fail_next_reopen() {
        REOPEN.with(|fail| fail.set(true));
    }

    pub(super) fn take_directory_sync() -> bool {
        DIRECTORY_SYNC.with(|fail| fail.replace(false))
    }

    pub(super) fn take_rename() -> bool {
        RENAME.with(|fail| fail.replace(false))
    }

    pub(super) fn take_delete() -> bool {
        DELETE.with(|fail| fail.replace(false))
    }

    pub(super) fn take_reopen() -> bool {
        REOPEN.with(|fail| fail.replace(false))
    }
}

#[cfg(test)]
fn injected_failure(operation: &'static str) -> std::io::Error {
    std::io::Error::other(format!("injected {operation} failure"))
}

/// Sync a database directory after changing its entries.
pub(crate) async fn sync_dir(path: impl AsRef<Path>) -> std::io::Result<()> {
    #[cfg(test)]
    if fault::take_directory_sync() {
        return Err(injected_failure("directory sync"));
    }
    util::sync_dir(path).await
}

/// Atomically rename a database file.
pub(crate) fn rename(from: impl AsRef<Path>, to: impl AsRef<Path>) -> std::io::Result<()> {
    #[cfg(test)]
    if fault::take_rename() {
        return Err(injected_failure("rename"));
    }
    std::fs::rename(from, to)
}

/// Delete a database file.
pub(crate) fn remove_file(path: impl AsRef<Path>) -> std::io::Result<()> {
    #[cfg(test)]
    if fault::take_delete() {
        return Err(injected_failure("delete"));
    }
    std::fs::remove_file(path)
}

/// Check the database-reopen fault seam before recovery starts.
pub(crate) fn check_reopen() -> std::io::Result<()> {
    #[cfg(test)]
    if fault::take_reopen() {
        return Err(injected_failure("reopen"));
    }
    Ok(())
}

pub(crate) mod block;
pub(crate) mod manifest;
pub(crate) mod sstable;
pub(crate) mod util;
pub(crate) mod wal;
