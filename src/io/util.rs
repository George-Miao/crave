//! I/O utility functions for durability.

use std::path::Path;

/// Sync a directory to make file creations/deletions durable.
///
/// On Unix, opens the directory as a file and calls `sync_all`.
/// This ensures that operations like creating or deleting files in the
/// directory are persisted to disk (the directory entry itself is synced).
///
/// # Errors
///
/// Returns an I/O error if the directory cannot be opened or synced.
pub async fn sync_dir(path: impl AsRef<Path>) -> std::io::Result<()> {
    let dir_file = compio::fs::OpenOptions::new().read(true).open(path).await?;
    dir_file.sync_all().await?;
    Ok(())
}
