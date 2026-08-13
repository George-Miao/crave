//! Reusable snapshot-isolation sessions and resource limits.

use std::fmt;

use super::{
    Command, CursorBatch, CursorId, Cursors, DocumentDatabase, Error, Find, Reply, Result,
    index_build::SessionBuildGuard,
};
use crate::{Commit, Transaction, TxnOptions};

/// Default maximum number of cursors open in one transaction.
pub const DEFAULT_MAX_OPEN_CURSORS: usize = 64;
/// Default maximum number of commands accepted by one transaction.
pub const DEFAULT_MAX_TRANSACTION_COMMANDS: usize = 10_000;
/// Default maximum number of documents materialized for one cursor.
pub const DEFAULT_MAX_CURSOR_RESULT_DOCUMENTS: usize = 10_000;
/// Default maximum encoded document bytes materialized for one cursor.
pub const DEFAULT_MAX_CURSOR_RESULT_BYTES: usize = 64 * 1024 * 1024;
/// Default maximum number of documents returned in one cursor batch.
pub const DEFAULT_MAX_BATCH_DOCUMENTS: usize = 1_000;
/// Default target for encoded document bytes returned in one cursor batch.
pub const DEFAULT_MAX_BATCH_BYTES: usize = 16 * 1024 * 1024;

/// Validated hard limits applied to each transaction in a [`Session`].
///
/// Every limit is nonzero. Builder methods reject zero instead of allowing a
/// session that cannot make progress.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SessionOptions {
    max_open_cursors: usize,
    max_transaction_commands: usize,
    max_cursor_result_documents: usize,
    max_cursor_result_bytes: usize,
    max_batch_documents: usize,
    max_batch_bytes: usize,
}

impl SessionOptions {
    /// Creates the default session limits.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            max_open_cursors: DEFAULT_MAX_OPEN_CURSORS,
            max_transaction_commands: DEFAULT_MAX_TRANSACTION_COMMANDS,
            max_cursor_result_documents: DEFAULT_MAX_CURSOR_RESULT_DOCUMENTS,
            max_cursor_result_bytes: DEFAULT_MAX_CURSOR_RESULT_BYTES,
            max_batch_documents: DEFAULT_MAX_BATCH_DOCUMENTS,
            max_batch_bytes: DEFAULT_MAX_BATCH_BYTES,
        }
    }

    /// Sets the maximum number of open cursors.
    /// # Errors
    ///
    /// Returns [`Error::InvalidCommand`] when `limit` is zero.
    pub fn with_max_open_cursors(mut self, limit: usize) -> Result<Self> {
        validate_limit("open cursor", limit)?;
        self.max_open_cursors = limit;
        Ok(self)
    }

    /// Sets the maximum number of commands in one transaction.
    /// # Errors
    ///
    /// Returns [`Error::InvalidCommand`] when `limit` is zero.
    pub fn with_max_transaction_commands(mut self, limit: usize) -> Result<Self> {
        validate_limit("transaction command", limit)?;
        self.max_transaction_commands = limit;
        Ok(self)
    }

    /// Sets the maximum total document count for one cursor result.
    /// # Errors
    ///
    /// Returns [`Error::InvalidCommand`] when `limit` is zero.
    pub fn with_max_cursor_result_documents(mut self, limit: usize) -> Result<Self> {
        validate_limit("cursor result document", limit)?;
        self.max_cursor_result_documents = limit;
        Ok(self)
    }

    /// Sets the maximum total encoded bytes for one cursor result.
    /// # Errors
    ///
    /// Returns [`Error::InvalidCommand`] when `limit` is zero.
    pub fn with_max_cursor_result_bytes(mut self, limit: usize) -> Result<Self> {
        validate_limit("cursor result byte", limit)?;
        self.max_cursor_result_bytes = limit;
        Ok(self)
    }

    /// Sets the maximum requested document count for one batch.
    /// # Errors
    ///
    /// Returns [`Error::InvalidCommand`] when `limit` is zero.
    pub fn with_max_batch_documents(mut self, limit: usize) -> Result<Self> {
        validate_limit("batch document", limit)?;
        self.max_batch_documents = limit;
        Ok(self)
    }

    /// Sets the encoded byte target for one batch.
    /// # Errors
    ///
    /// Returns [`Error::InvalidCommand`] when `limit` is zero.
    pub fn with_max_batch_bytes(mut self, limit: usize) -> Result<Self> {
        validate_limit("batch byte", limit)?;
        self.max_batch_bytes = limit;
        Ok(self)
    }

    /// Returns the maximum number of open cursors.
    #[must_use]
    pub const fn max_open_cursors(self) -> usize {
        self.max_open_cursors
    }

    /// Returns the maximum number of transaction commands.
    #[must_use]
    pub const fn max_transaction_commands(self) -> usize {
        self.max_transaction_commands
    }

    /// Returns the maximum total cursor-result document count.
    #[must_use]
    pub const fn max_cursor_result_documents(self) -> usize {
        self.max_cursor_result_documents
    }

    /// Returns the maximum total encoded cursor-result bytes.
    #[must_use]
    pub const fn max_cursor_result_bytes(self) -> usize {
        self.max_cursor_result_bytes
    }

    /// Returns the maximum requested document count for one batch.
    #[must_use]
    pub const fn max_batch_documents(self) -> usize {
        self.max_batch_documents
    }

    /// Returns the encoded byte target for one batch.
    #[must_use]
    pub const fn max_batch_bytes(self) -> usize {
        self.max_batch_bytes
    }
}

impl Default for SessionOptions {
    fn default() -> Self {
        Self::new()
    }
}

fn validate_limit(resource: &'static str, limit: usize) -> Result<()> {
    if limit == 0 {
        return Err(Error::InvalidCommand {
            reason: format!("session {resource} limit must be greater than zero"),
        });
    }
    Ok(())
}

/// A reusable explicit-transaction session.
///
/// A new session is idle. [`begin`](Self::begin) pins one storage snapshot;
/// commands then share that snapshot and its staged write set until commit or
/// rollback. Committing consumes the active transaction even when it reports a
/// conflict. Dropping a session rolls back any active transaction.
pub struct Session {
    database: DocumentDatabase,
    options: SessionOptions,
    active: Option<ActiveTransaction>,
    cursors: Cursors,
}

struct ActiveTransaction {
    transaction: Transaction,
    _build_guard: SessionBuildGuard,
    commands: usize,
}

impl ActiveTransaction {
    fn charge_command(&mut self, limit: usize) -> Result<()> {
        let Some(actual) = self.commands.checked_add(1) else {
            return Err(Error::ResourceLimit {
                resource: "transaction commands",
                actual: usize::MAX,
                limit,
            });
        };
        if actual > limit {
            return Err(Error::ResourceLimit {
                resource: "transaction commands",
                actual,
                limit,
            });
        }
        self.commands = actual;
        Ok(())
    }
}

impl fmt::Debug for Session {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Session")
            .field("database", &self.database)
            .field("options", &self.options)
            .field("active", &self.active.is_some())
            .finish()
    }
}

impl Session {
    pub(crate) fn new(database: DocumentDatabase, options: SessionOptions) -> Self {
        Self {
            database,
            options,
            active: None,
            cursors: Cursors::new(),
        }
    }

    /// Begins a transaction at one pinned storage snapshot.
    ///
    /// This waits for offline index builds to finish, then inhibits new builds
    /// until the transaction ends.
    ///
    /// # Errors
    ///
    /// Returns [`Error::AlreadyActive`] when a transaction is already active,
    /// or a storage error when the snapshot cannot be pinned.
    pub async fn begin(&mut self, options: TxnOptions) -> Result<()> {
        if self.active.is_some() {
            return Err(Error::AlreadyActive);
        }
        self.cursors.clear();
        let (transaction, build_guard) = self.database.begin_session_transaction(options).await?;
        self.active = Some(ActiveTransaction {
            transaction,
            _build_guard: build_guard,
            commands: 0,
        });
        Ok(())
    }

    /// Executes one command against the active snapshot and write set.
    ///
    /// Offline index creation and deletion are not allowed because each needs
    /// multiple durable storage transactions.
    ///
    /// # Errors
    ///
    /// Returns a state, resource, command, catalog, query, or storage error.
    pub async fn execute(&mut self, command: Command) -> Result<Reply> {
        let database = self.database.clone();
        let options = self.options;
        let active = self.active.as_mut().ok_or(Error::NoActiveTransaction)?;
        active.charge_command(options.max_transaction_commands)?;
        if matches!(&command, Command::CreateIndex(_) | Command::DropIndex(_)) {
            return Err(Error::UnsupportedOperation {
                operation: "offline index command in transaction",
                reason: "offline index changes require multiple durable transactions",
            });
        }
        database
            .dispatch(
                &mut active.transaction,
                command,
                options.max_cursor_result_documents,
            )
            .await
    }

    /// Executes a find at the active snapshot and opens a session cursor when
    /// more documents remain after the first batch.
    ///
    /// # Errors
    ///
    /// Returns an invalid-command error for a zero or oversized batch, a
    /// resource error when cursor limits are exceeded, or an execution error.
    pub async fn open_cursor(&mut self, find: Find, batch_size: usize) -> Result<CursorBatch> {
        let database = self.database.clone();
        let options = self.options;
        if self.active.is_none() {
            return Err(Error::NoActiveTransaction);
        }
        validate_batch_size(batch_size, options.max_batch_documents)?;
        let documents = {
            let active = self.active.as_mut().ok_or(Error::NoActiveTransaction)?;
            active.charge_command(options.max_transaction_commands)?;
            let reply = database
                .dispatch(
                    &mut active.transaction,
                    Command::Find(find),
                    options.max_cursor_result_documents,
                )
                .await?;
            let Reply::Found(documents) = reply else {
                return Err(Error::InvalidCommand {
                    reason: "find dispatch returned a non-find reply".into(),
                });
            };
            documents
        };
        self.cursors.open(documents, batch_size, options)
    }

    /// Returns the next batch from a cursor in the active transaction.
    ///
    /// # Errors
    ///
    /// Returns a state error, invalid batch size, or unknown-cursor error.
    pub fn get_more(&mut self, id: CursorId, batch_size: usize) -> Result<CursorBatch> {
        let options = self.options;
        if self.active.is_none() {
            return Err(Error::NoActiveTransaction);
        }
        validate_batch_size(batch_size, options.max_batch_documents)?;
        self.cursors.get_more(id, batch_size, options)
    }

    /// Closes one cursor in the active transaction.
    ///
    /// # Errors
    ///
    /// Returns a state error or [`Error::CursorNotFound`] for an unknown ID.
    pub fn close_cursor(&mut self, id: CursorId) -> Result<()> {
        if self.active.is_none() {
            return Err(Error::NoActiveTransaction);
        }
        self.cursors.close(id)
    }

    /// Commits and consumes the active transaction.
    ///
    /// The returned [`Commit`] exactly reports the durability requested at
    /// [`begin`](Self::begin). A failed commit also leaves the session idle.
    ///
    /// # Errors
    ///
    /// Returns [`Error::NoActiveTransaction`], a retryable conflict, or a
    /// storage failure.
    pub async fn commit(&mut self) -> Result<Commit> {
        let active = self.active.take().ok_or(Error::NoActiveTransaction)?;
        self.cursors.clear();
        let ActiveTransaction {
            transaction,
            _build_guard: build_guard,
            commands: _,
        } = active;
        let result = transaction.commit().await.map_err(Error::from_commit);
        drop(build_guard);
        result
    }

    /// Rolls back and consumes the active transaction.
    ///
    /// # Errors
    ///
    /// Returns [`Error::NoActiveTransaction`] when the session is idle.
    pub fn rollback(&mut self) -> Result<()> {
        let active = self.active.take().ok_or(Error::NoActiveTransaction)?;
        self.cursors.clear();
        drop(active);
        Ok(())
    }

    /// Returns whether this session currently owns a transaction.
    #[must_use]
    pub const fn is_active(&self) -> bool {
        self.active.is_some()
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.cursors.clear();
        self.active.take();
    }
}

fn validate_batch_size(batch_size: usize, max: usize) -> Result<()> {
    if batch_size == 0 || batch_size > max {
        return Err(Error::InvalidCommand {
            reason: format!("cursor batch size must be between 1 and {max}"),
        });
    }
    Ok(())
}
