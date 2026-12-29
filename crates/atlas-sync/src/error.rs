//! Error types for `atlas-sync`.

use atlas_core::CoreError;
use atlas_protocol::ProtocolError;
use atlas_storage::StorageError;
use thiserror::Error;

/// Errors returned by synchronisation discovery, exchange, and conflict resolution.
#[derive(Debug, Error)]
pub enum SyncError {
    #[error("core error: {0}")]
    Core(#[from] CoreError),

    #[error("storage error: {0}")]
    Storage(#[from] StorageError),

    #[error("protocol error: {0}")]
    Protocol(#[from] ProtocolError),

    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error("invalid operation: {0}")]
    InvalidOperation(String),
}

/// Convenience result alias for `atlas-sync`.
pub type Result<T> = std::result::Result<T, SyncError>;
