//! Storage error types for `atlas-storage`.

use atlas_core::CoreError;
use thiserror::Error;

/// Errors returned by local SQLite persistence operations.
#[derive(Debug, Error)]
pub enum StorageError {
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error("core model error: {0}")]
    Core(#[from] CoreError),

    #[error("json serialization error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("document not found: {collection}/{document_id}")]
    DocumentNotFound {
        collection: String,
        document_id: String,
    },

    #[error("node identity not initialised")]
    NodeNotInitialized,

    #[error("duplicate operation: {0}")]
    DuplicateOperation(String),

    #[error("corrupted storage record: {0}")]
    CorruptedRecord(String),
}

/// Convenience result alias for `atlas-storage`.
pub type Result<T> = std::result::Result<T, StorageError>;
