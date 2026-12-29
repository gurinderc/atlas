//! Error types for the standalone Atlas node engine.

use atlas_core::CoreError;
use atlas_storage::StorageError;
use thiserror::Error;

/// Errors returned by `AtlasNode` lifecycle, document, and operation APIs.
#[derive(Debug, Error)]
pub enum NodeError {
    #[error("core error: {0}")]
    Core(#[from] CoreError),

    #[error("storage error: {0}")]
    Storage(#[from] StorageError),

    #[error("node is not active (current state: {0})")]
    NotActive(String),

    #[error("document already exists: {collection}/{document_id}")]
    DocumentAlreadyExists {
        collection: String,
        document_id: String,
    },

    #[error("document not found: {collection}/{document_id}")]
    DocumentNotFound {
        collection: String,
        document_id: String,
    },

    #[error("document is deleted: {collection}/{document_id}")]
    DocumentDeleted {
        collection: String,
        document_id: String,
    },

    #[error("invalid operation: {0}")]
    InvalidOperation(String),
}

/// Convenience result alias for `atlas-node`.
pub type Result<T> = std::result::Result<T, NodeError>;
