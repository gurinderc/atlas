//! Error types shared across Atlas core data models.

use thiserror::Error;

/// Errors produced by `atlas-core` types and validation.
#[derive(Debug, Error)]
pub enum CoreError {
    /// Failed to parse a node identifier.
    #[error("invalid node id '{0}': {1}")]
    InvalidNodeId(String, String),

    /// Failed to parse a document or collection identifier.
    #[error("invalid identifier '{0}': {1}")]
    InvalidIdentifier(String, String),

    /// Invalid node lifecycle state transition.
    #[error("invalid node state transition from {from} to {to}")]
    InvalidStateTransition { from: String, to: String },

    /// Invalid operation payload or metadata.
    #[error("invalid operation: {0}")]
    InvalidOperation(String),
}

/// Convenience result alias for `atlas-core`.
pub type Result<T> = std::result::Result<T, CoreError>;
