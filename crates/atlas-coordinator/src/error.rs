//! Error types for `atlas-coordinator`.

use atlas_core::CoreError;
use thiserror::Error;

/// Errors returned by the Atlas Coordinator service and PostgreSQL repositories.
#[derive(Debug, Error)]
pub enum CoordinatorError {
    #[error("core error: {0}")]
    Core(#[from] CoreError),

    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),

    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("node not found: {0}")]
    NodeNotFound(String),

    #[error("sync session not found: {0}")]
    SessionNotFound(String),
}

/// Convenience result alias for `atlas-coordinator`.
pub type Result<T> = std::result::Result<T, CoordinatorError>;
