//! Local durable SQLite storage engine for Atlas.

pub mod documents;
pub mod error;
pub mod operations;
pub mod recovery;
pub mod schema;

pub use documents::DocumentRepository;
pub use error::{Result, StorageError};
pub use operations::OperationLog;
pub use recovery::{AtomicMutation, RecoveredState};
pub use schema::{SqliteStore, SCHEMA_VERSION};
