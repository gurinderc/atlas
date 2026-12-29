//! Local durable SQLite storage engine for Atlas.

pub mod error;
pub mod schema;

pub use error::{Result, StorageError};
pub use schema::{SqliteStore, SCHEMA_VERSION};
