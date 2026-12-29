//! PostgreSQL-backed peer discovery and coordination service for Atlas.

pub mod db;
pub mod error;

pub use db::{apply_migrations, connect_and_migrate};
pub use error::{CoordinatorError, Result};
