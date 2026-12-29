//! PostgreSQL-backed peer discovery and coordination service for Atlas.

pub mod coordination;
pub mod db;
pub mod error;
pub mod registry;

pub use coordination::{PeerRelationship, SyncCoordinator, SyncSessionRecord};
pub use db::{apply_migrations, connect_and_migrate};
pub use error::{CoordinatorError, Result};
pub use registry::{NodeRegistry, RegisteredNode};
