//! Synchronisation engine and conflict resolution for Atlas.

pub mod discovery;
pub mod error;

pub use discovery::{compute_missing_ranges, discover_missing_operations, DiscoveredChanges};
pub use error::{Result, SyncError};
