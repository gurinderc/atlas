//! Synchronisation engine and conflict resolution for Atlas.

pub mod discovery;
pub mod engine;
pub mod error;

pub use discovery::{compute_missing_ranges, discover_missing_operations, DiscoveredChanges};
pub use engine::{
    bidirectional_sync, LocalSyncTarget, RemoteApplyStatus, SyncServerBackend, SyncSummary,
};
pub use error::{Result, SyncError};
