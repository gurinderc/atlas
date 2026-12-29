//! Synchronisation engine and conflict resolution for Atlas.

pub mod conflict;
pub mod discovery;
pub mod engine;
pub mod error;
pub mod inspection;
pub mod resolution;
pub mod tombstone;

pub use conflict::{
    classify_operation_pair, detect_document_conflicts, operation_version_vector, touched_fields,
    DetectedConflict, OperationRelation,
};
pub use discovery::{compute_missing_ranges, discover_missing_operations, DiscoveredChanges};
pub use engine::{
    bidirectional_sync, LocalSyncTarget, RemoteApplyStatus, SyncServerBackend, SyncSummary,
};
pub use error::{Result, SyncError};
pub use inspection::{inspect_all_conflicts, inspect_document_conflicts, ConflictReport};
pub use resolution::{resolve_document_history, ConflictResolution, OpOrderKey, ResolvedDocument};
pub use tombstone::{
    collect_acknowledged_tombstones, is_blocked_by_tombstone, list_tombstones, Tombstone,
};
