//! Synchronisation engine and conflict resolution for Atlas.

pub mod conflict;
pub mod discovery;
pub mod engine;
pub mod error;
pub mod resolution;

pub use conflict::{
    classify_operation_pair, detect_document_conflicts, operation_version_vector, touched_fields,
    DetectedConflict, OperationRelation,
};
pub use discovery::{compute_missing_ranges, discover_missing_operations, DiscoveredChanges};
pub use engine::{
    bidirectional_sync, LocalSyncTarget, RemoteApplyStatus, SyncServerBackend, SyncSummary,
};
pub use error::{Result, SyncError};
pub use resolution::{resolve_document_history, ConflictResolution, OpOrderKey, ResolvedDocument};
