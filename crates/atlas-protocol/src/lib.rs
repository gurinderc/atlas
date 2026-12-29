//! Synchronisation protocol contracts, conversions, and gRPC transport for Atlas.

pub mod convert;

pub mod pb {
    tonic::include_proto!("atlas.v1");
}

pub use pb::coordinator_service_client::CoordinatorServiceClient;
pub use pb::coordinator_service_server::{CoordinatorService, CoordinatorServiceServer};
pub use pb::node_sync_service_client::NodeSyncServiceClient;
pub use pb::node_sync_service_server::{NodeSyncService, NodeSyncServiceServer};
