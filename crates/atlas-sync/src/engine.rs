//! Bidirectional synchronisation engine and gRPC `NodeSyncBackend` adapter.

use std::collections::BTreeMap;
use std::sync::Arc;

use atlas_core::{NodeId, NodeIdentity, Operation, VersionVector};
use atlas_protocol::pb::{
    AckRequest, AckResponse, ErrorDetail, ExchangeOperationsRequest, ExchangeOperationsResponse,
    GetNodeInfoRequest, GetNodeInfoResponse, NodeInfo, OperationMsg, SyncRequest, SyncResponse,
    SyncStatusRequest, SyncStatusResponse, VersionVectorMsg,
};
use atlas_protocol::{NodeSyncBackend, NodeSyncClient};
use tokio::sync::Mutex;
use tonic::Status;
use uuid::Uuid;

use crate::discovery::DiscoveredChanges;
use crate::error::{Result, SyncError};

/// Outcome of applying a single remote operation during synchronisation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoteApplyStatus {
    Applied,
    Duplicate,
    Ignored,
}

/// Summary of a completed bidirectional synchronisation session.
#[derive(Debug, Clone)]
pub struct SyncSummary {
    pub session_id: String,
    pub peer_node_id: NodeId,
    pub pulled_applied: u32,
    pub pulled_duplicates: u32,
    pub pushed_accepted: u32,
    pub pushed_duplicates: u32,
}

/// Tracked status of an active or completed sync session.
#[derive(Debug, Clone)]
pub struct SessionState {
    pub session_id: String,
    pub state: String,
    pub last_acked_vv: VersionVector,
}

/// Trait implemented by a local node so `atlas-sync` can read causal state,
/// discover missing operations, and apply validated incoming operations.
pub trait LocalSyncTarget: Send + 'static {
    fn identity(&self) -> &NodeIdentity;
    fn version_vector(&self) -> VersionVector;
    fn logical_clock(&self) -> u64;
    fn discover_missing(
        &mut self,
        remote_vv: &VersionVector,
        limit: usize,
    ) -> Result<DiscoveredChanges>;
    fn apply_remote_operation(&mut self, op: &Operation) -> Result<RemoteApplyStatus>;
}

/// Server-side gRPC backend implementing `NodeSyncBackend` over a `LocalSyncTarget`.
pub struct SyncServerBackend<T: LocalSyncTarget> {
    target: Arc<Mutex<T>>,
    sessions: Mutex<BTreeMap<String, SessionState>>,
}

impl<T: LocalSyncTarget> SyncServerBackend<T> {
    /// Creates a new gRPC sync backend wrapping `target`.
    pub fn new(target: Arc<Mutex<T>>) -> Self {
        Self {
            target,
            sessions: Mutex::new(BTreeMap::new()),
        }
    }
}

#[tonic::async_trait]
impl<T: LocalSyncTarget> NodeSyncBackend for SyncServerBackend<T> {
    async fn get_node_info(
        &self,
        _req: GetNodeInfoRequest,
    ) -> std::result::Result<GetNodeInfoResponse, Status> {
        let guard = self.target.lock().await;
        let vv = guard.version_vector();
        Ok(GetNodeInfoResponse {
            node: Some(NodeInfo::from(guard.identity())),
            version_vector: Some(VersionVectorMsg::from(&vv)),
            logical_clock: guard.logical_clock(),
        })
    }

    async fn initiate_sync(&self, req: SyncRequest) -> std::result::Result<SyncResponse, Status> {
        let remote_vv = req
            .requester_version_vector
            .as_ref()
            .map(VersionVector::try_from)
            .transpose()
            .map_err(|e| Status::invalid_argument(format!("invalid version vector: {e}")))?
            .unwrap_or_default();

        let limit = if req.max_operations == 0 {
            256
        } else {
            req.max_operations as usize
        };

        let (responder_id, discovered) = {
            let mut guard = self.target.lock().await;
            let id = guard.identity().id;
            let discovered = guard
                .discover_missing(&remote_vv, limit)
                .map_err(|e| Status::internal(e.to_string()))?;
            (id, discovered)
        };

        let mut op_msgs = Vec::with_capacity(discovered.operations.len());
        for op in &discovered.operations {
            let msg = OperationMsg::try_from(op)
                .map_err(|e| Status::internal(format!("failed to encode operation: {e}")))?;
            op_msgs.push(msg);
        }

        let session_id = if req.session_id.is_empty() {
            Uuid::new_v4().to_string()
        } else {
            req.session_id
        };

        {
            let mut sessions = self.sessions.lock().await;
            sessions.insert(
                session_id.clone(),
                SessionState {
                    session_id: session_id.clone(),
                    state: "in_progress".to_owned(),
                    last_acked_vv: remote_vv,
                },
            );
        }

        Ok(SyncResponse {
            session_id,
            responder_node_id: responder_id.to_string(),
            responder_version_vector: Some(VersionVectorMsg::from(
                &discovered.local_version_vector,
            )),
            operations: op_msgs,
            has_more: discovered.has_more,
            error: None,
        })
    }

    async fn exchange_operations(
        &self,
        req: ExchangeOperationsRequest,
    ) -> std::result::Result<ExchangeOperationsResponse, Status> {
        let mut accepted_count = 0u32;
        let mut duplicate_count = 0u32;
        let mut rejected_count = 0u32;
        let mut errors = Vec::new();

        let updated_vv = {
            let mut guard = self.target.lock().await;
            for op_msg in &req.operations {
                match Operation::try_from(op_msg) {
                    Ok(op) => match guard.apply_remote_operation(&op) {
                        Ok(RemoteApplyStatus::Applied) => accepted_count += 1,
                        Ok(RemoteApplyStatus::Duplicate) => duplicate_count += 1,
                        Ok(RemoteApplyStatus::Ignored) => accepted_count += 1,
                        Err(err) => {
                            rejected_count += 1;
                            errors.push(ErrorDetail {
                                code: "apply_failed".to_owned(),
                                message: err.to_string(),
                            });
                        }
                    },
                    Err(err) => {
                        rejected_count += 1;
                        errors.push(ErrorDetail {
                            code: "malformed_operation".to_owned(),
                            message: err.to_string(),
                        });
                    }
                }
            }
            guard.version_vector()
        };

        Ok(ExchangeOperationsResponse {
            session_id: req.session_id,
            accepted_count,
            duplicate_count,
            rejected_count,
            updated_version_vector: Some(VersionVectorMsg::from(&updated_vv)),
            errors,
        })
    }

    async fn acknowledge_sync(&self, req: AckRequest) -> std::result::Result<AckResponse, Status> {
        let ack_vv = req
            .acknowledged_version_vector
            .as_ref()
            .map(VersionVector::try_from)
            .transpose()
            .map_err(|e| Status::invalid_argument(format!("invalid ack version vector: {e}")))?
            .unwrap_or_default();

        let mut sessions = self.sessions.lock().await;
        sessions.insert(
            req.session_id.clone(),
            SessionState {
                session_id: req.session_id,
                state: "completed".to_owned(),
                last_acked_vv: ack_vv,
            },
        );

        Ok(AckResponse {
            ok: true,
            error: None,
        })
    }

    async fn get_sync_status(
        &self,
        req: SyncStatusRequest,
    ) -> std::result::Result<SyncStatusResponse, Status> {
        let sessions = self.sessions.lock().await;
        let state = sessions
            .get(&req.session_id)
            .map(|s| s.state.clone())
            .unwrap_or_else(|| "unknown".to_owned());

        let guard = self.target.lock().await;
        let vv = guard.version_vector();

        Ok(SyncStatusResponse {
            session_id: req.session_id,
            state,
            version_vector: Some(VersionVectorMsg::from(&vv)),
            logical_clock: guard.logical_clock(),
        })
    }
}

/// Performs a resumable bidirectional synchronisation with a remote peer over gRPC:
/// 1. Pulls missing operations from the peer in batches, validating and applying each.
/// 2. Discovers local operations missing on the peer and pushes them in batches.
/// 3. Sends an acknowledgement with the final local version vector.
pub async fn bidirectional_sync<T: LocalSyncTarget>(
    local: &Arc<Mutex<T>>,
    client: &mut NodeSyncClient,
    batch_size: u32,
) -> Result<SyncSummary> {
    let session_id = Uuid::new_v4().to_string();
    let batch_limit = batch_size.max(1);

    let mut pulled_applied = 0u32;
    let mut pulled_duplicates = 0u32;
    let mut peer_node_id;
    let mut peer_vv;

    // Step 1: Pull remote operations missing locally.
    loop {
        let (local_id, local_vv) = {
            let guard = local.lock().await;
            (guard.identity().id, guard.version_vector())
        };

        let batch = client
            .initiate_sync(&session_id, local_id, &local_vv, batch_limit)
            .await?;
        peer_node_id = batch.responder_node_id;
        peer_vv = batch.responder_version_vector;

        if !batch.operations.is_empty() {
            let mut guard = local.lock().await;
            for op in &batch.operations {
                match guard.apply_remote_operation(op)? {
                    RemoteApplyStatus::Applied | RemoteApplyStatus::Ignored => {
                        pulled_applied += 1;
                    }
                    RemoteApplyStatus::Duplicate => {
                        pulled_duplicates += 1;
                    }
                }
            }
        }

        if !batch.has_more {
            break;
        }
    }

    // Step 2: Push local operations missing on the peer.
    let mut pushed_accepted = 0u32;
    let mut pushed_duplicates = 0u32;

    loop {
        let (local_id, discovered) = {
            let mut guard = local.lock().await;
            let id = guard.identity().id;
            let discovered = guard.discover_missing(&peer_vv, batch_limit as usize)?;
            (id, discovered)
        };

        if discovered.operations.is_empty() {
            break;
        }

        let resp = client
            .exchange_operations(&session_id, local_id, &discovered.operations)
            .await?;
        pushed_accepted += resp.accepted_count;
        pushed_duplicates += resp.duplicate_count;

        if let Some(updated) = resp.updated_version_vector.as_ref() {
            peer_vv = VersionVector::try_from(updated)?;
        } else {
            for op in &discovered.operations {
                peer_vv.observe(op.origin_node(), op.sequence());
            }
        }

        if !resp.errors.is_empty() {
            return Err(SyncError::InvalidOperation(
                resp.errors
                    .iter()
                    .map(|e| format!("{}: {}", e.code, e.message))
                    .collect::<Vec<_>>()
                    .join("; "),
            ));
        }

        if !discovered.has_more {
            break;
        }
    }

    // Step 3: Acknowledge successfully processed operations.
    let (local_id, final_vv) = {
        let guard = local.lock().await;
        (guard.identity().id, guard.version_vector())
    };
    client
        .acknowledge_sync(&session_id, local_id, &final_vv)
        .await?;

    Ok(SyncSummary {
        session_id,
        peer_node_id,
        pulled_applied,
        pulled_duplicates,
        pushed_accepted,
        pushed_duplicates,
    })
}
