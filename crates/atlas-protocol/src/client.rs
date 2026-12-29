//! Tonic gRPC client for node-to-node synchronisation and coordinator calls.

use std::time::Duration;

use atlas_core::{NodeId, NodeIdentity, Operation, VersionVector};
use tonic::transport::{Channel, Endpoint};

use crate::convert::{ProtocolError, Result};
use crate::pb::node_sync_service_client::NodeSyncServiceClient;
use crate::pb::{
    AckRequest, AckResponse, ExchangeOperationsRequest, ExchangeOperationsResponse,
    GetNodeInfoRequest, OperationMsg, SyncRequest, SyncStatusRequest, SyncStatusResponse,
    VersionVectorMsg,
};

/// Decoded node information returned by a remote peer.
#[derive(Debug, Clone)]
pub struct RemoteNodeInfo {
    pub identity: NodeIdentity,
    pub version_vector: VersionVector,
    pub logical_clock: u64,
}

/// Decoded synchronisation response containing remote operations.
#[derive(Debug, Clone)]
pub struct RemoteSyncBatch {
    pub session_id: String,
    pub responder_node_id: NodeId,
    pub responder_version_vector: VersionVector,
    pub operations: Vec<Operation>,
    pub has_more: bool,
}

/// Typed gRPC client for communicating with peer Atlas nodes.
#[derive(Debug, Clone)]
pub struct NodeSyncClient {
    inner: NodeSyncServiceClient<Channel>,
}

impl NodeSyncClient {
    /// Connects to a peer node's gRPC endpoint with a bounded connect timeout.
    pub async fn connect(addr: impl Into<String>) -> Result<Self> {
        let endpoint = Endpoint::from_shared(addr.into())?
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(15));
        let channel = endpoint.connect().await?;
        Ok(Self {
            inner: NodeSyncServiceClient::new(channel),
        })
    }

    /// Queries the remote peer's identity, version vector, and logical clock.
    pub async fn get_node_info(&mut self) -> Result<RemoteNodeInfo> {
        let resp = self
            .inner
            .get_node_info(GetNodeInfoRequest {})
            .await?
            .into_inner();
        let node_msg = resp
            .node
            .ok_or_else(|| ProtocolError::InvalidOperationType(-1))?;
        let identity = NodeIdentity::try_from(&node_msg)?;
        let version_vector = resp
            .version_vector
            .as_ref()
            .map(VersionVector::try_from)
            .transpose()?
            .unwrap_or_default();

        Ok(RemoteNodeInfo {
            identity,
            version_vector,
            logical_clock: resp.logical_clock,
        })
    }

    /// Initiates incremental synchronisation by sending the local version vector
    /// and receiving operations the local node is missing.
    pub async fn initiate_sync(
        &mut self,
        session_id: impl Into<String>,
        requester_node_id: NodeId,
        requester_vv: &VersionVector,
        max_operations: u32,
    ) -> Result<RemoteSyncBatch> {
        let req = SyncRequest {
            session_id: session_id.into(),
            requester_node_id: requester_node_id.to_string(),
            requester_version_vector: Some(VersionVectorMsg::from(requester_vv)),
            max_operations,
        };
        let resp = self.inner.initiate_sync(req).await?.into_inner();

        let responder_node_id: NodeId = resp.responder_node_id.parse()?;
        let responder_version_vector = resp
            .responder_version_vector
            .as_ref()
            .map(VersionVector::try_from)
            .transpose()?
            .unwrap_or_default();

        let mut operations = Vec::with_capacity(resp.operations.len());
        for op_msg in &resp.operations {
            operations.push(Operation::try_from(op_msg)?);
        }

        Ok(RemoteSyncBatch {
            session_id: resp.session_id,
            responder_node_id,
            responder_version_vector,
            operations,
            has_more: resp.has_more,
        })
    }

    /// Pushes local operations missing on the remote peer.
    pub async fn exchange_operations(
        &mut self,
        session_id: impl Into<String>,
        sender_node_id: NodeId,
        operations: &[Operation],
    ) -> Result<ExchangeOperationsResponse> {
        let mut op_msgs = Vec::with_capacity(operations.len());
        for op in operations {
            op_msgs.push(OperationMsg::try_from(op)?);
        }
        let req = ExchangeOperationsRequest {
            session_id: session_id.into(),
            sender_node_id: sender_node_id.to_string(),
            operations: op_msgs,
        };
        let resp = self.inner.exchange_operations(req).await?.into_inner();
        Ok(resp)
    }

    /// Sends a synchronisation acknowledgement to the peer.
    pub async fn acknowledge_sync(
        &mut self,
        session_id: impl Into<String>,
        acking_node_id: NodeId,
        acknowledged_vv: &VersionVector,
    ) -> Result<AckResponse> {
        let req = AckRequest {
            session_id: session_id.into(),
            acking_node_id: acking_node_id.to_string(),
            acknowledged_version_vector: Some(VersionVectorMsg::from(acknowledged_vv)),
        };
        let resp = self.inner.acknowledge_sync(req).await?.into_inner();
        Ok(resp)
    }

    /// Fetches the current synchronisation status for a session.
    pub async fn get_sync_status(
        &mut self,
        session_id: impl Into<String>,
    ) -> Result<SyncStatusResponse> {
        let req = SyncStatusRequest {
            session_id: session_id.into(),
        };
        let resp = self.inner.get_sync_status(req).await?.into_inner();
        Ok(resp)
    }
}
