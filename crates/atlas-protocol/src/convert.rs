//! Conversions between `atlas-core` domain types and `atlas.v1` Protobuf messages.

use std::collections::BTreeMap;
use std::str::FromStr;

use atlas_core::{
    CollectionId, CoreError, DocumentId, NodeId, NodeIdentity, NodeMetadata, NodeState, Operation,
    OperationId, OperationKind, VersionVector,
};
use chrono::{DateTime, Utc};
use serde_json::Value;
use thiserror::Error;

use crate::pb::{NodeInfo, OperationMsg, OperationType, VersionEntry, VersionVectorMsg};

/// Errors produced when converting between Protobuf and core domain types.
#[derive(Debug, Error)]
pub enum ProtocolError {
    #[error("core validation error: {0}")]
    Core(#[from] CoreError),

    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("invalid timestamp '{0}': {1}")]
    InvalidTimestamp(String, String),

    #[error("missing or invalid operation type: {0}")]
    InvalidOperationType(i32),

    #[error("transport error: {0}")]
    Transport(#[from] tonic::Status),

    #[error("connection error: {0}")]
    Connection(#[from] tonic::transport::Error),
}

pub type Result<T> = std::result::Result<T, ProtocolError>;

impl From<&VersionVector> for VersionVectorMsg {
    fn from(vv: &VersionVector) -> Self {
        let entries = vv
            .entries()
            .iter()
            .map(|(node_id, &sequence)| VersionEntry {
                node_id: node_id.to_string(),
                sequence,
            })
            .collect();
        Self { entries }
    }
}

impl TryFrom<&VersionVectorMsg> for VersionVector {
    type Error = ProtocolError;

    fn try_from(msg: &VersionVectorMsg) -> Result<Self> {
        let mut vv = VersionVector::new();
        for entry in &msg.entries {
            let node_id = NodeId::from_str(&entry.node_id)?;
            vv.observe(node_id, entry.sequence);
        }
        Ok(vv)
    }
}

impl From<&NodeIdentity> for NodeInfo {
    fn from(identity: &NodeIdentity) -> Self {
        Self {
            node_id: identity.id.to_string(),
            name: identity.metadata.name.clone(),
            listen_addr: identity.metadata.listen_addr.clone().unwrap_or_default(),
            state: identity.state.to_string(),
            labels: identity
                .metadata
                .labels
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
            created_at: identity.metadata.created_at.to_rfc3339(),
            updated_at: identity.updated_at.to_rfc3339(),
        }
    }
}

impl TryFrom<&NodeInfo> for NodeIdentity {
    type Error = ProtocolError;

    fn try_from(info: &NodeInfo) -> Result<Self> {
        let id = NodeId::from_str(&info.node_id)?;
        let state = NodeState::from_str(&info.state)?;
        let created_at = parse_dt(&info.created_at)?;
        let updated_at = parse_dt(&info.updated_at)?;
        let listen_addr = if info.listen_addr.is_empty() {
            None
        } else {
            Some(info.listen_addr.clone())
        };
        let labels: BTreeMap<String, String> = info
            .labels
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        Ok(NodeIdentity::from_persisted(
            id,
            NodeMetadata {
                name: info.name.clone(),
                listen_addr,
                labels,
                created_at,
            },
            state,
            updated_at,
        ))
    }
}

impl TryFrom<&Operation> for OperationMsg {
    type Error = ProtocolError;

    fn try_from(op: &Operation) -> Result<Self> {
        let (op_type, payload_json) = match op.kind() {
            OperationKind::Create { payload } => (
                OperationType::Create as i32,
                serde_json::to_string(payload)?,
            ),
            OperationKind::Update { payload } => (
                OperationType::Update as i32,
                serde_json::to_string(payload)?,
            ),
            OperationKind::Delete => (OperationType::Delete as i32, String::new()),
        };

        let dep_vv = VersionVector::from_map(op.dependencies().clone());

        Ok(Self {
            op_id: op.id().to_string(),
            origin_node: op.origin_node().to_string(),
            sequence: op.sequence(),
            logical_timestamp: op.logical_timestamp(),
            collection_id: op.collection().to_string(),
            document_id: op.document_id().to_string(),
            op_type,
            payload_json,
            dependencies: Some(VersionVectorMsg::from(&dep_vv)),
            created_at: op.created_at().to_rfc3339(),
        })
    }
}

impl TryFrom<&OperationMsg> for Operation {
    type Error = ProtocolError;

    fn try_from(msg: &OperationMsg) -> Result<Self> {
        let op_id = OperationId::from_str(&msg.op_id)?;
        let origin_node = NodeId::from_str(&msg.origin_node)?;
        let collection = CollectionId::parse(&msg.collection_id)?;
        let document_id = DocumentId::parse(&msg.document_id)?;

        let kind = match OperationType::try_from(msg.op_type) {
            Ok(OperationType::Create) => {
                let payload: Value = serde_json::from_str(&msg.payload_json)?;
                OperationKind::Create { payload }
            }
            Ok(OperationType::Update) => {
                let payload: Value = serde_json::from_str(&msg.payload_json)?;
                OperationKind::Update { payload }
            }
            Ok(OperationType::Delete) => OperationKind::Delete,
            _ => return Err(ProtocolError::InvalidOperationType(msg.op_type)),
        };

        let deps_vv = match &msg.dependencies {
            Some(vv_msg) => VersionVector::try_from(vv_msg)?,
            None => VersionVector::new(),
        };
        let dependencies: BTreeMap<NodeId, u64> = deps_vv.into();
        let created_at = parse_dt(&msg.created_at)?;

        Ok(Operation::from_persisted(
            op_id,
            origin_node,
            msg.sequence,
            msg.logical_timestamp,
            collection,
            document_id,
            kind,
            dependencies,
            created_at,
        )?)
    }
}

fn parse_dt(raw: &str) -> Result<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(raw)
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(|err| ProtocolError::InvalidTimestamp(raw.to_owned(), err.to_string()))
}
