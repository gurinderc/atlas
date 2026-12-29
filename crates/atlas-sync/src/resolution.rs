//! Deterministic field-level last-writer-wins (LWW) conflict resolution.
//!
//! # Policy & Limitations
//! - Independent field updates on JSON objects are merged without loss.
//! - Concurrent updates to the same field are resolved deterministically using
//!   `(logical_timestamp, origin_node, sequence)` — never wall-clock time.
//! - Deletions are tracked via tombstones; an older concurrent update cannot
//!   resurrect a deleted document.
//! - **Limitations**:
//!   1. Nested JSON objects are replaced at the top-level field boundary rather
//!      than deep-merged recursively.
//!   2. Array fields are replaced atomically as a single field value rather than
//!      merged element-by-element.
//!   3. Tie-breaking by `NodeId` is arbitrary (lexicographical UUID) when two
//!      nodes emit operations at the exact same logical timestamp.

use std::collections::{BTreeMap, BTreeSet};

use atlas_core::{
    CollectionId, DeletionState, Document, DocumentId, DocumentVersion, NodeId, Operation,
    OperationId, OperationKind,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::conflict::{classify_operation_pair, OperationRelation};

/// Total deterministic ordering key for an operation: `(logical_timestamp, origin_node, sequence)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct OpOrderKey {
    pub logical_timestamp: u64,
    pub origin_node: NodeId,
    pub sequence: u64,
}

impl From<&Operation> for OpOrderKey {
    fn from(op: &Operation) -> Self {
        Self {
            logical_timestamp: op.logical_timestamp(),
            origin_node: op.origin_node(),
            sequence: op.sequence(),
        }
    }
}

/// Recorded field-level or document-level conflict and its deterministic resolution.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConflictResolution {
    pub collection: CollectionId,
    pub document_id: DocumentId,
    pub field: String,
    pub winning_op_id: OperationId,
    pub losing_op_id: OperationId,
    pub winning_node: NodeId,
    pub losing_node: NodeId,
    pub winning_value: Value,
    pub losing_value: Value,
    pub winning_timestamp: u64,
    pub losing_timestamp: u64,
    pub participating_nodes: Vec<NodeId>,
}

/// Output of deterministically folding a document's operation history.
#[derive(Debug, Clone)]
pub struct ResolvedDocument {
    pub document: Document,
    pub conflicts: Vec<ConflictResolution>,
}

struct FieldEntry {
    value: Value,
    stamp: OpOrderKey,
    op_id: OperationId,
    op_ref_idx: usize,
}

/// Deterministically resolves a document's state from all persisted operations
/// targeting `(collection, document_id)`.
///
/// Returns `None` if `ops` is empty.
pub fn resolve_document_history(ops: &[Operation]) -> Option<ResolvedDocument> {
    if ops.is_empty() {
        return None;
    }

    let mut ordered: Vec<&Operation> = ops.iter().collect();
    ordered.sort_by_key(|op| OpOrderKey::from(*op));

    let first = ordered[0];
    let collection = first.collection().clone();
    let document_id = first.document_id().clone();
    let created_at = first.created_at();
    let created_by = first.origin_node();

    let mut fields: BTreeMap<String, FieldEntry> = BTreeMap::new();
    let mut scalar_entry: Option<FieldEntry> = None;
    let mut tombstone: Option<(OpOrderKey, NodeId, DateTime<Utc>, OperationId)> = None;
    let mut conflicts = Vec::new();
    let mut participating: BTreeSet<NodeId> = BTreeSet::new();
    let mut last_updated_at = created_at;
    let mut last_updated_by = created_by;
    let mut last_ts = first.logical_timestamp();
    let mut revision = 0u64;

    for (idx, op) in ordered.iter().enumerate() {
        participating.insert(op.origin_node());
        let key = OpOrderKey::from(*op);
        revision += 1;
        last_updated_at = op.created_at();
        last_updated_by = op.origin_node();
        last_ts = last_ts.max(op.logical_timestamp());

        match op.kind() {
            OperationKind::Create { payload } | OperationKind::Update { payload } => {
                // If a newer tombstone exists, this older write cannot resurrect the document.
                if let Some((tomb_key, tomb_node, _, tomb_op_id)) = tombstone {
                    if key < tomb_key {
                        conflicts.push(ConflictResolution {
                            collection: collection.clone(),
                            document_id: document_id.clone(),
                            field: "$delete".to_owned(),
                            winning_op_id: tomb_op_id,
                            losing_op_id: op.id(),
                            winning_node: tomb_node,
                            losing_node: op.origin_node(),
                            winning_value: Value::Null,
                            losing_value: payload.clone(),
                            winning_timestamp: tomb_key.logical_timestamp,
                            losing_timestamp: key.logical_timestamp,
                            participating_nodes: participating.iter().copied().collect(),
                        });
                        continue;
                    }
                    // A strictly newer Create revives the document.
                    if matches!(op.kind(), OperationKind::Create { .. }) && key > tomb_key {
                        tombstone = None;
                    } else {
                        // Update against deleted document with higher key still respects tombstone.
                        continue;
                    }
                }

                match payload {
                    Value::Object(map) => {
                        scalar_entry = None;
                        for (field_name, val) in map {
                            if let Some(prev) = fields.get(field_name) {
                                let prev_op = ordered[prev.op_ref_idx];
                                if matches!(
                                    classify_operation_pair(prev_op, op, false),
                                    OperationRelation::Concurrent { .. }
                                ) {
                                    conflicts.push(ConflictResolution {
                                        collection: collection.clone(),
                                        document_id: document_id.clone(),
                                        field: field_name.clone(),
                                        winning_op_id: op.id(),
                                        losing_op_id: prev.op_id,
                                        winning_node: op.origin_node(),
                                        losing_node: prev.stamp.origin_node,
                                        winning_value: val.clone(),
                                        losing_value: prev.value.clone(),
                                        winning_timestamp: key.logical_timestamp,
                                        losing_timestamp: prev.stamp.logical_timestamp,
                                        participating_nodes: vec![
                                            prev.stamp.origin_node,
                                            op.origin_node(),
                                        ],
                                    });
                                }
                            }
                            fields.insert(
                                field_name.clone(),
                                FieldEntry {
                                    value: val.clone(),
                                    stamp: key,
                                    op_id: op.id(),
                                    op_ref_idx: idx,
                                },
                            );
                        }
                    }
                    other => {
                        fields.clear();
                        if let Some(prev) = &scalar_entry {
                            let prev_op = ordered[prev.op_ref_idx];
                            if matches!(
                                classify_operation_pair(prev_op, op, false),
                                OperationRelation::Concurrent { .. }
                            ) {
                                conflicts.push(ConflictResolution {
                                    collection: collection.clone(),
                                    document_id: document_id.clone(),
                                    field: "$value".to_owned(),
                                    winning_op_id: op.id(),
                                    losing_op_id: prev.op_id,
                                    winning_node: op.origin_node(),
                                    losing_node: prev.stamp.origin_node,
                                    winning_value: other.clone(),
                                    losing_value: prev.value.clone(),
                                    winning_timestamp: key.logical_timestamp,
                                    losing_timestamp: prev.stamp.logical_timestamp,
                                    participating_nodes: vec![
                                        prev.stamp.origin_node,
                                        op.origin_node(),
                                    ],
                                });
                            }
                        }
                        scalar_entry = Some(FieldEntry {
                            value: other.clone(),
                            stamp: key,
                            op_id: op.id(),
                            op_ref_idx: idx,
                        });
                    }
                }
            }
            OperationKind::Delete => {
                let should_update_tombstone = match tombstone {
                    Some((prev_key, _, _, _)) => key > prev_key,
                    None => true,
                };
                if should_update_tombstone {
                    tombstone = Some((key, op.origin_node(), op.created_at(), op.id()));
                }
            }
        }
    }

    let payload = if let Some(scalar) = scalar_entry {
        scalar.value
    } else {
        let mut map = Map::new();
        for (k, entry) in fields {
            map.insert(k, entry.value);
        }
        Value::Object(map)
    };

    let deletion = match tombstone {
        Some((_, by, at, _)) => DeletionState::deleted(by, at),
        None => DeletionState::active(),
    };

    let document = Document {
        id: document_id,
        collection,
        payload,
        created_at,
        created_by,
        updated_at: last_updated_at,
        updated_by: last_updated_by,
        deletion,
        version: DocumentVersion {
            revision,
            logical_timestamp: last_ts,
            updated_by: last_updated_by,
        },
    };

    Some(ResolvedDocument {
        document,
        conflicts,
    })
}
