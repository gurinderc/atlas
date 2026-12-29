//! Conflict detection for concurrent document and field mutations.

use std::collections::BTreeSet;

use atlas_core::{CausalOrder, Operation, OperationKind, VersionVector};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Causal relationship between an incoming operation and an existing operation
/// targeting the same document.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "relation", rename_all = "snake_case")]
pub enum OperationRelation {
    /// Identical operation ID or `(origin_node, sequence)`.
    Duplicate,
    /// One operation causally precedes the other.
    Sequential,
    /// Neither operation causally precedes the other.
    Concurrent { overlapping_fields: Vec<String> },
    /// An update or create arrived for a document currently marked deleted.
    UpdateAfterDelete,
}

/// A detected conflict between an existing operation and an incoming operation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DetectedConflict {
    pub existing_op_id: atlas_core::OperationId,
    pub incoming_op_id: atlas_core::OperationId,
    pub relation: OperationRelation,
}

/// Builds the full causal version vector representing an operation (its dependencies
/// plus its own `(origin_node, sequence)`).
pub fn operation_version_vector(op: &Operation) -> VersionVector {
    let mut vv = VersionVector::from_map(op.dependencies().clone());
    vv.observe(op.origin_node(), op.sequence());
    vv
}

/// Extracts top-level JSON object keys touched by an operation, or `["$value"]`
/// for non-object payloads.
pub fn touched_fields(op: &Operation) -> BTreeSet<String> {
    match op.kind() {
        OperationKind::Create { payload } | OperationKind::Update { payload } => match payload {
            Value::Object(map) => map.keys().cloned().collect(),
            _ => {
                let mut set = BTreeSet::new();
                set.insert("$value".to_owned());
                set
            }
        },
        OperationKind::Delete => {
            let mut set = BTreeSet::new();
            set.insert("$delete".to_owned());
            set
        }
    }
}

/// Classifies the relationship between an `existing` operation and an `incoming`
/// operation on the same document.
pub fn classify_operation_pair(
    existing: &Operation,
    incoming: &Operation,
    doc_is_deleted: bool,
) -> OperationRelation {
    if existing.id() == incoming.id()
        || (existing.origin_node() == incoming.origin_node()
            && existing.sequence() == incoming.sequence())
    {
        return OperationRelation::Duplicate;
    }

    if doc_is_deleted
        && matches!(
            incoming.kind(),
            OperationKind::Create { .. } | OperationKind::Update { .. }
        )
        && matches!(existing.kind(), OperationKind::Delete)
    {
        return OperationRelation::UpdateAfterDelete;
    }

    let existing_vv = operation_version_vector(existing);
    let incoming_vv = operation_version_vector(incoming);

    match existing_vv.compare(&incoming_vv) {
        CausalOrder::Equal => OperationRelation::Duplicate,
        CausalOrder::Before | CausalOrder::After => OperationRelation::Sequential,
        CausalOrder::Concurrent => {
            let a_fields = touched_fields(existing);
            let b_fields = touched_fields(incoming);
            let overlapping_fields: Vec<String> =
                a_fields.intersection(&b_fields).cloned().collect();
            OperationRelation::Concurrent { overlapping_fields }
        }
    }
}

/// Inspects a document's operation history and returns all detected conflicts
/// (concurrent operations or updates against a deleted document) for `incoming`.
pub fn detect_document_conflicts(
    history: &[Operation],
    incoming: &Operation,
    doc_is_deleted: bool,
) -> Vec<DetectedConflict> {
    let mut conflicts = Vec::new();
    for existing in history {
        if existing.collection() != incoming.collection()
            || existing.document_id() != incoming.document_id()
        {
            continue;
        }
        let relation = classify_operation_pair(existing, incoming, doc_is_deleted);
        match relation {
            OperationRelation::Concurrent { .. } | OperationRelation::UpdateAfterDelete => {
                conflicts.push(DetectedConflict {
                    existing_op_id: existing.id(),
                    incoming_op_id: incoming.id(),
                    relation,
                });
            }
            OperationRelation::Duplicate | OperationRelation::Sequential => {}
        }
    }
    conflicts
}
