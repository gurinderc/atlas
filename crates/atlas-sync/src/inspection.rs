//! Conflict inspection and reporting across documents.

use std::collections::BTreeMap;

use atlas_core::{CollectionId, DocumentId, Operation};
use atlas_storage::{OperationLog, SqliteStore};
use serde::{Deserialize, Serialize};

use crate::error::Result;
use crate::resolution::{resolve_document_history, ConflictResolution};

/// Aggregated conflict inspection report for a document or entire node.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ConflictReport {
    pub total_conflicts: usize,
    pub resolutions: Vec<ConflictResolution>,
}

/// Inspects all resolved conflicts for a single document from its persisted operation history.
pub fn inspect_document_conflicts(
    store: &mut SqliteStore,
    collection: &CollectionId,
    document_id: &DocumentId,
) -> Result<ConflictReport> {
    let ops = OperationLog::new(store).list_for_document(collection, document_id)?;
    let resolutions = resolve_document_history(&ops)
        .map(|resolved| resolved.conflicts)
        .unwrap_or_default();
    Ok(ConflictReport {
        total_conflicts: resolutions.len(),
        resolutions,
    })
}

/// Inspects all resolved conflicts across every document in the local operation log.
pub fn inspect_all_conflicts(store: &mut SqliteStore) -> Result<ConflictReport> {
    let ops = OperationLog::new(store).list(None, None, None)?;
    let mut grouped: BTreeMap<(CollectionId, DocumentId), Vec<Operation>> = BTreeMap::new();
    for op in ops {
        grouped
            .entry((op.collection().clone(), op.document_id().clone()))
            .or_default()
            .push(op);
    }

    let mut all_resolutions = Vec::new();
    for doc_ops in grouped.into_values() {
        if let Some(resolved) = resolve_document_history(&doc_ops) {
            all_resolutions.extend(resolved.conflicts);
        }
    }

    Ok(ConflictReport {
        total_conflicts: all_resolutions.len(),
        resolutions: all_resolutions,
    })
}
