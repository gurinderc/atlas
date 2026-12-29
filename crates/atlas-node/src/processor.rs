//! Incoming operation validation, deduplication, and deterministic application.

use atlas_core::{Document, Operation, OperationKind};
use atlas_storage::{AtomicMutation, DocumentRepository, OperationLog};
use chrono::Utc;

use crate::documents::merge_payload;
use crate::error::{NodeError, Result};
use crate::node::AtlasNode;

/// Result of processing an incoming operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApplyOutcome {
    /// Operation was validated, persisted, and applied to document state.
    Applied,
    /// Operation was already present in the local log; no state was changed.
    Duplicate,
    /// Operation was persisted in the log but ignored due to a newer tombstone.
    IgnoredDeleted,
}

impl AtlasNode {
    /// Validates, deduplicates, and applies an incoming operation atomically.
    pub fn apply_operation(&mut self, op: &Operation) -> Result<ApplyOutcome> {
        self.ensure_active()?;
        validate_operation(op)?;

        if OperationLog::new(&mut self.store).exists(op.id())?
            || self
                .version_vector
                .contains(&op.origin_node(), op.sequence())
        {
            return Ok(ApplyOutcome::Duplicate);
        }

        let existing =
            DocumentRepository::new(&mut self.store).get(op.collection(), op.document_id())?;

        let outcome = match (op.kind(), existing) {
            (OperationKind::Create { payload }, None) => {
                let mut doc = Document::new(
                    op.document_id().clone(),
                    op.collection().clone(),
                    payload.clone(),
                    op.origin_node(),
                    op.logical_timestamp(),
                );
                doc.created_at = op.created_at();
                doc.updated_at = op.created_at();

                self.store.commit_atomic_mutation(AtomicMutation::Insert {
                    document: &doc,
                    operation: op,
                })?;
                ApplyOutcome::Applied
            }
            (OperationKind::Create { payload }, Some(mut doc)) => {
                if doc.is_deleted() && doc.version.logical_timestamp >= op.logical_timestamp() {
                    OperationLog::new(&mut self.store).append(op)?;
                    ApplyOutcome::IgnoredDeleted
                } else {
                    doc.payload = payload.clone();
                    doc.deletion = atlas_core::DeletionState::active();
                    doc.updated_at = op.created_at();
                    doc.updated_by = op.origin_node();
                    doc.version.revision += 1;
                    doc.version.logical_timestamp = op.logical_timestamp();
                    doc.version.updated_by = op.origin_node();

                    self.store.commit_atomic_mutation(AtomicMutation::Update {
                        document: &doc,
                        operation: op,
                    })?;
                    ApplyOutcome::Applied
                }
            }
            (OperationKind::Update { payload }, Some(mut doc)) => {
                if doc.is_deleted() && doc.version.logical_timestamp >= op.logical_timestamp() {
                    OperationLog::new(&mut self.store).append(op)?;
                    ApplyOutcome::IgnoredDeleted
                } else {
                    merge_payload(&mut doc.payload, payload);
                    doc.updated_at = op.created_at();
                    doc.updated_by = op.origin_node();
                    doc.version.revision += 1;
                    doc.version.logical_timestamp =
                        doc.version.logical_timestamp.max(op.logical_timestamp());
                    doc.version.updated_by = op.origin_node();

                    self.store.commit_atomic_mutation(AtomicMutation::Update {
                        document: &doc,
                        operation: op,
                    })?;
                    ApplyOutcome::Applied
                }
            }
            (OperationKind::Update { payload }, None) => {
                // Out-of-order update arrived before create: materialise document from update payload.
                let mut doc = Document::new(
                    op.document_id().clone(),
                    op.collection().clone(),
                    payload.clone(),
                    op.origin_node(),
                    op.logical_timestamp(),
                );
                doc.created_at = op.created_at();
                doc.updated_at = op.created_at();

                self.store.commit_atomic_mutation(AtomicMutation::Insert {
                    document: &doc,
                    operation: op,
                })?;
                ApplyOutcome::Applied
            }
            (OperationKind::Delete, Some(_doc)) => {
                self.store.commit_atomic_mutation(AtomicMutation::Delete {
                    collection: op.collection(),
                    document_id: op.document_id(),
                    deleted_by: op.origin_node(),
                    deleted_at: Utc::now(),
                    logical_timestamp: op.logical_timestamp(),
                    operation: op,
                })?;
                ApplyOutcome::Applied
            }
            (OperationKind::Delete, None) => {
                // Record operation and a tombstone document so future stale writes cannot resurrect it.
                let mut doc = Document::new(
                    op.document_id().clone(),
                    op.collection().clone(),
                    serde_json::Value::Null,
                    op.origin_node(),
                    op.logical_timestamp(),
                );
                doc.deletion =
                    atlas_core::DeletionState::deleted(op.origin_node(), op.created_at());
                self.store.commit_atomic_mutation(AtomicMutation::Insert {
                    document: &doc,
                    operation: op,
                })?;
                ApplyOutcome::Applied
            }
        };

        self.logical_clock = self.logical_clock.max(op.logical_timestamp());
        self.version_vector.observe(op.origin_node(), op.sequence());

        Ok(outcome)
    }
}

fn validate_operation(op: &Operation) -> Result<()> {
    if op.sequence() == 0 {
        return Err(NodeError::InvalidOperation(
            "operation sequence must be >= 1".to_owned(),
        ));
    }
    if op.logical_timestamp() == 0 {
        return Err(NodeError::InvalidOperation(
            "operation logical timestamp must be >= 1".to_owned(),
        ));
    }
    if op.collection().as_str().trim().is_empty() {
        return Err(NodeError::InvalidOperation(
            "operation collection cannot be empty".to_owned(),
        ));
    }
    if op.document_id().as_str().trim().is_empty() {
        return Err(NodeError::InvalidOperation(
            "operation document_id cannot be empty".to_owned(),
        ));
    }
    Ok(())
}
