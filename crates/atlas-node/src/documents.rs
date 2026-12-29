//! Node-level local document operations that atomically generate immutable operations.

use atlas_core::{CollectionId, Document, DocumentId, Operation, OperationKind};
use atlas_storage::{AtomicMutation, DocumentRepository, OperationLog};
use chrono::Utc;
use serde_json::Value;

use crate::error::{NodeError, Result};
use crate::node::AtlasNode;

impl AtlasNode {
    /// Creates a new document in `collection` and atomically persists an immutable `Create` operation.
    pub fn create_document(
        &mut self,
        collection: CollectionId,
        document_id: Option<DocumentId>,
        payload: Value,
    ) -> Result<(Document, Operation)> {
        self.ensure_active()?;

        let doc_id = document_id.unwrap_or_default();
        if let Some(existing) =
            DocumentRepository::new(&mut self.store).get(&collection, &doc_id)?
        {
            if !existing.is_deleted() {
                return Err(NodeError::DocumentAlreadyExists {
                    collection: collection.to_string(),
                    document_id: doc_id.to_string(),
                });
            }
        }

        let next_seq = self.local_sequence + 1;
        let next_clock = self.logical_clock + 1;
        let deps = self.version_vector.entries().clone();

        let doc = Document::new(
            doc_id.clone(),
            collection.clone(),
            payload.clone(),
            self.identity.id,
            next_clock,
        );
        let op = Operation::new(
            self.identity.id,
            next_seq,
            next_clock,
            collection,
            doc_id,
            OperationKind::Create { payload },
            deps,
        )?;

        self.store.commit_atomic_mutation(AtomicMutation::Insert {
            document: &doc,
            operation: &op,
        })?;

        self.local_sequence = next_seq;
        self.logical_clock = next_clock;
        self.version_vector.observe(self.identity.id, next_seq);

        Ok((doc, op))
    }

    /// Reads a document by `(collection, document_id)`.
    pub fn get_document(
        &mut self,
        collection: &CollectionId,
        document_id: &DocumentId,
    ) -> Result<Option<Document>> {
        Ok(DocumentRepository::new(&mut self.store).get(collection, document_id)?)
    }

    /// Updates an existing active document and atomically persists an immutable `Update` operation.
    /// When both existing and incoming payloads are JSON objects, top-level keys are merged.
    pub fn update_document(
        &mut self,
        collection: CollectionId,
        document_id: DocumentId,
        payload: Value,
    ) -> Result<(Document, Operation)> {
        self.ensure_active()?;

        let mut doc = DocumentRepository::new(&mut self.store)
            .get(&collection, &document_id)?
            .ok_or_else(|| NodeError::DocumentNotFound {
                collection: collection.to_string(),
                document_id: document_id.to_string(),
            })?;

        if doc.is_deleted() {
            return Err(NodeError::DocumentDeleted {
                collection: collection.to_string(),
                document_id: document_id.to_string(),
            });
        }

        let next_seq = self.local_sequence + 1;
        let next_clock = self.logical_clock + 1;
        let deps = self.version_vector.entries().clone();

        merge_payload(&mut doc.payload, &payload);
        doc.updated_at = Utc::now();
        doc.updated_by = self.identity.id;
        doc.version.revision += 1;
        doc.version.logical_timestamp = next_clock;
        doc.version.updated_by = self.identity.id;

        let op = Operation::new(
            self.identity.id,
            next_seq,
            next_clock,
            collection,
            document_id,
            OperationKind::Update { payload },
            deps,
        )?;

        self.store.commit_atomic_mutation(AtomicMutation::Update {
            document: &doc,
            operation: &op,
        })?;

        self.local_sequence = next_seq;
        self.logical_clock = next_clock;
        self.version_vector.observe(self.identity.id, next_seq);

        Ok((doc, op))
    }

    /// Soft-deletes a document, records a tombstone, and atomically persists a `Delete` operation.
    pub fn delete_document(
        &mut self,
        collection: CollectionId,
        document_id: DocumentId,
    ) -> Result<Operation> {
        self.ensure_active()?;

        let doc = DocumentRepository::new(&mut self.store)
            .get(&collection, &document_id)?
            .ok_or_else(|| NodeError::DocumentNotFound {
                collection: collection.to_string(),
                document_id: document_id.to_string(),
            })?;

        if doc.is_deleted() {
            return Err(NodeError::DocumentDeleted {
                collection: collection.to_string(),
                document_id: document_id.to_string(),
            });
        }

        let next_seq = self.local_sequence + 1;
        let next_clock = self.logical_clock + 1;
        let deps = self.version_vector.entries().clone();
        let deleted_at = Utc::now();

        let op = Operation::new(
            self.identity.id,
            next_seq,
            next_clock,
            collection.clone(),
            document_id.clone(),
            OperationKind::Delete,
            deps,
        )?;

        self.store.commit_atomic_mutation(AtomicMutation::Delete {
            collection: &collection,
            document_id: &document_id,
            deleted_by: self.identity.id,
            deleted_at,
            logical_timestamp: next_clock,
            operation: &op,
        })?;

        self.local_sequence = next_seq;
        self.logical_clock = next_clock;
        self.version_vector.observe(self.identity.id, next_seq);

        Ok(op)
    }

    /// Lists documents, optionally filtered by collection.
    pub fn list_documents(
        &mut self,
        collection: Option<&CollectionId>,
        include_deleted: bool,
    ) -> Result<Vec<Document>> {
        Ok(DocumentRepository::new(&mut self.store).list(collection, include_deleted)?)
    }

    /// Lists all collections present in local storage.
    pub fn list_collections(&mut self) -> Result<Vec<CollectionId>> {
        Ok(DocumentRepository::new(&mut self.store).list_collections()?)
    }

    /// Lists persisted operations in causal/logical order.
    pub fn list_operations(
        &mut self,
        origin_node: Option<atlas_core::NodeId>,
        collection: Option<&CollectionId>,
        limit: Option<usize>,
    ) -> Result<Vec<Operation>> {
        Ok(OperationLog::new(&mut self.store).list(origin_node, collection, limit)?)
    }
}

pub(crate) fn merge_payload(target: &mut Value, incoming: &Value) {
    match (target, incoming) {
        (Value::Object(target_map), Value::Object(incoming_map)) => {
            for (k, v) in incoming_map {
                target_map.insert(k.clone(), v.clone());
            }
        }
        (target_slot, incoming_val) => {
            *target_slot = incoming_val.clone();
        }
    }
}
