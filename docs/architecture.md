# Atlas Architecture

## 1. System Architecture
Atlas is a local-first distributed data synchronisation engine. Each node operates autonomously with an embedded SQLite database, communicates peer-to-peer over gRPC, and optionally uses a PostgreSQL-backed coordinator for peer discovery and session tracking. Atlas Studio (React/TypeScript) provides a read/inspection and management UI over node and coordinator HTTP APIs.

## 2. Crate Responsibilities
- `atlas-core`: Shared domain types (node identity, document model, immutable operations, version vectors, errors).
- `atlas-storage`: Durable local SQLite persistence (schema, document repository, append-only operation log, tombstones, snapshots, recovery).
- `atlas-protocol`: Protobuf contracts (`proto/`) and Tonic gRPC server/client transport.
- `atlas-sync`: Incremental change discovery, bidirectional operation exchange, conflict detection, deterministic field-level resolution, pending queue, and reconnection.
- `atlas-node`: Standalone node runtime, local mutation APIs, operation processor, HTTP inspection API, and CLI.
- `atlas-coordinator`: PostgreSQL-backed node registry, peer discovery, and sync session coordination.

## 3. Communication Boundaries
- **Node <-> Node**: gRPC (`tonic`) for metadata exchange, version-vector comparison, and operation replication.
- **Node <-> Coordinator**: gRPC/HTTP for registration, heartbeat, and peer discovery. Nodes never block local writes if the coordinator is unreachable.
- **Studio <-> Node / Coordinator**: HTTP/JSON (`axum`) for inspecting nodes, documents, operations, sync sessions, and conflicts.

## 4. Storage Ownership
- **Node SQLite**: Authoritative store for that node's identity, local documents, tombstones, append-only operation log, causal metadata, and pending sync queue.
- **Coordinator PostgreSQL**: Non-authoritative coordination store for registered nodes, peer relationships, sync sessions, and acknowledgements. It never stores the authoritative document state.

## 5. Synchronisation Model
Mutations produce immutable operations stamped with `(node_id, sequence, logical_timestamp)` and causal dependencies (`VersionVector`). Peers exchange version vectors to discover missing operations incrementally, validate and persist incoming operations idempotently, and resolve concurrent field conflicts deterministically using logical timestamps with node ID tie-breakers. Deletions propagate as tombstones.

## 6. Error-Handling Conventions
Library crates define typed error enums with `thiserror`; no panics or `.unwrap()` in runtime paths. Network/peer unavailability is treated as a normal offline state rather than a fatal error.

## 7. Data Lifecycle
1. Local write -> validate -> persist document + append immutable operation atomically in SQLite -> enqueue for peers.
2. Sync -> exchange version vectors -> stream missing operations -> validate & deduplicate -> detect/resolve conflicts -> persist & update version vector -> acknowledge.
3. Delete -> record tombstone -> propagate -> compact only after peer acknowledgement.
