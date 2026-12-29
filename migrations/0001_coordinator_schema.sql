-- Atlas Coordinator PostgreSQL Schema
-- Stores node registration, metadata, peer relationships, sync sessions, and acknowledgements.
-- Document data and authoritative operation logs remain strictly on individual nodes.

CREATE TABLE IF NOT EXISTS nodes (
    node_id UUID PRIMARY KEY,
    name TEXT NOT NULL,
    listen_addr TEXT,
    status TEXT NOT NULL DEFAULT 'offline',
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_nodes_status ON nodes (status);

CREATE TABLE IF NOT EXISTS node_metadata (
    node_id UUID PRIMARY KEY REFERENCES nodes(node_id) ON DELETE CASCADE,
    labels JSONB NOT NULL DEFAULT '{}'::jsonb,
    capabilities JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS peer_relationships (
    node_id UUID NOT NULL REFERENCES nodes(node_id) ON DELETE CASCADE,
    peer_node_id UUID NOT NULL REFERENCES nodes(node_id) ON DELETE CASCADE,
    peer_addr TEXT NOT NULL,
    relationship_state TEXT NOT NULL DEFAULT 'discovered',
    last_sync_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (node_id, peer_node_id)
);

CREATE TABLE IF NOT EXISTS sync_sessions (
    session_id UUID PRIMARY KEY,
    initiator_node_id UUID NOT NULL REFERENCES nodes(node_id) ON DELETE CASCADE,
    responder_node_id UUID NOT NULL REFERENCES nodes(node_id) ON DELETE CASCADE,
    status TEXT NOT NULL DEFAULT 'in_progress',
    operations_transferred BIGINT NOT NULL DEFAULT 0,
    error_message TEXT,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_sync_sessions_status ON sync_sessions (status);
CREATE INDEX IF NOT EXISTS idx_sync_sessions_nodes ON sync_sessions (initiator_node_id, responder_node_id);

CREATE TABLE IF NOT EXISTS sync_acknowledgements (
    session_id UUID NOT NULL REFERENCES sync_sessions(session_id) ON DELETE CASCADE,
    acking_node_id UUID NOT NULL REFERENCES nodes(node_id) ON DELETE CASCADE,
    origin_node_id UUID NOT NULL,
    acked_sequence BIGINT NOT NULL,
    acknowledged_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (session_id, acking_node_id, origin_node_id)
);
