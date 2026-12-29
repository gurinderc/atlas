//! SQLite connection management and schema initialisation.

use std::path::Path;

use chrono::Utc;
use rusqlite::{Connection, TransactionBehavior};
use tracing::debug;

use crate::error::Result;

/// Current SQLite schema version.
pub const SCHEMA_VERSION: u32 = 1;

const SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS schema_metadata (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS node_metadata (
    node_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    listen_addr TEXT,
    labels_json TEXT NOT NULL,
    state TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS collections (
    collection_id TEXT PRIMARY KEY,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS documents (
    collection_id TEXT NOT NULL,
    document_id TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    created_by TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    updated_by TEXT NOT NULL,
    is_deleted INTEGER NOT NULL DEFAULT 0,
    deleted_at TEXT,
    deleted_by TEXT,
    revision INTEGER NOT NULL,
    logical_timestamp INTEGER NOT NULL,
    version_updated_by TEXT NOT NULL,
    PRIMARY KEY (collection_id, document_id),
    FOREIGN KEY (collection_id) REFERENCES collections(collection_id)
);

CREATE INDEX IF NOT EXISTS idx_documents_collection_deleted
    ON documents(collection_id, is_deleted);

CREATE TABLE IF NOT EXISTS operations (
    op_id TEXT PRIMARY KEY,
    origin_node TEXT NOT NULL,
    sequence INTEGER NOT NULL,
    logical_timestamp INTEGER NOT NULL,
    collection_id TEXT NOT NULL,
    document_id TEXT NOT NULL,
    op_kind TEXT NOT NULL,
    payload_json TEXT,
    dependencies_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    received_at TEXT NOT NULL,
    UNIQUE (origin_node, sequence)
);

CREATE INDEX IF NOT EXISTS idx_operations_origin_seq
    ON operations(origin_node, sequence);

CREATE INDEX IF NOT EXISTS idx_operations_doc
    ON operations(collection_id, document_id);

CREATE TRIGGER IF NOT EXISTS prevent_operations_update
BEFORE UPDATE ON operations
BEGIN
    SELECT RAISE(ABORT, 'operations table is append-only; updates are forbidden');
END;

CREATE TABLE IF NOT EXISTS tombstones (
    collection_id TEXT NOT NULL,
    document_id TEXT NOT NULL,
    deleted_by TEXT NOT NULL,
    deleted_at TEXT NOT NULL,
    logical_timestamp INTEGER NOT NULL,
    op_id TEXT NOT NULL,
    PRIMARY KEY (collection_id, document_id)
);
"#;

/// Local SQLite storage handle for a single Atlas node.
pub struct SqliteStore {
    conn: Connection,
}

impl SqliteStore {
    /// Opens (or creates) a durable SQLite database at `path`, enables WAL mode,
    /// and ensures the schema is initialised.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)
                    .map_err(|err| rusqlite::Error::ToSqlConversionFailure(Box::new(err)))?;
            }
        }
        let conn = Connection::open(path)?;
        Self::from_connection(conn)
    }

    /// Opens an in-memory SQLite database (useful for ephemeral or local CLI runs).
    pub fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        Self::from_connection(conn)
    }

    fn from_connection(mut conn: Connection) -> Result<Self> {
        configure_connection(&conn)?;
        initialize_schema(&mut conn)?;
        Ok(Self { conn })
    }

    /// Returns a shared reference to the underlying SQLite connection.
    pub fn connection(&self) -> &Connection {
        &self.conn
    }

    /// Returns a mutable reference to the underlying SQLite connection.
    pub fn connection_mut(&mut self) -> &mut Connection {
        &mut self.conn
    }
}

fn configure_connection(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "
        PRAGMA journal_mode = WAL;
        PRAGMA synchronous = NORMAL;
        PRAGMA foreign_keys = ON;
        PRAGMA busy_timeout = 5000;
        ",
    )?;
    Ok(())
}

fn initialize_schema(conn: &mut Connection) -> Result<()> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute_batch(SCHEMA_SQL)?;
    let now = Utc::now().to_rfc3339();
    tx.execute(
        "
        INSERT INTO schema_metadata (key, value, updated_at)
        VALUES ('schema_version', ?1, ?2)
        ON CONFLICT(key) DO UPDATE SET
            value = excluded.value,
            updated_at = excluded.updated_at
        ",
        rusqlite::params![SCHEMA_VERSION.to_string(), now],
    )?;
    tx.commit()?;
    debug!(schema_version = SCHEMA_VERSION, "initialised sqlite schema");
    Ok(())
}
