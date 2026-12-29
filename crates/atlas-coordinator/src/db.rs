//! PostgreSQL connection pool and schema migration runner.

use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use tracing::info;

use crate::error::Result;

const MIGRATION_0001: &str = include_str!("../../../migrations/0001_coordinator_schema.sql");

/// Connects to PostgreSQL and ensures the coordinator schema is applied.
pub async fn connect_and_migrate(database_url: &str) -> Result<PgPool> {
    let pool = PgPoolOptions::new()
        .max_connections(10)
        .connect(database_url)
        .await?;
    apply_migrations(&pool).await?;
    Ok(pool)
}

/// Applies idempotent coordinator SQL migrations on `pool`.
pub async fn apply_migrations(pool: &PgPool) -> Result<()> {
    sqlx::raw_sql(MIGRATION_0001).execute(pool).await?;
    info!("applied coordinator postgresql schema");
    Ok(())
}
