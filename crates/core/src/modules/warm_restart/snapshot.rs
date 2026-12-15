// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! One database snapshot shared by every warm seed reader: a REPEATABLE READ transaction exports
//! it, and each reader imports it, so all of them see the rows at the resume point. The readers
//! use their own pool, so the seeds never take connections from block writes.

use std::time::Duration;

use sea_orm::DatabaseConnection;
use sea_orm::sqlx::{self, PgPool, Postgres, Transaction, postgres::PgPoolOptions};

/// The parallel readers of one seed. The pool also fits the exporter and one more reader.
pub const SEED_READERS: usize = 8;

const BEGIN_READ: &str = "BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY";

/// The exporting transaction. The snapshot stays importable until this is dropped.
pub struct ExportedSnapshot {
    pool: PgPool,
    id: String,
    _export: Transaction<'static, Postgres>,
}

impl ExportedSnapshot {
    pub async fn open(db: &DatabaseConnection) -> Result<Self, sqlx::Error> {
        let options = db.get_postgres_connection_pool().connect_options();
        let pool = PgPoolOptions::new()
            .max_connections(SEED_READERS as u32 + 2)
            // A reader may wait for another seed's readers to finish.
            .acquire_timeout(Duration::from_secs(3_600))
            .connect_with((*options).clone())
            .await?;
        let mut export = pool.begin_with(BEGIN_READ).await?;
        let id: String = sqlx::query_scalar("SELECT pg_export_snapshot()")
            .fetch_one(&mut *export)
            .await?;
        Ok(Self {
            pool,
            id,
            _export: export,
        })
    }

    /// A new read-only transaction on its own connection that sees the exported snapshot.
    pub async fn import(&self) -> Result<Transaction<'static, Postgres>, sqlx::Error> {
        let mut reader = self.pool.begin_with(BEGIN_READ).await?;
        sqlx::query(&format!("SET TRANSACTION SNAPSHOT '{}'", self.id))
            .persistent(false)
            .execute(&mut *reader)
            .await?;
        Ok(reader)
    }
}

/// A LATERAL subquery `newest` with the newest row of `key` over both account tables.
pub fn newest_row(key: &str) -> String {
    format!(
        "LATERAL (SELECT owner, lamports, slot, data FROM ( \
            SELECT owner, lamports, slot, data FROM accounts WHERE pubkey = {key} \
            UNION ALL \
            SELECT owner, lamports, slot, data FROM snapshot_accounts WHERE pubkey = {key} \
         ) versions ORDER BY slot DESC, lamports DESC LIMIT 1) newest"
    )
}
