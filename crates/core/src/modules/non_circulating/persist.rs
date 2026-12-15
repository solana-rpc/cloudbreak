// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! The write path: `from_config` and the member-list upsert the API reads for
//! `nonCirculatingAccounts`. The list is written once at the bootstrap flip and
//! then only on a block that changed membership.

use super::lists::NON_CIRCULATING_ACCOUNTS;
use super::{CLOCK_SYSVAR_ID, NonCirculatingTracker, StakeBlock};
use crate::modules::warm_restart::{ExportedSnapshot, newest_row};
use crate::{IndexConfig, STAKE_PROGRAM_ID};
use futures::TryStreamExt;
use sea_orm::sqlx::{self, Row};
use sea_orm::{
    ConnectionTrait, DatabaseBackend, DatabaseConnection, Statement, Value, sea_query::ArrayType,
};
use solana_pubkey::Pubkey;
use std::time::{Duration, Instant};
use tokio::time::timeout;

/// Timeout for the member-list upsert at the bootstrap flip.
const BOOTSTRAP_TIMEOUT: Duration = Duration::from_secs(60);

impl NonCirculatingTracker {
    /// Enabled when `[supply]` is on. Clears a prior run's member list so a stale list is
    /// never served before the flip. Builds the Stake-owned index only with `[warm-restart]` on.
    pub async fn from_config(db: &DatabaseConnection, config: &IndexConfig) -> Self {
        if !config.supply_enabled() {
            return Self::default();
        }
        if config.snapshot.is_none() {
            panic!("non-circulating membership requires the [snapshot] section for its seed");
        }
        if let Err(e) = db
            .execute_unprepared("DELETE FROM non_circulating_accounts WHERE id = 1")
            .await
        {
            tracing::error!(target: "non_circulating", "failed to clear the prior member list: {:?}", e);
        }
        Self::new(config.warm_restart_enabled())
    }

    /// Creates the index on `table` that a warm restart reads the stake accounts from.
    pub async fn create_stake_index(
        &self,
        db: &DatabaseConnection,
        table: &str,
    ) -> anyhow::Result<()> {
        if !self.builds_stake_index() {
            return Ok(());
        }
        let start_time = Instant::now();
        db.execute_unprepared(&format!(
            "CREATE INDEX IF NOT EXISTS idx_{table}_stake ON {table} (pubkey, slot DESC) \
             WHERE owner = '\\x{}'::bytea;",
            hex::encode(STAKE_PROGRAM_ID)
        ))
        .await?;
        tracing::info!(target: "create_database_indexes", "created idx_{table}_stake in {} seconds", start_time.elapsed().as_secs_f64());
        Ok(())
    }

    /// Seeds the newest stake, pinned and Clock rows at the exported snapshot, then flips Live.
    pub async fn seed_from_db(
        &self,
        db: &DatabaseConnection,
        snapshot: &ExportedSnapshot,
    ) -> anyhow::Result<()> {
        if !self.is_enabled() {
            return Ok(());
        }
        let start_time = Instant::now();
        let stake = format!("'\\x{}'::bytea", hex::encode(STAKE_PROGRAM_ID));
        let sql = format!(
            "SELECT keys.pubkey, newest.owner, newest.lamports, newest.slot, newest.data FROM ( \
                SELECT pubkey FROM accounts WHERE owner = {stake} \
                UNION SELECT pubkey FROM snapshot_accounts WHERE owner = {stake} \
                UNION SELECT unnest($1::bytea[]) \
             ) keys CROSS JOIN {} WHERE newest.lamports > 0",
            newest_row("keys.pubkey")
        );
        let keys: Vec<Vec<u8>> = NON_CIRCULATING_ACCOUNTS
            .iter()
            .chain([&CLOCK_SYSVAR_ID])
            .map(|pubkey| pubkey.to_bytes().to_vec())
            .collect();
        let mut reader = snapshot.import().await?;
        let mut rows = sqlx::query(&sql).bind(keys).fetch(&mut *reader);
        let mut seeded = 0usize;
        while let Some(row) = rows.try_next().await? {
            let pubkey = Pubkey::new_from_array(row.try_get::<[u8; 32], _>("pubkey")?);
            let owner = Pubkey::new_from_array(row.try_get::<[u8; 32], _>("owner")?);
            let lamports = row.try_get::<i64, _>("lamports")? as u64;
            let slot = row.try_get::<i64, _>("slot")? as u64;
            let data: Vec<u8> = row.try_get("data")?;
            self.seed_account(&pubkey, &owner, lamports, &data, slot);
            seeded += 1;
        }
        tracing::info!(target: "non_circulating", "seeded {seeded} accounts from the database in {} seconds", start_time.elapsed().as_secs_f64());
        self.finish_bootstrap_and_persist(db).await;
        anyhow::ensure!(self.is_live(), "non-circulating membership did not go live");
        Ok(())
    }

    /// Flips Live and persists the initial member list. No-op when disabled.
    pub async fn finish_bootstrap_and_persist(&self, db: &DatabaseConnection) {
        if self.finish_bootstrap() {
            persist_members(db, self, BOOTSTRAP_TIMEOUT).await;
        }
    }

    /// Re-persists the member list after a block that changed it.
    pub async fn persist_block(
        &self,
        block: &StakeBlock,
        db: &DatabaseConnection,
        config: &IndexConfig,
    ) {
        if block.members_changed {
            let query_timeout = Duration::from_secs(config.database.save_block_queries_timeout);
            persist_members(db, self, query_timeout).await;
        }
    }
}

async fn persist_members(
    db: &DatabaseConnection,
    tracker: &NonCirculatingTracker,
    query_timeout: Duration,
) {
    let (slot, members) = tracker.members();
    let accounts = Value::Array(
        ArrayType::Bytes,
        Some(Box::new(
            members
                .iter()
                .map(|pubkey| Value::Bytes(Some(Box::new(pubkey.to_bytes().to_vec()))))
                .collect(),
        )),
    );
    let upsert = db.execute(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO non_circulating_accounts (id, slot, accounts, updated_at) \
         VALUES (1, $1, $2, now()) \
         ON CONFLICT (id) DO UPDATE SET \
            slot = EXCLUDED.slot, \
            accounts = EXCLUDED.accounts, \
            updated_at = now()",
        [Value::from(slot as i64), accounts],
    ));
    let result = timeout(query_timeout, upsert).await;
    if !matches!(result, Ok(Ok(_))) {
        tracing::error!(
            target: "non_circulating",
            "failed to persist {} non-circulating members at slot {}: {:?}",
            members.len(),
            slot,
            result
        );
    }
}

/// Decodes a persisted member list.
pub(super) fn decode_members(rows: Vec<Vec<u8>>) -> Vec<Pubkey> {
    rows.into_iter()
        .filter_map(|bytes| Pubkey::try_from(bytes.as_slice()).ok())
        .collect()
}
