// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! The `resume_point` row and the fingerprints stored in it. The migration that creates the
//! table sets `schema_epoch` and `migration_fingerprint` as column defaults.

use std::time::Duration;

use sea_orm::{ConnectionTrait, DatabaseBackend, DbErr, Statement, Value};

use crate::IndexConfig;

/// The single `resume_point` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumePoint {
    pub schema_epoch: i32,
    pub migration_fingerprint: String,
    pub config_fingerprint: String,
    pub resume_slot: u64,
    pub mints_slot: Option<u64>,
}

impl ResumePoint {
    /// `None` when the table or its row is missing.
    pub async fn read(db: &impl ConnectionTrait) -> Result<Option<Self>, DbErr> {
        let table = db
            .query_one(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT to_regclass('resume_point') IS NOT NULL AS present",
            ))
            .await?;
        let present = match table {
            Some(row) => row.try_get::<bool>("", "present")?,
            None => false,
        };
        if !present {
            return Ok(None);
        }
        let Some(row) = db
            .query_one(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT schema_epoch, migration_fingerprint, config_fingerprint, resume_slot, \
                 mints_slot FROM resume_point WHERE id = 1",
            ))
            .await?
        else {
            return Ok(None);
        };
        Ok(Some(Self {
            schema_epoch: row.try_get("", "schema_epoch")?,
            migration_fingerprint: row.try_get("", "migration_fingerprint")?,
            config_fingerprint: row.try_get("", "config_fingerprint")?,
            resume_slot: row.try_get::<i64>("", "resume_slot")? as u64,
            mints_slot: row
                .try_get::<Option<i64>>("", "mints_slot")?
                .map(|slot| slot as u64),
        }))
    }
}

/// The hex BLAKE3 hash of `text`.
pub fn fingerprint(text: &str) -> String {
    blake3::hash(text.as_bytes()).to_hex().to_string()
}

/// Hashes the settings that decide what a kept database holds and which indexes it has.
pub(super) fn config_fingerprint(config: &IndexConfig) -> String {
    fingerprint(&format!(
        "programs={:?} owner_map={} pg_indexes={:?} supply={} mint_cache={} vote_accounts={} \
         largest_accounts={} token_largest_accounts={}",
        config.programs,
        config.accounts_owner_map_enabled,
        config
            .snapshot
            .as_ref()
            .map(|snapshot| &snapshot.pg_indexes),
        config.supply_enabled(),
        config.mint_cache_enabled(),
        config.vote_accounts_enabled(),
        config.largest_accounts_enabled(),
        config.token_largest_accounts_enabled(),
    ))
}

pub(super) async fn save_resume_slot(
    db: &impl ConnectionTrait,
    config_fingerprint: &str,
    slot: u64,
    timeout: Duration,
) -> Result<(), DbErr> {
    let statement = Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "INSERT INTO resume_point (id, config_fingerprint, resume_slot) VALUES (1, $1, $2) \
         ON CONFLICT (id) DO UPDATE SET resume_slot = EXCLUDED.resume_slot \
         WHERE resume_point.resume_slot < EXCLUDED.resume_slot",
        [Value::from(config_fingerprint), Value::from(slot as i64)],
    );
    tokio::time::timeout(timeout, db.execute(statement))
        .await
        .map_err(|_| DbErr::Custom("saving the resume point timed out".to_string()))??;
    Ok(())
}

pub(super) async fn delete_resume_point(db: &impl ConnectionTrait) -> Result<(), DbErr> {
    db.execute_unprepared("DELETE FROM resume_point WHERE id = 1")
        .await?;
    Ok(())
}
