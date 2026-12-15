// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! The warm-restart tables. Unlogged, so a Postgres crash empties them with the account tables
//! they describe. `schema_epoch` and `migration_fingerprint` default to the values of the
//! binary and migration config that created the schema; `warm-check` compares them.

use sea_orm_migration::prelude::*;

use crate::{migration_fingerprint, SCHEMA_EPOCH};

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        let migration_fingerprint = migration_fingerprint();
        manager
            .get_connection()
            .execute_unprepared(&format!(
                r#"
                CREATE UNLOGGED TABLE IF NOT EXISTS resume_point (
                    id                    SMALLINT PRIMARY KEY CHECK (id = 1),
                    schema_epoch          INT      NOT NULL DEFAULT {SCHEMA_EPOCH},
                    migration_fingerprint TEXT     NOT NULL DEFAULT '{migration_fingerprint}',
                    config_fingerprint    TEXT     NOT NULL,
                    resume_slot           BIGINT   NOT NULL,
                    mints_slot            BIGINT
                );
                CREATE UNLOGGED TABLE IF NOT EXISTS rolled_back_mints (
                    pubkey BYTEA PRIMARY KEY
                );
                "#
            ))
            .await?;

        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared(
                "DROP TABLE IF EXISTS rolled_back_mints; DROP TABLE IF EXISTS resume_point;",
            )
            .await?;

        Ok(())
    }
}
