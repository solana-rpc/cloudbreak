// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! Drops `largest_accounts`. getLargestAccounts and getTokenLargestAccounts read the indexes instead.

use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared("DROP TABLE IF EXISTS largest_accounts;")
            .await?;

        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared(
                r#"
                CREATE TABLE IF NOT EXISTS largest_accounts (
                    mint       BYTEA       NOT NULL,
                    slot       BIGINT      NOT NULL,
                    record     BYTEA       NOT NULL,
                    updated_on TIMESTAMPTZ NOT NULL DEFAULT now(),
                    PRIMARY KEY (mint, slot)
                );
                "#,
            )
            .await?;

        Ok(())
    }
}
