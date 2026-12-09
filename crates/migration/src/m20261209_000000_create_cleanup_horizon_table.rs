// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! The one-row `cleanup_horizon` table. `h` is the newest finalized slot whose cleanup deletes
//! may have run. The indexer raises it before each cleanup drain, and API reads check it.

use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared(
                r#"
                CREATE TABLE IF NOT EXISTS cleanup_horizon (
                    id boolean PRIMARY KEY DEFAULT true CHECK (id),
                    h bigint NOT NULL
                );
                INSERT INTO cleanup_horizon (h) VALUES (0) ON CONFLICT DO NOTHING;
                "#,
            )
            .await?;
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared("DROP TABLE IF EXISTS cleanup_horizon")
            .await?;
        Ok(())
    }
}
