// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! Adds `token_amount_key`, the token amount as an order-preserving `bigint`, and the optional
//! `accounts` indexes that order a mint's token accounts by amount and all accounts by lamports.

use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

/// The u64 LE amount at offset 64, minus 2^63 so it fits `bigint` in the same order.
/// NULL for data shorter than a token account, such as a close mask.
const CREATE_TOKEN_AMOUNT_KEY: &str = r#"
    CREATE OR REPLACE FUNCTION token_amount_key(data bytea) RETURNS bigint
    LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
        SELECT CASE WHEN octet_length(data) >= 72 THEN (
            get_byte(data, 64)::numeric
            + get_byte(data, 65)::numeric * 256
            + get_byte(data, 66)::numeric * 65536
            + get_byte(data, 67)::numeric * 16777216
            + get_byte(data, 68)::numeric * 4294967296
            + get_byte(data, 69)::numeric * 1099511627776
            + get_byte(data, 70)::numeric * 281474976710656
            + get_byte(data, 71)::numeric * 72057594037927936
            - 9223372036854775808
        )::bigint END
    $$;
"#;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        let connection = manager.get_connection();
        connection
            .execute_unprepared(CREATE_TOKEN_AMOUNT_KEY)
            .await?;

        if crate::migration_config()
            .pg_indexes
            .idx_accounts_token_mint_amount
        {
            connection
                .execute_unprepared(
                    r#"
                    CREATE INDEX idx_accounts_token_mint_amount
                    ON accounts (token_mint, token_amount_key(data) DESC)
                    WHERE owner = '\x06ddf6e1d765a193d9cbe146ceeb79ac1cb485ed5f5b37913a8cf5857eff00a9'::bytea
                    OR owner = '\x06ddf6e1ee758fde18425dbce46ccddab61afc4d83b90d27febdf928d8a18bfc'::bytea;
                "#,
                )
                .await?;
        }

        if crate::migration_config().pg_indexes.idx_accounts_lamports {
            connection
                .execute_unprepared(
                    "CREATE INDEX idx_accounts_lamports ON accounts (lamports DESC) WHERE lamports > 0;",
                )
                .await?;
        }
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        let connection = manager.get_connection();
        connection
            .execute_unprepared("DROP INDEX IF EXISTS idx_accounts_token_mint_amount;")
            .await?;
        connection
            .execute_unprepared("DROP INDEX IF EXISTS idx_snapshot_accounts_token_mint_amount;")
            .await?;
        connection
            .execute_unprepared("DROP INDEX IF EXISTS idx_accounts_lamports;")
            .await?;
        connection
            .execute_unprepared("DROP INDEX IF EXISTS idx_snapshot_accounts_lamports;")
            .await?;
        connection
            .execute_unprepared("DROP FUNCTION IF EXISTS token_amount_key(bytea);")
            .await?;
        Ok(())
    }
}
