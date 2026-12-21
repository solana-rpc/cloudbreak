// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! `getTokenAccounts`. [`TokenAccounts`] is the module's handle. Its indexer half creates the
//! `token_mint_pubkey` indexes; its API half decides whether the API serves the method.

use std::time::Instant;

use sea_orm::{ConnectionTrait, DatabaseConnection};

use crate::config::TokenAccountsConfig;

/// The module's handle: an API half and an indexer half, each a null-object handle. Each binary
/// builds it with its own constructor, which enables only its half.
#[derive(Clone, Copy, Debug, Default)]
pub struct TokenAccounts {
    api: TokenAccountsApi,
    indexer: TokenAccountsIndexer,
}

impl TokenAccounts {
    /// The API handle. The caller checks the section's required modules first.
    pub fn from_api_config(config: Option<&TokenAccountsConfig>) -> Self {
        Self {
            api: TokenAccountsApi(config.filter(|c| c.enabled).map(|_| ())),
            indexer: TokenAccountsIndexer::default(),
        }
    }

    /// The indexer and snapshot handle. The caller checks the section's required modules first.
    pub fn from_indexer_config(config: Option<&TokenAccountsConfig>) -> Self {
        Self {
            api: TokenAccountsApi::default(),
            indexer: TokenAccountsIndexer(config.filter(|c| c.enabled).map(|_| ())),
        }
    }

    pub fn api(&self) -> &TokenAccountsApi {
        &self.api
    }

    pub fn indexer(&self) -> &TokenAccountsIndexer {
        &self.indexer
    }
}

/// The API half of [`TokenAccounts`]. The default is disabled.
#[derive(Clone, Copy, Debug, Default)]
pub struct TokenAccountsApi(Option<()>);

impl TokenAccountsApi {
    /// False when the API answers the method with -32601 Method not found.
    pub fn is_enabled(&self) -> bool {
        self.0.is_some()
    }
}

/// The indexer half of [`TokenAccounts`]. The default is disabled and creates no index.
#[derive(Clone, Copy, Debug, Default)]
pub struct TokenAccountsIndexer(Option<()>);

impl TokenAccountsIndexer {
    /// Creates the index on `table`: a mint's token accounts by pubkey, with the amount bytes as the
    /// last key so a page skips zero balances inside the index. Owner queries use the token_owner index.
    pub async fn create_index(&self, db: &DatabaseConnection, table: &str) -> anyhow::Result<()> {
        let Some(()) = self.0 else {
            return Ok(());
        };
        let start_time = Instant::now();
        db.execute_unprepared(&format!(
            r#"
            CREATE INDEX IF NOT EXISTS idx_{table}_token_mint_pubkey
            ON {table} (token_mint, pubkey, SUBSTRING(data FROM 65 FOR 8))
            WHERE owner = '\x06ddf6e1d765a193d9cbe146ceeb79ac1cb485ed5f5b37913a8cf5857eff00a9'::bytea
            OR owner = '\x06ddf6e1ee758fde18425dbce46ccddab61afc4d83b90d27febdf928d8a18bfc'::bytea;
        "#
        ))
        .await?;
        tracing::info!(target: "create_database_indexes", "created idx_{table}_token_mint_pubkey in {} seconds", start_time.elapsed().as_secs_f64());
        Ok(())
    }
}
