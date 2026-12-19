// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! `getTokenLargestAccounts`. [`TokenLargestAccounts`] is the module's handle. Its indexer half
//! creates the `token_mint_amount` indexes; its API half decides whether the API serves the method.

use std::time::Instant;

use sea_orm::{ConnectionTrait, DatabaseConnection};

use crate::config::TokenLargestAccountsConfig;

/// The module's handle: an API half and an indexer half, each a null-object handle. Each binary
/// builds it with its own constructor, which enables only its half.
#[derive(Clone, Copy, Debug, Default)]
pub struct TokenLargestAccounts {
    api: TokenLargestAccountsApi,
    indexer: TokenLargestAccountsIndexer,
}

impl TokenLargestAccounts {
    /// The API handle. The caller checks the section's required modules first.
    pub fn from_api_config(config: Option<&TokenLargestAccountsConfig>) -> Self {
        Self {
            api: TokenLargestAccountsApi::from_config(config),
            indexer: TokenLargestAccountsIndexer::default(),
        }
    }

    /// The indexer and snapshot handle. The caller checks the section's required modules first.
    pub fn from_indexer_config(config: Option<&TokenLargestAccountsConfig>) -> Self {
        Self {
            api: TokenLargestAccountsApi::default(),
            indexer: TokenLargestAccountsIndexer::from_config(config),
        }
    }

    pub fn api(&self) -> &TokenLargestAccountsApi {
        &self.api
    }

    pub fn indexer(&self) -> &TokenLargestAccountsIndexer {
        &self.indexer
    }

    pub fn is_enabled(&self) -> bool {
        self.api.is_enabled() || self.indexer.is_enabled()
    }
}

/// The API half of [`TokenLargestAccounts`]. The default is disabled.
#[derive(Clone, Copy, Debug, Default)]
pub struct TokenLargestAccountsApi(Option<()>);

impl TokenLargestAccountsApi {
    fn from_config(config: Option<&TokenLargestAccountsConfig>) -> Self {
        Self(config.filter(|c| c.enabled).map(|_| ()))
    }

    /// False when the API answers the method with -32601 Method not found.
    pub fn is_enabled(&self) -> bool {
        self.0.is_some()
    }
}

/// The indexer half of [`TokenLargestAccounts`]. The default is disabled and creates no index.
#[derive(Clone, Copy, Debug, Default)]
pub struct TokenLargestAccountsIndexer(Option<()>);

impl TokenLargestAccountsIndexer {
    fn from_config(config: Option<&TokenLargestAccountsConfig>) -> Self {
        Self(config.filter(|c| c.enabled).map(|_| ()))
    }

    pub fn is_enabled(&self) -> bool {
        self.0.is_some()
    }

    /// Creates the index on `table`: a mint's token accounts by amount. `token_amount_key` comes
    /// from a migration.
    pub async fn create_index(&self, db: &DatabaseConnection, table: &str) -> anyhow::Result<()> {
        let Some(()) = self.0 else {
            return Ok(());
        };
        let start_time = Instant::now();
        db.execute_unprepared(&format!(
            r#"
            CREATE INDEX IF NOT EXISTS idx_{table}_token_mint_amount
            ON {table} (token_mint, token_amount_key(data) DESC)
            WHERE owner = '\x06ddf6e1d765a193d9cbe146ceeb79ac1cb485ed5f5b37913a8cf5857eff00a9'::bytea
            OR owner = '\x06ddf6e1ee758fde18425dbce46ccddab61afc4d83b90d27febdf928d8a18bfc'::bytea;
        "#
        ))
        .await?;
        tracing::info!(target: "create_database_indexes", "created idx_{table}_token_mint_amount in {} seconds", start_time.elapsed().as_secs_f64());
        Ok(())
    }
}
