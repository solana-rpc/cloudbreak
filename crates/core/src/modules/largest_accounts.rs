// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! `getLargestAccounts`. [`LargestAccounts`] is the module's handle. Its indexer half creates the
//! `lamports` indexes; its API half decides whether the API serves the method.

use std::time::Instant;

use sea_orm::{ConnectionTrait, DatabaseConnection};

use crate::config::LargestAccountsConfig;

/// The module's handle: an API half and an indexer half, each a null-object handle. Each binary
/// builds it with its own constructor, which enables only its half.
#[derive(Clone, Copy, Debug, Default)]
pub struct LargestAccounts {
    api: LargestAccountsApi,
    indexer: LargestAccountsIndexer,
}

impl LargestAccounts {
    /// The API handle. The caller checks the section's required modules first.
    pub fn from_api_config(config: Option<&LargestAccountsConfig>) -> Self {
        Self {
            api: LargestAccountsApi::from_config(config),
            indexer: LargestAccountsIndexer::default(),
        }
    }

    /// The indexer and snapshot handle. The caller checks the section's required modules first.
    pub fn from_indexer_config(config: Option<&LargestAccountsConfig>) -> Self {
        Self {
            api: LargestAccountsApi::default(),
            indexer: LargestAccountsIndexer::from_config(config),
        }
    }

    pub fn api(&self) -> &LargestAccountsApi {
        &self.api
    }

    pub fn indexer(&self) -> &LargestAccountsIndexer {
        &self.indexer
    }

    pub fn is_enabled(&self) -> bool {
        self.api.is_enabled() || self.indexer.is_enabled()
    }
}

/// The API half of [`LargestAccounts`]. The default is disabled.
#[derive(Clone, Copy, Debug, Default)]
pub struct LargestAccountsApi(Option<()>);

impl LargestAccountsApi {
    fn from_config(config: Option<&LargestAccountsConfig>) -> Self {
        Self(config.filter(|c| c.enabled).map(|_| ()))
    }

    /// False when the API answers the method with -32601 Method not found.
    pub fn is_enabled(&self) -> bool {
        self.0.is_some()
    }
}

/// The indexer half of [`LargestAccounts`]. The default is disabled and creates no index.
#[derive(Clone, Copy, Debug, Default)]
pub struct LargestAccountsIndexer(Option<()>);

impl LargestAccountsIndexer {
    fn from_config(config: Option<&LargestAccountsConfig>) -> Self {
        Self(config.filter(|c| c.enabled).map(|_| ()))
    }

    pub fn is_enabled(&self) -> bool {
        self.0.is_some()
    }

    /// Creates the index on `table`: every account with lamports, by lamports.
    pub async fn create_index(&self, db: &DatabaseConnection, table: &str) -> anyhow::Result<()> {
        let Some(()) = self.0 else {
            return Ok(());
        };
        let start_time = Instant::now();
        db.execute_unprepared(&format!(
            "CREATE INDEX IF NOT EXISTS idx_{table}_lamports ON {table} (lamports DESC) WHERE lamports > 0;"
        ))
        .await?;
        tracing::info!(target: "create_database_indexes", "created idx_{table}_lamports in {} seconds", start_time.elapsed().as_secs_f64());
        Ok(())
    }
}
