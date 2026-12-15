// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! The owner map. [`AccountOwnerMap`] is the module's handle. Its indexer half keeps each
//! account's owner in memory and masks the old owner at an owner change; its API half makes
//! the by-pubkey reads pick the live row over that mask. See the "Account Owner Map" section
//! of the README.

mod api;
mod indexer;

pub use api::{AccountOwnerMapApi, OWNER_TIE_BREAK_PLACEHOLDER};
pub use indexer::{ACCOUNTS_OWNER_MAP, AccountOwnerItem, AccountOwnerMapIndexer, ChangedOwner};

use sea_orm::DatabaseConnection;
use std::time::Duration;

use crate::config::AccountsOwnerMapConfig;

/// The module's handle: an API half and an indexer half, each a null-object handle. Each binary
/// builds it with its own constructor, which enables only its half.
#[derive(Clone, Default)]
pub struct AccountOwnerMap {
    api: AccountOwnerMapApi,
    indexer: AccountOwnerMapIndexer,
}

impl AccountOwnerMap {
    /// The API handle: the API half is enabled when the section is present with `enabled = true`.
    pub fn from_api_config(config: Option<&AccountsOwnerMapConfig>) -> Self {
        Self {
            api: AccountOwnerMapApi::from_config(config),
            indexer: AccountOwnerMapIndexer::default(),
        }
    }

    /// The indexer handle: the indexer half is enabled when the section is present with
    /// `enabled = true`.
    pub fn from_indexer_config(
        config: Option<&AccountsOwnerMapConfig>,
        db: DatabaseConnection,
        query_timeout: Duration,
    ) -> Self {
        Self {
            api: AccountOwnerMapApi::default(),
            indexer: AccountOwnerMapIndexer::from_config(config, db, query_timeout),
        }
    }

    pub fn api(&self) -> &AccountOwnerMapApi {
        &self.api
    }

    pub fn indexer(&self) -> &AccountOwnerMapIndexer {
        &self.indexer
    }

    pub fn is_enabled(&self) -> bool {
        self.api.is_enabled() || self.indexer.is_enabled()
    }
}
