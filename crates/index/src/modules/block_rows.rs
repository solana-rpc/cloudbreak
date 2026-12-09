// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

use cloudbreak_core::{IndexConfig, modules::account_owner_map::AccountOwnerMap};
use cloudbreak_entity::accounts;
use sea_orm::{
    ActiveValue::{NotSet, Set},
    DatabaseConnection,
};
use solana_pubkey::Pubkey;
use tokio::task::JoinSet;
use yellowstone_grpc_proto::geyser::SubscribeUpdateAccountInfo;
use yellowstone_grpc_proto::prelude::UnixTimestamp;

use crate::indexer::AccountsReceivedPerBlock;
use crate::{db_queries, metrics};

/// One block's rows for the `accounts` table, split into insert chunks.
pub struct BlockRows {
    slot: u64,
    chunks: Vec<(Vec<accounts::ActiveModel>, usize)>,
    /// `None` while the startup snapshot loads: the closed masks wait for its indexes.
    closed_accounts: Option<Vec<Vec<u8>>>,
    accounts_owner_map: AccountOwnerMap,
}

impl BlockRows {
    /// Splits the block's account writes into insert chunks, and returns the keys the finalizer
    /// cleans up for the slot.
    pub fn new(
        slot: u64,
        block_time: Option<UnixTimestamp>,
        accounts: Vec<SubscribeUpdateAccountInfo>,
        config: &IndexConfig,
        accounts_owner_map: &AccountOwnerMap,
        startup_snapshot_loaded: bool,
    ) -> (Self, AccountsReceivedPerBlock) {
        let chunk_size = config.grpc.chunk_size;
        let max_chunk_bytes_data = config.grpc.max_chunk_bytes_data;

        let mut block_bytes_data: usize = 0;
        let mut chunks = Vec::new();
        let mut current_chunk = Vec::new();
        let mut current_chunk_bytes = 0;

        let mut updated_accounts_for_slot = Vec::new();
        let mut updated_accounts_owners_for_slot = Vec::new();
        let mut closed_accounts_for_slot = Vec::new();
        // Owners are only captured when the owner map is enabled; empty owners make the
        // finalize cleanup fall back to the no-owner SQL.
        let capture_owners = accounts_owner_map.is_enabled();

        metrics::record_new_accounts_in_slot(accounts.len(), "block_accounts_total");

        let programs_include_filter = config
            .programs
            .include
            .iter()
            .map(|pubkey| pubkey.0.to_bytes().to_vec())
            .collect::<Vec<_>>();
        let programs_exclude_filter = config
            .programs
            .exclude
            .iter()
            .map(|pubkey| pubkey.0.to_bytes().to_vec())
            .collect::<Vec<_>>();

        let system_program_id = [0u8; 32].to_vec();
        for account in accounts {
            let pubkey = Pubkey::try_from(account.pubkey.as_slice()).unwrap();

            // A closed account goes to the cleanup keys and to the closed masks of
            // [`db_queries::insert_closed_accounts`], not to the insert chunks.
            if account.lamports == 0 {
                closed_accounts_for_slot.push(account.pubkey);

                if !account.data.is_empty() || account.owner != system_program_id {
                    tracing::warn!(
                        target: "save_block_closed_account",
                        "Account is being closed with data or owner not being the system program id. Pubkey: {}, owner: {}, data LEN: {}, lamports: {}",
                        pubkey,
                        Pubkey::try_from(account.owner.as_slice()).unwrap(),
                        account.data.len(),
                        account.lamports
                    );
                }

                continue;
            }

            let mut is_new_owner_included = true;
            if !programs_include_filter.is_empty() {
                if !programs_include_filter.contains(&account.owner) {
                    is_new_owner_included = false;
                }
            } else if programs_exclude_filter.contains(&account.owner) {
                is_new_owner_included = false;
            }

            if accounts_owner_map.account_to_be_deleted(
                &account.pubkey,
                &account.owner,
                slot,
                is_new_owner_included,
            ) {
                // The closed mask hides the old owner's row once the account leaves the filter.
                closed_accounts_for_slot.push(account.pubkey.clone());
            }

            if !is_new_owner_included {
                continue;
            }

            accounts_owner_map.upsert_account(&account.pubkey, &account.owner, slot);

            block_bytes_data += account.data.len();
            current_chunk_bytes += account.data.len();

            updated_accounts_for_slot.push(account.pubkey.clone());
            if capture_owners {
                updated_accounts_owners_for_slot.push(account.owner.clone());
            }

            current_chunk.push(accounts::ActiveModel {
                pubkey: Set(account.pubkey),
                owner: Set(account.owner),
                lamports: Set(account.lamports as i64),
                slot: Set(slot as i64),
                executable: Set(account.executable),
                rent_epoch: Set(account.rent_epoch.into()),
                data: Set(account.data),
                write_version: Set(account.write_version as i64),
                updated_on: NotSet,
                txn_signature: Set(account.txn_signature),
                token_mint: NotSet,
                token_owner: NotSet,
            });

            if current_chunk.len() >= chunk_size || current_chunk_bytes >= max_chunk_bytes_data {
                chunks.push((current_chunk, current_chunk_bytes));
                current_chunk = Vec::new();

                metrics::record_chunk_size(current_chunk_bytes);

                current_chunk_bytes = 0;
            }
        }

        if !current_chunk.is_empty() {
            tracing::debug!(target: "last_chunk", "last_chunk len: {}", current_chunk.len());
            chunks.push((current_chunk, current_chunk_bytes));
        }

        // Captured before `save_closed_accounts` drains the map entries and changed-owner
        // record for this slot; at finalize time the old owners are unrecoverable.
        let (closed_cleanup_pubkeys, closed_cleanup_owners) = if capture_owners {
            accounts_owner_map.closed_cleanup_pairs(&closed_accounts_for_slot, slot)
        } else {
            (Vec::new(), Vec::new())
        };

        tracing::debug!(target: "chunks_length", "chunks_length: {}", chunks.len());
        metrics::record_closed_accounts_per_slot(closed_accounts_for_slot.len());
        metrics::record_block_size(block_bytes_data);

        let rows = Self {
            slot,
            chunks,
            closed_accounts: startup_snapshot_loaded.then(|| closed_accounts_for_slot.clone()),
            accounts_owner_map: accounts_owner_map.clone(),
        };
        let cleanup_keys = AccountsReceivedPerBlock {
            block_time,
            accounts: updated_accounts_for_slot,
            accounts_owners: updated_accounts_owners_for_slot,
            closed_accounts: closed_accounts_for_slot,
            closed_cleanup_pubkeys,
            closed_cleanup_owners,
        };
        (rows, cleanup_keys)
    }

    /// Writes every row of the block. Returns false when any write failed.
    pub async fn write(self, db: &DatabaseConnection, config: &IndexConfig) -> bool {
        let slot = self.slot;
        let closed_accounts_insert_handle = self.closed_accounts.map(|closed| {
            db_queries::insert_closed_accounts(
                db.clone(),
                closed,
                slot,
                config,
                self.accounts_owner_map,
            )
        });

        let mut tasks = JoinSet::new();
        for (chunk, byte_size) in self.chunks {
            let db = db.clone();
            let config = config.clone();
            tasks.spawn(async move {
                let _guard = metrics::TokioTaskCounterGuard::new("insert_accounts_chunk");

                db_queries::insert_accounts_chunk(&db, chunk, byte_size, &config).await
            });
        }

        let mut block_writes_ok = tasks.join_all().await.into_iter().all(|inserted| inserted);

        if let Some(handle) = closed_accounts_insert_handle {
            block_writes_ok &= handle.await.expect("closed accounts insert task");
        }
        block_writes_ok
    }
}
