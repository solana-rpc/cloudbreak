// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! The indexer half of the owner map: the in-memory map of accounts to their owners and the
//! closed-account masks it writes.

use sea_orm::{ConnectionTrait, DatabaseConnection, ExecResult, Statement, Value};
use solana_pubkey::Pubkey;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, OnceLock, RwLock},
    time::Duration,
};
use tokio::time::timeout;

use crate::config::AccountsOwnerMapConfig;

pub static ACCOUNTS_OWNER_MAP: OnceLock<Arc<RwLock<HashMap<Pubkey, AccountOwnerItem>>>> =
    OnceLock::new();

/// Map of accounts to their owners and the slot at which the mapping was **first** updated.
/// A null-object handle: the default handle is disabled and its methods do nothing.
#[derive(Clone, Default)]
pub struct AccountOwnerMapIndexer(Option<Arc<Inner>>);

struct Inner {
    accounts: Arc<RwLock<HashMap<Pubkey, AccountOwnerItem>>>,
    db: DatabaseConnection,
    query_timeout: Duration,
    /// List of (pubkey, owner) pairs that have changed their owner for a given slot
    /// This saves the old owner being overwritten so can later insert a mock "closed account" mask
    /// for the old owner.
    changed_owners: Mutex<HashMap<u64, Vec<ChangedOwner>>>,
}

#[derive(Clone, Debug)]
pub struct ChangedOwner {
    /// The pubkey of the account that has changed its owner
    pub pubkey: Pubkey,
    /// The old owner
    pub owner: Pubkey,
}

#[derive(Clone, Debug)]
pub struct AccountOwnerItem {
    pub owner: Pubkey,
    pub slot: u64,
}

impl AccountOwnerMapIndexer {
    /// The disabled handle when the section is absent or `enabled = false`.
    pub fn from_config(
        config: Option<&AccountsOwnerMapConfig>,
        db: DatabaseConnection,
        query_timeout: Duration,
    ) -> Self {
        if !config.is_some_and(|config| config.enabled) {
            return Self::default();
        }

        let accounts = Arc::new(RwLock::new(HashMap::new()));

        ACCOUNTS_OWNER_MAP
            .set(accounts.clone())
            .expect("ACCOUNTS_OWNER_MAP already set");

        Self(Some(Arc::new(Inner {
            accounts,
            db,
            query_timeout,
            changed_owners: Mutex::new(HashMap::new()),
        })))
    }

    pub fn is_enabled(&self) -> bool {
        self.0.is_some()
    }

    /// Inserts the account or updates the owner if the account already exists
    ///
    /// Note: if module is disabled, this will be a no-op
    ///
    /// It will only require a write lock if the account owner has changed or the account doesn't exist.
    pub fn upsert_account(&self, pubkey: &Vec<u8>, owner: &Vec<u8>, slot: u64) {
        if let Some(inner) = &self.0 {
            let accounts = &inner.accounts;
            let pubkey = Pubkey::try_from(pubkey.as_slice()).unwrap();
            let owner = Pubkey::try_from(owner.as_slice()).unwrap();

            // Try to read the account, if it exists check the owner
            let existing = {
                let guard = accounts.read().expect("Failed to read accounts");
                guard.get(&pubkey).map(|a| (a.owner, a.slot))
            };

            if let Some((existing_owner, existing_slot)) = existing {
                // If the owner has changed, update the account
                // Safety check on the slot is to ensure that we don't overwrite a more recent slot with a older one
                if existing_owner != owner && existing_slot < slot {
                    // Add the (pubkey, owner) pair to the changed_owners map
                    inner
                        .changed_owners
                        .lock()
                        .expect("Failed to lock changed_owners")
                        .entry(slot)
                        .or_default()
                        .push(ChangedOwner {
                            pubkey,
                            owner: existing_owner,
                        });

                    accounts
                        .write()
                        .expect("Failed to write accounts")
                        .insert(pubkey, AccountOwnerItem { owner, slot });
                }
            } else {
                // If the account doesn't exist, insert it
                accounts
                    .write()
                    .expect("Failed to write accounts")
                    .insert(pubkey, AccountOwnerItem { owner, slot });
            }
        }
    }

    /// Returns the (pubkeys, owners) pairs that owner-route the closed-account cleanup at
    /// finalization: closed accounts present in the map plus the slot's changed-owner pairs.
    ///
    /// Read-only: [`Self::save_closed_accounts`] later drains the same entries for the mask insert.
    pub fn closed_cleanup_pairs(
        &self,
        closed_accounts: &[Vec<u8>],
        slot: u64,
    ) -> (Vec<Vec<u8>>, Vec<Vec<u8>>) {
        let mut pubkeys = Vec::new();
        let mut owners = Vec::new();
        let Some(inner) = &self.0 else {
            return (pubkeys, owners);
        };
        {
            let map = inner.accounts.read().expect("Failed to read accounts");
            for pubkey_bytes in closed_accounts {
                let pubkey = Pubkey::try_from(pubkey_bytes.as_slice()).unwrap();
                if let Some(item) = map.get(&pubkey) {
                    pubkeys.push(pubkey_bytes.clone());
                    owners.push(item.owner.to_bytes().to_vec());
                }
            }
        }
        if let Some(changed) = inner
            .changed_owners
            .lock()
            .expect("Failed to lock changed_owners")
            .get(&slot)
        {
            for ChangedOwner { pubkey, owner } in changed {
                pubkeys.push(pubkey.to_bytes().to_vec());
                owners.push(owner.to_bytes().to_vec());
            }
        }
        (pubkeys, owners)
    }

    /// For accounts present in the map, saves the mock "closed account" mask into the DB using
    /// the previous owner and the new slot.
    ///
    /// It will only insert closed accounts that are present in the map.
    /// It will remove the accounts from the map.
    pub async fn save_closed_accounts(
        &self,
        closed_accounts: Vec<Vec<u8>>,
        slot: u64,
    ) -> Result<ExecResult, sea_orm::DbErr> {
        let inner = self.0.as_ref().expect("AccountOwnerMap not enabled");

        let (mut pubkeys, mut owners) = {
            let mut map = inner.accounts.write().expect("Failed to write accounts");
            let mut pubkeys = Vec::with_capacity(closed_accounts.len());
            let mut owners = Vec::with_capacity(closed_accounts.len());

            for pubkey_bytes in &closed_accounts {
                let pubkey = Pubkey::try_from(pubkey_bytes.as_slice()).unwrap();

                // Only insert closed accounts that are present in the map
                if let Some(item) = map.remove(&pubkey) {
                    pubkeys.push(pubkey_bytes.clone());
                    owners.push(item.owner.to_bytes().to_vec());
                }
            }

            (pubkeys, owners)
        };

        // If there is accounts that have changed their owner for this slot, we need to insert a mock
        //  "closed account" mask for the old owner
        let changed_owners_for_slot = {
            let mut guard = inner
                .changed_owners
                .lock()
                .expect("Failed to lock changed_owners");

            guard.remove(&slot)
        };

        if let Some(changed_owners_for_slot) = changed_owners_for_slot {
            for ChangedOwner { pubkey, owner } in changed_owners_for_slot {
                pubkeys.push(pubkey.to_bytes().to_vec());
                owners.push(owner.to_bytes().to_vec());
            }
        }

        let db = inner.db.clone();
        let insert_closed_account_sql = include_str!("../../db/insertClosedAccountWithMap.sql");
        let query_timeout = inner.query_timeout;

        let query = db.execute(Statement::from_sql_and_values(
            sea_orm::DatabaseBackend::Postgres,
            insert_closed_account_sql,
            vec![
                Value::Array(
                    sea_orm::sea_query::ArrayType::Bytes,
                    Some(Box::new(
                        pubkeys
                            .into_iter()
                            .map(|pubkey| Value::Bytes(Some(Box::new(pubkey))))
                            .collect(),
                    )),
                ),
                Value::Array(
                    sea_orm::sea_query::ArrayType::Bytes,
                    Some(Box::new(
                        owners
                            .into_iter()
                            .map(|owner| Value::Bytes(Some(Box::new(owner))))
                            .collect(),
                    )),
                ),
                Value::BigInt(Some(slot as i64)),
            ],
        ));

        timeout(query_timeout, query)
                .await
                .unwrap_or_else(|elapsed| {
                    tracing::error!(target: "save_closed_accounts_with_map", "insert_closed_accounts with map timeout ERROR: {}", elapsed);
                    Err(sea_orm::DbErr::RecordNotInserted)
                })
    }

    pub fn get_owner(&self, pubkey: &Pubkey) -> Option<Pubkey> {
        let inner = self.0.as_ref()?;
        let guard = inner.accounts.read().expect("Failed to read accounts");
        guard.get(pubkey).map(|item| item.owner)
    }

    /// Checks if (in case this was a tracked account) the owner has changed since the last time
    ///  it was seen
    pub fn check_updated_account_owner(&self, pubkey: Pubkey, owner: Pubkey, slot: u64) -> bool {
        let mut owner_changed = false;

        if let Some(inner) = &self.0 {
            let guard = inner.accounts.read().expect("Failed to read accounts");
            if let Some(item) = guard.get(&pubkey)
                && (item.owner != owner && item.slot < slot)
            {
                owner_changed = true;
            }
        }

        owner_changed
    }

    /// If the account was previously tracked but the new owner is not between the tracked ones,
    /// then delete the account from the map(this will be done on [`Self::save_closed_accounts`]) and return
    /// true (so it can be deleted from the database).
    ///
    /// Note: If the owner has changed, but it's still a tracked one, there is no need to delete the account,
    /// only update the owner and slot (because finalize_slot will delete old versions for all owners), but
    /// we still need to insert a mock "closed account" mask for the old owner (this is handled by the `changed_owners` field).
    pub fn account_to_be_deleted(
        &self,
        pubkey: &Vec<u8>,
        owner: &Vec<u8>,
        slot: u64,
        is_new_owner_included: bool,
    ) -> bool {
        let pubkey = Pubkey::try_from(pubkey.as_slice()).unwrap();
        let owner = Pubkey::try_from(owner.as_slice()).unwrap();

        let owner_has_changed = self.check_updated_account_owner(pubkey, owner, slot);

        if owner_has_changed && !is_new_owner_included {
            return true;
        }

        false
    }

    pub fn get_map_size(
        accounts: &Arc<RwLock<HashMap<Pubkey, AccountOwnerItem>>>,
    ) -> (usize, usize) {
        let capacity = accounts.read().expect("Failed to read accounts").capacity();
        let items = accounts.read().expect("Failed to read accounts").len();

        // Actual bucket count: next power of 2 >= capacity * 8 / 7
        let raw = (capacity * 8).div_ceil(7);
        let buckets = raw.next_power_of_two();
        let per_bucket = size_of::<(Pubkey, AccountOwnerItem)>(); // key-value pair
        let control_bytes = buckets + 16; // 1 byte per bucket + SIMD padding
        let bytes = buckets * per_bucket + control_bytes;

        (bytes, items)
    }

    // It will return the body string for the debug endpoint
    pub fn debug_accounts_owner_map() -> String {
        let accounts = ACCOUNTS_OWNER_MAP.get();

        match accounts {
            Some(accounts) => {
                let (bytes, items) = Self::get_map_size(accounts);

                let mb = bytes as f64 / 1024.0 / 1024.0;
                format!("AccountOwnerMap: {:.2} MB, {} items", mb, items)
            }
            None => "AccountOwnerMap: not initialized".to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disabled_handle_does_nothing() {
        let pubkey = Pubkey::new_unique().to_bytes().to_vec();
        let owner = Pubkey::new_unique().to_bytes().to_vec();
        for config in [None, Some(AccountsOwnerMapConfig { enabled: false })] {
            let handle = AccountOwnerMapIndexer::from_config(
                config.as_ref(),
                DatabaseConnection::default(),
                Duration::from_secs(1),
            );
            assert!(!handle.is_enabled());
            handle.upsert_account(&pubkey, &owner, 1);
            let other = Pubkey::new_unique().to_bytes().to_vec();
            assert!(!handle.account_to_be_deleted(&pubkey, &other, 2, false));
            assert_eq!(
                handle.closed_cleanup_pairs(std::slice::from_ref(&pubkey), 2),
                (Vec::new(), Vec::new())
            );
            assert!(
                handle
                    .get_owner(&Pubkey::try_from(pubkey.as_slice()).unwrap())
                    .is_none()
            );
        }
    }
}
