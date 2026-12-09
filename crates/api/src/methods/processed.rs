// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! Processed commitment for getAccountInfo, getMultipleAccounts, getBalance,
//! getTokenAccountBalance, getTokenSupply and getSlot. [`ProcessedBlocks`] and its
//! account rules are documented in `cloudbreak_core::modules::processed`.
//!
//! [`read`] gives each request a [`Read`]. A processed request
//! carries the latest [`ProcessedBlocks`] while the node is healthy, the head is
//! not below the cached confirmed slot and the cached finalized slot is not above
//! the anchor. Otherwise it reads as `Confirmed`, even with
//! `processed-commitment = "reject"`. Every other request resolves through
//! [`resolve_commitment`].
//!
//! [`read_accounts`] serves getAccountInfo, getMultipleAccounts,
//! getTokenAccountBalance and getTokenSupply at every commitment with the
//! method's own SQL. With processed blocks, keys written in them answer from
//! memory and only the unknown keys go to that SQL, bounded at the anchor. The
//! context slot and block time come from the head block. A jsonParsed token
//! account resolves its mint through the blocks first:
//!
//! | Mint in the blocks | Account from the blocks | Account from Postgres |
//! |---|---|---|
//! | `Live` | mint data from the blocks | mint data from the blocks, overriding the joined mint |
//! | `Closed` | no mint data | no mint data |
//! | `Unknown` | one `getMultipleAccounts.sql` read at the anchor | the joined mint |
//!
//! getBalance keeps `getBalance.sql` and looks its key up in the blocks itself,
//! with the same anchor bound for an unknown key. getSlot answers the head slot
//! from the blocks, and otherwise reads the `slots` row at the commitment.
//!
//! The in-memory lookup runs in a `processed_read` span with the store size in
//! `stored_blocks` and `stored_bytes`.

use std::collections::HashMap;
use std::sync::Arc;

use cloudbreak_core::modules::processed::{LiveAccount, ProcessedAccount, ProcessedBlocks};
use rust_decimal::prelude::ToPrimitive;
use sea_orm::sqlx::{self, PgConnection, Postgres, Row, pool::PoolConnection, postgres::PgRow};
use solana_commitment_config::{CommitmentConfig, CommitmentLevel};
use solana_pubkey::Pubkey;
use tokio::time::timeout;
use tracing::Instrument;

use crate::error::RpcError;
use crate::http::CloudbreakRpcState;
use crate::methods::resolve_commitment;
use crate::modules::cleanup_horizon::{HorizonCheck, HorizonVerdict, horizon_column};
use crate::slot_syncronizer::SlotSyncronizerData;
use crate::{db_query, metrics};
use cloudbreak_core::utils::token::is_token_program;

/// A request's Postgres connection, acquired on first use.
pub(crate) type Conn = Option<PoolConnection<Postgres>>;

/// How one request reads: at a commitment, or through processed blocks.
pub(crate) struct Read {
    pub(crate) commitment: CommitmentLevel,
    /// Set for a processed request the blocks can serve. `commitment` is then `Confirmed`.
    pub(crate) blocks: Option<Arc<ProcessedBlocks>>,
}

impl Read {
    /// The context slot and block time: the head block, or the slot at the commitment.
    /// Pass `conn` when Postgres serves the keys: the slot is then read after it is acquired.
    pub(crate) async fn slot_and_block_time(
        &self,
        state: &CloudbreakRpcState,
        conn: Option<&mut Conn>,
    ) -> Result<(u64, i64), RpcError> {
        match (&self.blocks, conn) {
            (Some(blocks), _) => Ok((blocks.slot, blocks.block_time)),
            (None, Some(conn)) => {
                let conn = connection(state, conn).await?;
                state
                    .latest_slot_and_block_time_on(self.commitment, conn)
                    .await
            }
            (None, None) => state.latest_slot_and_block_time(self.commitment).await,
        }
    }

    /// The Postgres slot bound: the blocks anchor, or the request slot.
    fn sql_slot_bound(&self, latest_slot: u64) -> u64 {
        self.blocks
            .as_ref()
            .map_or(latest_slot, |blocks| blocks.anchor_slot)
    }
}

/// The connection in `conn`, acquired from the pool on first use.
pub(crate) async fn connection<'c>(
    state: &CloudbreakRpcState,
    conn: &'c mut Conn,
) -> Result<&'c mut PgConnection, RpcError> {
    if conn.is_none() {
        *conn = Some(state.acquire().await?);
    }
    let conn = conn.as_mut().expect("connection acquired above");
    Ok(&mut **conn)
}

/// Resolves the request commitment. `method` is the metric label.
pub(crate) fn read(
    state: &CloudbreakRpcState,
    commitment: Option<CommitmentConfig>,
    method: &str,
) -> Result<Read, RpcError> {
    let commitment = commitment.map(|config| config.commitment);
    if commitment != Some(CommitmentLevel::Processed) || !state.processed.is_enabled() {
        let commitment = commitment
            .map(|commitment| resolve_commitment(commitment, state.processed_commitment))
            .transpose()?
            .unwrap_or(CommitmentLevel::Finalized);
        return Ok(Read {
            commitment,
            blocks: None,
        });
    }
    // Blocks first, so the cached slots are at least as new as the blocks.
    let blocks = state.processed.blocks();
    let slots = state
        .slot_syncronizer_data
        .as_ref()
        .map_or_else(Default::default, |data| {
            data.read()
                .expect("Failed to read slot syncronizer data")
                .clone()
        });
    let reason = match &blocks {
        Some(blocks) => fallback_reason(blocks.slot, blocks.anchor_slot, &slots),
        None => Some("no_blocks"),
    };
    let blocks = match reason {
        None => {
            count_route(method, "view", "none");
            blocks
        }
        Some(reason) => {
            count_route(method, "degraded", reason);
            None
        }
    };
    Ok(Read {
        commitment: CommitmentLevel::Confirmed,
        blocks,
    })
}

/// Why blocks with this head and anchor take the confirmed path.
fn fallback_reason(
    head: u64,
    anchor_slot: u64,
    slots: &SlotSyncronizerData,
) -> Option<&'static str> {
    if !slots.healthy {
        Some("unhealthy")
    } else if head < slots.confirmed_slot.slot {
        Some("head_behind")
    } else if slots.finalized_slot.slot > anchor_slot {
        Some("finalized_above_anchor")
    } else {
        None
    }
}

fn count_route(method: &str, route: &str, reason: &str) {
    metrics::CLOUDBREAK_API_PROCESSED_REQUESTS_TOTAL
        .with_label_values(&[method, route, reason])
        .inc();
}

/// One live account, from the blocks or a Postgres row.
#[derive(Debug, Clone)]
pub(crate) struct Account {
    pub(crate) lamports: u64,
    pub(crate) owner: Pubkey,
    pub(crate) executable: bool,
    pub(crate) rent_epoch: u64,
    pub(crate) data: Arc<Vec<u8>>,
    /// The joined `mint_data` column, or the mint resolved through the blocks.
    mint_data: Option<Arc<Vec<u8>>>,
}

impl Account {
    fn from_live(account: &LiveAccount) -> Self {
        Self {
            lamports: account.lamports,
            owner: account.owner,
            executable: account.executable,
            rent_epoch: account.rent_epoch,
            data: account.data.clone(),
            mint_data: None,
        }
    }

    fn from_row(row: &PgRow, with_mint: bool) -> Result<Self, RpcError> {
        let mint_data = if with_mint {
            column::<Option<Vec<u8>>>(row, "mint_data")?.map(Arc::new)
        } else {
            None
        };
        let rent_epoch = column::<rust_decimal::Decimal>(row, "rent_epoch")?;
        Ok(Self {
            lamports: column::<i64>(row, "lamports")? as u64,
            owner: pubkey_column(row, "owner")?,
            executable: column(row, "executable")?,
            rent_epoch: rent_epoch.to_u64().ok_or_else(|| {
                tracing::error!("rent_epoch {rent_epoch} does not fit in u64");
                RpcError::InternalError
            })?,
            data: Arc::new(column(row, "data")?),
            mint_data,
        })
    }

    /// The mint data of a jsonParsed token account. Empty when the mint was not found.
    pub(crate) fn mint_data(&self) -> &[u8] {
        self.mint_data.as_deref().map_or(&[], Vec::as_slice)
    }

    /// The mint of a token-program account with at least 32 bytes of data.
    fn token_mint(&self) -> Option<Pubkey> {
        if !is_token_program(&self.owner) || self.data.len() < 32 {
            return None;
        }
        Pubkey::try_from(&self.data[..32]).ok()
    }
}

/// The accounts of a read and the context slot and block time they answer at.
pub(crate) struct AccountsAtSlot {
    pub(crate) accounts: Vec<Option<Account>>,
    pub(crate) slot: u64,
    pub(crate) block_time: i64,
}

/// Reads `keys` in order, `None` for an absent or closed key. Without blocks
/// every key reads Postgres with `sql_template` at the commitment slot. With blocks,
/// a live key comes from memory and an unknown key reads Postgres at the anchor.
/// `$1` in the template binds one bytea, or a bytea array when the template
/// unnests it. `what` names the method in logs and metrics. A query runs on `conn`,
/// acquired here if the caller has none. A Postgres read checks the cleanup horizon
/// its statement returns. A retry reads at the confirmed or commitment slot.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn read_accounts(
    state: &CloudbreakRpcState,
    conn: &mut Conn,
    mut read: Read,
    keys: &[Pubkey],
    sql_template: &str,
    with_mint: bool,
    what: &'static str,
) -> Result<AccountsAtSlot, RpcError> {
    let mut horizon_check = HorizonCheck::new(state, what, read.commitment);
    loop {
        let (slot, block_time) = read.slot_and_block_time(state, Some(conn)).await?;
        let bound = read.sql_slot_bound(slot);
        let in_blocks: Vec<ProcessedAccount<'_>> = match &read.blocks {
            Some(blocks) => blocks
                .read_span(what)
                .in_scope(|| keys.iter().map(|key| blocks.get_account(key)).collect()),
            None => vec![ProcessedAccount::Unknown; keys.len()],
        };
        let unknown: Vec<Pubkey> = keys
            .iter()
            .zip(&in_blocks)
            .filter(|(_, from_blocks)| matches!(from_blocks, ProcessedAccount::Unknown))
            .map(|(key, _)| *key)
            .collect();

        // The highest `h` any statement of this read returned.
        let mut horizon = None;
        let mut found = HashMap::with_capacity(unknown.len());
        if !unknown.is_empty() {
            let conn = connection(state, conn).await?;
            let rows = fetch_accounts(state, conn, sql_template, &unknown, bound, what).await?;
            horizon = horizon.max(Some(rows.horizon));
            for row in &rows.accounts {
                found.insert(
                    pubkey_column(row, "pubkey")?,
                    Account::from_row(row, with_mint)?,
                );
            }
        }

        let mut accounts = in_key_order(keys, &in_blocks, found);
        if let Some(blocks) = &read.blocks {
            let mints_horizon = if with_mint {
                resolve_mints(state, conn, blocks, &mut accounts, &in_blocks).await?
            } else {
                None
            };
            horizon = horizon.max(mints_horizon);
            count_processed_read(
                what,
                with_mint,
                !unknown.is_empty() || mints_horizon.is_some(),
            );
            if !keys.is_empty() {
                let from_memory = keys.len() - unknown.len();
                metrics::CLOUDBREAK_API_PROCESSED_READ_MEMORY_PERCENT
                    .with_label_values(&[what])
                    .observe(from_memory as f64 * 100.0 / keys.len() as f64);
            }
        }

        let verdict = match horizon {
            Some(horizon) => horizon_check.check(state, horizon, bound).await?,
            None => HorizonVerdict::Serve,
        };
        match verdict {
            HorizonVerdict::Serve => {
                return Ok(AccountsAtSlot {
                    accounts,
                    slot,
                    block_time,
                });
            }
            // An anchor below the horizon reads at the confirmed slot instead.
            HorizonVerdict::Retry => read.blocks = None,
        }
    }
}

/// Counts a read with blocks. `with_mint` is jsonParsed for gAI and gMA, and always set for
/// getTokenAccountBalance.
fn count_processed_read(what: &str, with_mint: bool, from_postgres: bool) {
    let encoding = if with_mint { "json_parsed" } else { "other" };
    let source = if from_postgres { "postgres" } else { "memory" };
    metrics::CLOUDBREAK_API_PROCESSED_READS_TOTAL
        .with_label_values(&[what, encoding, source])
        .inc();
}

/// Pairs each key with its account from the blocks, from Postgres, or `None`.
fn in_key_order(
    keys: &[Pubkey],
    in_blocks: &[ProcessedAccount<'_>],
    found: HashMap<Pubkey, Account>,
) -> Vec<Option<Account>> {
    keys.iter()
        .zip(in_blocks)
        .map(|(key, from_blocks)| match from_blocks {
            ProcessedAccount::Live(account) => Some(Account::from_live(account)),
            ProcessedAccount::Closed => None,
            ProcessedAccount::Unknown => found.get(key).cloned(),
        })
        .collect()
}

/// Fills the mint data of token accounts from the blocks, or from Postgres at the anchor.
/// Returns the cleanup horizon of the Postgres read, `None` when it read none.
async fn resolve_mints(
    state: &CloudbreakRpcState,
    conn: &mut Conn,
    blocks: &ProcessedBlocks,
    accounts: &mut [Option<Account>],
    in_blocks: &[ProcessedAccount<'_>],
) -> Result<Option<u64>, RpcError> {
    let mut queried: Vec<(usize, Pubkey)> = Vec::new();
    for (index, (account, from_blocks)) in accounts.iter_mut().zip(in_blocks).enumerate() {
        let Some(account) = account else {
            continue;
        };
        let Some(mint) = account.token_mint() else {
            continue;
        };
        // A mint in the blocks overrides the joined one. An account from the blocks
        // whose mint is unknown reads the mint at the anchor.
        let account_from_postgres = matches!(from_blocks, ProcessedAccount::Unknown);
        match blocks.get_account(&mint) {
            ProcessedAccount::Live(mint) => account.mint_data = Some(mint.data.clone()),
            ProcessedAccount::Closed => account.mint_data = None,
            ProcessedAccount::Unknown if account_from_postgres => {}
            ProcessedAccount::Unknown => queried.push((index, mint)),
        }
    }
    if queried.is_empty() {
        return Ok(None);
    }

    let mut mints: Vec<Pubkey> = queried.iter().map(|(_, mint)| *mint).collect();
    mints.sort_unstable();
    mints.dedup();
    let sql_template = include_str!("../db/getMultipleAccounts.sql");
    let rows = fetch_accounts(
        state,
        connection(state, conn).await?,
        sql_template,
        &mints,
        blocks.anchor_slot,
        "processed mint",
    )
    .await?;
    let mut found = HashMap::with_capacity(rows.accounts.len());
    for row in &rows.accounts {
        let data = Arc::new(column::<Vec<u8>>(row, "data")?);
        found.insert(pubkey_column(row, "pubkey")?, data);
    }
    for (index, mint) in queried {
        if let Some(account) = &mut accounts[index] {
            account.mint_data = found.get(&mint).cloned();
        }
    }
    Ok(Some(rows.horizon))
}

/// The live account rows of one statement and the cleanup horizon it returned.
struct AccountRows {
    accounts: Vec<PgRow>,
    horizon: u64,
}

/// Runs `sql_template` on `conn` for `keys` bounded at `slot` under the API query timeout. A row
/// with a NULL pubkey only carries the horizon.
async fn fetch_accounts(
    state: &CloudbreakRpcState,
    conn: &mut PgConnection,
    sql_template: &str,
    keys: &[Pubkey],
    slot: u64,
    what: &str,
) -> Result<AccountRows, RpcError> {
    let traceparent = db_query::traceparent_comment();
    let sql = match &traceparent {
        Some(comment) => format!("{comment} {sql_template}"),
        None => sql_template.to_string(),
    };

    tracing::debug!(target: "account_sql", "## {what} sql: {}", sql);

    // A traced query has unique text, so caching its statement would only evict others.
    let query = sqlx::query(&sql).persistent(traceparent.is_none());
    let query = if sql_template.contains("unnest($1)") {
        query.bind(
            keys.iter()
                .map(|key| key.to_bytes().to_vec())
                .collect::<Vec<_>>(),
        )
    } else {
        query.bind(keys[0].to_bytes().to_vec())
    };
    let query = query.bind(slot as i64);

    let rows = timeout(state.queries_timeout, async {
        let span = tracing::info_span!("account_db", method = what);
        query.fetch_all(conn).instrument(span).await
    })
    .await
    .map_err(|_elapsed| {
        tracing::error!("{what} query timed out");
        RpcError::InternalError
    })?
    .map_err(|e| {
        tracing::error!("Database query error: {}", e);
        RpcError::InternalError
    })?;

    let horizon = horizon_column(rows.first().ok_or_else(|| {
        tracing::error!("{what} query returned no cleanup horizon row");
        RpcError::InternalError
    })?)?;
    let accounts = rows
        .into_iter()
        .filter(|row| matches!(row.try_get::<Option<&[u8]>, _>("pubkey"), Ok(Some(_))))
        .collect();
    Ok(AccountRows { accounts, horizon })
}

/// Decodes one column; a bad value is a -32603 for the request, never a panic.
fn column<'r, T: sqlx::Decode<'r, sqlx::Postgres> + sqlx::Type<sqlx::Postgres>>(
    row: &'r PgRow,
    name: &str,
) -> Result<T, RpcError> {
    row.try_get(name).map_err(|e| {
        tracing::error!("failed to decode column {name}: {e}");
        RpcError::InternalError
    })
}

fn pubkey_column(row: &PgRow, column: &str) -> Result<Pubkey, RpcError> {
    let bytes: Vec<u8> = row.try_get(column).map_err(|e| {
        tracing::error!("missing {column} column returned by DB: {e}");
        RpcError::InternalError
    })?;
    Pubkey::try_from(bytes.as_slice()).map_err(|_| {
        tracing::error!("invalid {column} bytes returned by DB");
        RpcError::InternalError
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::slot_syncronizer::SlotData;
    use cloudbreak_core::utils::token::LEGACY_TOKEN_PROGRAM_ID;

    fn slots(confirmed: u64, finalized: u64, healthy: bool) -> SlotSyncronizerData {
        SlotSyncronizerData {
            confirmed_slot: SlotData {
                slot: confirmed,
                block_time: 0,
            },
            finalized_slot: SlotData {
                slot: finalized,
                block_time: 0,
            },
            healthy,
        }
    }

    #[test]
    fn fallback_checks_health_head_and_finalized_against_the_cached_slots() {
        assert_eq!(
            fallback_reason(103, 100, &slots(100, 68, false)),
            Some("unhealthy")
        );
        assert_eq!(
            fallback_reason(99, 98, &slots(100, 68, true)),
            Some("head_behind")
        );
        assert_eq!(
            fallback_reason(103, 100, &slots(100, 101, true)),
            Some("finalized_above_anchor")
        );
        assert_eq!(fallback_reason(100, 100, &slots(100, 100, true)), None);
        assert_eq!(fallback_reason(103, 100, &slots(101, 68, true)), None);
    }

    fn live(owner: Pubkey, lamports: u64, data: Vec<u8>) -> LiveAccount {
        LiveAccount {
            lamports,
            owner,
            executable: false,
            rent_epoch: u64::MAX,
            data: Arc::new(data),
        }
    }

    #[test]
    fn in_key_order_keeps_order_across_live_closed_and_unknown() {
        let mut keys: Vec<Pubkey> = (0..5).map(|_| Pubkey::new_unique()).collect();
        // A repeated key answers at every position.
        keys[4] = keys[2];
        let live_in_blocks = live(Pubkey::new_unique(), 7, vec![]);
        let in_blocks = [
            ProcessedAccount::Live(&live_in_blocks),
            ProcessedAccount::Closed,
            ProcessedAccount::Unknown,
            ProcessedAccount::Unknown,
            ProcessedAccount::Unknown,
        ];
        let mut found = HashMap::new();
        found.insert(
            keys[2],
            Account {
                lamports: 9,
                owner: Pubkey::new_unique(),
                executable: false,
                rent_epoch: 0,
                data: Arc::new(vec![]),
                mint_data: None,
            },
        );

        let accounts = in_key_order(&keys, &in_blocks, found);
        let lamports: Vec<Option<u64>> = accounts
            .iter()
            .map(|account| account.as_ref().map(|account| account.lamports))
            .collect();
        assert_eq!(lamports, vec![Some(7), None, Some(9), None, Some(9)]);
    }

    #[test]
    fn token_mint_needs_a_token_owner_and_32_bytes_of_data() {
        let mint = Pubkey::new_unique();
        let mut data = vec![0u8; 165];
        data[..32].copy_from_slice(mint.as_ref());

        let account = Account::from_live(&live(LEGACY_TOKEN_PROGRAM_ID, 1, data.clone()));
        assert_eq!(account.token_mint(), Some(mint));
        assert!(account.mint_data().is_empty());

        let short = Account::from_live(&live(LEGACY_TOKEN_PROGRAM_ID, 1, data[..10].to_vec()));
        assert_eq!(short.token_mint(), None);

        let other = Account::from_live(&live(Pubkey::new_unique(), 1, data));
        assert_eq!(other.token_mint(), None);
    }
}
