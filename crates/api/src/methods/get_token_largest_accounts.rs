// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

use sea_orm::sqlx::Row;
use sea_orm::sqlx::{self, Executor, PgConnection};
use solana_account_decoder::parse_token::token_amount_to_ui_amount_v3;
use solana_commitment_config::{CommitmentConfig, CommitmentLevel};
use solana_pubkey::Pubkey;
use solana_rpc_client_api::response::{
    Response as RpcResponse, RpcResponseContext, RpcTokenAccountBalance,
};
use tokio::time::timeout;
use tracing::Instrument;

use crate::error::RpcError;
use crate::http::CloudbreakRpcState;
use crate::methods::get_largest_accounts::fetch_largest_record;
use crate::methods::resolve_commitment;
use crate::{db_query, metrics};
use cloudbreak_core::utils::token::{MintState, is_token_program};

#[tracing::instrument(name = "get_token_largest_accounts_rpc", skip_all, fields(pubkey = %mint))]
pub async fn get_token_largest_accounts(
    state: &CloudbreakRpcState,
    mint: String,
    commitment: Option<CommitmentConfig>,
) -> Result<RpcResponse<Vec<RpcTokenAccountBalance>>, RpcError> {
    let _guard = metrics::InFlightRequestGuard::new("getTokenLargestAccounts");

    let pubkey: Pubkey = mint
        .parse()
        .map_err(|e| RpcError::PubkeyValidationError(format!("{e:?}")))?;

    let commitment = commitment
        .map(|commitment_config| {
            resolve_commitment(commitment_config.commitment, state.processed_commitment)
        })
        .transpose()?
        .unwrap_or(CommitmentLevel::Finalized);

    // Acquire before the bound is read: no await then falls between the bound and the query.
    let mut conn = state.acquire().await?;
    let (latest_slot, block_time) = state
        .latest_slot_and_block_time_on(commitment, &mut conn)
        .await?;

    let mint_sql = include_str!("../db/getAccountInfo.sql");
    let mint_hex = format!("'\\x{}'::bytea", hex::encode(pubkey.as_ref()));
    let mint_sql = mint_sql.replace("$1", &mint_hex);
    let mint_sql = mint_sql.replace("$2", &latest_slot.to_string());
    let mint_sql = db_query::add_trace_traceparent_to_query(&mint_sql);

    tracing::debug!(target: "get_token_mint_sql", "## sql: {}", mint_sql);

    let mint_rows = timeout(state.queries_timeout, async {
        let span = tracing::info_span!("get_token_mint_db");
        conn.fetch_all(sqlx::raw_sql(&mint_sql))
            .instrument(span)
            .await
    })
    .await
    .map_err(|_elapsed| {
        tracing::error!("getTokenLargestAccounts mint lookup timed out");
        RpcError::InternalError
    })?
    .map_err(|e| {
        tracing::error!("Database query error: {}", e);
        RpcError::InternalError
    })?;

    let Some(mint_row) = mint_rows.first() else {
        return Err(RpcError::MintDataNotFound {
            mint: pubkey.to_string(),
        });
    };
    let owner_bytes: Vec<u8> = mint_row.get("owner");
    let owner = Pubkey::try_from(owner_bytes.as_slice()).map_err(|_| RpcError::InternalError)?;
    if !state.indexer_filter.is_program_selected(&owner) {
        return Err(RpcError::AccountOwnerExcluded {
            pubkey: pubkey.to_string(),
            owner: owner.to_string(),
        });
    }
    // Agave unpacks the mint data before it checks the owner.
    let data: Vec<u8> = mint_row.get("data");
    let additional_mint_data =
        MintState::from_mint(&pubkey, &data).map(|mint| mint.additional_data(block_time));
    let additional_data = additional_mint_data
        .as_ref()
        .and_then(|d| d.spl_token_additional_data.as_ref())
        .ok_or_else(|| RpcError::TokenMintCouldNotBeUnpacked {
            mint: pubkey.to_string(),
        })?;
    if !is_token_program(&owner) {
        return Err(RpcError::NotATokenMint {
            mint: pubkey.to_string(),
        });
    }

    // A tracked mint answers from its persisted record; any other mint scans its token accounts.
    let rows = match fetch_largest_record(state, &mut conn, &pubkey, latest_slot).await? {
        Some(rows) => rows,
        None => scan_holders(state, &mut conn, &mint_hex, latest_slot).await?,
    };

    Ok(RpcResponse {
        context: RpcResponseContext {
            slot: latest_slot,
            api_version: None,
        },
        value: rows
            .into_iter()
            .map(|(address, amount)| RpcTokenAccountBalance {
                address: address.to_string(),
                amount: token_amount_to_ui_amount_v3(amount, additional_data),
            })
            .collect(),
    })
}

/// The 20 largest live token accounts of a mint at or below `latest_slot`, read from Postgres.
async fn scan_holders(
    state: &CloudbreakRpcState,
    conn: &mut PgConnection,
    mint_hex: &str,
    latest_slot: u64,
) -> Result<Vec<(Pubkey, u64)>, RpcError> {
    let sql = include_str!("../db/getTokenLargestAccounts.sql");
    let sql = sql.replace("$1", mint_hex);
    let sql = sql.replace("$2", &latest_slot.to_string());
    let sql = db_query::add_trace_traceparent_to_query(&sql);

    tracing::debug!(target: "get_token_largest_accounts_sql", "## sql: {}", sql);

    let holder_rows = timeout(state.queries_timeout, async {
        let span = tracing::info_span!("get_token_largest_accounts_db");
        conn.fetch_all(sqlx::raw_sql(&sql)).instrument(span).await
    })
    .await
    .map_err(|_elapsed| {
        tracing::error!("getTokenLargestAccounts holder scan timed out");
        RpcError::InternalError
    })?
    .map_err(|e| {
        tracing::error!("Database query error: {}", e);
        RpcError::InternalError
    })?;

    holder_rows
        .iter()
        .map(|row| {
            let address_bytes: Vec<u8> = row.get("pubkey");
            let address =
                Pubkey::try_from(address_bytes.as_slice()).map_err(|_| RpcError::InternalError)?;
            let amount_bytes: Vec<u8> = row.get("amount");
            let amount = u64::from_le_bytes(
                amount_bytes
                    .as_slice()
                    .try_into()
                    .map_err(|_| RpcError::InternalError)?,
            );
            Ok((address, amount))
        })
        .collect()
}
