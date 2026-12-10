// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! `getTokenAccounts`, the DAS method: a page of token accounts by owner and/or mint, in pubkey
//! order. Request and response follow DAS, with `confirmed` as the default commitment.

use sea_orm::sqlx::{self, Row};
use serde::{Deserialize, Serialize};
use solana_commitment_config::CommitmentLevel;
use solana_pubkey::Pubkey;
use spl_token_2022::extension::StateWithExtensions;
use spl_token_2022::state::{Account, AccountState};
use tokio::time::timeout;
use tracing::Instrument;

use crate::error::RpcError;
use crate::http::CloudbreakRpcState;
use crate::methods::resolve_commitment;
use crate::{db_query, metrics};

const MAX_LIMIT: u32 = 1000;

/// The DAS request. `cursor` and `after` both mean "pubkeys after this one".
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct GetTokenAccountsParams {
    owner_address: Option<String>,
    mint_address: Option<String>,
    limit: Option<u32>,
    page: Option<u32>,
    before: Option<String>,
    after: Option<String>,
    #[serde(alias = "displayOptions")]
    options: Option<DisplayOptions>,
    cursor: Option<String>,
    commitment: Option<CommitmentLevel>,
}

/// DAS display options. Only `showZeroBalance` changes a token account page.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DisplayOptions {
    #[serde(default)]
    show_zero_balance: bool,
}

/// The DAS response, with DAS's snake_case field names. `total` is the size of this page.
#[derive(Debug, Serialize)]
pub struct TokenAccountList {
    total: u32,
    limit: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    page: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    before: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    after: Option<String>,
    token_accounts: Vec<TokenAccount>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cursor: Option<String>,
}

#[derive(Debug, Serialize)]
struct TokenAccount {
    address: String,
    mint: String,
    owner: String,
    amount: u64,
    frozen: bool,
    delegate: Option<String>,
    delegated_amount: u64,
    close_authority: Option<String>,
    /// Always null, as in DAS.
    extensions: Option<()>,
}

#[tracing::instrument(name = "get_token_accounts_rpc", skip_all)]
pub async fn get_token_accounts(
    state: &CloudbreakRpcState,
    params: GetTokenAccountsParams,
) -> Result<TokenAccountList, RpcError> {
    let _guard = metrics::InFlightRequestGuard::new("getTokenAccounts");

    let owner = parse_pubkey(params.owner_address.as_deref())?;
    let mint = parse_pubkey(params.mint_address.as_deref())?;
    if owner.is_none() && mint.is_none() {
        return Err(RpcError::InvalidParamsWithMessage(
            "Either 'ownerAddress' or 'mintAddress' must be provided".to_string(),
        ));
    }
    let limit = params.limit.unwrap_or(MAX_LIMIT);
    if limit > MAX_LIMIT {
        return Err(RpcError::InvalidParamsWithMessage(
            "Pagination Error. Limit should not be greater than 1000.".to_string(),
        ));
    }
    if params.page == Some(0) {
        return Err(RpcError::InvalidParamsWithMessage(
            "Pagination Error. No Pagination Method Selected".to_string(),
        ));
    }
    let keyset = params.before.is_some() || params.after.is_some();
    if (params.page.is_some() && (keyset || params.cursor.is_some()))
        || (keyset && params.cursor.is_some())
    {
        return Err(RpcError::InvalidParamsWithMessage(
            "Pagination Error. Only one pagination parameter supported per query.".to_string(),
        ));
    }
    let after = parse_pubkey(params.after.as_deref().or(params.cursor.as_deref()))?;
    let before = parse_pubkey(params.before.as_deref())?;
    let offset = params
        .page
        .map_or(0, |page| u64::from(page - 1) * u64::from(limit));
    let show_zero_balance = params.options.is_some_and(|o| o.show_zero_balance);
    let commitment = params
        .commitment
        .map(|c| resolve_commitment(c, state.processed_commitment))
        .transpose()?
        .unwrap_or(CommitmentLevel::Confirmed);

    // Acquire before the bound is read: no await then falls between the bound and the query.
    let mut conn = state.acquire().await?;
    let (latest_slot, _) = state
        .latest_slot_and_block_time_on(commitment, &mut conn)
        .await?;

    let sql = db_query::add_trace_traceparent_to_query(include_str!("../db/getTokenAccounts.sql"));
    tracing::debug!(target: "get_token_accounts_sql", "## sql: {}", sql);

    // Not persistent: a generic plan would not see which index the owner and mint pick.
    let query = sqlx::query(&sql)
        .persistent(false)
        .bind(owner.map(|p| p.to_bytes().to_vec()))
        .bind(mint.map(|p| p.to_bytes().to_vec()))
        .bind(latest_slot as i64)
        .bind(after.map(|p| p.to_bytes().to_vec()))
        .bind(before.map(|p| p.to_bytes().to_vec()))
        .bind(show_zero_balance)
        .bind(i64::from(limit))
        .bind(offset as i64);

    let rows = timeout(state.queries_timeout, async {
        let span = tracing::info_span!("get_token_accounts_db");
        query.fetch_all(&mut *conn).instrument(span).await
    })
    .await
    .map_err(|_elapsed| {
        tracing::error!("getTokenAccounts query timed out");
        RpcError::InternalError
    })?
    .map_err(|e| {
        tracing::error!("Database query error: {}", e);
        RpcError::InternalError
    })?;

    let token_accounts = rows
        .iter()
        .map(|row| token_account(row.get("pubkey"), row.get("data")))
        .collect::<Result<Vec<_>, _>>()?;
    // As in DAS: `before` alone returns the first row, `before` with `after` none, else the last.
    let cursor = match (&params.before, &params.after) {
        (Some(_), None) => token_accounts.first(),
        (Some(_), Some(_)) => None,
        _ => token_accounts.last(),
    }
    .map(|account| account.address.clone());

    Ok(TokenAccountList {
        total: token_accounts.len() as u32,
        limit,
        page: params.page,
        before: params.before,
        after: params.after,
        token_accounts,
        cursor,
    })
}

fn parse_pubkey(value: Option<&str>) -> Result<Option<Pubkey>, RpcError> {
    value
        .map(|value| value.parse())
        .transpose()
        .map_err(|e| RpcError::PubkeyValidationError(format!("{e:?}")))
}

/// One row as a DAS token account. The SQL returns only initialized token accounts.
fn token_account(pubkey: Vec<u8>, data: Vec<u8>) -> Result<TokenAccount, RpcError> {
    let address = Pubkey::try_from(pubkey.as_slice()).map_err(|_| RpcError::InternalError)?;
    let account = StateWithExtensions::<Account>::unpack(&data)
        .map_err(|_| RpcError::InternalError)?
        .base;
    Ok(TokenAccount {
        address: address.to_string(),
        mint: account.mint.to_string(),
        owner: account.owner.to_string(),
        amount: account.amount,
        frozen: account.state == AccountState::Frozen,
        delegate: Option::<Pubkey>::from(account.delegate).map(|key| key.to_string()),
        delegated_amount: account.delegated_amount,
        close_authority: Option::<Pubkey>::from(account.close_authority).map(|key| key.to_string()),
        extensions: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_account_reads_every_das_field() {
        let (mint, owner, delegate) = (
            Pubkey::new_unique(),
            Pubkey::new_unique(),
            Pubkey::new_unique(),
        );
        // The SPL token account layout: COption tags are 4 bytes, state 2 is frozen.
        let mut data = vec![0u8; 165];
        data[..32].copy_from_slice(mint.as_ref());
        data[32..64].copy_from_slice(owner.as_ref());
        data[64..72].copy_from_slice(&42u64.to_le_bytes());
        data[72] = 1;
        data[76..108].copy_from_slice(delegate.as_ref());
        data[108] = 2;
        data[121..129].copy_from_slice(&7u64.to_le_bytes());
        data[129] = 1;
        data[133..165].copy_from_slice(owner.as_ref());
        let address = Pubkey::new_unique();

        let account = token_account(address.to_bytes().to_vec(), data).unwrap();
        let json = serde_json::to_value(account).unwrap();
        assert_eq!(
            json,
            serde_json::json!({
                "address": address.to_string(),
                "mint": mint.to_string(),
                "owner": owner.to_string(),
                "amount": 42,
                "frozen": true,
                "delegate": delegate.to_string(),
                "delegated_amount": 7,
                "close_authority": owner.to_string(),
                "extensions": null,
            })
        );
    }

    #[test]
    fn params_take_das_names_and_reject_unknown_ones() {
        let params: GetTokenAccountsParams = serde_json::from_value(serde_json::json!({
            "mintAddress": "So11111111111111111111111111111111111111112",
            "limit": 10,
            "displayOptions": { "showZeroBalance": true, "showFungible": true },
            "commitment": "finalized",
        }))
        .unwrap();
        assert!(params.options.unwrap().show_zero_balance);
        assert_eq!(params.commitment, Some(CommitmentLevel::Finalized));

        // DAS's positional order: owner, mint, limit, page, before, after, options, cursor.
        let params: GetTokenAccountsParams = serde_json::from_value(serde_json::json!([
            null, "So11111111111111111111111111111111111111112", 10, null, null, null,
            { "showZeroBalance": true }, "So11111111111111111111111111111111111111112",
        ]))
        .unwrap();
        assert!(params.options.unwrap().show_zero_balance && params.cursor.is_some());

        let err = serde_json::from_value::<GetTokenAccountsParams>(serde_json::json!({
            "ownerAddress": "So11111111111111111111111111111111111111112",
            "sortBy": "id",
        }))
        .unwrap_err();
        assert!(err.to_string().contains("unknown field"), "{err}");
    }
}
