// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

use solana_account::AccountSharedData;
use solana_account_decoder::parse_account_data::AccountAdditionalDataV3;
use solana_account_decoder::{UiAccountEncoding, encode_ui_account};
use solana_account_decoder_client_types::UiAccount;
use solana_pubkey::Pubkey;
use solana_rpc_client_api::config::RpcAccountInfoConfig;
use solana_rpc_client_api::response::Response as RpcResponse;

use crate::error::RpcError;
use crate::http::CloudbreakRpcState;
use crate::methods::processed::{self, AccountsAtSlot};
use crate::methods::version::response_context;
use crate::metrics;
use crate::utils::encoding::check_account_data_len_for_encoding;
use cloudbreak_core::utils::token::{MintState, is_token_program};

#[tracing::instrument(name = "gma_rpc", skip_all, fields(num_pubkeys = pubkeys.len()))]
pub async fn get_multiple_accounts(
    state: &CloudbreakRpcState,
    pubkeys: Vec<String>,
    config: Option<RpcAccountInfoConfig>,
) -> Result<RpcResponse<Vec<Option<UiAccount>>>, RpcError> {
    let _guard = metrics::InFlightRequestGuard::new("gma");

    let max_multiple_accounts = state.max_multiple_accounts;
    if pubkeys.len() > max_multiple_accounts {
        return Err(RpcError::InvalidParamsWithMessage(format!(
            "Too many inputs provided; max {max_multiple_accounts}"
        )));
    }

    let config = config.unwrap_or_default();

    // Validate all pubkeys up-front. Any failure fails the whole call
    let parsed_pubkeys: Vec<Pubkey> = pubkeys
        .iter()
        .map(|pk| {
            pk.parse::<Pubkey>()
                .map_err(|e| RpcError::PubkeyValidationError(format!("{e:?}")))
        })
        .collect::<Result<Vec<_>, _>>()?;

    let mut conn: processed::Conn = None;
    // Acquire before the bound is read: no await then falls between the bound and the query.
    // An empty list reads no rows, so it takes no connection.
    if !parsed_pubkeys.is_empty() {
        processed::connection(state, &mut conn).await?;
    }
    let read = processed::read(state, config.commitment, "getMultipleAccounts")?;

    // Short-circuit for an empty input list, return `value: []` without touching the DB.
    if parsed_pubkeys.is_empty() {
        let (latest_slot, _) = read.slot_and_block_time(state, None).await?;
        check_min_context_slot(config.min_context_slot, latest_slot)?;
        return Ok(RpcResponse {
            context: response_context(latest_slot),
            value: vec![],
        });
    }

    let encoding = config.encoding.unwrap_or(UiAccountEncoding::Base64);
    let data_slice = config.data_slice;
    let with_mint = encoding == UiAccountEncoding::JsonParsed;

    let sql_template = if with_mint {
        include_str!("../db/getMultipleAccountsWithMintData.sql")
    } else {
        include_str!("../db/getMultipleAccounts.sql")
    };

    // One entry per input pubkey, in order. None = the account does not exist
    // (or its latest version is closed).
    let AccountsAtSlot {
        accounts,
        slot: latest_slot,
        block_time,
    } = processed::read_accounts(
        state,
        &mut conn,
        read,
        &parsed_pubkeys,
        sql_template,
        with_mint,
        "getMultipleAccounts",
    )
    .await?;
    check_min_context_slot(config.min_context_slot, latest_slot)?;

    let mut result: Vec<Option<UiAccount>> = Vec::with_capacity(parsed_pubkeys.len());

    for (pubkey, account) in parsed_pubkeys.iter().zip(accounts) {
        let Some(account) = account else {
            result.push(None);
            continue;
        };

        let owner = account.owner;

        // An owner this node does not index fails the request, as in getAccountInfo; null would mean "no account".
        if !state.indexer_filter.is_program_selected(&owner) {
            return Err(RpcError::AccountOwnerExcluded {
                pubkey: pubkey.to_string(),
                owner: owner.to_string(),
            });
        }

        let additional_mint_data: Option<AccountAdditionalDataV3> =
            if with_mint && is_token_program(&owner) {
                if account.data.len() >= 32 {
                    let mint_pubkey = Pubkey::try_from(&account.data[..32])
                        .map_err(|_| RpcError::InternalError)?;
                    MintState::from_mint(&mint_pubkey, account.mint_data())
                        .map(|mint| mint.additional_data(block_time))
                } else {
                    None
                }
            } else {
                None
            };

        // Keeps the stored rent_epoch; `new_with_shared_data` forcing u64::MAX.
        #[allow(deprecated)]
        let account_shared_data = AccountSharedData::create_from_existing_shared_data(
            account.lamports,
            account.data.clone(),
            owner,
            account.executable,
            account.rent_epoch,
        );

        check_account_data_len_for_encoding(encoding, data_slice, account.data.len(), pubkey)?;

        let ui_account = encode_ui_account(
            pubkey,
            &account_shared_data,
            encoding,
            additional_mint_data,
            data_slice,
        );

        result.push(Some(ui_account));
    }

    Ok(RpcResponse {
        context: response_context(latest_slot),
        value: result,
    })
}

fn check_min_context_slot(min_context_slot: Option<u64>, slot: u64) -> Result<(), RpcError> {
    match min_context_slot {
        Some(min_context_slot) if slot < min_context_slot => {
            Err(RpcError::MinContextSlotNotReached { context_slot: slot })
        }
        _ => Ok(()),
    }
}
