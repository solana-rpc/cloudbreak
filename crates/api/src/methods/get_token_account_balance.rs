// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

use solana_account_decoder::parse_token::token_amount_to_ui_amount_v3;
use solana_account_decoder_client_types::token::UiTokenAmount;
use solana_commitment_config::CommitmentConfig;
use solana_pubkey::Pubkey;
use solana_rpc_client_api::response::Response as RpcResponse;
use spl_token_2022::extension::StateWithExtensions;
use spl_token_2022::state::Account as TokenAccount;

use crate::error::RpcError;
use crate::http::CloudbreakRpcState;
use crate::methods::processed;
use crate::methods::version::response_context;
use crate::metrics;
use cloudbreak_core::utils::token::{MintState, is_token_program};

#[tracing::instrument(name = "get_token_account_balance_rpc", skip_all, fields(pubkey = %pubkey))]
pub async fn get_token_account_balance(
    state: &CloudbreakRpcState,
    pubkey: String,
    commitment: Option<CommitmentConfig>,
) -> Result<RpcResponse<UiTokenAmount>, RpcError> {
    let _guard = metrics::InFlightRequestGuard::new("getTokenAccountBalance");

    let pubkey: Pubkey = pubkey
        .parse()
        .map_err(|e| RpcError::PubkeyValidationError(format!("{e:?}")))?;

    let mut conn: processed::Conn = None;
    // Acquire before the bound is read: no await then falls between the bound and the query.
    processed::connection(state, &mut conn).await?;
    let read = processed::read(state, commitment, "getTokenAccountBalance")?;

    let (latest_slot, block_time) = read.slot_and_block_time(state, Some(&mut conn)).await?;

    // The mint JOIN supplies the mint data the balance needs.
    let sql_template = include_str!("../db/getAccountInfoWithMintData.sql");
    let accounts = processed::read_accounts(
        state,
        &mut conn,
        &read,
        std::slice::from_ref(&pubkey),
        sql_template,
        latest_slot,
        true,
        "getTokenAccountBalance",
    )
    .await?;

    let Some(account) = accounts.into_iter().next().flatten() else {
        // Account not in DB (or its latest version was closed)
        return Err(RpcError::AccountNotFound {
            pubkey: pubkey.to_string(),
        });
    };

    let owner = account.owner;

    if !state.indexer_filter.is_program_selected(&owner) {
        return Err(RpcError::AccountOwnerExcluded {
            pubkey: pubkey.to_string(),
            owner: owner.to_string(),
        });
    }

    if !is_token_program(&owner) {
        return Err(RpcError::NotATokenAccount {
            pubkey: pubkey.to_string(),
        });
    }

    let (amount, mint_pubkey) = unpack_token_account(&pubkey, &account.data)?;

    // Empty mint data means the mint row is missing or closed. WSOL needs none:
    // `MintState::from_mint` hardcodes its decimals.
    let mint_data = account.mint_data();
    if mint_data.is_empty() && mint_pubkey != spl_token_interface::native_mint::id() {
        return Err(RpcError::MintDataNotFound {
            mint: mint_pubkey.to_string(),
        });
    }
    let additional_mint_data =
        MintState::from_mint(&mint_pubkey, mint_data).map(|mint| mint.additional_data(block_time));

    let additional_data = additional_mint_data
        .as_ref()
        .and_then(|d| d.spl_token_additional_data.as_ref())
        .ok_or_else(|| RpcError::TokenMintCouldNotBeUnpacked {
            mint: mint_pubkey.to_string(),
        })?;

    let ui_token_amount = token_amount_to_ui_amount_v3(amount, additional_data);

    Ok(RpcResponse {
        context: response_context(latest_slot),
        value: ui_token_amount,
    })
}

/// Amount and mint of a Token or Token-2022 account, unpacked as Agave unpacks it.
/// A mint, a multisig or an uninitialized account is not a token account.
fn unpack_token_account(pubkey: &Pubkey, data: &[u8]) -> Result<(u64, Pubkey), RpcError> {
    let account = StateWithExtensions::<TokenAccount>::unpack(data).map_err(|_| {
        RpcError::NotATokenAccount {
            pubkey: pubkey.to_string(),
        }
    })?;
    Ok((account.base.amount, account.base.mint))
}

#[cfg(test)]
mod tests {
    use super::*;
    use spl_token_2022::extension::immutable_owner::ImmutableOwner;
    use spl_token_2022::extension::{
        BaseStateWithExtensionsMut, ExtensionType, StateWithExtensionsMut,
    };
    use spl_token_2022::state::AccountState;

    const MINT_LEN: usize = 82;
    const TOKEN_ACCOUNT_LEN: usize = 165;
    const MULTISIG_LEN: usize = 355;

    /// An initialized token account of `mint` holding `amount`, with `extensions`.
    fn token_account(mint: Pubkey, amount: u64, extensions: &[ExtensionType]) -> Vec<u8> {
        let len = ExtensionType::try_calculate_account_len::<TokenAccount>(extensions).unwrap();
        let mut data = vec![0u8; len];
        let mut state =
            StateWithExtensionsMut::<TokenAccount>::unpack_uninitialized(&mut data).unwrap();
        for extension in extensions {
            match extension {
                ExtensionType::ImmutableOwner => {
                    state.init_extension::<ImmutableOwner>(true).unwrap();
                }
                other => panic!("unsupported test extension {other:?}"),
            }
        }
        state.base.mint = mint;
        state.base.amount = amount;
        state.base.state = AccountState::Initialized;
        state.pack_base();
        if !extensions.is_empty() {
            state.init_account_type().unwrap();
        }
        data
    }

    fn assert_not_a_token_account(data: &[u8]) {
        let result = unpack_token_account(&Pubkey::new_unique(), data);
        assert!(
            matches!(result, Err(RpcError::NotATokenAccount { .. })),
            "{result:?}"
        );
    }

    #[test]
    fn unpacks_a_legacy_token_account() {
        let mint = Pubkey::new_unique();
        let data = token_account(mint, 42, &[]);
        assert_eq!(data.len(), TOKEN_ACCOUNT_LEN);
        let unpacked = unpack_token_account(&Pubkey::new_unique(), &data).unwrap();
        assert_eq!(unpacked, (42, mint));
    }

    #[test]
    fn unpacks_a_token_2022_account_with_extensions() {
        let mint = Pubkey::new_unique();
        let data = token_account(mint, 7, &[ExtensionType::ImmutableOwner]);
        assert!(data.len() > TOKEN_ACCOUNT_LEN);
        let unpacked = unpack_token_account(&Pubkey::new_unique(), &data).unwrap();
        assert_eq!(unpacked, (7, mint));
    }

    #[test]
    fn rejects_accounts_that_are_not_token_accounts() {
        let mut mint = vec![0u8; MINT_LEN];
        mint[44] = 6;
        mint[45] = 1;
        assert_not_a_token_account(&mint);

        let mut multisig = vec![0u8; MULTISIG_LEN];
        multisig[0..3].copy_from_slice(&[1, 1, 1]);
        assert_not_a_token_account(&multisig);

        let mut uninitialized = token_account(Pubkey::new_unique(), 1, &[]);
        uninitialized[108] = AccountState::Uninitialized as u8;
        assert_not_a_token_account(&uninitialized);

        assert_not_a_token_account(&[]);
    }
}
