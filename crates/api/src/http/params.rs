// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! Turns a method name and its `params` into typed arguments, with no I/O.

use cloudbreak_core::modules::rpc_filter_type::RpcProgramAccountsConfig;
use solana_commitment_config::CommitmentConfig;
use solana_rpc_client_api::config::{
    RpcAccountInfoConfig, RpcContextConfig, RpcLargestAccountsConfig, RpcSimulateTransactionConfig,
    RpcSupplyConfig,
};

use crate::http::{CloudbreakRpcState, extract_optional_param, extract_param, require_params};
use crate::methods::get_token_accounts_by_mint::GetTokenAccountsByMintConfig;
use crate::methods::get_token_accounts_by_owner::TokenAccountsFilter;
use crate::methods::slot::RpcGetSlotConfig;
use crate::methods::vote_accounts::GetVoteAccountsConfig;

/// Which optional methods this node serves. A method that is off answers -32601.
#[derive(Clone, Copy, Debug)]
pub struct MethodGates {
    pub vote_accounts: bool,
    pub supply: bool,
    pub simulation: bool,
    pub largest_accounts: bool,
    pub token_largest_accounts: bool,
}

impl MethodGates {
    #[cfg(any(test, fuzzing))]
    pub const ALL: Self = Self {
        vote_accounts: true,
        supply: true,
        simulation: true,
        largest_accounts: true,
        token_largest_accounts: true,
    };

    pub fn from_state(state: &CloudbreakRpcState) -> Self {
        Self {
            vote_accounts: state.vote_accounts_supported,
            supply: state.supply_enabled,
            simulation: state.simulation_supported,
            largest_accounts: state.largest_accounts.api().is_enabled(),
            token_largest_accounts: state.token_largest_accounts.api().is_enabled(),
        }
    }
}

/// One request with its params decoded.
pub enum DecodedCall {
    GetHealth,
    GetSlot(Option<RpcGetSlotConfig>),
    GetVersion,
    GetGenesisHash,
    GetVoteAccounts(Option<GetVoteAccountsConfig>),
    GetSupply(Option<RpcSupplyConfig>),
    SimulateTransaction(String, Option<RpcSimulateTransactionConfig>),
    GetAccountInfo(String, Option<RpcAccountInfoConfig>),
    GetBalance(String, Option<RpcContextConfig>),
    GetMultipleAccounts(Vec<String>, Option<RpcAccountInfoConfig>),
    GetProgramAccounts(String, Option<RpcProgramAccountsConfig>),
    GetTokenAccountsByMint(String, Option<GetTokenAccountsByMintConfig>),
    GetTokenAccountBalance(String, Option<CommitmentConfig>),
    GetTokenSupply(String, Option<CommitmentConfig>),
    GetLargestAccounts(Option<RpcLargestAccountsConfig>),
    GetTokenLargestAccounts(String, Option<CommitmentConfig>),
    GetTokenAccountsByOwner(String, TokenAccountsFilter, Option<RpcAccountInfoConfig>),
    GetTokenAccountsByDelegate(String, TokenAccountsFilter, Option<RpcAccountInfoConfig>),
}

/// Why a request could not be decoded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecodeError {
    /// -32602 with this message.
    InvalidParams(String),
    /// -32601: an unknown method, or an optional method that is off.
    MethodNotFound,
}

/// Decodes `params` for `method`, checking params in the order the handler always has.
pub fn decode_call(
    method: &str,
    params: &serde_json::Value,
    gates: &MethodGates,
) -> Result<DecodedCall, DecodeError> {
    use DecodedCall as C;
    let p = params;
    Ok(match method {
        "getHealth" => C::GetHealth,
        "getSlot" => C::GetSlot(optional(p, 0)?),
        "getVersion" => C::GetVersion,
        "getGenesisHash" => C::GetGenesisHash,
        "getVoteAccounts" if gates.vote_accounts => C::GetVoteAccounts(optional(p, 0)?),
        "getSupply" if gates.supply => C::GetSupply(optional(p, 0)?),
        "simulateTransaction" if gates.simulation => {
            C::SimulateTransaction(required(p, 0)?, optional(p, 1)?)
        }
        "getAccountInfo" => C::GetAccountInfo(required(p, 0)?, optional(p, 1)?),
        "getBalance" => C::GetBalance(required(p, 0)?, optional(p, 1)?),
        "getMultipleAccounts" => C::GetMultipleAccounts(required(p, 0)?, optional(p, 1)?),
        "getProgramAccounts" => C::GetProgramAccounts(required(p, 0)?, optional(p, 1)?),
        "getTokenAccountsByMint" => C::GetTokenAccountsByMint(required(p, 0)?, optional(p, 1)?),
        // Agave: only a CommitmentConfig is accepted here (no minContextSlot).
        "getTokenAccountBalance" => C::GetTokenAccountBalance(required(p, 0)?, optional(p, 1)?),
        "getTokenSupply" => C::GetTokenSupply(required(p, 0)?, optional(p, 1)?),
        "getLargestAccounts" if gates.largest_accounts => C::GetLargestAccounts(optional(p, 0)?),
        "getTokenLargestAccounts" if gates.token_largest_accounts => {
            C::GetTokenLargestAccounts(required(p, 0)?, optional(p, 1)?)
        }
        "getTokenAccountsByOwner" => {
            require_params(p, 2).map_err(DecodeError::InvalidParams)?;
            C::GetTokenAccountsByOwner(required(p, 0)?, required(p, 1)?, optional(p, 2)?)
        }
        "getTokenAccountsByDelegate" => {
            require_params(p, 2).map_err(DecodeError::InvalidParams)?;
            C::GetTokenAccountsByDelegate(required(p, 0)?, required(p, 1)?, optional(p, 2)?)
        }
        _ => return Err(DecodeError::MethodNotFound),
    })
}

fn required<T: serde::de::DeserializeOwned>(
    params: &serde_json::Value,
    index: usize,
) -> Result<T, DecodeError> {
    extract_param(params, index).map_err(DecodeError::InvalidParams)
}

fn optional<T: serde::de::DeserializeOwned>(
    params: &serde_json::Value,
    index: usize,
) -> Result<Option<T>, DecodeError> {
    extract_optional_param(params, index).map_err(DecodeError::InvalidParams)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn err(method: &str, params: serde_json::Value, gates: &MethodGates) -> DecodeError {
        decode_call(method, &params, gates)
            .err()
            .expect("decode error")
    }

    #[test]
    fn gated_and_unknown_methods_are_not_found() {
        let off = MethodGates {
            vote_accounts: false,
            supply: false,
            simulation: false,
            largest_accounts: false,
            token_largest_accounts: false,
        };
        for method in [
            "getVoteAccounts",
            "getSupply",
            "simulateTransaction",
            "getLargestAccounts",
            "getTokenLargestAccounts",
        ] {
            // A gate that is off answers before the params are read.
            assert_eq!(err(method, json!("bad"), &off), DecodeError::MethodNotFound);
        }
        assert_eq!(
            err("getaccountinfo", json!([]), &MethodGates::ALL),
            DecodeError::MethodNotFound
        );
    }

    #[test]
    fn token_owner_methods_report_the_required_count() {
        for method in ["getTokenAccountsByOwner", "getTokenAccountsByDelegate"] {
            assert_eq!(
                err(
                    method,
                    json!(["11111111111111111111111111111111"]),
                    &MethodGates::ALL
                ),
                DecodeError::InvalidParams("`params` should have at least 2 argument(s)".into())
            );
        }
    }

    #[test]
    fn malformed_config_is_invalid_params() {
        let e = err(
            "getProgramAccounts",
            json!(["11111111111111111111111111111111", {"filters": [{"memcmp": {"offset": "0", "bytes": "1"}}]}]),
            &MethodGates::ALL,
        );
        assert!(matches!(e, DecodeError::InvalidParams(m) if m.starts_with("Invalid params: ")));
        assert!(decode_call("getHealth", &json!({"x": 1}), &MethodGates::ALL).is_ok());
    }
}
