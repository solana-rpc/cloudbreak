//! Private items the fuzz targets in `fuzz/` call. Built only with `--cfg fuzzing`.

pub use crate::utils::sql_filters::SqlFilters;

/// `gpa_filters`: the owner-prefix upper bound of `SqlFilters`.
pub fn prefix_upper_bound(prefix: &[u8]) -> Option<Vec<u8>> {
    crate::utils::sql_filters::prefix_upper_bound(prefix)
}

/// `gpa_filters`: the gRPC feed's account matcher for cached gPA queries.
pub fn feed_matches(
    filters: &[cloudbreak_core::modules::rpc_filter_type::RpcFilterType],
    data: &[u8],
) -> bool {
    crate::modules::cache::feed::Filters::compile(filters).matches(data)
}

/// `gpa_filters`: the filters of the gPA cache key, in their normalised order.
pub fn normalized_filters(
    program: solana_pubkey::Pubkey,
    filters: Vec<cloudbreak_core::modules::rpc_filter_type::RpcFilterType>,
) -> Vec<cloudbreak_core::modules::rpc_filter_type::RpcFilterType> {
    crate::modules::cache::NormalizedQuery::new(
        program,
        filters,
        solana_account_decoder::UiAccountEncoding::Base64,
        None,
        solana_commitment_config::CommitmentLevel::Confirmed,
    )
    .filters
}

/// `debug_query_params`: the parsed `/debug/modules/gpa_cache` query, as plain fields.
#[derive(Debug, Clone, PartialEq)]
pub struct GpaCacheParamsView {
    /// 0 summary, 1 queries, 2 full.
    pub detail: u8,
    pub program: Option<solana_pubkey::Pubkey>,
    pub with_pubkeys: bool,
    pub min_size_bytes: Option<u64>,
    pub max_size_bytes: Option<u64>,
    pub min_cache_hit_percent: Option<f64>,
    pub max_cache_hit_percent: Option<f64>,
    pub limit: Option<usize>,
}

/// `debug_query_params`: `GpaCacheParams::from_query`.
pub fn gpa_cache_params(query: Option<&str>) -> Result<GpaCacheParamsView, String> {
    use crate::http::operational_endpoints::{GpaCacheDetail, GpaCacheParams};
    let p = GpaCacheParams::from_query(query)?;
    Ok(GpaCacheParamsView {
        detail: match p.detail {
            GpaCacheDetail::Summary => 0,
            GpaCacheDetail::Queries => 1,
            GpaCacheDetail::Full => 2,
        },
        program: p.program,
        with_pubkeys: p.with_pubkeys,
        min_size_bytes: p.min_size_bytes,
        max_size_bytes: p.max_size_bytes,
        min_cache_hit_percent: p.min_cache_hit_percent,
        max_cache_hit_percent: p.max_cache_hit_percent,
        limit: p.limit,
    })
}

pub use crate::utils::encoding::check_account_data_len_for_encoding;
pub use crate::utils::row_account::RowAccount;

/// `account_encode`: the mint key `getAccountInfo` and `getMultipleAccounts` read from a token account.
pub fn token_mint_from_data(data: &[u8]) -> Option<solana_pubkey::Pubkey> {
    crate::methods::get_account_info::get_token_mint_from_data(data)
}

/// `account_encode`: the bytes the gPA cache feed stores for one live account write.
pub fn feed_encode(
    pubkey: &solana_pubkey::Pubkey,
    account: &solana_account::AccountSharedData,
    encoding: solana_account_decoder::UiAccountEncoding,
    data_slice: Option<solana_account_decoder::UiDataSliceConfig>,
) -> Option<Vec<u8>> {
    use solana_account::ReadableAccount;
    let write = crate::modules::cache::feed::LiveWrite {
        owner: *account.owner(),
        lamports: account.lamports(),
        executable: account.executable(),
        rent_epoch: account.rent_epoch(),
        data: account.data().to_vec(),
    };
    crate::modules::cache::feed::encode(pubkey, &write, encoding, data_slice).map(|b| b.to_vec())
}

/// `account_encode`: the mint data `simulateTransaction` encodes a requested account with.
pub fn simtx_additional_mint_data(
    account: &solana_account::AccountSharedData,
    mints: &std::collections::HashMap<solana_pubkey::Pubkey, solana_account::AccountSharedData>,
    encoding: solana_account_decoder::UiAccountEncoding,
    block_time: i64,
) -> Option<solana_account_decoder::parse_account_data::AccountAdditionalDataV3> {
    crate::methods::simulate_transaction::additional_mint_data(account, mints, encoding, block_time)
}

/// `simtx_decode`: the wire bytes of an encoded transaction.
pub fn decode_transaction(
    data: &str,
    encoding: solana_transaction_status_client_types::UiTransactionEncoding,
) -> Result<Vec<u8>, crate::error::RpcError> {
    crate::methods::simulate_transaction::decode_transaction(data, encoding)
}

/// `simtx_decode`: runtime sanitizing with lookup tables served from `tables`.
pub fn sanitize_transaction(
    tx: solana_transaction::versioned::VersionedTransaction,
    tables: std::collections::HashMap<solana_pubkey::Pubkey, Vec<solana_pubkey::Pubkey>>,
    reserved_keys: &std::collections::HashSet<solana_pubkey::Pubkey>,
) -> Result<
    solana_transaction::sanitized::SanitizedTransaction,
    solana_transaction_error::TransactionError,
> {
    use crate::methods::simulate_transaction as sim;
    sim::sanitize_transaction(tx, sim::SimulationAddressLoader::new(tables), reserved_keys)
}

/// `simtx_decode`: the UI amount of a simulated token balance.
pub fn ui_token_amount(
    amount: u64,
    decimals: u8,
) -> solana_account_decoder_client_types::token::UiTokenAmount {
    crate::methods::simulate_transaction::ui_token_amount(amount, decimals)
}

/// `simtx_decode`: the activation slot of a feature account.
pub fn parse_feature_activated_at(data: &[u8]) -> Option<u64> {
    crate::methods::simulate_transaction::parse_feature_activated_at(data)
}

pub use crate::http::params::{DecodeError, DecodedCall, MethodGates, decode_call};
pub use crate::http::{JsonRpcError, JsonRpcRequest, JsonRpcResponse, RpcRequestPayload};
