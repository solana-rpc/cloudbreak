// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

use crate::error::RpcError;
use crate::http::server::HttpHandlerResponse;
use crate::http::server::ResponseBody;
use crate::metrics;
use crate::modules::bandwidth;
use crate::modules::big_mint_scans::BigMintScans;
use crate::modules::cache::GpaProcessor;
use crate::modules::supply_cache::SharedSupplySnapshot;
use crate::modules::vote_accounts_cache::SharedStakesSnapshot;
use crate::query_tracker_client::QueryTrackerClient;
use crate::slot_syncronizer::SlotSyncronizerData;
use agave_feature_set::FeatureSet;
use cloudbreak_core::modules::account_owner_map::AccountOwnerMap;
use cloudbreak_core::modules::largest_accounts::LargestAccounts;
use cloudbreak_core::modules::mint_cache::MintCache;
use cloudbreak_core::modules::processed::ProcessedAccounts;
use cloudbreak_core::modules::token_largest_accounts::TokenLargestAccounts;
use cloudbreak_core::{
    AccountSelectorConfig, ProcessedCommitmentBehavior, UnhealthyResponseBehavior,
};
use cloudbreak_entity::slots;
use hyper::StatusCode;
use sea_orm::sqlx::{self, PgConnection, Postgres, pool::PoolConnection};
use sea_orm::{DatabaseConnection, EntityTrait};
use serde::{Deserialize, Serialize};
use solana_commitment_config::CommitmentLevel;
use solana_rpc_client_api::response::Response as RpcResponse;
use std::num::NonZeroUsize;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tokio::time::timeout;
use tracing::Instrument;

#[derive(Clone)]
pub struct CachedFeatureSet {
    pub set: Arc<FeatureSet>,
    pub built_at: Instant,
}

pub mod operational_endpoints;
pub mod rpc;
pub mod server;
pub mod streaming;

/// Label used when the subscription-ID header is absent from a request.
pub const UNKNOWN_SUBSCRIPTION_ID: &str = "unknown-subscription-id";

/// Span field value used when the request-ID header is absent from a request.
pub const UNKNOWN_REQUEST_ID: &str = "unknown-request-id";

/// Names of the request headers carrying the [`RequestContext`] values, taken
/// from the `[metrics]` config section.
pub struct HeaderKeys {
    pub subscription_id: String,
    pub request_id: String,
    /// `None` means "not configured": no header is read and the client IP folds
    /// into a single placeholder instead of a client-settable/PII value.
    pub client_ip: Option<String>,
}

/// Per-request identity read once from the request headers and threaded through
/// the handler chain, where it feeds trace span fields and the per-subscription
/// metrics.
///
/// Only `subscription_id` is ever used as a metric label — `request_id` and
/// `client_ip` are unbounded (and the latter is PII), so they stay confined to
/// span fields.
///
/// The fields are `Arc<str>` because the whole context is shared: a batch
/// request fans out one clone per entry and a streaming response holds onto it
/// past the end of the handler.
pub struct RequestContext {
    pub subscription_id: Arc<str>,
    pub request_id: Arc<str>,
    pub client_ip: Arc<str>,
}

impl RequestContext {
    pub fn from_headers(headers: &hyper::HeaderMap, keys: &HeaderKeys) -> Self {
        let read = |key: &str, fallback: &str| -> Arc<str> {
            headers
                .get(key)
                .and_then(|value| value.to_str().ok())
                .unwrap_or(fallback)
                .into()
        };

        Self {
            subscription_id: read(&keys.subscription_id, UNKNOWN_SUBSCRIPTION_ID),
            request_id: read(&keys.request_id, UNKNOWN_REQUEST_ID),
            // Unset `client-ip-key`: don't look at any header, everything folds
            // into the same placeholder the bandwidth module uses.
            client_ip: match &keys.client_ip {
                Some(key) => read(key, bandwidth::UNCONFIGURED_CLIENT_IP),
                None => bandwidth::UNCONFIGURED_CLIENT_IP.into(),
            },
        }
    }
}

#[derive(Clone)]
pub struct CloudbreakRpcState {
    pub database: DatabaseConnection,
    pub query_tracker_client: Option<QueryTrackerClient>,
    pub queries_timeout: Duration,
    pub slot_syncronizer_data: Option<Arc<RwLock<SlotSyncronizerData>>>,
    pub indexer_filter: Arc<AccountSelectorConfig>,
    pub batch_handling_max_concurrency: usize,
    pub gpa_stream_batch_size: Option<NonZeroUsize>,
    pub request_timeout: Duration,
    pub processed_commitment: ProcessedCommitmentBehavior,
    pub unhealthy_response: UnhealthyResponseBehavior,
    pub gpa_processor: GpaProcessor,
    pub genesis_hash: String,
    pub vote_accounts_supported: bool,
    pub stakes_cache: SharedStakesSnapshot,
    pub max_multiple_accounts: usize,
    pub simulation_supported: bool,
    pub supply_enabled: bool,
    pub supply_cache: SharedSupplySnapshot,
    pub feature_set_cache: Arc<RwLock<Option<CachedFeatureSet>>>,
    /// The `[largest-accounts]` handle. The disabled handle answers -32601 Method not found.
    pub largest_accounts: LargestAccounts,
    /// The `[token-largest-accounts]` handle. The disabled handle answers -32601 Method not found.
    pub token_largest_accounts: TokenLargestAccounts,
    /// The `[processed-accounts]` handle. The disabled handle routes every
    /// request through `resolve_commitment`.
    pub processed: ProcessedAccounts,
    /// The `[mint-cache]` handle. The disabled handle sends every mint lookup to Postgres.
    pub mint_cache: MintCache,
    /// The `[big-mint-scans]` handle. The disabled handle lets every scan run at once.
    pub big_mint_scans: BigMintScans,
    /// The `[accounts-owner-map]` handle. The disabled handle leaves the account SQL unchanged.
    pub accounts_owner_map: AccountOwnerMap,
}

impl CloudbreakRpcState {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        database: DatabaseConnection,
        queries_timeout: Duration,
        slot_syncronizer_data: Option<Arc<RwLock<SlotSyncronizerData>>>,
        client: Option<QueryTrackerClient>,
        indexer_filter: Arc<AccountSelectorConfig>,
        batch_handling_max_concurrency: usize,
        gpa_stream_batch_size: Option<NonZeroUsize>,
        request_timeout: Duration,
        processed_commitment: ProcessedCommitmentBehavior,
        unhealthy_response: UnhealthyResponseBehavior,
        gpa_processor: GpaProcessor,
        genesis_hash: String,
        vote_accounts_supported: bool,
        stakes_cache: SharedStakesSnapshot,
        max_multiple_accounts: usize,
        simulation_supported: bool,
        supply_enabled: bool,
        supply_cache: SharedSupplySnapshot,
        largest_accounts: LargestAccounts,
        token_largest_accounts: TokenLargestAccounts,
        processed: ProcessedAccounts,
        mint_cache: MintCache,
        big_mint_scans: BigMintScans,
        accounts_owner_map: AccountOwnerMap,
    ) -> Self {
        Self {
            database,
            queries_timeout,
            slot_syncronizer_data,
            query_tracker_client: client,
            indexer_filter,
            batch_handling_max_concurrency,
            gpa_stream_batch_size,
            request_timeout,
            processed_commitment,
            unhealthy_response,
            gpa_processor,
            genesis_hash,
            vote_accounts_supported,
            stakes_cache,
            max_multiple_accounts,
            simulation_supported,
            supply_enabled,
            supply_cache,
            feature_set_cache: Arc::new(RwLock::new(None)),
            largest_accounts,
            token_largest_accounts,
            processed,
            mint_cache,
            big_mint_scans,
            accounts_owner_map,
        }
    }

    /// Builds a [`RpcError::NodeUnhealthy`], baking in whether it should be
    /// surfaced as an HTTP `503` (per the `unhealthy-response` config) so the
    /// response layer can decide the HTTP status purely from the error.
    pub fn node_unhealthy(&self) -> RpcError {
        RpcError::NodeUnhealthy {
            service_unavailable: self.unhealthy_response
                == UnhealthyResponseBehavior::HttpUnavailable,
        }
    }

    /// Resolves the latest slot and its block time for the given commitment.
    ///
    /// When the slot syncronizer is enabled the cached in-memory value is used,
    /// otherwise the `slots` table is queried directly. If the service is marked
    /// unhealthy (via the denormalised `slots.health` flag) this returns
    /// [`RpcError::NodeUnhealthy`] instead of a slot.
    pub async fn latest_slot_and_block_time(
        &self,
        commitment: CommitmentLevel,
    ) -> Result<(u64, i64), RpcError> {
        match &self.slot_syncronizer_data {
            Some(data) => {
                let data = data.read().expect("Failed to read slot syncronizer data");

                if !data.is_healthy() {
                    return Err(self.node_unhealthy());
                }

                Ok((
                    data.get_slot_for_commitment(commitment),
                    data.get_block_time_for_commitment(commitment),
                ))
            }
            None => {
                let slot_model = slots::Entity::find_by_id(commitment as i32)
                    .one(&self.database)
                    .instrument(tracing::info_span!("slot_db"))
                    .await?;

                let model = slot_model.ok_or(RpcError::InternalError)?;

                if !model.health {
                    return Err(self.node_unhealthy());
                }

                Ok((model.slot as u64, model.block_time))
            }
        }
    }

    /// A pool connection, under the API query timeout. A method that reads accounts at a slot
    /// bound acquires it before it reads the bound.
    pub async fn acquire(&self) -> Result<PoolConnection<Postgres>, RpcError> {
        let pool = self.database.get_postgres_connection_pool();
        let pool_state = if pool.num_idle() > 0 { "idle" } else { "empty" };
        let started = Instant::now();
        let conn = timeout(self.queries_timeout, pool.acquire())
            .instrument(tracing::info_span!("db_acquire"))
            .await
            .map_err(|_elapsed| {
                tracing::error!("connection acquire timed out");
                RpcError::InternalError
            })?
            .map_err(|e| {
                tracing::error!("connection acquire error: {e}");
                RpcError::InternalError
            })?;
        metrics::CLOUDBREAK_API_DB_ACQUIRE_US
            .with_label_values(&[pool_state])
            .observe(started.elapsed().as_micros() as f64);
        Ok(conn)
    }

    /// Like [`Self::latest_slot_and_block_time`], but reads the `slots` row on `conn`.
    /// The caller then runs its account query on the same connection.
    pub async fn latest_slot_and_block_time_on(
        &self,
        commitment: CommitmentLevel,
        conn: &mut PgConnection,
    ) -> Result<(u64, i64), RpcError> {
        if self.slot_syncronizer_data.is_some() {
            return self.latest_slot_and_block_time(commitment).await;
        }
        let (slot, block_time, health): (i64, i64, bool) =
            sqlx::query_as("SELECT slot, block_time, health FROM slots WHERE commitment = $1")
                .bind(commitment as i32)
                .fetch_optional(conn)
                .instrument(tracing::info_span!("slot_db"))
                .await
                .map_err(|e| {
                    tracing::error!("slots query error: {e}");
                    RpcError::InternalError
                })?
                .ok_or(RpcError::InternalError)?;

        if !health {
            return Err(self.node_unhealthy());
        }

        Ok((slot as u64, block_time))
    }
}

#[derive(Serialize, Deserialize, Clone)]
#[serde(untagged)]
pub enum CloudbreakApiResponse<T> {
    Response(T),
    ResponseWithContext(RpcResponse<T>),
}

// ============================================================================
// JSON-RPC Types
// ============================================================================

#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub enum RpcRequestPayload {
    Single(JsonRpcRequest),
    Batch(Vec<JsonRpcRequest>),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcRequest {
    pub jsonrpc: String,
    pub method: String,
    #[serde(default)]
    pub params: serde_json::Value,
    pub id: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcResponse<T> {
    pub jsonrpc: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<T>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<JsonRpcError>,
    pub id: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcError {
    pub code: i32,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<serde_json::Value>,
}

impl<T: Serialize> JsonRpcResponse<T> {
    pub fn success(id: serde_json::Value, result: T) -> Self {
        Self {
            jsonrpc: "2.0".to_string(),
            result: Some(result),
            error: None,
            id,
        }
    }

    pub fn error(
        id: serde_json::Value,
        code: i32,
        message: String,
        data: Option<serde_json::Value>,
    ) -> JsonRpcResponse<()> {
        JsonRpcResponse {
            jsonrpc: "2.0".to_string(),
            result: None,
            error: Some(JsonRpcError {
                code,
                message,
                data,
            }),
            id,
        }
    }

    pub fn from_rpc_error(id: serde_json::Value, err: &RpcError) -> JsonRpcResponse<()> {
        Self::error(
            id,
            err.to_numeric_code(),
            err.to_string(),
            err.to_error_data(),
        )
    }
}

fn extract_param<T: serde::de::DeserializeOwned>(
    params: &serde_json::Value,
    index: usize,
) -> Result<T, String> {
    match params {
        serde_json::Value::Array(arr) => arr
            .get(index)
            .ok_or_else(|| missing_params_message(index))
            .and_then(|v| serde_json::from_value(v.clone()).map_err(invalid_params_message)),
        serde_json::Value::Null => Err(missing_params_message(index)),
        _ => Err("`params` should be an array".to_string()),
    }
}

fn extract_optional_param<T: serde::de::DeserializeOwned>(
    params: &serde_json::Value,
    index: usize,
) -> Result<Option<T>, String> {
    match params {
        serde_json::Value::Array(arr) => match arr.get(index) {
            None | Some(serde_json::Value::Null) => Ok(None),
            Some(v) => serde_json::from_value(v.clone())
                .map(Some)
                .map_err(invalid_params_message),
        },
        serde_json::Value::Null => Ok(None),
        _ => Err("`params` should be an array".to_string()),
    }
}

/// Agave reports a short `params` with the method's required count, not the first missing index.
fn require_params(params: &serde_json::Value, required: usize) -> Result<(), String> {
    match params {
        serde_json::Value::Array(arr) if arr.len() < required => {
            Err(missing_params_message(required - 1))
        }
        serde_json::Value::Null => Err(missing_params_message(required - 1)),
        _ => Ok(()),
    }
}

// Same texts as Agave's jsonrpc-core, so clients see identical -32602 messages.
fn missing_params_message(index: usize) -> String {
    format!("`params` should have at least {} argument(s)", index + 1)
}

fn invalid_params_message(e: serde_json::Error) -> String {
    format!("Invalid params: {e}.")
}

fn make_error_response(id: serde_json::Value, code: i32, message: String) -> HttpHandlerResponse {
    let response = JsonRpcResponse::<()>::error(id, code, message, None);
    HttpHandlerResponse {
        status: StatusCode::OK,
        body: ResponseBody::Buffered(serde_json::to_vec(&response).unwrap()),
    }
}

fn make_rpc_error_response(id: serde_json::Value, err: &RpcError) -> HttpHandlerResponse {
    let response = JsonRpcResponse::<()>::from_rpc_error(id, err);
    HttpHandlerResponse {
        status: http_status_for_error(err),
        body: ResponseBody::Buffered(serde_json::to_vec(&response).unwrap()),
    }
}

/// Maps an [`RpcError`] to the HTTP status the response should carry. Almost
/// everything is a `200 OK` JSON-RPC error; the sole exception is an unhealthy
/// node when `unhealthy-response = "http-unavailable"`, which is baked into the
/// error at its source (see [`CloudbreakRpcState::node_unhealthy`]) and surfaced
/// here as HTTP `503 Service Unavailable`.
pub fn http_status_for_error(err: &RpcError) -> StatusCode {
    match err {
        RpcError::NodeUnhealthy {
            service_unavailable: true,
        } => StatusCode::SERVICE_UNAVAILABLE,
        _ => StatusCode::OK,
    }
}
