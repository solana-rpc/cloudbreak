use sea_orm::sqlx::{self, Executor, PgConnection, Row};
use solana_commitment_config::CommitmentLevel;
use solana_pubkey::Pubkey;
use solana_rpc_client_api::config::{RpcLargestAccountsConfig, RpcLargestAccountsFilter};
use solana_rpc_client_api::response::{
    Response as RpcResponse, RpcAccountBalance, RpcResponseContext,
};
use tokio::time::timeout;
use tracing::Instrument;

use crate::error::RpcError;
use crate::http::CloudbreakRpcState;
use crate::methods::resolve_commitment;
use crate::{db_query, metrics};

#[tracing::instrument(name = "get_largest_accounts_rpc", skip_all)]
pub async fn get_largest_accounts(
    state: &CloudbreakRpcState,
    config: Option<RpcLargestAccountsConfig>,
) -> Result<RpcResponse<Vec<RpcAccountBalance>>, RpcError> {
    let _guard = metrics::InFlightRequestGuard::new("getLargestAccounts");

    let config = config.unwrap_or_default();

    let commitment = config
        .commitment
        .map(|commitment_config| {
            resolve_commitment(commitment_config.commitment, state.processed_commitment)
        })
        .transpose()?
        .unwrap_or(CommitmentLevel::Finalized);

    // Acquire before the bound is read: no await then falls between the bound and the query.
    let mut conn = state.acquire().await?;
    let (latest_slot, _block_time) = state
        .latest_slot_and_block_time_on(commitment, &mut conn)
        .await?;

    // The filters read the non-circulating member list of the indexer's `[supply]`; none means not Live yet.
    if config.filter.is_some() && !has_member_list(state, &mut conn).await? {
        tracing::warn!("getLargestAccounts has no non-circulating member list yet");
        return Err(state.node_unhealthy());
    }

    let sql = match config.filter {
        None => include_str!("../db/getLargestAccounts.sql").replace("$2", "false"),
        Some(RpcLargestAccountsFilter::Circulating) => {
            include_str!("../db/getLargestAccounts.sql").replace("$2", "true")
        }
        Some(RpcLargestAccountsFilter::NonCirculating) => {
            include_str!("../db/getLargestNonCirculatingAccounts.sql").to_string()
        }
    };
    let sql = sql.replace("$1", &latest_slot.to_string());
    let sql = db_query::add_trace_traceparent_to_query(&sql);

    tracing::debug!(target: "get_largest_accounts_sql", "## sql: {}", sql);

    let rows = timeout(state.queries_timeout, async {
        let span = tracing::info_span!("get_largest_accounts_db");
        conn.fetch_all(sqlx::raw_sql(&sql)).instrument(span).await
    })
    .await
    .map_err(|_elapsed| {
        tracing::error!("getLargestAccounts query timed out");
        RpcError::InternalError
    })?
    .map_err(|e| {
        tracing::error!("Database query error: {}", e);
        RpcError::InternalError
    })?;

    let value = rows
        .iter()
        .map(|row| {
            let pubkey_bytes: Vec<u8> = row.get("pubkey");
            let pubkey =
                Pubkey::try_from(pubkey_bytes.as_slice()).map_err(|_| RpcError::InternalError)?;
            let lamports: i64 = row.get("lamports");
            Ok(RpcAccountBalance {
                address: pubkey.to_string(),
                lamports: lamports as u64,
            })
        })
        .collect::<Result<Vec<_>, RpcError>>()?;

    Ok(RpcResponse {
        context: RpcResponseContext {
            slot: latest_slot,
            api_version: None,
        },
        value,
    })
}

/// Whether the indexer has persisted its non-circulating member list.
async fn has_member_list(
    state: &CloudbreakRpcState,
    conn: &mut PgConnection,
) -> Result<bool, RpcError> {
    timeout(
        state.queries_timeout,
        sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM non_circulating_accounts WHERE id = 1)",
        )
        .fetch_one(conn),
    )
    .await
    .map_err(|_elapsed| {
        tracing::error!("getLargestAccounts member list check timed out");
        RpcError::InternalError
    })?
    .map_err(|e| {
        tracing::error!("Database query error: {}", e);
        RpcError::InternalError
    })
}
