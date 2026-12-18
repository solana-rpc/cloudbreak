// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

use std::num::NonZeroUsize;
use std::pin::Pin;
use std::time::Duration;

use crate::error::RpcError;
use crate::http::CloudbreakRpcState;
use crate::metrics;
use crate::metrics::GpaMetricsData;
use crate::modules::big_mint_scans::BigMintScan;
use crate::modules::cache::{FedAccounts, GpaProcessor, KeyedRpcAccount, MaybeJsonAccount};
use crate::modules::mint_resolver::MintResolver;
use crate::utils::encoding::check_account_data_len_for_encoding;
use crate::utils::row_account::RowAccount;
use crate::utils::sql_filters::SqlFilters;
use async_stream::try_stream;
use cloudbreak_core::modules::rpc_filter_type::{
    RpcFilterType, RpcProgramAccountsConfig, account_matches_value_cmps, has_value_cmp,
};
use cloudbreak_core::utils::token::is_token_program;
use futures::{Stream, StreamExt};
use rust_decimal::prelude::ToPrimitive;
use sea_orm::sqlx::postgres::PgRow;
use sea_orm::sqlx::{PgConnection, Postgres, Row, pool::PoolConnection};
use solana_account_decoder::parse_account_data::AccountAdditionalDataV3;
use solana_account_decoder::{UiAccountEncoding, UiDataSliceConfig, encode_ui_account};
use solana_commitment_config::CommitmentLevel;
use solana_pubkey::Pubkey;
use solana_rpc_client_api::response::RpcKeyedAccount;
use tokio::sync::mpsc::{self, UnboundedReceiver};
use tokio::time::{Instant, timeout};
use tracing::Instrument;

pub const MAX_BASE58_BYTES: usize = 128;

pub struct GpaStreamingResponse {
    pub accounts_stream: EncodedAccountBatchStream,
    pub metrics_data: Option<GpaMetricsData>,
    /// All context slot data will be added to json using this on [`gpa_streaming_response_body`]
    pub context_slot: Option<u64>,
    pub gpa_processor: GpaProcessor,
    pub program: Pubkey,
    pub encoding: UiAccountEncoding,
}

/// `label` is the metric label: `gpa`, or the method served as a gPA (`gtabo`, `gtabd`,
/// `gtabm`). `mint_resolver` encodes token-program `jsonParsed` accounts with their mints.
#[tracing::instrument(name = "gpa_rpc", skip_all, fields(program = %program))]
pub async fn get_program_accounts(
    state: &CloudbreakRpcState,
    program: String,
    config: Option<RpcProgramAccountsConfig>,
    label: &str,
    mint_resolver: MintResolver,
) -> Result<GpaStreamingResponse, RpcError> {
    let _guard = metrics::InFlightRequestGuard::new("gpa");

    let config = config.unwrap_or_default();

    let program = program
        .parse::<solana_pubkey::Pubkey>()
        .map_err(|e| RpcError::PubkeyValidationError(format!("{e:?}")))?;

    let encoding = config
        .account_config
        .encoding
        .unwrap_or(UiAccountEncoding::Binary);

    if !state.indexer_filter.is_program_selected(&program) {
        return Err(RpcError::KeyExcludedFromSecondaryIndex {
            key: program.to_string(),
        });
    }

    let commitment = config
        .account_config
        .commitment
        .map(|commitment_config| {
            crate::methods::resolve_commitment(
                commitment_config.commitment,
                state.processed_commitment,
            )
        })
        .transpose()?
        .unwrap_or(CommitmentLevel::Finalized);

    let (latest_slot, block_time) = state.latest_slot_and_block_time(commitment).await?;

    if let Some(min_context_slot) = config.account_config.min_context_slot
        && latest_slot < min_context_slot
    {
        return Err(RpcError::MinContextSlotNotReached {
            context_slot: latest_slot,
        });
    }

    let context_slot = config.with_context.unwrap_or(false).then_some(latest_slot);

    let sql_filters = SqlFilters::build(&program, config.filters.as_deref().unwrap_or(&[]), label)?;
    let metrics_data = GpaMetricsData::new(sql_filters.label.clone());

    // A query the gRPC feed keeps current is answered from memory, without Postgres.
    if let Some((slot, accounts)) = state.gpa_processor.fed_query(program, &config, latest_slot) {
        mint_resolver.set_slot(latest_slot, block_time);
        return Ok(GpaStreamingResponse {
            context_slot: context_slot.map(|_| slot),
            accounts_stream: fed_accounts_stream(accounts, state.gpa_stream_batch_size),
            metrics_data: Some(metrics_data),
            gpa_processor: GpaProcessor::Standard,
            program,
            encoding,
        });
    }

    // Acquire before the bound is read: no await then falls between the bound and the query.
    let mut db =
        GpaDbConnection::acquire(state, &program, config.filters.as_deref().unwrap_or(&[])).await?;
    let (latest_slot, block_time) = state
        .latest_slot_and_block_time_on(commitment, db.connection())
        .await?;
    mint_resolver.set_slot(latest_slot, block_time);
    let context_slot = context_slot.map(|_| latest_slot);

    let mut request_processor = state
        .gpa_processor
        .for_request(config.filters.as_deref().unwrap_or(&[]), &mint_resolver);

    // Database query
    let rx = gpa_db_query(
        GpaDbQueryInput {
            program,
            config: config.clone(),
            state: state.clone(),
            latest_slot,
            sql_filters,
            metrics_data: metrics_data.clone(),
        },
        db,
        &mut request_processor,
    );

    // Encoding phase
    let encoded_accounts_stream = gpa_encoding_stream(GpaEncodingInput {
        config,
        mint_resolver,
        metrics_data: metrics_data.clone(),
        gpa_processor: request_processor.clone(),
        rx,
    });

    Ok(GpaStreamingResponse {
        context_slot,
        accounts_stream: encoded_accounts_stream,
        metrics_data: Some(metrics_data),
        gpa_processor: request_processor,
        program,
        encoding,
    })
}

pub struct GpaDbQueryInput {
    pub program: Pubkey,
    pub config: RpcProgramAccountsConfig,
    pub state: CloudbreakRpcState,
    pub latest_slot: u64,
    pub sql_filters: SqlFilters,
    pub metrics_data: GpaMetricsData,
}

/// The connection a gPA query runs on: a pooled one, or the transaction of a big mint scan.
enum GpaDbConnection {
    Pool(PoolConnection<Postgres>),
    BigMintScan(BigMintScan),
}

impl GpaDbConnection {
    /// Waits for a big mint scan permit and opens its transaction, or acquires a pooled
    /// connection, under the API query timeout.
    async fn acquire(
        state: &CloudbreakRpcState,
        program: &Pubkey,
        filters: &[RpcFilterType],
    ) -> Result<Self, RpcError> {
        let pool = state.database.get_postgres_connection_pool();
        let acquire = async {
            match state.big_mint_scans.begin(pool, program, filters).await? {
                Some(big_mint_scan) => Ok(Self::BigMintScan(big_mint_scan)),
                None => pool.acquire().await.map(Self::Pool),
            }
        };
        timeout(state.queries_timeout, acquire)
            .await
            .map_err(|_elapsed| {
                tracing::error!("gPA connection acquire timed out");
                RpcError::InternalError
            })?
            .map_err(|e| {
                tracing::error!("Database query error: {}", e);
                RpcError::InternalError
            })
    }

    fn connection(&mut self) -> &mut PgConnection {
        match self {
            Self::Pool(conn) => conn,
            Self::BigMintScan(big_mint_scan) => big_mint_scan.connection(),
        }
    }
}

fn gpa_db_query(
    input: GpaDbQueryInput,
    mut db: GpaDbConnection,
    gpa_processor: &mut GpaProcessor,
) -> UnboundedReceiver<Result<Vec<PgRow>, RpcError>> {
    // `load_sql` mutates the caller-owned processor
    let gpa_sql = gpa_processor.load_sql(&input);

    let queries_timeout = input.state.queries_timeout;
    // `None` sends every row as one batch, so DB failures surface before the response starts.
    let gpa_stream_batch_size = input.state.gpa_stream_batch_size.map(NonZeroUsize::get);

    let (tx, rx) = mpsc::unbounded_channel::<Result<Vec<PgRow>, RpcError>>();

    let metrics_data_clone = input.metrics_data.clone();
    let parent_span = tracing::Span::current();
    let fetch = async move {
        let db_query = async {
            let mut db_query_total_time = Duration::from_millis(0);
            let mut db_first_row_time = Duration::from_millis(0);

            let db_span = tracing::info_span!(
                parent: &parent_span,
                "gpa_db",
                wall_time = tracing::field::Empty
            );
            let db_execution_span = tracing::info_span!(
                parent: &parent_span,
                "gpa_db_execution",
                wall_time = tracing::field::Empty
            );
            let mut first_loop_iteration = true;

            // `db` must live until the last row: a big mint scan returns its permit on drop.
            let mut rows = gpa_sql.query().fetch(db.connection());
            let mut batch: Vec<PgRow> = Vec::with_capacity(gpa_stream_batch_size.unwrap_or(0));

            loop {
                let before = Instant::now();

                // Note:The 1st await will contain the time consumed by the database query
                let next_row = if first_loop_iteration {
                    first_loop_iteration = false;
                    let first_row = rows
                        .next()
                        .instrument(db_execution_span.clone())
                        .instrument(db_span.clone())
                        .await;

                    db_first_row_time = before.elapsed();
                    db_execution_span.record("wall_time", db_first_row_time.as_millis() as i64);

                    first_row
                } else {
                    rows.next().instrument(db_span.clone()).await
                };

                db_query_total_time += before.elapsed();

                let Some(row) = next_row else { break };

                let row = match row {
                    Ok(r) => r,
                    Err(e) => {
                        tracing::error!("Database query error: {}", e);
                        // Record the failed query too: a pattern that errors out
                        // mid-stream is still real demand for an index.
                        if let Some(client) = &input.state.query_tracker_client {
                            client.buffer_query(
                                input.program,
                                Some(input.config.clone()),
                                db_query_total_time.as_micros() as u64,
                                true,
                            );
                        }
                        let _ = tx.send(Err(RpcError::InternalError));
                        return;
                    }
                };

                batch.push(row);

                if let Some(batch_size) = gpa_stream_batch_size
                    && batch.len() >= batch_size
                {
                    let to_send = std::mem::replace(&mut batch, Vec::with_capacity(batch_size));
                    if tx.send(Ok(to_send)).is_err() {
                        // Consumer side dropped
                        return;
                    }
                }
            }

            if !batch.is_empty() {
                let _ = tx.send(Ok(batch));
            }

            if let Some(client) = &input.state.query_tracker_client {
                client.buffer_query(
                    input.program,
                    Some(input.config.clone()),
                    db_query_total_time.as_micros() as u64,
                    false,
                );
            }

            // Record db metrics
            metrics_data_clone.set_db_metrics(
                db_query_total_time.as_millis() as f64,
                db_first_row_time.as_millis() as f64,
            );
            db_span.record("wall_time", db_query_total_time.as_millis() as i64);
        };

        if timeout(queries_timeout, db_query).await.is_err() {
            tracing::error!("Database streaming query timed out");
            // A timed-out query is strong demand for an index (it currently
            // cannot be served); record it with the timeout budget as the cost
            // estimate so it can be prioritized for creation.
            if let Some(client) = &input.state.query_tracker_client {
                client.buffer_query(
                    input.program,
                    Some(input.config.clone()),
                    queries_timeout.as_micros() as u64,
                    true,
                );
            }
            let _ = tx.send(Err(RpcError::InternalError));
        }
    };

    // The row loop does not yield while rows keep arriving; on a blocking thread it cannot hold an async worker.
    let runtime = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || runtime.block_on(fetch));

    rx
}

/// Streams the cached bytes of a fed query in the batch size of the Postgres path.
fn fed_accounts_stream(
    accounts: FedAccounts,
    batch_size: Option<NonZeroUsize>,
) -> EncodedAccountBatchStream {
    let batch_size = batch_size.map_or(accounts.len().max(1), NonZeroUsize::get);
    let batches = (0..accounts.len()).step_by(batch_size).map(move |start| {
        let end = (start + batch_size).min(accounts.len());
        Ok(accounts[start..end]
            .iter()
            .map(|(pubkey, bytes)| MaybeJsonAccount::Cached {
                pubkey: *pubkey,
                bytes: bytes.clone(),
            })
            .collect())
    });
    Box::pin(futures::stream::iter(batches))
}

pub struct GpaEncodingInput {
    pub config: RpcProgramAccountsConfig,
    pub mint_resolver: MintResolver,
    pub metrics_data: GpaMetricsData,
    pub gpa_processor: GpaProcessor,
    pub rx: UnboundedReceiver<Result<Vec<PgRow>, RpcError>>,
}

/// Stream items are *batches* of encoded accounts (not individual accounts).
pub type EncodedAccountBatchStream =
    Pin<Box<dyn Stream<Item = Result<Vec<MaybeJsonAccount>, RpcError>> + Send>>;

/// Process the received batches of rows coming from `rx` (`gpa_db_query`) and streams
/// batches of encoded `MaybeJsonAccount`
pub fn gpa_encoding_stream(input: GpaEncodingInput) -> EncodedAccountBatchStream {
    let GpaEncodingInput {
        config,
        mint_resolver,
        metrics_data,
        gpa_processor,
        mut rx,
    } = input;

    let encoding = config
        .account_config
        .encoding
        .unwrap_or(UiAccountEncoding::Binary);
    let data_slice = config.account_config.data_slice;

    // ValueCmp filters are applied here as an in-memory post-filter over the streamed rows.
    // Captured once; the per-row pass is skipped entirely when no ValueCmp filters are present.
    // Note: a request with ValueCmp filters always uses the `Standard` (non-cached) processor
    let filters = config.filters.clone().unwrap_or_default();
    let apply_value_cmp = has_value_cmp(&filters);

    // Accounts encoding step
    let stream = try_stream! {
        let encode_span = tracing::info_span!(
            "gpa_encode",
            bytes = 0i32,
            accounts = 0i32,
            wall_time = tracing::field::Empty,
            encoding = encoding_to_string(&encoding)
        );
        let mut encoding_total_ms = Duration::from_millis(0);
        let mut accounts_count = 0;
        let mut response_bytes = 0u64;

        while let Some(batch_result) = rx.recv().await {
            let encode_iteration_start_time = Instant::now();
            let batch = batch_result?;

            // Apply the ValueCmp post-filter before encoding so non-matching
            // accounts are never encoded or counted.
            let batch = if apply_value_cmp {
                batch
                    .into_iter()
                    .filter(|row| account_matches_value_cmps(&filters, row.get::<&[u8], _>(6)))
                    .collect::<Vec<_>>()
            } else {
                batch
            };

            mint_resolver.resolve_mints(&batch).await?;

            let encode_span_clone = encode_span.clone();
            let gpa_processor = gpa_processor.clone();
            let mint_resolver = mint_resolver.clone();
            let (encoded_batch, local_bytes) = tokio::task::spawn_blocking(move || {
                let mut local_bytes = 0u64;
                let mut encoded = Vec::with_capacity(batch.len());
                for row in batch {
                    let additional_mint_data = mint_resolver.get_mint_data(&row);
                    let account = gpa_processor.process_row(
                        row,
                        encoding,
                        data_slice,
                        &mut local_bytes,
                        &encode_span_clone,
                        additional_mint_data,
                    )?;
                    if !mint_resolver.should_drop(&account) {
                        encoded.push(account);
                    }
                }
                Ok::<_, RpcError>((encoded, local_bytes))
            })
            .await
            .map_err(|e| {
                tracing::error!("spawn_blocking join error: {}", e);
                RpcError::InternalError
            })??;

            encoding_total_ms += encode_iteration_start_time.elapsed();
            accounts_count += encoded_batch.len();
            response_bytes += local_bytes;

            yield encoded_batch;
        }

        // Record encode metrics
        metrics_data.set_encode_metrics(encoding_total_ms.as_millis() as f64);
        encode_span.record("bytes", response_bytes as i32);
        encode_span.record("accounts", accounts_count);
        encode_span.record("wall_time", encoding_total_ms.as_millis() as i64);
    };

    Box::pin(stream)
}

pub fn encoding_to_string(encoding: &UiAccountEncoding) -> &'static str {
    match encoding {
        UiAccountEncoding::Binary => "binary",
        UiAccountEncoding::Base58 => "base58",
        UiAccountEncoding::Base64 => "base64",
        UiAccountEncoding::JsonParsed => "jsonParsed",
        UiAccountEncoding::Base64Zstd => "base64Zstd",
    }
}

pub fn process_row(
    row: PgRow,
    encoding: UiAccountEncoding,
    data_slice: Option<UiDataSliceConfig>,
    response_bytes: &mut u64,
    encode_span: &tracing::Span,
    additional_mint_data: Option<AccountAdditionalDataV3>,
) -> Result<KeyedRpcAccount, RpcError> {
    encode_span.in_scope(|| {
        let pubkey = Pubkey::new_from_array(row.get(0));
        let owner = Pubkey::new_from_array(row.get(1));
        let lamports = row.get::<i64, _>(2);
        let executable = row.get(4);
        let rent_epoch = row.get::<rust_decimal::Decimal, _>(5);
        let data: &[u8] = row.get(6);

        *response_bytes += data.len() as u64;

        let account = RowAccount {
            lamports: lamports as u64,
            data,
            owner,
            executable,
            rent_epoch: rent_epoch.to_u64().unwrap_or(0),
        };

        check_account_data_len_for_encoding(encoding, data_slice, data.len(), &pubkey)?;

        let maybe_encoded_account = encode_ui_account(
            &pubkey,
            &account,
            encoding,
            additional_mint_data,
            // Agave ignores dataSlice for token accounts in jsonParsed, also in the base64 fallback.
            data_slice.filter(|_| {
                !(encoding == UiAccountEncoding::JsonParsed && is_token_program(&owner))
            }),
        );

        Ok(KeyedRpcAccount {
            pubkey,
            account: RpcKeyedAccount {
                pubkey: pubkey.to_string(),
                account: maybe_encoded_account,
            },
        })
    })
}
