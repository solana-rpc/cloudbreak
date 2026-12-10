// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

use cloudbreak_core::modules::largest_accounts::LargestAccounts;
use cloudbreak_core::modules::mint_cache::MintCache;
use cloudbreak_core::modules::processed::ProcessedAccounts;
use cloudbreak_core::modules::token_accounts::TokenAccounts;
use cloudbreak_core::modules::token_largest_accounts::TokenLargestAccounts;
use cloudbreak_core::utils::secret::connect_database;
use cloudbreak_core::{ApiConfig, EnvironmentInfo, TryLoadConfig};
use futures::future;
use sea_orm::ConnectOptions;
use std::sync::Arc;
use std::time::Duration;

use crate::{
    http::{CloudbreakRpcState, HeaderKeys},
    metrics::setup_metrics,
    modules::{
        big_mint_scans::BigMintScans,
        cache::{GpaProcessor, feed::GpaFeed},
        supply_cache, vote_accounts_cache,
    },
    query_tracker_client::QueryTrackerClient,
};
use std::sync::RwLock;
use tracing::info;

pub mod db_query;
pub mod error;
mod grpc_feed;
mod http;
pub mod methods;
pub mod metrics;
mod modules;
pub mod query_tracker_client;
mod slot_syncronizer;
mod utils;

pub async fn run(config: &str) -> cloudbreak_core::Result<()> {
    let config = ApiConfig::try_load(config)?;
    if let Some(processed) = &config.processed_accounts {
        processed.check_required_modules(&config)?;
    }
    if let Some(mint_cache) = &config.mint_cache {
        mint_cache.check_required_api_modules(&config)?;
    }
    if let Some(gpa_cache) = &config.gpa_cache {
        gpa_cache.check_required_api_modules(&config)?;
    }

    if config.processed_accounts_enabled()
        || config.mint_cache_enabled()
        || config.gpa_cache_feed_enabled()
    {
        rustls::crypto::aws_lc_rs::default_provider()
            .install_default()
            .expect("Failed to install rustls crypto provider");
    }

    setup_metrics(&config)?;

    let mut database_connect_options = ConnectOptions::from(config.database.clone());
    let index_timeout = config.database.api_queries_timeout * 1000;
    database_connect_options.map_sqlx_postgres_opts(move |pg_opts| {
        pg_opts.options([("statement_timeout", index_timeout.to_string())])
    });

    let database = connect_database(database_connect_options)
        .await
        .map_err(|err| {
            anyhow::anyhow!("failed to create index listener database connection: {err}")
        })?;
    methods::version::load(&database).await;

    let query_tracker_client: Option<QueryTrackerClient> = match &config.query_tracker_client {
        Some(qt_config) => {
            info!(
                "Connecting to remote Query Tracker service at {}",
                &qt_config.endpoint
            );
            Some(QueryTrackerClient::new(
                &qt_config.endpoint,
                qt_config.timeout,
                qt_config.flush_interval,
                qt_config.max_buffered_identities,
                qt_config.max_batch_size,
            ))
        }
        None => {
            info!(
                "Query tracker client disabled (no [query-tracker-client] config section); query patterns will not be tracked."
            );
            None
        }
    };

    let header_keys = HeaderKeys {
        subscription_id: config.metrics.subscription_id_key.clone(),
        request_id: config.metrics.request_id_key.clone(),
        client_ip: config.metrics.client_ip_key.clone(),
    };

    let mint_cache = MintCache::from_api_config(config.mint_cache.as_ref());
    // Setup optional module cache
    let gpa_processor = GpaProcessor::new(config.gpa_cache.clone());
    let gpa_feed = GpaFeed::new(&gpa_processor);
    let (anchor_tx, anchor_rx) = tokio::sync::watch::channel(None);
    let (mut slot_syncronizer_handle, slot_syncronizer_data) =
        match slot_syncronizer::start_slot_syncronizer(
            &config,
            anchor_tx,
            mint_cache.clone(),
            gpa_feed.clone(),
        ) {
            Some((handle, data)) => (future::Either::Left(handle), Some(data)),
            None => (future::Either::Right(future::pending()), None),
        };

    let queries_timeout = Duration::from_secs(config.database.api_queries_timeout);

    let indexer_filter = Arc::new(
        EnvironmentInfo::load_filters(&database)
            .await
            .expect("Failed to load indexer filter"),
    );
    let batch_handling_max_concurrency = config.server.batch_handling_max_concurrency;
    let gpa_stream_batch_size = config.server.gpa_stream_batch_size;
    let request_timeout = config.server.request_timeout;
    let max_multiple_accounts = config.server.max_multiple_accounts;

    let simulation_supported = indexer_filter.supports_simulation();
    info!("simulateTransaction: supported: {}", simulation_supported);

    // Both need the programs their index covers, which only the indexer's filter shows.
    if let Some(largest_accounts) = &config.largest_accounts {
        largest_accounts.check_required_api_modules(&config, &indexer_filter)?;
    }
    if let Some(token_largest_accounts) = &config.token_largest_accounts {
        token_largest_accounts.check_required_api_modules(&indexer_filter)?;
    }
    if let Some(token_accounts) = &config.token_accounts {
        token_accounts.check_required_api_modules(&indexer_filter)?;
    }
    let largest_accounts = LargestAccounts::from_api_config(config.largest_accounts.as_ref());
    let token_largest_accounts =
        TokenLargestAccounts::from_api_config(config.token_largest_accounts.as_ref());
    info!(
        "getLargestAccounts: enabled: {}",
        largest_accounts.is_enabled()
    );
    info!(
        "getTokenLargestAccounts: enabled: {}",
        token_largest_accounts.is_enabled()
    );
    let token_accounts = TokenAccounts::from_api_config(config.token_accounts.as_ref());
    info!(
        "getTokenAccounts: enabled: {}",
        token_accounts.api().is_enabled()
    );

    // Needs the section on and the Vote and Stake accounts in the index.
    let vote_accounts_supported =
        config.vote_accounts_enabled() && indexer_filter.supports_vote_accounts();
    let stakes_cache: vote_accounts_cache::SharedStakesSnapshot = Arc::new(RwLock::new(Arc::new(
        vote_accounts_cache::StakesSnapshot::empty(),
    )));
    if vote_accounts_supported {
        match vote_accounts_cache::load_latest_stakes(&database).await {
            Ok(Some(snapshot)) => {
                info!(
                    "Loaded initial stakes snapshot: epoch {} ({} voters)",
                    snapshot.epoch,
                    snapshot.voters.len()
                );
                *stakes_cache.write().unwrap() = Arc::new(snapshot);
            }
            Ok(None) => {
                tracing::warn!(
                    "epoch_stakes table is empty at startup; getVoteAccounts will fail until \
                     the indexer processes a snapshot"
                );
            }
            Err(e) => {
                tracing::error!("Failed to load initial stakes snapshot: {:?}", e);
            }
        }
        vote_accounts_cache::spawn_poll_task(database.clone(), stakes_cache.clone());
        info!("getVoteAccounts: supported=true (Vote+Stake programs are indexed)");
    } else if config.vote_accounts_enabled() {
        tracing::warn!(
            "getVoteAccounts: supported=false ([vote-accounts] is on, but the Vote and/or \
             Stake programs are not in the indexer's filter set)"
        );
    } else {
        info!("getVoteAccounts: supported=false ([vote-accounts] is off)");
    }

    let supply_enabled = config.supply_enabled();
    let supply_cache: supply_cache::SharedSupplySnapshot = Arc::default();
    if supply_enabled {
        match supply_cache::load_latest_supply(&database).await {
            Ok(Some(snapshot)) => {
                info!(
                    "Loaded initial supply snapshot ({} rows)",
                    snapshot.rows.len()
                );
                *supply_cache.write().unwrap() = Arc::new(snapshot);
            }
            Ok(None) => {
                tracing::warn!(
                    "supply table is empty at startup; getSupply will fail until the \
                     indexer processes a snapshot"
                );
            }
            Err(e) => {
                tracing::error!("Failed to load initial supply snapshot: {:?}", e);
            }
        }
        supply_cache::spawn_poll_task(database.clone(), supply_cache.clone());
        info!("getSupply: enabled");
    } else {
        info!("getSupply: disabled (supply-enabled is false)");
    }

    let processed =
        ProcessedAccounts::from_config(config.processed_accounts.as_ref(), indexer_filter.clone());
    let mut grpc_feed_handle = match grpc_feed::spawn(
        config.grpc.as_ref(),
        &processed,
        &mint_cache,
        &gpa_feed,
        anchor_rx,
    ) {
        Some(handle) => future::Either::Left(handle),
        None => future::Either::Right(future::pending()),
    };
    info!("processed accounts: enabled: {}", processed.is_enabled());
    mint_cache.api().spawn_loader(database.clone());
    info!("mint cache: enabled: {}", mint_cache.is_enabled());
    info!("gpa cache grpc feed: enabled: {}", gpa_feed.is_enabled());
    let big_mint_scans = BigMintScans::from_config(config.big_mint_scans.as_ref());
    info!("big mint scans: enabled: {}", big_mint_scans.is_enabled());

    let state = CloudbreakRpcState::new(
        database,
        queries_timeout,
        slot_syncronizer_data,
        query_tracker_client,
        indexer_filter,
        batch_handling_max_concurrency,
        gpa_stream_batch_size,
        request_timeout,
        config.processed_commitment,
        config.unhealthy_response,
        gpa_processor,
        config.genesis_hash.clone(),
        vote_accounts_supported,
        stakes_cache,
        max_multiple_accounts,
        simulation_supported,
        supply_enabled,
        supply_cache,
        largest_accounts,
        token_largest_accounts,
        token_accounts,
        processed,
        mint_cache,
        big_mint_scans,
    );

    info!("Server is starting...");

    let server = http::server::HttpServer::new(state, header_keys);

    tokio::select! {
        result = server.run(config.server_addr()) => { match result {
            Ok(_) => {
                info!("Server has been stopped OK.");
            }
            Err(e) => {
                tracing::error!("Error running server: {:?}", e);
            }
        } }
        _ = tokio::signal::ctrl_c() => {
            info!("Shutdown signal received. Stopping server...");
        }
        result = &mut slot_syncronizer_handle => {
            tracing::error!("Slot synchronizer stopped unexpectedly: {:?}", result);
            panic!("Slot syncronizer stopped unexpectedly: {result:?}");
        }
        result = &mut grpc_feed_handle => {
            tracing::error!("gRPC feed stopped unexpectedly: {:?}", result);
            panic!("gRPC feed stopped unexpectedly: {result:?}");
        }
    }

    Ok(())
}
