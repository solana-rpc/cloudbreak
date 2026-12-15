// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

use cloudbreak_core::utils::secret::connect_database;
use cloudbreak_core::{
    EnvironmentInfo, IndexConfig, Result as CloudbreakResult, TryLoadConfig,
    modules::{
        account_owner_map::AccountOwnerMap,
        grpc::subscribe_grpc_with_reconnection,
        largest_accounts::LargestAccounts,
        mint_cache::MintCache,
        non_circulating::NonCirculatingTracker,
        supply::{self, SupplyTracker},
        token_largest_accounts::TokenLargestAccounts,
        warm_restart::WarmRestart,
    },
};
use sea_orm::{ConnectOptions, DatabaseConnection};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::mpsc::Receiver;
use yellowstone_grpc_proto::{
    geyser::{CommitmentLevel, SlotStatus, SubscribeUpdate, subscribe_update::UpdateOneof},
    prelude::UnixTimestamp,
};

use crate::modules::health::ServiceHealth;
use crate::modules::snapshot::SnapshotProcessingState;
use crate::modules::{
    finalize_slot::{SlotFinalizer, UpdatedAccountsDuringStartup},
    self_healing::SelfHealingState,
};
use crate::modules::{
    hash_checker::{self, HashCheckerState},
    panic_handler,
    warm_restart::{WarmStart, exit_cold},
};
use crate::{metrics, modules, operational_endpoints};

/// How often the main loop checks for a stop while it waits.
const STOP_POLL: Duration = Duration::from_millis(100);

#[derive(Clone)]
pub struct IndexerState {
    /// Used to track the size of the GRPCbuffer channel and record the metrics
    pub buffer_channel_rx_len: Arc<Mutex<usize>>,
    /// Used to track the snapshot processing state and only process the snapshot once, and mark the service as healthy once finished
    pub snapshot_processing_state: Arc<Mutex<SnapshotProcessingState>>,
    /// Used to track the self healing state and check for slot gaps
    pub self_healing_state: SelfHealingState,
    /// Owns the confirmed-block map and the ordered finalization queue, and runs the sequential
    /// finalization worker. Pausing it (during a gap fill) provides bounded back-pressure.
    pub slot_finalizer: SlotFinalizer,
    /// Contains the accounts that were updated during startup for later cleanup.
    /// The goal is to only cleanup `snapshot_accounts` table once the snapshot is processed and db indexes are created.
    pub updated_accounts_during_startup: UpdatedAccountsDuringStartup,
    /// Used to track the size of the finalize slot buffer and record the metrics (this is used in snapshot
    /// for the cluster operation, to avoid overloading the DB)
    pub finalize_slot_buffer_size: Arc<Mutex<usize>>,
    /// Used to track the accounts owner
    pub accounts_owner_map: AccountOwnerMap,
    pub non_circulating: NonCirculatingTracker,
    pub supply_tracker: SupplyTracker,
    /// Keeps the `mints` table for the API mint cache. No-op without `[mint-cache]`.
    pub mint_cache: MintCache,
    /// Creates the getTokenLargestAccounts indexes. No-op without `[token-largest-accounts]`.
    pub token_largest_accounts: TokenLargestAccounts,
    /// Creates the getLargestAccounts indexes. No-op without `[largest-accounts]`.
    pub largest_accounts: LargestAccounts,
    /// Keeps the resume point of a warm restart. No-op without `[warm-restart]`.
    pub warm_restart: WarmRestart,
}

pub async fn run(config: &str) -> CloudbreakResult<()> {
    panic_handler::start();

    let config = IndexConfig::try_load(config)?;

    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .expect("Failed to install rustls crypto provider");

    operational_endpoints::serve(&config)?;

    let mut connect_options = ConnectOptions::from(config.database.clone());
    let server_side_timeout = config.database.server_side_timeout.to_string();
    connect_options.map_sqlx_postgres_opts(move |pg_opts| {
        pg_opts.options([("statement_timeout", &server_side_timeout)])
    });

    let db = connect_database(connect_options)
        .await
        .expect("Failed to connect to database");

    // Service health is tracked as a set of reasons (Startup is set until the startup snapshot is
    // processed; GapFill is set while a gap fill is in progress).
    let health = ServiceHealth::new(db.clone());
    health
        .publish_initial_state()
        .await
        .expect("Failed to mark the service unhealthy at startup");

    if let Some(warm_restart) = &config.warm_restart {
        warm_restart.check_required_indexer_modules(&config)?;
    }
    let warm_restart = WarmRestart::from_config(&db, &config);
    // Rewinds a kept database for a warm start, or exits for a cold rebuild.
    let warm_start = WarmStart::choose(&db, &config, &warm_restart).await?;

    EnvironmentInfo::upsert_filters(&db, &config.programs)
        .await
        .expect("Failed to upsert indexer filter");

    // Buffer layer that allows to keep track of falling behind occurrences (and help recovering from them)
    let (buffer_channel_tx, buffer_channel_rx) =
        tokio::sync::mpsc::channel(config.grpc.sources_channel_size);

    // A warm start continues from a finished snapshot load.
    let snapshot_processing_state = Arc::new(Mutex::new(match warm_start {
        Some(_) => SnapshotProcessingState::FinishedAndCleanedUp,
        None => SnapshotProcessingState::NotStarted,
    }));
    let finalize_slot_buffer_size = Arc::new(Mutex::new(0));

    let query_timeout = Duration::from_secs(config.database.save_block_queries_timeout);
    let accounts_owner_map = if config.accounts_owner_map_enabled {
        AccountOwnerMap::new(db.clone(), query_timeout)
    } else {
        AccountOwnerMap::default()
    };

    // The non-circulating tracker keeps the stake map and the membership set
    // behind the getLargestAccounts class filter and the getSupply figures.
    let non_circulating = NonCirculatingTracker::from_config(&db, &config).await;

    // The supply tracker keeps the running total-supply figure for getSupply. It
    // reads the previous balance from the stake map and a bounded hot-accounts
    // cache, so it needs a full index, the owner map off, owner partitioning off,
    // and the snapshot anchor. `from_config` validates all of it.
    let supply_tracker =
        supply::persist::from_config(&db, &config, non_circulating.clone(), warm_start.is_some())
            .await;

    // Fills `mints` after the snapshot load, then writes only real mint changes per block.
    if let Some(mint_cache) = &config.mint_cache {
        mint_cache.check_required_indexer_modules(&config)?;
    }
    // The epoch-stakes recomputer for getVoteAccounts reads every Vote and Stake account.
    if let Some(vote_accounts) = &config.vote_accounts {
        vote_accounts.check_required_indexer_modules(&config)?;
    }
    // getTokenLargestAccounts and getLargestAccounts read their own indexes. On a fresh database
    // `accounts` is still empty here; the snapshot load indexes `snapshot_accounts`.
    if let Some(token_largest_accounts) = &config.token_largest_accounts {
        token_largest_accounts.check_required_indexer_modules(&config)?;
    }
    if let Some(largest_accounts) = &config.largest_accounts {
        largest_accounts.check_required_indexer_modules(&config)?;
    }
    let token_largest_accounts =
        TokenLargestAccounts::from_indexer_config(config.token_largest_accounts.as_ref());
    let largest_accounts = LargestAccounts::from_indexer_config(config.largest_accounts.as_ref());
    token_largest_accounts
        .indexer()
        .create_index(&db, "accounts")
        .await?;
    largest_accounts
        .indexer()
        .create_index(&db, "accounts")
        .await?;
    non_circulating.create_stake_index(&db, "accounts").await?;
    let mint_cache = MintCache::from_indexer_config(config.mint_cache.as_ref());

    let updated_accounts_during_startup =
        UpdatedAccountsDuringStartup::new(snapshot_processing_state.clone(), health.clone());

    let (prune_slot_tx, _) = tokio::sync::watch::channel(0u64);

    // The cache sweeper wakes on each finalize-slot change and evicts stale
    // unpinned entries off the block path. No-op when supply is disabled.
    supply::maintain::spawn_supply_cache_sweeper(
        db.clone(),
        supply_tracker.clone(),
        prune_slot_tx.subscribe(),
    );

    // The finalize worker hands each slot's cleanup keys here and returns.
    let cleanup = modules::cleanup::CleanupHandle::new(
        config.cleanup_interval_slots,
        config.cleanup_delay_slots,
    );
    modules::cleanup::spawn_cleanup_drainer(
        cleanup.clone(),
        Arc::new(db.clone()),
        updated_accounts_during_startup.clone(),
        warm_restart.clone(),
        Duration::from_secs(config.database.finalize_slot_queries_timeout),
        config.cleanup_batch_size,
    );

    let slot_finalizer = SlotFinalizer::spawn(
        db.clone(),
        config.clone(),
        updated_accounts_during_startup.clone(),
        health.clone(),
        prune_slot_tx,
        cleanup.clone(),
    );

    let indexer_state = IndexerState {
        buffer_channel_rx_len: Arc::new(Mutex::new(buffer_channel_rx.len())),
        snapshot_processing_state: snapshot_processing_state.clone(),
        self_healing_state: SelfHealingState::new(
            &config,
            slot_finalizer.clone(),
            supply_tracker.clone(),
        ),
        slot_finalizer,
        updated_accounts_during_startup,
        finalize_slot_buffer_size: finalize_slot_buffer_size.clone(),
        accounts_owner_map,
        non_circulating,
        supply_tracker,
        mint_cache,
        token_largest_accounts,
        largest_accounts,
        warm_restart: warm_restart.clone(),
    };

    // Set by the hash-checker or a stop signal to end the gRPC task and the main loop.
    let grpc_cancel = Arc::new(AtomicBool::new(false));
    modules::shutdown::spawn_signal_listener(grpc_cancel.clone())?;

    let hash_checker_state = match (&config.hash_checker, &config.snapshot) {
        (Some(hc_cfg), Some(snap_cfg)) => Some(HashCheckerState::new(
            hc_cfg.clone(),
            snap_cfg.clone(),
            grpc_cancel.clone(),
        )),
        (Some(_), None) => {
            panic!("hash-checker config requires the snapshot section for sidecar endpoint")
        }
        _ => None,
    };

    if let Some(hc) = &hash_checker_state {
        hc.spawn_orchestrator();
    }

    let resume_from = match warm_start {
        Some(warm_start) => warm_start.start(&db, &config, &indexer_state).await,
        None => None,
    };

    let grpc_handle = subscribe_grpc_with_reconnection(
        config.grpc.clone(),
        CommitmentLevel::Confirmed,
        buffer_channel_tx,
        indexer_state.buffer_channel_rx_len.clone(),
        indexer_state.self_healing_state.last_slot_received.clone(),
        grpc_cancel.clone(),
        Some(db.clone()),
        resume_from,
    );

    let self_healing_fill_gaps_handle = indexer_state
        .self_healing_state
        .clone()
        .fill_gaps(db.clone(), config.clone(), indexer_state.clone())
        .await;

    let _epoch_stakes_handle =
        modules::epoch_stakes::spawn_epoch_stakes_recomputer(db.clone(), config.clone());

    operational_endpoints::self_healing::SELF_HEALING
        .set(indexer_state.self_healing_state.clone())
        .ok()
        .expect("Failed to set self-healing state for debug endpoint");
    operational_endpoints::finalizer::FINALIZER
        .set(indexer_state.slot_finalizer.clone())
        .ok()
        .expect("Failed to set finalizer for debug endpoint");
    operational_endpoints::supply::SUPPLY
        .set(indexer_state.supply_tracker.clone())
        .ok()
        .expect("Failed to set supply tracker for debug endpoint");
    operational_endpoints::mint_cache::MINT_CACHE
        .set(indexer_state.mint_cache.clone())
        .ok()
        .expect("Failed to set mint cache for debug endpoint");
    operational_endpoints::non_circulating::NON_CIRCULATING
        .set(indexer_state.non_circulating.clone())
        .ok()
        .expect("Failed to set non-circulating tracker for debug endpoint");

    tokio::select! {
        _ = main_loop(
            buffer_channel_rx,
            indexer_state.clone(),
            db.clone(),
            config.clone(),
            hash_checker_state.clone(),
            grpc_cancel.clone(),
        ) => {
            tracing::warn!("Main loop finished");

            if let Some(hc) = hash_checker_state {
                match hash_checker::finalize_and_compare(
                    hc,
                    db,
                    config,
                    indexer_state,
                ).await {
                    Ok(true) => std::process::exit(0),
                    Ok(false) => std::process::exit(1),
                    Err(e) => {
                        tracing::error!("hash-checker finalize failed: {:?}", e);
                        std::process::exit(1);
                    }
                }
            }

            modules::shutdown::stop(
                &cleanup,
                &indexer_state.mint_cache,
                &db,
                config.database.save_block_queries_timeout,
            )
            .await;
            std::process::exit(0);
        }
        result = async {
            let result = grpc_handle.await;
            // On a stop the main loop arm ends the process.
            if grpc_cancel.load(Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }
            result
        } => {
            match result {
                Ok(_) => tracing::warn!("GRPC handle finished"),
                Err(e) => tracing::error!("GRPC handle panicked: {:?}", e.into_panic()),
            }
        }
        result = self_healing_fill_gaps_handle => {
            if warm_restart.is_warm_starting() {
                exit_cold(&warm_restart, format!("the gap repair failed: {result:?}")).await;
            }
            result??;
        }
    }

    Ok(())
}

async fn main_loop(
    mut buffer_channel_rx: Receiver<SubscribeUpdate>,
    indexer_state: IndexerState,
    db: DatabaseConnection,
    config: IndexConfig,
    hash_checker_state: Option<HashCheckerState>,
    cancel: Arc<AtomicBool>,
) {
    loop {
        let update = tokio::select! {
            update = buffer_channel_rx.recv() => update,
            _ = stop_requested(&cancel) => None,
        };
        let Some(update) = update else {
            return;
        };
        if cancel.load(Ordering::SeqCst) {
            return;
        }
        {
            let current_buffer_channel_rx_len = buffer_channel_rx.len();
            *indexer_state
                .buffer_channel_rx_len
                .lock()
                .expect("Failed to lock buffer_channel_rx_len") = current_buffer_channel_rx_len;

            metrics::record_grpc_buffer_channel_size(current_buffer_channel_rx_len);
        }

        if let Some(hc) = &hash_checker_state {
            hash_checker::note_update(hc, &update);
            if hc.is_buffering() {
                hc.push(update);
                if hc.should_break() {
                    return;
                }
                continue;
            }
        }

        // A finalized slot can wait on a paused finalizer; a stop never drops a block write.
        if matches!(update.update_oneof, Some(UpdateOneof::Block(_))) {
            process_update(update, &indexer_state, &db, &config).await;
        } else {
            tokio::select! {
                _ = process_update(update, &indexer_state, &db, &config) => {}
                _ = stop_requested(&cancel) => return,
            }
        }

        if let Some(hc) = &hash_checker_state
            && hc.should_break()
        {
            return;
        }
    }
}

/// Resolves once a stop is requested.
async fn stop_requested(cancel: &AtomicBool) {
    while !cancel.load(Ordering::SeqCst) {
        tokio::time::sleep(STOP_POLL).await;
    }
}

pub async fn process_update(
    update: SubscribeUpdate,
    indexer_state: &IndexerState,
    db: &DatabaseConnection,
    config: &IndexConfig,
) {
    match update.update_oneof {
        Some(UpdateOneof::Block(block)) => {
            // Confirm slot continuity from the block chain (parent_slot/parent_blockhash). On a
            // confirmed gap this pauses finalization and queues the range for repair.
            let slot = block.slot;
            let Some(late_gap_slot) = indexer_state
                .self_healing_state
                .check_slot_gap(
                    block.slot,
                    &block.blockhash,
                    block.parent_slot,
                    &block.parent_blockhash,
                )
                .await
            else {
                return;
            };

            let saved =
                modules::save_block::save_block(block, db, config.clone(), indexer_state.clone())
                    .await;
            if saved {
                indexer_state.warm_restart.observe_confirmed(slot);
            }

            if late_gap_slot {
                indexer_state
                    .self_healing_state
                    .resume_after_late_block(slot, saved)
                    .await;
            }
        }
        Some(UpdateOneof::Slot(slot_update)) => {
            let slot = slot_update.slot;
            let Ok(commitment) = SlotStatus::try_from(slot_update.status) else {
                tracing::error!(
                    "Unknown slot status {} for slot {}",
                    slot_update.status,
                    slot
                );
                return;
            };

            match commitment {
                SlotStatus::SlotProcessed | SlotStatus::SlotConfirmed => (),
                // Enqueue the finalized slot. This blocks while the finalization queue is full,
                // which provides bounded back-pressure (and pauses while a gap fill is in progress).
                SlotStatus::SlotFinalized => {
                    indexer_state.slot_finalizer.note_finalized(slot).await;
                }
                _ => tracing::error!("Unexpected slot status: {:?}", commitment),
            }
        }
        _ => {}
    }
}

/// Tracks the accounts that were received in the block/slot for later cleanup
#[derive(Default, Debug)]
pub struct AccountsReceivedPerBlock {
    pub block_time: Option<UnixTimestamp>,
    pub accounts: Vec<Vec<u8>>,
    /// Owner of each entry in `accounts` (same order). Empty when the owner map is disabled,
    /// which makes the finalize cleanup fall back to the no-owner SQL.
    pub accounts_owners: Vec<Vec<u8>>,
    pub closed_accounts: Vec<Vec<u8>>,
    /// (pubkey, owner) pairs that owner-route the closed-account cleanup, captured at save time
    /// from the owner map. Includes the old-owner pairs for in-slot owner changes.
    pub closed_cleanup_pubkeys: Vec<Vec<u8>>,
    pub closed_cleanup_owners: Vec<Vec<u8>>,
}
