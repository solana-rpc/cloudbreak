// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! Yellowstone gRPC subscription to blocks with accounts, with reconnection. The indexer
//! (confirmed) and the API (processed) each consume the updates from their own channel.

use std::{
    collections::HashMap,
    ops::Add,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use futures::StreamExt;
use sea_orm::DatabaseConnection;
use tokio::{
    sync::{mpsc::Sender, watch},
    task::JoinHandle,
    time::{Instant, timeout},
};
use yellowstone_grpc_client::{ClientTlsConfig, GeyserGrpcClient};
use yellowstone_grpc_proto::{
    geyser::{
        CommitmentLevel, SubscribeRequest, SubscribeRequestFilterBlocks,
        SubscribeRequestFilterSlots, SubscribeUpdate, subscribe_update::UpdateOneof,
    },
    tonic::codec::CompressionEncoding,
};

use crate::config::{EnvironmentInfo, GrpcConfig};
use crate::metrics;

async fn store_grpc_version(version_json: &str, db: &DatabaseConnection) {
    let grpc_version = serde_json::from_str::<serde_json::Value>(version_json)
        .ok()
        .and_then(|v| {
            v.get("version")
                .and_then(|inner| inner.get("version").and_then(|s| s.as_str()))
                .or_else(|| v.get("version").and_then(|s| s.as_str()))
                .map(str::to_string)
        });

    match grpc_version {
        Some(grpc_version) => {
            if let Err(e) = EnvironmentInfo::upsert_grpc_version(db, &grpc_version).await {
                tracing::error!("Failed to upsert grpc version: {:?}", e);
            }
        }
        None => tracing::error!(
            "Failed to parse grpc version from response: {}",
            version_json
        ),
    }
}

/// Creates a persistent Yellowstone GRPC connection with automatic reconnection.
/// Spawns a background task to handle the stream and forwards updates to the buffer channel.
/// Automatically reconnects on stream timeouts , stream `None` or errors (only after exceeding
///  the `max_grpc_errors` count). With `db` set, it stores the server version on each connect.
///
/// Reconnection is governed by a single give-up window: `reconnect_failed_since` records when we
/// started failing and is cleared by any run that does not error before its first block.
/// Connect/subscribe failures, and streams that error before delivering any block (e.g. the
/// server returns "failed to get replay response" for a `from_slot` it no longer has), all keep
/// the window open: the loop backs off by `grpc.reconnect_backoff` between attempts, drops
/// `from_slot` after `reconnect_from_slot_retain` (resubscribing from the live tip), and panics
/// once the failing window exceeds `grpc.reconnect_give_up`. Keeping the window open on an error
/// before the first block stops a subscribe-then-immediately-error stream from hot-looping. Any
/// other run (blocks then an error, an inactivity timeout, or stream `None`) reconnects at once.
///
/// A new value on `replay` ends the current run and resubscribes with that value as `from_slot`.
pub fn subscribe_grpc_with_reconnection(
    grpc: GrpcConfig,
    commitment: CommitmentLevel,
    buffer_channel_tx: Sender<SubscribeUpdate>,
    cancel: Arc<AtomicBool>,
    db: Option<DatabaseConnection>,
    replay: Option<watch::Receiver<u64>>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let _guard = metrics::TokioTaskCounterGuard::new("grpc");
        let mut log_first_message = true;
        let mut reconnect_failed_since: Option<Instant> = None;
        // (slot, parent_slot) of the highest block pushed into the channel, across runs.
        let highest_pushed = Arc::new(Mutex::new((0u64, 0u64)));

        let give_up = grpc.reconnect_give_up;
        let backoff = grpc.reconnect_backoff;
        let from_slot_retain = grpc.reconnect_from_slot_retain;
        let mut replay = replay.unwrap_or_else(|| watch::channel(0).1);

        loop {
            if cancel.load(Ordering::SeqCst) {
                tracing::info!("GRPC subscription cancelled");
                return;
            }

            // `reconnect_failed_since` is `Some` from the first failed attempt until a run ends
            // without a stream error before its first block.
            if let Some(started) = reconnect_failed_since {
                if started.elapsed() >= give_up {
                    tracing::error!(
                        "Failed to (re)connect to Yellowstone GRPC after {:?}",
                        started.elapsed()
                    );
                    panic!(
                        "Failed to (re)connect to Yellowstone GRPC after {:?}",
                        started.elapsed()
                    );
                }
                tokio::time::sleep(backoff).await;
            }

            let grpc_timeout = Duration::from_secs(grpc.timeout);

            let mut client = match GeyserGrpcClient::build_from_shared(grpc.endpoint.clone())
                .expect("Failed to build GeyserGrpcClient")
                .x_token(Some(grpc.x_token.clone().unwrap_or_default().into_inner()))
                .expect("Failed to set x-token")
                .max_decoding_message_size(usize::MAX)
                .accept_compressed(CompressionEncoding::Zstd)
                .connect_timeout(grpc_timeout)
                .timeout(grpc_timeout)
                .tls_config(ClientTlsConfig::new().with_native_roots())
                .expect("Failed to set tls config")
                .tcp_keepalive(Some(Duration::from_secs(10)))
                .http2_keep_alive_interval(Duration::from_secs(10))
                .keep_alive_timeout(Duration::from_secs(10))
                .connect()
                .await
            {
                Ok(mut c) => {
                    if let Some(db) = &db {
                        match c.get_version().await {
                            Ok(response) => store_grpc_version(&response.version, db).await,
                            Err(e) => tracing::error!("Failed to get grpc version: {:?}", e),
                        }
                    }
                    c
                }
                Err(e) => {
                    reconnect_failed_since.get_or_insert_with(Instant::now);
                    tracing::error!("Failed to connect to Yellowstone GRPC: {:?}", e);
                    metrics::increment_grpc_errors();
                    continue;
                }
            };

            // Resume from the parent of the highest pushed block: queued blocks are not asked for
            // again, and a parent that arrives after its child is not lost. Dropped after the retain.
            let keep_from_slot =
                reconnect_failed_since.is_none_or(|started| started.elapsed() < from_slot_retain);
            let replay_from = replay
                .has_changed()
                .unwrap_or(false)
                .then(|| *replay.borrow_and_update());
            let from_slot = if let Some(slot) = replay_from {
                Some(slot)
            } else if keep_from_slot {
                let (slot, parent_slot) = *highest_pushed
                    .lock()
                    .expect("Failed to lock highest_pushed");
                (slot != 0).then_some(parent_slot)
            } else {
                None
            };

            let blocks_subscribe_request: SubscribeRequest = SubscribeRequest {
                accounts: HashMap::new(),
                slots: HashMap::from([(
                    "accounts_slots".to_string(),
                    SubscribeRequestFilterSlots {
                        filter_by_commitment: Some(false),
                        interslot_updates: Some(false),
                    },
                )]),
                transactions: HashMap::new(),
                transactions_status: HashMap::new(),
                blocks: HashMap::from([(
                    "accounts_blocks".to_string(),
                    SubscribeRequestFilterBlocks {
                        account_include: vec![],
                        include_transactions: Some(false),
                        include_accounts: Some(true),
                        include_entries: Some(false),
                        cuckoo_account_include: None,
                    },
                )]),
                blocks_meta: HashMap::new(),
                entry: HashMap::new(),
                block_footer: HashMap::new(),
                commitment: Some(commitment as i32),
                accounts_data_slice: Vec::new(),
                ping: None,
                from_slot,
            };

            let (_sub_tx, stream) = match client
                .subscribe_with_request(Some(blocks_subscribe_request))
                .await
            {
                Ok(subscription) => {
                    if let Some(slot) = from_slot {
                        tracing::info!(
                            "Reconnected to Yellowstone GRPC replaying from slot {}",
                            slot
                        );
                    }
                    subscription
                }
                Err(e) => {
                    reconnect_failed_since.get_or_insert_with(Instant::now);
                    tracing::error!(
                        "Failed to subscribe to Yellowstone GRPC (from_slot {:?}): {:?}",
                        from_slot,
                        e
                    );
                    metrics::increment_grpc_errors();
                    continue;
                }
            };

            let mut grpc_current_errors = 0;

            let buffer_channel_tx_clone = buffer_channel_tx.clone();
            let highest_pushed = highest_pushed.clone();
            let cancel_clone = cancel.clone();
            let max_grpc_errors = grpc.max_grpc_errors;
            let mut replay = replay.clone();

            let handle = tokio::spawn(async move {
                let _guard = metrics::TokioTaskCounterGuard::new("grpc");

                let mut stream = std::pin::pin!(stream);

                let mut last_block_received_at = Instant::now();

                // Health signals for the outer give-up window: a run only clears the
                // window if it delivered a block; a stream that *errored* before any
                // block is a failed attempt (engages backoff). A no-block inactivity
                // timeout / stream `None` is neither (reconnects immediately, as-is).
                let mut received_block = false;
                let mut stream_errored = false;

                let mut buffer_channel_size =
                    buffer_channel_tx_clone.max_capacity() - buffer_channel_tx_clone.capacity();

                // Add a timeout in case we stop receiving updates for 30 more seconds than the grpc timeout
                // If we reach it, we break the loop and try to reconnect
                loop {
                    let next = tokio::select! {
                        // A closed sender never asks for a replay.
                        Ok(()) = replay.changed() => {
                            tracing::warn!("GRPC replay requested from slot {}", *replay.borrow());
                            break;
                        }
                        next = timeout(grpc_timeout.add(Duration::from_secs(30)), stream.next()) => next,
                    };
                    let Some(update) = next.unwrap_or_else(|elapsed| {
                        tracing::error!(
                            "GRPC timeout: {:?} - grpc_errors_count: {}",
                            elapsed,
                            grpc_current_errors,
                        );
                        metrics::increment_grpc_timeout_errors();

                        // If the timeout is reached, we return None to break the loop
                        None
                    }) else {
                        break;
                    };
                    if cancel_clone.load(Ordering::SeqCst) {
                        tracing::info!("GRPC subscription cancelled mid-stream");
                        // Shutting down, not a failed attempt.
                        return false;
                    }

                    metrics::GRPC_TOTAL_UPDATES_RECEIVED.inc();

                    if Instant::now().duration_since(last_block_received_at)
                        > Duration::from_secs(30)
                    {
                        tracing::error!("No block received in the last 30 seconds");
                        grpc_current_errors += 1;
                        metrics::increment_grpc_errors();

                        if grpc_current_errors >= max_grpc_errors {
                            break;
                        }
                    }

                    buffer_channel_size =
                        buffer_channel_tx_clone.max_capacity() - buffer_channel_tx_clone.capacity();

                    metrics::GRPC_BUFFER_CHANNEL_SIZE_SENDER.set(buffer_channel_size as i64);

                    match update {
                        Ok(update) => {
                            let mut pushed_block = None;
                            if let Some(UpdateOneof::Block(block)) = &update.update_oneof {
                                pushed_block = Some((block.slot, block.parent_slot));
                                last_block_received_at = Instant::now();
                                received_block = true;

                                if log_first_message {
                                    tracing::info!(
                                        "Starting a new {:?} gRPC subscription run - slot: {}",
                                        commitment,
                                        block.slot
                                    );
                                    log_first_message = false;
                                }
                            }

                            buffer_channel_tx_clone
                                .send(update)
                                .await
                                .expect("Failed to send update to buffer channel");
                            if let Some(block) = pushed_block {
                                let mut highest = highest_pushed
                                    .lock()
                                    .expect("Failed to lock highest_pushed");
                                if block.0 > highest.0 {
                                    *highest = block;
                                }
                            }
                        }
                        Err(e) => {
                            stream_errored = true;
                            tracing::error!(
                                "GRPC error: {:?} buffer_channel_size: {} - grpc_errors_count: {}",
                                e,
                                buffer_channel_size,
                                grpc_current_errors,
                            );
                            grpc_current_errors += 1;
                            metrics::increment_grpc_errors();

                            if grpc_current_errors >= max_grpc_errors {
                                break;
                            }
                        }
                    }
                }

                tracing::error!(
                    "Breaking out of grpc subscription loop at slot: {} - buffer_channel_size: {}",
                    highest_pushed
                        .lock()
                        .expect("Failed to lock highest_pushed")
                        .0,
                    buffer_channel_size,
                );

                // A failed attempt = the stream errored before delivering any block.
                // A run that saw a block, or ended via inactivity timeout / stream
                // `None` without erroring, is not penalized (reconnects immediately).
                stream_errored && !received_block
            });

            match handle.await {
                Ok(failed_without_data) => {
                    if failed_without_data {
                        // Keep the give-up window open so the next iteration backs off,
                        // eventually drops `from_slot`, and gives up if it never recovers.
                        reconnect_failed_since.get_or_insert_with(Instant::now);
                    } else {
                        // Healthy run (delivered a block) or a benign timeout/None end:
                        // clear the window so a transient blip reconnects immediately.
                        reconnect_failed_since = None;
                    }
                }
                Err(e) => {
                    tracing::error!("GRPC subscription handle panicked: {:?}", e);
                    reconnect_failed_since.get_or_insert_with(Instant::now);
                }
            }
        }
    })
}
