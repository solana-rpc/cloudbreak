// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

use cloudbreak_core::IndexConfig;
use sea_orm::DatabaseConnection;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Notify, watch};
use tokio::time::Instant;

use crate::indexer::AccountsReceivedPerBlock;
use crate::metrics;
use crate::modules::advancer::Watermarks;
use crate::modules::cleanup::{self, CleanupHandle};
use crate::modules::health::ServiceHealth;
use crate::modules::snapshot::SnapshotProcessingState;

/// Emits a warning when the in-memory blocks map grows beyond this size, as an alert for
/// further debugging (e.g. finalization stalled).
const BLOCKS_MAP_WARN_THRESHOLD: usize = 500;

const BLOCKS_MAP_WARN_INTERVAL: Duration = Duration::from_secs(60);

/// A confirmed block on the watermark chain, kept in memory until it is finalized. A block a
/// snapshot repair wrote has an empty `blockhash` and `parent_blockhash`.
#[derive(Default)]
pub struct BlockEntry {
    pub accounts: AccountsReceivedPerBlock,
    pub blockhash: String,
    pub parent_slot: u64,
    pub parent_blockhash: String,
}

#[derive(Default)]
pub struct FinalizerInner {
    /// Confirmed blocks at or below the confirmed watermark, not yet finalized, keyed by slot.
    pub blocks: HashMap<u64, BlockEntry>,
    /// Finalized notifications not applied yet, drained in ascending order.
    pub pending: BTreeSet<u64>,
    /// Last time the blocks map was warned about being large.
    pub last_blocks_map_warn: Option<Instant>,
}

/// Owns the map of confirmed blocks and the ordered queue of finalized notifications, and runs a
/// single sequential worker that finalizes slots in order.
///
/// The worker only drains notifications at or below the published confirmed watermark, so the
/// finalized watermark never passes it. Every block in the map is on the confirmed chain, so a
/// finalized slot also finalizes every older block in the map, whose notification may be lost.
/// A notification at or below the confirmed watermark blocks its producer while `bound` such
/// notifications wait (back-pressure). One above it never blocks: the stream must keep flowing
/// for the watermark to move.
#[derive(Clone)]
pub struct SlotFinalizer {
    pub inner: Arc<Mutex<FinalizerInner>>,
    /// Notifies the worker that there might be new drainable work.
    work_available: Arc<Notify>,
    /// Notifies blocked producers that a slot finalized and there is space in the queue.
    space_available: Arc<Notify>,
    /// The published confirmed watermark.
    confirmed: watch::Receiver<u64>,
    pub db: DatabaseConnection,
    config: IndexConfig,
    updated_accounts_during_startup: UpdatedAccountsDuringStartup,
    watermarks: Watermarks,
    /// Latest finalized slot, watched by the largest-accounts pruner task.
    prune_slot_tx: watch::Sender<u64>,
    /// Queue the slot's cleanup keys go to. The worker never waits on its drainer.
    cleanup: CleanupHandle,
    /// Max number of drainable pending slots before `note_finalized` blocks.
    pub bound: usize,
}

impl SlotFinalizer {
    /// Creates the finalizer and spawns its single sequential worker task.
    pub fn spawn(
        db: DatabaseConnection,
        config: IndexConfig,
        updated_accounts_during_startup: UpdatedAccountsDuringStartup,
        watermarks: Watermarks,
        prune_slot_tx: watch::Sender<u64>,
        cleanup: CleanupHandle,
    ) -> Self {
        let bound = config.finalize_slot_buffer_size;
        let finalizer = Self {
            inner: Arc::new(Mutex::new(FinalizerInner::default())),
            work_available: Arc::new(Notify::new()),
            space_available: Arc::new(Notify::new()),
            confirmed: watermarks.subscribe_confirmed(),
            db,
            config,
            updated_accounts_during_startup,
            watermarks,
            prune_slot_tx,
            cleanup,
            bound,
        };

        let worker = finalizer.clone();
        tokio::spawn(async move {
            let _guard = metrics::TokioTaskCounterGuard::new("slot_finalizer");
            worker.run_worker().await;
        });

        finalizer
    }

    /// Records a block the confirmed watermark passed. Non-blocking.
    pub fn record_block(
        &self,
        slot: u64,
        accounts: AccountsReceivedPerBlock,
        blockhash: String,
        parent_slot: u64,
        parent_blockhash: String,
    ) {
        let mut inner = self.inner.lock().expect("Failed to lock finalizer");
        let already_present = inner
            .blocks
            .insert(
                slot,
                BlockEntry {
                    accounts,
                    blockhash,
                    parent_slot,
                    parent_blockhash,
                },
            )
            .is_some();
        let len = inner.blocks.len();

        if already_present {
            tracing::error!("Block data for slot {} already existed in the map", slot);
        }
        if len > BLOCKS_MAP_WARN_THRESHOLD {
            let now = Instant::now();
            let should_warn = inner
                .last_blocks_map_warn
                .is_none_or(|last| now.duration_since(last) >= BLOCKS_MAP_WARN_INTERVAL);
            if should_warn {
                inner.last_blocks_map_warn = Some(now);
                tracing::warn!(
                    target: "finalizer_blocks_map",
                    "Finalizer blocks map is unexpectedly large: {} entries (slot {})",
                    len,
                    slot
                );
            }
        }
    }

    /// Enqueues a finalized notification. Blocks while `bound` drainable slots wait.
    pub async fn note_finalized(&self, slot: u64) {
        loop {
            {
                let mut inner = self.inner.lock().expect("Failed to lock finalizer");
                let confirmed = *self.confirmed.borrow();
                if slot > confirmed || inner.pending.range(..=confirmed).count() < self.bound {
                    inner.pending.insert(slot);
                    let len = inner.pending.len();
                    drop(inner);
                    self.set_pending_metric(len);
                    self.work_available.notify_one();
                    return;
                }
            }
            self.space_available.notified().await;
        }
    }

    fn set_pending_metric(&self, len: usize) {
        metrics::FINALIZE_SLOT_HANDLER_QUEUE_SIZE.set(len as i64);
    }

    /// Finalizes pending slots in ascending order, up to the published confirmed watermark.
    async fn run_worker(mut self) {
        loop {
            let next = {
                let mut inner = self.inner.lock().expect("Failed to lock finalizer");
                let confirmed = *self.confirmed.borrow_and_update();
                let next = inner.pending.range(..=confirmed).next().copied();
                if let Some(slot) = next {
                    inner.pending.remove(&slot);
                }
                next
            };
            let Some(slot) = next else {
                tokio::select! {
                    _ = self.work_available.notified() => {}
                    _ = self.confirmed.changed() => {}
                }
                continue;
            };

            self.finalize_through(slot).await;

            let len = self
                .inner
                .lock()
                .expect("Failed to lock finalizer")
                .pending
                .len();
            self.set_pending_metric(len);
            self.space_available.notify_one();
        }
    }

    /// Finalizes `slot` and every older block still in the map, oldest first.
    async fn finalize_through(&self, slot: u64) {
        for (slot, entry) in self.take_blocks_through(slot) {
            finalize_slot(
                &self.config,
                slot,
                self.db.clone(),
                entry.accounts,
                self.updated_accounts_during_startup.clone(),
                &self.watermarks,
                &self.prune_slot_tx,
                &self.cleanup,
            )
            .await;
        }
    }

    /// Removes the blocks at or below `slot` from the map, oldest first, ending with `slot`
    /// (empty when the map does not hold it). Their slots leave the pending queue too.
    fn take_blocks_through(&self, slot: u64) -> Vec<(u64, BlockEntry)> {
        let mut inner = self.inner.lock().expect("Failed to lock finalizer");
        let mut older: Vec<u64> = inner.blocks.keys().copied().filter(|s| *s < slot).collect();
        older.sort_unstable();
        if !older.is_empty() {
            tracing::info!(
                target: "finalize_ancestors",
                "Finalizing slot {} together with {} older blocks without a notification: {:?}",
                slot,
                older.len(),
                older
            );
        }
        let mut chain = Vec::with_capacity(older.len() + 1);
        for older_slot in older {
            inner.pending.remove(&older_slot);
            let entry = inner.blocks.remove(&older_slot).unwrap_or_default();
            chain.push((older_slot, entry));
        }
        let entry = inner.blocks.remove(&slot).unwrap_or_default();
        chain.push((slot, entry));
        chain
    }
}

#[allow(clippy::too_many_arguments)]
async fn finalize_slot(
    config: &IndexConfig,
    slot: u64,
    db: DatabaseConnection,
    updated_accounts: AccountsReceivedPerBlock,
    updated_accounts_during_startup: UpdatedAccountsDuringStartup,
    watermarks: &Watermarks,
    prune_slot_tx: &watch::Sender<u64>,
    cleanup: &CleanupHandle,
) {
    // Mark the slot finalized before the cleanup keys are queued, for API query consistency.
    watermarks
        .publish_finalized(slot, updated_accounts.block_time)
        .await;

    updated_accounts_during_startup.cleanup_stored_accounts_once(&db, slot, config);

    let derived =
        cleanup::keys_for_slot(&updated_accounts, slot, config.accounts_owner_map_enabled);

    // During startup `snapshot_accounts` is still loading and the owner map is still seeding, so
    // a close the map has not learned yet can still have rows there. Cache every closed pubkey,
    // not just the routed ones, and let the one-shot clear them once the load finishes.
    if updated_accounts_during_startup.is_startup() {
        updated_accounts_during_startup.add_batch_to_cache_during_startup(
            derived
                .items
                .iter()
                .map(|(key, _)| key.pubkey.to_vec())
                .chain(updated_accounts.closed_accounts.iter().cloned()),
        );
    }

    let _ = prune_slot_tx.send(slot);
    cleanup.enqueue(slot, &derived.items);
}

///Used to store all accounts that are updated/closed while loading the snapshot, and delete them after the snapshot is processed
#[derive(Clone)]
pub struct UpdatedAccountsDuringStartup {
    pub accounts: Arc<Mutex<HashSet<Vec<u8>>>>,
    pub snapshot_processing_state: Arc<Mutex<SnapshotProcessingState>>,
    pub health: ServiceHealth,
}

impl UpdatedAccountsDuringStartup {
    pub fn new(
        snapshot_processing_state: Arc<Mutex<SnapshotProcessingState>>,
        health: ServiceHealth,
    ) -> Self {
        Self {
            accounts: Arc::new(Mutex::new(HashSet::new())),
            snapshot_processing_state,
            health,
        }
    }

    pub fn is_startup(&self) -> bool {
        let snapshot_processing_state = self
            .snapshot_processing_state
            .lock()
            .expect("Failed to lock snapshot_processing_state");
        *snapshot_processing_state == SnapshotProcessingState::NotStarted
            || *snapshot_processing_state == SnapshotProcessingState::Started
    }

    /// No-snapshot mode has no startup snapshot to load, so startup is "finished"
    /// as soon as we begin processing blocks: advance the state machine straight to
    /// `FinishedAndCleanedUp` and leave `Rebuilding` so slot-dependent reads are not
    /// gated. Idempotent: after the first call the state guard makes it a cheap no-op.
    pub async fn finish_startup_without_snapshot(&self) {
        {
            let mut snapshot_processing_state = self
                .snapshot_processing_state
                .lock()
                .expect("Failed to lock snapshot_processing_state");
            if *snapshot_processing_state != SnapshotProcessingState::NotStarted {
                return;
            }
            *snapshot_processing_state = SnapshotProcessingState::FinishedAndCleanedUp;
        }

        self.health.set_rebuilt().await;
    }

    pub fn add_batch_to_cache_during_startup<I>(&self, batch: I)
    where
        I: IntoIterator<Item = Vec<u8>>,
    {
        let mut accounts = self.accounts.lock().expect("Failed to lock accounts");
        accounts.extend(batch);
    }

    /// Only cleans up the accounts if we are NOT in startup and if the accounts cache is not empty already
    fn cleanup_stored_accounts_once(
        &self,
        db: &DatabaseConnection,
        slot: u64,
        config: &IndexConfig,
    ) {
        if self.is_startup()
            || self
                .accounts
                .lock()
                .expect("Failed to lock accounts")
                .is_empty()
        {
            return;
        }

        let accounts = self
            .accounts
            .lock()
            .expect("Failed to lock accounts")
            .drain()
            .collect::<Vec<_>>();

        let db = db.clone();
        let query_timeout = Duration::from_secs(config.database.finalize_slot_queries_timeout);
        let snapshot_processing_state = self.snapshot_processing_state.clone();
        let health = self.health.clone();

        tokio::spawn(async move {
            let _guard = metrics::TokioTaskCounterGuard::new("startup_snapshot_accounts_cleanup");

            let start_time = Instant::now();
            let total = accounts.len();
            tracing::info!(target: "cleanup_stored_accounts", "Cleaning up stored accounts from snapshot_accounts - accounts: {}", total);

            // A uniform cutoff is safe on this table only. See delete_below_uniform_cutoff.
            let result =
                cleanup::persist::delete_below_uniform_cutoff(&db, accounts, slot, query_timeout)
                    .await;

            let elapsed = start_time.elapsed().as_secs_f64();
            match result {
                Ok(deleted) => {
                    tracing::info!(target: "cleanup_stored_accounts", "Cleaned up {} rows from snapshot_accounts in {} seconds", deleted, elapsed);

                    // Startup is complete only when every batch landed. A batch that never ran
                    // leaves rows a closed account still needs removed, so the node stays
                    // unhealthy instead of declaring itself ready over them.
                    *snapshot_processing_state
                        .lock()
                        .expect("Failed to lock snapshot_processing_state") =
                        SnapshotProcessingState::FinishedAndCleanedUp;
                    health.set_rebuilt().await;
                }
                Err(error) => {
                    tracing::error!(
                        target: "cleanup_stored_accounts",
                        "startup snapshot_accounts cleanup failed after {} seconds, leaving the node unhealthy: {}",
                        elapsed,
                        error
                    );
                    metrics::increment_db_errors();
                }
            }
        });
    }
}
