// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

use cloudbreak_core::{
    IndexConfig, SnapshotConfig, SnapshotConfigOnIndexer, modules::supply::SupplyTracker,
};
use cloudbreak_snapshot::sidecar::{SnapshotPair, SnapshotType};
use sea_orm::DatabaseConnection;
use std::{
    collections::{BTreeSet, HashSet},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{sync::mpsc::Receiver, task::JoinHandle};
use yellowstone_grpc_proto::geyser::SubscribeUpdateBlock;

use crate::{
    indexer::IndexerState,
    metrics,
    modules::{finalize_slot::SlotFinalizer, snapshot::SnapshotProcessingState},
};

/// Tracks slot continuity on the gRPC block stream and repairs confirmed gaps out of snapshots.
///
/// Gaps are confirmed purely from the block chain (`parent_slot` / `parent_blockhash`) without any
/// RPC call: if a newly received block does not build directly on the last block we have, then at
/// least one real block was missed and the whole range is repaired (empty slots in the middle are
/// resolved for free, since the snapshot only contains slots that actually had account data).
#[derive(Clone)]
pub struct SelfHealingState {
    pub last_slot_received: Arc<Mutex<u64>>,
    /// First slot received. Blocks below it are late parents at startup, never part of a gap.
    first_slot_received: Arc<AtomicU64>,
    /// Late parents saved below `first_slot_received`, so a replay of one is skipped.
    saved_below_first: Arc<Mutex<HashSet<u64>>>,
    /// Blockhash of `last_slot_received`, compared against the next block's `parent_blockhash`.
    last_blockhash_received: Arc<Mutex<String>>,
    /// Slots pending repair from a snapshot.
    pub gaps_list: Arc<Mutex<Vec<u64>>>,
    /// For each confirmed gap, the last live slot we received before it (`gap_start - 1`). After
    /// the gap is repaired we seed an ancestor walk from these slots, because the repaired slots
    /// carry no chain data and therefore can not bridge the walk back to them (see
    /// [`SlotFinalizer::enqueue_gap_boundary`]).
    pub gap_boundaries: Arc<Mutex<BTreeSet<u64>>>,
    filling: Arc<AtomicBool>,
    /// Gap slots a repair has written or is writing; the live copy of these is skipped.
    claimed: Arc<Mutex<HashSet<u64>>>,
    pub finalizer: SlotFinalizer,
    pub supply_tracker: SupplyTracker,
}

impl SelfHealingState {
    pub fn new(finalizer: SlotFinalizer, supply_tracker: SupplyTracker) -> Self {
        Self {
            last_slot_received: Arc::new(Mutex::new(0)),
            first_slot_received: Arc::new(AtomicU64::new(0)),
            saved_below_first: Arc::new(Mutex::new(HashSet::new())),
            last_blockhash_received: Arc::new(Mutex::new(String::new())),
            gaps_list: Arc::new(Mutex::new(Vec::new())),
            gap_boundaries: Arc::new(Mutex::new(BTreeSet::new())),
            filling: Arc::new(AtomicBool::new(false)),
            claimed: Arc::new(Mutex::new(HashSet::new())),
            finalizer,
            supply_tracker,
        }
    }

    /// The lowest slot still waiting for repair, if any.
    pub fn lowest_gap(&self) -> Option<u64> {
        self.gaps_list
            .lock()
            .expect("Failed to lock gaps_list")
            .iter()
            .min()
            .copied()
    }

    fn remove_slot_from_gaps_list(&self, slot: u64) {
        let mut gaps = self.gaps_list.lock().expect("Failed to lock gaps_list");
        let mut claimed = self.claimed.lock().expect("Failed to lock claimed");
        gaps.retain(|s| *s != slot);
        claimed.remove(&slot);
    }

    /// Checks whether `slot` continues the chain from the last block we received.
    ///
    /// Using the block's parent pointer:
    /// - If the block builds directly on the last received slot (matching hash), any slots in
    ///   between were skipped/empty: nothing to do.
    /// - Otherwise at least one real block was missed: the whole range is queued for repair, the
    ///   service is marked unhealthy, and finalization is paused until the gap is filled.
    ///
    /// An out of order block (`slot <= last_slot_received`) does not move the last received slot
    /// or blockhash. It is saved only when it fills an open gap, or once when it lies below the
    /// first slot received. Any other one is a replay (gRPC reconnect, or the live copy of a
    /// repaired slot) and is skipped. This assumes confirmed blocks do not fork, so a second
    /// blockhash is skipped too.
    ///
    /// Returns `None` when the block must be skipped, and `Some(true)` for a late gap slot this
    /// live write claimed (see [`Self::resume_after_late_block`]).
    pub async fn check_slot_gap(
        &self,
        slot: u64,
        blockhash: &str,
        parent_slot: u64,
        parent_blockhash: &str,
    ) -> Option<bool> {
        let last_slot_received = *self
            .last_slot_received
            .lock()
            .expect("Failed to lock last_slot_received");

        if slot <= last_slot_received {
            tracing::warn!(
                "Out of order slot received: {} - previous slot received: {}",
                slot,
                last_slot_received
            );

            // Claim a gap slot unless a repair holds it; it leaves the gaps list after the write
            let gaps = self.gaps_list.lock().expect("Failed to lock gaps_list");
            let mut claimed = self.claimed.lock().expect("Failed to lock claimed");
            if gaps.contains(&slot) {
                return claimed.insert(slot).then_some(true);
            }
            // A late parent at startup opens no gap but was never saved
            let below_first = slot < self.first_slot_received.load(Ordering::SeqCst);
            return (below_first
                && self
                    .saved_below_first
                    .lock()
                    .expect("Failed to lock saved_below_first")
                    .insert(slot))
            .then_some(false);
        }

        if last_slot_received == 0 {
            self.first_slot_received.store(slot, Ordering::SeqCst);
        }

        if last_slot_received != 0 && slot > last_slot_received + 1 {
            // The block builds directly on the last slot we have (and the hash matches) if all the
            // slots in between were empty/skipped. Anything else means a real block was missed.
            let builds_on_last = parent_slot == last_slot_received
                && *self
                    .last_blockhash_received
                    .lock()
                    .expect("Failed to lock last_blockhash_received")
                    == parent_blockhash;

            if builds_on_last {
                tracing::debug!(
                    target: "self_healing_empty_slots",
                    "Skipped empty slots between {} and {} (block builds directly on {})",
                    last_slot_received,
                    slot,
                    parent_slot
                );
            } else {
                let new_gap_slots = ((last_slot_received + 1)..slot).collect::<Vec<_>>();

                tracing::error!(
                    target: "self_healing",
                    "Confirmed slot gap: last received {} - new slot {} - parent_new_slot {} - queuing {} slots for repair",
                    last_slot_received,
                    slot,
                    parent_slot,
                    new_gap_slots.len()
                );

                self.gaps_list
                    .lock()
                    .expect("Failed to lock gaps_list")
                    .extend(new_gap_slots);

                // Remember the last live slot before the gap so we can seed an ancestor walk from
                // it once the gap is repaired (the repaired slots can not carry the walk back to it).
                self.gap_boundaries
                    .lock()
                    .expect("Failed to lock gap_boundaries")
                    .insert(last_slot_received);

                // Pause finalization and mark the service unhealthy immediately. `fill_gaps` resumes
                // it once every slot in the gap has been repaired. NOTE: a gap discovered during
                // startup pauses the very worker that completes startup; that is intentionally
                // unsupported and `fill_gaps` fails fast in that case.
                self.finalizer.pause().await;

                // The tracker sets the status gauge on the transition.
                self.supply_tracker.mark_gap();
            }
        }

        *self
            .last_slot_received
            .lock()
            .expect("Failed to lock last_slot_received") = slot;
        *self
            .last_blockhash_received
            .lock()
            .expect("Failed to lock last_blockhash_received") = blockhash.to_owned();

        Some(false)
    }

    fn no_gaps_left(&self) -> bool {
        self.gaps_list
            .lock()
            .expect("Failed to lock gaps_list")
            .is_empty()
            && !self.filling.load(Ordering::SeqCst)
    }

    /// Whether `slot` is still waiting for repair, which includes a late gap slot being written.
    pub fn is_gap_slot(&self, slot: u64) -> bool {
        self.gaps_list
            .lock()
            .expect("Failed to lock gaps_list")
            .contains(&slot)
    }

    /// Releases a late gap slot after its write and resumes if it closed the last gap.
    pub async fn resume_after_late_block(&self, slot: u64) {
        self.remove_slot_from_gaps_list(slot);
        if !self.no_gaps_left() {
            return;
        }
        self.gap_boundaries
            .lock()
            .expect("Failed to lock gap_boundaries")
            .clear();
        self.supply_tracker.finish_gap();
        self.finalizer.resume().await;
    }

    /// Starts a separate task that periodically repairs confirmed slot gaps out of incremental snapshots.
    ///
    /// Processes only one snapshot at a time, downloading an incremental snapshot that covers the
    /// newest slot in the gaps list and processing only the slots that are in the gaps list. The
    /// repaired slots are recorded and enqueued for finalization; once the gaps list drains,
    /// finalization is resumed (which marks the service healthy again).
    ///
    /// Gap slots at or below the incremental snapshot's base slot are outside the snapshot range
    /// and can never be repaired from it (see the coverage NOTE in the loop body). They are logged
    /// as an error and intentionally left in the gaps list.
    pub async fn fill_gaps(
        self,
        db: DatabaseConnection,
        config: IndexConfig,
        indexer_state: IndexerState,
    ) -> JoinHandle<Result<(), anyhow::Error>> {
        tokio::spawn(async move {
            let _guard = metrics::TokioTaskCounterGuard::new("self_healing_fill_gaps");

            // Bound how long we tolerate the tracker having no covering snapshot for a confirmed
            // gap: after this many consecutive failed fetches we fail the indexer instead of
            // retrying forever. Resets on the first successful fetch.
            let max_snapshot_retries = config
                .snapshot
                .as_ref()
                .map(|snapshot| snapshot.gap_fill_max_snapshot_retries)
                .unwrap_or_else(SnapshotConfigOnIndexer::default_gap_fill_max_snapshot_retries);
            let mut snapshot_unavailable_retries: u32 = 0;

            loop {
                // TODO: Make the gap filling interval configurable
                tokio::time::sleep(Duration::from_secs(30)).await;

                let mut confirmed_gaps_list = self
                    .gaps_list
                    .lock()
                    .expect("Failed to lock gaps_list")
                    .clone();

                // Snapshot the gap boundaries that belong to the gaps existing at the start of this
                // iteration. New gaps detected mid-fill (and their boundaries) are excluded so we
                // never seed a boundary that sits above a gap not yet repaired in this iteration.
                let gap_boundaries_snapshot = self
                    .gap_boundaries
                    .lock()
                    .expect("Failed to lock gap_boundaries")
                    .clone();

                if confirmed_gaps_list.is_empty() {
                    // No gaps pending: make sure finalization is resumed (no-op if it was not paused).
                    self.supply_tracker.finish_gap();
                    self.finalizer.resume().await;
                    continue;
                }

                // We have confirmed gaps to repair. Finalization was already paused when the gap was
                // discovered (in `check_slot_gap`). A confirmed gap is only expected after startup has
                // finished: during startup the (now paused) finalizer worker is what completes startup,
                // so a gap there can never be repaired. Fail fast instead of stalling forever.
                let is_startup_finished = *indexer_state
                    .snapshot_processing_state
                    .lock()
                    .expect("Failed to lock snapshot_processing_state")
                    == SnapshotProcessingState::FinishedAndCleanedUp;
                if !is_startup_finished {
                    tracing::error!(
                        "Confirmed slot gap detected before startup finished; cannot repair gaps during startup"
                    );
                    panic!(
                        "Confirmed slot gap detected before startup finished; cannot repair gaps during startup"
                    );
                }

                let start_time = tokio::time::Instant::now();
                tracing::info!(
                    "Starting to fill gaps(count: {}): {:?}",
                    confirmed_gaps_list.len(),
                    confirmed_gaps_list
                );

                confirmed_gaps_list.sort_unstable();
                let newest_slot_in_gaps_list =
                    *confirmed_gaps_list.last().expect("No slots in gaps list");

                let snapshot_config = config.snapshot.as_ref().unwrap();
                let snapshot_config = SnapshotConfig {
                    accounts_file_concurency: snapshot_config.accounts_file_concurency,
                    database: config.database.clone(),
                    tracker_endpoint: snapshot_config.tracker_endpoint.clone(),
                    metrics: config.metrics.clone(),
                    programs: config.programs.clone(),
                    pg_indexes: snapshot_config.pg_indexes.clone(),
                    vote_accounts: config.vote_accounts.clone(),
                };

                let snapshot_pair = match fetch_snapshot_pair_for_gap_filling(
                    &snapshot_config.tracker_endpoint.endpoint,
                    newest_slot_in_gaps_list,
                )
                .await
                {
                    Ok(snapshot_pair) => {
                        snapshot_unavailable_retries = 0;
                        snapshot_pair
                    }
                    Err(e) => {
                        snapshot_unavailable_retries += 1;

                        if snapshot_unavailable_retries >= max_snapshot_retries {
                            tracing::error!(
                                target: "self_healing",
                                "Snapshot still unavailable for gap filling after {} consecutive attempts (limit: {}); giving up and failing the indexer (error: {:?})",
                                snapshot_unavailable_retries,
                                max_snapshot_retries,
                                e
                            );
                            return Err(anyhow::anyhow!(
                                "snapshot unavailable for gap filling after {} consecutive attempts",
                                snapshot_unavailable_retries
                            ));
                        }

                        tracing::warn!(
                            "Snapshot is not available for gap filling yet, waiting for next iteration (attempt {}/{}) (error: {:?})",
                            snapshot_unavailable_retries,
                            max_snapshot_retries,
                            e
                        );
                        continue;
                    }
                };

                let (base_slot, snapshot_slot) = match snapshot_pair
                    .incremental_snapshot
                    .as_ref()
                    .and_then(|incremental| {
                        incremental.base_slot.map(|base| (base, incremental.slot))
                    }) {
                    Some(slots) => slots,
                    None => {
                        tracing::error!(
                            "Snapshot pair for gap filling is missing the incremental snapshot or its base slot, waiting for next iteration"
                        );
                        continue;
                    }
                };

                // An incremental snapshot only contains account storages for slots in
                // `(base_slot, snapshot_slot]`.
                //
                // NOTE: the lower bound is *exclusive*. An account whose last write happened
                // exactly at `base_slot` lives in the FULL snapshot's storage for that slot, not
                // in the incremental one.
                let (covered_gaps_list, uncovered_gaps_list): (Vec<u64>, Vec<u64>) =
                    confirmed_gaps_list
                        .iter()
                        .copied()
                        .partition(|&slot| slot > base_slot);

                if !uncovered_gaps_list.is_empty() {
                    // Intentionally left in the gaps list: they can never be repaired from this
                    // (or any newer) incremental snapshot, so finalization stays paused and the
                    // service stays unhealthy until an operator intervenes.
                    tracing::error!(
                        target: "self_healing",
                        "Gap slots {:?} are not repaired: they are outside the snapshot range (incremental snapshot covers slots > {} up to {}) - leaving them in the gaps list, the service stays unhealthy",
                        uncovered_gaps_list,
                        base_slot,
                        snapshot_slot
                    );
                }

                if covered_gaps_list.is_empty() {
                    continue;
                }

                self.filling.store(true, Ordering::SeqCst);
                let (handle, mut rx) = match download_and_process_snapshot_for_gap_filling(
                    snapshot_pair,
                    snapshot_config,
                    covered_gaps_list.clone(),
                ) {
                    Ok((handle, rx)) => (handle, rx),
                    Err(e) => {
                        self.filling.store(false, Ordering::SeqCst);
                        tracing::warn!(
                            "Failed to start snapshot processing for gap filling, waiting for next iteration (error: {:?})",
                            e
                        );
                        continue;
                    }
                };

                // Finalization is already paused (since the gap was discovered in `check_slot_gap`)
                let mut repaired_slots: HashSet<u64> = HashSet::new();
                while let Some(update_block) = rx.recv().await {
                    let slot = update_block.slot;

                    // Skip a slot the live stream already took; otherwise claim it for this repair
                    let taken_live = {
                        let gaps = self.gaps_list.lock().expect("Failed to lock gaps_list");
                        let mut claimed = self.claimed.lock().expect("Failed to lock claimed");
                        !gaps.contains(&slot) || !claimed.insert(slot)
                    };
                    if taken_live {
                        repaired_slots.insert(slot);
                        continue;
                    }

                    // Write the repaired block's accounts and record it in the finalizer map.
                    crate::modules::save_block::save_block(
                        update_block,
                        &db,
                        config.clone(),
                        indexer_state.clone(),
                    )
                    .await;

                    // Snapshot data is already finalized, so enqueue the repaired slot directly
                    // (bypassing the back-pressure bound). It will be finalized in order on resume.
                    self.finalizer.enqueue_unbounded(slot);
                    self.remove_slot_from_gaps_list(slot);
                    repaired_slots.insert(slot);
                }

                handle.await??;

                // Every covered gap slot the snapshot did NOT emit a block for has no surviving
                // account data in the snapshot: either the slot was skipped/empty, or it was a
                // real block whose account writes were all superseded by later slots (so there is
                // nothing left to repair).
                let empty_slots: Vec<u64> = covered_gaps_list
                    .iter()
                    .copied()
                    .filter(|slot| !repaired_slots.contains(slot))
                    .collect();
                if !empty_slots.is_empty() {
                    tracing::info!(
                        target: "self_healing_empty_slots",
                        "Gap fill from snapshot: {} of {} covered gap slot(s) had no accounts in the snapshot (skipped slots or fully superseded blocks, nothing to repair): {:?}",
                        empty_slots.len(),
                        covered_gaps_list.len(),
                        empty_slots
                    );
                    for slot in &empty_slots {
                        self.remove_slot_from_gaps_list(*slot);
                    }
                }

                // Seed an ancestor walk from the slot just before each repaired gap. These slots
                // are smaller than the repaired/live slots, so on resume the worker processes them
                // first, walking down through any pre-gap slots whose finalized notifications were
                // missed (the repaired slots can not bridge the walk back to them). Walks here only
                // descend into already-clean/repaired territory, so ordering is preserved.
                if !gap_boundaries_snapshot.is_empty() {
                    for boundary_slot in &gap_boundaries_snapshot {
                        self.enqueue_gap_boundary(*boundary_slot);
                    }
                    let mut gap_boundaries = self
                        .gap_boundaries
                        .lock()
                        .expect("Failed to lock gap_boundaries");
                    for boundary_slot in &gap_boundaries_snapshot {
                        gap_boundaries.remove(boundary_slot);
                    }
                }

                let elapsed = start_time.elapsed().as_secs_f64();
                tracing::info!(
                    target: "self_healing",
                    "Finished filling gaps(count: {}) - in {} seconds: {:?} ",
                    covered_gaps_list.len(),
                    elapsed,
                    covered_gaps_list
                );

                // Clear `filling` first so a late write that ends now can resume on its own
                self.filling.store(false, Ordering::SeqCst);

                // If every gap has been repaired, resume finalization
                let gaps_remaining = !self
                    .gaps_list
                    .lock()
                    .expect("Failed to lock gaps_list")
                    .is_empty();
                if !gaps_remaining {
                    self.supply_tracker.finish_gap();
                    self.finalizer.resume().await;
                }
            }
        })
    }

    /// Enqueues the live slot immediately preceding a repaired gap (`gap_start - 1`) so the worker
    /// runs an ancestor walk from it.
    ///
    /// Repaired slots carry no chain data (empty `blockhash`/`parent_blockhash`), so they can not
    /// bridge the ancestor walk back across the gap to this slot and its ancestors. Without this
    /// seed, finalized notifications that were missed for the slots just below a (large) gap would
    /// never be applied, leaving those slots stuck in the map. The slot is provably finalized (it is
    /// an ancestor of the finalized snapshot data), and finalizing it is idempotent if it was
    /// already finalized. Bypasses the back-pressure bound.
    ///
    /// # When this is needed
    ///
    /// The normal ancestor walk only catches a missed finalized notification if some descendant we
    /// *do* receive a notification for can walk back to it through unbroken chain data. A repaired
    /// gap breaks that chain, and the failure only bites when the gap is large enough (≈ the
    /// confirmed→finalized lag, ~32 slots) that the missed-notification window reaches the slot just
    /// below the gap.
    ///
    /// ### Example:
    /// A 40-slot disconnect. After reconnect the confirmed tip is `100` and the network
    /// finalized frontier is `68` (~32 behind), and the gap is the 40 missed slots `60..=99`
    /// (boundary slot `59` = `gap_start - 1`):
    ///
    /// - Each finalized notification trails confirmed by ~32, so while we were missing confirmed
    ///   blocks `60..=99` we also dropped the finalized notifications emitted in that window: those
    ///   for slots `28..=67`.
    /// - Slots `28..=59` are pre-gap live slots (present in the map with real chain data); `60..=67`
    ///   fall inside the gap and are repaired from the snapshot.
    /// - After reconnect the finalized notifications resume at `68`, but `68..=99` are repaired gap
    ///   slots with no chain data, so their walks stop immediately and never reach `59`. The post-gap
    ///   live slots (`100+`) walk back only as far as `99` (repaired) and stop too.
    /// - So nothing descends into `28..=59`; without intervention they stay stuck in the map.
    ///
    /// Seeding a walk from `59` finalizes `59 → 58 → … → 28`, stopping at the last already-finalized
    /// slot (`27`). For a *small* gap (e.g. `60..=62`) the boundary's own notification arrives
    /// normally after reconnect (its missed-notification window, `28..=30`, never reaches `59`), so
    /// by fill time slot `59` is already finalized and this seed is a harmless no-op.
    fn enqueue_gap_boundary(&self, slot: u64) {
        tracing::info!(target: "finalizer", "Enqueuing gap boundary slot {}", slot);
        self.finalizer.enqueue_unbounded(slot);
    }
}

/// Fetches a snapshot pair from the tracker whose incremental snapshot covers `target_slot`,
/// giving up after 60 seconds if no covering pair is available yet.
async fn fetch_snapshot_pair_for_gap_filling(
    tracker_endpoint: &str,
    target_slot: u64,
) -> Result<SnapshotPair, anyhow::Error> {
    let snapshot_pair_future = cloudbreak_snapshot::sidecar::get_snapshot_data(
        tracker_endpoint,
        Some(target_slot),
        true,
        true,
    );

    tokio::time::timeout(Duration::from_secs(60), snapshot_pair_future).await?
}

/// Spawns the download and processing of the pair's incremental snapshot, emitting a block on the
/// returned channel for every gap slot that has account data in the snapshot.
///
/// `gaps_list` must only contain slots covered by the incremental snapshot (strictly greater than
/// its base slot); the caller is responsible for partitioning out uncovered slots.
#[allow(clippy::type_complexity)]
fn download_and_process_snapshot_for_gap_filling(
    snapshot_pair: SnapshotPair,
    config: SnapshotConfig,
    gaps_list: Vec<u64>,
) -> Result<
    (
        JoinHandle<Result<(), anyhow::Error>>,
        Receiver<SubscribeUpdateBlock>,
    ),
    anyhow::Error,
> {
    let (tx, rx) = tokio::sync::mpsc::channel::<SubscribeUpdateBlock>(100);

    // We passed the force_returned_incremental flag to true, so we know that the snapshot pair contains an incremental snapshot
    let incremental_snapshot_data = snapshot_pair
        .incremental_snapshot
        .ok_or_else(|| anyhow::anyhow!("No incremental snapshot available"))?;

    // Use a timestamped directory so concurrent/sequential gap fills for the same slot never
    // collide on disk.
    let base_dir: PathBuf =
        cloudbreak_snapshot::sidecar::snapshot_base_dir_timestamped(incremental_snapshot_data.slot);

    let handle = tokio::spawn(async move {
        cloudbreak_snapshot::sidecar::download_snapshot_file(
            &snapshot_pair.downloading_endpoint,
            incremental_snapshot_data.clone(),
            SnapshotType::Incremental,
            &base_dir,
        )
        .await?;

        cloudbreak_snapshot::process_downloaded_snapshot_with_gap_filling(
            incremental_snapshot_data.slot,
            incremental_snapshot_data.file_name,
            base_dir,
            config,
            gaps_list,
            tx,
        )
        .await?;

        Ok(())
    });

    Ok((handle, rx))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::modules::cleanup::{CleanupHandle, persist::tests::allow_db_errors};
    use crate::modules::finalize_slot::UpdatedAccountsDuringStartup;
    use crate::modules::health::ServiceHealth;

    fn state() -> SelfHealingState {
        allow_db_errors();
        let config: IndexConfig =
            toml::from_str(include_str!("../../../../example.cloudbreak.index.toml")).unwrap();
        let health = ServiceHealth::new(DatabaseConnection::Disconnected);
        let startup = UpdatedAccountsDuringStartup::new(
            Arc::new(Mutex::new(SnapshotProcessingState::FinishedAndCleanedUp)),
            health.clone(),
        );
        let finalizer = SlotFinalizer::spawn(
            DatabaseConnection::Disconnected,
            config,
            startup,
            health,
            tokio::sync::watch::channel(0).0,
            CleanupHandle::new(1, 0),
        );
        SelfHealingState::new(finalizer, SupplyTracker::default())
    }

    /// Receives slot `slot` built on `slot - 1`, with blockhash `h<slot>`.
    async fn receive(state: &SelfHealingState, slot: u64) -> Option<bool> {
        receive_with_parent(state, slot, slot - 1).await
    }

    async fn receive_with_parent(state: &SelfHealingState, slot: u64, parent: u64) -> Option<bool> {
        state
            .check_slot_gap(slot, &format!("h{slot}"), parent, &format!("h{parent}"))
            .await
    }

    #[tokio::test]
    async fn a_replayed_slot_is_skipped() {
        let state = state();
        for slot in 100..=102 {
            assert_eq!(receive(&state, slot).await, Some(false));
        }
        for slot in 100..=102 {
            assert_eq!(receive(&state, slot).await, None);
        }
        assert_eq!(*state.last_slot_received.lock().unwrap(), 102);
    }

    #[tokio::test]
    async fn a_late_parent_fills_its_gap_once() {
        let state = state();
        assert_eq!(receive(&state, 100).await, Some(false));
        assert_eq!(receive_with_parent(&state, 102, 101).await, Some(false));
        assert!(state.is_gap_slot(101));

        assert_eq!(receive(&state, 101).await, Some(true));
        state.resume_after_late_block(101).await;
        assert!(!state.is_gap_slot(101));
        assert_eq!(receive(&state, 101).await, None);
    }

    #[tokio::test]
    async fn a_gap_slot_held_by_a_repair_is_skipped() {
        let state = state();
        assert_eq!(receive(&state, 100).await, Some(false));
        assert_eq!(receive_with_parent(&state, 102, 101).await, Some(false));
        state.claimed.lock().unwrap().insert(101);

        assert_eq!(receive(&state, 101).await, None);
        assert!(state.is_gap_slot(101));
    }

    #[tokio::test]
    async fn the_live_copy_of_a_repaired_slot_is_skipped() {
        let state = state();
        assert_eq!(receive(&state, 100).await, Some(false));
        assert_eq!(receive_with_parent(&state, 102, 101).await, Some(false));
        state.remove_slot_from_gaps_list(101);

        assert_eq!(receive(&state, 101).await, None);
    }

    #[tokio::test]
    async fn late_parents_of_the_first_block_are_saved_once_in_any_order() {
        let state = state();
        assert_eq!(receive_with_parent(&state, 105, 104).await, Some(false));
        assert_eq!(receive(&state, 103).await, Some(false));
        assert_eq!(receive(&state, 104).await, Some(false));
        assert_eq!(receive(&state, 103).await, None);
        assert_eq!(receive(&state, 104).await, None);
    }

    #[tokio::test]
    async fn a_late_parent_of_the_first_block_is_saved_once() {
        let state = state();
        assert_eq!(receive_with_parent(&state, 102, 101).await, Some(false));
        assert_eq!(receive(&state, 101).await, Some(false));
        assert_eq!(receive(&state, 101).await, None);
        assert_eq!(receive(&state, 102).await, None);
    }

    #[tokio::test]
    async fn a_second_blockhash_for_a_saved_slot_is_skipped() {
        let state = state();
        assert_eq!(receive(&state, 100).await, Some(false));
        assert_eq!(receive(&state, 101).await, Some(false));
        assert_eq!(state.check_slot_gap(101, "other", 100, "h100").await, None);
        assert_eq!(*state.last_blockhash_received.lock().unwrap(), "h101");
    }
}
