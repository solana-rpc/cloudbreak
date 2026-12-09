// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! The health state and the repair ladder for a hole below held blocks: wait for the late block,
//! replay the stream from above the watermark, jump the hole with an incremental snapshot, and
//! exit the process when none of them closes it.

use std::path::PathBuf;

use cloudbreak_core::SnapshotConfig;
use cloudbreak_snapshot::sidecar::{SnapshotPair, SnapshotType};
use tokio::sync::{mpsc::Receiver, watch};
use tokio::task::JoinHandle;
use tokio::time::{Duration, Instant};
use yellowstone_grpc_proto::geyser::SubscribeUpdateBlock;

use super::{Advancer, BlockHeader, Hole, Tip, WrittenBlock};
use crate::metrics;
use crate::modules::snapshot::SnapshotProcessingState;

/// How often the ladder reads the chain and updates the health state.
const TICK: Duration = Duration::from_millis(200);
/// How long a replay may take to deliver the missing block before the snapshot jump.
const REPLAY_WAIT: Duration = Duration::from_secs(10);
/// Pause between two failed fetches of a covering snapshot pair.
const SNAPSHOT_RETRY_WAIT: Duration = Duration::from_secs(30);

/// The rung a hole has reached. Dropped when the watermark moves.
struct Ladder {
    tip: u64,
    replayed_at: Instant,
}

/// Spawns the task that sets Behind or Serving every tick and climbs the repair ladder. A new
/// value on `replay` makes the gRPC subscriber resubscribe from that slot. Ends only with an error.
pub fn spawn_repair_ladder(
    advancer: Advancer,
    replay: watch::Sender<u64>,
) -> JoinHandle<anyhow::Result<()>> {
    tokio::spawn(async move {
        let _guard = metrics::TokioTaskCounterGuard::new("watermark_repair");
        let shared = &*advancer.0;
        let behind_slots = shared.config.watermark_behind_slots;
        let stall = shared.config.watermark_stall;
        let mut ladder: Option<Ladder> = None;
        let mut interval = tokio::time::interval(TICK);

        loop {
            interval.tick().await;
            let view = advancer.view().await;
            let published = view.published_confirmed;
            let stalled = view.stream_tip > published && view.ms_since_publish >= stall.as_millis();
            let behind = view.tip.is_some()
                && (view.stream_tip.saturating_sub(published) > behind_slots || stalled);
            shared.watermarks.health.set_behind(behind).await;

            let Some(hole) = view.hole else {
                ladder = None;
                continue;
            };
            if ladder.as_ref().is_some_and(|rung| rung.tip != hole.tip) {
                ladder = None;
            }
            match &ladder {
                // The late block may still arrive on its own.
                None if !behind => {}
                None => {
                    tracing::warn!(
                        target: "advancer",
                        "Hole above slot {} below held slot {}: replaying the stream from slot {}",
                        hole.tip,
                        hole.lowest_held.slot,
                        hole.tip + 1
                    );
                    metrics::WATERMARK_REPAIRS_TOTAL
                        .with_label_values(&["replay"])
                        .inc();
                    replay.send_replace(hole.tip + 1);
                    ladder = Some(Ladder {
                        tip: hole.tip,
                        replayed_at: Instant::now(),
                    });
                }
                Some(rung) if rung.replayed_at.elapsed() >= REPLAY_WAIT => {
                    jump_with_snapshot(&advancer, &hole).await?;
                    ladder = None;
                }
                Some(_) => {}
            }
        }
    })
}

/// Writes the hole's slots out of an incremental snapshot, applies their side effects in slot
/// order, and moves the watermark onto the parent of the lowest held block. No confirmed slot
/// below the snapshot slot is published, because the snapshot keeps only the newest version.
async fn jump_with_snapshot(advancer: &Advancer, hole: &Hole) -> anyhow::Result<()> {
    let shared = &*advancer.0;
    let startup_finished = *shared
        .snapshot_processing_state
        .lock()
        .expect("Failed to lock snapshot_processing_state")
        == SnapshotProcessingState::FinishedAndCleanedUp;
    anyhow::ensure!(
        startup_finished,
        "hole above slot {} before startup finished; a snapshot repair cannot run during startup",
        hole.tip
    );
    let target = hole.lowest_held.parent_slot;
    anyhow::ensure!(
        target > hole.tip,
        "held slot {} builds on slot {}, at or below the confirmed watermark {}",
        hole.lowest_held.slot,
        target,
        hole.tip
    );
    let Some(snapshot) = shared.config.snapshot.as_ref() else {
        anyhow::bail!(
            "hole above slot {} and no [snapshot] section to repair it",
            hole.tip
        );
    };
    metrics::WATERMARK_REPAIRS_TOTAL
        .with_label_values(&["snapshot"])
        .inc();
    let snapshot_config = SnapshotConfig {
        accounts_file_concurency: snapshot.accounts_file_concurency,
        database: shared.config.database.clone(),
        tracker_endpoint: snapshot.tracker_endpoint.clone(),
        metrics: shared.config.metrics.clone(),
        programs: shared.config.programs.clone(),
        pg_indexes: snapshot.pg_indexes.clone(),
        vote_accounts: shared.config.vote_accounts.clone(),
    };

    let pair = fetch_covering_pair(
        &snapshot_config.tracker_endpoint.endpoint,
        target,
        snapshot.gap_fill_max_snapshot_retries,
    )
    .await?;
    let Some((base_slot, snapshot_slot)) = pair
        .incremental_snapshot
        .as_ref()
        .and_then(|incremental| incremental.base_slot.map(|base| (base, incremental.slot)))
    else {
        anyhow::bail!("the snapshot pair for slot {target} has no incremental snapshot");
    };
    // An incremental snapshot holds the storages of slots in (base_slot, snapshot_slot] only.
    anyhow::ensure!(
        base_slot <= hole.tip,
        "the incremental snapshot covers slots above {} only, and the hole starts at slot {}",
        base_slot,
        hole.tip + 1
    );

    tracing::warn!(
        target: "advancer",
        "Repairing slots {}..={} from the incremental snapshot at slot {} (base {})",
        hole.tip + 1,
        target,
        snapshot_slot,
        base_slot
    );
    let started = Instant::now();
    {
        let mut chain = shared.chain.lock().await;
        if chain.tip.as_ref().map(|tip| tip.slot) != Some(hole.tip) {
            tracing::info!(target: "advancer", "The hole above slot {} closed on its own", hole.tip);
            return Ok(());
        }
        chain.repairing = true;
    }

    let (handle, mut rx) =
        download_and_process_hole(pair, snapshot_config, (hole.tip + 1..=target).collect())?;
    let mut filled = Vec::new();
    while let Some(block) = rx.recv().await {
        let header = BlockHeader::from_block(&block);
        let accounts = if shared.trackers.need_accounts() {
            block.accounts.clone()
        } else {
            Vec::new()
        };
        let (rows, cleanup_keys) = shared.block_rows(&header, block.accounts);
        anyhow::ensure!(
            rows.write(&shared.db, &shared.config).await,
            "account writes failed for repaired slot {}",
            header.slot
        );
        filled.push(WrittenBlock {
            header,
            accounts,
            cleanup_keys,
        });
    }
    handle.await??;
    filled.sort_by_key(|block| block.header.slot);

    let mut chain = shared.chain.lock().await;
    chain.publish_floor = snapshot_slot;
    let filled_count = filled.len();
    for block in filled {
        let slot = block.header.slot;
        let effects = shared.prepare_effects(slot, &block.accounts);
        let outcome = shared
            .apply_effects(slot, effects, std::future::ready(true))
            .await;
        shared
            .pass(&mut chain, block.header, block.cleanup_keys, outcome)
            .await;
    }
    chain.tip = Some(Tip {
        slot: target,
        blockhash: hole.lowest_held.parent_blockhash.clone(),
    });
    // Late copies of hole slots: the snapshot rows already stand for them.
    let above = chain.held.split_off(&(target + 1));
    let dropped = std::mem::replace(&mut chain.held, above);
    chain.repairing = false;
    tracing::warn!(
        target: "advancer",
        "Repaired slots {}..={} in {:.1} s: {} slots had accounts, {} late held blocks dropped; publishing resumes at slot {}",
        hole.tip + 1,
        target,
        started.elapsed().as_secs_f64(),
        filled_count,
        dropped.values().map(Vec::len).sum::<usize>(),
        snapshot_slot
    );
    shared.advance(&mut chain).await;
    Ok(())
}

/// Fetches a snapshot pair whose incremental snapshot covers `target_slot`, retrying up to
/// `max_attempts` times.
async fn fetch_covering_pair(
    tracker_endpoint: &str,
    target_slot: u64,
    max_attempts: u32,
) -> anyhow::Result<SnapshotPair> {
    let mut attempt = 0;
    loop {
        attempt += 1;
        let pair = tokio::time::timeout(
            Duration::from_secs(60),
            cloudbreak_snapshot::sidecar::get_snapshot_data(
                tracker_endpoint,
                Some(target_slot),
                true,
                true,
            ),
        )
        .await;
        match pair {
            Ok(Ok(pair)) => return Ok(pair),
            failed if attempt >= max_attempts => {
                anyhow::bail!(
                    "no snapshot covers slot {target_slot} after {attempt} attempts: {failed:?}"
                );
            }
            failed => {
                tracing::warn!(
                    target: "advancer",
                    "No snapshot covers slot {} yet (attempt {}/{}): {:?}",
                    target_slot,
                    attempt,
                    max_attempts,
                    failed
                );
                tokio::time::sleep(SNAPSHOT_RETRY_WAIT).await;
            }
        }
    }
}

/// Spawns the download and processing of the pair's incremental snapshot. Emits a block on the
/// returned channel for every slot in `hole_slots` that has accounts in the snapshot.
#[allow(clippy::type_complexity)]
fn download_and_process_hole(
    snapshot_pair: SnapshotPair,
    config: SnapshotConfig,
    hole_slots: Vec<u64>,
) -> anyhow::Result<(
    JoinHandle<anyhow::Result<()>>,
    Receiver<SubscribeUpdateBlock>,
)> {
    let (tx, rx) = tokio::sync::mpsc::channel::<SubscribeUpdateBlock>(100);
    let incremental_snapshot_data = snapshot_pair
        .incremental_snapshot
        .ok_or_else(|| anyhow::anyhow!("No incremental snapshot available"))?;

    // A timestamped directory, so two repairs for the same slot never collide on disk.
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
            hole_slots,
            tx,
        )
        .await?;

        Ok(())
    });

    Ok((handle, rx))
}
