// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! The `[warm-restart]` startup: keeps the database when the resume point allows it, rewinds it
//! to that point and seeds the trackers from it. Any other outcome on a kept database exits with
//! [`EXIT_COLD`], and the job script rebuilds the schema.

use std::fmt::Display;
use std::time::{Duration, Instant};

use anyhow::Context;
use cloudbreak_core::IndexConfig;
use cloudbreak_core::modules::grpc::{confirmed_slot, replay_first_available};
use cloudbreak_core::modules::supply::load_total_at;
use cloudbreak_core::modules::warm_restart::{
    ExportedSnapshot, ResumePoint, WarmRestart, rewind_mints,
};
use cloudbreak_snapshot::sidecar::get_snapshot_data;
use sea_orm::{
    ConnectionTrait, DatabaseBackend, DatabaseConnection, DbErr, Statement, TransactionTrait, Value,
};

use crate::indexer::IndexerState;
use crate::metrics;
use crate::modules::health::HealthReason;

/// The exit code that asks the job script to drop the schema, migrate and start again.
pub const EXIT_COLD: i32 = 75;

/// How long a replay start looks for a snapshot pair that could repair a refused replay.
const PAIR_CHECK: Duration = Duration::from_secs(30);
/// How often the warm start checks whether the node caught up.
const CATCH_UP_POLL: Duration = Duration::from_secs(1);

/// How the stream continues after the resume point.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Mode {
    /// The gRPC server replays from the slot after the resume point.
    Replay,
    /// The stream starts at the tip and the gap repair fills the rest from an incremental snapshot.
    Incremental,
}

/// A warm start whose database is already rewound to the resume point.
pub struct WarmStart {
    resume_slot: u64,
    /// The hash of the block at the resume point, empty when it is no longer kept.
    blockhash: String,
    supply_total: Option<u64>,
    mints_slot: u64,
    mode: Mode,
    replay_margin_slots: u64,
    has_pair: bool,
    /// The confirmed tip when the warm start began; the node is caught up past it.
    tip: u64,
    snapshot: ExportedSnapshot,
}

impl WarmStart {
    /// Rewinds the database for a warm start, `None` for a cold load into an empty one, else exits.
    pub async fn choose(
        db: &DatabaseConnection,
        config: &IndexConfig,
        warm_restart: &WarmRestart,
    ) -> anyhow::Result<Option<Self>> {
        let point = if warm_restart.is_enabled() {
            ResumePoint::read(db).await?
        } else {
            None
        };
        let Some(point) = point else {
            if config.snapshot.is_some() && database_is_kept(db).await? {
                exit_cold(
                    warm_restart,
                    "the database is not empty and has no resume point",
                )
                .await;
            }
            return Ok(None);
        };
        if warm_restart.config_fingerprint() != Some(point.config_fingerprint.as_str()) {
            exit_cold(warm_restart, "the indexer config changed").await;
        }
        let resume_slot = point.resume_slot;

        let supply_total = if config.supply_enabled() {
            let total = load_total_at(db, resume_slot).await?;
            if total.is_none() {
                let oldest = query_slot(db, "SELECT MIN(slot) AS slot FROM supply").await?;
                exit_cold(
                    warm_restart,
                    format!("no supply row at the resume point {resume_slot}, oldest {oldest:?}"),
                )
                .await;
            }
            total
        } else {
            None
        };

        let mints_slot = match point.mints_slot {
            Some(slot) => Some(slot),
            None => query_slot(
                db,
                "SELECT mints_saved_slot AS slot FROM environment_info WHERE id = 1",
            )
            .await?
            .map(|slot| slot.min(resume_slot)),
        };
        if config.mint_cache_enabled() && mints_slot.is_none() {
            exit_cold(warm_restart, "the mints table was never complete").await;
        }
        // The mint and non-circulating seeds look up single accounts on both tables.
        if (config.mint_cache_enabled() || config.supply_enabled())
            && !has_pubkey_indexes(db).await?
        {
            exit_cold(warm_restart, "an account table has no index led by pubkey").await;
        }

        let settings = config
            .warm_restart
            .as_ref()
            .context("the [warm-restart] section is missing")?;
        let first_replay = replay_first_available(&config.grpc).await?;
        let replays = replay_covers(first_replay, resume_slot, settings.replay_margin_slots);
        let pair_wait = if replays {
            PAIR_CHECK
        } else {
            Duration::from_secs(settings.incremental_wait_secs)
        };
        let has_pair = has_snapshot_pair(config, resume_slot, pair_wait).await;
        let mode = match (replays, has_pair) {
            // The owner-map seed takes too long to then wait for a snapshot that may never come.
            (true, false) if config.accounts_owner_map_enabled => {
                exit_cold(
                    warm_restart,
                    "no snapshot pair could repair a refused replay",
                )
                .await
            }
            (true, _) => Mode::Replay,
            (false, true) => Mode::Incremental,
            (false, false) => {
                exit_cold(
                    warm_restart,
                    format!(
                        "neither a replay nor a snapshot pair covers slot {}",
                        resume_slot + 1
                    ),
                )
                .await
            }
        };
        let tip = confirmed_slot(&config.grpc).await?;
        let blockhash = blockhash_at(db, resume_slot).await?;

        rewind(db, resume_slot).await?;
        let snapshot = ExportedSnapshot::open(db).await?;
        tracing::info!(
            target: "warm_restart",
            resume_slot,
            ?mode,
            ?first_replay,
            has_pair,
            tip,
            "warm start: database rewound to the resume point"
        );
        Ok(Some(Self {
            resume_slot,
            blockhash,
            supply_total,
            mints_slot: mints_slot.unwrap_or(resume_slot),
            mode,
            replay_margin_slots: settings.replay_margin_slots,
            has_pair,
            tip,
            snapshot,
        }))
    }

    /// Seeds the startup state and the owner map, spawns the rest, returns the slot to resume from.
    pub async fn start(
        self,
        db: &DatabaseConnection,
        config: &IndexConfig,
        state: &IndexerState,
    ) -> Option<u64> {
        let warm_restart = &state.warm_restart;
        warm_restart.set_warm_starting(true);
        if let Some(total) = self.supply_total {
            state.supply_tracker.resume(self.resume_slot, total);
        }
        state
            .self_healing_state
            .resume_at(self.resume_slot, self.blockhash.clone());
        state.slot_finalizer.hold_for_warm_start();
        // Close masks and cleanup read the owner map from the first block on.
        if let Err(error) = state.accounts_owner_map.seed_from_db(&self.snapshot).await {
            exit_cold(
                warm_restart,
                format!("the owner-map seed failed: {error:#}"),
            )
            .await;
        }

        let mode = self.mode_after_seed(config, warm_restart).await;
        let resume_from = (mode == Mode::Replay).then_some(self.resume_slot + 1);
        tokio::spawn(self.finish(db.clone(), state.clone()));
        resume_from
    }

    /// The mode again after the owner-map seed, since the replay buffer moved on meanwhile.
    async fn mode_after_seed(&self, config: &IndexConfig, warm_restart: &WarmRestart) -> Mode {
        if self.mode == Mode::Incremental {
            return Mode::Incremental;
        }
        let first_replay = replay_first_available(&config.grpc)
            .await
            .unwrap_or_else(|error| {
                tracing::warn!(target: "warm_restart", "replay info failed: {error:#}");
                None
            });
        if replay_covers(first_replay, self.resume_slot, self.replay_margin_slots) {
            return Mode::Replay;
        }
        if !self.has_pair {
            exit_cold(warm_restart, "the replay no longer covers the resume point").await;
        }
        tracing::warn!(target: "warm_restart", ?first_replay, "the replay no longer covers the resume point, repairing from a snapshot");
        Mode::Incremental
    }

    /// Runs the tracker seeds, then clears `Startup` once the node caught up with the tip.
    async fn finish(self, db: DatabaseConnection, state: IndexerState) {
        let _guard = metrics::TokioTaskCounterGuard::new("warm_start");
        let started = Instant::now();
        let seeds = futures::future::try_join(
            state.non_circulating.seed_from_db(&db, &self.snapshot),
            state.mint_cache.indexer().seed_from_db(
                &db,
                &self.snapshot,
                self.resume_slot,
                self.mints_slot,
            ),
        )
        .await;
        drop(self.snapshot);
        if let Err(error) = seeds {
            exit_cold(
                &state.warm_restart,
                format!("a tracker seed failed: {error:#}"),
            )
            .await;
        }
        tracing::info!(target: "warm_restart", seconds = started.elapsed().as_secs_f64(), "warm start: trackers seeded");

        while state.slot_finalizer.is_held_for_warm_start()
            || state.self_healing_state.lowest_gap().is_some()
            || state.warm_restart.confirmed_slot() < self.tip
        {
            tokio::time::sleep(CATCH_UP_POLL).await;
        }
        state
            .updated_accounts_during_startup
            .health
            .remove_reason(HealthReason::Startup)
            .await;
        state.warm_restart.set_warm_starting(false);
        tracing::info!(target: "warm_restart", seconds = started.elapsed().as_secs_f64(), "warm start: caught up with the tip");
    }
}

/// Removes the resume point and exits with [`EXIT_COLD`], so the next start rebuilds the database.
pub async fn exit_cold(warm_restart: &WarmRestart, reason: impl Display) -> ! {
    tracing::error!(target: "warm_restart", "cold rebuild needed: {reason}");
    if let Err(error) = warm_restart.delete_resume_point().await {
        tracing::error!(target: "warm_restart", "deleting the resume point failed: {error}");
    }
    std::process::exit(EXIT_COLD)
}

/// Whether the gRPC replay buffer reaches `margin` slots below the slot after `resume_slot`.
fn replay_covers(first_replay: Option<u64>, resume_slot: u64, margin: u64) -> bool {
    first_replay.is_some_and(|first| first.saturating_add(margin) <= resume_slot + 1)
}

/// Whether the tracker lists within `wait` a pair based at or below `resume_slot` and above it.
async fn has_snapshot_pair(config: &IndexConfig, resume_slot: u64, wait: Duration) -> bool {
    let Some(snapshot) = &config.snapshot else {
        return false;
    };
    let pair = get_snapshot_data(
        &snapshot.tracker_endpoint.endpoint,
        Some(resume_slot + 1),
        false,
        true,
        Some(resume_slot),
    );
    match tokio::time::timeout(wait, pair).await {
        Ok(Ok(_)) => true,
        Ok(Err(error)) => {
            tracing::warn!(target: "warm_restart", "snapshot tracker failed: {error:#}");
            false
        }
        Err(_) => false,
    }
}

/// Deletes every row above the resume point, so the stream writes them again in order.
async fn rewind(db: &DatabaseConnection, resume_slot: u64) -> Result<(), DbErr> {
    let started = Instant::now();
    let txn = db.begin().await?;
    // The account delete scans the whole table.
    txn.execute_unprepared("SET LOCAL statement_timeout = 0")
        .await?;
    for table in ["accounts", "supply", "recent_blockhashes"] {
        txn.execute(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            format!("DELETE FROM {table} WHERE slot > $1"),
            [Value::from(resume_slot as i64)],
        ))
        .await?;
    }
    rewind_mints(&txn, resume_slot).await?;
    txn.commit().await?;
    tracing::info!(target: "warm_restart", seconds = started.elapsed().as_secs_f64(), "warm start: rows above the resume point deleted");
    Ok(())
}

/// Whether an earlier run left accounts or a finished snapshot load in the database.
async fn database_is_kept(db: &DatabaseConnection) -> Result<bool, DbErr> {
    query_bool(
        db,
        "SELECT EXISTS (SELECT 1 FROM accounts) OR EXISTS (SELECT 1 FROM snapshot_accounts) \
         OR EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = current_schema() \
                    AND indexname LIKE 'idx\\_snapshot\\_accounts\\_%') AS answer",
    )
    .await
}

/// Whether both account tables have a valid index whose first column is `pubkey`.
async fn has_pubkey_indexes(db: &DatabaseConnection) -> Result<bool, DbErr> {
    query_bool(
        db,
        "SELECT count(DISTINCT i.indrelid) = 2 AS answer FROM pg_index i \
         JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0] \
         WHERE i.indrelid IN ('accounts'::regclass, 'snapshot_accounts'::regclass) \
           AND a.attname = 'pubkey' AND i.indisvalid",
    )
    .await
}

/// The kept blockhash of `slot`, or empty.
async fn blockhash_at(db: &DatabaseConnection, slot: u64) -> Result<String, DbErr> {
    let row = db
        .query_one(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT blockhash FROM recent_blockhashes WHERE slot = $1",
            [Value::from(slot as i64)],
        ))
        .await?;
    row.map_or(Ok(String::new()), |row| row.try_get("", "blockhash"))
}

async fn query_bool(db: &DatabaseConnection, sql: &str) -> Result<bool, DbErr> {
    let row = db
        .query_one(Statement::from_string(DatabaseBackend::Postgres, sql))
        .await?;
    row.map_or(Ok(false), |row| row.try_get("", "answer"))
}

/// The `slot` column of the first row, `None` when there is no row or it is NULL.
async fn query_slot(db: &DatabaseConnection, sql: &str) -> Result<Option<u64>, DbErr> {
    let row = db
        .query_one(Statement::from_string(DatabaseBackend::Postgres, sql))
        .await?;
    let slot = match row {
        Some(row) => row.try_get::<Option<i64>>("", "slot")?,
        None => None,
    };
    Ok(slot.map(|slot| slot as u64))
}
