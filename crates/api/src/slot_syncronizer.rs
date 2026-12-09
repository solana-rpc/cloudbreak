// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! Keeps the confirmed and finalized slots and the service health in memory. The `slots_notify`
//! trigger sends every real change of a `slots` row on [`SLOTS_CHANNEL`]; this thread applies it.
//! A lost connection, a bad payload or [`IDLE_TIMEOUT`] without a notification panics.
//! With `[processed-accounts]` enabled it also publishes the processed [`Anchor`]. With
//! `[mint-cache]` or the gPA cache gRPC feed it applies their changes before publishing the slot.

use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use cloudbreak_core::ApiConfig;
use cloudbreak_core::modules::mint_cache::MintCache;
use cloudbreak_core::modules::processed::Anchor;
use cloudbreak_core::utils::secret::redact_password;
use sea_orm::sqlx::postgres::PgListener;
use serde::Deserialize;
use solana_commitment_config::CommitmentLevel;
use tokio::sync::{oneshot, watch};

use crate::metrics;
use crate::modules::cache::feed::GpaFeed;

/// The channel the `slots_notify` trigger sends on.
pub const SLOTS_CHANNEL: &str = "cloudbreak_slots";
/// `slots.commitment` values, as the indexer writes them.
const COMMITMENT_CONFIRMED: i32 = 1;
const COMMITMENT_FINALIZED: i32 = 2;
/// Slots move every ~200 ms, so this much silence means the listener or the indexer is stuck.
const IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// Data structure to store the confirmed and finalized slots from the slot data
///  syncronizer background task
#[derive(Clone, Default, Debug)]
pub struct SlotSyncronizerData {
    pub confirmed_slot: SlotData,
    pub finalized_slot: SlotData,
    /// Denormalised service health (mirrors the `slots.health` column). Defaults
    /// to `false` (unhealthy) until the first successful sync populates it.
    pub healthy: bool,
}

impl SlotSyncronizerData {
    pub fn is_healthy(&self) -> bool {
        self.healthy
    }

    /// Read this bound after the query's connection is acquired. The indexer's
    /// `cleanup-delay-slots` covers the lag. See "Slot bound and cleanup window" in the README.
    pub fn get_slot_for_commitment(&self, commitment: CommitmentLevel) -> u64 {
        match commitment {
            CommitmentLevel::Finalized => self.finalized_slot.slot,
            CommitmentLevel::Confirmed => self.confirmed_slot.slot,
            CommitmentLevel::Processed => self.confirmed_slot.slot,
        }
    }

    pub fn get_block_time_for_commitment(&self, commitment: CommitmentLevel) -> i64 {
        match commitment {
            CommitmentLevel::Finalized => self.finalized_slot.block_time,
            CommitmentLevel::Confirmed => self.confirmed_slot.block_time,
            CommitmentLevel::Processed => self.confirmed_slot.block_time,
        }
    }
}

#[derive(Clone, Default, Debug)]
pub struct SlotData {
    pub slot: u64,
    pub block_time: i64,
}

/// One `slots` row, from a notification payload.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct SlotRow {
    pub commitment: i32,
    pub slot: i64,
    pub block_time: i64,
    pub health: bool,
    /// Set on the confirmed row only.
    pub blockhash: Option<String>,
    /// Postgres wall clock in unix microseconds when the trigger ran. Absent from triggers
    /// created before this field existed.
    #[serde(default)]
    pub written_at_us: Option<i64>,
}

/// Starts the slot syncronizer, or returns `None` when `[slot-syncronizer]` is disabled.
/// The receiver resolves only when the thread ends, which it does only by panicking: treat it as fatal.
pub fn start_slot_syncronizer(
    config: &ApiConfig,
    anchor_tx: watch::Sender<Option<Anchor>>,
    mint_cache: MintCache,
    gpa_feed: GpaFeed,
) -> Option<(oneshot::Receiver<()>, Arc<RwLock<SlotSyncronizerData>>)> {
    if !config.slot_syncronizer.enabled {
        return None;
    }

    let data = Arc::new(RwLock::new(SlotSyncronizerData::default()));
    let anchor_tx = config.processed_accounts_enabled().then_some(anchor_tx);
    let url = config.database.url.expose().clone();
    let (alive_tx, alive_rx) = oneshot::channel();
    // Own thread, runtime and connection
    std::thread::Builder::new()
        .name("slot-syncronizer".to_string())
        .spawn({
            let data = data.clone();
            move || {
                // Dropped when the thread ends, which resolves the caller's receiver.
                let _alive = alive_tx;
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("slot syncronizer: failed to build its runtime")
                    .block_on(run(&url, data, anchor_tx, mint_cache, gpa_feed));
            }
        })
        .expect("slot syncronizer: failed to spawn its thread");

    Some((alive_rx, data))
}

/// Listens on [`SLOTS_CHANNEL`] and applies each notification. Until the first one arrives the
/// slots are 0 and the node reads as unhealthy.
async fn run(
    url: &str,
    data: Arc<RwLock<SlotSyncronizerData>>,
    anchor_tx: Option<watch::Sender<Option<Anchor>>>,
    mint_cache: MintCache,
    gpa_feed: GpaFeed,
) {
    // sqlx can copy the connection string, password included, into its error.
    let mut listener = PgListener::connect(url).await.unwrap_or_else(|err| {
        panic!(
            "slot syncronizer: failed to connect the listener: {}",
            redact_password(&err.to_string(), url)
        )
    });
    listener
        .listen(SLOTS_CHANNEL)
        .await
        .expect("slot syncronizer: LISTEN failed");
    tracing::info!(target: "slot_syncronizer", "Listening on {SLOTS_CHANNEL}");

    loop {
        // `Ok(None)` means the connection dropped and notifications were lost.
        let notification = tokio::time::timeout(IDLE_TIMEOUT, listener.try_recv())
            .await
            .unwrap_or_else(|_| {
                panic!("slot syncronizer: no slot notification for {IDLE_TIMEOUT:?}")
            })
            .expect("slot syncronizer: listener error")
            .expect("slot syncronizer: listener connection lost");
        let row: SlotRow = serde_json::from_str(notification.payload()).unwrap_or_else(|e| {
            panic!(
                "slot syncronizer: bad {SLOTS_CHANNEL} payload {:?}: {e}",
                notification.payload()
            )
        });
        // The cache must hold a slot's mint changes before a request can pick that slot.
        if mint_cache.is_enabled() && confirmed_advance(&data, &row) {
            mint_cache
                .api()
                .on_confirmed(row.slot as u64, row.blockhash.as_deref(), row.health);
        }
        // The fed gPA queries must hold a slot before a request can pick that slot.
        if gpa_feed.is_enabled() && slot_advance(&data, &row) {
            let (feed, row) = (gpa_feed.clone(), row.clone());
            let commitment = if row.commitment == COMMITMENT_CONFIRMED {
                "confirmed"
            } else {
                "finalized"
            };
            let started = std::time::Instant::now();
            tokio::task::spawn_blocking(move || match row.commitment {
                COMMITMENT_CONFIRMED => {
                    feed.on_confirmed(row.slot as u64, row.blockhash.as_deref(), row.health)
                }
                _ => feed.on_finalized(row.slot as u64),
            })
            .await
            .expect("slot syncronizer: gpa cache feed update panicked");
            crate::modules::cache::feed::observe_phase(commitment, "gate", started.elapsed());
        }
        apply(&data, anchor_tx.as_ref(), &row);
        record_notify_delay(&row);
    }
}

/// Records the time from the trigger's `written_at_us` until the row is applied. A missing
/// timestamp or a negative delay (a clock step) is not recorded.
fn record_notify_delay(row: &SlotRow) {
    let Some(written_at_us) = row.written_at_us else {
        return;
    };
    let commitment = if row.commitment == COMMITMENT_CONFIRMED {
        "confirmed"
    } else {
        "finalized"
    };
    let now_us = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as i64;
    let delay_us = now_us - written_at_us;
    if delay_us >= 0 {
        metrics::CLOUDBREAK_API_SLOT_NOTIFY_DELAY_US
            .with_label_values(&[commitment])
            .observe(delay_us as f64);
    }
}

fn confirmed_advance(data: &RwLock<SlotSyncronizerData>, row: &SlotRow) -> bool {
    row.commitment == COMMITMENT_CONFIRMED
        && row.slot as u64
            > data
                .read()
                .expect("Failed to lock slot data")
                .confirmed_slot
                .slot
}

/// True when the row moves its commitment's slot forward.
fn slot_advance(data: &RwLock<SlotSyncronizerData>, row: &SlotRow) -> bool {
    let data = data.read().expect("Failed to lock slot data");
    let current = match row.commitment {
        COMMITMENT_CONFIRMED => data.confirmed_slot.slot,
        COMMITMENT_FINALIZED => data.finalized_slot.slot,
        _ => return false,
    };
    row.slot as u64 > current
}

/// Applies one row. Slots never move backwards. A confirmed advance publishes the anchor.
fn apply(
    data: &RwLock<SlotSyncronizerData>,
    anchor_tx: Option<&watch::Sender<Option<Anchor>>>,
    row: &SlotRow,
) {
    let slot = row.slot as u64;
    let advanced = {
        let mut data = data.write().expect("Failed to lock slot data");
        data.healthy = row.health;
        let current = match row.commitment {
            COMMITMENT_CONFIRMED => &mut data.confirmed_slot,
            COMMITMENT_FINALIZED => &mut data.finalized_slot,
            other => panic!("slot syncronizer: unknown commitment {other}"),
        };
        let advanced = slot > current.slot;
        if advanced {
            *current = SlotData {
                slot,
                block_time: row.block_time,
            };
        }
        advanced
    };

    if advanced
        && row.commitment == COMMITMENT_CONFIRMED
        && let Some(anchor_tx) = anchor_tx
    {
        let confirmed_blockhash = row
            .blockhash
            .clone()
            .unwrap_or_else(|| panic!("slot syncronizer: confirmed slot {slot} has no blockhash"));
        anchor_tx.send_replace(Some(Anchor {
            confirmed_slot: slot,
            confirmed_blockhash,
        }));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(commitment: i32, slot: i64, health: bool, blockhash: Option<&str>) -> SlotRow {
        SlotRow {
            commitment,
            slot,
            block_time: slot * 10,
            health,
            blockhash: blockhash.map(str::to_string),
            written_at_us: Some(slot * 1_000),
        }
    }

    fn data() -> RwLock<SlotSyncronizerData> {
        RwLock::new(SlotSyncronizerData::default())
    }

    #[test]
    fn payload_parses_with_and_without_blockhash() {
        let row: SlotRow = serde_json::from_str(
            r#"{"commitment":1,"slot":100,"block_time":1000,"health":true,"blockhash":"abc","written_at_us":100000}"#,
        )
        .unwrap();
        assert_eq!(row, self::row(1, 100, true, Some("abc")));
        let row: SlotRow = serde_json::from_str(
            r#"{"commitment":2,"slot":90,"block_time":900,"health":false,"blockhash":null,"written_at_us":90000}"#,
        )
        .unwrap();
        assert_eq!(row, self::row(2, 90, false, None));
    }

    #[test]
    fn payload_parses_without_written_at_us() {
        let row: SlotRow = serde_json::from_str(
            r#"{"commitment":1,"slot":100,"block_time":1000,"health":true,"blockhash":"abc"}"#,
        )
        .unwrap();
        assert_eq!(row.written_at_us, None);
        assert_eq!(row.slot, 100);
    }

    #[test]
    fn slots_only_move_forward_and_health_follows_the_latest_row() {
        let data = data();
        apply(&data, None, &row(1, 100, true, Some("h100")));
        apply(&data, None, &row(1, 99, false, Some("h99")));
        apply(&data, None, &row(2, 80, false, None));
        let data = data.read().unwrap().clone();
        assert_eq!(data.confirmed_slot.slot, 100);
        assert_eq!(data.confirmed_slot.block_time, 1000);
        assert_eq!(data.finalized_slot.slot, 80);
        assert!(!data.healthy);
    }

    #[test]
    fn a_confirmed_advance_publishes_the_anchor() {
        let data = data();
        let (anchor_tx, mut anchor_rx) = watch::channel(None);
        apply(&data, Some(&anchor_tx), &row(1, 100, true, Some("h100")));
        assert_eq!(
            anchor_rx.borrow_and_update().clone(),
            Some(Anchor {
                confirmed_slot: 100,
                confirmed_blockhash: "h100".to_string()
            })
        );

        apply(&data, Some(&anchor_tx), &row(1, 99, true, Some("h99")));
        apply(&data, Some(&anchor_tx), &row(2, 101, true, None));
        assert!(!anchor_rx.has_changed().unwrap());
    }

    #[test]
    #[should_panic(expected = "has no blockhash")]
    fn a_confirmed_advance_without_blockhash_panics_when_the_anchor_is_needed() {
        let (anchor_tx, _anchor_rx) = watch::channel(None);
        apply(&data(), Some(&anchor_tx), &row(1, 100, true, None));
    }

    #[test]
    #[should_panic(expected = "unknown commitment")]
    fn an_unknown_commitment_panics() {
        apply(&data(), None, &row(0, 100, true, None));
    }
}
