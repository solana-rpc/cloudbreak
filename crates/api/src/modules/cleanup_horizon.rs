// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! The cleanup horizon check. The indexer commits `cleanup_horizon.h` before each cleanup drain,
//! so a read whose Postgres snapshot shows `h` at or below its slot bound sees no delete of a
//! version it needs. A single-statement read selects `h` as a column of its own statement.
//! `cleanup-horizon` selects off, observe or enforce. See "Slot bound and cleanup window" in README.

use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use cloudbreak_core::CleanupHorizonMode;
use sea_orm::sqlx::{Row, postgres::PgRow};
use solana_commitment_config::CommitmentLevel;

use crate::error::RpcError;
use crate::http::CloudbreakRpcState;
use crate::metrics;
use crate::slot_syncronizer::SlotSyncronizerData;

/// The longest a read waits for the slot syncronizer to reach the horizon.
pub const WAIT_LIMIT: Duration = Duration::from_secs(1);

/// How often a waiting read looks at the slot syncronizer again.
const WAIT_STEP: Duration = Duration::from_millis(2);

/// The column that carries `h` in a single-statement read.
pub const HORIZON_COLUMN: &str = "cleanup_horizon";

/// What a read does after its horizon check.
#[derive(Debug, PartialEq, Eq)]
pub enum HorizonVerdict {
    Serve,
    /// Read once more at the bound the slot syncronizer holds now.
    Retry,
}

/// The horizon checks of one request. It retries at most once.
pub struct HorizonCheck {
    mode: CleanupHorizonMode,
    method: &'static str,
    commitment: CommitmentLevel,
    retried: bool,
}

impl HorizonCheck {
    /// `method` is the metric label. `commitment` is the one the read takes its bound at.
    pub fn new(
        state: &CloudbreakRpcState,
        method: &'static str,
        commitment: CommitmentLevel,
    ) -> Self {
        Self {
            mode: state.cleanup_horizon,
            method,
            commitment,
            retried: false,
        }
    }

    pub fn is_off(&self) -> bool {
        self.mode == CleanupHorizonMode::Off
    }

    /// `horizon` is `h` from the read's snapshot and `slot_bound` the bound the read used.
    pub async fn check(
        &mut self,
        state: &CloudbreakRpcState,
        horizon: u64,
        slot_bound: u64,
    ) -> Result<HorizonVerdict, RpcError> {
        if self.is_off() {
            return Ok(HorizonVerdict::Serve);
        }
        if horizon <= slot_bound {
            self.count(if self.retried { "retried_ok" } else { "ok" });
            return Ok(HorizonVerdict::Serve);
        }
        let slots = state.slot_syncronizer_data.clone();
        if self.mode == CleanupHorizonMode::Observe {
            // Waits off the request, to count what enforce would have done.
            let (method, commitment) = (self.method, self.commitment);
            tokio::spawn(async move {
                let reached = wait_for_slot(slots, commitment, horizon).await;
                count(method, if reached { "retried_ok" } else { "unavailable" });
            });
            return Ok(HorizonVerdict::Serve);
        }
        if !self.retried && wait_for_slot(slots, self.commitment, horizon).await {
            self.retried = true;
            return Ok(HorizonVerdict::Retry);
        }
        tracing::warn!(
            "{}: cleanup horizon {} is above the slot bound {}",
            self.method,
            horizon,
            slot_bound
        );
        self.count("unavailable");
        Err(state.node_unhealthy())
    }

    fn count(&self, result: &str) {
        count(self.method, result);
    }
}

fn count(method: &str, result: &str) {
    metrics::CLOUDBREAK_API_HORIZON_CHECKS_TOTAL
        .with_label_values(&[method, result])
        .inc();
}

/// Waits up to [`WAIT_LIMIT`] for the slot at `commitment` to reach `slot` and says if it did.
/// Without the slot syncronizer the next read takes its bound from the `slots` row, which the
/// indexer writes before it raises the horizon, so there is nothing to wait for.
async fn wait_for_slot(
    slots: Option<Arc<RwLock<SlotSyncronizerData>>>,
    commitment: CommitmentLevel,
    slot: u64,
) -> bool {
    let started = Instant::now();
    let reached = match slots {
        None => true,
        Some(slots) => loop {
            let current = slots
                .read()
                .expect("Failed to read slot syncronizer data")
                .get_slot_for_commitment(commitment);
            if current >= slot {
                break true;
            }
            if started.elapsed() >= WAIT_LIMIT {
                break false;
            }
            tokio::time::sleep(WAIT_STEP).await;
        },
    };
    metrics::CLOUDBREAK_API_HORIZON_WAIT_US.observe(started.elapsed().as_micros() as f64);
    reached
}

/// `h` from the [`HORIZON_COLUMN`] of a single-statement read.
pub fn horizon_column(row: &PgRow) -> Result<u64, RpcError> {
    row.try_get::<i64, _>(HORIZON_COLUMN)
        .map(|horizon| horizon as u64)
        .map_err(|e| {
            tracing::error!("missing {HORIZON_COLUMN} column: {e}");
            RpcError::InternalError
        })
}
