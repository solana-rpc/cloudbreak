// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! The cleanup horizon check. The indexer commits `cleanup_horizon.h` before each cleanup drain,
//! so a read whose Postgres snapshot shows `h` at or below its slot bound sees no delete of a
//! version it needs. A single-statement read selects `h` in its own statement, a multi-statement
//! read opens a [`SlotSnapshot`]. See "Slot bound and cleanup window" in the README.

use std::fmt::Write;
use std::ops::{Deref, DerefMut};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use cloudbreak_core::CleanupHorizonMode;
use sea_orm::sqlx::{
    self, PgConnection, Postgres, Row, Transaction, pool::PoolConnection, postgres::PgRow,
};
use solana_commitment_config::CommitmentLevel;
use tokio::time::timeout;
use tracing::Instrument;

use crate::error::RpcError;
use crate::http::CloudbreakRpcState;
use crate::metrics;
use crate::slot_syncronizer::SlotSyncronizerData;

/// The longest a read waits for the slot syncronizer to reach the horizon.
const WAIT_LIMIT: Duration = Duration::from_secs(1);

/// How often a waiting read looks at the slot syncronizer again.
const WAIT_STEP: Duration = Duration::from_millis(2);

/// The column that carries `h` in a single-statement read.
const HORIZON_COLUMN: &str = "cleanup_horizon";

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

/// Waits up to [`WAIT_LIMIT`] for the slot at `commitment` to reach `slot`. Without the slot
/// syncronizer the bound comes from the `slots` row, which never trails the horizon.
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

/// A pooled connection and the slot bound its statements share. Outside `off` the connection runs
/// a repeatable-read, read-only transaction whose horizon was checked against the bound.
pub struct SlotSnapshot {
    conn: SnapshotConnection,
    pub slot: u64,
    pub block_time: i64,
    /// The `pg_export_snapshot()` id, when [`SlotSnapshot::open`] was asked to export it.
    pub exported: Option<String>,
}

enum SnapshotConnection {
    Pooled(PoolConnection<Postgres>),
    Transaction(Transaction<'static, Postgres>),
}

impl SlotSnapshot {
    /// Acquires, opens the transaction with `settings` as `SET LOCAL`, reads the bound, then `h`
    /// as the snapshot's first query. `off` with no `settings` opens no transaction.
    pub async fn open(
        state: &CloudbreakRpcState,
        method: &'static str,
        commitment: CommitmentLevel,
        settings: &[(&'static str, String)],
        export: bool,
    ) -> Result<Self, RpcError> {
        let mut check = HorizonCheck::new(state, method, commitment);
        loop {
            let pooled = state.acquire().await?;
            let mut conn = if check.is_off() && settings.is_empty() {
                SnapshotConnection::Pooled(pooled)
            } else {
                let begin = begin_sql(!check.is_off(), state.queries_timeout, settings);
                let transaction = Transaction::begin(pooled, Some(begin.into()))
                    .await
                    .map_err(|e| {
                        tracing::error!("{method}: BEGIN failed: {e}");
                        RpcError::InternalError
                    })?;
                SnapshotConnection::Transaction(transaction)
            };
            let (slot, block_time) = state
                .latest_slot_and_block_time_on(commitment, &mut conn)
                .await?;
            if check.is_off() {
                return Ok(Self {
                    conn,
                    slot,
                    block_time,
                    exported: None,
                });
            }
            let (horizon, exported) =
                read_horizon(&mut conn, state.queries_timeout, export).await?;
            if check.check(state, horizon, slot).await? == HorizonVerdict::Serve {
                return Ok(Self {
                    conn,
                    slot,
                    block_time,
                    exported,
                });
            }
        }
    }
}

/// Opens a read-only transaction in the snapshot another transaction exported. That one must
/// still be open. Its reads share that snapshot's bound and checked horizon.
pub async fn import_snapshot(
    state: &CloudbreakRpcState,
    exported: &str,
) -> Result<Transaction<'static, Postgres>, RpcError> {
    let pooled = state.acquire().await?;
    let begin = format!(
        "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET TRANSACTION SNAPSHOT '{}'; \
         SET LOCAL idle_in_transaction_session_timeout = {}",
        exported.replace('\'', "''"),
        state.queries_timeout.as_millis().max(1)
    );
    Transaction::begin(pooled, Some(begin.into()))
        .await
        .map_err(|e| {
            tracing::error!("importing snapshot {exported} failed: {e}");
            RpcError::InternalError
        })
}

impl Deref for SnapshotConnection {
    type Target = PgConnection;

    fn deref(&self) -> &PgConnection {
        match self {
            Self::Pooled(conn) => conn,
            Self::Transaction(transaction) => transaction,
        }
    }
}

impl DerefMut for SnapshotConnection {
    fn deref_mut(&mut self) -> &mut PgConnection {
        match self {
            Self::Pooled(conn) => conn,
            Self::Transaction(transaction) => transaction,
        }
    }
}

impl Deref for SlotSnapshot {
    type Target = PgConnection;

    fn deref(&self) -> &PgConnection {
        &self.conn
    }
}

impl DerefMut for SlotSnapshot {
    fn deref_mut(&mut self) -> &mut PgConnection {
        &mut self.conn
    }
}

/// The `BEGIN` of a snapshot. `idle_in_transaction_session_timeout` ends a transaction a lost
/// request leaves idle. SET takes no snapshot, so the snapshot starts at the first query.
fn begin_sql(
    repeatable_read: bool,
    idle_timeout: Duration,
    settings: &[(&'static str, String)],
) -> String {
    let mut sql = String::from(if repeatable_read {
        "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY"
    } else {
        "BEGIN"
    });
    let _ = write!(
        sql,
        "; SET LOCAL idle_in_transaction_session_timeout = {}",
        idle_timeout.as_millis().max(1)
    );
    for (name, value) in settings {
        let _ = write!(sql, "; SET LOCAL {name} = '{}'", value.replace('\'', "''"));
    }
    sql
}

/// `h`, and the exported snapshot id when `export` is set.
async fn read_horizon(
    conn: &mut PgConnection,
    query_timeout: Duration,
    export: bool,
) -> Result<(u64, Option<String>), RpcError> {
    let sql = if export {
        "SELECT h, pg_export_snapshot() FROM cleanup_horizon"
    } else {
        "SELECT h, NULL::text FROM cleanup_horizon"
    };
    let (horizon, exported): (i64, Option<String>) = timeout(
        query_timeout,
        sqlx::query_as(sql)
            .fetch_one(conn)
            .instrument(tracing::info_span!("cleanup_horizon_db")),
    )
    .await
    .map_err(|_elapsed| {
        tracing::error!("cleanup horizon query timed out");
        RpcError::InternalError
    })?
    .map_err(|e| {
        tracing::error!("cleanup horizon query error: {e}");
        RpcError::InternalError
    })?;
    Ok((horizon as u64, exported))
}
