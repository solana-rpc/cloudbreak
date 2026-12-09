// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

use sea_orm::DatabaseConnection;
use std::sync::{Arc, Mutex};

use crate::{db_queries, metrics};

/// The node's health. Only `Serving` writes `healthy = true` to `service_health` and `slots.health`.
#[derive(Clone, Copy, PartialEq, Eq, Debug, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HealthState {
    /// The startup snapshot is still loading or its leftovers are not cleaned up yet.
    Rebuilding,
    /// The confirmed watermark follows the stream tip.
    Serving,
    /// The confirmed watermark lags the stream tip, or stopped while the tip moves.
    Behind,
}

impl HealthState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Rebuilding => "rebuilding",
            Self::Serving => "serving",
            Self::Behind => "behind",
        }
    }
}

struct HealthFlags {
    rebuilt: bool,
    behind: bool,
}

impl HealthFlags {
    fn state(&self) -> HealthState {
        match (self.rebuilt, self.behind) {
            (false, _) => HealthState::Rebuilding,
            (true, false) => HealthState::Serving,
            (true, true) => HealthState::Behind,
        }
    }
}

/// The node's [`HealthState`], written to the DB on every change of `healthy`.
#[derive(Clone)]
pub struct ServiceHealth {
    flags: Arc<Mutex<HealthFlags>>,
    db: DatabaseConnection,
}

impl ServiceHealth {
    /// Starts `Rebuilding`: every start loads the database from scratch.
    pub fn new(db: DatabaseConnection) -> Self {
        metrics::set_health_state(HealthState::Rebuilding);
        Self {
            flags: Arc::new(Mutex::new(HealthFlags {
                rebuilt: false,
                behind: false,
            })),
            db,
        }
    }

    pub fn state(&self) -> HealthState {
        self.flags.lock().expect("Failed to lock health").state()
    }

    /// Mirrors the value written to `service_health.healthy` and `slots.health`.
    pub fn is_healthy(&self) -> bool {
        self.state() == HealthState::Serving
    }

    /// Leaves `Rebuilding` once the startup snapshot is loaded and cleaned up.
    pub async fn set_rebuilt(&self) {
        self.update(|flags| flags.rebuilt = true).await;
    }

    pub async fn set_behind(&self, behind: bool) {
        self.update(|flags| flags.behind = behind).await;
    }

    async fn update(&self, change: impl FnOnce(&mut HealthFlags)) {
        let (before, after) = {
            let mut flags = self.flags.lock().expect("Failed to lock health");
            let before = flags.state();
            change(&mut flags);
            (before, flags.state())
        };
        if before == after {
            return;
        }
        tracing::warn!(target: "service_health", "Service health {:?} -> {:?}", before, after);
        metrics::set_health_state(after);
        if (before == HealthState::Serving) != (after == HealthState::Serving) {
            db_queries::update_service_health(&self.db, after == HealthState::Serving).await;
        }
    }
}
