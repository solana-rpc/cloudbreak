// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! Warm restart: the indexer keeps its database across restarts and resumes after the resume
//! point, the newest slot that cleanup may have deleted below. [`WarmRestart`] is the module's
//! handle. `persist.rs` holds the `resume_point` SQL that `cloudbreak-migration warm-check` shares,
//! and `snapshot.rs` the snapshot every warm seed reads.

mod persist;
mod snapshot;

pub use persist::{ResumePoint, clear_rolled_back_mints, fingerprint, rewind_mints};
pub use snapshot::{ExportedSnapshot, SEED_READERS, newest_row};

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use sea_orm::{DatabaseConnection, DbErr};

use crate::IndexConfig;
use crate::metrics::WARM_RESTART_RESUME_LAG_SLOTS;

struct Inner {
    db: DatabaseConnection,
    config_fingerprint: String,
    /// The last resume slot this process saved. 0 until the first save.
    resume_slot: AtomicU64,
}

/// The module's handle. Cheap-clone; the default is disabled and every call is a no-op.
#[derive(Clone, Default)]
pub struct WarmRestart(Option<Arc<Inner>>);

impl WarmRestart {
    /// The disabled handle when `[warm-restart]` is absent or off; check its requirements first.
    pub fn from_config(db: &DatabaseConnection, config: &IndexConfig) -> Self {
        if !config.warm_restart_enabled() {
            return Self::default();
        }
        Self(Some(Arc::new(Inner {
            db: db.clone(),
            config_fingerprint: persist::config_fingerprint(config),
            resume_slot: AtomicU64::new(0),
        })))
    }

    pub fn is_enabled(&self) -> bool {
        self.0.is_some()
    }

    /// The fingerprint of the indexer settings that a kept database depends on.
    pub fn config_fingerprint(&self) -> Option<&str> {
        self.0
            .as_ref()
            .map(|inner| inner.config_fingerprint.as_str())
    }

    /// Inserts the resume point, or raises it to `slot`. It never moves back.
    pub async fn save_resume_slot(&self, slot: u64, timeout: Duration) -> Result<(), DbErr> {
        let Some(inner) = &self.0 else {
            return Ok(());
        };
        persist::save_resume_slot(&inner.db, &inner.config_fingerprint, slot, timeout).await?;
        inner.resume_slot.fetch_max(slot, Ordering::Relaxed);
        Ok(())
    }

    /// Removes the resume point, so the next start is cold.
    pub async fn delete_resume_point(&self) -> Result<(), DbErr> {
        let Some(inner) = &self.0 else {
            return Ok(());
        };
        persist::delete_resume_point(&inner.db).await
    }

    /// Publishes how far the confirmed `slot` is ahead of the saved resume point.
    pub fn observe_confirmed(&self, slot: u64) {
        let Some(inner) = &self.0 else {
            return;
        };
        let resume_slot = inner.resume_slot.load(Ordering::Relaxed);
        if resume_slot > 0 {
            WARM_RESTART_RESUME_LAG_SLOTS.set(slot.saturating_sub(resume_slot) as i64);
        }
    }
}
