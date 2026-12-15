// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! Clean stop on SIGTERM or SIGINT. The signal sets the cancel flag, the main loop returns at the
//! next block boundary, and [`stop`] lets the background writers finish before the exit.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use cloudbreak_core::modules::mint_cache::MintCache;
use sea_orm::{ConnectionTrait, DatabaseConnection};
use tokio::signal::unix::{SignalKind, signal};

use crate::modules::cleanup::CleanupHandle;

/// Sets `cancel` on the first SIGTERM or SIGINT.
pub fn spawn_signal_listener(cancel: Arc<AtomicBool>) -> std::io::Result<()> {
    let mut sigterm = signal(SignalKind::terminate())?;
    let mut sigint = signal(SignalKind::interrupt())?;
    tokio::spawn(async move {
        tokio::select! {
            _ = sigterm.recv() => tracing::warn!("SIGTERM received, stopping at the next block"),
            _ = sigint.recv() => tracing::warn!("SIGINT received, stopping at the next block"),
        }
        cancel.store(true, Ordering::SeqCst);
    });
    Ok(())
}

/// Waits for the running cleanup drain, writes the pending mint cache rows and checkpoints.
pub async fn stop(
    cleanup: &CleanupHandle,
    mint_cache: &MintCache,
    db: &DatabaseConnection,
    query_timeout_secs: u64,
) {
    cleanup.wait_idle().await;
    mint_cache
        .indexer()
        .flush_and_wait(db, query_timeout_secs)
        .await;
    if let Err(error) = db.execute_unprepared("CHECKPOINT").await {
        tracing::warn!("CHECKPOINT before the stop failed: {error}");
    }
    tracing::info!("indexer stopped cleanly");
}
