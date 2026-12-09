// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

use std::sync::Arc;

use cloudbreak_core::IndexConfig;
use sea_orm::DatabaseConnection;
use tokio::sync::watch;
use yellowstone_grpc_proto::{geyser::CommitmentLevel, prelude::UnixTimestamp};

use crate::modules::health::ServiceHealth;
use crate::{db_queries, metrics};

/// The published confirmed and finalized watermarks. The only writer of the `slots` rows.
#[derive(Clone)]
pub struct Watermarks {
    db: DatabaseConnection,
    config: IndexConfig,
    pub health: ServiceHealth,
    confirmed: Arc<watch::Sender<u64>>,
}

impl Watermarks {
    pub fn new(db: DatabaseConnection, config: IndexConfig, health: ServiceHealth) -> Self {
        Self {
            db,
            config,
            health,
            confirmed: Arc::new(watch::channel(0).0),
        }
    }

    /// Watches the published confirmed watermark.
    pub fn subscribe_confirmed(&self) -> watch::Receiver<u64> {
        self.confirmed.subscribe()
    }

    pub fn confirmed(&self) -> u64 {
        *self.confirmed.borrow()
    }

    /// Publishes `slot` as confirmed. Every row of every block up to it is written.
    pub async fn publish_confirmed(
        &self,
        slot: u64,
        block_time: Option<UnixTimestamp>,
        blockhash: &str,
    ) {
        db_queries::insert_slot(
            slot,
            block_time,
            Some(blockhash),
            CommitmentLevel::Confirmed,
            self.health.is_healthy(),
            &self.db,
            &self.config,
        )
        .await;
        metrics::WATERMARK_SLOT
            .with_label_values(&["confirmed"])
            .set(slot as i64);
        self.confirmed.send_replace(slot);
    }

    /// Publishes `slot` as finalized. The finalizer never passes the confirmed watermark.
    pub async fn publish_finalized(&self, slot: u64, block_time: Option<UnixTimestamp>) {
        db_queries::insert_slot(
            slot,
            block_time,
            None,
            CommitmentLevel::Finalized,
            self.health.is_healthy(),
            &self.db,
            &self.config,
        )
        .await;
        metrics::WATERMARK_SLOT
            .with_label_values(&["finalized"])
            .set(slot as i64);
    }
}
