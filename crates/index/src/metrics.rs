// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

use std::sync::{Once, OnceLock};

use cloudbreak_core::IndexConfig;
pub use cloudbreak_core::metrics::{
    CURRENT_TOKIO_TASKS, GRPC_BUFFER_CHANNEL_SIZE_SENDER, GRPC_ERRORS, GRPC_TIMEOUT_ERRORS,
    GRPC_TOTAL_UPDATES_RECEIVED, LARGEST_ACCOUNTS_DB_ERRORS, LARGEST_ACCOUNTS_STALE_MINTS,
    MINT_CACHE_BLOCK_MICROSECONDS, MINT_CACHE_CHANGES_PER_BLOCK, MINT_CACHE_DB_WRITE_ERRORS_TOTAL,
    MINT_CACHE_ENTRIES, MINT_CACHE_STARTUP_SECONDS, MINT_CACHE_UNCHANGED_WRITES_TOTAL,
    NON_CIRCULATING_BLOCK_MICROSECONDS, NON_CIRCULATING_CHANGES_TOTAL, NON_CIRCULATING_MEMBERS,
    SUPPLY_BLOCK_MICROSECONDS, SUPPLY_CACHE_ENTRIES, SUPPLY_CACHE_HITS_TOTAL,
    SUPPLY_CACHE_MISSES_TOTAL, SUPPLY_DB_MICROSECONDS, SUPPLY_PROBE_MICROSECONDS,
    SUPPLY_SWEEP_MICROSECONDS, TokioTaskCounterGuard,
};
use prometheus::{
    Counter, Histogram, HistogramOpts, HistogramVec, IntCounterVec, IntGauge, IntGaugeVec, Opts,
    Registry,
};
use std::sync::LazyLock;
use tracing::error;

use crate::modules::health::HealthState;

pub static DB_ERRORS_THRESHOLD: OnceLock<f64> = OnceLock::new();

pub static METRICS_REGISTRY: LazyLock<Registry> = LazyLock::new(Registry::new);

pub static BLOCK_PROCESSING: LazyLock<HistogramVec> = LazyLock::new(|| {
    HistogramVec::new(
        HistogramOpts::new("cloudbreak_block_processing", "cloudbreak_block_processing").buckets(
            vec![
                0.01, // 10ms
                0.05, // 50ms
                0.1,  // 100ms
                0.15, // 150ms
                0.2,  // 200ms
                0.25, // 250ms
                0.3,  // 300ms
                0.35, // 350ms
                0.4,  // 400ms
                0.45, // 450ms
                0.5,  // 500ms
                1.0,  // 1s
                10.0, // 10s
            ],
        ),
        &["origin"],
    )
    .unwrap()
});

pub static CHUNK_PROCESSING: LazyLock<HistogramVec> = LazyLock::new(|| {
    HistogramVec::new(
        HistogramOpts::new("cloudbreak_chunk_processing", "cloudbreak_chunk_processing").buckets(
            vec![
                0.01, // 10ms
                0.05, // 50ms
                0.1,  // 100ms
                0.15, // 150ms
                0.2,  // 200ms
                0.25, // 250ms
                0.3,  // 300ms
                0.35, // 350ms
                0.4,  // 400ms
                0.45, // 450ms
                0.5,  // 500ms
                1.0,  // 1s
                10.0, // 10s
            ],
        ),
        &["origin"],
    )
    .unwrap()
});

pub static BLOCK_SIZE_HISTOGRAM: LazyLock<HistogramVec> = LazyLock::new(|| {
    HistogramVec::new(
        HistogramOpts::new("cloudbreak_block_size", "Size of blocks in bytes").buckets(vec![
            100_000.0,    // 100KB
            500_000.0,    // 500KB
            1_000_000.0,  // 1MB
            5_000_000.0,  // 5MB
            10_000_000.0, // 10MB
            15_000_000.0, // 15MB
            20_000_000.0, // 20MB
            30_000_000.0, // 30MB
        ]),
        &["origin"],
    )
    .expect("Failed to create block size histogram")
});

pub static CHUNK_SIZE_HISTOGRAM: LazyLock<HistogramVec> = LazyLock::new(|| {
    HistogramVec::new(
        HistogramOpts::new("cloudbreak_chunk_size", "Size of chunks in bytes").buckets(vec![
            50_000.0, // 50KB
            100_000.0,
            200_000.0,
            300_000.0,
            400_000.0,
            500_000.0,
            600_000.0,
            700_000.0,
            800_000.0,
            1_000_000.0,
            2_000_000.0, // 2MB
        ]),
        &["origin"],
    )
    .expect("Failed to create block size histogram")
});

pub static FINALIZE_SLOT: LazyLock<HistogramVec> = LazyLock::new(|| {
    HistogramVec::new(
        HistogramOpts::new("cloudbreak_finalize_slot", "cloudbreak_finalize_slot").buckets(vec![
            0.005, 0.01, // 10ms
            0.02, 0.025, 0.03, 0.04, 0.05, 0.075, 0.1, // 100ms
            0.15, 0.2, 0.25, 0.35, 0.5, 1.0, 10.0, 60.0,
        ]),
        &["origin"],
    )
    .unwrap()
});

pub static FINALIZE_SLOT_DELETED_ACCOUNTS: LazyLock<Histogram> = LazyLock::new(|| {
    Histogram::with_opts(
        HistogramOpts::new(
            "cloudbreak_finalize_slot_deleted_accounts",
            "cloudbreak_finalize_slot_deleted_accounts",
        )
        .buckets(vec![
            1.0, 10.0, 100.0, 300.0, 400.0, 500.0, 600.0, 700.0, 1000.0, 2000.0, 5000.0, 10000.0,
        ]),
    )
    .unwrap()
});

pub static NEW_ACCOUNTS_IN_SLOT_HISTOGRAM: LazyLock<HistogramVec> = LazyLock::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "cloudbreak_new_accounts_in_slot",
            "Number of brand new accounts in a slot",
        )
        .buckets(vec![
            100.0, 200.0, 300.0, 400.0, 500.0, 600.0, 700.0, 800.0, 900.0, 1000.0, 1100.0, 1200.0,
            1300.0, 1400.0, 1500.0,
        ]),
        &["origin"],
    )
    .expect("Failed to create block size histogram")
});

pub static GRPC_BUFFER_CHANNEL_SIZE_HISTOGRAM: LazyLock<HistogramVec> = LazyLock::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "cloudbreak_grpc_buffer_channel_size",
            "Size of the GRPC buffer channel",
        )
        .buckets(vec![
            1.0, 5.0, 10.0, 25.0, 50.0, 100.0, 200.0, 300.0, 400.0, 500.0, 600.0, 700.0, 800.0,
            900.0, 1000.0, 1100.0, 10_000.0,
        ]),
        &["origin"],
    )
    .expect("Failed to create block size histogram")
});

/// The confirmed and finalized watermarks the indexer published, by `commitment`.
pub static WATERMARK_SLOT: LazyLock<IntGaugeVec> = LazyLock::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "cloudbreak_watermark_slot",
            "Slot the indexer published as confirmed or finalized",
        ),
        &["commitment"],
    )
    .expect("Failed to create watermark slot gauge")
});

/// Blocks written above the confirmed watermark and waiting for a missing parent.
pub static WATERMARK_HELD_BLOCKS: LazyLock<IntGauge> = LazyLock::new(|| {
    IntGauge::new(
        "cloudbreak_watermark_held_blocks",
        "Blocks written above the confirmed watermark, waiting for a missing parent",
    )
    .expect("Failed to create watermark held blocks gauge")
});

/// Repair steps taken for a hole below held blocks, by `step`.
pub static WATERMARK_REPAIRS_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    IntCounterVec::new(
        Opts::new(
            "cloudbreak_watermark_repairs_total",
            "Repair steps taken for a hole in the confirmed chain",
        ),
        &["step"],
    )
    .expect("Failed to create watermark repairs counter")
});

/// 1 for the indexer's current health state, 0 for the others, by `state`.
pub static HEALTH_STATE: LazyLock<IntGaugeVec> = LazyLock::new(|| {
    IntGaugeVec::new(
        Opts::new("cloudbreak_health_state", "Current indexer health state"),
        &["state"],
    )
    .expect("Failed to create health state gauge")
});

pub static DB_ERRORS: LazyLock<Counter> = LazyLock::new(|| {
    Counter::new("cloudbreak_db_errors", "Number of DB errors")
        .expect("Failed to create DB errors counter")
});

pub static CLOSED_ACCOUNTS_PER_SLOT_HISTOGRAM: LazyLock<Histogram> = LazyLock::new(|| {
    Histogram::with_opts(
        HistogramOpts::new(
            "cloudbreak_closed_accounts_per_slot",
            "Number of closed accounts per slot",
        )
        .buckets(vec![
            1.0, 5.0, 10.0, 25.0, 50.0, 100.0, 200.0, 300.0, 400.0, 500.0, 600.0, 700.0, 800.0,
            900.0, 1000.0, 1100.0, 10_000.0,
        ]),
    )
    .expect("Failed to create closed accounts per slot histogram")
});

pub static INSERT_CLOSED_ACCOUNTS_PER_SLOT_HISTOGRAM: LazyLock<Histogram> = LazyLock::new(|| {
    Histogram::with_opts(
        HistogramOpts::new(
            "cloudbreak_insert_closed_accounts_per_slot_ms",
            "Latency of inserting closed accounts per slot in milliseconds",
        )
        .buckets(vec![
            0.1, 1.0, 5.0, 10.0, 25.0, 50.0, 100.0, 200.0, 300.0, 400.0, 500.0, 600.0, 700.0,
            800.0, 900.0, 1000.0, 10_000.0,
        ]),
    )
    .expect("Failed to create insert closed accounts per slot histogram")
});

pub static FINALIZE_SLOT_HANDLER_QUEUE_SIZE: LazyLock<IntGauge> = LazyLock::new(|| {
    IntGauge::new(
        "cloudbreak_finalize_slot_handler_queue_size",
        "Size of the finalize slot handler queue",
    )
    .expect("Failed to create finalize slot handler queue size gauge")
});

pub static CLEANUP_LAG_SLOTS: LazyLock<IntGauge> = LazyLock::new(|| {
    IntGauge::new(
        "cloudbreak_cleanup_lag_slots",
        "Finalized slots since the oldest unprocessed cleanup enqueue",
    )
    .expect("Failed to create cleanup lag slots gauge")
});

pub fn record_block_processing(elapsed: f64, origin: &str) {
    BLOCK_PROCESSING
        .with_label_values(&[origin])
        .observe(elapsed);
}

pub fn record_chunk_processing(elapsed: f64, origin: &str) {
    CHUNK_PROCESSING
        .with_label_values(&[origin])
        .observe(elapsed);
}

pub fn record_block_size(size: usize) {
    BLOCK_SIZE_HISTOGRAM
        .with_label_values(&["block"])
        .observe(size as f64);
}

pub fn record_chunk_size(size: usize) {
    CHUNK_SIZE_HISTOGRAM
        .with_label_values(&["chunk"])
        .observe(size as f64);
}

pub fn record_finalize_slot(elapsed: f64, tag: &str) {
    FINALIZE_SLOT.with_label_values(&[tag]).observe(elapsed);
}

pub fn record_new_accounts_in_slot(count: usize, tag: &str) {
    NEW_ACCOUNTS_IN_SLOT_HISTOGRAM
        .with_label_values(&[tag])
        .observe(count as f64);
}

/// Keep track of how big is the GRPC buffer channel
pub fn record_grpc_buffer_channel_size(size: usize) {
    GRPC_BUFFER_CHANNEL_SIZE_HISTOGRAM
        .with_label_values(&["grpc_buffer_channel_size"])
        .observe(size as f64);
}

pub fn set_health_state(current: HealthState) {
    for state in [
        HealthState::Rebuilding,
        HealthState::Serving,
        HealthState::Behind,
    ] {
        HEALTH_STATE
            .with_label_values(&[state.as_str()])
            .set(i64::from(state == current));
    }
}

pub fn increment_db_errors() {
    DB_ERRORS.inc();

    let threshold = DB_ERRORS_THRESHOLD.get().copied().unwrap_or(1.0);
    if threshold > 0.0 && DB_ERRORS.get() > threshold {
        error!("DB errors threshold reached: {}", DB_ERRORS.get());
        std::process::exit(1);
    }
}

pub fn record_closed_accounts_per_slot(count: usize) {
    CLOSED_ACCOUNTS_PER_SLOT_HISTOGRAM.observe(count as f64);
}

/// Initializes metrics-related global state from config (currently the DB error threshold).
pub fn setup(config: &IndexConfig) {
    DB_ERRORS_THRESHOLD
        .set(config.database.max_db_errors_threshold.unwrap_or(1.0))
        .ok();
}

/// Registers all Prometheus collectors with [`METRICS_REGISTRY`]. Idempotent: safe to call more
/// than once (only the first call registers).
pub fn register_collectors() {
    static REGISTER: Once = Once::new();

    REGISTER.call_once(|| {
        macro_rules! register {
            ($collector:ident) => {
                METRICS_REGISTRY
                    .register(Box::new($collector.clone()))
                    .expect("collector can't be registered");
            };
        }

        register!(BLOCK_PROCESSING);
        register!(CHUNK_PROCESSING);
        register!(BLOCK_SIZE_HISTOGRAM);
        register!(CHUNK_SIZE_HISTOGRAM);
        register!(FINALIZE_SLOT);
        register!(NEW_ACCOUNTS_IN_SLOT_HISTOGRAM);
        register!(GRPC_BUFFER_CHANNEL_SIZE_HISTOGRAM);
        register!(GRPC_TIMEOUT_ERRORS);
        register!(GRPC_ERRORS);
        register!(WATERMARK_SLOT);
        register!(WATERMARK_HELD_BLOCKS);
        register!(WATERMARK_REPAIRS_TOTAL);
        register!(HEALTH_STATE);
        register!(DB_ERRORS);
        register!(CLOSED_ACCOUNTS_PER_SLOT_HISTOGRAM);
        register!(INSERT_CLOSED_ACCOUNTS_PER_SLOT_HISTOGRAM);
        register!(CURRENT_TOKIO_TASKS);
        register!(FINALIZE_SLOT_HANDLER_QUEUE_SIZE);
        register!(GRPC_TOTAL_UPDATES_RECEIVED);
        register!(GRPC_BUFFER_CHANNEL_SIZE_SENDER);
        register!(FINALIZE_SLOT_DELETED_ACCOUNTS);
        register!(LARGEST_ACCOUNTS_DB_ERRORS);
        register!(MINT_CACHE_ENTRIES);
        register!(MINT_CACHE_CHANGES_PER_BLOCK);
        register!(MINT_CACHE_BLOCK_MICROSECONDS);
        register!(MINT_CACHE_STARTUP_SECONDS);
        register!(MINT_CACHE_UNCHANGED_WRITES_TOTAL);
        register!(MINT_CACHE_DB_WRITE_ERRORS_TOTAL);
        register!(LARGEST_ACCOUNTS_STALE_MINTS);
        register!(CLEANUP_LAG_SLOTS);
        register!(SUPPLY_CACHE_ENTRIES);
        register!(SUPPLY_CACHE_HITS_TOTAL);
        register!(SUPPLY_CACHE_MISSES_TOTAL);
        register!(SUPPLY_BLOCK_MICROSECONDS);
        register!(SUPPLY_PROBE_MICROSECONDS);
        register!(SUPPLY_DB_MICROSECONDS);
        register!(SUPPLY_SWEEP_MICROSECONDS);
        register!(NON_CIRCULATING_BLOCK_MICROSECONDS);
        register!(NON_CIRCULATING_MEMBERS);
        register!(NON_CIRCULATING_CHANGES_TOTAL);
    });
}
