// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

use cloudbreak_core::ApiConfig;
use cloudbreak_core::metrics::{
    GRPC_BUFFER_CHANNEL_SIZE_SENDER, GRPC_ERRORS, GRPC_TIMEOUT_ERRORS, GRPC_TOTAL_UPDATES_RECEIVED,
    MINT_CACHE_APPLIED_THROUGH, MINT_CACHE_BLOCK_MICROSECONDS, MINT_CACHE_BUFFER_BLOCKS,
    MINT_CACHE_CHANGES_PER_BLOCK, MINT_CACHE_ENTRIES, MINT_CACHE_LOOKUPS_TOTAL,
    MINT_CACHE_RELOADS_TOTAL, MINT_CACHE_STARTUP_SECONDS, PROCESSED_CONFIRM_LATENCY_MS,
};
use hyper::StatusCode;
use prometheus::{
    Histogram, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGauge, IntGaugeVec, Opts,
    Registry, TextEncoder,
};
use sea_orm::DatabaseConnection;
use std::{
    convert::Infallible,
    sync::{Arc, Mutex, Once},
    time::Duration,
};
use tracing::error;

use crate::http::server::HttpHandlerResponse;
use std::sync::LazyLock;

static METRICS_REGISTRY: LazyLock<Registry> = LazyLock::new(Registry::new);

pub static CLOUDBREAK_API_REQUESTS_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    IntCounterVec::new(
        Opts::new(
            "cloudbreak_api_requests_total",
            "Total number of Cloudbreak API calls, labelled by method and status",
        ),
        &["method", "status"],
    )
    .unwrap()
});

/// Total API RPC request latency in milliseconds
pub static CLOUDBREAK_API_REQUEST_DURATION_MS: LazyLock<HistogramVec> = LazyLock::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "cloudbreak_api_request_duration_ms",
            "Total API request latency in milliseconds, labeled by method.",
        )
        .buckets(vec![
            0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0, 25.0, 50.0, 100.0, 150.0, 200.0, 300.0,
            400.0, 500.0, 650.0, 800.0, 1000.0, 1500.0, 2000.0, 3000.0, 4000.0, 5000.0, 6000.0,
            7000.0, 8000.0, 9000.0, 10000.0, 12000.0, 14000.0, 16000.0, 18000.0, 20000.0, 25000.0,
            30000.0, 40000.0, 50000.0, 80000.0, 100000.0, 150000.0, 200000.0, 300000.0,
        ]),
        &["method", "bytes"],
    )
    .unwrap()
});

/// Per-request GPA cache hit percentage (0-100), labelled by method and
/// response size bucket. Reports `0` when the cache is inactive or the
/// response has no accounts. Buckets are fine-grained near both ends so
/// fully-cached (100) and fully-fresh (0) requests stand out.
pub static CLOUDBREAK_API_CACHE_HIT_PERCENT: LazyLock<HistogramVec> = LazyLock::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "cloudbreak_api_cache_hit_percent",
            "Per-request GPA cache hit percentage (0-100), labelled by method and response size bucket."
        )
        .buckets(vec![
            0.0, 1.0, 2.0, 3.0, 5.0, 10.0, 20.0, 30.0, 40.0, 50.0,
            60.0, 70.0, 80.0, 90.0, 95.0, 97.0, 98.0, 99.0, 99.5, 100.0,
        ]),
        &["method", "bytes"],
    )
    .unwrap()
});

/// Response bytes served, labelled by method and `kind`: `total` counts all
/// response bytes, `cached` counts the subset served from the GPA cache
/// (`0` for paths that don't use the cache). Effective cache utilization is
/// `kind="cached" / kind="total"` in Grafana.
pub static CLOUDBREAK_API_RESPONSE_BYTES_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    IntCounterVec::new(
        Opts::new(
            "cloudbreak_api_response_bytes_total",
            "Response bytes served, labelled by method and kind (total/cached).",
        ),
        &["method", "kind"],
    )
    .unwrap()
});

/// Count of requests by subscription ID
pub static CLOUDBREAK_API_REQUESTS_BY_SUBSCRIPTION_ID: LazyLock<IntCounterVec> =
    LazyLock::new(|| {
        IntCounterVec::new(
            Opts::new(
                "cloudbreak_api_requests_by_subscription_id",
                "Total number of Cloudbreak API calls, labelled by subscription ID.",
            ),
            &["subscription_id_key"],
        )
        .unwrap()
    });

/// Amount of data fetched by subscription ID in bytes
pub static CLOUDBREAK_API_DATA_FETCHED_BY_SUBSCRIPTION_ID: LazyLock<IntCounterVec> =
    LazyLock::new(|| {
        IntCounterVec::new(
            Opts::new(
                "cloudbreak_api_data_fetched_by_subscription_id",
                "Amount of data fetched by subscription ID in bytes.",
            ),
            &["subscription_id_key"],
        )
        .unwrap()
    });

/// Cumulative request handling time by subscription ID, in microseconds.
pub static CLOUDBREAK_API_DURATION_US_BY_SUBSCRIPTION_ID: LazyLock<IntCounterVec> = LazyLock::new(
    || {
        IntCounterVec::new(
        Opts::new(
            "cloudbreak_api_duration_us_by_subscription_id",
            "Cumulative request handling time by subscription ID in microseconds (divide by 1000 for milliseconds)."
        ),
        &["subscription_id_key"]
    )
    .unwrap()
    },
);

/// Current number of in-flight API requests by method
pub static CLOUDBREAK_API_INFLIGHT_REQUESTS: LazyLock<IntGaugeVec> = LazyLock::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "cloudbreak_api_inflight_requests",
            "Current number of in-flight API requests",
        ),
        &["method"],
    )
    .unwrap()
});

pub static CLOUDBREAK_API_BATCH_REQUESTS: LazyLock<IntCounterVec> = LazyLock::new(|| {
    IntCounterVec::new(
        Opts::new(
            "cloudbreak_api_batch_requests_total",
            "Total number of batched requests by batch size",
        ),
        &["batch_size"],
    )
    .unwrap()
});

/// Database connection pool state, sampled at scrape time and labelled by
/// `origin`: `max` (configured ceiling), `idle` (connections idle and
/// immediately available), and `total` (established connections, i.e.
/// idle + in-use). In-use is `total - idle` and headroom before queries
/// start waiting is `max - (total - idle)`, both computable in Grafana.
pub static CLOUDBREAK_API_DB_POOL_CONNECTIONS: LazyLock<IntGaugeVec> = LazyLock::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "cloudbreak_api_db_pool_connections",
            "Database connection pool state, labelled by origin (max/idle/total)",
        ),
        &["origin"],
    )
    .unwrap()
});

/// Microseconds to acquire a pool connection, by `pool` state at the start: `idle`
/// (a ping round trip to Postgres) or `empty` (a wait for a release).
pub static CLOUDBREAK_API_DB_ACQUIRE_US: LazyLock<HistogramVec> = LazyLock::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "cloudbreak_api_db_acquire_us",
            "Microseconds to acquire a Postgres pool connection, labelled by pool state at the start",
        )
        .buckets(vec![
            5.0, 10.0, 20.0, 30.0, 40.0, 50.0, 60.0, 70.0, 80.0, 90.0, 100.0, 125.0, 150.0, 175.0,
            200.0, 250.0, 300.0, 350.0, 400.0, 450.0, 500.0, 600.0, 700.0, 800.0, 900.0, 1_000.0,
            1_500.0, 2_000.0, 2_500.0, 3_000.0, 3_500.0, 4_000.0, 4_500.0, 5_000.0, 10_000.0,
            20_000.0, 30_000.0, 40_000.0, 50_000.0, 60_000.0, 70_000.0, 80_000.0, 90_000.0,
            100_000.0, 250_000.0, 500_000.0, 1_000_000.0, 5_000_000.0, 30_000_000.0,
        ]),
        &["pool"],
    )
    .unwrap()
});

/// Current size of the GPA cache in bytes.
pub static CLOUDBREAK_GPA_CACHE_SIZE_BYTES: LazyLock<IntGauge> = LazyLock::new(|| {
    IntGauge::new(
        "cloudbreak_gpa_cache_size_bytes",
        "Current size of the GPA cache in bytes",
    )
    .unwrap()
});

/// Configured maximum size of the GPA cache in bytes. Exposed so utilization
/// (`size / max`) can be computed at query time in Grafana.
pub static CLOUDBREAK_GPA_CACHE_MAX_BYTES: LazyLock<IntGauge> = LazyLock::new(|| {
    IntGauge::new(
        "cloudbreak_gpa_cache_max_bytes",
        "Configured maximum size of the GPA cache in bytes",
    )
    .unwrap()
});

/// Total number of GPA cache entries evicted by cleanup to make room for a
/// different query. Labelled by `used` ("used"/"unused") indicating whether
/// the evicted entry had ever served a cache hit. A high rate of `unused`
/// evictions indicates cache churn (e.g. `min-bytes-per-query` set too low).
pub static CLOUDBREAK_GPA_CACHE_EVICTIONS_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    IntCounterVec::new(
        Opts::new(
            "cloudbreak_gpa_cache_evictions_total",
            "Total GPA cache entries evicted by cleanup, labelled by whether the entry was ever a cache hit"
        ),
        &["used"],
    ).unwrap()
});

/// Total number of bytes evicted from the GPA cache by cleanup. Same `used`
/// labelling as `CLOUDBREAK_GPA_CACHE_EVICTIONS_TOTAL`.
pub static CLOUDBREAK_GPA_CACHE_EVICTED_BYTES_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(
    || {
        IntCounterVec::new(
        Opts::new(
            "cloudbreak_gpa_cache_evicted_bytes_total",
            "Total bytes evicted from the GPA cache by cleanup, labelled by whether the entry was ever a cache hit"
        ),
        &["used"],
    ).unwrap()
    },
);

/// Processed commitment requests for the methods served from processed blocks,
/// labelled by `route` (`view` or `degraded`) and `reason` (`none` or the fallback reason).
pub static CLOUDBREAK_API_PROCESSED_REQUESTS_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    IntCounterVec::new(
        Opts::new(
            "cloudbreak_api_processed_requests_total",
            "Processed commitment requests, labelled by method, route and degrade reason",
        ),
        &["method", "route", "reason"],
    )
    .unwrap()
});

/// Account reads served from processed blocks, by `method`, `encoding` (`json_parsed` when
/// mints are read) and `source`: `postgres` when an account or a mint reads Postgres.
pub static CLOUDBREAK_API_PROCESSED_READS_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    IntCounterVec::new(
        Opts::new(
            "cloudbreak_api_processed_reads_total",
            "Account reads served from processed blocks, labelled by method, encoding and source",
        ),
        &["method", "encoding", "source"],
    )
    .unwrap()
});

/// Percent of a processed read's keys answered from the blocks (live or closed), by `method`.
pub static CLOUDBREAK_API_PROCESSED_READ_MEMORY_PERCENT: LazyLock<HistogramVec> = LazyLock::new(
    || {
        HistogramVec::new(
            HistogramOpts::new(
                "cloudbreak_api_processed_read_memory_percent",
                "Percent of the keys of a processed read answered from the blocks, labelled by method",
            )
            .buckets(vec![0.0, 1.0, 5.0, 10.0, 25.0, 50.0, 75.0, 90.0, 95.0, 99.0, 100.0]),
            &["method"],
        )
        .unwrap()
    },
);
/// Queries accepted for caching that are queued on, or running on, the
/// blocking pool. Expected to sit near 0; a sustained value means insertion
/// is falling behind the requests producing it, which delays entries becoming
/// visible and therefore lowers the hit rate.
pub static CLOUDBREAK_GPA_CACHE_FINALIZE_INFLIGHT_JOBS: LazyLock<IntGauge> = LazyLock::new(|| {
    IntGauge::new(
        "cloudbreak_gpa_cache_finalize_inflight_jobs",
        "GPA queries currently queued or running on the blocking pool waiting to be inserted into the cache"
    ).unwrap()
});

/// Payload bytes held by the in-flight finalize jobs above. This memory is
/// resident but not yet accounted in `cloudbreak_gpa_cache_size_bytes`, so it
/// is the amount by which that gauge under-reports the cache's real footprint.
pub static CLOUDBREAK_GPA_CACHE_FINALIZE_INFLIGHT_BYTES: LazyLock<IntGauge> = LazyLock::new(|| {
    IntGauge::new(
        "cloudbreak_gpa_cache_finalize_inflight_bytes",
        "Payload bytes of GPA queries currently queued or running on the blocking pool waiting to be inserted into the cache"
    ).unwrap()
});

/// Queries that reached the finalize job but were not inserted, labelled by
/// `reason`: `stale_slot` (a newer version of the query was already cached by
/// the time the job ran) or `cleanup_failed` (could not free enough space).
/// A non-trivial `stale_slot` rate means finalize is running too far behind
/// the requests that produced it.
/// Responses big enough to cache that were not cached on purpose, by method, size bucket and reason.
pub static CLOUDBREAK_GPA_CACHE_SKIPPED_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    IntCounterVec::new(
        Opts::new(
            "cloudbreak_gpa_cache_skipped_total",
            "GPA responses large enough to cache that were not cached, labelled by method, bytes and reason"
        ),
        &["method", "bytes", "reason"],
    ).unwrap()
});

pub static CLOUDBREAK_GPA_CACHE_FINALIZE_SKIPPED_TOTAL: LazyLock<IntCounterVec> =
    LazyLock::new(|| {
        IntCounterVec::new(
            Opts::new(
                "cloudbreak_gpa_cache_finalize_skipped_total",
                "GPA queries dropped by the finalize job without being cached, labelled by reason",
            ),
            &["reason"],
        )
        .unwrap()
    });

/// Time to apply one published slot to the gRPC-fed gPA queries, in microseconds.
pub static CLOUDBREAK_GPA_CACHE_FEED_UPDATE_DURATION_US: LazyLock<HistogramVec> = LazyLock::new(
    || {
        HistogramVec::new(
        HistogramOpts::new(
            "cloudbreak_gpa_cache_feed_update_duration_us",
            "Time to bring the gRPC-fed gPA cache queries to a published slot, in microseconds, by commitment"
        )
        .buckets(vec![
            10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1_000.0, 2_500.0, 5_000.0, 10_000.0, 25_000.0,
            50_000.0, 100_000.0, 250_000.0, 500_000.0, 1_000_000.0,
        ]),
        &["commitment"],
    )
    .unwrap()
    },
);

/// Phases of one feed update, by commitment; `gate` is the whole wait the slot syncronizer adds.
pub static CLOUDBREAK_GPA_CACHE_FEED_UPDATE_PHASE_DURATION_US: LazyLock<HistogramVec> =
    LazyLock::new(|| {
        HistogramVec::new(
        HistogramOpts::new(
            "cloudbreak_gpa_cache_feed_update_phase_duration_us",
            "Time per phase of one gRPC-fed gPA cache update, in microseconds, by commitment and phase"
        )
        .buckets(vec![
            1.0, 2.5, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1_000.0, 2_500.0, 5_000.0,
            10_000.0, 25_000.0, 50_000.0, 100_000.0,
        ]),
        &["commitment", "phase"],
    )
    .unwrap()
    });

/// Accounts the gRPC feed updates re-encoded, by commitment.
pub static CLOUDBREAK_GPA_CACHE_FEED_ENCODED_ACCOUNTS_TOTAL: LazyLock<IntCounterVec> =
    LazyLock::new(|| {
        IntCounterVec::new(
            Opts::new(
                "cloudbreak_gpa_cache_feed_encoded_accounts_total",
                "Accounts re-encoded by the gRPC-fed gPA cache updates, by commitment",
            ),
            &["commitment"],
        )
        .unwrap()
    });

/// Per-query results of the gRPC feed updates: `updated`, `too_old` (the ring does not reach the query slot), `dropped` (encoding failed).
pub static CLOUDBREAK_GPA_CACHE_FEED_QUERY_UPDATES_TOTAL: LazyLock<IntCounterVec> =
    LazyLock::new(|| {
        IntCounterVec::new(
            Opts::new(
                "cloudbreak_gpa_cache_feed_query_updates_total",
                "gRPC-fed gPA cache query updates, by commitment and result",
            ),
            &["commitment", "result"],
        )
        .unwrap()
    });

/// gPAs for a fed owner: `memory`, `memory_late` (below the published slot), `not_cached`, `not_fed`, `behind`.
pub static CLOUDBREAK_GPA_CACHE_FEED_REQUESTS_TOTAL: LazyLock<IntCounterVec> =
    LazyLock::new(|| {
        IntCounterVec::new(
            Opts::new(
                "cloudbreak_gpa_cache_feed_requests_total",
                "gPA requests for a gRPC-fed owner, by result",
            ),
            &["result"],
        )
        .unwrap()
    });

/// Feed resets: `grpc_late` (too many confirmed slots wait for gRPC), `chain_broken` or `health_restored`.
pub static CLOUDBREAK_GPA_CACHE_FEED_RESETS_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    IntCounterVec::new(
        Opts::new(
            "cloudbreak_gpa_cache_feed_resets_total",
            "gRPC-fed gPA cache resets, by reason",
        ),
        &["reason"],
    )
    .unwrap()
});

/// Confirmed slots Postgres reported before the API gRPC feed delivered their blocks.
pub static CLOUDBREAK_GPA_CACHE_FEED_PG_FIRST_TOTAL: LazyLock<IntCounter> = LazyLock::new(|| {
    IntCounter::new(
        "cloudbreak_gpa_cache_feed_pg_first_total",
        "Confirmed slots Postgres reported before the gRPC-fed gPA cache had their blocks",
    )
    .unwrap()
});

/// At each `pg_first` slot: the confirmed slots then waiting for gRPC blocks, this one included.
pub static CLOUDBREAK_GPA_CACHE_FEED_PG_FIRST_DEPTH: LazyLock<Histogram> = LazyLock::new(|| {
    Histogram::with_opts(
        HistogramOpts::new(
            "cloudbreak_gpa_cache_feed_pg_first_depth",
            "Confirmed slots waiting for their gRPC blocks when Postgres reports one more",
        )
        .buckets(vec![1.0, 2.0, 3.0, 4.0, 6.0, 8.0, 16.0, 32.0]),
    )
    .unwrap()
});

/// Time between a confirmed slot's gRPC block and its Postgres confirmation, by which came `first`.
pub static CLOUDBREAK_GPA_CACHE_FEED_GRPC_PG_GAP_US: LazyLock<HistogramVec> = LazyLock::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "cloudbreak_gpa_cache_feed_grpc_pg_gap_us",
            "Time between the gRPC block of a confirmed slot and its Postgres confirmation, in microseconds, by which came first"
        )
        .buckets(vec![
            100.0, 250.0, 500.0, 1_000.0, 2_500.0, 5_000.0, 10_000.0, 25_000.0, 50_000.0,
            100_000.0, 250_000.0, 500_000.0, 1_000_000.0, 2_500_000.0, 5_000_000.0, 10_000_000.0,
        ]),
        &["first"],
    )
    .unwrap()
});

/// Held by the gRPC feed: `buffer` and `ring` blocks, and `pending` confirmed slots waiting for gRPC.
pub static CLOUDBREAK_GPA_CACHE_FEED_BLOCKS: LazyLock<IntGaugeVec> = LazyLock::new(|| {
    IntGaugeVec::new(
        Opts::new(
            "cloudbreak_gpa_cache_feed_blocks",
            "Blocks held by the gRPC-fed gPA cache, by kind",
        ),
        &["kind"],
    )
    .unwrap()
});

/// Microseconds from the `slots_notify` trigger to the slot syncronizer applying the row, by
/// `commitment`. Wall clocks: with the API on another node than Postgres it includes their offset.
/// Reads checked against the cleanup horizon, by `method` and `result`: `ok`, `retried_ok` after
/// one wait, or `unavailable`. In `observe` mode the result is what `enforce` would have done.
pub static CLOUDBREAK_API_HORIZON_CHECKS_TOTAL: LazyLock<IntCounterVec> = LazyLock::new(|| {
    IntCounterVec::new(
        Opts::new(
            "cloudbreak_api_horizon_checks_total",
            "Reads checked against the cleanup horizon, labelled by method and result",
        ),
        &["method", "result"],
    )
    .unwrap()
});

/// Microseconds a read whose horizon was above its bound waited for the slot syncronizer to reach
/// the horizon. A wait that hits the limit records the limit.
pub static CLOUDBREAK_API_HORIZON_WAIT_US: LazyLock<Histogram> = LazyLock::new(|| {
    Histogram::with_opts(
        HistogramOpts::new(
            "cloudbreak_api_horizon_wait_us",
            "Microseconds a read waited for the slot syncronizer to reach the cleanup horizon",
        )
        .buckets(vec![
            0.0,
            100.0,
            500.0,
            1_000.0,
            2_500.0,
            5_000.0,
            10_000.0,
            25_000.0,
            50_000.0,
            100_000.0,
            200_000.0,
            400_000.0,
            600_000.0,
            800_000.0,
            1_000_000.0,
        ]),
    )
    .unwrap()
});

pub static CLOUDBREAK_API_SLOT_NOTIFY_DELAY_US: LazyLock<HistogramVec> = LazyLock::new(|| {
    HistogramVec::new(
        HistogramOpts::new(
            "cloudbreak_api_slot_notify_delay_us",
            "Microseconds from the slots row write to the slot syncronizer applying it, labelled by commitment",
        )
        .buckets(vec![
            5.0, 50.0, 100.0, 200.0, 300.0, 500.0, 750.0, 1_000.0, 1_500.0, 2_000.0, 3_000.0,
            5_000.0, 7_500.0, 10_000.0, 20_000.0, 50_000.0, 100_000.0, 250_000.0, 500_000.0,
            1_000_000.0,
        ]),
        &["commitment"],
    )
    .unwrap()
});

/// Tracks a GPA cache insertion while it is queued on, or running on, the
/// blocking pool. Follows the same guard pattern as [`InFlightRequestGuard`] so
/// the gauges are corrected even if the job panics.
pub struct FinalizeInFlightGuard {
    bytes: i64,
}

impl FinalizeInFlightGuard {
    pub fn new(bytes: i64) -> Self {
        CLOUDBREAK_GPA_CACHE_FINALIZE_INFLIGHT_JOBS.inc();
        CLOUDBREAK_GPA_CACHE_FINALIZE_INFLIGHT_BYTES.add(bytes);
        Self { bytes }
    }
}

impl Drop for FinalizeInFlightGuard {
    fn drop(&mut self) {
        CLOUDBREAK_GPA_CACHE_FINALIZE_INFLIGHT_JOBS.dec();
        CLOUDBREAK_GPA_CACHE_FINALIZE_INFLIGHT_BYTES.sub(self.bytes);
    }
}

/// We use a guard to increment the in-flight requests metric when a request starts and
/// decrement it when the request completes. This way the counter is decremented
/// even in the case of panics or early returns.
pub struct InFlightRequestGuard {
    method: &'static str,
}

impl InFlightRequestGuard {
    pub fn new(method: &'static str) -> Self {
        CLOUDBREAK_API_INFLIGHT_REQUESTS
            .with_label_values(&[method])
            .inc();
        Self { method }
    }
}

impl Drop for InFlightRequestGuard {
    fn drop(&mut self) {
        CLOUDBREAK_API_INFLIGHT_REQUESTS
            .with_label_values(&[self.method])
            .dec();
    }
}

/// Samples the SQLx connection pool and updates the `cloudbreak_api_db_pool_connections`
/// gauge. Called at scrape time so the values are always fresh for Prometheus.
fn refresh_db_pool_metrics(database: &DatabaseConnection) {
    let pool = database.get_postgres_connection_pool();

    CLOUDBREAK_API_DB_POOL_CONNECTIONS
        .with_label_values(&["max"])
        .set(pool.options().get_max_connections() as i64);
    CLOUDBREAK_API_DB_POOL_CONNECTIONS
        .with_label_values(&["idle"])
        .set(pool.num_idle() as i64);
    CLOUDBREAK_API_DB_POOL_CONNECTIONS
        .with_label_values(&["total"])
        .set(pool.size() as i64);
}

pub fn metrics_handler(database: &DatabaseConnection) -> Result<HttpHandlerResponse, Infallible> {
    refresh_db_pool_metrics(database);

    let metrics = TextEncoder::new()
        .encode_to_string(&METRICS_REGISTRY.gather())
        .unwrap_or_else(|error| {
            error!("could not encode custom metrics: {error}");
            String::new()
        });

    Ok(HttpHandlerResponse {
        status: StatusCode::OK,
        body: crate::http::server::ResponseBody::Buffered(metrics.into_bytes()),
    })
}

pub fn setup_metrics(config: &ApiConfig) -> anyhow::Result<()> {
    static REGISTER: Once = Once::new();

    REGISTER.call_once(|| {
        macro_rules! register {
            ($collector:ident) => {
                METRICS_REGISTRY
                    .register(Box::new($collector.clone()))
                    .expect("collector can't be registered");
            };
        }
        register!(CLOUDBREAK_API_REQUESTS_TOTAL);
        register!(CLOUDBREAK_API_REQUEST_DURATION_MS);
        register!(CLOUDBREAK_API_CACHE_HIT_PERCENT);
        register!(CLOUDBREAK_API_RESPONSE_BYTES_TOTAL);
        register!(CLOUDBREAK_API_DATA_FETCHED_BY_SUBSCRIPTION_ID);
        register!(CLOUDBREAK_API_REQUESTS_BY_SUBSCRIPTION_ID);
        register!(CLOUDBREAK_API_DURATION_US_BY_SUBSCRIPTION_ID);
        register!(CLOUDBREAK_API_INFLIGHT_REQUESTS);
        register!(CLOUDBREAK_API_BATCH_REQUESTS);
        register!(CLOUDBREAK_API_DB_POOL_CONNECTIONS);
        register!(CLOUDBREAK_API_DB_ACQUIRE_US);
        register!(CLOUDBREAK_API_HORIZON_CHECKS_TOTAL);
        register!(CLOUDBREAK_API_HORIZON_WAIT_US);
        register!(CLOUDBREAK_GPA_CACHE_SIZE_BYTES);
        register!(CLOUDBREAK_GPA_CACHE_MAX_BYTES);
        register!(CLOUDBREAK_GPA_CACHE_EVICTIONS_TOTAL);
        register!(CLOUDBREAK_GPA_CACHE_EVICTED_BYTES_TOTAL);
        register!(CLOUDBREAK_GPA_CACHE_FINALIZE_INFLIGHT_JOBS);
        register!(CLOUDBREAK_GPA_CACHE_FINALIZE_INFLIGHT_BYTES);
        register!(CLOUDBREAK_GPA_CACHE_FINALIZE_SKIPPED_TOTAL);
        register!(CLOUDBREAK_GPA_CACHE_SKIPPED_TOTAL);
        register!(CLOUDBREAK_GPA_CACHE_FEED_UPDATE_DURATION_US);
        register!(CLOUDBREAK_GPA_CACHE_FEED_UPDATE_PHASE_DURATION_US);
        register!(CLOUDBREAK_GPA_CACHE_FEED_ENCODED_ACCOUNTS_TOTAL);
        register!(CLOUDBREAK_GPA_CACHE_FEED_QUERY_UPDATES_TOTAL);
        register!(CLOUDBREAK_GPA_CACHE_FEED_REQUESTS_TOTAL);
        register!(CLOUDBREAK_GPA_CACHE_FEED_RESETS_TOTAL);
        register!(CLOUDBREAK_GPA_CACHE_FEED_PG_FIRST_TOTAL);
        register!(CLOUDBREAK_GPA_CACHE_FEED_PG_FIRST_DEPTH);
        register!(CLOUDBREAK_GPA_CACHE_FEED_GRPC_PG_GAP_US);
        register!(CLOUDBREAK_GPA_CACHE_FEED_BLOCKS);

        // Per-client-IP egress bandwidth (peak gauge + throughput histogram).
        // Optional, off by default: registers its collectors and starts the 1s
        // sampler task only when enabled in config.
        crate::modules::bandwidth::register(
            &METRICS_REGISTRY,
            config.metrics.client_ip_bandwidth_enabled,
        );

        if config.grpc_enabled() {
            register!(GRPC_ERRORS);
            register!(GRPC_TIMEOUT_ERRORS);
            register!(GRPC_TOTAL_UPDATES_RECEIVED);
            register!(GRPC_BUFFER_CHANNEL_SIZE_SENDER);
        }

        if config.slot_syncronizer.enabled {
            register!(CLOUDBREAK_API_SLOT_NOTIFY_DELAY_US);
        }

        if config.processed_accounts_enabled() {
            register!(CLOUDBREAK_API_PROCESSED_REQUESTS_TOTAL);
            register!(CLOUDBREAK_API_PROCESSED_READS_TOTAL);
            register!(CLOUDBREAK_API_PROCESSED_READ_MEMORY_PERCENT);
            register!(PROCESSED_CONFIRM_LATENCY_MS);
        }

        if config.mint_cache_enabled() {
            register!(MINT_CACHE_ENTRIES);
            register!(MINT_CACHE_CHANGES_PER_BLOCK);
            register!(MINT_CACHE_BLOCK_MICROSECONDS);
            register!(MINT_CACHE_STARTUP_SECONDS);
            register!(MINT_CACHE_LOOKUPS_TOTAL);
            register!(MINT_CACHE_RELOADS_TOTAL);
            register!(MINT_CACHE_BUFFER_BLOCKS);
            register!(MINT_CACHE_APPLIED_THROUGH);
        }
    });

    // Set the max connections as a reference metric at startup
    CLOUDBREAK_API_INFLIGHT_REQUESTS
        .with_label_values(&["max"])
        .set(config.server.max_connections as i64);

    Ok(())
}

#[derive(Debug, Clone)]
pub struct GpaMetricsData {
    pub label: String,
    pub db_time: Arc<Mutex<f64>>,
    pub db_first_row_time: Arc<Mutex<f64>>,
    pub encode_time: Arc<Mutex<f64>>,
}

impl GpaMetricsData {
    pub fn new(label: String) -> Self {
        Self {
            label,
            db_time: Arc::new(Mutex::new(0.0)),
            db_first_row_time: Arc::new(Mutex::new(0.0)),
            encode_time: Arc::new(Mutex::new(0.0)),
        }
    }

    pub fn set_db_metrics(&self, db_time: f64, db_first_row_time: f64) {
        *self.db_time.lock().unwrap() = db_time;
        *self.db_first_row_time.lock().unwrap() = db_first_row_time;
    }

    pub fn set_encode_metrics(&self, encode_time: f64) {
        *self.encode_time.lock().unwrap() = encode_time;
    }

    pub fn record_metrics(
        &self,
        json_encode_time: f64,
        total_time: Duration,
        json_bytes: u64,
        cache_bytes: u64,
        cache_hit_percent: f64,
        subscription_id: &str,
    ) {
        let bytes_bucket = bytes_bucket(json_bytes);
        let label = &self.label;

        CLOUDBREAK_API_REQUEST_DURATION_MS
            .with_label_values(&[format!("{label}_db").as_str(), bytes_bucket])
            .observe(*self.db_time.lock().unwrap());

        CLOUDBREAK_API_REQUEST_DURATION_MS
            .with_label_values(&[format!("{label}_db_first_row_time").as_str(), bytes_bucket])
            .observe(*self.db_first_row_time.lock().unwrap());

        CLOUDBREAK_API_REQUEST_DURATION_MS
            .with_label_values(&[format!("{label}_encode").as_str(), bytes_bucket])
            .observe(*self.encode_time.lock().unwrap());

        CLOUDBREAK_API_REQUEST_DURATION_MS
            .with_label_values(&[format!("{label}_json").as_str(), bytes_bucket])
            .observe(json_encode_time);

        CLOUDBREAK_API_REQUEST_DURATION_MS
            .with_label_values(&[label.as_str(), bytes_bucket])
            .observe(total_time.as_millis() as f64);

        CLOUDBREAK_API_CACHE_HIT_PERCENT
            .with_label_values(&[label.as_str(), bytes_bucket])
            .observe(cache_hit_percent);

        CLOUDBREAK_API_RESPONSE_BYTES_TOTAL
            .with_label_values(&[label.as_str(), "total"])
            .inc_by(json_bytes);

        CLOUDBREAK_API_RESPONSE_BYTES_TOTAL
            .with_label_values(&[label.as_str(), "cached"])
            .inc_by(cache_bytes);

        CLOUDBREAK_API_REQUESTS_BY_SUBSCRIPTION_ID
            .with_label_values(&[subscription_id])
            .inc();

        CLOUDBREAK_API_DATA_FETCHED_BY_SUBSCRIPTION_ID
            .with_label_values(&[subscription_id])
            .inc_by(json_bytes);

        CLOUDBREAK_API_DURATION_US_BY_SUBSCRIPTION_ID
            .with_label_values(&[subscription_id])
            .inc_by(total_time.as_micros() as u64);
    }
}

pub fn batch_size_bucket(size: usize) -> &'static str {
    match size {
        1..=5 => "1-5",
        6..=10 => "6-10",
        11..=20 => "11-20",
        21..=50 => "21-50",
        51..=100 => "51-100",
        _ => "100+",
    }
}

pub fn bytes_bucket(bytes: u64) -> &'static str {
    match bytes {
        0..=1_000 => "0-1KB",
        1_001..=10_000 => "1-10KB",
        10_001..=100_000 => "10-100KB",
        100_001..=1_000_000 => "100KB-1MB",
        1_000_001..=10_000_000 => "1MB-10MB",
        10_000_001..=50_000_000 => "10MB-50MB",
        50_000_001..=100_000_000 => "50MB-100MB",
        100_000_001..=200_000_000 => "100MB-200MB",
        200_000_001..=500_000_000 => "200MB-500MB",
        _ => "500MB+",
    }
}
