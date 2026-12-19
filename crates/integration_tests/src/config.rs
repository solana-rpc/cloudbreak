// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

use clap::Parser;
use serde::Deserialize;

use crate::benchmark::RequestType;

#[derive(Parser, Debug)]
pub struct BenchmarkArgs {
    /// Path to the TOML config file
    #[arg(short, long, default_value = "cloudbreak.integration_tests.toml")]
    pub config: String,
    /// Request type to benchmark
    #[arg(value_enum)]
    pub request_type: RequestType,
}

#[derive(Deserialize, Debug, Clone)]
pub struct RpcEndpoint {
    pub url: String,
    pub name: String,
}

#[derive(Deserialize, Debug)]
pub struct Config {
    pub rpc1: RpcEndpoint,
    pub rpc2: Option<RpcEndpoint>,
    pub benchmark: BenchmarkConfig,
    pub source: SourceConfig,
    #[serde(default)]
    pub comparison: Option<ComparisonConfig>,
    #[serde(default)]
    pub db_check: Option<DbCheckConfig>,
    pub print_config: PrintConfig,
    #[serde(default)]
    pub retry_in_place: RetryInPlaceConfig,
    /// Extra traffic streams that run together with the main one (CLI request type + `[source]`).
    #[serde(default)]
    pub streams: Vec<StreamConfig>,
    #[serde(default)]
    pub report: ReportConfig,
}

/// One rate, or a list of rates run one after the other (load levels).
#[derive(Deserialize, Debug, Clone)]
#[serde(untagged)]
pub enum TargetRps {
    One(f64),
    Levels(Vec<f64>),
}

impl TargetRps {
    pub fn levels(&self) -> Vec<f64> {
        match self {
            TargetRps::One(rps) => vec![*rps],
            TargetRps::Levels(levels) => levels.clone(),
        }
    }
}

#[derive(Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum StreamMode {
    /// Every request also goes to rpc2 and the responses are compared.
    Checked,
    /// Requests go to rpc1 only, to add load.
    Load,
}

#[derive(Deserialize, Debug)]
pub struct StreamConfig {
    pub request_type: RequestType,
    pub target_rps: TargetRps,
    pub mode: StreamMode,
    pub source: SourceConfig,
}

/// Metadata for the integration-test report (`report.json` and `report.md`).
#[derive(Deserialize, Debug)]
pub struct ReportConfig {
    #[serde(default = "defaults::report_output_dir")]
    pub output_dir: String,
    /// Optional free text about the test machines, written into the report as is.
    pub environment: Option<String>,
    #[serde(default)]
    pub rpc1: CloudbreakConfigPaths,
    #[serde(default)]
    pub rpc2: CloudbreakConfigPaths,
}

impl Default for ReportConfig {
    fn default() -> Self {
        Self {
            output_dir: defaults::report_output_dir(),
            environment: None,
            rpc1: CloudbreakConfigPaths::default(),
            rpc2: CloudbreakConfigPaths::default(),
        }
    }
}

/// Cloudbreak config files of one endpoint; the report lists their non-default keys.
#[derive(Deserialize, Debug, Default)]
pub struct CloudbreakConfigPaths {
    pub api: Option<String>,
    pub indexer: Option<String>,
    pub migration: Option<String>,
}

#[derive(Deserialize, Debug, Clone)]
pub struct DbCheckConfig {
    pub db_url: String,
    /// RPC endpoint to query for last transaction signatures (typically the Agave validator)
    pub rpc_url: Option<String>,
    /// If true (and rpc_url is set), calls getSignaturesForAddress for each differing
    /// account to find the slot of its last transaction — the Agave source of truth.
    #[serde(default)]
    pub get_last_signature: bool,
}

#[derive(Deserialize, Debug)]
pub struct BenchmarkConfig {
    pub target_rps: TargetRps,

    #[serde(default = "defaults::max_in_flight")]
    pub max_in_flight: usize,

    /// Duration of each load level.
    #[serde(default)]
    pub duration_secs: u64,

    #[serde(default = "defaults::timeout_secs")]
    pub timeout_secs: u64,

    #[serde(default)]
    pub start_on_first_request: bool,

    /// Optional bandwidth cap in Gbit/s, enforced against *actual received*
    /// rpc1 response bytes. Acts as an upper bound together with `target_rps`:
    /// if byte throughput hits this limit below `target_rps`, effective RPS is
    /// reduced so the average stays under the cap. Omit/0 to disable.
    #[serde(default)]
    pub target_gbits: Option<f64>,
}

#[derive(Deserialize, Debug)]
#[serde(tag = "type")]
pub enum SourceConfig {
    #[serde(rename = "json_file")]
    JsonFile { path: String },

    #[serde(rename = "victoria_logs")]
    VictoriaLogs {
        url: String,
        /// Time window in minutes. If omitted, no time constraint is applied.
        minutes: Option<u32>,
        window_seconds: Option<u32>,
        #[serde(default = "defaults::vlogs_limit")]
        limit: u32,
        min_request_size: Option<u64>,
        max_request_size: Option<u64>,
        encoding: Option<String>,
        /// Value for the `pool_dedicated` VictoriaLogs filter. Omit it to read all traffic.
        #[serde(default)]
        pool_dedicated: Option<String>,
        /// Value for the `b_end` (backend) VictoriaLogs filter. Omit it to read all traffic.
        #[serde(default)]
        backend: Option<String>,
        /// If true, when a no-context mismatch is detected, re-sends the request
        /// with `withContext: true` injected and runs slot compensation before
        /// deciding whether it's a real mismatch.
        #[serde(default)]
        inject_context: bool,
        #[serde(default = "defaults::poll_interval_secs")]
        poll_interval_secs: u64,
        #[serde(default)]
        replay_once: bool,
    },

    #[serde(rename = "mismatch_dir")]
    MismatchDir {
        #[serde(default = "defaults::mismatch_output_dir")]
        path: String,
        /// If true, injects `withContext: true` into each request's params.
        /// Useful for GPA requests that were originally sent without context,
        /// so that slot compensation can work on the re-run.
        #[serde(default)]
        inject_context: bool,
    },
}

impl SourceConfig {
    /// Whether to retry no-context mismatches by injecting `withContext: true`
    /// and re-comparing with slot compensation.
    pub fn retry_with_context(&self) -> bool {
        match self {
            SourceConfig::VictoriaLogs { inject_context, .. } => *inject_context,
            _ => false,
        }
    }

    pub fn replay_once(&self) -> bool {
        match self {
            SourceConfig::VictoriaLogs { replay_once, .. } => *replay_once,
            _ => false,
        }
    }
}

#[derive(Deserialize, Debug, Clone)]
pub struct ComparisonConfig {
    /// Fraction of requests also sent to rpc2 for correctness checking (0.0 to 1.0)
    #[serde(default = "defaults::compare_ratio")]
    pub ratio: f64,

    #[serde(default = "defaults::mismatch_output_dir")]
    pub mismatch_output_dir: String,

    pub enable_slot_compensation: bool,

    #[serde(default = "defaults::slot_compensation_max_retries")]
    pub slot_compensation_max_retries: u32,

    #[serde(default = "defaults::slot_compensation_interval_ms")]
    pub slot_compensation_interval_ms: u64,

    #[serde(default = "defaults::save_mismatches")]
    pub save_mismatches: bool,

    /// When `true`, every saved `mismatch_*.json` / `rescued_*.json` file
    /// includes an `iterations: [...]` array on each block (original & retry)
    /// capturing every single rpc1+rpc2 send that happened during slot
    /// compensation (and the no-context retry, if it ran). Each entry has its
    /// own ISO-8601-with-ms `fired_at` timestamp, plus the per-endpoint
    /// response/slot/duration/size and a `phase` tag (`"initial"` /
    /// `"with_context_retry"`). The pre-existing top-level `responses` etc.
    /// fields are preserved (final picked pair); the iterations array is
    /// additive. Useful for ruling out slot-compensation as the cause of an
    /// apparent rescue or mismatch.
    #[serde(default)]
    pub save_compensation_iterations: bool,

    /// When `true` AND `[db_check]` is configured AND the benchmark request
    /// type is `getBalance`, every per-iteration capture additionally fires a
    /// SQL probe against the Cloudbreak DB *concurrently* with the rpc1+rpc2
    /// send (third arm of the `tokio::join!`), recording:
    ///   - the contents of the `slots` table (Processed / Confirmed /
    ///     Finalized rows), and
    ///   - the top-N newest `(slot, lamports)` rows for the queried pubkey
    ///     from both `accounts` and `snapshot_accounts`.
    ///
    /// Useful for confirming whether a `getBalance` mismatch is caused by an
    /// indexer slot-vs-account write race (i.e. `slots.finalized = N` but the
    /// `accounts` table lacks a row at `slot = N` for the queried pubkey).
    /// Requires `comparison.save_compensation_iterations = true` (the probe
    /// piggybacks on each iteration entry's JSON).
    #[serde(default)]
    pub save_db_probe_iterations: bool,
}

mod defaults {
    pub fn max_in_flight() -> usize {
        100
    }
    pub fn timeout_secs() -> u64 {
        30
    }
    pub fn vlogs_limit() -> u32 {
        1000
    }
    pub fn poll_interval_secs() -> u64 {
        60
    }
    pub fn compare_ratio() -> f64 {
        1.0
    }
    pub fn mismatch_output_dir() -> String {
        "crates/integration_tests/compare_responses_results".into()
    }
    pub fn slot_compensation_max_retries() -> u32 {
        50
    }
    pub fn slot_compensation_interval_ms() -> u64 {
        100
    }
    pub fn save_mismatches() -> bool {
        true
    }
    pub fn report_output_dir() -> String {
        "integration_test_report".into()
    }
}

/// Re-run a request once and only count it as a mismatch if the retry also
/// mismatches. The retry goes through the full comparison pipeline (rpc1+rpc2,
/// slot compensation, no-context retry) so a "rescue" is a real same-slot match,
/// not just a temporal coincidence.
///
/// Two modes:
/// - `enabled = true, retry_after_ms = None` — retry-on-mismatch only. The
///   extra request only fires if the original comparison failed.
/// - `enabled = true, retry_after_ms = Some(N)` — scheduled retry. Every
///   request is automatically re-fired exactly `N` ms after the original was
///   *sent* (not after the response arrived — for short `N` the retry will be
///   in flight before the original's response returns). The retry result is
///   then used to rescue any original mismatch.
///
/// ⚠️  Setting `retry_after_ms` effectively **doubles** the request volume on
/// both endpoints. Use a smaller `target_rps` accordingly.
#[derive(Deserialize, Debug, Clone, Default)]
pub struct RetryInPlaceConfig {
    /// Master switch. When `false` the feature is fully off regardless of
    /// `retry_after_ms`.
    #[serde(default)]
    pub enabled: bool,

    /// When set, schedules a retry for every request fired at exactly
    /// `original_send_time + retry_after_ms`. Probes how much temporal
    /// inconsistency remains between two consecutive reads.
    #[serde(default)]
    pub retry_after_ms: Option<u64>,

    /// When `true`, every request whose verdict flipped from mismatch → match
    /// thanks to the retry (i.e. `recovered_by_retry`) is written as a
    /// `rescued_<program_id>_<timestamp>.json` file in
    /// `comparison.mismatch_output_dir`. The on-disk schema is identical to a
    /// mismatch save (both the `original` and `retry` blocks are included),
    /// so the file can be replayed via the `mismatch_dir` source. Independent
    /// of `comparison.save_mismatches`.
    #[serde(default)]
    pub save_rescued: bool,
}

#[derive(Deserialize, Debug, Clone)]
pub struct PrintConfig {
    pub min_request_bytes: u64,
    pub min_request_duration_ms: u64,
    pub min_request_account_count: u64,
    /// If set, every ~N seconds one full (request, response1, response2) tuple is
    /// dumped via the `bench_sample` tracing target so you can eyeball what's
    /// actually being compared during a run. Logging is throttled atomically
    /// across all concurrent request tasks. Only fires when comparison is enabled.
    #[serde(default)]
    pub sample_every_secs: Option<u64>,

    // ---- per-event log toggles (all default false / opt-in) ----
    //
    // Each flag controls whether a specific class of `bench_compare` /
    // `bench_request` event is allowed to reach the tracing subscriber. When
    // `false`, an `<target>=off` directive is injected into the `EnvFilter`
    // *after* the directives parsed from `RUST_LOG`, so the TOML flag wins
    // (longer target prefix → more specific match in `EnvFilter`).
    //
    // When `true`, no directive is added and the event fires at its natural
    // `INFO` level — visible at default `RUST_LOG`, but a `RUST_LOG=info,
    // bench_compare=off` style override is still honored as a backstop.
    /// `bench_compare::match` — ✅ both endpoints matched on the first try.
    #[serde(default)]
    pub log_matches: bool,
    /// `bench_compare::mismatch` — ❌ post-compensation mismatch (covers both
    /// "plain" mismatches and the `retry-also-failed` case when
    /// `[retry_in_place]` is on).
    #[serde(default)]
    pub log_mismatches: bool,
    /// `bench_compare::rescued` — ✅ `[retry_in_place]` flipped the verdict
    /// (original mismatched, retry matched).
    #[serde(default)]
    pub log_rescues: bool,
    /// `bench_compare::no_context_mismatch` — ⚠️ mismatch where both responses
    /// lacked `result.context` so slot lag can't be verified or compensated for.
    #[serde(default)]
    pub log_no_context_mismatches: bool,
    /// `bench_compare::error` — 💥 / 💥💥 one or both endpoints returned an
    /// error in the comparison.
    #[serde(default)]
    pub log_compare_errors: bool,
    /// `bench_request` — per-rpc1 line (also subject to the `min_*` thresholds).
    #[serde(default)]
    pub log_individual_requests: bool,
}
