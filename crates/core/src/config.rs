// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! The config of every binary. Optional modules follow `docs/agents/add-an-optional-module.md`:
//! an `Option` section with `enabled` here, a null-object handle in the module.

// use crate::AccountSelect;
use anyhow::Result;
use sea_orm::{ConnectOptions, ConnectionTrait, DatabaseBackend, DatabaseConnection, Statement};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer, de};
use solana_pubkey::Pubkey;
use std::borrow::Cow;
use std::fs;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::str::FromStr;
use std::time::Duration;
use toml::from_str;

use crate::utils::secret::Redacted;

pub const DEFAULT_API_PROM_METRICS_COLLECTOR_PORT: u16 = 8875;
pub const DEFAULT_OTLP_COLLECTOR_PORT: u16 = 4318;
pub const DEFAULT_API_SERVER_PORT: u16 = 4000;

pub trait TryLoadConfig: Sized + DeserializeOwned {
    fn try_load(path: &str) -> Result<Self> {
        let config = fs::read_to_string(path)?;

        // The toml error's Display quotes the bad line, which can hold a password.
        from_str(&config).map_err(|err| {
            let line = err
                .span()
                .map_or(0, |span| config[..span.start].matches('\n').count() + 1);
            anyhow::anyhow!("invalid config {path} at line {line}: {}", err.message())
        })
    }
}

#[derive(Debug, Deserialize, Clone)]
pub struct GrpcConfig {
    /// The endpoint of the Yellowstone server.
    pub endpoint: String,
    /// The token to use for authentication.
    #[serde(rename = "x-token")]
    pub x_token: Option<Redacted<String>>,
    /// The timeout for the connection.
    pub timeout: u64,
    /// The count of workers handling subscription events simultaneously
    #[serde(rename = "worker-count")]
    pub jobs: Option<usize>,
    /// The buffer size for queuing subscription events
    #[serde(
        rename = "channel-size",
        default = "GrpcConfig::default_sources_channel_size"
    )]
    pub sources_channel_size: usize,
    /// The chunk size for the subscription events
    #[serde(rename = "chunk-size", default = "GrpcConfig::default_chunk_size")]
    pub chunk_size: usize,
    /// The max chunk bytes data for the subscription events
    #[serde(
        rename = "max-chunk-bytes-data",
        default = "GrpcConfig::default_max_chunk_bytes_data"
    )]
    pub max_chunk_bytes_data: usize,
    /// The max number of grpc errors before trying to reconnect
    ///  (it will always reconnect on a single stream `None`)
    #[serde(rename = "max-grpc-errors")]
    pub max_grpc_errors: usize,
    /// How long to keep retrying (re)connection/subscription before giving up and panicking.
    #[serde(
        rename = "reconnect-give-up",
        default = "GrpcConfig::default_reconnect_give_up",
        deserialize_with = "deserialize_duration_required"
    )]
    pub reconnect_give_up: Duration,
    /// Delay between (re)connection/subscription attempts.
    #[serde(
        rename = "reconnect-backoff",
        default = "GrpcConfig::default_reconnect_backoff",
        deserialize_with = "deserialize_duration_required"
    )]
    pub reconnect_backoff: Duration,
    /// How long a reconnection keeps replaying from the last received slot (`from_slot`). Once we
    /// have been failing for longer than this, subscribe without `from_slot` (the server may not
    /// have it buffered).
    #[serde(
        rename = "reconnect-from-slot-retain",
        default = "GrpcConfig::default_reconnect_from_slot_retain",
        deserialize_with = "deserialize_duration_required"
    )]
    pub reconnect_from_slot_retain: Duration,
}

impl GrpcConfig {
    const fn default_sources_channel_size() -> usize {
        1_000
    }
    const fn default_chunk_size() -> usize {
        1000
    }
    const fn default_max_chunk_bytes_data() -> usize {
        2 * 1024 * 1024
    }
    const fn default_reconnect_give_up() -> Duration {
        Duration::from_secs(600)
    }
    const fn default_reconnect_backoff() -> Duration {
        Duration::from_secs(5)
    }
    const fn default_reconnect_from_slot_retain() -> Duration {
        Duration::from_secs(300)
    }
}

#[derive(Debug, Clone)]
pub struct PubkeyDef(pub Pubkey);

impl<'de> Deserialize<'de> for PubkeyDef {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = String::deserialize(deserializer).map_err(de::Error::custom)?;
        let pubkey = Pubkey::from_str(&s).map_err(serde::de::Error::custom)?;

        Ok(PubkeyDef(pubkey))
    }
}

#[derive(Deserialize, Debug, Clone, Default)]
pub struct AccountSelectorConfig {
    #[serde(default)]
    pub include: Vec<PubkeyDef>,
    #[serde(default)]
    pub exclude: Vec<PubkeyDef>,
}

impl AccountSelectorConfig {
    pub fn is_program_selected(&self, program: &Pubkey) -> bool {
        if self.include.is_empty() {
            !self.exclude.iter().any(|p| &p.0 == program)
        } else {
            self.include.iter().any(|p| &p.0 == program)
        }
    }

    /// `getVoteAccounts` requires both the Vote and Stake programs to be indexed.
    pub fn supports_vote_accounts(&self) -> bool {
        self.is_program_selected(&VOTE_PROGRAM_ID) && self.is_program_selected(&STAKE_PROGRAM_ID)
    }

    /// `simulateTransaction` requires a full unfiltered index
    pub fn supports_simulation(&self) -> bool {
        self.include.is_empty() && self.exclude.is_empty()
    }

    /// `getTokenLargestAccounts` requires both token programs to be indexed.
    pub fn supports_token_largest_accounts(&self) -> bool {
        use crate::utils::token::{LEGACY_TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID};
        self.is_program_selected(&LEGACY_TOKEN_PROGRAM_ID)
            && self.is_program_selected(&TOKEN_2022_PROGRAM_ID)
    }

    /// `getLargestAccounts` ranks every account, so it requires a full unfiltered index.
    pub fn supports_largest_accounts(&self) -> bool {
        self.include.is_empty() && self.exclude.is_empty()
    }

    /// A filtered index requires the owner map: when an account moves to a program outside the
    /// filter, the indexer writes nothing for it, and only the map masks its old row.
    pub fn requires_owner_map(&self) -> bool {
        !self.include.is_empty() || !self.exclude.is_empty()
    }
}

pub const VOTE_PROGRAM_ID: Pubkey =
    Pubkey::from_str_const("Vote111111111111111111111111111111111111111");
pub const STAKE_PROGRAM_ID: Pubkey =
    Pubkey::from_str_const("Stake11111111111111111111111111111111111111");

pub struct EnvironmentInfo;

impl EnvironmentInfo {
    pub async fn upsert_filters(
        db: &DatabaseConnection,
        filters: &AccountSelectorConfig,
    ) -> Result<()> {
        let (mode, programs) = if filters.include.is_empty() {
            ("exclude", &filters.exclude)
        } else {
            ("include", &filters.include)
        };
        let programs_csv = programs
            .iter()
            .map(|p| p.0.to_string())
            .collect::<Vec<_>>()
            .join(",");

        db.execute(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO environment_info (id, mode, programs) VALUES (1, $1, $2) \
             ON CONFLICT (id) DO UPDATE SET mode = EXCLUDED.mode, programs = EXCLUDED.programs",
            [mode.into(), programs_csv.into()],
        ))
        .await?;

        Ok(())
    }

    pub async fn load_filters(db: &DatabaseConnection) -> Result<AccountSelectorConfig> {
        let row = db
            .query_one(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT mode, programs FROM environment_info WHERE id = 1".to_string(),
            ))
            .await?
            .ok_or_else(|| {
                anyhow::anyhow!("environment_info row not found; has the indexer run?")
            })?;

        let mode: String = row.try_get("", "mode")?;
        let programs: String = row.try_get("", "programs")?;
        let programs = programs
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| Pubkey::from_str(s).map(PubkeyDef))
            .collect::<std::result::Result<Vec<_>, _>>()?;

        Ok(match mode.as_str() {
            "include" => AccountSelectorConfig {
                include: programs,
                exclude: Vec::new(),
            },
            "exclude" => AccountSelectorConfig {
                include: Vec::new(),
                exclude: programs,
            },
            other => anyhow::bail!("Invalid filter mode: {}", other),
        })
    }

    pub async fn upsert_grpc_version(db: &DatabaseConnection, version: &str) -> Result<()> {
        db.execute(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "INSERT INTO environment_info (id, solana_version) VALUES (1, $1) \
             ON CONFLICT (id) DO UPDATE SET solana_version = EXCLUDED.solana_version",
            [version.into()],
        ))
        .await?;

        Ok(())
    }

    pub async fn load_grpc_version(db: &DatabaseConnection) -> Result<Option<String>> {
        let row = db
            .query_one(Statement::from_string(
                DatabaseBackend::Postgres,
                "SELECT solana_version FROM environment_info WHERE id = 1".to_string(),
            ))
            .await?;

        match row {
            Some(row) => Ok(row.try_get("", "solana_version")?),
            None => Ok(None),
        }
    }
}

#[derive(Deserialize, Default, Debug, Clone)]
pub struct DatabaseConfig {
    pub url: Redacted<String>,
    #[serde(rename = "max-connections")]
    pub max_connections: Option<u32>,
    #[serde(rename = "min-connections")]
    pub min_connections: Option<u32>,
    #[serde(
        rename = "connect-timeout",
        default,
        deserialize_with = "deserialize_duration"
    )]
    pub connect_timeout: Option<Duration>,
    #[serde(
        rename = "idle-timeout",
        default,
        deserialize_with = "deserialize_duration"
    )]
    pub idle_timeout: Option<Duration>,
    #[serde(
        rename = "acquire-timeout",
        default,
        deserialize_with = "deserialize_duration"
    )]
    pub acquire_timeout: Option<Duration>,
    #[serde(
        rename = "max-lifetime",
        default,
        deserialize_with = "deserialize_duration"
    )]
    pub max_lifetime: Option<Duration>,
    #[serde(rename = "sqlx-logging")]
    pub sqlx_logging: Option<bool>,
    #[serde(rename = "sqlcipher-key")]
    pub sqlcipher_key: Option<Redacted<Cow<'static, str>>>,
    #[serde(rename = "schema-search-path")]
    pub schema_search_path: Option<String>,
    #[serde(rename = "test-before-acquire")]
    pub test_before_acquire: Option<bool>,
    #[serde(rename = "connect-lazy")]
    pub connect_lazy: Option<bool>,
    /// The threshold for the partition clustering (above this size in bytes the partition
    /// won't be clustered, to avoid overloading the DB)
    #[serde(rename = "partition-clustering-threshold")]
    pub partition_clustering_threshold: Option<u64>,
    #[serde(
        rename = "save-block-queries-timeout",
        default = "DatabaseConfig::default_save_block_queries_timeout"
    )]
    pub save_block_queries_timeout: u64,
    #[serde(
        rename = "finalize-slot-queries-timeout",
        default = "DatabaseConfig::default_finalize_slot_queries_timeout"
    )]
    pub finalize_slot_queries_timeout: u64,
    #[serde(
        rename = "api-queries-timeout",
        default = "DatabaseConfig::default_api_queries_timeout"
    )]
    pub api_queries_timeout: u64,
    #[serde(
        rename = "server-side-timeout",
        default = "DatabaseConfig::default_server_side_timeout_ms"
    )]
    pub server_side_timeout: u64,
    /// The threshold for the number of DB errors before exiting the process
    #[serde(
        rename = "max-db-errors-threshold",
        default = "DatabaseConfig::default_max_db_errors_threshold"
    )]
    pub max_db_errors_threshold: Option<f64>,
}

impl DatabaseConfig {
    const fn default_save_block_queries_timeout() -> u64 {
        30
    }
    const fn default_finalize_slot_queries_timeout() -> u64 {
        300
    }
    const fn default_api_queries_timeout() -> u64 {
        10
    }

    const fn default_server_side_timeout_ms() -> u64 {
        300_000
    }

    const fn default_max_db_errors_threshold() -> Option<f64> {
        Some(1.0)
    }
}

impl From<DatabaseConfig> for ConnectOptions {
    fn from(config: DatabaseConfig) -> Self {
        let mut options = ConnectOptions::new(config.url.into_inner());

        if let Some(max_conn) = config.max_connections {
            options.max_connections(max_conn);
        }
        if let Some(min_conn) = config.min_connections {
            options.min_connections(min_conn);
        }
        if let Some(timeout) = config.connect_timeout {
            options.connect_timeout(timeout);
        }
        if let Some(idle) = config.idle_timeout {
            options.idle_timeout(idle);
        }
        if let Some(acquire) = config.acquire_timeout {
            options.acquire_timeout(acquire);
        }
        if let Some(lifetime) = config.max_lifetime {
            options.max_lifetime(lifetime);
        }
        if let Some(sqlx_logging) = config.sqlx_logging {
            options.sqlx_logging(sqlx_logging);
        }
        if let Some(key) = config.sqlcipher_key {
            options.sqlcipher_key(key.into_inner());
        }
        if let Some(path) = config.schema_search_path {
            options.set_schema_search_path(path);
        }
        if let Some(test_before_acquire) = config.test_before_acquire {
            options.test_before_acquire(test_before_acquire);
        }
        if let Some(connect_lazy) = config.connect_lazy {
            options.connect_lazy(connect_lazy);
        }

        options
    }
}

#[derive(Deserialize, Debug, Clone)]
pub struct TrackerConfig {
    pub endpoint: String,
}

#[derive(Deserialize, Debug, Clone)]
pub struct IndexConfig {
    /// If `Some`, the indexer will also download and process the snapshots
    pub snapshot: Option<SnapshotConfigOnIndexer>,
    pub database: DatabaseConfig,
    pub grpc: GrpcConfig,
    pub metrics: MetricsConfig,
    pub programs: AccountSelectorConfig,
    #[serde(
        rename = "finalize-slot-buffer-size",
        default = "IndexConfig::default_finalize_slot_buffer_size"
    )]
    pub finalize_slot_buffer_size: usize,
    #[serde(rename = "hash-checker")]
    pub hash_checker: Option<HashCheckerConfig>,
    /// The owner map. See `modules::account_owner_map`.
    #[serde(rename = "accounts-owner-map", default)]
    pub accounts_owner_map: Option<AccountsOwnerMapConfig>,
    /// getSupply with the hot-accounts cache. Requires the owner map off, owner
    /// partitioning off, a snapshot section, and an empty programs filter.
    #[serde(default)]
    pub supply: Option<SupplyConfig>,
    /// Creates the `lamports` indexes that getLargestAccounts reads.
    #[serde(rename = "largest-accounts", default)]
    pub largest_accounts: Option<LargestAccountsConfig>,
    /// Creates the `token_mint_amount` indexes that getTokenLargestAccounts reads.
    #[serde(rename = "token-largest-accounts", default)]
    pub token_largest_accounts: Option<TokenLargestAccountsConfig>,
    /// Finalized slots between cleanup drains. 1 drains every slot.
    #[serde(
        rename = "cleanup-interval-slots",
        default = "IndexConfig::default_cleanup_interval_slots"
    )]
    pub cleanup_interval_slots: u64,
    /// Newest finalized slots no cleanup drain takes. An API read whose slot bound lags the
    /// finalized slot by up to this many slots still finds the versions they supersede.
    #[serde(
        rename = "cleanup-delay-slots",
        default = "IndexConfig::default_cleanup_delay_slots"
    )]
    pub cleanup_delay_slots: u64,
    /// Keys per cleanup statement. Bounds how long one DELETE holds its row locks.
    #[serde(
        rename = "cleanup-batch-size",
        default = "IndexConfig::default_cleanup_batch_size"
    )]
    pub cleanup_batch_size: usize,
    /// The indexer keeps the `mints` table and its in-memory copy when this section is present
    /// with `enabled = true`. Requires `[snapshot]` and both token programs indexed.
    #[serde(rename = "mint-cache")]
    pub mint_cache: Option<MintCacheConfig>,
    /// The indexer seeds `epoch_stakes` from the snapshot and runs the epoch-stakes recomputer
    /// when this section is present with `enabled = true`. Requires Vote and Stake indexed.
    #[serde(rename = "vote-accounts", default)]
    pub vote_accounts: Option<VoteAccountsConfig>,
}

/// The `[vote-accounts]` section of the indexer, the snapshot processor and the API
/// (`getVoteAccounts`). Off unless it is present with `enabled = true`.
#[derive(Deserialize, Debug, Clone, Default)]
#[serde(deny_unknown_fields)]
pub struct VoteAccountsConfig {
    #[serde(default)]
    pub enabled: bool,
}

impl VoteAccountsConfig {
    /// On the indexer, the recomputer reads every indexed Vote and Stake account.
    pub fn check_required_indexer_modules(&self, config: &IndexConfig) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        anyhow::ensure!(
            config.programs.supports_vote_accounts(),
            "vote-accounts requires the Vote and Stake programs in the [programs] filter"
        );
        Ok(())
    }
}

/// The `[supply]` section. Enabled by presence with `enabled = true`.
#[derive(Deserialize, Debug, Clone)]
#[serde(deny_unknown_fields)]
pub struct SupplyConfig {
    #[serde(default)]
    pub enabled: bool,
    /// Accounts kept resident in the hot-accounts map, about 65 bytes each.
    /// Stake accounts live in the non-circulating stake map instead.
    #[serde(
        rename = "hot-accounts",
        default = "SupplyConfig::default_hot_accounts"
    )]
    pub hot_accounts: usize,
}

impl SupplyConfig {
    const fn default_hot_accounts() -> usize {
        1_000_000
    }
}

/// `[token-largest-accounts]` (`getTokenLargestAccounts`). Off unless it is present with
/// `enabled = true`. The indexer creates the `token_mint_amount` indexes; the API serves the method.
#[derive(Deserialize, Debug, Clone, Default)]
#[serde(deny_unknown_fields)]
pub struct TokenLargestAccountsConfig {
    #[serde(default)]
    pub enabled: bool,
}

impl TokenLargestAccountsConfig {
    /// On the API, the indexer must index both token programs, or the top 20 misses accounts.
    pub fn check_required_api_modules(&self, indexer_filter: &AccountSelectorConfig) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        anyhow::ensure!(
            indexer_filter.supports_token_largest_accounts(),
            "token-largest-accounts requires the indexer to index both token programs"
        );
        Ok(())
    }

    /// On the indexer, the index holds the token accounts of both token programs.
    pub fn check_required_indexer_modules(&self, config: &IndexConfig) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        anyhow::ensure!(
            config.programs.supports_token_largest_accounts(),
            "token-largest-accounts requires both token programs in the [programs] filter"
        );
        Ok(())
    }
}

/// `[largest-accounts]` (`getLargestAccounts`). Off unless it is present with `enabled = true`.
/// The indexer creates the `lamports` indexes; the API serves the method.
#[derive(Deserialize, Debug, Clone, Default)]
#[serde(deny_unknown_fields)]
pub struct LargestAccountsConfig {
    #[serde(default)]
    pub enabled: bool,
}

impl LargestAccountsConfig {
    /// On the API, the `circulating` and `nonCirculating` filters read the `[supply]` module's
    /// non-circulating member list, and the indexer must index every program.
    pub fn check_required_api_modules(
        &self,
        config: &ApiConfig,
        indexer_filter: &AccountSelectorConfig,
    ) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        anyhow::ensure!(
            config.supply_enabled(),
            "largest-accounts requires [supply] enabled = true"
        );
        anyhow::ensure!(
            indexer_filter.supports_largest_accounts(),
            "largest-accounts requires the indexer to have an unfiltered [programs] filter"
        );
        Ok(())
    }

    /// On the indexer, the largest accounts can belong to any program, and `[supply]` keeps the
    /// non-circulating member list that the filters read.
    pub fn check_required_indexer_modules(&self, config: &IndexConfig) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        anyhow::ensure!(
            config.programs.supports_largest_accounts(),
            "largest-accounts requires an unfiltered [programs] filter"
        );
        anyhow::ensure!(
            config.supply_enabled(),
            "largest-accounts requires [supply] enabled = true"
        );
        Ok(())
    }
}

#[derive(Deserialize, Debug, Clone)]
pub struct HashCheckerConfig {
    #[serde(
        rename = "time-limit",
        default,
        deserialize_with = "deserialize_duration"
    )]
    pub time_limit: Option<Duration>,
    #[serde(rename = "slot-limit")]
    pub slot_limit: Option<u64>,
}

impl IndexConfig {
    pub fn get_prom_metrics_collector_endpoint(&self) -> SocketAddr {
        SocketAddr::from_str(&format!(
            "{}:{}",
            self.metrics.host.as_ref().map_or("0.0.0.0", |v| v),
            self.metrics
                .port
                .unwrap_or(DEFAULT_API_PROM_METRICS_COLLECTOR_PORT)
        ))
        .expect("error getting prom metrics collector endpoint")
    }

    fn default_finalize_slot_buffer_size() -> usize {
        1000
    }

    const fn default_cleanup_interval_slots() -> u64 {
        1
    }

    const fn default_cleanup_delay_slots() -> u64 {
        1
    }

    const fn default_cleanup_batch_size() -> usize {
        500
    }

    pub fn supply_enabled(&self) -> bool {
        self.supply.as_ref().is_some_and(|supply| supply.enabled)
    }

    pub fn largest_accounts_enabled(&self) -> bool {
        self.largest_accounts
            .as_ref()
            .is_some_and(|gla| gla.enabled)
    }

    pub fn token_largest_accounts_enabled(&self) -> bool {
        self.token_largest_accounts
            .as_ref()
            .is_some_and(|gtla| gtla.enabled)
    }

    pub fn mint_cache_enabled(&self) -> bool {
        self.mint_cache.as_ref().is_some_and(|mints| mints.enabled)
    }

    pub fn accounts_owner_map_enabled(&self) -> bool {
        self.accounts_owner_map
            .as_ref()
            .is_some_and(|owner_map| owner_map.enabled)
    }

    pub fn check_programs_filter_requires_owner_map(&self) -> Result<()> {
        anyhow::ensure!(
            !self.programs.requires_owner_map() || self.accounts_owner_map_enabled(),
            "a [programs] filter requires [accounts-owner-map] enabled = true"
        );
        Ok(())
    }

    pub fn vote_accounts_enabled(&self) -> bool {
        self.vote_accounts.as_ref().is_some_and(|vote| vote.enabled)
    }
}

#[derive(Deserialize, Debug, Clone)]
pub struct SnapshotConfigOnIndexer {
    pub tracker_endpoint: TrackerConfig,
    /// The maximum number of `AccountsFile` to process simultaneously
    #[serde(rename = "accounts-file-concurency")]
    pub accounts_file_concurency: Option<usize>,
    /// Enable/disable flags for the indexes created on `snapshot_accounts` after ingest.
    /// Mirrors `SnapshotConfig.pg_indexes` so a snapshot triggered by the indexer (self-healing,
    /// startup processing) uses the same per-index toggles as a stand-alone snapshot run.
    #[serde(rename = "pg-indexes", default)]
    pub pg_indexes: SnapshotPgIndexesConfig,
    /// Maximum number of consecutive gap-filling iterations that may fail to fetch a covering
    /// snapshot pair from the tracker before the self-healing task gives up and fails the indexer.
    /// The counter resets as soon as a snapshot pair is fetched successfully.
    #[serde(
        rename = "gap-fill-max-snapshot-retries",
        default = "SnapshotConfigOnIndexer::default_gap_fill_max_snapshot_retries"
    )]
    pub gap_fill_max_snapshot_retries: u32,
}

impl SnapshotConfigOnIndexer {
    pub fn default_gap_fill_max_snapshot_retries() -> u32 {
        10
    }
}

impl TryLoadConfig for IndexConfig {}

#[derive(Deserialize, Debug, Clone)]
pub struct SnapshotConfig {
    /// The maximum number of `AccountsFile` to process simultaneously
    #[serde(rename = "accounts-file-concurency")]
    pub accounts_file_concurency: Option<usize>,
    pub database: DatabaseConfig,
    pub tracker_endpoint: TrackerConfig,
    pub metrics: MetricsConfig,
    pub programs: AccountSelectorConfig,
    /// Enable/disable flags for indexes created on `snapshot_accounts` after ingest.
    #[serde(rename = "pg-indexes", default)]
    pub pg_indexes: SnapshotPgIndexesConfig,
    /// Seeds `epoch_stakes` from the snapshot when present with `enabled = true`.
    #[serde(rename = "vote-accounts", default)]
    pub vote_accounts: Option<VoteAccountsConfig>,
}

impl TryLoadConfig for SnapshotConfig {}

impl SnapshotConfig {
    pub fn vote_accounts_enabled(&self) -> bool {
        self.vote_accounts.as_ref().is_some_and(|vote| vote.enabled)
    }
}

#[derive(Deserialize, Debug)]
pub struct ServerConfig {
    pub host: Option<String>,
    pub port: Option<u16>,
    #[serde(
        rename = "max-connections",
        default = "ServerConfig::default_max_connections"
    )]
    pub max_connections: u32,
    #[serde(
        rename = "batch-handling-max-concurrency",
        default = "ServerConfig::default_batch_handling_max_concurrency"
    )]
    pub batch_handling_max_concurrency: usize,
    /// Unset (default) sends all `getProgramAccounts` rows as one batch. Setting it
    /// streams in batches of this size; see "Streamed Responses" in the README.
    #[serde(rename = "gpa-stream-batch-size", default)]
    pub gpa_stream_batch_size: Option<NonZeroUsize>,
    #[serde(
        rename = "request-timeout",
        default = "ServerConfig::default_request_timeout",
        deserialize_with = "deserialize_duration_required"
    )]
    pub request_timeout: Duration,
    #[serde(
        rename = "max-multiple-accounts",
        default = "ServerConfig::default_max_multiple_accounts"
    )]
    pub max_multiple_accounts: usize,
}

impl ServerConfig {
    pub fn default_max_connections() -> u32 {
        100
    }

    pub fn default_request_timeout() -> Duration {
        Duration::from_secs(60)
    }

    pub fn default_batch_handling_max_concurrency() -> usize {
        5
    }

    pub const fn default_max_multiple_accounts() -> usize {
        100
    }
}

#[derive(Deserialize, Debug, Clone)]
pub struct MetricsConfig {
    pub host: Option<String>,
    pub port: Option<u16>,
    #[serde(
        rename = "subscription-id-key",
        default = "MetricsConfig::default_subscription_id_key"
    )]
    pub subscription_id_key: String,

    /// Request header carrying the caller's request ID.
    #[serde(
        rename = "request-id-key",
        default = "MetricsConfig::default_request_id_key"
    )]
    pub request_id_key: String,

    /// Enable the per-client-IP egress bandwidth metrics module (peak gauge +
    /// throughput histogram). Off by default.
    #[serde(rename = "client-ip-bandwidth-enabled", default)]
    pub client_ip_bandwidth_enabled: bool,

    /// Request header carrying the client IP, used to group the per-client-IP
    /// bandwidth metrics and recorded as a trace span field. When unset — or
    /// when the header is absent on a request — all bandwidth folds into a
    /// single placeholder label and the span field reports that placeholder.
    #[serde(rename = "client-ip-key", default)]
    pub client_ip_key: Option<String>,
}

impl MetricsConfig {
    fn default_subscription_id_key() -> String {
        "x-subscription-id".to_string()
    }

    fn default_request_id_key() -> String {
        "x-request-id".to_string()
    }
}

#[derive(Deserialize, Debug, Clone, Copy, PartialEq, Eq, Default)]
#[serde(rename_all = "kebab-case")]
pub enum ProcessedCommitmentBehavior {
    #[default]
    Reject,
    UseConfirmed,
}

/// How the API responds when the node is unhealthy (the `slots.health` flag is
/// unset / the slot syncronizer reports unhealthy).
#[derive(Deserialize, Debug, Clone, Copy, PartialEq, Eq, Default)]
#[serde(rename_all = "kebab-case")]
pub enum UnhealthyResponseBehavior {
    /// Return JSON-RPC error `-32005` (`Node is unhealthy`) with HTTP `200 OK` (default).
    #[default]
    JsonRpcError,
    /// Return an HTTP `503 Service Unavailable` response instead.
    HttpUnavailable,
}

#[derive(Deserialize, Debug)]
pub struct ApiConfig {
    pub database: DatabaseConfig,
    pub server: ServerConfig,
    pub metrics: MetricsConfig,
    /// Optional. When omitted, the query tracker integration is disabled: the
    /// API runs without reporting query patterns and automatic index creation
    /// is unavailable.
    #[serde(rename = "query-tracker-client", default)]
    pub query_tracker_client: Option<QueryTrackerClientConfig>,
    #[serde(
        rename = "slot-syncronizer",
        default = "SlotSyncronizerConfig::default_enabled"
    )]
    pub slot_syncronizer: SlotSyncronizerConfig,
    #[serde(rename = "processed-commitment", default)]
    pub processed_commitment: ProcessedCommitmentBehavior,
    /// How the API responds to requests while the node is unhealthy.
    #[serde(rename = "unhealthy-response", default)]
    pub unhealthy_response: UnhealthyResponseBehavior,
    #[serde(rename = "gpa-cache")]
    pub gpa_cache: Option<GpaCacheConfig>,
    #[serde(rename = "genesis-hash", default = "ApiConfig::default_genesis_hash")]
    pub genesis_hash: String,
    /// Enable it together with the indexer's `[accounts-owner-map]`. See
    /// `modules::account_owner_map`.
    #[serde(rename = "accounts-owner-map", default)]
    pub accounts_owner_map: Option<AccountsOwnerMapConfig>,
    /// Serves getSupply from the supply ring. Set it together with the indexer's
    /// `[supply]` section.
    #[serde(default)]
    pub supply: Option<MethodSection>,
    /// The API serves `getLargestAccounts` when this section is present with `enabled = true`.
    /// Enable it only with the indexer's `[largest-accounts]`. Requires `[supply]`.
    #[serde(rename = "largest-accounts", default)]
    pub largest_accounts: Option<LargestAccountsConfig>,
    /// The API serves `getTokenLargestAccounts` when this section is present with
    /// `enabled = true`. Enable it only with the indexer's `[token-largest-accounts]`.
    #[serde(rename = "token-largest-accounts", default)]
    pub token_largest_accounts: Option<TokenLargestAccountsConfig>,
    /// The API gRPC feed: blocks with accounts at processed commitment. Required by
    /// `[processed-accounts]` and `[mint-cache]`.
    #[serde(default)]
    pub grpc: Option<ApiGrpcConfig>,
    /// Serves processed commitment for getAccountInfo, getMultipleAccounts, getBalance,
    /// getTokenAccountBalance, getTokenSupply and getSlot. Requires `[grpc]` and `[slot-syncronizer]`.
    #[serde(rename = "processed-accounts", default)]
    pub processed_accounts: Option<ProcessedAccountsConfig>,
    /// Keeps the mint data `jsonParsed` needs in memory. Requires `[grpc]`, `[slot-syncronizer]`
    /// and the indexer's `[mint-cache]`.
    #[serde(rename = "mint-cache", default)]
    pub mint_cache: Option<MintCacheConfig>,
    /// Bounds how many full scans of the listed big mints run at once. See
    /// `modules::big_mint_scans` in the API.
    #[serde(rename = "big-mint-scans", default)]
    pub big_mint_scans: Option<BigMintScansConfig>,
    /// Serves getVoteAccounts from `epoch_stakes`. Set it together with the indexer's
    /// `[vote-accounts]` section.
    #[serde(rename = "vote-accounts", default)]
    pub vote_accounts: Option<VoteAccountsConfig>,
}

/// The `[big-mint-scans]` API section. A token gPA on one of `mints` without an owner filter or a
/// 32-byte delegate filter waits while `max-concurrent` of them run, then runs with the planner
/// settings.
#[derive(Deserialize, Debug, Clone)]
#[serde(deny_unknown_fields)]
pub struct BigMintScansConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub mints: Vec<PubkeyDef>,
    #[serde(
        rename = "max-concurrent",
        default = "BigMintScansConfig::default_max_concurrent"
    )]
    pub max_concurrent: usize,
    /// `max_parallel_workers_per_gather` for these scans; the server setting when unset.
    #[serde(rename = "max-parallel-workers", default)]
    pub max_parallel_workers: Option<u32>,
    /// Turns plain index scans off for these scans, so the planner uses a bitmap heap scan.
    #[serde(rename = "bitmap-scan", default)]
    pub bitmap_scan: bool,
}

impl BigMintScansConfig {
    const fn default_max_concurrent() -> usize {
        2
    }
}

/// The Yellowstone gRPC endpoint of the API feed. See `modules::grpc`. The connection knobs
/// default to the values the indexer runs with.
#[derive(Deserialize, Debug, Clone)]
#[serde(deny_unknown_fields)]
pub struct ApiGrpcConfig {
    #[serde(default)]
    pub enabled: bool,
    /// Yellowstone gRPC endpoint that allows processed commitment.
    #[serde(default)]
    pub endpoint: String,
    /// Sent as the `x-token` header.
    #[serde(rename = "x-token", default)]
    pub x_token: Option<Redacted<String>>,
    /// Connect and request timeout, in seconds.
    #[serde(default = "ApiGrpcConfig::default_timeout")]
    pub timeout: u64,
    #[serde(
        rename = "max-grpc-errors",
        default = "ApiGrpcConfig::default_max_grpc_errors"
    )]
    pub max_grpc_errors: usize,
    #[serde(
        rename = "reconnect-give-up",
        default = "GrpcConfig::default_reconnect_give_up",
        deserialize_with = "deserialize_duration_required"
    )]
    pub reconnect_give_up: Duration,
    #[serde(
        rename = "reconnect-backoff",
        default = "GrpcConfig::default_reconnect_backoff",
        deserialize_with = "deserialize_duration_required"
    )]
    pub reconnect_backoff: Duration,
    #[serde(
        rename = "reconnect-from-slot-retain",
        default = "GrpcConfig::default_reconnect_from_slot_retain",
        deserialize_with = "deserialize_duration_required"
    )]
    pub reconnect_from_slot_retain: Duration,
}

impl ApiGrpcConfig {
    const fn default_timeout() -> u64 {
        60
    }
    const fn default_max_grpc_errors() -> usize {
        1
    }

    /// The indexer `[grpc]` shape that `modules::grpc` takes. Indexer-only fields keep their defaults.
    pub fn to_grpc_config(&self) -> GrpcConfig {
        GrpcConfig {
            endpoint: self.endpoint.clone(),
            x_token: self.x_token.clone(),
            timeout: self.timeout,
            jobs: None,
            sources_channel_size: GrpcConfig::default_sources_channel_size(),
            chunk_size: GrpcConfig::default_chunk_size(),
            max_chunk_bytes_data: GrpcConfig::default_max_chunk_bytes_data(),
            max_grpc_errors: self.max_grpc_errors,
            reconnect_give_up: self.reconnect_give_up,
            reconnect_backoff: self.reconnect_backoff,
            reconnect_from_slot_retain: self.reconnect_from_slot_retain,
        }
    }
}

/// The in-memory processed blocks around the Postgres confirmed slot, fed by the
/// `[grpc]` feed. See `modules::processed`.
#[derive(Deserialize, Debug, Clone)]
#[serde(deny_unknown_fields)]
pub struct ProcessedAccountsConfig {
    #[serde(default)]
    pub enabled: bool,
}

impl ProcessedAccountsConfig {
    /// An enabled `[processed-accounts]` needs the `[grpc]` feed and the slot syncronizer anchor.
    pub fn check_required_modules(&self, config: &ApiConfig) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        anyhow::ensure!(
            config.grpc_enabled(),
            "processed-accounts requires [grpc] enabled = true"
        );
        anyhow::ensure!(
            config.slot_syncronizer.enabled,
            "processed-accounts requires [slot-syncronizer] enabled = true"
        );
        Ok(())
    }
}

/// The `[accounts-owner-map]` section of the API and the indexer. See `modules::account_owner_map`.
#[derive(Deserialize, Debug, Clone)]
#[serde(deny_unknown_fields)]
pub struct AccountsOwnerMapConfig {
    #[serde(default)]
    pub enabled: bool,
}

/// The `[mint-cache]` section of the API and the indexer. See `modules::mint_cache`.
#[derive(Deserialize, Debug, Clone)]
#[serde(deny_unknown_fields)]
pub struct MintCacheConfig {
    #[serde(default)]
    pub enabled: bool,
    /// Indexer only: how many slots pass between two writes of the changed mints to `mints`.
    #[serde(
        rename = "db-write-interval-slots",
        default = "MintCacheConfig::default_db_write_interval_slots"
    )]
    pub db_write_interval_slots: u64,
}

impl MintCacheConfig {
    /// About 2.5 minutes with Alpenglow's 150 ms slots.
    const fn default_db_write_interval_slots() -> u64 {
        1_000
    }

    /// On the API, an enabled `[mint-cache]` needs the `[grpc]` feed and the slot syncronizer,
    /// which applies each confirmed slot's mint changes.
    pub fn check_required_api_modules(&self, config: &ApiConfig) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        anyhow::ensure!(
            config.grpc_enabled(),
            "mint-cache requires [grpc] enabled = true"
        );
        anyhow::ensure!(
            config.slot_syncronizer.enabled,
            "mint-cache requires [slot-syncronizer] enabled = true"
        );
        Ok(())
    }

    /// On the indexer, an enabled `[mint-cache]` fills `mints` after the snapshot load, and must
    /// see every write of both token programs.
    pub fn check_required_indexer_modules(&self, config: &IndexConfig) -> Result<()> {
        use crate::utils::token::{LEGACY_TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID};
        if !self.enabled {
            return Ok(());
        }
        anyhow::ensure!(
            config.snapshot.is_some(),
            "mint-cache requires the [snapshot] section"
        );
        anyhow::ensure!(
            config
                .programs
                .is_program_selected(&LEGACY_TOKEN_PROGRAM_ID)
                && config.programs.is_program_selected(&TOKEN_2022_PROGRAM_ID),
            "mint-cache requires both token programs in the [programs] filter"
        );
        Ok(())
    }
}

/// Config section for an optional API method; the method is served only when
/// the section is present with `enabled = true`.
#[derive(Deserialize, Debug, Clone, Default)]
#[serde(deny_unknown_fields)]
pub struct MethodSection {
    #[serde(default)]
    pub enabled: bool,
}

/// Config for the `cache` optional module for the API.
#[derive(Deserialize, Debug, Clone)]
#[serde(try_from = "GpaCacheConfigRaw")]
pub struct GpaCacheConfig {
    /// Max total size of the cache in bytes.
    pub max_total_bytes: usize,
    /// Used to avoid small queries for which the cache is not worth it.
    /// And for avoid cleaning up more relevant queries.
    pub min_bytes_per_query: usize,
    /// Optional upper bound (in bytes) on the size of a query that is eligible
    /// for eviction. Queries larger than this are kept in the cache and never
    /// evicted by cleanup (they remain until replaced by a newer version of the
    /// same query). `None` (key omitted) means every cached query is evictable.
    pub max_bytes_query_cleanup: Option<usize>,
    /// Max fraction of `max_total_bytes` that pinned (non-evictable) queries may
    /// collectively occupy. When pinned usage exceeds this cap, the oldest
    /// pinned queries are evicted via the normal cleanup process until usage is
    /// back under the cap. Required when `max_bytes_query_cleanup` is set, and
    /// ignored otherwise (no query is pinned without `max_bytes_query_cleanup`).
    pub max_pinned_bytes_ratio: Option<f64>,
    /// Keeps the cached queries of `grpc_feed_owners` current from the `[grpc]` feed.
    pub grpc_feed_enabled: bool,
    /// The programs whose cached queries the gRPC feed keeps current.
    pub grpc_feed_owners: Vec<Pubkey>,
}

/// Raw, file-facing shape of [`GpaCacheConfig`]. Deserialized first so we can
/// run cross-field validation in `TryFrom` before exposing the typed config.
#[derive(Deserialize, Debug, Clone)]
struct GpaCacheConfigRaw {
    #[serde(rename = "max-total-bytes")]
    max_total_bytes: usize,
    #[serde(rename = "min-bytes-per-query")]
    min_bytes_per_query: usize,
    #[serde(rename = "max-bytes-query-cleanup", default)]
    max_bytes_query_cleanup: Option<usize>,
    #[serde(rename = "max-pinned-bytes-ratio", default)]
    max_pinned_bytes_ratio: Option<f64>,
    #[serde(rename = "grpc-feed-enabled", default)]
    grpc_feed_enabled: bool,
    #[serde(rename = "grpc-feed-owners", default)]
    grpc_feed_owners: Vec<PubkeyDef>,
}

impl TryFrom<GpaCacheConfigRaw> for GpaCacheConfig {
    type Error = String;

    fn try_from(raw: GpaCacheConfigRaw) -> std::result::Result<Self, Self::Error> {
        if raw.max_bytes_query_cleanup.is_some() && raw.max_pinned_bytes_ratio.is_none() {
            return Err(
                "`max-pinned-bytes-ratio` is required when `max-bytes-query-cleanup` is set"
                    .to_string(),
            );
        }

        if let Some(ratio) = raw.max_pinned_bytes_ratio
            && !(ratio > 0.0 && ratio <= 1.0)
        {
            return Err(format!(
                "`max-pinned-bytes-ratio` must be greater than 0.0 and at most 1.0, got {ratio}"
            ));
        }

        let grpc_feed_owners: Vec<Pubkey> = raw.grpc_feed_owners.into_iter().map(|o| o.0).collect();
        if raw.grpc_feed_enabled && grpc_feed_owners.is_empty() {
            return Err("`grpc-feed-owners` must list at least one program when `grpc-feed-enabled` is true".to_string());
        }
        // Token-program `jsonParsed` needs mint data, which the feed does not encode.
        if let Some(owner) = grpc_feed_owners
            .iter()
            .find(|owner| crate::utils::token::is_token_program(owner))
        {
            return Err(format!(
                "`grpc-feed-owners` does not support the token program {owner}"
            ));
        }

        Ok(Self {
            max_total_bytes: raw.max_total_bytes,
            min_bytes_per_query: raw.min_bytes_per_query,
            max_bytes_query_cleanup: raw.max_bytes_query_cleanup,
            max_pinned_bytes_ratio: raw.max_pinned_bytes_ratio,
            grpc_feed_enabled: raw.grpc_feed_enabled,
            grpc_feed_owners,
        })
    }
}

impl GpaCacheConfig {
    /// The owners the gRPC feed keeps current; empty when the feed is disabled.
    pub fn feed_owners(&self) -> &[Pubkey] {
        if self.grpc_feed_enabled {
            &self.grpc_feed_owners
        } else {
            &[]
        }
    }

    /// The gRPC feed needs `[grpc]` and the slot syncronizer, which applies each slot before publishing it.
    pub fn check_required_api_modules(&self, config: &ApiConfig) -> Result<()> {
        if !self.grpc_feed_enabled {
            return Ok(());
        }
        anyhow::ensure!(
            config.grpc_enabled(),
            "gpa-cache grpc-feed-enabled requires [grpc] enabled = true"
        );
        anyhow::ensure!(
            config.slot_syncronizer.enabled,
            "gpa-cache grpc-feed-enabled requires [slot-syncronizer] enabled = true"
        );
        Ok(())
    }
}

/// Keeps the slots in memory from Postgres `LISTEN`/`NOTIFY`. A leftover `interval_ms` key is ignored.
#[derive(Deserialize, Debug, Clone)]
pub struct SlotSyncronizerConfig {
    pub enabled: bool,
}

impl SlotSyncronizerConfig {
    pub fn default_enabled() -> Self {
        Self { enabled: true }
    }
}

/// How creation candidates are ranked when the tracker decides which index to
/// build next. The score is computed on read from the stored demand columns, so
/// changing this takes effect immediately without any data migration. See the
/// query tracker's `prioritization` module for the exact `ORDER BY` mapping.
#[derive(Deserialize, Debug, Clone, Copy, PartialEq, Default)]
#[serde(rename_all = "kebab-case")]
pub enum PriorityMode {
    /// Rank by how many requests demanded the pattern (most frequent first).
    #[default]
    Frequency,
    /// Rank by accumulated DB cost in microseconds (heaviest total load first).
    Cost,
    /// Rank by average cost per request, so individually expensive but rarer
    /// patterns still rise to the top ("huge queries first").
    CostPerHit,
    /// Rank by average cost-per-hit scaled by a weighted blend of **windowed**
    /// activity. Unlike the other modes — which rank on lifetime totals — this
    /// one uses the per-window counts maintained by the score roll task, so it
    /// reflects *current* throughput and both creation and eviction rank by the
    /// same number.
    ///
    /// Score: `(avg_cost * gain) * (1 + demand_weight*demand +
    /// supply_weight*(supply/2) + failure_weight*failed)`, where `avg_cost =
    /// total_cost_us / demand_count`, each count is the value observed in the
    /// last window, and `gain = 1 + latency_weight * ln(latency_ratio)` scales
    /// `avg_cost` by how much faster the pattern is *with* the index than without
    /// (see `latency_weight`), where `latency_ratio = (without_index_compensation_factor
    /// × without) / with`. The `ln` is what keeps that scaling well-behaved:
    /// it grows slowly, so a wildly faster index (`latency_ratio` in the tens or
    /// hundreds) is compressed instead of dominating the ranking, while staying
    /// symmetric — `ln(1) = 0` is neutral and a harmful index (`ratio < 1`) gives
    /// a negative log that drags the score down. The `+ 1` baseline keeps the
    /// volume factor non-zero, so a zero-activity pattern just ranks by
    /// `avg_cost * gain` (no special-casing, and no ties at zero when evicting).
    ///
    /// The weights (and the measurement window) only make sense here, so they
    /// live inside the variant. In TOML this is a table while the other modes
    /// stay bare strings:
    /// `priority-mode = { weighted = { demand-weight = 1.0, rate-window = "1h" } }`.
    /// All weights default `0.0`, which collapses the score to plain average
    /// cost-per-hit (and needs no rate roll).
    Weighted {
        /// Weight on demand (request count in the window). Default `0.0`.
        #[serde(rename = "demand-weight", default)]
        demand_weight: f64,
        /// Weight on supply (`idx_scan` in the window, halved via
        /// `SCANS_PER_REQUEST` so it is comparable to demand). Only contributes
        /// for created indexes — candidates have no supply yet. Default `0.0`.
        #[serde(rename = "supply-weight", default)]
        supply_weight: f64,
        /// Weight on failed/timed-out requests in the window, to prioritize
        /// patterns that currently *cannot* be served without an index.
        /// Default `0.0`.
        #[serde(rename = "failure-weight", default)]
        failure_weight: f64,
        /// Weight on the measured latency **gain** from the index — the ratio of
        /// the (compensated) without-index average cost to the with-index
        /// average. Applied to `avg_cost` as `gain = 1 + latency_weight *
        /// ln(latency_ratio)`, so a clearly helpful index (ratio > 1) boosts the
        /// score while a harmful one (ratio < 1) drags it down; `ln` smooths
        /// extreme ratios. The without-index side is first scaled by
        /// `without-index-compensation-factor` (a top-level key, since the
        /// regression guard applies it too). Stays neutral (`gain = 1`) until the
        /// pattern has served requests both with and without the index (so a
        /// ratio can be formed), or when the weight is `0`. Default `0.0`.
        #[serde(rename = "latency-weight", default)]
        latency_weight: f64,
        /// Window over which the demand/supply/failure counts are measured. A
        /// background task snapshots the counters at this cadence and stores the
        /// per-window deltas the score reads. Default `1h`.
        #[serde(
            rename = "rate-window",
            default = "PriorityMode::default_rate_window",
            deserialize_with = "deserialize_duration_required"
        )]
        rate_window: Duration,
    },
}

impl PriorityMode {
    fn default_rate_window() -> Duration {
        Duration::from_secs(3600)
    }

    /// The measurement window when this mode needs one (only `Weighted`).
    pub fn rate_window(&self) -> Option<Duration> {
        match self {
            PriorityMode::Weighted { rate_window, .. } => Some(*rate_window),
            _ => None,
        }
    }

    /// Whether this mode needs the windowed score columns maintained. Only
    /// `Weighted` with at least one non-zero weight does; an all-zero `Weighted`
    /// collapses to plain average cost-per-hit and needs no rate roll.
    pub fn uses_windowed_rate(&self) -> bool {
        matches!(
            self,
            PriorityMode::Weighted { demand_weight, supply_weight, failure_weight, .. }
                if *demand_weight != 0.0 || *supply_weight != 0.0 || *failure_weight != 0.0
        )
    }
}

/// What the tracker does when a created index measures **slower** than the same
/// pattern was *without* it (a latency regression). An index becomes eligible
/// for the guard once it is older than `index-min-age-grace` — the same
/// lifetime gate idle eviction uses — by which point it has had time to gather
/// with-index latency to compare against its frozen without-index baseline.
#[derive(Deserialize, Debug, Clone, Copy, PartialEq, Eq, Default)]
#[serde(rename_all = "kebab-case")]
pub enum IndexRegressionGuard {
    /// Ignore latency regressions entirely (no logging, no action).
    #[default]
    Off,
    /// Log a warning and increment a metric, but keep the index in place.
    Warn,
    /// Drop the index pair and mark the pattern `rejected`, so it is not rebuilt
    /// until fresh without-index samples show the pattern is now *slower*
    /// without the index than it was with it.
    Evict,
}

/// Configuration for the query tracker service.
///
/// The tracker is persistence-first: all demand/supply state lives in the
/// `index_patterns` table, so every knob here only tunes *behavior* (what to
/// build, when to evict), never durability. Defaults reproduce the previous
/// hardcoded behavior so existing deployments need no config changes.
#[derive(Deserialize, Debug, Clone)]
pub struct QueryTrackerConfig {
    // ---- creation ---------------------------------------------------------
    /// Master switch for building database indexes. When false the creation
    /// loop is not spawned; demand is still recorded so a later flip has
    /// history to act on.
    #[serde(
        rename = "create-database-indexes",
        default = "QueryTrackerConfig::default_create_database_indexes"
    )]
    pub create_database_indexes: bool,
    /// Minimum demand count a pattern must reach before it becomes a creation
    /// candidate. Filters out one-off queries.
    #[serde(
        rename = "index-generation-threshold",
        default = "QueryTrackerConfig::default_index_generation_threshold"
    )]
    pub index_generation_threshold: u32,
    /// Poll interval of the creation loop: how often it wakes to pick the next
    /// highest-priority candidate.
    #[serde(
        rename = "index-creation-delay",
        default = "QueryTrackerConfig::default_index_creation_delay",
        deserialize_with = "deserialize_duration_required"
    )]
    pub index_creation_delay: Duration,

    // ---- prioritization ---------------------------------------------------
    /// How candidates are ranked. See [`PriorityMode`].
    #[serde(rename = "priority-mode", default)]
    pub priority_mode: PriorityMode,
    /// Only patterns whose average cost-per-hit reaches this many microseconds
    /// are eligible for creation. `None` disables the gate.
    #[serde(
        rename = "cost-eligibility-threshold-us",
        default = "QueryTrackerConfig::default_cost_eligibility_threshold_us"
    )]
    pub cost_eligibility_threshold_us: Option<u64>,

    // ---- program scoping --------------------------------------------------
    /// Programs to include in index creation; empty means "all". Use either
    /// this or `excluded-programs`, not both.
    #[serde(rename = "included-programs", default)]
    pub included_programs: Vec<PubkeyDef>,
    /// Programs to exclude from index creation.
    #[serde(rename = "excluded-programs", default)]
    pub excluded_programs: Vec<PubkeyDef>,

    // ---- backpressure -----------------------------------------------------
    /// URL of the indexer metrics endpoint used to gate DDL under ingest load.
    #[serde(
        rename = "indexer-metrics",
        deserialize_with = "QueryTrackerConfig::deserialize_indexer_metrics"
    )]
    pub indexer_metrics: String,
    /// If `cloudbreak_finalize_slot_handler_queue_size` exceeds this, CREATE and
    /// DROP INDEX are deferred (they take heavy locks on hot tables).
    #[serde(
        rename = "indexer-metrics-threshold",
        default = "QueryTrackerConfig::default_indexer_metrics_threshold"
    )]
    pub indexer_metrics_threshold: u64,
    /// If `cloudbreak_cleanup_lag_slots` exceeds this, CREATE and DROP INDEX are deferred.
    /// The indexer's finalize queue stops reflecting database pressure once cleanup is
    /// decoupled from the finalize worker, so this gauge is the second signal. An indexer
    /// that does not publish it reads as no pressure.
    #[serde(
        rename = "indexer-cleanup-lag-threshold",
        default = "QueryTrackerConfig::default_indexer_cleanup_lag_threshold"
    )]
    pub indexer_cleanup_lag_threshold: u64,
    /// Optional cap on the total number of indexes on the target table.
    #[serde(rename = "max-auto-indexes", default)]
    pub max_auto_indexes: Option<usize>,

    // ---- eviction ---------------------------------------------------------
    /// Master switch for usage-based eviction. Off by default; when off the
    /// eviction task is not spawned.
    #[serde(
        rename = "index-eviction-enabled",
        default = "QueryTrackerConfig::default_index_eviction_enabled"
    )]
    pub index_eviction_enabled: bool,
    /// When `true`, the eviction pass marks the whole node **unhealthy** (via the
    /// shared `service_health` / `slots.health` flag) for the duration of the idle
    /// trim loop, then healthy again once it finishes — so a load balancer reading
    /// that flag drains traffic away from the node while `DROP INDEX` holds heavy
    /// `ACCESS EXCLUSIVE` locks.
    ///
    /// Off by default. It writes the *same shared* health row the indexer uses, so
    /// only enable it where the query tracker is the authority that may flip node
    /// health: if another process on the node also toggles it, the two can clobber
    /// each other (e.g. this restores healthy while the indexer wanted unhealthy).
    #[serde(
        rename = "mark-unhealthy-for-eviction",
        default = "QueryTrackerConfig::default_mark_unhealthy_for_eviction"
    )]
    pub mark_unhealthy_for_eviction: bool,
    /// When `true`, an index must also be idle by **supply** (`last_seen_used` /
    /// `idx_scan` unchanged for `index-min-idle`) to be eviction-eligible, in
    /// addition to demand-idle. Off by default: eligibility is demand-idle +
    /// age-grace only.
    ///
    /// The supply signal is useful when you want a more conservative drop set
    /// (indexes Postgres is still scanning stay protected even with no tracked
    /// API demand). The cost is that the eviction-pass supply refresh bumps
    /// `last_seen_used` for every index whose `idx_scan` moved since the last
    /// pass, which can collapse the eviction-candidates list for up to
    /// `index-min-idle` afterward — painful on high-rotation pattern DBs, where
    /// the creation-time value guard may then see an empty eligible set and
    /// treat `None` as "build anyway." Turn this on only if you want that extra
    /// conservatism; the collapse can also be mitigated by running eviction
    /// passes more frequently (so each refresh covers a shorter window).
    ///
    /// Applies to the shared eligibility gate used by the idle trim, the
    /// creation-time value guard, and `/debug/created?filter=eviction_candidates`.
    #[serde(
        rename = "use-supply-for-eviction",
        default = "QueryTrackerConfig::default_use_supply_for_eviction"
    )]
    pub use_supply_for_eviction: bool,
    /// How often the eviction pass runs. Keep comfortably larger than the
    /// creation rate to avoid drop/rebuild churn. Default: 1h.
    #[serde(
        rename = "index-eviction-interval",
        default = "QueryTrackerConfig::default_index_eviction_interval",
        deserialize_with = "deserialize_duration_required"
    )]
    pub index_eviction_interval: Duration,
    /// Minimum age before an index is eligible for eviction, so a freshly built
    /// index is never dropped before it has had a chance to be used. Default: 1h.
    #[serde(
        rename = "index-min-age-grace",
        default = "QueryTrackerConfig::default_index_min_age_grace",
        deserialize_with = "deserialize_duration_required"
    )]
    pub index_min_age_grace: Duration,
    /// How long a pattern must be idle before it is droppable. Demand-idle
    /// (`last_demand_at`) is always required; supply-idle (`last_seen_used`) is
    /// required only when [`Self::use_supply_for_eviction`] is on. Default: 24h.
    #[serde(
        rename = "index-min-idle",
        default = "QueryTrackerConfig::default_index_min_idle",
        deserialize_with = "deserialize_duration_required"
    )]
    pub index_min_idle: Duration,
    /// Fraction (0.0–1.0) of `max-auto-indexes` fill above which eviction is
    /// allowed to run. Below it we prefer keeping possibly-useful indexes and
    /// simply let creation slow down. Requires `max-auto-indexes`. Default: 0.9.
    #[serde(
        rename = "eviction-fill-threshold",
        default = "QueryTrackerConfig::default_eviction_fill_threshold"
    )]
    pub eviction_fill_threshold: f64,
    /// Multiplier applied to a **creation candidate's** score in the creation-time
    /// value guard, when it is compared against the index it would displace. It
    /// tunes *stickiness* toward existing indexes.
    ///
    /// Both sides are scored by the same `priority-mode`, but a `created` index
    /// carries realized signal a fresh candidate cannot have yet — its
    /// with-index latency `gain` and its `idx_scan` supply — which structurally
    /// biases the comparison toward incumbents. This factor compensates for that:
    /// `> 1.0` favors building new indexes (less sticky, more churn), `< 1.0`
    /// favors keeping incumbents (stickier), and `1.0` (default) compares the two
    /// scores as-is. Only consulted while the table is in the buffer band
    /// (at/above the fill target); below the target, creation is unguarded.
    #[serde(
        rename = "value-guard-creation-bias",
        default = "QueryTrackerConfig::default_value_guard_creation_bias"
    )]
    pub value_guard_creation_bias: f64,
    /// `lock_timeout` applied to each DROP INDEX. If the lock cannot be taken in
    /// this window the drop is skipped (with a warning) and retried next pass.
    #[serde(
        rename = "drop-lock-timeout",
        default = "QueryTrackerConfig::default_drop_lock_timeout",
        deserialize_with = "deserialize_duration_required"
    )]
    pub drop_lock_timeout: Duration,
    /// Number of extra attempts for a DROP INDEX that fails on lock timeout
    /// within the same pass. Default: 1.
    #[serde(
        rename = "drop-retries",
        default = "QueryTrackerConfig::default_drop_retries"
    )]
    pub drop_retries: u32,

    // ---- latency regression guard ----------------------------------------
    /// What to do when a created index is measured *slower* than the same
    /// pattern was without it. `off` (default) ignores it; `warn` logs and bumps
    /// a metric; `evict` drops the pair and marks the pattern `rejected` so it is
    /// not rebuilt until fresh evidence shows the index would help again. See
    /// [`IndexRegressionGuard`]. The guard runs inside the eviction pass (so it
    /// requires `index-eviction-enabled`) but is independent of the fill
    /// threshold — a harmful index is dropped even when there is room.
    #[serde(rename = "index-regression-guard", default)]
    pub index_regression_guard: IndexRegressionGuard,
    /// How many times slower *with* the index than without before it counts as a
    /// regression (e.g. `1.2` = the with-index average must exceed the
    /// without-index average by 20%). Also the hysteresis a `rejected` pattern
    /// must clear — its recent without-index average must exceed the with-index
    /// average recorded at rejection by this factor — before it is retried.
    /// Default: 1.2.
    #[serde(
        rename = "index-regression-ratio",
        default = "QueryTrackerConfig::default_index_regression_ratio"
    )]
    pub index_regression_ratio: f64,
    /// How long a pattern that was `rejected` for a latency regression must stay
    /// rejected — accumulating fresh without-index samples — before it may be
    /// retried. When this has elapsed *and* its without-index average since
    /// rejection has climbed past `index-regression-ratio ×` the with-index
    /// average recorded at rejection, it returns to `candidate`. Guards against
    /// rebuild churn on an index we already know hurt. Default: 6h.
    ///
    /// (The regression *detection* side has no separate window: an index becomes
    /// eligible for the guard once it is older than `index-min-age-grace`, the
    /// same lifetime gate idle eviction uses — long enough to have gathered
    /// with-index latency to compare against its frozen without-index baseline.)
    #[serde(
        rename = "index-regression-retry-delay",
        default = "QueryTrackerConfig::default_index_regression_retry_delay",
        deserialize_with = "deserialize_duration_required"
    )]
    pub index_regression_retry_delay: Duration,
    /// Multiplier applied to the **without-index** average cost wherever it is
    /// compared against the with-index average — that is, in the `weighted`
    /// priority mode's latency gain (`ln((factor × without) / with)`) *and* in
    /// the latency regression guard's detection and recovery comparisons.
    ///
    /// It compensates for Postgres settings that keep the two sides from being
    /// strictly comparable: a without-index `getProgramAccounts` may fan out
    /// across several parallel workers, so its wall-clock time looks small even
    /// though it burns far more CPU/IO than a single-worker index scan. A
    /// `factor > 1` inflates that measured without-index cost to reflect the
    /// resources it actually consumed, so the index earns proportionally more
    /// credit (and is less likely to be judged a regression). `1.0` (default) is
    /// a no-op — the raw wall-clock averages are compared as-is.
    #[serde(
        rename = "without-index-compensation-factor",
        default = "QueryTrackerConfig::default_without_index_compensation_factor"
    )]
    pub without_index_compensation_factor: f64,

    // ---- discrepancy detection -------------------------------------------
    /// Emit a metric/log when demand (API) and supply (`idx_scan`) diverge,
    /// surfacing indexes Postgres is ignoring despite live demand.
    #[serde(
        rename = "discrepancy-enabled",
        default = "QueryTrackerConfig::default_discrepancy_enabled"
    )]
    pub discrepancy_enabled: bool,
    /// Relative gap (0.0–1.0) between normalized demand and supply beyond which
    /// a pattern is flagged as discrepant. Default: 0.10 (10%).
    #[serde(
        rename = "discrepancy-delta",
        default = "QueryTrackerConfig::default_discrepancy_delta"
    )]
    pub discrepancy_delta: f64,

    // ---- optional: EXPLAIN sampling --------------------------------------
    /// Opt-in third signal: periodically `EXPLAIN` (not ANALYZE) a synthetic
    /// probe of each created index to see whether the planner *would* use it
    /// right now — the only signal that cleanly tells "no traffic" apart from
    /// "planner refuses". Off by default.
    #[serde(
        rename = "explain-enabled",
        default = "QueryTrackerConfig::default_explain_enabled"
    )]
    pub explain_enabled: bool,
    /// How often the EXPLAIN sampling pass runs when enabled. Default: 6h.
    #[serde(
        rename = "explain-interval",
        default = "QueryTrackerConfig::default_explain_interval",
        deserialize_with = "deserialize_duration_required"
    )]
    pub explain_interval: Duration,
}

impl QueryTrackerConfig {
    fn default_index_min_age_grace() -> Duration {
        Duration::from_secs(3600)
    }

    fn default_index_eviction_interval() -> Duration {
        Duration::from_secs(3600)
    }

    const fn default_index_eviction_enabled() -> bool {
        false
    }

    const fn default_mark_unhealthy_for_eviction() -> bool {
        false
    }

    const fn default_use_supply_for_eviction() -> bool {
        false
    }

    fn default_index_min_idle() -> Duration {
        Duration::from_secs(3600 * 24)
    }

    const fn default_eviction_fill_threshold() -> f64 {
        0.9
    }

    const fn default_value_guard_creation_bias() -> f64 {
        1.0
    }

    fn default_drop_lock_timeout() -> Duration {
        Duration::from_secs(5)
    }

    const fn default_drop_retries() -> u32 {
        1
    }

    const fn default_index_regression_ratio() -> f64 {
        1.2
    }

    fn default_index_regression_retry_delay() -> Duration {
        Duration::from_secs(6 * 3600)
    }

    const fn default_without_index_compensation_factor() -> f64 {
        1.0
    }

    const fn default_discrepancy_enabled() -> bool {
        true
    }

    const fn default_discrepancy_delta() -> f64 {
        0.10
    }

    const fn default_explain_enabled() -> bool {
        false
    }

    fn default_explain_interval() -> Duration {
        Duration::from_secs(3600 * 6)
    }

    const fn default_cost_eligibility_threshold_us() -> Option<u64> {
        None
    }

    const fn default_create_database_indexes() -> bool {
        false
    }

    const fn default_index_generation_threshold() -> u32 {
        10
    }

    fn default_index_creation_delay() -> Duration {
        Duration::from_secs(10)
    }

    fn default_indexer_metrics_threshold() -> u64 {
        5
    }

    const fn default_indexer_cleanup_lag_threshold() -> u64 {
        32
    }

    pub fn deserialize_indexer_metrics<'de, D>(deserializer: D) -> Result<String, D::Error>
    where
        D: Deserializer<'de>,
    {
        let indexer_metrics_host =
            String::deserialize(deserializer).expect("error deserializing indexer-metrics");
        if indexer_metrics_host.is_empty() {
            panic!("indexer-metrics cannot be an empty string");
        }

        Ok(format!("http://{indexer_metrics_host}/metrics"))
    }
}

impl Default for QueryTrackerConfig {
    fn default() -> Self {
        Self {
            create_database_indexes: Self::default_create_database_indexes(),
            index_generation_threshold: Self::default_index_generation_threshold(),
            index_creation_delay: Self::default_index_creation_delay(),
            priority_mode: PriorityMode::default(),
            cost_eligibility_threshold_us: Self::default_cost_eligibility_threshold_us(),
            included_programs: Vec::new(),
            excluded_programs: Vec::new(),
            indexer_metrics: String::default(),
            indexer_metrics_threshold: Self::default_indexer_metrics_threshold(),
            indexer_cleanup_lag_threshold: Self::default_indexer_cleanup_lag_threshold(),
            max_auto_indexes: None,
            index_eviction_enabled: Self::default_index_eviction_enabled(),
            mark_unhealthy_for_eviction: Self::default_mark_unhealthy_for_eviction(),
            use_supply_for_eviction: Self::default_use_supply_for_eviction(),
            index_eviction_interval: Self::default_index_eviction_interval(),
            index_min_age_grace: Self::default_index_min_age_grace(),
            index_min_idle: Self::default_index_min_idle(),
            eviction_fill_threshold: Self::default_eviction_fill_threshold(),
            value_guard_creation_bias: Self::default_value_guard_creation_bias(),
            drop_lock_timeout: Self::default_drop_lock_timeout(),
            drop_retries: Self::default_drop_retries(),
            index_regression_guard: IndexRegressionGuard::default(),
            index_regression_ratio: Self::default_index_regression_ratio(),
            index_regression_retry_delay: Self::default_index_regression_retry_delay(),
            without_index_compensation_factor: Self::default_without_index_compensation_factor(),
            discrepancy_enabled: Self::default_discrepancy_enabled(),
            discrepancy_delta: Self::default_discrepancy_delta(),
            explain_enabled: Self::default_explain_enabled(),
            explain_interval: Self::default_explain_interval(),
        }
    }
}

impl TryLoadConfig for ApiConfig {}

impl ApiConfig {
    /// Mainnet-beta genesis hash. Used as the default if `genesis-hash` is not set in config.
    fn default_genesis_hash() -> String {
        "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d".to_string()
    }

    pub fn server_addr(&self) -> SocketAddr {
        SocketAddr::from_str(&format!(
            "{}:{}",
            self.server.host.as_ref().map_or("0.0.0.0", |v| v),
            self.server.port.unwrap_or(DEFAULT_API_SERVER_PORT)
        ))
        .expect("error getting endpoint")
    }

    pub fn supply_enabled(&self) -> bool {
        self.supply.as_ref().is_some_and(|supply| supply.enabled)
    }

    pub fn vote_accounts_enabled(&self) -> bool {
        self.vote_accounts.as_ref().is_some_and(|vote| vote.enabled)
    }

    pub fn processed_accounts_enabled(&self) -> bool {
        self.processed_accounts
            .as_ref()
            .is_some_and(|processed| processed.enabled)
    }

    pub fn mint_cache_enabled(&self) -> bool {
        self.mint_cache.as_ref().is_some_and(|mints| mints.enabled)
    }

    pub fn accounts_owner_map_enabled(&self) -> bool {
        self.accounts_owner_map
            .as_ref()
            .is_some_and(|owner_map| owner_map.enabled)
    }

    pub fn largest_accounts_enabled(&self) -> bool {
        self.largest_accounts
            .as_ref()
            .is_some_and(|gla| gla.enabled)
    }

    pub fn token_largest_accounts_enabled(&self) -> bool {
        self.token_largest_accounts
            .as_ref()
            .is_some_and(|gtla| gtla.enabled)
    }

    pub fn grpc_enabled(&self) -> bool {
        self.grpc.as_ref().is_some_and(|grpc| grpc.enabled)
    }

    pub fn gpa_cache_feed_enabled(&self) -> bool {
        self.gpa_cache.as_ref().is_some_and(|c| c.grpc_feed_enabled)
    }
}

#[derive(Deserialize, Debug)]
pub struct QueryTrackerServiceConfig {
    pub database: DatabaseConfig,
    pub server: ServerConfig,
    #[serde(rename = "query-tracker")]
    pub query_tracker: QueryTrackerConfig,
}

impl TryLoadConfig for QueryTrackerServiceConfig {}

impl QueryTrackerServiceConfig {
    /// Address of the single HTTP server, which serves the functional endpoints
    /// (`/track`, `/debug/*`) and the operational endpoints (`/metrics`,
    /// `/health`) on the same port.
    pub fn server_addr(&self) -> SocketAddr {
        SocketAddr::from_str(&format!(
            "{}:{}",
            self.server.host.as_ref().map_or("0.0.0.0", |v| v),
            self.server
                .port
                .unwrap_or(DEFAULT_QUERY_TRACKER_SERVER_PORT)
        ))
        .expect("error getting endpoint")
    }
}

/// API-side client that buffers observed GPA patterns and flushes them to the
/// tracker over HTTP. Buffering is keyed by `IndexIdentity` (so many raw queries
/// collapse into one entry) and is bounded so a slow/unreachable tracker can
/// never grow memory without limit.
#[derive(Deserialize, Debug, Clone)]
pub struct QueryTrackerClientConfig {
    /// Base URL of the tracker's HTTP `/track` endpoint host, e.g.
    /// `http://query-tracker:4001`.
    pub endpoint: String,
    /// Per-request HTTP timeout when flushing a batch.
    #[serde(default, deserialize_with = "deserialize_duration")]
    pub timeout: Option<Duration>,
    /// How often the buffer is flushed to the tracker.
    #[serde(
        rename = "flush-interval",
        default,
        deserialize_with = "deserialize_duration"
    )]
    pub flush_interval: Option<Duration>,
    /// Max number of distinct identities held in the buffer. When full, new
    /// identities are dropped (with a counter) rather than growing unbounded;
    /// already-buffered identities keep aggregating. Default: 10_000.
    #[serde(
        rename = "max-buffered-identities",
        default = "QueryTrackerClientConfig::default_max_buffered_identities"
    )]
    pub max_buffered_identities: usize,
    /// Max identities sent per flush request; larger buffers are split across
    /// several requests so a single POST body stays bounded. Default: 1_000.
    #[serde(
        rename = "max-batch-size",
        default = "QueryTrackerClientConfig::default_max_batch_size"
    )]
    pub max_batch_size: usize,
}

impl QueryTrackerClientConfig {
    const fn default_max_buffered_identities() -> usize {
        10_000
    }

    const fn default_max_batch_size() -> usize {
        1_000
    }
}

pub const DEFAULT_QUERY_TRACKER_SERVER_PORT: u16 = 4001;

/// Configuration for owner-based partitioning of the `accounts` and `snapshot_accounts` tables.
///
/// Read by the migration crate at table creation time. The combination of `hash_partitions`
/// and `list_partitions` determines the partitioning strategy:
/// - both off: no partitioning, PK is `(pubkey, slot)`.
/// - hash only: `PARTITION BY HASH (owner)` with `hash_partition_count` buckets.
/// - list only: `PARTITION BY LIST (owner)` with one partition per program and a plain
///   (non-partitioned) `_default` table for everything else.
/// - both on: `PARTITION BY LIST (owner)` with `_default` further `PARTITION BY HASH (owner)`.
#[derive(Deserialize, Debug, Clone)]
pub struct PgOwnerPartitionsConfig {
    #[serde(
        rename = "hash-partitions",
        default = "PgOwnerPartitionsConfig::default_hash_partitions"
    )]
    pub hash_partitions: bool,
    #[serde(
        rename = "hash-partition-count",
        default = "PgOwnerPartitionsConfig::default_hash_partition_count"
    )]
    pub hash_partition_count: u32,
    #[serde(rename = "list-partitions", default)]
    pub list_partitions: bool,
    #[serde(rename = "programs-for-list-partition", default)]
    pub programs_for_list_partition: Vec<PubkeyDef>,
}

impl PgOwnerPartitionsConfig {
    const fn default_hash_partitions() -> bool {
        true
    }
    const fn default_hash_partition_count() -> u32 {
        10
    }

    /// True when the table is partitioned on `owner` (and therefore `owner` must be in the PK).
    pub fn is_owner_partitioned(&self) -> bool {
        self.hash_partitions || self.list_partitions
    }
}

impl Default for PgOwnerPartitionsConfig {
    fn default() -> Self {
        Self {
            hash_partitions: Self::default_hash_partitions(),
            hash_partition_count: Self::default_hash_partition_count(),
            list_partitions: false,
            programs_for_list_partition: Vec::new(),
        }
    }
}

/// Per-index enable/disable flags for the `accounts` table (created in migrations).
///
/// All flags default to true except `idx_accounts_pubkey`, which is a `USING HASH` index and
/// is opt-in.
#[derive(Deserialize, Debug, Clone)]
pub struct MigrationPgIndexesConfig {
    #[serde(default)]
    pub idx_accounts_pubkey: bool,
    #[serde(default = "default_true")]
    pub idx_accounts_pubkey_slot: bool,
    #[serde(default = "default_true")]
    pub idx_accounts_token_mint: bool,
    #[serde(default = "default_true")]
    pub idx_accounts_token_owner: bool,
    #[serde(default = "default_true")]
    pub idx_accounts_token_delegate: bool,
}

impl Default for MigrationPgIndexesConfig {
    fn default() -> Self {
        Self {
            idx_accounts_pubkey: false,
            idx_accounts_pubkey_slot: true,
            idx_accounts_token_mint: true,
            idx_accounts_token_owner: true,
            idx_accounts_token_delegate: true,
        }
    }
}

/// Per-index enable/disable flags for the `snapshot_accounts` table (created at runtime by the
/// snapshot crate, after ingest).
///
/// All flags default to true except `idx_snapshot_accounts_pubkey`, which is a `USING HASH`
/// index and is opt-in.
#[derive(Deserialize, Debug, Clone)]
pub struct SnapshotPgIndexesConfig {
    #[serde(default)]
    pub idx_snapshot_accounts_pubkey: bool,
    #[serde(default = "default_true")]
    pub idx_snapshot_accounts_pubkey_slot: bool,
    #[serde(default = "default_true")]
    pub idx_snapshot_accounts_token_mint: bool,
    #[serde(default = "default_true")]
    pub idx_snapshot_accounts_token_owner: bool,
    #[serde(default = "default_true")]
    pub idx_snapshot_accounts_token_owner_mint: bool,
    #[serde(default = "default_true")]
    pub idx_snapshot_accounts_token_delegate: bool,
}

impl Default for SnapshotPgIndexesConfig {
    fn default() -> Self {
        Self {
            idx_snapshot_accounts_pubkey: false,
            idx_snapshot_accounts_pubkey_slot: true,
            idx_snapshot_accounts_token_mint: true,
            idx_snapshot_accounts_token_owner: true,
            idx_snapshot_accounts_token_owner_mint: true,
            idx_snapshot_accounts_token_delegate: true,
        }
    }
}

const fn default_true() -> bool {
    true
}

/// Top-level migration config. Loaded from the TOML file pointed at by the
/// `CLOUDBREAK_MIGRATION_CONFIG` environment variable.
#[derive(Deserialize, Debug, Clone, Default)]
pub struct MigrationConfig {
    #[serde(rename = "pg-owner-partitions", default)]
    pub pg_owner_partitions: PgOwnerPartitionsConfig,
    #[serde(rename = "pg-indexes", default)]
    pub pg_indexes: MigrationPgIndexesConfig,
}

impl TryLoadConfig for MigrationConfig {}

pub fn deserialize_duration<'de, D>(deserializer: D) -> Result<Option<Duration>, D::Error>
where
    D: Deserializer<'de>,
{
    let s: Option<String> = Option::deserialize(deserializer)?;
    if let Some(s) = s {
        humantime::parse_duration(&s)
            .map(Some)
            .map_err(serde::de::Error::custom)
    } else {
        Ok(None)
    }
}

pub fn deserialize_duration_required<'de, D>(deserializer: D) -> Result<Duration, D::Error>
where
    D: Deserializer<'de>,
{
    let s = String::deserialize(deserializer)?;
    humantime::parse_duration(&s).map_err(|e| {
        serde::de::Error::custom(format!(
            "Invalid duration format: {}. Expected format like '24h', '1d', '30m', etc.",
            e
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    // The eviction feature drops database indexes, so its defaults are a safety contract: it must
    // be off unless explicitly enabled, with conservative windows. Lock these so a refactor can't
    // silently flip them.
    #[test]
    fn query_tracker_eviction_defaults_are_safe() {
        let c = QueryTrackerConfig::default();
        assert!(!c.index_eviction_enabled, "eviction must be off by default");
        assert!(
            !c.mark_unhealthy_for_eviction,
            "mark-unhealthy-for-eviction must be off by default"
        );
        assert!(
            !c.use_supply_for_eviction,
            "use-supply-for-eviction must be off by default"
        );
        assert_eq!(c.index_min_idle, Duration::from_secs(86400));
        assert_eq!(c.index_min_age_grace, Duration::from_secs(3600));
        assert_eq!(c.index_eviction_interval, Duration::from_secs(3600));
        // Neutral value guard by default: candidate and incumbent scores compared as-is.
        assert_eq!(c.value_guard_creation_bias, 1.0);
    }

    const API_BASE: &str = r#"
[database]
url = "postgres://localhost/cloudbreak"

[server]

[metrics]
"#;

    fn api_config(extra: &str) -> Result<ApiConfig> {
        Ok(toml::from_str(&format!("{API_BASE}\n{extra}"))?)
    }

    #[test]
    fn processed_accounts_absent_or_disabled_skips_validation() {
        for extra in [
            "",
            "[slot-syncronizer]\nenabled = false\n\n[processed-accounts]\nenabled = false\n",
        ] {
            let config = api_config(extra).unwrap();
            assert!(!config.processed_accounts_enabled());
            if let Some(processed) = &config.processed_accounts {
                processed.check_required_modules(&config).unwrap();
            }
        }
    }

    #[test]
    fn slot_syncronizer_ignores_a_leftover_interval() {
        let config = api_config("[slot-syncronizer]\nenabled = true\ninterval_ms = 50\n").unwrap();
        assert!(config.slot_syncronizer.enabled);
        assert!(api_config("").unwrap().slot_syncronizer.enabled);
    }

    #[test]
    fn processed_accounts_rejects_unknown_field() {
        let err = api_config("[processed-accounts]\nenabled = true\nretain-slots = 1\n")
            .unwrap_err()
            .to_string();
        assert!(err.contains("unknown field"), "{err}");
    }

    const GRPC: &str = "[grpc]\nenabled = true\nendpoint = \"http://grpc\"\n";

    /// Runs the `check_required_modules` of the enabled API section under test.
    fn check(config: &ApiConfig, section: &str) -> Result<()> {
        match section {
            "processed-accounts" => config
                .processed_accounts
                .as_ref()
                .unwrap()
                .check_required_modules(config),
            _ => config
                .mint_cache
                .as_ref()
                .unwrap()
                .check_required_api_modules(config),
        }
    }

    #[test]
    fn grpc_consumers_require_slot_syncronizer() {
        for section in ["processed-accounts", "mint-cache"] {
            let config = api_config(&format!(
                "{GRPC}\n[slot-syncronizer]\nenabled = false\n\n[{section}]\nenabled = true\n"
            ))
            .unwrap();
            let err = check(&config, section).unwrap_err().to_string();
            assert!(
                err.contains("slot-syncronizer") && err.contains(section),
                "{err}"
            );
        }
    }

    #[test]
    fn grpc_consumers_require_grpc() {
        for section in ["processed-accounts", "mint-cache"] {
            for grpc in ["", "[grpc]\nenabled = false\nendpoint = \"http://grpc\"\n"] {
                let config = api_config(&format!("{grpc}\n[{section}]\nenabled = true\n")).unwrap();
                let err = check(&config, section).unwrap_err().to_string();
                assert!(err.contains("[grpc]") && err.contains(section), "{err}");
            }
            // A disabled section requires nothing.
            let config = api_config(&format!("[{section}]\nenabled = false\n")).unwrap();
            check(&config, section).unwrap();
        }
    }

    #[test]
    fn grpc_section_is_read_and_gated_on_enabled() {
        let config = api_config(&format!("{GRPC}x-token = \"t\"\n")).unwrap();
        assert!(config.grpc_enabled());
        let grpc = config.grpc.as_ref().unwrap();
        assert_eq!(grpc.endpoint, "http://grpc");
        assert_eq!(
            grpc.x_token.as_ref().map(|t| t.expose().as_str()),
            Some("t")
        );
        let indexer = grpc.to_grpc_config();
        assert_eq!((indexer.timeout, indexer.max_grpc_errors), (60, 1));
        assert_eq!(indexer.reconnect_give_up, Duration::from_secs(600));
        assert_eq!(indexer.reconnect_backoff, Duration::from_secs(5));
        assert_eq!(indexer.reconnect_from_slot_retain, Duration::from_secs(300));
        assert!(
            !api_config("[grpc]\nendpoint = \"http://grpc\"\n")
                .unwrap()
                .grpc_enabled()
        );
        assert!(!api_config("").unwrap().grpc_enabled());
    }

    #[test]
    fn processed_accounts_no_longer_takes_an_endpoint() {
        let err = api_config("[processed-accounts]\nenabled = true\nendpoint = \"http://grpc\"\n")
            .unwrap_err()
            .to_string();
        assert!(err.contains("unknown field"), "{err}");
    }

    #[test]
    fn big_mint_scans_defaults_and_keys() {
        assert!(api_config("").unwrap().big_mint_scans.is_none());
        let scans = api_config("[big-mint-scans]\n")
            .unwrap()
            .big_mint_scans
            .unwrap();
        assert!(!scans.enabled && scans.mints.is_empty() && !scans.bitmap_scan);
        assert_eq!(
            (scans.max_concurrent, scans.max_parallel_workers),
            (2, None)
        );

        let mint = Pubkey::new_from_array([7; 32]);
        let scans = api_config(&format!(
            "[big-mint-scans]\nenabled = true\nmints = [\"{mint}\"]\nmax-concurrent = 4\n\
             max-parallel-workers = 0\nbitmap-scan = true\n"
        ))
        .unwrap()
        .big_mint_scans
        .unwrap();
        assert!(scans.enabled && scans.bitmap_scan);
        assert_eq!(scans.mints.iter().map(|m| m.0).collect::<Vec<_>>(), [mint]);
        assert_eq!(
            (scans.max_concurrent, scans.max_parallel_workers),
            (4, Some(0))
        );

        let err = api_config("[big-mint-scans]\nunknown = 2\n")
            .unwrap_err()
            .to_string();
        assert!(err.contains("unknown field"), "{err}");
    }

    #[test]
    fn mint_cache_defaults_and_gate() {
        let config = api_config("[mint-cache]\nenabled = true\n").unwrap();
        assert!(config.mint_cache_enabled());
        let config = api_config("[mint-cache]\nenabled = false\n").unwrap();
        assert!(!config.mint_cache_enabled());
    }

    const GPA_CACHE: &str = "[gpa-cache]\nmax-total-bytes = 1000\nmin-bytes-per-query = 10\n";
    const VOTE: &str = "Vote111111111111111111111111111111111111111";

    #[test]
    fn gpa_cache_feed_parses_and_is_off_by_default() {
        let config = api_config(GPA_CACHE).unwrap();
        assert!(!config.gpa_cache_feed_enabled());
        assert!(config.gpa_cache.unwrap().feed_owners().is_empty());

        let extra =
            format!("{GPA_CACHE}grpc-feed-enabled = true\ngrpc-feed-owners = [\"{VOTE}\"]\n");
        let config = api_config(&extra).unwrap();
        assert!(config.gpa_cache_feed_enabled());
        let owners = config.gpa_cache.as_ref().unwrap().feed_owners().to_vec();
        assert_eq!(owners, vec![Pubkey::from_str(VOTE).unwrap()]);
    }

    #[test]
    fn gpa_cache_feed_rejects_no_owners_and_token_programs() {
        assert!(api_config(&format!("{GPA_CACHE}grpc-feed-enabled = true\n")).is_err());
        let token = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";
        let extra =
            format!("{GPA_CACHE}grpc-feed-enabled = true\ngrpc-feed-owners = [\"{token}\"]\n");
        assert!(api_config(&extra).is_err());
    }

    #[test]
    fn gpa_cache_feed_requires_grpc_and_the_slot_syncronizer() {
        let feed =
            format!("{GPA_CACHE}grpc-feed-enabled = true\ngrpc-feed-owners = [\"{VOTE}\"]\n");
        let config = api_config(&feed).unwrap();
        let gpa_cache = config.gpa_cache.as_ref().unwrap();
        assert!(gpa_cache.check_required_api_modules(&config).is_err());

        let config = api_config(&format!("{feed}[grpc]\nenabled = true\n")).unwrap();
        let gpa_cache = config.gpa_cache.as_ref().unwrap();
        assert!(gpa_cache.check_required_api_modules(&config).is_ok());
    }

    #[test]
    fn vote_accounts_is_off_unless_enabled() {
        assert!(!api_config("").unwrap().vote_accounts_enabled());
        assert!(
            !api_config("[vote-accounts]\nenabled = false\n")
                .unwrap()
                .vote_accounts_enabled()
        );
        assert!(
            api_config("[vote-accounts]\nenabled = true\n")
                .unwrap()
                .vote_accounts_enabled()
        );
        let err = api_config("[vote-accounts]\nenabled = true\ninterval = 1\n")
            .unwrap_err()
            .to_string();
        assert!(err.contains("unknown field"), "{err}");
    }

    #[test]
    fn indexer_programs_filter_requires_the_owner_map() {
        let example = include_str!("../../../example.cloudbreak.index.toml");
        let mut config: IndexConfig = toml::from_str(example).unwrap();
        // The example filters [programs] to Stake and enables the owner map.
        assert!(config.accounts_owner_map_enabled());
        config.check_programs_filter_requires_owner_map().unwrap();

        config.accounts_owner_map = Some(AccountsOwnerMapConfig { enabled: false });
        let err = config
            .check_programs_filter_requires_owner_map()
            .unwrap_err()
            .to_string();
        assert!(err.contains("[accounts-owner-map] enabled = true"), "{err}");

        config.accounts_owner_map = None;
        config.programs.exclude = vec![PubkeyDef(STAKE_PROGRAM_ID)];
        config.programs.include = Vec::new();
        assert!(config.check_programs_filter_requires_owner_map().is_err());

        config.programs = AccountSelectorConfig::default();
        config.check_programs_filter_requires_owner_map().unwrap();
    }

    #[test]
    fn api_owner_map_section_rejects_unknown_fields() {
        assert!(!api_config("").unwrap().accounts_owner_map_enabled());
        let config = api_config("[accounts-owner-map]\nenabled = true\n").unwrap();
        assert!(config.accounts_owner_map_enabled());
        let err = api_config("[accounts-owner-map]\nenabled = true\nmode = 1\n")
            .unwrap_err()
            .to_string();
        assert!(err.contains("unknown field"), "{err}");
    }

    #[test]
    fn indexer_vote_accounts_requires_vote_and_stake_indexed() {
        let mut config: IndexConfig = toml::from_str(&format!(
            "{}\n[vote-accounts]\nenabled = true\n",
            include_str!("../../../example.cloudbreak.index.toml")
        ))
        .unwrap();
        assert!(config.vote_accounts_enabled());
        let vote = config.vote_accounts.clone().unwrap();
        // The example filters [programs] to Stake.
        let err = vote
            .check_required_indexer_modules(&config)
            .unwrap_err()
            .to_string();
        assert!(err.contains("Vote and Stake"), "{err}");
        config.programs = AccountSelectorConfig::default();
        vote.check_required_indexer_modules(&config).unwrap();
        let off = VoteAccountsConfig { enabled: false };
        config.programs.include = vec![PubkeyDef(STAKE_PROGRAM_ID)];
        off.check_required_indexer_modules(&config).unwrap();
    }

    #[test]
    fn indexer_largest_accounts_sections_check_the_programs_filter() {
        use crate::utils::token::{LEGACY_TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID};
        let mut config: IndexConfig = toml::from_str(&format!(
            "{}\n[token-largest-accounts]\nenabled = true\n[largest-accounts]\nenabled = true\n",
            include_str!("../../../example.cloudbreak.index.toml")
        ))
        .unwrap();
        assert!(config.token_largest_accounts_enabled() && config.largest_accounts_enabled());
        let gtla = config.token_largest_accounts.clone().unwrap();
        let gla = config.largest_accounts.clone().unwrap();
        // The example filters [programs] to Stake.
        let err = gtla
            .check_required_indexer_modules(&config)
            .unwrap_err()
            .to_string();
        assert!(err.contains("both token programs"), "{err}");
        let err = gla
            .check_required_indexer_modules(&config)
            .unwrap_err()
            .to_string();
        assert!(err.contains("unfiltered"), "{err}");
        config.programs.include = vec![
            PubkeyDef(LEGACY_TOKEN_PROGRAM_ID),
            PubkeyDef(TOKEN_2022_PROGRAM_ID),
        ];
        gtla.check_required_indexer_modules(&config).unwrap();
        assert!(gla.check_required_indexer_modules(&config).is_err());
        config.programs = AccountSelectorConfig::default();
        let err = gla
            .check_required_indexer_modules(&config)
            .unwrap_err()
            .to_string();
        assert!(err.contains("[supply]"), "{err}");
        config.supply = Some(SupplyConfig {
            enabled: true,
            hot_accounts: SupplyConfig::default_hot_accounts(),
        });
        gla.check_required_indexer_modules(&config).unwrap();
    }

    #[test]
    fn api_largest_accounts_sections_check_supply_and_the_indexer_programs() {
        use crate::utils::token::{LEGACY_TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID};
        let unfiltered = AccountSelectorConfig::default();
        let tokens = AccountSelectorConfig {
            include: vec![
                PubkeyDef(LEGACY_TOKEN_PROGRAM_ID),
                PubkeyDef(TOKEN_2022_PROGRAM_ID),
            ],
            ..Default::default()
        };
        let stake = AccountSelectorConfig {
            include: vec![PubkeyDef(STAKE_PROGRAM_ID)],
            ..Default::default()
        };

        let config = api_config("[largest-accounts]\nenabled = true\n").unwrap();
        let gla = config.largest_accounts.clone().unwrap();
        let err = gla
            .check_required_api_modules(&config, &unfiltered)
            .unwrap_err()
            .to_string();
        assert!(err.contains("[supply]"), "{err}");
        let config =
            api_config("[largest-accounts]\nenabled = true\n[supply]\nenabled = true\n").unwrap();
        gla.check_required_api_modules(&config, &unfiltered)
            .unwrap();
        let err = gla
            .check_required_api_modules(&config, &tokens)
            .unwrap_err()
            .to_string();
        assert!(err.contains("unfiltered"), "{err}");

        let gtla = TokenLargestAccountsConfig { enabled: true };
        gtla.check_required_api_modules(&tokens).unwrap();
        gtla.check_required_api_modules(&unfiltered).unwrap();
        let err = gtla
            .check_required_api_modules(&stake)
            .unwrap_err()
            .to_string();
        assert!(err.contains("both token programs"), "{err}");

        // A disabled section checks nothing.
        let off = TokenLargestAccountsConfig { enabled: false };
        off.check_required_api_modules(&stake).unwrap();
        let off = LargestAccountsConfig { enabled: false };
        off.check_required_api_modules(&config, &stake).unwrap();
    }

    #[test]
    fn largest_accounts_sections_take_only_enabled() {
        for section in ["token-largest-accounts", "largest-accounts"] {
            let toml = format!(
                "{}\n[{section}]\nenabled = true\ntracked-mints = []\n",
                include_str!("../../../example.cloudbreak.index.toml")
            );
            let err = toml::from_str::<IndexConfig>(&toml)
                .unwrap_err()
                .to_string();
            assert!(err.contains("unknown field"), "{err}");
        }
    }
}
