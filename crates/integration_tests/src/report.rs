// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! Integration-test report: `report.json` for the PR check, `report.md` for the PR description.

use std::{collections::BTreeMap, fmt::Write as _};

use anyhow::{Context, Result};
use serde::Serialize;
use serde_json::{Value as JsonValue, json};

use crate::{
    benchmark::{RequestType, Stream},
    config::{CloudbreakConfigPaths, ReportConfig, RpcEndpoint, SourceConfig, StreamMode},
    config_diff::{self, ConfigKeys},
};

const REPORT_VERSION: u32 = 1;

#[derive(Debug, Clone, Copy, Serialize, PartialEq)]
pub struct Latency {
    pub p50: u128,
    pub p95: u128,
    pub p99: u128,
}

#[derive(Debug, Clone, Serialize)]
pub struct LevelResult {
    pub rps: f64,
    pub requests: u64,
    /// Requests not sent because `max_in_flight` requests were already waiting.
    pub dropped: u64,
    pub errors: u64,
    pub timeouts: u64,
    /// `None` for load-only streams.
    pub diffs: Option<u64>,
    pub no_context_diffs: Option<u64>,
    pub rpc1: Option<Latency>,
    pub rpc2: Option<Latency>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct EndpointInfo {
    /// `cloudbreak`, `agave` or `unknown` (getVersion failed).
    pub kind: String,
    pub get_version: Option<String>,
    pub commit: Option<String>,
}

impl EndpointInfo {
    fn from_version(version: Option<String>) -> Self {
        let kind = match &version {
            Some(v) if v.contains("cloudbreak") => "cloudbreak",
            Some(_) => "agave",
            None => "unknown",
        };
        let commit = version.as_deref().and_then(commit_from_version);
        Self {
            kind: kind.to_string(),
            get_version: version,
            commit,
        }
    }

    /// Short form for the summary line: the Cloudbreak version, or the whole version.
    fn short_version(&self) -> String {
        match &self.get_version {
            Some(v) => cloudbreak_part(v).unwrap_or(v).to_string(),
            None => "unknown".to_string(),
        }
    }

    fn kind_label(&self) -> &str {
        match self.kind.as_str() {
            "cloudbreak" => "Cloudbreak",
            "agave" => "Agave",
            _ => "unknown",
        }
    }
}

/// `4.5.0+cloudbreak0.3.0-dev.git1a2b3c4.grpc18.0.0` → `0.3.0-dev.git1a2b3c4`.
fn cloudbreak_part(version: &str) -> Option<&str> {
    let rest = &version[version.find("cloudbreak")? + "cloudbreak".len()..];
    Some(rest.split(".grpc").next().unwrap_or(rest))
}

fn commit_from_version(version: &str) -> Option<String> {
    let part = cloudbreak_part(version)?;
    let rest = &part[part.find(".git")? + ".git".len()..];
    let commit: String = rest.chars().take_while(char::is_ascii_hexdigit).collect();
    (!commit.is_empty()).then_some(commit)
}

#[derive(Debug, Clone, Serialize)]
pub struct Endpoints {
    pub network: String,
    pub rpc1: EndpointInfo,
    pub rpc2: Option<EndpointInfo>,
}

/// Reads getVersion from both endpoints and the network from rpc1's genesis hash.
pub async fn probe_endpoints(
    client: &reqwest::Client,
    rpc1: &RpcEndpoint,
    rpc2: Option<&RpcEndpoint>,
) -> Endpoints {
    let rpc2_version = match rpc2 {
        Some(rpc2) => Some(get_version(client, rpc2).await),
        None => None,
    };
    let genesis = call(client, rpc1, "getGenesisHash").await;
    Endpoints {
        network: network_name(genesis.as_ref().and_then(JsonValue::as_str)).to_string(),
        rpc1: EndpointInfo::from_version(get_version(client, rpc1).await),
        rpc2: rpc2_version.map(EndpointInfo::from_version),
    }
}

async fn get_version(client: &reqwest::Client, endpoint: &RpcEndpoint) -> Option<String> {
    let result = call(client, endpoint, "getVersion").await?;
    result["solana-core"].as_str().map(str::to_string)
}

async fn call(client: &reqwest::Client, endpoint: &RpcEndpoint, method: &str) -> Option<JsonValue> {
    let request = json!({"jsonrpc": "2.0", "id": 1, "method": method});
    match crate::utils::send_rpc_request(client, endpoint, &request, None).await {
        Ok((mut response, _)) => Some(response["result"].take()).filter(|r| !r.is_null()),
        Err(e) => {
            tracing::warn!("{method} on {} failed: {e:#}", endpoint.name);
            None
        }
    }
}

fn network_name(genesis_hash: Option<&str>) -> &'static str {
    match genesis_hash {
        Some("5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d") => "mainnet-beta",
        Some("EtWTRABZaYq6iMfeYKouRu166VU2xqa1wcaWoxPkrZBG") => "devnet",
        Some("4uhcVJyU9pJkvQyS88uRDiswHXSCkY3zQawwpjk2NsNY") => "testnet",
        _ => "unknown",
    }
}

/// Non-default keys per config file (`api`, `indexer`, `migration`) of one endpoint.
type EndpointConfig = BTreeMap<&'static str, ConfigKeys>;

fn endpoint_config(paths: &CloudbreakConfigPaths) -> Result<Option<EndpointConfig>> {
    let mut files = EndpointConfig::new();
    if let Some(path) = &paths.api {
        files.insert(
            "api",
            config_diff::non_default_keys::<cloudbreak_core::ApiConfig>(path)?,
        );
    }
    if let Some(path) = &paths.indexer {
        files.insert(
            "indexer",
            config_diff::non_default_keys::<cloudbreak_core::IndexConfig>(path)?,
        );
    }
    if let Some(path) = &paths.migration {
        files.insert(
            "migration",
            config_diff::non_default_keys::<cloudbreak_core::MigrationConfig>(path)?,
        );
    }
    Ok((!files.is_empty()).then_some(files))
}

#[derive(Debug, Serialize)]
pub struct StreamReport {
    pub method: String,
    pub source: String,
    pub mode: &'static str,
    pub levels: Vec<LevelResult>,
}

#[derive(Debug, Serialize)]
pub struct ConfigReport {
    pub rpc1: Option<EndpointConfig>,
    pub rpc2: Option<EndpointConfig>,
}

#[derive(Debug, Serialize)]
pub struct Report {
    pub report_version: u32,
    pub report_id: String,
    pub started_at: String,
    pub network: String,
    pub tool_version: String,
    pub level_duration_secs: u64,
    pub bandwidth_cap_gbits: Option<f64>,
    pub endpoints: BTreeMap<&'static str, Option<EndpointInfo>>,
    pub config: ConfigReport,
    pub environment: Option<String>,
    pub streams: Vec<StreamReport>,
}

impl Report {
    pub(crate) fn build(
        config: &ReportConfig,
        started_at: chrono::DateTime<chrono::Utc>,
        endpoints: Endpoints,
        level_duration_secs: u64,
        bandwidth_cap_gbits: Option<f64>,
        streams: &[Stream],
    ) -> Result<Self> {
        let mut report = Self {
            report_version: REPORT_VERSION,
            report_id: String::new(),
            started_at: started_at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            network: endpoints.network,
            tool_version: env!("CARGO_PKG_VERSION").to_string(),
            level_duration_secs,
            bandwidth_cap_gbits: bandwidth_cap_gbits.filter(|g| *g > 0.0),
            endpoints: BTreeMap::from([("rpc1", Some(endpoints.rpc1)), ("rpc2", endpoints.rpc2)]),
            config: ConfigReport {
                rpc1: endpoint_config(&config.rpc1)?,
                rpc2: endpoint_config(&config.rpc2)?,
            },
            environment: config.environment.clone(),
            streams: streams
                .iter()
                .map(|stream| StreamReport {
                    method: stream.request_type.rpc_method().to_string(),
                    source: describe_source(&stream.source, stream.loaded_requests()),
                    mode: match stream.mode {
                        StreamMode::Checked => "checked",
                        StreamMode::Load => "load",
                    },
                    levels: stream.results.clone(),
                })
                .collect(),
        };
        report.report_id = report.compute_id()?;
        Ok(report)
    }

    /// First 8 hex digits of the BLAKE3 hash of the JSON with an empty `report_id`.
    fn compute_id(&self) -> Result<String> {
        let mut value = serde_json::to_value(self)?;
        value["report_id"] = JsonValue::String(String::new());
        let hash = blake3::hash(serde_json::to_string(&value)?.as_bytes());
        Ok(hash.to_hex()[..8].to_string())
    }

    pub fn write(&self, output_dir: &str) -> Result<()> {
        std::fs::create_dir_all(output_dir).with_context(|| format!("create {output_dir}"))?;
        let json_path = format!("{output_dir}/report.json");
        let md_path = format!("{output_dir}/report.md");
        std::fs::write(&json_path, serde_json::to_string_pretty(self)? + "\n")?;
        std::fs::write(&md_path, self.markdown()?)?;
        println!("\nIntegration test report: {md_path} (paste it into the PR Testing section)");
        Ok(())
    }

    fn rpc(&self, name: &str) -> Option<&EndpointInfo> {
        self.endpoints.get(name).and_then(Option::as_ref)
    }

    fn summary_line(&self) -> String {
        let checked = self.streams.iter().flat_map(|s| &s.levels);
        let diffs: u64 = checked.clone().filter_map(|l| l.diffs).sum();
        let errors: u64 = checked.clone().map(|l| l.errors + l.timeouts).sum();
        let compared = checked.clone().any(|l| l.diffs.is_some());
        let level_count = self
            .streams
            .iter()
            .map(|s| s.levels.len())
            .max()
            .unwrap_or(0);
        let icon = if diffs == 0 && errors == 0 {
            "✅"
        } else {
            "❌"
        };
        let diffs = if compared {
            format!("{diffs} diffs")
        } else {
            "not compared".to_string()
        };
        let rpc1 = self
            .rpc("rpc1")
            .map(|r| format!("rpc1 <code>{}</code>", r.short_version()))
            .unwrap_or_default();
        let rpc2 = match self.rpc("rpc2") {
            Some(r) => format!(" vs {} <code>{}</code>", r.kind_label(), r.short_version()),
            None => String::new(),
        };
        format!(
            "<b>Integration test report</b> · {icon} {diffs} · {errors} errors · {} streams × {level_count} load levels · {rpc1}{rpc2} · report <code>{}</code>",
            self.streams.len(),
            self.report_id,
        )
    }

    pub fn markdown(&self) -> Result<String> {
        let mut md = String::new();
        writeln!(
            md,
            "<details>\n<summary>{}</summary>\n",
            self.summary_line()
        )?;

        let cap = match self.bandwidth_cap_gbits {
            Some(g) => format!("bandwidth cap {g} Gbit/s"),
            None => "no bandwidth cap".to_string(),
        };
        writeln!(
            md,
            "**Run:** {} · {} · {} s per level · {cap} · tool <code>{}</code>\n",
            self.started_at, self.network, self.level_duration_secs, self.tool_version
        )?;

        writeln!(md, "#### Endpoints\n")?;
        writeln!(
            md,
            "| | Role | Kind | getVersion | Commit |\n|---|---|---|---|---|"
        )?;
        for (name, role) in [("rpc1", "under test"), ("rpc2", "baseline")] {
            if let Some(info) = self.rpc(name) {
                writeln!(
                    md,
                    "| {name} | {role} | {} | {} | {} |",
                    info.kind_label(),
                    code_or_dash(info.get_version.as_deref()),
                    code_or_dash(info.commit.as_deref()),
                )?;
            }
        }

        writeln!(md, "\n#### Config: keys that differ from the defaults\n")?;
        self.write_config(&mut md)?;

        if let Some(environment) = &self.environment {
            writeln!(
                md,
                "**Environment (optional, written by the author):** {environment}\n"
            )?;
        }

        writeln!(md, "#### Traffic streams\n")?;
        writeln!(
            md,
            "| # | Method | Source | Mode | Load levels (req/s) |\n|---|---|---|---|---|"
        )?;
        for (i, stream) in self.streams.iter().enumerate() {
            let mode = match stream.mode {
                "load" => "load-only (rpc1 only)",
                other => other,
            };
            let levels: Vec<String> = stream.levels.iter().map(|l| format_rps(l.rps)).collect();
            writeln!(
                md,
                "| {} | {} | {} | {mode} | {} |",
                i + 1,
                stream.method,
                stream.source,
                levels.join(" → ")
            )?;
        }

        writeln!(md, "\n#### Results\n")?;
        writeln!(
            md,
            "Latency in ms, shown as rpc2 → rpc1. Load-only streams show rpc1 only.\n"
        )?;
        writeln!(
            md,
            "| # | Method | Level | Requests | Errors | Timeouts | Diffs | p50 | p95 | p99 |\n|---|---|---|---|---|---|---|---|---|---|"
        )?;
        for (i, stream) in self.streams.iter().enumerate() {
            for level in &stream.levels {
                let latency = |pick: fn(&Latency) -> u128| match (&level.rpc2, &level.rpc1) {
                    (Some(rpc2), Some(rpc1)) => format!("{} → {}", pick(rpc2), pick(rpc1)),
                    (None, Some(rpc1)) => pick(rpc1).to_string(),
                    _ => "—".to_string(),
                };
                writeln!(
                    md,
                    "| {} | {} | {}/s | {} | {} | {} | {} | {} | {} | {} |",
                    i + 1,
                    stream.method,
                    format_rps(level.rps),
                    level.requests,
                    level.errors,
                    level.timeouts,
                    level.diffs.map_or("—".to_string(), |d| d.to_string()),
                    latency(|l| l.p50),
                    latency(|l| l.p95),
                    latency(|l| l.p99),
                )?;
            }
        }

        writeln!(
            md,
            "\n<details>\n<summary>Full report (JSON, read by the PR check)</summary>\n\n```json\n{}\n```\n\n</details>\n</details>",
            serde_json::to_string_pretty(self)?
        )?;
        Ok(md)
    }

    fn write_config(&self, md: &mut String) -> Result<()> {
        let sides = [("rpc1", &self.config.rpc1), ("rpc2", &self.config.rpc2)];
        if sides.iter().all(|(_, c)| c.is_none()) {
            writeln!(md, "No Cloudbreak config files given.\n")?;
            return Ok(());
        }
        let mut redacted = 0;
        writeln!(md, "| Endpoint | File | Key | Value |\n|---|---|---|---|")?;
        for (name, files) in sides {
            for (file, keys) in files.iter().flatten() {
                redacted += keys.redacted;
                if keys.keys.is_empty() {
                    writeln!(md, "| {name} | {file} | (all defaults) | |")?;
                }
                for (key, value) in &keys.keys {
                    writeln!(
                        md,
                        "| {name} | {file} | `{key}` | `{}` |",
                        short_value(value)
                    )?;
                }
            }
        }
        writeln!(
            md,
            "\nKeys left out because they can hold secrets, URLs or hosts: {redacted}."
        )?;
        if self.config.rpc2.is_none()
            && let Some(rpc2) = self.rpc("rpc2")
            && rpc2.kind == "agave"
        {
            writeln!(md, "rpc2 is Agave, so it has no Cloudbreak config.")?;
        }
        writeln!(md)?;
        Ok(())
    }
}

fn code_or_dash(value: Option<&str>) -> String {
    value.map_or("—".to_string(), |v| format!("`{v}`"))
}

fn format_rps(rps: f64) -> String {
    if rps.fract() == 0.0 {
        format!("{rps:.0}")
    } else {
        format!("{rps}")
    }
}

/// Long lists are shortened so the table stays readable; the JSON keeps the full value.
fn short_value(value: &JsonValue) -> String {
    match value {
        JsonValue::Array(items) if items.len() > 3 => format!("[{} items]", items.len()),
        JsonValue::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// Source type and request count; never the VictoriaLogs URL or its filter values.
fn describe_source(source: &SourceConfig, loaded: usize) -> String {
    match source {
        SourceConfig::JsonFile { path } => {
            let name = std::path::Path::new(path)
                .file_name()
                .map_or(path.as_str(), |n| n.to_str().unwrap_or(path));
            format!("`{name}` ({loaded} requests)")
        }
        SourceConfig::VictoriaLogs { .. } => "recent traffic (VictoriaLogs)".to_string(),
        SourceConfig::MismatchDir { .. } => format!("saved mismatches ({loaded} requests)"),
    }
}

impl RequestType {
    /// JSON-RPC method name, with the request shape for the getProgramAccounts variants.
    pub fn rpc_method(self) -> &'static str {
        match self {
            RequestType::Gpa => "getProgramAccounts",
            RequestType::Gtabo => "getTokenAccountsByOwner",
            RequestType::Gtabd => "getTokenAccountsByDelegate",
            RequestType::GpaTokenOwner => "getProgramAccounts (token owner)",
            RequestType::GpaTokenMint => "getProgramAccounts (token mint)",
            RequestType::GetAccountInfo => "getAccountInfo",
            RequestType::GetMultipleAccounts => "getMultipleAccounts",
            RequestType::GetBalance => "getBalance",
            RequestType::GetTokenAccountBalance => "getTokenAccountBalance",
            RequestType::GetTokenSupply => "getTokenSupply",
            RequestType::GetTokenLargestAccounts => "getTokenLargestAccounts",
            RequestType::SimulateTransaction => "simulateTransaction",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_kind_and_commit_from_get_version() {
        let dev = EndpointInfo::from_version(Some(
            "4.5.0+cloudbreak0.3.0-dev.git1a2b3c4.grpc18.0.0".to_string(),
        ));
        assert_eq!(dev.kind, "cloudbreak");
        assert_eq!(dev.commit.as_deref(), Some("1a2b3c4"));
        assert_eq!(dev.short_version(), "0.3.0-dev.git1a2b3c4");

        let release =
            EndpointInfo::from_version(Some("4.5.0+cloudbreak0.3.0.grpc18.0.0".to_string()));
        assert_eq!(release.kind, "cloudbreak");
        assert_eq!(release.commit, None);
        assert_eq!(release.short_version(), "0.3.0");

        let agave = EndpointInfo::from_version(Some("4.5.0".to_string()));
        assert_eq!(agave.kind, "agave");
        assert_eq!(agave.short_version(), "4.5.0");

        assert_eq!(EndpointInfo::from_version(None).kind, "unknown");
    }

    #[test]
    fn names_the_network() {
        assert_eq!(
            network_name(Some("5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d")),
            "mainnet-beta"
        );
        assert_eq!(network_name(Some("other")), "unknown");
        assert_eq!(network_name(None), "unknown");
    }

    fn sample_report() -> Report {
        let level = |rps: f64, checked: bool| LevelResult {
            rps,
            requests: 3000,
            dropped: 0,
            errors: 0,
            timeouts: 0,
            diffs: checked.then_some(0),
            no_context_diffs: checked.then_some(0),
            rpc1: Some(Latency {
                p50: 186,
                p95: 640,
                p99: 1120,
            }),
            rpc2: checked.then_some(Latency {
                p50: 412,
                p95: 1930,
                p99: 3410,
            }),
        };
        let mut report = Report {
            report_version: REPORT_VERSION,
            report_id: String::new(),
            started_at: "2026-12-09T14:02:11Z".to_string(),
            network: "mainnet-beta".to_string(),
            tool_version: "0.3.0-dev".to_string(),
            level_duration_secs: 600,
            bandwidth_cap_gbits: None,
            endpoints: BTreeMap::from([
                (
                    "rpc1",
                    Some(EndpointInfo::from_version(Some(
                        "4.5.0+cloudbreak0.3.0-dev.git1a2b3c4.grpc18.0.0".to_string(),
                    ))),
                ),
                (
                    "rpc2",
                    Some(EndpointInfo::from_version(Some("4.5.0".to_string()))),
                ),
            ]),
            config: ConfigReport {
                rpc1: None,
                rpc2: None,
            },
            environment: None,
            streams: vec![
                StreamReport {
                    method: "getProgramAccounts".to_string(),
                    source: "`gpa.json` (1200 requests)".to_string(),
                    mode: "checked",
                    levels: vec![level(5.0, true), level(20.0, true)],
                },
                StreamReport {
                    method: "getMultipleAccounts".to_string(),
                    source: "recent traffic (VictoriaLogs)".to_string(),
                    mode: "load",
                    levels: vec![level(100.0, false), level(400.0, false)],
                },
            ],
        };
        report.report_id = report.compute_id().unwrap();
        report
    }

    #[test]
    fn markdown_is_folded_and_carries_the_json() {
        let report = sample_report();
        let md = report.markdown().unwrap();
        assert!(md.starts_with("<details>\n<summary><b>Integration test report</b> · ✅ 0 diffs · 0 errors · 2 streams × 2 load levels · rpc1 <code>0.3.0-dev.git1a2b3c4</code> vs Agave <code>4.5.0</code>"), "{md}");
        assert!(md.contains("| 1 | getProgramAccounts | 5/s | 3000 | 0 | 0 | 0 | 412 → 186 | 1930 → 640 | 3410 → 1120 |"), "{md}");
        assert!(
            md.contains(
                "| 2 | getMultipleAccounts | 400/s | 3000 | 0 | 0 | — | 186 | 640 | 1120 |"
            ),
            "{md}"
        );
        assert!(
            md.contains(&format!("\"report_id\": \"{}\"", report.report_id)),
            "{md}"
        );
        assert!(md.trim_end().ends_with("</details>\n</details>"), "{md}");
    }

    #[test]
    fn report_id_changes_with_the_content() {
        let report = sample_report();
        let mut changed = sample_report();
        changed.streams[0].levels[0].diffs = Some(1);
        assert_ne!(report.report_id, changed.compute_id().unwrap());
        assert_eq!(report.report_id, report.compute_id().unwrap());
    }

    #[test]
    fn source_description_hides_victoria_logs_settings() {
        let source: SourceConfig = toml::from_str(
            r#"
            type = "victoria_logs"
            url = "http://logs.internal:9428"
            pool_dedicated = "example-pool"
            "#,
        )
        .unwrap();
        let text = describe_source(&source, 10);
        assert!(
            !text.contains("internal") && !text.contains("example-pool"),
            "{text}"
        );
    }
}
