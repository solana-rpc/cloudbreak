// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

use crate::{
    error::RpcError,
    http::{CloudbreakApiResponse, CloudbreakRpcState},
};
use cloudbreak_core::EnvironmentInfo;
use sea_orm::DatabaseConnection;
use serde::{Deserialize, Serialize};
use solana_rpc_client_api::response::{RpcApiVersion, RpcResponseContext};
use std::sync::{Arc, LazyLock, PoisonError, RwLock};
use std::time::Duration;

const CLOUDBREAK_VERSION: &str = env!("CARGO_PKG_VERSION");
/// Short commit, set by `build.rs` for pre-release builds only.
const GIT_COMMIT: Option<&str> = option_env!("CLOUDBREAK_GIT_COMMIT");
const VERSION_REFRESH_INTERVAL: Duration = Duration::from_secs(600);

static REPORTED_VERSION: LazyLock<RwLock<Arc<ReportedVersion>>> =
    LazyLock::new(|| RwLock::new(Arc::new(compose_version(None))));

/// One version string for `getVersion` and every response's `context.apiVersion`.
#[derive(Debug, Clone)]
struct ReportedVersion {
    solana_core: String,
    api_version: RpcApiVersion,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RpcVersionInfo {
    #[serde(rename = "solana-core")]
    pub solana_core: String,
}

/// Reads the indexer's gRPC version now and every 10 minutes, so a late indexer or a new Agave version shows up.
pub async fn load(database: &DatabaseConnection) {
    refresh(database).await;
    let database = database.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(VERSION_REFRESH_INTERVAL);
        interval.tick().await;
        loop {
            interval.tick().await;
            refresh(&database).await;
        }
    });
}

async fn refresh(database: &DatabaseConnection) {
    let grpc_version = match EnvironmentInfo::load_grpc_version(database).await {
        Ok(grpc_version) => grpc_version,
        Err(e) => {
            tracing::error!("failed to load the gRPC version, keeping the current one: {e}");
            return;
        }
    };
    let version = compose_version(grpc_version.as_deref());
    if version.solana_core != reported_version().solana_core {
        tracing::info!("reporting version {}", version.solana_core);
        *REPORTED_VERSION
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Arc::new(version);
    }
}

fn reported_version() -> Arc<ReportedVersion> {
    REPORTED_VERSION
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
}

#[tracing::instrument(name = "getVersion", skip_all)]
pub async fn get_version(
    _state: &CloudbreakRpcState,
) -> Result<CloudbreakApiResponse<RpcVersionInfo>, RpcError> {
    Ok(CloudbreakApiResponse::Response(RpcVersionInfo {
        solana_core: reported_version().solana_core.clone(),
    }))
}

pub fn response_context(slot: u64) -> RpcResponseContext {
    RpcResponseContext {
        slot,
        api_version: Some(reported_version().api_version.clone()),
    }
}

/// `<agave>+cloudbreak<crate>[.git<commit>].grpc<plugin>`, from a plugin version like `17.0.0-rc9+solana.4.4.0`.
fn compose_version(grpc_version: Option<&str>) -> ReportedVersion {
    compose_version_with(grpc_version, GIT_COMMIT)
}

fn compose_version_with(grpc_version: Option<&str>, commit: Option<&str>) -> ReportedVersion {
    let (plugin, agave) = match grpc_version {
        Some(version) => match version.split_once('+') {
            Some((plugin, metadata)) => (plugin, metadata.strip_prefix("solana.")),
            None => (version, None),
        },
        None => ("unknown", None),
    };
    let agave = agave
        .and_then(agave_semver)
        .unwrap_or_else(|| RpcApiVersion::default().to_string());
    let commit = commit.map(|c| format!(".git{c}")).unwrap_or_default();
    let solana_core = format!("{agave}+cloudbreak{CLOUDBREAK_VERSION}{commit}.grpc{plugin}");
    let api_version = serde_json::from_value(serde_json::Value::String(solana_core.clone()))
        .unwrap_or_else(|e| {
            tracing::warn!("{solana_core} is not semver ({e}); apiVersion uses the crate version");
            RpcApiVersion::default()
        });
    ReportedVersion {
        solana_core,
        api_version,
    }
}

/// `4.4.0` stays as is; `4.5.0.beta.0` becomes `4.5.0-beta.0`.
fn agave_semver(version: &str) -> Option<String> {
    let mut parts = version.split('.');
    let core: Vec<&str> = parts.by_ref().take(3).collect();
    if core.len() != 3 || core.iter().any(|p| p.parse::<u64>().is_err()) {
        return None;
    }
    let pre: Vec<&str> = parts.collect();
    Some(if pre.is_empty() {
        core.join(".")
    } else {
        format!("{}-{}", core.join("."), pre.join("."))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adds_the_commit_only_when_given() {
        let grpc = Some("18.0.0+solana.4.5.0");
        assert_eq!(
            compose_version_with(grpc, None).solana_core,
            format!("4.5.0+cloudbreak{CLOUDBREAK_VERSION}.grpc18.0.0")
        );
        let dev = compose_version_with(grpc, Some("1a2b3c4"));
        assert_eq!(
            dev.solana_core,
            format!("4.5.0+cloudbreak{CLOUDBREAK_VERSION}.git1a2b3c4.grpc18.0.0")
        );
        assert_ne!(
            dev.api_version,
            RpcApiVersion::default(),
            "the string with the commit is still valid semver"
        );
    }

    #[test]
    fn release_builds_have_no_commit() {
        if !CLOUDBREAK_VERSION.contains('-') {
            assert_eq!(GIT_COMMIT, None);
        }
    }
}
