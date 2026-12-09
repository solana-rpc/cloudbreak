// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! Every `example.cloudbreak.*.toml` at the repo root must parse with the current config structs.

use cloudbreak_core::{
    ApiConfig, IndexConfig, MigrationConfig, QueryTrackerServiceConfig, SnapshotConfig,
    TryLoadConfig,
};

fn example(name: &str) -> String {
    format!(
        "{}/../../example.cloudbreak.{name}.toml",
        env!("CARGO_MANIFEST_DIR")
    )
}

#[test]
fn index_example_parses() {
    IndexConfig::try_load(&example("index")).unwrap();
}

#[test]
fn snapshot_example_parses() {
    SnapshotConfig::try_load(&example("snapshot")).unwrap();
}

#[test]
fn api_example_parses() {
    ApiConfig::try_load(&example("api")).unwrap();
}

#[test]
fn api_with_query_tracker_client_example_parses() {
    ApiConfig::try_load(&example("api-with-query-tracker-client")).unwrap();
}

#[test]
fn query_tracker_example_parses() {
    QueryTrackerServiceConfig::try_load(&example("query-tracker")).unwrap();
}

#[test]
fn migration_example_parses() {
    MigrationConfig::try_load(&example("migration")).unwrap();
}
