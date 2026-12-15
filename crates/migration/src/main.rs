// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

// CLI binary: warm-check prints its verdict to stdout.
#![allow(clippy::print_stdout)]

use cloudbreak_core::modules::warm_restart::ResumePoint;
use cloudbreak_core::utils::secret::connect_database;
use migration::{migration_fingerprint, Migrator, SCHEMA_EPOCH};
use sea_orm_migration::prelude::*;
use sea_orm_migration::sea_orm::ConnectOptions;

#[async_std::main]
async fn main() {
    if std::env::args().nth(1).as_deref() == Some("warm-check") {
        std::process::exit(warm_check().await);
    }
    cli::run_cli_with_connection(Migrator, connect_database).await;
}

/// Exits 0 when a warm restart can keep the database, 1 when it needs a cold rebuild.
async fn warm_check() -> i32 {
    match check_resume_point().await {
        Ok(slot) => {
            println!("warm-check: warm, resume slot {slot}");
            0
        }
        Err(reason) => {
            println!("warm-check: cold, {reason}");
            1
        }
    }
}

async fn check_resume_point() -> Result<u64, String> {
    let url = std::env::var("DATABASE_URL").map_err(|_| "DATABASE_URL is not set".to_string())?;
    let schema = std::env::var("DATABASE_SCHEMA").unwrap_or_else(|_| "public".to_owned());
    let db = connect_database(
        ConnectOptions::new(url)
            .set_schema_search_path(schema)
            .to_owned(),
    )
    .await
    .map_err(|err| format!("cannot connect: {err}"))?;

    let point = ResumePoint::read(&db)
        .await
        .map_err(|err| format!("cannot read the resume point: {err}"))?
        .ok_or("no resume point")?;
    if point.schema_epoch != SCHEMA_EPOCH {
        return Err(format!(
            "schema epoch {} is not {SCHEMA_EPOCH}",
            point.schema_epoch
        ));
    }
    Migrator::get_pending_migrations(&db)
        .await
        .map_err(|err| format!("migrations do not match: {err}"))?;
    if point.migration_fingerprint != migration_fingerprint() {
        return Err("the migration config changed".to_string());
    }
    Ok(point.resume_slot)
}
