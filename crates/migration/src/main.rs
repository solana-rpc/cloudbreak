// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

use cloudbreak_core::utils::secret::connect_database;
use sea_orm_migration::prelude::*;

#[async_std::main]
async fn main() {
    cli::run_cli_with_connection(migration::Migrator, |options| connect_database(options)).await;
}
