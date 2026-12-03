# AGENTS.md

Instructions for AI agents (Claude Code, Codex and others) that work in this repository. Humans can read [CONTRIBUTING.md](CONTRIBUTING.md) instead; it has the same rules with more context.

## What this repo is

Cloudbreak serves Solana account RPC methods (`getProgramAccounts`, `getTokenAccountsByOwner`, `getAccountInfo`, `getSupply` and others) from Postgres. An indexer fills Postgres from Yellowstone gRPC and snapshots. The API answers JSON-RPC like Agave does. See [README.md](README.md) for the method list.

| Crate | Role |
|---|---|
| `crates/command` | The `cloudbreak` binary: `api`, `index`, `snapshot`, `query-tracker` subcommands |
| `crates/api` | JSON-RPC server |
| `crates/index` | Live indexer |
| `crates/snapshot` | Snapshot loader |
| `crates/core` | Config structs, shared modules, metrics |
| `crates/entity` | SeaORM entities |
| `crates/migration` | Schema migrations (`cloudbreak-migration`) |
| `crates/query-tracker` | Query demand tracker and index manager |
| `crates/dbtools` | Operator CLI for Postgres |
| `crates/integration_tests` | Load and correctness tests against live endpoints |

## Commands

| Task | Command |
|---|---|
| All CI checks except migrations | `just ci` |
| Format | `cargo fmt --all` |
| Lint | `cargo clippy --workspace --all-targets --locked -- -D warnings` |
| Tests | `cargo nextest run --workspace --locked` |
| Migrations (needs an empty Postgres in `DATABASE_URL`) | `just migrations` |

Run `just ci` before you push. Tools it needs: cargo-nextest, cargo-deny, cargo-shear, typos, tombi, rumdl.

## Rules

| If you… | Then… |
|---|---|
| Open a PR | Title in Conventional Commits with a scope: `fix(api): …`. Scopes: `api`, `index`, `core`, `snapshot`, `migration`, `query-tracker`, `dbtools`, `entity`, `integration-tests`, `deps`, `ci`, `docs`, `release`, `workspace`. Add `!` for a breaking change. Fill every section of the PR template. |
| Change what operators must do after an upgrade | Add exactly one label: `operator:none`, `operator:restart-api` or `operator:reindex`. Write upgrade notes for anything other than `none`. |
| Change config structs or `example.*.toml` | Keep the examples valid (`crates/core/tests/example_configs.rs` parses them). Show the TOML before and after in the upgrade notes. |
| Change a config key name | Stop: renaming a key breaks operator configs. Ask the maintainer first. |
| Add a dependency | Prefer one already in `Cargo.toml`. It must pass `cargo deny`. Do not add git dependencies. |
| Touch `solana-*`, `agave-*` or `yellowstone-grpc-*` versions | Only on an `agave/<version>` branch, together with `rust-toolchain.toml` (it must match Agave's pin). |
| Edit `.github/workflows/` | Run `gh actions-lock` to update `.github/workflows/actions.lock`. Never use `pull_request_target`. Keep `permissions` minimal. |
| Write a code comment | Two lines at most; a file header four at most. Say what the code does now, not its history. |
| Write Markdown | Do not hard-wrap prose. |

## Do not

- Do not commit secrets, local configs (`cloudbreak.*.toml`) or output from integration-test runs.
- Do not rewrite git history on shared branches.
- Do not run integration tests against endpoints you were not given.
