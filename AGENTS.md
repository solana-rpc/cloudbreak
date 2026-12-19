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
| Check a PR's label, description and integration-test report | `just pr-check <PR number>` |
| Suggest the next version, prepare a release PR, tag a release | `just release-next`, `just release-pr`, `just release-tag` |

Run `just ci` before you push. Tools it needs: cargo-nextest, cargo-deny, cargo-shear, typos, tombi, rumdl.

## Rules

| If you… | Then… |
|---|---|
| Open or update a PR | Follow [docs/agents/open-a-pr.md](docs/agents/open-a-pr.md): title with a scope, one `operator:*` label, every template section, and the integration-test report of the head commit when `crates/` code changes. Examples: [docs/contributing/pr-examples.md](docs/contributing/pr-examples.md). |
| Write a changelog line or upgrade notes | Follow [docs/agents/changelog-style.md](docs/agents/changelog-style.md). |
| Prepare a release | Follow [docs/agents/cut-a-release.md](docs/agents/cut-a-release.md). |
| Add or change an optional module, or an RPC method that a config section turns on | Follow [docs/agents/add-an-optional-module.md](docs/agents/add-an-optional-module.md): an `Option` section with `enabled`, one requirements check per binary, a null-object handle. The mint cache is the reference. |
| Decide if a change is breaking, needs a reindex, or which version bump it gets | [docs/versioning.md](docs/versioning.md). |
| Change config structs or `example.*.toml` | Keep the examples valid (`crates/core/tests/example_configs.rs` parses them). Show the TOML before and after in the upgrade notes. |
| Change a config key name | Stop: renaming a key breaks operator configs. Ask the maintainer first. |
| Add a dependency | Prefer one already in `Cargo.toml`. It must pass `cargo deny`. Do not add git dependencies. |
| Touch `solana-*`, `agave-*` or `yellowstone-grpc-*` versions | Only on an `agave/<version>` branch, together with `rust-toolchain.toml` (it must match Agave's pin). |
| Edit `.github/workflows/` | Run `gh actions-lock` to update `.github/workflows/actions.lock`. Never use `pull_request_target`. Keep `permissions` minimal. |
| Write a code comment | Two lines at most; a file header four at most. Say what the code does now, not its history. |
| Write Markdown | Do not hard-wrap prose. |

## Do not

- Do not put anything private in this public repo (code, comments, docs, commits, tags, PR text): no hostnames, IPs, internal service names, customer names, or links and numbers from private repos or trackers. Do not mention tickets in PR descriptions.
- Do not commit secrets, local configs (`cloudbreak.*.toml`) or output from integration-test runs.
- Do not rewrite git history on shared branches.
- Do not run integration tests against endpoints you were not given.
