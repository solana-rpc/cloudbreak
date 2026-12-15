# Versioning and releases

This page is the contract between Cloudbreak and the people who run it. It says what a version number promises, which changes count as breaking, and which version to run.

## Which version to run

Run a released version, never `main`. Pick the release built against the Agave version of your cluster (mainnet, testnet or devnet). The release title and the changelog heading name it, for example "0.2.0 — Agave 4.4.2".

| Build | Tested how | Use it for |
|---|---|---|
| Release (`v0.2.0`) | CI, a release candidate, and a compatibility run on mainnet data against the previous release | Production |
| Release candidate (`v0.2.0-rc.1`) | CI, then the compatibility run | Final checks before a release |
| `main` | CI only | Development. It can run ahead of mainnet's Agave version by a few days. |
| Staging build (`v0.2.0-staging.1`) | Whatever the author tested | Experiments only |

## Version numbers

Cloudbreak uses [Semantic Versioning](https://semver.org). The whole workspace shares one version, set in the root `Cargo.toml`.

| Change | Before 1.0 | From 1.0 |
|---|---|---|
| Breaking (see below) | minor (`0.2.0` → `0.3.0`) | major |
| Needs a reindex | minor | minor |
| New Agave version | minor | minor |
| New feature, backward compatible | patch | minor |
| Bug fix | patch | patch |

Between releases, `main` carries the next version with a `-dev` suffix, for example `0.2.0-dev`. `getVersion` on a build from `main` shows it.

## What counts as breaking

| Breaking | Not breaking |
|---|---|
| A change to the format of a JSON-RPC response | A new optional module that is off by default |
| A config change that needs new config: a new required key, a renamed or removed key, a changed default with a visible effect | A new optional config key with a default that keeps today's behavior |
| Renaming a `cloudbreak` subcommand (`api`, `index`, `snapshot`, `query-tracker`) or the `--config` flag | Flags of the `snapshot-diff`, `dbtools` and `integration_tests` tools |

A breaking change has `!` in its PR title, for example `feat(api)!: make getVoteAccounts opt-in`.

## Things that change in any release

Cloudbreak changes fast on purpose. These changes are not breaking, but every release lists them in its changelog, and operators must check them:

- **Reindex.** A change in the indexer can need an indexer restart. Without `[warm-restart]`, an indexer restart means a new snapshot and a full reindex. A release that needs a reindex bumps the minor version.
- **Migrations.** A schema change can edit an existing migration instead of adding one. That only works on a fresh database, so it also means a reindex.
- **Agave version.** A move to a new Agave version bumps the minor version, changes the Rust toolchain, and usually needs a reindex.
- **Metrics.** Prometheus metric and label names can change. Dashboards and alerts that use them can break.

## Operator action

Every PR has one operator label, and every release says what operators must do. The heaviest action of its PRs is the release's action.

| Label | Meaning |
|---|---|
| `operator:none` | Nothing to deploy: CI, docs or tests only |
| `operator:restart-api` | Only the API changes. Restart it; the indexer keeps running. |
| `operator:restart-indexer` | The indexer restarts on its database. With `[warm-restart]` it keeps the data; without it, the restart is a reindex. |
| `operator:reindex` | The indexer must restart, which means a new snapshot and a full reindex |

A warm restart reuses the database only while `SCHEMA_EPOCH` in `crates/migration/src/lib.rs` is unchanged. A PR that changes a migration, the account write SQL or the code that builds account rows must bump `SCHEMA_EPOCH`, or write `warm-safe` after the action in `## Operator action`. The PR check enforces this. A bump sends warm nodes to a reindex, so label such a PR `operator:reindex`.

Anything other than `operator:none` that needs more than a restart has upgrade notes in the changelog: what to do, step by step, with the TOML before and after for config changes.

## Tags

| Tag | Who creates it | From | Release page and changelog |
|---|---|---|---|
| `v0.2.0` | Maintainers | `main`, after the release PR merges | Yes |
| `v0.2.0-rc.1` | Maintainers | `main` | No |
| `v0.2.0-staging.1` | Any developer | Any branch | No |

## getVersion

`getVersion` returns the Agave version first, so clients can compare it like an Agave version. The Cloudbreak version and the Yellowstone gRPC plugin version follow as build metadata, for example `4.4.2+cloudbreak0.2.0.grpc17.0.3`. A pre-release build such as `0.3.0-dev` also carries its short git commit: `4.5.0+cloudbreak0.3.0-dev.git1a2b3c4.grpc18.0.0`. Release builds carry no commit.

## Agave versions

`main` always tracks the Agave version that runs on mainnet. There are no maintenance branches and no backports.

A new Agave version is prepared on an `agave/<version>` branch:

1. Bump every `solana-*`, `agave-*`, `spl-*` and `yellowstone-grpc-*` crate together.
2. Set `rust-toolchain.toml` to the Rust version that Agave pins for that release. CI checks it.
3. Raise the dependencies that Dependabot holds back for Agave (see `.github/dependabot.yml`) as far as the new Agave allows.
4. Test on testnet and devnet from the branch, with staging tags.
5. Merge to `main` shortly before the new Agave version reaches mainnet.

## 1.0

Cloudbreak moves to 1.0 once it supports Agave 5.0, the version that removes these RPC methods from Agave, and the release process here has run for a few releases. There is no fixed date.
