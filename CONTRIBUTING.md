# Contributing to Cloudbreak

Thanks for helping. This guide covers the local setup, the checks every PR must pass, and how a PR gets merged. AI agents follow the same rules, summarized in [AGENTS.md](AGENTS.md). We recommend that you open PRs with an agent that reads that file: it keeps PR titles, labels and upgrade notes consistent.

By taking part you agree to the [Code of Conduct](CODE_OF_CONDUCT.md). Report security issues privately, as described in [SECURITY.md](SECURITY.md), never in a public issue.

## Set up

1. Install Rust with [rustup](https://rustup.rs). The repo pins the toolchain in `rust-toolchain.toml`, so `cargo` picks the right version.
2. Start Postgres and the other local services: `docker compose up -d`.
3. Follow the [Quick Start](README.md#quick-start) in the README to run migrations and start the indexer and the API.

The first build compiles a large dependency tree and takes a while. Later builds are incremental.

## Local checks

`just ci` runs the same checks as CI, except the migrations job. Install the tools once:

```sh
cargo install --locked just cargo-nextest cargo-deny cargo-shear typos-cli rumdl
pip install tombi
```

| Recipe | What it checks |
|---|---|
| `just fmt` | `cargo fmt` |
| `just clippy` | Clippy with warnings as errors |
| `just test` | All tests with nextest |
| `just deny` | Licenses, banned crates, sources and RustSec advisories |
| `just shear` | Unused dependencies |
| `just typos` | Spelling |
| `just toml` | Cargo manifest format |
| `just markdown` | Markdown lint |
| `just toolchain` | `rust-toolchain.toml` matches the Rust version Agave pins |
| `just migrations` | Migrations up, reset, up (needs an empty Postgres in `DATABASE_URL`) |

The repo also ships a git hook config (`.pre-commit-config.yaml`) that runs `cargo fmt` on commit. Install it with [prek](https://github.com/j178/prek) (`prek install`) or pre-commit.

To hide pure formatting commits from `git blame`, run once:

```sh
git config blame.ignoreRevsFile .git-blame-ignore-revs
```

## Pull requests

Step by step: [docs/agents/open-a-pr.md](docs/agents/open-a-pr.md). Examples: [docs/contributing/pr-examples.md](docs/contributing/pr-examples.md). Changelog wording: [docs/agents/changelog-style.md](docs/agents/changelog-style.md).

- **Title.** Use [Conventional Commits](https://www.conventionalcommits.org) with a scope, for example `fix(api): handle getSupply inside out-of-order blocks`. Scopes: `api`, `index`, `core`, `snapshot`, `migration`, `query-tracker`, `dbtools`, `entity`, `integration-tests`, `deps`, `ci`, `docs`, `release`, `workspace` (repo-wide). Add `!` before the colon for a breaking change. CI checks the title.
- **Description.** Fill every section of the PR template.
- **Operator label.** Add exactly one: `operator:none` (nothing to deploy, for example CI or docs), `operator:restart-api` (only the API changes), `operator:restart-indexer` (the indexer restarts on its database) or `operator:reindex` (the indexer restarts, which means a new snapshot and a reindex). Anything other than `operator:none` needs upgrade notes.
- **Config changes.** Show the TOML before and after in the upgrade notes, and update the `example.*.toml` files. A test parses every example config.
- **Integration tests.** A PR that changes code under `crates/` carries the integration-test report of its head commit in `## Testing`. The reviewer decides if the run fits the change. Details: [docs/agents/open-a-pr.md](docs/agents/open-a-pr.md#integration-test-report).
- **Check.** The `PR check` job verifies the operator label, the template sections and the integration-test report. Run it before you push with `just pr-check <PR number>`.
- **Reminders.** A `reminders` check adds warnings when your PR touches config, migrations, RPC methods, the indexer or metrics. It never fails; read the warnings.
- **Merge.** One approving review and all required checks. PRs are squash-merged, so the PR title becomes the commit on `main`.
- **Forks.** CI on a PR from a fork starts after a maintainer approves the run.

## Versions and releases

[docs/versioning.md](docs/versioning.md) defines what each version number promises, what counts as breaking, the tags, and which build operators should run (a release, never `main`).

Maintainers release through a release PR that writes the `CHANGELOG.md` section from the merged PR descriptions, then push a signed tag. Steps: [docs/agents/cut-a-release.md](docs/agents/cut-a-release.md).

## Branches

- `main` tracks the Agave version that runs on mainnet.
- A new Agave version is prepared on an `agave/<version>` branch: bump every `solana-*`, `agave-*` and `yellowstone-grpc-*` crate and `rust-toolchain.toml` together, test on testnet and devnet, then merge to `main`.
- Open a draft PR early for any long-lived branch, so CI runs on it.

## Dependencies

- Dependabot opens grouped update PRs every week and waits 7 days after a release before it proposes it.
- Agave and Yellowstone crates move only on an `agave/<version>` branch.
- `cargo deny` allows crates.io and the `rpcpool/yellowstone-grpc` git repo only. An advisory without a fix goes in `deny.toml` with a reason.
