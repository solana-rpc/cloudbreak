# Local checks, the same ones CI runs. `just ci` runs all of them except migrations.
# Tools: cargo-nextest, cargo-deny, cargo-shear, typos, tombi, rumdl.

ci: fmt clippy test deny shear typos toml markdown toolchain scripts

fmt:
    cargo fmt --all -- --check

clippy:
    cargo clippy --workspace --all-targets --locked -- -D warnings

test:
    cargo nextest run --workspace --locked

deny:
    cargo deny --locked check

shear:
    cargo shear

typos:
    typos

toml:
    tombi format --check
    tombi lint

markdown:
    rumdl check .

toolchain:
    scripts/check-toolchain-matches-agave.sh

scripts:
    python3 -m unittest discover -s scripts

# Check a PR's label and description against the PR rules (same as the "PR check" in CI).
pr-check pr:
    scripts/pr-check.py {{pr}}

# Release steps: docs/agents/cut-a-release.md. Needs cargo-release and gh.
# Suggest the next version from the PRs since the last release.
release-next:
    scripts/release.py next

# On the latest main: create release/v<version>, bump the version, write the CHANGELOG.md section.
release-pr version="":
    scripts/release.py prepare {{version}}

# On the latest main, after the release PR merges: create the signed tag, push it, then push the next -dev version branch.
release-tag:
    #!/usr/bin/env bash
    set -euo pipefail
    git fetch origin main --tags
    [[ "$(git rev-parse HEAD)" == "$(git rev-parse origin/main)" ]] || { echo "Check out the latest main first."; exit 1; }
    version=$(scripts/release.py version)
    scripts/release.py notes "v${version}" /dev/null
    cargo release tag --execute --no-confirm
    git push origin "v${version}"
    scripts/release.py start-dev

# Needs Postgres: set DATABASE_URL to an empty database.
migrations:
    cargo build -p cloudbreak-migration --locked
    CLOUDBREAK_MIGRATION_CONFIG=example.cloudbreak.migration.toml ./target/debug/cloudbreak-migration up
    CLOUDBREAK_MIGRATION_CONFIG=example.cloudbreak.migration.toml ./target/debug/cloudbreak-migration reset
    CLOUDBREAK_MIGRATION_CONFIG=example.cloudbreak.migration.toml ./target/debug/cloudbreak-migration up
