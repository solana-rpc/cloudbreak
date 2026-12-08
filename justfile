# Local checks, the same ones CI runs. `just ci` runs all of them except migrations.
# Tools: cargo-nextest, cargo-deny, cargo-shear, typos, tombi, rumdl.

ci: fmt clippy test deny shear typos toml markdown toolchain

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

# Check a PR's label and description against the PR rules (same as the "PR check" in CI).
pr-check pr:
    scripts/pr-check.py {{pr}}

# Needs Postgres: set DATABASE_URL to an empty database.
migrations:
    cargo build -p cloudbreak-migration --locked
    CLOUDBREAK_MIGRATION_CONFIG=example.cloudbreak.migration.toml ./target/debug/cloudbreak-migration up
    CLOUDBREAK_MIGRATION_CONFIG=example.cloudbreak.migration.toml ./target/debug/cloudbreak-migration reset
    CLOUDBREAK_MIGRATION_CONFIG=example.cloudbreak.migration.toml ./target/debug/cloudbreak-migration up
