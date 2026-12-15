<!-- One or two sentences for reviewers: what changes and why. -->

## Changelog

<!-- One line for operators: what changes for them, not how. Write "skip" for CI, docs or test-only PRs. -->

## Operator action

<!-- Must match the PR label: none | restart-api | restart-indexer | reindex. Add "warm-safe" after it when a migration, account write SQL or account row change keeps a warm restart safe without a SCHEMA_EPOCH bump. -->

## Upgrade notes

<!-- Required for restart-api with config changes, reindex, or a breaking change. Step by step. Show TOML before/after. Write "none" otherwise. -->

## Testing

<!-- What you ran. If the PR touches code under crates/, paste report.md from the integration tests of the head commit (docs/agents/open-a-pr.md). -->
