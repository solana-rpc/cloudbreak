# PR examples

Four PRs written the way [docs/agents/open-a-pr.md](../agents/open-a-pr.md) asks. Copy the shape, not the content.

## A change that needs a reindex

Title: `feat(index): compress account data with lz4`
Label: `operator:reindex`

```markdown
Store account data compressed with lz4. Cuts table size on mainnet by about 40%.

## Changelog

Account data is stored lz4-compressed. Postgres disk use drops by about 40% on mainnet.

## Operator action

reindex

## Upgrade notes

The migration `m20261125_000000_lz4_account_data` changes the account data column. Existing data is not converted.

1. Stop the indexer and the API.
2. Drop the database, or point `[database] url` to a new one.
3. Run `cloudbreak-migration` against it.
4. Start the indexer with a fresh snapshot (full reindex).
5. Start the API.

## Testing

Unit tests. Reindexed a staging node from a fresh snapshot; gPA and gMA answers equal the previous release on 50k sampled requests.
```

## An API fix

Title: `fix(api): handle getSupply inside out-of-order blocks`
Label: `operator:restart-api`

```markdown
getSupply returned a stale value when a block arrived out of order.

## Changelog

`getSupply` no longer returns a stale value when blocks arrive out of order.

## Operator action

restart-api

## Upgrade notes

none

## Testing

New unit test for the out-of-order case. `compare-supply` against the previous release on a staging node: 0 differences over 2 hours.
```

## A breaking config change

Title: `feat(api)!: make getVoteAccounts an opt-in module`
Labels: `operator:restart-api`, `breaking`

```markdown
getVoteAccounts and its recomputer become an opt-in module, like `[supply]`. It was always on before, so this breaks current users.

## Changelog

`getVoteAccounts` is an opt-in module with `[vote-accounts] enabled`. It is off by default.

## Operator action

restart-api

## Upgrade notes

To keep serving getVoteAccounts, add this to both the indexer and the API config:

    [vote-accounts]
    enabled = true

Without it, the method returns "method not enabled".

## Testing

Unit tests for both settings. The example configs parse.
```

## A CI-only change

Title: `ci(ci): add the typos check`
Label: `operator:none`

```markdown
Add a spelling check to CI.

## Changelog

skip

## Operator action

none

## Upgrade notes

none

## Testing

CI only; no code under `crates/` changed.
```
