# PR examples

Four PRs written the way [docs/agents/open-a-pr.md](../agents/open-a-pr.md) asks. Copy the shape, not the content. The first example shows a full integration-test report, as `integration_tests benchmark` writes it; the others show only its summary line.

## A change that needs a reindex

Title: `feat(index): compress account data with lz4`
Label: `operator:reindex`

````markdown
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

- Unit tests pass.
- Reindexed a test node from a fresh snapshot, then ran gPA and gMA at three load levels against the previous release:

<details>
<summary><b>Integration test report</b> · ✅ 0 diffs · 0 errors · 2 streams × 3 load levels · rpc1 <code>0.3.0-dev.git1a2b3c4</code> vs Cloudbreak <code>0.2.0</code> · report <code>4d1c98cd</code></summary>

**Run:** 2026-12-09T15:43:39Z · mainnet-beta · 20 s per level · no bandwidth cap · tool <code>0.3.0-dev</code>

#### Endpoints

| | Role | Kind | getVersion | Commit |
|---|---|---|---|---|
| rpc1 | under test | Cloudbreak | `4.5.0+cloudbreak0.3.0-dev.git1a2b3c4.grpc18.0.0` | `1a2b3c4` |
| rpc2 | baseline | Cloudbreak | `4.5.0+cloudbreak0.2.0.grpc18.0.0` | — |

#### Config: keys that differ from the defaults

| Endpoint | File | Key | Value |
|---|---|---|---|
| rpc1 | api | `database.max-connections` | `200` |
| rpc1 | api | `metrics.port` | `8875` |
| rpc1 | api | `server.port` | `4000` |
| rpc1 | indexer | `database.acquire-timeout` | `60s` |
| rpc1 | indexer | `database.connect-lazy` | `false` |
| rpc1 | indexer | `database.connect-timeout` | `30s` |
| rpc1 | indexer | `database.idle-timeout` | `10m` |
| rpc1 | indexer | `database.max-connections` | `50` |
| rpc1 | indexer | `database.max-db-errors-threshold` | `100` |
| rpc1 | indexer | `database.max-lifetime` | `30m` |
| rpc1 | indexer | `database.min-connections` | `1` |
| rpc1 | indexer | `database.schema-search-path` | `public` |
| rpc1 | indexer | `database.sqlx-logging` | `true` |
| rpc1 | indexer | `database.test-before-acquire` | `true` |
| rpc1 | indexer | `grpc.max-grpc-errors` | `1` |
| rpc1 | indexer | `grpc.timeout` | `60` |
| rpc1 | indexer | `metrics.port` | `8875` |
| rpc1 | indexer | `programs.include` | `["Stake11111111111111111111111111111111111111"]` |
| rpc1 | indexer | `snapshot.accounts-file-concurency` | `32` |
| rpc1 | migration | `pg-owner-partitions.hash-partition-count` | `16` |

Keys left out because they can hold secrets, URLs or hosts: 6.

#### Traffic streams

| # | Method | Source | Mode | Load levels (req/s) |
|---|---|---|---|---|
| 1 | getProgramAccounts | `gpa_requests.json` (40 requests) | checked | 5 → 10 → 20 |
| 2 | getMultipleAccounts | `gma_requests.json` (25 requests) | checked | 50 → 100 → 200 |

#### Results

Latency in ms, shown as rpc2 → rpc1. Load-only streams show rpc1 only.

| # | Method | Level | Requests | Errors | Timeouts | Diffs | p50 | p95 | p99 |
|---|---|---|---|---|---|---|---|---|---|
| 1 | getProgramAccounts | 5/s | 101 | 0 | 0 | 0 | 15 → 16 | 28 → 29 | 30 → 30 |
| 1 | getProgramAccounts | 10/s | 201 | 0 | 0 | 0 | 16 → 17 | 28 → 29 | 30 → 30 |
| 1 | getProgramAccounts | 20/s | 401 | 0 | 0 | 0 | 16 → 17 | 29 → 29 | 30 → 30 |
| 2 | getMultipleAccounts | 50/s | 1001 | 0 | 0 | 0 | 16 → 16 | 29 → 29 | 30 → 30 |
| 2 | getMultipleAccounts | 100/s | 2001 | 0 | 0 | 0 | 15 → 16 | 29 → 29 | 30 → 30 |
| 2 | getMultipleAccounts | 200/s | 4001 | 0 | 0 | 0 | 16 → 16 | 29 → 29 | 30 → 30 |

<details>
<summary>Full report (JSON, read by the PR check)</summary>

```json
{
  "report_version": 1,
  "report_id": "4d1c98cd",
  "started_at": "2026-12-09T15:43:39Z",
  "network": "mainnet-beta",
  "tool_version": "0.3.0-dev",
  "level_duration_secs": 20,
  "bandwidth_cap_gbits": null,
  "endpoints": {
    "rpc1": {
      "kind": "cloudbreak",
      "get_version": "4.5.0+cloudbreak0.3.0-dev.git1a2b3c4.grpc18.0.0",
      "commit": "1a2b3c4"
    },
    "rpc2": {
      "kind": "cloudbreak",
      "get_version": "4.5.0+cloudbreak0.2.0.grpc18.0.0",
      "commit": null
    }
  },
  "config": {
    "rpc1": {
      "api": {
        "keys": {
          "database.max-connections": 200,
          "metrics.port": 8875,
          "server.port": 4000
        },
        "redacted": 1
      },
      "indexer": {
        "keys": {
          "database.acquire-timeout": "60s",
          "database.connect-lazy": false,
          "database.connect-timeout": "30s",
          "database.idle-timeout": "10m",
          "database.max-connections": 50,
          "database.max-db-errors-threshold": 100,
          "database.max-lifetime": "30m",
          "database.min-connections": 1,
          "database.schema-search-path": "public",
          "database.sqlx-logging": true,
          "database.test-before-acquire": true,
          "grpc.max-grpc-errors": 1,
          "grpc.timeout": 60,
          "metrics.port": 8875,
          "programs.include": [
            "Stake11111111111111111111111111111111111111"
          ],
          "snapshot.accounts-file-concurency": 32
        },
        "redacted": 5
      },
      "migration": {
        "keys": {
          "pg-owner-partitions.hash-partition-count": 16
        },
        "redacted": 0
      }
    },
    "rpc2": null
  },
  "environment": null,
  "streams": [
    {
      "method": "getProgramAccounts",
      "source": "`gpa_requests.json` (40 requests)",
      "mode": "checked",
      "levels": [
        {
          "rps": 5.0,
          "requests": 101,
          "dropped": 0,
          "errors": 0,
          "timeouts": 0,
          "diffs": 0,
          "no_context_diffs": 0,
          "rpc1": {
            "p50": 16,
            "p95": 29,
            "p99": 30
          },
          "rpc2": {
            "p50": 15,
            "p95": 28,
            "p99": 30
          }
        },
        {
          "rps": 10.0,
          "requests": 201,
          "dropped": 0,
          "errors": 0,
          "timeouts": 0,
          "diffs": 0,
          "no_context_diffs": 0,
          "rpc1": {
            "p50": 17,
            "p95": 29,
            "p99": 30
          },
          "rpc2": {
            "p50": 16,
            "p95": 28,
            "p99": 30
          }
        },
        {
          "rps": 20.0,
          "requests": 401,
          "dropped": 0,
          "errors": 0,
          "timeouts": 0,
          "diffs": 0,
          "no_context_diffs": 0,
          "rpc1": {
            "p50": 17,
            "p95": 29,
            "p99": 30
          },
          "rpc2": {
            "p50": 16,
            "p95": 29,
            "p99": 30
          }
        }
      ]
    },
    {
      "method": "getMultipleAccounts",
      "source": "`gma_requests.json` (25 requests)",
      "mode": "checked",
      "levels": [
        {
          "rps": 50.0,
          "requests": 1001,
          "dropped": 0,
          "errors": 0,
          "timeouts": 0,
          "diffs": 0,
          "no_context_diffs": 0,
          "rpc1": {
            "p50": 16,
            "p95": 29,
            "p99": 30
          },
          "rpc2": {
            "p50": 16,
            "p95": 29,
            "p99": 30
          }
        },
        {
          "rps": 100.0,
          "requests": 2001,
          "dropped": 0,
          "errors": 0,
          "timeouts": 0,
          "diffs": 0,
          "no_context_diffs": 0,
          "rpc1": {
            "p50": 16,
            "p95": 29,
            "p99": 30
          },
          "rpc2": {
            "p50": 15,
            "p95": 29,
            "p99": 30
          }
        },
        {
          "rps": 200.0,
          "requests": 4001,
          "dropped": 0,
          "errors": 0,
          "timeouts": 0,
          "diffs": 0,
          "no_context_diffs": 0,
          "rpc1": {
            "p50": 16,
            "p95": 29,
            "p99": 30
          },
          "rpc2": {
            "p50": 16,
            "p95": 29,
            "p99": 30
          }
        }
      ]
    }
  ]
}
```

</details>
</details>
````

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

- New unit test for the out-of-order case.
- `compare-supply` against the previous release on a test node: 0 differences over 2 hours.
- Integration tests, getSupply mixed with getAccountInfo load:

<details>
<summary><b>Integration test report</b> · ✅ 0 diffs · 0 errors · 2 streams × 1 load levels · rpc1 <code>0.3.0-dev.git5d6e7f8</code> vs Agave <code>4.5.0</code> · report <code>9f2c41e0</code></summary>

(the rest of report.md, as in the first example)

</details>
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

- Unit tests for both settings. The example configs parse.
- Integration tests with the module on:

<details>
<summary><b>Integration test report</b> · ✅ 0 diffs · 0 errors · 1 streams × 1 load levels · rpc1 <code>0.3.0-dev.git0a1b2c3</code> vs Agave <code>4.5.0</code> · report <code>9f2c41e0</code></summary>

(the rest of report.md, as in the first example)

</details>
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
