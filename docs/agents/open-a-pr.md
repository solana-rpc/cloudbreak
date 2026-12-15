# Open a PR

Steps for agents (and people) who open a PR in this repo. Rules behind them: [docs/versioning.md](../versioning.md). Examples: [docs/contributing/pr-examples.md](../contributing/pr-examples.md).

## 1. Before you push

1. Run `just ci`. Fix every failure.
2. If the change touches code under `crates/`, run the integration tests on the PR head commit. See [Integration-test report](#integration-test-report).
3. Check that nothing private is in the diff, the commit messages or the PR text: no hostnames, IPs, internal service names, customer names or links to private repos or trackers. This repo is public.

## 2. Title

`<type>(<scope>): <what changes>`, in the imperative, lower case after the colon.

| Part | Values |
|---|---|
| type | `feat`, `fix`, `perf`, `refactor`, `docs`, `test`, `ci`, `chore` |
| scope | `api`, `index`, `core`, `snapshot`, `migration`, `query-tracker`, `dbtools`, `entity`, `integration-tests`, `deps`, `ci`, `docs`, `release`, `workspace` |
| `!` before the colon | Only for a breaking change (see versioning). Add the `breaking` label too. |

## 3. Operator label

Add exactly one:

| If the PR… | Label |
|---|---|
| Changes only CI, docs, tests or tooling | `operator:none` |
| Changes the API and not the indexer | `operator:restart-api` |
| Needs an indexer restart, and a database kept by a warm restart stays valid | `operator:restart-indexer` |
| Needs an indexer restart (a new snapshot and a reindex), a migration, or a new Agave version | `operator:reindex` |
| Updates dependencies (Dependabot) | `operator:restart-api`, unless the update touches the indexer's data path |

## 4. Description

Fill every section of the template. CI (`PR check`) rejects a PR that skips one.

| Section | Write |
|---|---|
| (top, no heading) | One or two sentences for reviewers: what changes and why |
| Changelog | One line for operators, in the style of [changelog-style.md](changelog-style.md). `skip` only with `operator:none`. |
| Operator action | `none`, `restart-api`, `restart-indexer` or `reindex`: the same as the label. Add `warm-safe` after it (`restart-indexer warm-safe`) when you change a migration, the account write SQL or the account row code and a warm restart can still keep the database; otherwise bump `SCHEMA_EPOCH`. |
| Upgrade notes | Steps for operators. Required for `reindex`, for a breaking change, and when the PR touches `example.*.toml`, `crates/core/src/config.rs` or `crates/migration/`. Otherwise `none`. |
| Testing | What you ran. For code under `crates/`, the integration-test report. |

Do not mention tickets or trackers in the description.

## Integration-test report

A PR that changes a file under `crates/` (other than `*.md`) needs the report of an integration-test run in `## Testing`. CI fails without it.

1. Build and deploy a `-dev` build of the PR head commit as rpc1. Its `getVersion` then carries the commit, such as `0.3.0-dev.git1a2b3c4`.
2. Run `integration_tests benchmark` against rpc1 and a baseline as rpc2: Agave, or the previous Cloudbreak release. Set `[report.rpc1]` to your config files. See [crates/integration_tests/README.md](../../crates/integration_tests/README.md).
3. Paste `integration_test_report/report.md` into `## Testing` as it is. Do not edit the block; CI reads the JSON inside it.

What CI checks:

| Rule | Detail |
|---|---|
| The report is there | The JSON block of `report.md` is in `## Testing`. |
| It ran on the PR head | The rpc1 commit in the report is the PR head commit. After a new push, run the tests again. |
| Exception: `tests accepted` | A maintainer adds this label when an older run of the PR is enough, for example after a typo fix. The report commit must still be a commit of the PR. A new push removes the label. |
| Exception: `no runtime change` | A maintainer adds this label to a code PR that cannot change behaviour. |
| No report needed | Dependabot PRs, and PRs that change no file under `crates/` other than `*.md`. |

Only maintainers can add labels, so nobody exempts their own PR.

There is no fixed minimum setup. Any network, program set or load is accepted if the report states it. The reviewer decides if the run fits the change and can ask for another run: a change to the `getAccountInfo` SQL needs a high-load run; a log message change needs little.

The report lists the endpoints, their versions and the config keys that differ from the defaults. You can add one line about the test machines (CPU, RAM, disks, Postgres version and settings) with `[report].environment`. It is optional, and it helps the reviewer compare results.

## 5. Check it

`just pr-check <PR number>` runs the same rules as CI against the PR on GitHub. Fix what it reports, then push or edit the description.
