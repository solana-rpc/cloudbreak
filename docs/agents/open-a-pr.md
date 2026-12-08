# Open a PR

Steps for agents (and people) who open a PR in this repo. Rules behind them: [docs/versioning.md](../versioning.md). Examples: [docs/contributing/pr-examples.md](../contributing/pr-examples.md).

## 1. Before you push

1. Run `just ci`. Fix every failure.
2. If the change touches code under `crates/`, run the integration tests against a test deployment and keep their summary for the Testing section.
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
| Needs an indexer restart (a new snapshot and a reindex), a migration, or a new Agave version | `operator:reindex` |
| Updates dependencies (Dependabot) | `operator:restart-api`, unless the update touches the indexer's data path |

## 4. Description

Fill every section of the template. CI (`PR check`) rejects a PR that skips one.

| Section | Write |
|---|---|
| (top, no heading) | One or two sentences for reviewers: what changes and why |
| Changelog | One line for operators, in the style of [changelog-style.md](changelog-style.md). `skip` only with `operator:none`. |
| Operator action | `none`, `restart-api` or `reindex`: the same as the label |
| Upgrade notes | Steps for operators. Required for `reindex`, for a breaking change, and when the PR touches `example.*.toml`, `crates/core/src/config.rs` or `crates/migration/`. Otherwise `none`. |
| Testing | What you ran. For code under `crates/`, the integration-test summary. |

Do not mention tickets or trackers in the description.

## 5. Check it

`just pr-check <PR number>` runs the same rules as CI against the PR on GitHub. Fix what it reports, then push or edit the description.
