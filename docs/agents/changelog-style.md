# Changelog style

The `## Changelog` and `## Upgrade notes` sections of a PR go straight into `CHANGELOG.md` and the release page. Operators read them to decide what to do. Write for them.

## Rules

- One line, one idea. Say what changes for the operator or the client, not how the code does it.
- Present tense, active voice: "`getSupply` returns…", not "Fixed an issue where…".
- Name the method, config key, metric or command in backticks.
- No internal details: no function names, no file paths, no hostnames, no customer or node names.
- Upgrade notes are numbered steps. Show config as TOML, before and after.

## Where the line goes

The release script puts each changelog line under a heading. A breaking title goes under Breaking, `feat` under Added, `fix` under Fixed, the `deps` scope under Dependencies, everything else under Changed. Start the line with `Security:` or `Metrics:` to put it under Security or Metrics instead, for example `Metrics: \`cloudbreak_gpa_duration_seconds\` is renamed to …`.

## Good and bad

| Bad | Good |
|---|---|
| Fixed bug in `compute_supply()` | `getSupply` no longer returns a stale value when blocks arrive out of order. |
| Refactor lz4 stuff in the writer | Account data is stored lz4-compressed. Postgres disk use drops by about 40% on mainnet. |
| Added vote accounts flag | `getVoteAccounts` is an opt-in module with `[vote-accounts] enabled`. It is off by default. |
| Metrics changes | `cloudbreak_gpa_duration_seconds` is now `cloudbreak_api_request_duration_seconds{method="getProgramAccounts"}`. |
| Tested on the staging box | Deployed to a staging node; 0 differences against the previous release over 2 hours. |

## Upgrade notes

```markdown
To keep serving getVoteAccounts, add this to both the indexer and the API config:

    [vote-accounts]
    enabled = true

Without it, the method returns "method not enabled".
```
