# Changelog

Every version lists the operator action, the upgrade notes and every pull request. Read [docs/versioning.md](docs/versioning.md) for what each version number promises.

## 0.2.0 — Agave 4.4.2 (2026-12-09)

0.2.0 is the first release with a changelog, a version policy ([docs/versioning.md](https://github.com/solana-rpc/cloudbreak/blob/main/docs/versioning.md)) and a release process. It is the baseline for the releases that follow: this entry says what Cloudbreak 0.2.0 serves and how to move to it from 0.1.2. From the next release on, each entry lists the changes of its pull requests.

**Operator action: reindex required.** Upgrade the indexer and the API together. Follow the upgrade notes below before you start the new indexer.

### Baseline

Cloudbreak 0.2.0 is built against Agave 4.4.2 (Rust 1.98.1). Run it on clusters that run Agave 4.4.

#### RPC methods

| Method | Availability |
|---|---|
| `getProgramAccounts`, `getTokenAccountsByOwner`, `getTokenAccountsByDelegate`, `getTokenAccountsByMint` | Always on |
| `getAccountInfo`, `getMultipleAccounts`, `getBalance`, `getTokenAccountBalance`, `getTokenSupply` | Always on |
| `getSlot`, `getHealth`, `getVersion`, `getGenesisHash` | Always on |
| `getVoteAccounts` | Optional: `[vote-accounts]` on the indexer and the API. The Vote and Stake programs must be indexed. |
| `getSupply` | Optional: `[supply]` on the indexer and the API, on a dedicated supply-only indexer |
| `getLargestAccounts` | Optional: `[largest-accounts]` on the indexer and the API |
| `getTokenLargestAccounts` | Optional: `[token-largest-accounts]` on the indexer and the API. Serves only the mints in `tracked-mints`. |
| `simulateTransaction` | Only on a full index (empty `[programs]` filter) |

A method that is not enabled returns JSON-RPC error `-32601` (method not found).

#### Commitment levels

- `confirmed` and `finalized` work for every method.
- With `[processed-accounts]`, `getAccountInfo`, `getMultipleAccounts`, `getBalance`, `getTokenAccountBalance`, `getTokenSupply` and `getSlot` also serve `processed` from an in-memory block feed.
- Every other method follows `processed-commitment`: `reject` (default) or `use-confirmed`.

#### Optional modules

| Module | What it does |
|---|---|
| `[gpa-cache]` | Caches `getProgramAccounts` results in the API. With `grpc-feed-enabled`, keeps the cached queries of chosen programs current from the gRPC feed. |
| `[mint-cache]` | Keeps the mint data that `jsonParsed` needs in API memory (about 4.6 GB) |
| `[big-mint-scans]` | Limits how many full scans of large mints run at once |
| `[processed-accounts]` | Serves `processed` commitment (see above) |
| Query tracker | Records `getProgramAccounts` demand and can create and evict Postgres indexes on its own |

#### Database

Account data is stored lz4-compressed. The data tables are `UNLOGGED`: a Postgres crash or restart empties them, and the indexer rebuilds them from a snapshot. Each run starts from an empty database.

### Upgrading from 0.1.2

0.1.2 was built against Agave 3.1.8. The schema changed: migrations were edited in place, and account data is now compressed. An existing 0.1.2 database cannot be upgraded.

1. Stop the indexer and the API.
2. Create an empty database, or drop and recreate the current one.
3. Run `cloudbreak-migration up` against it.
4. Start the indexer with a snapshot from an Agave 4.4 cluster (full reindex).
5. Start the API.

Every 0.1.2 example config still loads in 0.2.0. These config changes affect behavior:

- **`getProgramAccounts` streaming is off by default.** In 0.1.2, `gpa-stream-batch-size` defaulted to `1000` and responses were streamed. In 0.2.0 it has no default, and the API sends one batch, so every failure is a JSON-RPC error. To keep streaming, set it in `[server]`:

  ```toml
  [server]
  gpa-stream-batch-size = 1000
  ```

- **`[slot-syncronizer] interval_ms` is ignored.** The API gets slots through Postgres `LISTEN/NOTIFY`. Remove the key.

- **The query tracker has no `[metrics]` section.** It serves `/metrics` and `/health` on its `[server]` port. Point the Prometheus scrape target at that port. `query-counts-reset-interval` is ignored: demand is stored in the `index_patterns` table.

- **New indexer keys have defaults:** `cleanup-interval-slots`, `cleanup-delay-slots`, `cleanup-batch-size`, `[snapshot] gap-fill-max-snapshot-retries`, and the `[grpc]` reconnect keys. `cleanup-delay-slots = 1` fits an API close to Postgres. An API farther from Postgres or under heavy load needs a larger value. Size it from `cloudbreak_api_slot_notify_delay_us` and `cloudbreak_api_db_acquire_us` under peak load.

- **New API keys are optional:** `unhealthy-response` (`json-rpc-error` by default, or `http-unavailable` for HTTP 503), the `[metrics]` header keys, and the `[query-tracker-client]` buffer limits.

- **The optional methods and modules above are off by default.** Enable each one on the indexer and the API together.

Client-visible changes:

- `getVersion` and every `context.apiVersion` report `<agave>+cloudbreak<version>.grpc<plugin>`, for example `4.4.2+cloudbreak0.2.0.grpc17.0.3`. In 0.1.2 the format was `<plugin>-cloudbreak<version>`. The part before `+` is the cluster's Agave version, so a semver comparison works as with Agave.
- `getAccountInfo` and `getMultipleAccounts` return Agave's errors: an invalid config returns `-32602`, and `getMultipleAccounts` fails when one account cannot be served instead of returning `null` for it.
- While the indexer is unhealthy, for example during the snapshot load, the account methods return JSON-RPC error `-32005` (node is unhealthy).

### Pull requests

- Add new metrics for API and document last implemented metrics (#22) by @fernandodeluret
- Implement getVoteAccounts method (#9) by @ArthurPaivaT
- Add benchmark and load tests results (#25) by @fernandodeluret
- Cost-aware GPA index prioritization (#12) by @Mctursh
- Auto-indexer: usage-based eviction of idle indexes (#13) by @Mctursh
- Add getTokenSupply RPC method (#21) by @Mctursh
- Add support to simulateTransaction (#28) by @ArthurPaivaT
- Use workspace dependencies consistently (#29) by @WilfredAlmeida
- Add getTokenLargestAccounts RPC method (#23) by @Mctursh
- Add bandwidth metrics to API and allow configurable Gbit/s limit to integration tests (#31) by @fernandodeluret
- Grpc from slot (#35) by @ArthurPaivaT
- Add health gate to api requests (#33) by @fernandodeluret
- Add grpc reconnection retries and configurable node unhealthy http status code (#36) by @fernandodeluret
- Query tracker rework (#34) by @fernandodeluret
- Add headers to traces (#38) by @fernandodeluret
- Update solana dependencies to 4.2 (#40) by @fernandodeluret
- Add support to getLargestAccounts and chosen mints to getTokenLargest… (#37) by @ArthurPaivaT
- Restructure and document GLA+GTLA (#43) by @ArthurPaivaT
- Implement getSupply with a hot accounts cache base (#48) by @ArthurPaivaT
- Api cache optimizations (#42) by @fernandodeluret
- Align with Agave 4.3 and handle v1 transactions (#46) by @ArthurPaivaT
- Owner routed deferred cleanup (#49) by @ArthurPaivaT
- Implement processed commitment module (#50) by @ArthurPaivaT
- Align JSON-RPC errors and query semantics with Agave (#51) by @fernandodeluret
- Force slot finalizer to pick accounts inside the slots windows only (#52) by @fernandodeluret
- Fix false slot gap detected on apenglow (#53) by @fernandodeluret
- Rework slot syncronizer (#54) by @fernandodeluret
- Serialize cleanup statements so the startup one-shot and the drainer … (#57) by @ArthurPaivaT
- Stop logging the database password when the api cannot connect (#58) by @ArthurPaivaT
- Move gpa db query to spawn_blocking (#60) by @fernandodeluret
- Add improvements to integration tests (#61) by @fernandodeluret
- Add MintResolver and make gTABO call gPA under the hood (#56) by @fernandodeluret
- Add mint-cache implementation (#59) by @fernandodeluret
- Rework gpa sql to bind params (#62) by @fernandodeluret
- Add explicit turn off switch for getVoteAccounts recomputer module (#67) by @fernandodeluret
- Bind gAI/gMA query params for binary results (#64) by @ArthurPaivaT
- Resume finalization when a late block closes the last gap (#63) by @faust403
- Let one writer own each late gap slot (#75) by @ArthurPaivaT
- Add big mints handling (#65) by @fernandodeluret
- Lz4 implementation (#77) by @fernandodeluret
- Add handling for getSupply inside out of order blocks (#78) by @fernandodeluret
- Feat/agave 4.4 testnet (#55) by @ArthurPaivaT
- Keep database passwords and gRPC tokens out of logs (#80) by @dancamarg0
- Pin Rust to 1.98.1 and format the workspace (#82) by @fernandodeluret
- Add workspace clippy lints and fix all warnings (#83) by @fernandodeluret
- Add CI workflows, dependency policy and local checks (#84) by @fernandodeluret
- Add community files, Dependabot, CodeQL and Scorecard (#85) by @fernandodeluret
- Bump opentelemetry to 0.33 and limit Dependabot to minor/patch (#91) by @fernandodeluret
- Add CI, Scorecard and license badges to the README (#92) by @fernandodeluret
- Bump the rust-minor-patch group across 1 directory with 9 updates (#93) by @dependabot
- Keep cached gPA queries current from the gRPC feed (#79) by @fernandodeluret
- Stop null answers for live accounts under load (#94) by @fernandodeluret
- Bump the github-actions group with 2 updates (#97) by @dependabot
- Add the versioning policy and a PR check (#99) by @fernandodeluret
- Bump blake3 from 1.8.7 to 1.8.9 in the rust-minor-patch group across 1 directory (#98) by @dependabot
- Update serde_json and zstd for new RustSec advisories (#100) by @fernandodeluret
- Add the release script, cargo-release config and release workflow (#101) by @fernandodeluret
- Return Agave-compatible gAI/gMA errors and one version string (#68) by @ArthurPaivaT

Earlier versions have no changelog. Their history is in the git tags up to `v0.1.2`.
