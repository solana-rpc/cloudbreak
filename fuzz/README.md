# Fuzzing

Coverage-guided fuzz targets for the code that parses client input, built with [cargo-fuzz](https://github.com/rust-fuzz/cargo-fuzz). `fuzz/` is its own Cargo workspace, so the normal build, `just ci` and `cargo deny` never compile it.

| Target | What it checks |
|---|---|
| `value_cmp` | `valueCmp` filters never panic, for any offset, and match a simple reference reader. |
| `index_identity` | Query-tracker index identities never panic, keep a stable id when filters are reordered, and produce `CREATE INDEX` text with no client bytes. |
| `mint_ui_amount` | Mint parsing and UI amounts never panic, and `amount` and `decimals` stay exact. |
| `gpa_filters` | Client gPA filter lists (memcmp in base58, base64 and bytes, dataSize, tokenAccountState, valueCmp) and the lists the three token methods build: `SqlFilters::build` fails exactly when Agave's `verify` fails or a token query has no owner, mint or delegate key; the SQL uses only known clause shapes, with `$1..$n` dense and in order; the label, the plan choice and the cache key order hold; on planted accounts, the SQL clauses, the cache feed matcher and Agave's filter predicates select the same rows, apart from the delegate-tag difference in `known_divergence`. |
| `debug_query_params` | `/debug/modules/gpa_cache` and the query tracker's debug query strings parse exactly as a reference model of their documented keys, never panic, and parse their canonical rendering back to the same value. |
| `account_encode` | Accounts of every common type (token, Token-2022 with extensions, stake, vote, nonce, config, sysvars, loader, lookup tables, unknown) encode in every encoding and data slice exactly as Agave's `get_encoded_account`, on the getAccountInfo, gPA row, cache feed and simulateTransaction paths, and decode back to the sliced data. |
| `simtx_decode` | simulateTransaction wire decoding, deserializing and sanitizing of legacy, v0 and v1 transactions give the same result and error text as Agave; simulated token UI amounts match Agave; the feature-account parser matches bincode. |
| `rpc_request_json` | Raw HTTP bodies (single, batch, malformed) go through the server's envelope parsing and per-method param decoding without panics; every error is -32700, -32601 or a -32602 with one of Agave's texts; error envelopes serialize and keep the id; a gPA config parses iff Agave's config type parses it (without `valueCmp`). Seeds in `seeds/rpc_request_json/`, dictionary `dict/rpc.dict`. |
| `rpc_request_model` | Calls from the request model in `src/model.rs` (every method, positional param and config field, 85 % real, 10 % edge, 5 % junk values; 2 % byte-corrupted) through the same decoding. Real calls decode; junk config values give `Invalid params: …`; short params give `` `params` should have at least N argument(s) ``; unknown methods give -32601. |

Inputs come mostly from values real clients send (common programs, offsets, data sizes, decimals), with a smaller share of edge and malformed values. See `src/lib.rs`.

## Run

```bash
cargo install cargo-fuzz --locked
cd fuzz
cargo fuzz build --sanitizer none --debug-assertions
cargo fuzz run --sanitizer none --debug-assertions value_cmp -- -max_total_time=300
```

The stable toolchain from `rust-toolchain.toml` works with `--sanitizer none`. `--debug-assertions` turns on overflow checks, so arithmetic overflow is reported as a crash.

## When a target crashes

1. libFuzzer writes the input to `fuzz/artifacts/<target>/crash-<hash>`.
2. Reproduce it: `cargo fuzz run --sanitizer none --debug-assertions <target> fuzz/artifacts/<target>/crash-<hash>`.
3. Shrink it: `cargo fuzz tmin --sanitizer none --debug-assertions <target> <file>`.
4. Fix the code and add a normal unit test next to it with the shrunk input.

Crash inputs can work as reproducers against a live node. Do not paste them into public issues or pull requests before the fix ships; follow `SECURITY.md`.

## Differential runs

`differential/` is a normal binary, not a fuzz target. It sends bounded calls from the request model (`model::is_bounded`) to one or more live Cloudbreak nodes and to a reference RPC node, usually Agave, and records the answers that differ.

```bash
cd fuzz
cargo build -p cloudbreak-differential --release
./target/release/cloudbreak-differential --dry-run --max-calls 20   # print calls, send nothing
./target/release/cloudbreak-differential \
  --target node-a=http://<cloudbreak>:<port> --reference http://<agave>:8899 \
  --fallback-reference http://<other-cloudbreak>:<port> \
  --rate 1 --duration 3m --seed 1 --out out-node-a
```

- Methods default to the model methods the target does not answer with -32601. getLargestAccounts and getSupply are left out, because an Agave reference scans all accounts for them. `--methods` overrides the list.
- `--rate` limits each endpoint, at most 5 requests per second. Keep it low on shared nodes.
- An Agave node without account indexes cannot answer getProgramAccounts or the token-index methods. The runner then asks `--fallback-reference`, for example a second Cloudbreak node.
- `--unindexed-owner <program>` names owners the target does not store, such as the token programs on a gPA-only node.
- A data difference is sent again once. If it persists, the runner re-reads the differing accounts from both nodes with getMultipleAccounts and reports only what both nodes still disagree on. Account data that differs at different context slots counts as `slot_race`.
- Differences with a documented cause (`known_divergences` in `summary.json`, such as `valueCmp`, which Agave rejects) are counted, not reported.

Output: `<out>/diffs.jsonl` holds one line per reported difference (request, both answers trimmed, slots, class, diff paths). `<out>/summary.json` holds counts per target, method, tier and class, and latencies. Treat a target timeout or dropped connection as a possible crash, and follow `SECURITY.md` before you share its request.

## Lock file

`fuzz/Cargo.lock` must pin the same Agave, Solana and SPL versions as the root `Cargo.lock`. After a dependency bump in the root, copy the root lock into `fuzz/` and run `cargo update -p cloudbreak-fuzz` there.
