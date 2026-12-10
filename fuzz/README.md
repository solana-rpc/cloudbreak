# Fuzzing

Coverage-guided fuzz targets for the code that parses client input, built with [cargo-fuzz](https://github.com/rust-fuzz/cargo-fuzz). `fuzz/` is its own Cargo workspace, so the normal build, `just ci` and `cargo deny` never compile it.

| Target | What it checks |
|---|---|
| `value_cmp` | `valueCmp` filters never panic, for any offset, and match a simple reference reader. |
| `index_identity` | Query-tracker index identities never panic, keep a stable id when filters are reordered, and produce `CREATE INDEX` text with no client bytes. |
| `mint_ui_amount` | Mint parsing and UI amounts never panic, and `amount` and `decimals` stay exact. |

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

## Lock file

`fuzz/Cargo.lock` must pin the same Agave, Solana and SPL versions as the root `Cargo.lock`. After a dependency bump in the root, copy the root lock into `fuzz/` and run `cargo update -p cloudbreak-fuzz` there.
