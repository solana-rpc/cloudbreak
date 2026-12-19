# Add an optional module

Steps and rules for a new optional module, or for an optional RPC method that a config section turns on. Follow them also when you change an existing module. The mint cache is the reference:

- `MintCacheConfig` in `crates/core/src/config.rs`;
- `MintCache` in `crates/core/src/modules/mint_cache/mod.rs`;
- its halves, `MintCacheApi` in `crates/core/src/modules/mint_cache/api.rs` and `MintCacheIndexer` in `crates/core/src/modules/mint_cache/indexer.rs`.

## Rules

### Config: an `Option` section with an `enabled` flag

- The binary's config has a field `x: Option<XConfig>`, and `XConfig` has `enabled: bool` and `#[serde(deny_unknown_fields)]`.
- An `x_enabled() -> bool` accessor on the binary's config gives the switch, for example `ApiConfig::mint_cache_enabled()`.
- A section is in the config of each binary that reads it, and in no other. Do not add a section to a config only to carry it to another binary.

### Required modules: one check per binary

- When the module needs other sections, `XConfig` checks them in `check_required_modules(&self, config)`. The check does nothing while the module is disabled.
- A section that two binaries share has one check per binary, for example `check_required_api_modules` and `check_required_indexer_modules`. Add a check only for a binary that has the section.
- The binary runs these checks at startup, before it builds any module. A failed check stops startup with an error.
- When an API method needs programs that the indexer indexes, its API check also takes the indexer's program filter (`EnvironmentInfo::load_filters`). The API runs it as soon as it has loaded the filter. A method on a partial index gives wrong answers, so the API refuses to start.

### Module: a null-object handle

- The handle is `pub struct X(Option<Arc<Inner>>)` and derives `Clone` and `Default`. `Default` is the disabled handle.
- `X::from_config(Option<&XConfig>)` returns the disabled handle when the section is absent or `enabled = false`. It is the only place where config becomes the module.
- Each method starts with `let Some(inner) = &self.0 else { return … };` and does nothing on the disabled handle. Callers do not check whether the module is enabled.
- `is_enabled()` is for the few callers that must act differently when the module is off, for example to reject a method with -32601 Method not found.
- A module that runs in two binaries is one handle with a half per binary, for example `MintCache` with `api()` and `indexer()`. Each half is a null-object handle. Each binary builds the handle with its own constructor (`MintCache::from_api_config`, `MintCache::from_indexer_config`), which enables only its half, and calls its half by name: `mint_cache.api().on_block(..)`.
- A handle with a single owner holds `Option<Inner>` without `Arc` and does not derive `Clone`. `ProcessedWriter` in `crates/core/src/modules/processed/writer.rs` is the example: it owns the processed block store without a lock, and `ProcessedAccounts::writer()` returns the disabled writer when `[processed-accounts]` is off.

### Handles that cross binaries

The indexer runs the snapshot load through `cloudbreak_snapshot::run`. The indexer builds the handle from its own section and passes it to `run`, as it does with `MintCache`. The stand-alone `snapshot` command passes the disabled handle (`MintCache::default()`).

## Steps

1. **Config.** Add `XConfig` and the `x: Option<XConfig>` field to each binary that reads the section. Add the `x_enabled()` accessors.
2. **Checks.** Add the `check_required_*` methods and call them at startup in each binary. Test each requirement, and test that a disabled section checks nothing.
3. **Handle.** Add the module under `crates/core/src/modules/` with `from_config` (or one constructor per binary), `is_enabled()`, and methods that do nothing when disabled. Test the disabled handle.
4. **Wiring.** Build the handle once in each binary and pass it to the code that needs it, as `IndexerState` and `CloudbreakRpcState` carry `MintCache`. A method that the module serves checks `is_enabled()` on the handle, not a separate `bool` in the state.
5. **Docs.** Update:
   - the method table at the top of `README.md`;
   - the module's section under "Optional Modules" in `README.md`;
   - every `example.*.toml` that takes the section, commented out. Put each comment on its own line above the key or the section, not at the end of the line. `crates/core/tests/example_configs.rs` parses the examples.
6. **Checks.** Run `just ci`.

## Common mistakes

- Callers read `config.x_enabled()` to decide what to do. Only `from_config` reads the section; callers use the handle.
- The API state keeps a `x_supported: bool` next to the handle. The method asks the handle with `is_enabled()`.
- A check for a binary that does not read the section, or a section added to a binary's config only to reach another binary.
- An API method returns -32601 when the indexer does not index the programs it needs. The API refuses to start instead.

## Older modules

Some older modules do not follow these rules yet. For example, `[gpa-cache]` and `[query-tracker-client]` have no `enabled` flag, `[slot-syncronizer]` is not an `Option`, and `[vote-accounts]` returns -32601 on the API when the indexer does not index the Vote and Stake programs.
