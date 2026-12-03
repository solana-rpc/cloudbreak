#!/usr/bin/env bash
# Fails when rust-toolchain.toml does not pin the Rust version that Agave pins
# at the Agave release in Cargo.lock (the solana-runtime version).
set -euo pipefail

cd "$(dirname "$0")/.."

agave=$(awk '/^name = "solana-runtime"$/ { getline; gsub(/"/, "", $3); print $3; exit }' Cargo.lock)
ours=$(sed -nE 's/^channel = "([^"]+)"/\1/p' rust-toolchain.toml)
theirs=$(curl -fsSL "https://raw.githubusercontent.com/anza-xyz/agave/v${agave}/rust-toolchain.toml" |
  sed -nE 's/^channel = "([^"]+)"/\1/p')

echo "Agave v${agave} pins Rust ${theirs}; rust-toolchain.toml pins ${ours}"
if [[ -z "$theirs" || "$ours" != "$theirs" ]]; then
  echo "::error file=rust-toolchain.toml::Set channel = \"${theirs}\" to match Agave v${agave}"
  exit 1
fi
