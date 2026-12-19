---
name: cut-release
description: Release a new cloudbreak version — release candidate tag, release PR with the CHANGELOG.md section, signed release tag, next -dev version. Use whenever you prepare a release, write a release summary, or the release workflow fails.
---

# Cut a release

Follow [docs/agents/cut-a-release.md](../../../docs/agents/cut-a-release.md) step by step. Only a maintainer pushes release tags; prepare everything else and hand the tag step over. After `just release-tag`, tell the maintainer the `release/start-…-dev` branch is pushed and its PR must be opened (step 4 of the playbook).
