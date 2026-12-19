# Cut a release

Steps for maintainers (and agents that help them) who release a new version. Rules behind them: [docs/versioning.md](../versioning.md). Only maintainers can push release tags.

## Tools

| Tool | Used for |
|---|---|
| [`cargo-release`](https://github.com/crate-ci/cargo-release) (`cargo install cargo-release --locked`) | Bump the workspace version, commit, create the signed tag. Settings: `release.toml`. |
| `gh`, logged in | Read the merged PRs |
| `scripts/release.py`, through `just` | Suggest the version, write the `CHANGELOG.md` section, check the tag |
| A GPG or SSH signing key in git | Sign the release commit and tag |

## 1. Release candidate

1. On the latest `main`, run `just release-next`. It prints the next version, the operator action, and every PR that has no changelog section or no operator label.
2. Fix what it flags: edit the PR descriptions and labels on GitHub. The changelog reads them from there.
3. Tag a release candidate on `main` and push it: `git tag -s v0.3.0-rc.1 -m "Cloudbreak 0.3.0-rc.1"`, then `git push origin v0.3.0-rc.1`. A candidate gets no release page.
4. Deploy the candidate and run the integration tests against it. Keep the report for the release PR.

## 2. Release PR

1. On the latest `main`, run `just release-pr`, or `just release-pr 0.3.0` to choose the version. It creates the branch `release/v0.3.0`, sets the version with `cargo release version`, and writes the version section at the top of `CHANGELOG.md`.
2. Edit that section:
   - Replace the summary comment with two or three sentences: what changes for operators and clients.
   - Fix every `TODO release` comment. A flagged PR still needs its line under the right heading.
   - Move a line to another heading if the script picked the wrong one. Keep every PR in the "Pull requests" list.
3. Commit with `cargo release commit --execute`. The commit is `chore(release): v0.3.0`, signed.
4. Push the branch and open the PR, titled `chore(release): v0.3.0`, with the `operator:none` label. Changelog: `skip`. Operator action: `none`. Upgrade notes: `none`. Testing: the integration-test report of the release candidate.
5. Do not merge other PRs while the release PR is open. If one merges, delete the section, rebase on `main`, and run `just release-pr` again.

## 3. Tag

1. After the release PR merges: `git switch main && git pull --ff-only`, then `just release-tag`. It checks that the tag matches `Cargo.toml`, that the section has no `TODO release` comment, and that it lists every PR merged since the previous release. Then it creates the signed tag `v0.3.0` with `cargo release tag` and pushes it.
2. The `release` workflow runs the same checks and creates the GitHub Release page. Its title is the section heading without the date, for example "0.3.0 — Agave 4.5.0". Its text is the section, followed by two links: `CHANGELOG.md` at the tag, and the diff against the previous release. Check the page.

## 4. Next development version

`main` must carry the next version with `-dev`. The squash merge of the release PR cannot carry it: the tag needs a commit on `main` with the exact release version. So, after the tag, `just release-tag` creates the branch `release/start-0.4.0-dev` with the next minor version, commits it with `cargo release commit`, and pushes it. It ends with a reminder and a link to open the PR.

Agents: when `just release-tag` finishes, always tell the maintainer that the branch is pushed and that its PR is still to open. Then open the PR, or hand over its text if you cannot: title `chore(release): start 0.4.0-dev`, label `operator:none`, Changelog `skip`, Operator action `none`, Upgrade notes `none`. The release is not done until this PR merges.
