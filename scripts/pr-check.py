#!/usr/bin/env python3
"""Check a PR's labels and description against the rules in docs/versioning.md and the PR template.

CI passes the PR through environment variables (PR_TITLE, PR_BODY, PR_AUTHOR, PR_LABELS, PR_FILES,
PR_HEAD_SHA, PR_COMMITS, PR_EVENT_ACTION, PR_MIGRATION_LIB_PATCH).
Locally: scripts/pr-check.py <PR number>   (reads the PR with gh)
"""
import fnmatch
import json
import os
import re
import subprocess
import sys

SECTIONS = ["Changelog", "Operator action", "Upgrade notes", "Testing"]
ACTIONS = ["none", "restart-api", "restart-indexer", "reindex"]
NEEDS_UPGRADE_NOTES = ["example.*.toml", "crates/core/src/config.rs", "crates/migration/*"]
BOTS = {"dependabot[bot]", "app/dependabot"}
TESTS_ACCEPTED = "tests accepted"
NO_RUNTIME_CHANGE = "no runtime change"
# Files that change the rows a warm restart keeps: migrations, account write SQL and account row builders.
WARM_RESTART_SENSITIVE = ["crates/migration/src/*", "crates/core/src/db/*.sql", "crates/index/src/db/*.sql",
                          "crates/index/src/db_queries.rs", "crates/index/src/modules/save_block.rs",
                          "crates/snapshot/src/db_queries.rs", "crates/snapshot/src/db/*.sql"]
MIGRATION_LIB = "crates/migration/src/lib.rs"
WARM_SAFE = "warm-safe"


def load_pr():
    if len(sys.argv) > 1:
        out = subprocess.run(
            ["gh", "pr", "view", sys.argv[1], "--json", "title,body,author,labels,files,headRefOid,commits"],
            check=True, capture_output=True, text=True,
        ).stdout
        pr = json.loads(out)
        return dict(title=pr["title"], body=pr["body"] or "", author=pr["author"]["login"],
                    labels=[label["name"] for label in pr["labels"]], files=[f["path"] for f in pr["files"]],
                    head_sha=pr["headRefOid"], commits=[c["oid"] for c in pr["commits"]], event_action="",
                    migration_lib_patch=migration_lib_patch(sys.argv[1]))
    return dict(title=os.environ["PR_TITLE"], body=os.environ.get("PR_BODY", ""),
                author=os.environ.get("PR_AUTHOR", ""), labels=json.loads(os.environ.get("PR_LABELS", "[]")),
                files=os.environ.get("PR_FILES", "").split(), head_sha=os.environ.get("PR_HEAD_SHA", ""),
                commits=os.environ.get("PR_COMMITS", "").split(), event_action=os.environ.get("PR_EVENT_ACTION", ""),
                migration_lib_patch=os.environ.get("PR_MIGRATION_LIB_PATCH", ""))


def migration_lib_patch(number):
    """The PR's diff of crates/migration/src/lib.rs, or an empty string."""
    return subprocess.run(
        ["gh", "api", f"repos/{{owner}}/{{repo}}/pulls/{number}/files", "--paginate",
         "--jq", f'.[] | select(.filename == "{MIGRATION_LIB}") | .patch'],
        check=True, capture_output=True, text=True,
    ).stdout


def schema_epoch_bumped(patch):
    """A changed SCHEMA_EPOCH makes a warm restart reject the kept database."""
    return re.search(r"^\+\s*pub const SCHEMA_EPOCH\b", patch, flags=re.M) is not None


def sections(body):
    """Map each '## Heading' to its text, without HTML comments."""
    body = re.sub(r"<!--.*?-->", "", body, flags=re.S)
    parts = re.split(r"^##\s+(.+?)\s*$", body, flags=re.M)
    return {parts[i].strip(): parts[i + 1].strip() for i in range(1, len(parts) - 1, 2)}


def needs_report(files):
    """A change under crates/ other than Markdown can change behaviour, so it needs an integration-test run."""
    return [f for f in files if f.startswith("crates/") and not f.endswith(".md")]


def find_report(testing):
    """The JSON block of the integration-test report in the Testing section, or None."""
    for block in re.findall(r"```json\s*\n(.*?)\n\s*```", testing, flags=re.S):
        try:
            report = json.loads(block)
        except ValueError:
            continue
        if isinstance(report, dict) and "report_version" in report:
            return report
    return None


def report_errors(testing, head_sha, commits, tests_accepted):
    """Check the report: present, and run on the PR head commit (any PR commit with 'tests accepted')."""
    report = find_report(testing)
    if report is None:
        return ["Paste the integration-test report (report.md from integration_tests benchmark) into "
                "'## Testing'. See docs/agents/open-a-pr.md."]
    commit = ((report.get("endpoints") or {}).get("rpc1") or {}).get("commit") or ""
    if not re.fullmatch(r"[0-9a-f]{7,40}", commit):
        return ["The integration-test report has no rpc1 commit. Run rpc1 on a -dev build of this PR branch."]
    if head_sha.startswith(commit):
        return []
    if tests_accepted:
        if any(c.startswith(commit) for c in commits):
            return []
        return [f"The integration-test report ran on {commit}, which is not a commit of this PR."]
    return [f"The integration-test report ran on {commit}, not on the PR head {head_sha[:7]}. "
            f"Run the tests again, or a maintainer adds the '{TESTS_ACCEPTED}' label."]


def main():
    pr = load_pr()
    title, body, author, labels, files = pr["title"], pr["body"], pr["author"], pr["labels"], pr["files"]
    errors = []

    operator = [label for label in labels if label.startswith("operator:")]
    if len(operator) != 1:
        errors.append(f"Add exactly one label of operator:{', operator:'.join(ACTIONS)} (found {operator or 'none'}).")
    action = operator[0].removeprefix("operator:") if len(operator) == 1 else None

    breaking = re.match(r"^[a-z]+(\([^)]*\))?!:", title) is not None
    if breaking != ("breaking" in labels):
        errors.append("A title with '!' and the 'breaking' label go together: use both or neither.")

    if author not in BOTS:
        found = sections(body)
        for name in SECTIONS:
            if not found.get(name):
                errors.append(f"Fill the '## {name}' section of the PR template.")
        written = found.get("Operator action", "").split()
        if written and action and written[0] != action:
            errors.append(f"'## Operator action' says '{written[0]}' but the label is operator:{action}.")
        if found.get("Changelog", "").lower() == "skip" and action != "none":
            errors.append("'skip' in '## Changelog' is only for operator:none PRs.")
        touched = [f for f in files if any(fnmatch.fnmatch(f, p) for p in NEEDS_UPGRADE_NOTES)]
        reasons = (["operator:reindex"] if action == "reindex" else []) + (["a breaking title"] if breaking else []) + touched
        if reasons and found.get("Upgrade notes", "").lower() in ("", "none"):
            errors.append(f"Write '## Upgrade notes' (needed because of: {', '.join(reasons)}).")
        warm = [f for f in files if any(fnmatch.fnmatch(f, p) for p in WARM_RESTART_SENSITIVE)]
        if warm and not schema_epoch_bumped(pr["migration_lib_patch"]) and WARM_SAFE not in written[1:]:
            errors.append(f"Bump SCHEMA_EPOCH in {MIGRATION_LIB}, or add '{WARM_SAFE}' after the action in "
                          f"'## Operator action' if a warm restart can keep the database (changed: {', '.join(warm)}).")
        if needs_report(files) and NO_RUNTIME_CHANGE not in labels:
            # A new push removes 'tests accepted'; that removal starts no new run, so ignore the label here.
            accepted = TESTS_ACCEPTED in labels and pr["event_action"] != "synchronize"
            errors += report_errors(found.get("Testing", ""), pr["head_sha"], pr["commits"], accepted)

    for e in errors:
        print(f"::error::{e}")
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as out:
            out.write("## PR check\n\n" + ("\n".join(f"- {e}" for e in errors) or "All rules pass.") + "\n")
    if not errors:
        print("PR check: all rules pass.")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
