#!/usr/bin/env python3
"""Check a PR's labels and description against the rules in docs/versioning.md and the PR template.

CI passes the PR through environment variables (PR_TITLE, PR_BODY, PR_AUTHOR, PR_LABELS, PR_FILES).
Locally: scripts/pr-check.py <PR number>   (reads the PR with gh)
"""
import fnmatch
import json
import os
import re
import subprocess
import sys

SECTIONS = ["Changelog", "Operator action", "Upgrade notes", "Testing"]
ACTIONS = ["none", "restart-api", "reindex"]
NEEDS_UPGRADE_NOTES = ["example.*.toml", "crates/core/src/config.rs", "crates/migration/*"]
BOTS = {"dependabot[bot]", "app/dependabot"}


def load_pr():
    if len(sys.argv) > 1:
        out = subprocess.run(
            ["gh", "pr", "view", sys.argv[1], "--json", "title,body,author,labels,files"],
            check=True, capture_output=True, text=True,
        ).stdout
        pr = json.loads(out)
        return (pr["title"], pr["body"] or "", pr["author"]["login"],
                [label["name"] for label in pr["labels"]], [f["path"] for f in pr["files"]])
    return (os.environ["PR_TITLE"], os.environ.get("PR_BODY", ""), os.environ.get("PR_AUTHOR", ""),
            json.loads(os.environ.get("PR_LABELS", "[]")), os.environ.get("PR_FILES", "").split())


def sections(body):
    """Map each '## Heading' to its text, without HTML comments."""
    body = re.sub(r"<!--.*?-->", "", body, flags=re.S)
    parts = re.split(r"^##\s+(.+?)\s*$", body, flags=re.M)
    return {parts[i].strip(): parts[i + 1].strip() for i in range(1, len(parts) - 1, 2)}


def main():
    title, body, author, labels, files = load_pr()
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
