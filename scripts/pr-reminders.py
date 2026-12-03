#!/usr/bin/env python3
"""Warn for each rule in .github/pr-reminders.toml that matches a changed file (read from stdin).

Usage: git diff --name-only BASE...HEAD | scripts/pr-reminders.py
"""
import fnmatch
import os
import sys
import tomllib
from pathlib import Path

rules = tomllib.loads(Path(".github/pr-reminders.toml").read_text())["rule"]
changed = [line.strip() for line in sys.stdin if line.strip()]
summary = []

for rule in rules:
    hits = [f for f in changed if any(fnmatch.fnmatch(f, p) for p in rule["paths"])]
    if hits:
        print(f"::warning file={hits[0]},title={rule['title']}::{rule['message']}")
        summary.append(f"- **{rule['title']}** ({', '.join(hits)}): {rule['message']}")

if summary and os.environ.get("GITHUB_STEP_SUMMARY"):
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as out:
        out.write("## Reminders\n\n" + "\n".join(summary) + "\n")
