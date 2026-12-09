"""Tests for scripts/pr-check.py. Run: python3 -m unittest discover -s scripts"""
import contextlib
import importlib.util
import io
import json
import os
import unittest
from pathlib import Path
from unittest import mock

spec = importlib.util.spec_from_file_location("pr_check", Path(__file__).with_name("pr-check.py"))
pr_check = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pr_check)

HEAD = "1a2b3c4d5e6f708192a3b4c5d6e7f8091a2b3c4d"
OLDER = "9f8e7d6c5b4a39281706f5e4d3c2b1a098f7e6d5"


def report_block(commit):
    report = {"report_version": 1, "report_id": "9f2c41e0",
              "endpoints": {"rpc1": {"kind": "cloudbreak", "commit": commit}, "rpc2": None}}
    return f"<details>\n<summary>Report</summary>\n\n```json\n{json.dumps(report, indent=2)}\n```\n\n</details>"


def body(testing):
    return ("Intro.\n\n## Changelog\n\nA line.\n\n## Operator action\n\nrestart-api\n\n"
            f"## Upgrade notes\n\nnone\n\n## Testing\n\n{testing}\n")


def run_check(testing, files=("crates/api/src/lib.rs",), labels=("operator:restart-api",),
              event="opened", author="alice"):
    env = {"PR_TITLE": "fix(api): a", "PR_BODY": body(testing), "PR_AUTHOR": author,
           "PR_LABELS": json.dumps(list(labels)), "PR_FILES": " ".join(files), "PR_HEAD_SHA": HEAD,
           "PR_COMMITS": f"{OLDER} {HEAD}", "PR_EVENT_ACTION": event}
    out = io.StringIO()
    with mock.patch.dict(os.environ, env, clear=True), mock.patch("sys.argv", ["pr-check.py"]), \
            contextlib.redirect_stdout(out):
        code = pr_check.main()
    return code, out.getvalue()


class Report(unittest.TestCase):
    def test_report_on_the_head_commit_passes(self):
        self.assertEqual(run_check(report_block(HEAD[:7]))[0], 0)

    def test_code_change_without_report_fails(self):
        code, out = run_check("- `just ci` passes.")
        self.assertEqual(code, 1)
        self.assertIn("Paste the integration-test report", out)

    def test_markdown_and_non_crate_files_need_no_report(self):
        files = ("crates/api/README.md", "docs/versioning.md", ".github/workflows/ci.yml")
        self.assertEqual(run_check("- `just ci` passes.", files=files)[0], 0)

    def test_no_runtime_change_label_exempts(self):
        labels = ("operator:restart-api", "no runtime change")
        self.assertEqual(run_check("- `just ci` passes.", labels=labels)[0], 0)

    def test_dependabot_is_exempt(self):
        self.assertEqual(run_check("", author="dependabot[bot]")[0], 0)

    def test_older_commit_needs_tests_accepted(self):
        code, out = run_check(report_block(OLDER[:7]))
        self.assertEqual(code, 1)
        self.assertIn("not on the PR head 1a2b3c4", out)
        labels = ("operator:restart-api", "tests accepted")
        self.assertEqual(run_check(report_block(OLDER[:7]), labels=labels)[0], 0)

    def test_tests_accepted_is_ignored_on_a_new_push(self):
        labels = ("operator:restart-api", "tests accepted")
        self.assertEqual(run_check(report_block(OLDER[:7]), labels=labels, event="synchronize")[0], 1)

    def test_tests_accepted_still_needs_a_commit_of_the_pr(self):
        labels = ("operator:restart-api", "tests accepted")
        code, out = run_check(report_block("abcdef0"), labels=labels)
        self.assertEqual(code, 1)
        self.assertIn("not a commit of this PR", out)

    def test_report_without_commit_fails(self):
        code, out = run_check(report_block(None))
        self.assertEqual(code, 1)
        self.assertIn("no rpc1 commit", out)


if __name__ == "__main__":
    unittest.main()
