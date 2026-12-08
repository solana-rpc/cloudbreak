"""Tests for scripts/release.py. Run: python3 -m unittest discover -s scripts"""
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import release


def pr(title, body="", labels=("operator:none",), author="alice", number=1):
    return release.describe({"number": number, "title": title, "body": body, "author": author,
                             "labels": list(labels), "sha": "abc1234"})


def body(changelog, action="none", upgrade="none"):
    return f"Intro.\n\n## Changelog\n\n{changelog}\n\n## Operator action\n\n{action}\n\n" \
           f"## Upgrade notes\n\n{upgrade}\n\n## Testing\n\n- `just ci` passes.\n"


class NextVersion(unittest.TestCase):
    def test_fixes_only_is_a_patch(self):
        prs = [pr("fix(api): a", body("A.", "restart-api"), ["operator:restart-api"])]
        self.assertEqual(release.next_version("v0.2.0", prs, False)[0], "0.2.1")

    def test_feature_before_1_0_is_a_patch(self):
        prs = [pr("feat(api): a", body("A.", "restart-api"), ["operator:restart-api"])]
        self.assertEqual(release.next_version("v0.2.0", prs, False)[0], "0.2.1")

    def test_reindex_breaking_or_agave_is_a_minor_before_1_0(self):
        reindex = [pr("feat(index): a", body("A.", "reindex", "Reindex."), ["operator:reindex"])]
        breaking = [pr("feat(api)!: a", body("A.", "restart-api", "Steps."), ["operator:restart-api", "breaking"])]
        self.assertEqual(release.next_version("v0.2.3", reindex, False)[0], "0.3.0")
        self.assertEqual(release.next_version("v0.2.3", breaking, False)[0], "0.3.0")
        self.assertEqual(release.next_version("v0.2.3", [], True)[0], "0.3.0")

    def test_from_1_0_breaking_is_a_major_and_feature_a_minor(self):
        breaking = [pr("feat(api)!: a", body("A.", "restart-api", "Steps."), ["operator:restart-api", "breaking"])]
        feature = [pr("feat(api): a", body("A.", "restart-api"), ["operator:restart-api"])]
        self.assertEqual(release.next_version("v1.2.3", breaking, False)[0], "2.0.0")
        self.assertEqual(release.next_version("v1.2.3", feature, False)[0], "1.3.0")


class Render(unittest.TestCase):
    def render(self, prs):
        return release.render("0.3.0", "4.5.0", prs, "2026-12-15")

    def test_layout(self):
        out = self.render([
            pr("feat(index): compress account data with lz4", body("Account data is lz4-compressed.", "reindex",
               "1. Stop the indexer.\n2. Reindex."), ["operator:reindex"], number=77),
            pr("fix(api): handle getSupply in late blocks", body("`getSupply` is never stale.", "restart-api"),
               ["operator:restart-api"], number=78),
            pr("ci(typos): add the typos check", body("skip"), number=84),
            pr("chore(deps): bump blake3", "Bumps blake3.", [], author="dependabot", number=98),
        ])
        self.assertTrue(out.startswith("## 0.3.0 — Agave 4.5.0 (2026-12-15)\n"))
        self.assertIn("**Operator action: reindex required.**", out)
        self.assertIn("- Compress account data with lz4 (#77) by @alice\n", out)
        self.assertIn("- Add the typos check (#84) by @alice\n", out)
        self.assertIn("#### Reindex: Compress account data with lz4 (#77)\n\n1. Stop the indexer.\n2. Reindex.", out)
        self.assertIn("### Added\n\n- index: Account data is lz4-compressed. (#77)", out)
        self.assertIn("### Fixed\n\n- api: `getSupply` is never stale. (#78)", out)
        self.assertIn("### Dependencies\n\n- Bump blake3 (#98)", out)
        self.assertNotIn("typos check (#84)\n\n", out.split("### Upgrade notes")[1])
        self.assertEqual(out.count(release.TODO), 1)  # only the summary

    def test_wrapped_changelog_text_becomes_one_line(self):
        out = self.render([pr("fix(api): a", body("Line one\ncontinues here.", "restart-api"), ["operator:restart-api"])])
        self.assertIn("- api: Line one continues here. (#1)", out)

    def test_security_and_metrics_prefixes(self):
        out = self.render([
            pr("fix(api): a", body("Security: the password is not logged.", "restart-api"), ["operator:restart-api"], number=58),
            pr("refactor(api): b", body("Metrics: `x` is now `y`.", "restart-api"), ["operator:restart-api"], number=83),
        ])
        self.assertIn("### Security\n\n- api: the password is not logged. (#58)", out)
        self.assertIn("### Metrics\n\n- api: `x` is now `y`. (#83)", out)

    def test_pr_without_sections_is_listed_and_flagged(self):
        out = self.render([pr("fix(core): old style PR", "Just text.", [], number=40)])
        self.assertIn("- Old style PR (#40) by @alice <!-- TODO release: no Changelog section, no operator label;", out)
        self.assertNotIn("### Fixed", out)


class Notes(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.changelog = Path(self.dir.name) / "CHANGELOG.md"
        self.notes = Path(self.dir.name) / "notes.md"
        patcher = mock.patch.object(release, "CHANGELOG", self.changelog)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.addCleanup(self.dir.cleanup)

    def test_insert_then_notes(self):
        section = release.render("0.3.0", "4.5.0", [pr("fix(api): a", body("A.", "restart-api"), ["operator:restart-api"])], "2026-12-15")
        release.insert_section(section, "0.3.0")
        release.insert_section(section.replace("0.3.0", "0.3.1"), "0.3.1")
        text = self.changelog.read_text()
        self.assertTrue(text.startswith("# Changelog\n"))
        self.assertLess(text.index("## 0.3.1 "), text.index("## 0.3.0 "))
        with self.assertRaises(SystemExit):
            release.insert_section(section, "0.3.0")

        with mock.patch.object(release, "workspace_version", return_value="0.3.0"), \
                mock.patch.object(release, "last_release_tag", return_value="v0.2.0"), \
                mock.patch.object(release, "git", return_value="chore(release): v0.3.0 (#5)\nfix(api): a (#1)"):
            with self.assertRaisesRegex(SystemExit, "TODO release"):
                release.cmd_notes("v0.3.0", self.notes)
            self.changelog.write_text(text.replace(f"<!-- {release.TODO}: write the release summary here, two or three sentences. -->", "Summary."))
            with mock.patch("builtins.print") as printed:
                release.cmd_notes("v0.3.0", self.notes)
            printed.assert_called_with("0.3.0 — Agave 4.5.0")
            notes = self.notes.read_text()
            self.assertTrue(notes.startswith("Summary."))
            self.assertNotIn("## 0.3.1", notes)
            self.assertTrue(notes.endswith(
                "---\n\n**Full changelog:** [CHANGELOG.md at v0.3.0](https://github.com/solana-rpc/cloudbreak/blob/v0.3.0/CHANGELOG.md)"
                " · **Diff:** [v0.2.0...v0.3.0](https://github.com/solana-rpc/cloudbreak/compare/v0.2.0...v0.3.0)\n"))
            with self.assertRaisesRegex(SystemExit, "does not match"):
                release.cmd_notes("v0.3.1", self.notes)
            with self.assertRaisesRegex(SystemExit, "pre-release"):
                release.cmd_notes("v0.3.0-rc.1", self.notes)


class MissingPrs(unittest.TestCase):
    def test_lists_prs_the_section_does_not_mention(self):
        subjects = ["chore(release): v0.3.0 (#9)", "fix(api): a (#7)", "ci(ci): b (#8)", "direct commit"]
        self.assertEqual(release.missing_prs("- A (#7) by @alice", subjects), ["8"])
        self.assertEqual(release.missing_prs("- A (#7)\n- B (#8)", subjects), [])


if __name__ == "__main__":
    unittest.main()
