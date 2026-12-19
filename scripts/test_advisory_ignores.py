"""Checks that osv-scanner.toml (read by OpenSSF Scorecard) holds every deny.toml advisory ignore.
Run: python3 -m unittest discover -s scripts"""
import tomllib
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def deny_ignores():
    advisories = tomllib.loads((ROOT / "deny.toml").read_text())["advisories"]
    return {entry["id"] if isinstance(entry, dict) else entry for entry in advisories.get("ignore", [])}


def osv_ignores():
    return tomllib.loads((ROOT / "osv-scanner.toml").read_text()).get("IgnoredVulns", [])


class AdvisoryIgnores(unittest.TestCase):
    def test_osv_scanner_holds_every_deny_ignore(self):
        missing = deny_ignores() - {entry["id"] for entry in osv_ignores()}
        self.assertFalse(missing, f"add these deny.toml ignores to osv-scanner.toml: {sorted(missing)}")

    def test_every_osv_ignore_has_a_reason(self):
        for entry in osv_ignores():
            self.assertTrue(entry.get("reason", "").strip(), f"{entry['id']} needs a reason")

    def test_no_duplicate_osv_ignores(self):
        ids = [entry["id"] for entry in osv_ignores()]
        self.assertEqual(len(ids), len(set(ids)))


if __name__ == "__main__":
    unittest.main()
