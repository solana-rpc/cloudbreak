#!/usr/bin/env python3
"""Release helper. The release flow is in docs/agents/cut-a-release.md.

  scripts/release.py next                 suggest the next version from the PRs since the last release
  scripts/release.py prepare [VERSION]    on main: create release/vVERSION, bump the version, write CHANGELOG.md
  scripts/release.py version              print the workspace version
  scripts/release.py notes TAG FILE       check TAG against Cargo.toml and CHANGELOG.md, write its notes to FILE, print the title
  scripts/release.py start-dev            after the release tag: create and push release/start-X.Y+1.0-dev with the version bumped
"""
import datetime
import importlib.util
import json
import re
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CHANGELOG = ROOT / "CHANGELOG.md"
TODO = "TODO release"
ACTIONS = ["none", "restart-api", "restart-indexer", "reindex"]
BOTS = {"dependabot[bot]", "dependabot"}
CALLOUT = {
    "none": "**Operator action: none.** Nothing to deploy.",
    "restart-api": "**Operator action: restart the API.** Only the API changes. The indexer keeps running.",
    "restart-indexer": "**Operator action: restart the indexer.** Upgrade the indexer and the API together. "
    "With `[warm-restart]` the indexer keeps its database; without it, the restart is a reindex.",
    "reindex": "**Operator action: reindex required.** Upgrade the indexer and the API together. "
    "Follow the upgrade notes below before you start the new indexer.",
}
# Changelog sections in output order.
GROUPS = ["Breaking", "Added", "Changed", "Fixed", "Security", "Metrics", "Dependencies"]
CHANGELOG_HEADER = """# Changelog

Every version lists the operator action, the upgrade notes and every pull request. Read [docs/versioning.md](docs/versioning.md) for what each version number promises.
"""

_spec = importlib.util.spec_from_file_location("pr_check", ROOT / "scripts" / "pr-check.py")
pr_check = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(pr_check)


def git(*args):
    return subprocess.run(["git", *args], cwd=ROOT, check=True, capture_output=True, text=True).stdout.strip()


def parse_version(v):
    m = re.fullmatch(r"v?(\d+)\.(\d+)\.(\d+)(?:-(.+))?", v)
    if not m:
        sys.exit(f"Not a version: {v}")
    return int(m[1]), int(m[2]), int(m[3]), m[4]


def repository_url():
    return re.search(r'^repository = "([^"]+)"', (ROOT / "Cargo.toml").read_text(), flags=re.M)[1]


def workspace_version():
    # Cargo.toml uses TOML 1.1 syntax that tomllib rejects, so read the one key with a regex.
    m = re.search(r'^\[workspace\.package\]\n(?:.*\n)*?version = "([^"]+)"', (ROOT / "Cargo.toml").read_text(), flags=re.M)
    return m[1]


def agave_version(lockfile_text):
    """The Agave release we build against: the solana-runtime version in Cargo.lock."""
    m = re.search(r'^name = "solana-runtime"\nversion = "([^"]+)"', lockfile_text, flags=re.M)
    return m[1] if m else None


def last_release_tag(before=None):
    """The newest vX.Y.Z tag, or the newest one older than the version `before`."""
    tags = [t for t in git("tag", "-l", "v*", "--sort=-v:refname").split() if "-" not in t]
    if before:
        tags = [t for t in tags if parse_version(t)[:3] < parse_version(before)[:3]]
    if not tags:
        sys.exit("No release tag (vX.Y.Z) found.")
    return tags[0]


def missing_prs(body, subjects):
    """PR numbers merged since the previous release that the changelog section does not mention."""
    numbers = [m[1] for s in subjects if not s.startswith("chore(release)") and (m := re.search(r"\(#(\d+)\)$", s))]
    return [n for n in numbers if f"(#{n})" not in body]


def merged_prs(since_tag):
    """One entry per commit on main since the tag: the PR it came from, read with gh."""
    def read(line):
        sha, subject = line.split(" ", 1)
        m = re.search(r"\(#(\d+)\)$", subject)
        if not m:
            return {"number": None, "title": subject, "body": "", "author": "", "labels": [], "sha": sha}
        out = subprocess.run(["gh", "pr", "view", m[1], "--json", "number,title,body,author,labels"],
                             cwd=ROOT, check=True, capture_output=True, text=True).stdout
        pr = json.loads(out)
        return {"number": pr["number"], "title": pr["title"], "body": pr["body"] or "",
                "author": pr["author"]["login"].removeprefix("app/"), "labels": [label["name"] for label in pr["labels"]], "sha": sha}

    lines = git("log", "--first-parent", "--reverse", "--format=%h %s", f"{since_tag}..HEAD").splitlines()
    with ThreadPoolExecutor(max_workers=8) as pool:
        return list(pool.map(read, lines))


def describe(pr):
    """Add the fields the changelog needs, parsed from the PR title, labels and body."""
    m = re.match(r"^(\w+)(?:\(([^)]*)\))?(!)?:\s*(.+)$", pr["title"])
    pr["type"], pr["scope"], pr["breaking"], desc = (m[1], m[2] or "", bool(m[3]), m[4]) if m else ("", "", False, pr["title"])
    pr["breaking"] = pr["breaking"] or "breaking" in pr["labels"]
    pr["desc"] = desc[:1].upper() + desc[1:]
    pr["bot"] = pr["author"] in BOTS
    actions = [label.removeprefix("operator:") for label in pr["labels"] if label.startswith("operator:")]
    pr["action"] = actions[0] if len(actions) == 1 and actions[0] in ACTIONS else None
    found = pr_check.sections(pr["body"])
    pr["changelog"] = found.get("Changelog", "")
    pr["upgrade"] = "" if found.get("Upgrade notes", "").lower() in ("", "none") else found["Upgrade notes"]
    pr["problems"] = []
    if pr["number"] is None:
        pr["problems"].append("commit without a PR")
    if not pr["bot"] and not pr["changelog"]:
        pr["problems"].append("no Changelog section")
    if not pr["bot"] and pr["action"] is None:
        pr["problems"].append("no operator label")
    return pr


def heaviest_action(prs):
    found = [pr["action"] or "none" for pr in prs]
    return max(found, key=ACTIONS.index, default="none")


def next_version(current, prs, agave_changed):
    major, minor, patch, _ = parse_version(current)
    breaking = any(pr["breaking"] for pr in prs)
    reindex = heaviest_action(prs) == "reindex"
    feature = any(pr["type"] == "feat" for pr in prs)
    if major == 0:
        level = "minor" if breaking or reindex or agave_changed else "patch"
    else:
        level = "major" if breaking else "minor" if reindex or agave_changed or feature else "patch"
    reasons = (["breaking change"] if breaking else []) + (["reindex"] if reindex else []) + \
        (["new Agave version"] if agave_changed else []) + (["new feature"] if feature else [])
    if level == "major":
        return f"{major + 1}.0.0", reasons
    if level == "minor":
        return f"{major}.{minor + 1}.0", reasons
    return f"{major}.{minor}.{patch + 1}", reasons or ["fixes only"]


def ref(pr):
    return f"(#{pr['number']})" if pr["number"] else f"({pr['sha']})"


def one_line(text):
    """Collapse a wrapped paragraph to one line; keep lists and multi-paragraph text as a block."""
    if "\n\n" in text or re.search(r"^\s*([-*]|\d+\.)\s", text, flags=re.M):
        return "\n" + "\n".join(("  " + line) if line.strip() else "" for line in text.splitlines())
    return " ".join(text.split())


def group(pr):
    text = pr["changelog"]
    for prefix in ("Security", "Metrics"):
        if text.lower().startswith(prefix.lower() + ":"):
            return prefix, text[len(prefix) + 1:].strip()
    if pr["breaking"]:
        return "Breaking", text
    if pr["scope"] == "deps" or pr["bot"]:
        return "Dependencies", text or pr["desc"]
    return {"feat": "Added", "fix": "Fixed"}.get(pr["type"], "Changed"), text


def render(version, agave, prs, today):
    action = heaviest_action(prs)
    out = [f"## {version} — Agave {agave} ({today})", "",
           f"<!-- {TODO}: write the release summary here, two or three sentences. -->", "",
           CALLOUT[action], "", "### Pull requests", ""]
    for pr in prs:
        by = f" by @{pr['author']}" if pr["author"] else ""
        flag = f" <!-- {TODO}: {', '.join(pr['problems'])}; fix by hand. -->" if pr["problems"] else ""
        out.append(f"- {pr['desc']} {ref(pr)}{by}{flag}")

    notes = [pr for pr in prs if pr["upgrade"]]
    if notes:
        out += ["", "### Upgrade notes"]
        for pr in notes:
            kind = "Reindex: " if pr["action"] == "reindex" else "Breaking: " if pr["breaking"] else ""
            out += ["", f"#### {kind}{pr['desc']} {ref(pr)}", "", pr["upgrade"]]

    groups = {}
    for pr in prs:
        if pr["changelog"].lower() == "skip" or (not pr["changelog"] and not pr["bot"]):
            continue
        name, text = group(pr)
        scope = f"{pr['scope']}: " if pr["scope"] and name != "Dependencies" else ""
        groups.setdefault(name, []).append(f"- {scope}{one_line(text)} {ref(pr)}")
    for name in GROUPS:
        if name in groups:
            out += ["", f"### {name}", "", *groups[name]]
    return "\n".join(out) + "\n"


def insert_section(section, version):
    text = CHANGELOG.read_text() if CHANGELOG.exists() else CHANGELOG_HEADER
    if re.search(rf"^## {re.escape(version)} ", text, flags=re.M):
        sys.exit(f"CHANGELOG.md already has a section for {version}. Delete it to write it again.")
    m = re.search(r"^## ", text, flags=re.M)
    at = m.start() if m else len(text)
    head = text[:at].rstrip("\n") + "\n\n"
    CHANGELOG.write_text(head + section + ("\n" + text[at:] if m else ""))


def section_of(version):
    """The CHANGELOG.md section of a version: its heading line and its body."""
    text = CHANGELOG.read_text() if CHANGELOG.exists() else ""
    m = re.search(rf"^## ({re.escape(version)} [^\n]*)\n(.*?)(?=^## |\Z)", text, flags=re.M | re.S)
    return (m[1].strip(), m[2].strip()) if m else (None, None)


def plan():
    tag = last_release_tag()
    prs = [describe(pr) for pr in merged_prs(tag)]
    agave_now = agave_version((ROOT / "Cargo.lock").read_text())
    agave_then = agave_version(git("show", f"{tag}:Cargo.lock"))
    version, reasons = next_version(tag, prs, agave_now != agave_then)
    return tag, prs, agave_now, version, reasons


def cmd_next():
    tag, prs, agave, version, reasons = plan()
    print(f"Last release: {tag}. {len(prs)} PRs since then. Agave {agave}.")
    print(f"Next version: {version} ({', '.join(reasons)}). Operator action: {heaviest_action(prs)}.")
    for pr in prs:
        if pr["problems"]:
            print(f"  fix by hand: {pr['title']} {ref(pr)}: {', '.join(pr['problems'])}")
    return 0


def cmd_prepare(version=None):
    if git("status", "--porcelain"):
        sys.exit("Commit or stash your changes first.")
    git("fetch", "origin", "main", "--tags")
    if git("rev-parse", "HEAD") != git("rev-parse", "origin/main"):
        sys.exit("Check out the latest main first: git switch main && git pull --ff-only")
    tag, prs, agave, suggested, reasons = plan()
    version = version.removeprefix("v") if version else suggested
    if parse_version(version)[3]:
        sys.exit("A release version has no pre-release part. Tag release candidates by hand (docs/agents/cut-a-release.md).")
    if version != suggested:
        print(f"Note: the PRs suggest {suggested} ({', '.join(reasons)}); using {version} as asked.")
    git("switch", "-c", f"release/v{version}")
    subprocess.run(["cargo", "release", "version", version, "--execute", "--no-confirm"], cwd=ROOT, check=True)
    insert_section(render(version, agave, prs, datetime.date.today().isoformat()), version)
    git("add", "CHANGELOG.md")
    flagged = sum(1 for pr in prs if pr["problems"])
    print(f"\nBranch release/v{version}: version {version}, CHANGELOG.md section from {len(prs)} PRs since {tag}.")
    print(f"Next: edit CHANGELOG.md and remove every '{TODO}' comment ({flagged} PRs flagged, plus the summary).")
    return 0


def cmd_notes(tag, out_file):
    version = tag.removeprefix("v")
    if parse_version(version)[3]:
        sys.exit(f"{tag} is a pre-release tag: no release page.")
    if workspace_version() != version:
        sys.exit(f"Tag {tag} does not match the workspace version {workspace_version()} in Cargo.toml.")
    heading, body = section_of(version)
    if heading is None:
        sys.exit(f"CHANGELOG.md has no section for {version}.")
    if TODO in body:
        sys.exit(f"The CHANGELOG.md section for {version} still has '{TODO}' comments.")
    previous = last_release_tag(before=version)
    missing = missing_prs(body, git("log", "--first-parent", "--format=%s", f"{previous}..HEAD").splitlines())
    if missing:
        sys.exit(f"The CHANGELOG.md section for {version} does not list these PRs merged since {previous}: "
                 + ", ".join(f"#{n}" for n in missing) + ". Delete the section and run `just release-pr` again.")
    repo = repository_url()
    footer = f"**Full changelog:** [CHANGELOG.md at {tag}]({repo}/blob/{tag}/CHANGELOG.md) · " \
             f"**Diff:** [{previous}...{tag}]({repo}/compare/{previous}...{tag})"
    Path(out_file).write_text(f"{body}\n\n---\n\n{footer}\n")
    print(re.sub(r"\s*\([0-9-]+\)$", "", heading))
    return 0


def cmd_start_dev():
    major, minor, _, pre = parse_version(workspace_version())
    if pre:
        sys.exit(f"The workspace version {workspace_version()} is not a release version.")
    version = f"{major}.{minor + 1}.0-dev"
    branch = f"release/start-{version}"
    git("switch", "-c", branch)
    subprocess.run(["cargo", "release", "version", version, "--execute", "--no-confirm"], cwd=ROOT, check=True)
    subprocess.run(["cargo", "release", "commit", "--execute", "--no-confirm"], cwd=ROOT, check=True)
    git("push", "-u", "origin", branch)
    print(f"\nREMINDER: branch {branch} is pushed with version {version}. Open its PR now: "
          f"{repository_url()}/compare/main...{branch}?expand=1\n"
          f"Title 'chore(release): start {version}', label operator:none, Changelog 'skip', "
          "Operator action 'none', Upgrade notes 'none'.")
    return 0


def main(argv):
    if argv[:1] == ["next"] and len(argv) == 1:
        return cmd_next()
    if argv[:1] == ["prepare"] and len(argv) <= 2:
        return cmd_prepare(argv[1] if len(argv) == 2 else None)
    if argv[:1] == ["version"] and len(argv) == 1:
        print(workspace_version())
        return 0
    if argv[:1] == ["notes"] and len(argv) == 3:
        return cmd_notes(argv[1], argv[2])
    if argv[:1] == ["start-dev"] and len(argv) == 1:
        return cmd_start_dev()
    sys.exit(__doc__)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
