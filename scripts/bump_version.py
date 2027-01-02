#!/usr/bin/env python3
"""Bump the Baluffo version across every release artifact.

Keeps the version-bearing files in sync so a release bump is one command instead
of several hand-edits (the exact drift that caused the v0.2.139 release notes
mismatch):

  - src/app_version.py
  - deathuman-baluffo/umbrel-app.yml
  - deathuman-baluffo/docker-compose.yml
  - docs/CHANGELOG.md  (moves the [Unreleased] section into a dated release)
  - dist/baluffo-ship/app/current.txt (when present)

Before writing anything it compares the version every present artifact declares.
A half-applied earlier bump (app version moved but the changelog or the packaged
`current.txt` left behind) would otherwise be carried forward silently, leaving a
release whose notes describe a version the app never declared. Mismatches are
reported and stop the bump; `--allow-drift` proceeds and rewrites them all.

It also regenerates release-notes.md from the new changelog section via
scripts/extract_release_notes.py so the package artifact matches, and renders
the user-facing categories of the same section into the Umbrel listing's
`releaseNotes`, so the private app store describes the release it serves. The 0.3.074 bump kept the listing on
0.3.063's notes until they were fixed by hand, so an install was told about a
release it already had.

Usage:
  python scripts/bump_version.py 0.2.140
  python scripts/bump_version.py 0.2.140 --date 2026-08-26
  python scripts/bump_version.py 0.2.140 --dry-run
"""

from __future__ import annotations

import argparse
import datetime as _datetime
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS_DIR = ROOT / "scripts"
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

# The Umbrel listing and release-notes.md read the same changelog section, so
# the extraction is shared rather than duplicated here.
from extract_release_notes import extract_release_notes

from src.python_version_guard import ensure_required_python

VERSION_RE = re.compile(r"^\d+\.\d+\.\d+$")
APP_VERSION_RE = re.compile(r'APP_VERSION = "([^"]+)"')

# Every present artifact that declares the version. Umbrel metadata is optional
# in release fixtures and non-store checkouts. Used only to detect drift: the
# bump helpers below own the rewriting.
_RELEASE_ARTIFACTS: tuple[tuple[str, str], ...] = (
    ("src/app_version.py", r'APP_VERSION = "([^"]+)"'),
    ("deathuman-baluffo/umbrel-app.yml", r"^version:\s*[\"']?(\d+\.\d+\.\d+)[\"']?\s*$"),
    (
        "deathuman-baluffo/docker-compose.yml",
        r"^[ \t]*image:\s*[\"']?ghcr\.io/deathuman/baluffo:(\d+\.\d+\.\d+)[\"']?\s*$",
    ),
    ("docs/CHANGELOG.md", r"^## \[(\d+\.\d+\.\d+)\]"),
    ("dist/baluffo-ship/app/current.txt", r"^(\d+\.\d+\.\d+)\s*$"),
)


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _write(path: Path, text: str) -> None:
    # newline="\n" keeps the file LF on Windows. Without it, write_text() applies
    # os.linesep translation and emits CRLF, which the repo (LF-only via
    # .gitattributes) then fails on `ruff format --check` until the file is
    # renormalized -- a confusing failure that looks unrelated to the bump.
    path.write_text(text, encoding="utf-8", newline="\n")


def read_declared_versions(root: Path) -> list[tuple[str, str | None]]:
    """Return ``(artifact, declared version)`` for every present release artifact.

    An unbuilt ``current.txt`` and absent Umbrel metadata are omitted from the
    list: there is nothing to disagree with in an unbuilt package or fixture.
    """
    declared: list[tuple[str, str | None]] = []
    for rel_path, pattern in _RELEASE_ARTIFACTS:
        path = root / rel_path
        if not path.is_file():
            continue
        match = re.search(pattern, _read(path), flags=re.MULTILINE)
        declared.append((rel_path, match.group(1) if match else None))
    return declared


def version_drift(declared: list[tuple[str, str | None]]) -> list[tuple[str, str]]:
    """Return the artifacts whose declared version disagrees with ``src/app_version.py``."""
    reference = dict(declared).get("src/app_version.py")
    if reference is None:
        return []
    return [
        (artifact, version) for artifact, version in declared if version not in (None, reference)
    ]


def report_drift(drift: list[tuple[str, str]], reference: str | None) -> None:
    """Explain an incomplete earlier bump on stderr, naming each artifact's version."""
    print(
        f"error: version drift detected (src/app_version.py declares {reference}):", file=sys.stderr
    )
    for artifact, version in drift:
        print(f"  - {artifact}: {version}", file=sys.stderr)
    print(
        "A previous bump reached only some artifacts. Finish or revert it before bumping\n"
        "again, so this release does not carry the older version forward.\n"
        "Re-run with --allow-drift to bump anyway; every present artifact is rewritten.",
        file=sys.stderr,
    )


def bump_app_version(text: str, version: str) -> str:
    if f'APP_VERSION = "{version}"' in text:
        return text
    return re.sub(r'APP_VERSION = "\d+\.\d+\.\d+"', f'APP_VERSION = "{version}"', text, count=1)


CHANGELOG_MAX_RELEASED_SECTIONS = 5
CHANGELOG_ARCHIVE_RELATIVE_PATH = "docs/CHANGELOG-ARCHIVE.md"
_RELEASED_HEADING_RE = re.compile(r"^## \[\d+\.\d+\.\d+\]")
_ARCHIVE_HEADER = """# Changelog archive

Sections evicted from [`CHANGELOG.md`](CHANGELOG.md) by the five-released-section
clamp live here, newest first. The clamp keeps the install-facing file short; this
archive keeps the evicted text instead of deleting it.

Do not edit a section after it lands here. New releases are added by
`python scripts/bump_version.py <next>`, which appends the evicted section.
"""


def clamp_changelog(
    text: str, *, keep: int = CHANGELOG_MAX_RELEASED_SECTIONS
) -> tuple[str, list[str]]:
    """Keep the newest ``keep`` released sections; return the evicted older text."""
    lines = text.splitlines()
    released = [index for index, line in enumerate(lines) if _RELEASED_HEADING_RE.match(line)]
    if len(released) <= keep:
        return text, []
    cut = released[keep]
    kept = "\n".join(lines[:cut]).rstrip() + "\n"
    evicted = "\n".join(lines[cut:]).rstrip() + "\n"
    return kept, [evicted]


def append_evicted_sections(archive_text: str, sections: list[str]) -> str:
    """Append evicted sections after the archive's existing (older is later)."""
    base = archive_text.rstrip()
    body = "\n\n".join(section.strip() for section in sections if section.strip())
    if not body:
        return archive_text
    return f"{base}\n\n{body}\n"


def bump_changelog(text: str, version: str, date: str) -> str:
    lines = text.splitlines()
    unreleased_idx = next(
        (i for i, line in enumerate(lines) if line.strip().startswith("## [Unreleased]")), None
    )
    if unreleased_idx is None:
        raise ValueError("docs/CHANGELOG.md has no '## [Unreleased]' section.")
    next_idx = next(
        (i for i in range(unreleased_idx + 1, len(lines)) if lines[i].startswith("## [")),
        len(lines),
    )
    if next_idx == unreleased_idx + 1:
        raise ValueError("docs/CHANGELOG.md '## [Unreleased]' has no following release section.")

    preamble = "\n".join(lines[: unreleased_idx + 1])
    body = "\n".join(lines[unreleased_idx + 1 : next_idx]).strip()
    rest = "\n".join(lines[next_idx:])
    # The blank line after the heading matches every hand-written section: a
    # version heading followed directly by `### Changed` breaks the file's shape.
    return f"{preamble}\n\n## [{version}] - {date}\n\n{body}\n\n{rest}\n"


def bump_current_txt(version: str) -> str:
    return f"{version}\n"


def bump_umbrel_manifest(text: str, version: str) -> str:
    pattern = re.compile(r"(^version:[ \t]*[\"']?)\d+\.\d+\.\d+([\"']?[ \t]*$)", re.MULTILINE)
    updated, count = pattern.subn(rf"\g<1>{version}\g<2>", text, count=1)
    if count != 1:
        raise ValueError("deathuman-baluffo/umbrel-app.yml has no version field.")
    return updated


_UMBREL_RELEASE_NOTES_BLOCK_RE = re.compile(
    r"^(releaseNotes:[ \t]*)(?:>[+-]?|\|[-+]?)[ \t]*\n"
    r"((?:[ \t]+[^ \t\n][^\n]*\n|[ \t]*\n)*)"
    # The block ends at the next top-level line. Without this, an indented last
    # line with no trailing newline would match only the header and merge into
    # the new notes, silently carrying the previous release's text along.
    r"(?=[^ \t\n]|\Z)",
    re.MULTILINE,
)
_CHANGELOG_CATEGORY_RE = re.compile(r"^### (.+)$")
# The changelog's `### Notes` carries the compatibility statement its guardrail
# requires; an app-store reader has no use for it, so the store copy drops it.
_UMBREL_SKIPPED_CATEGORIES = frozenset({"notes"})


def render_umbrel_release_notes(changelog_text: str, version: str) -> str:
    """Render the Umbrel listing's `releaseNotes` body from the new section.

    The listing is prose, not a changelog page: the `## [version] - date` heading
    becomes a plain `Release <version>` line, each `### Category` heading becomes
    a bold line, and the bullets stay as they are. A bullet the changelog wraps
    is joined back into one line, because a store reader would otherwise meet
    the rest of the sentence as a separate paragraph. The changelog's `### Notes`
    category is left out: it carries the compatibility statement its guardrail
    requires, which no store reader needs. The store renders the result as
    markdown, so an install is told what the update on offer changes.
    """
    lines = extract_release_notes(changelog_text, version).splitlines()
    body: list[str] = [f"Release {version}"]
    skipping = False
    for line in lines[1:]:
        stripped = line.strip()
        if not stripped:
            continue
        category = _CHANGELOG_CATEGORY_RE.match(stripped)
        if category:
            name = category.group(1).strip()
            skipping = name.lower() in _UMBREL_SKIPPED_CATEGORIES
            if not skipping:
                body.extend(("", f"**{name}**"))
            continue
        if skipping:
            continue
        if (
            line[:1].isspace()
            and not stripped.startswith(("- ", "* ", "+ "))
            and body[-1].startswith("- ")
        ):
            body[-1] = f"{body[-1]} {stripped}"
        else:
            body.append(stripped)
    return "\n".join(body)


def bump_umbrel_release_notes(text: str, notes_body: str) -> str:
    """Replace the Umbrel listing's folded `releaseNotes` with `notes_body`.

    The store's packaging guidance asks for a folded scalar (`>-`), where one
    blank source line becomes one newline in the value: give each newline run
    one extra source line, so a paragraph break stays a paragraph break and
    the bullets keep their own lines instead of folding into one paragraph.
    An inline `releaseNotes:` field is refused rather than half-rewritten: the
    store never writes one, and rewriting only the header would leave the next
    indented line to merge into the new notes.
    """
    folded = re.sub(r"\n+", lambda run: "\n" * (len(run.group()) + 1), notes_body)
    indented = "\n".join(f"  {line}".rstrip() if line else "" for line in folded.split("\n"))
    block = f"releaseNotes: >-\n{indented}\n"
    updated, count = _UMBREL_RELEASE_NOTES_BLOCK_RE.subn(block, text, count=1)
    if count != 1:
        raise ValueError(
            "deathuman-baluffo/umbrel-app.yml has no releaseNotes block the bump can replace."
        )
    return updated


def bump_umbrel_compose(text: str, version: str) -> str:
    pattern = re.compile(
        r"(^[ \t]*image:[ \t]*[\"']?ghcr\.io/deathuman/baluffo:)"
        r"\d+\.\d+\.\d+([\"']?[ \t]*$)",
        re.MULTILINE,
    )
    updated, count = pattern.subn(rf"\g<1>{version}\g<2>", text, count=1)
    if count != 1:
        raise ValueError("deathuman-baluffo/docker-compose.yml has no pinned Baluffo image tag.")
    return updated


def main(argv: list[str] | None = None) -> int:
    ensure_required_python()
    parser = argparse.ArgumentParser(
        description="Bump the Baluffo version across release artifacts."
    )
    parser.add_argument("version")
    parser.add_argument("--date", default=_datetime.date.today().isoformat())
    parser.add_argument(
        "--dry-run", action="store_true", help="Print changes without writing files."
    )
    parser.add_argument(
        "--allow-drift",
        action="store_true",
        help="Bump even when the artifacts disagree, rewriting them all to the new version.",
    )
    args = parser.parse_args(argv)

    version = args.version.strip()
    if not VERSION_RE.match(version):
        print(f"error: version must look like X.Y.Z (got {version!r})", file=sys.stderr)
        return 2

    app_version_path = ROOT / "src" / "app_version.py"
    umbrel_app_path = ROOT / "deathuman-baluffo" / "umbrel-app.yml"
    compose_path = ROOT / "deathuman-baluffo" / "docker-compose.yml"
    changelog_path = ROOT / "docs" / "CHANGELOG.md"
    current_txt_path = ROOT / "dist" / "baluffo-ship" / "app" / "current.txt"

    current = APP_VERSION_RE.search(_read(app_version_path))
    current_version = current.group(1) if current else None

    drift = version_drift(read_declared_versions(ROOT))
    if drift:
        report_drift(drift, current_version)
        if not args.allow_drift:
            return 2

    if current_version == version:
        print(f"error: version is already {version}.", file=sys.stderr)
        return 2

    new_changelog, evicted_sections = clamp_changelog(
        bump_changelog(_read(changelog_path), version, args.date)
    )
    targets = [
        (app_version_path, bump_app_version(_read(app_version_path), version)),
        (changelog_path, new_changelog),
    ]
    if evicted_sections:
        archive_path = ROOT / CHANGELOG_ARCHIVE_RELATIVE_PATH
        archive_text = _read(archive_path) if archive_path.is_file() else _ARCHIVE_HEADER
        targets.append((archive_path, append_evicted_sections(archive_text, evicted_sections)))
    if umbrel_app_path.is_file():
        # One target owns the manifest, so an interrupted bump cannot leave the
        # new version beside the previous release's notes.
        umbrel_text = bump_umbrel_manifest(_read(umbrel_app_path), version)
        umbrel_text = bump_umbrel_release_notes(
            umbrel_text, render_umbrel_release_notes(new_changelog, version)
        )
        targets.append((umbrel_app_path, umbrel_text))
    if compose_path.is_file():
        targets.append((compose_path, bump_umbrel_compose(_read(compose_path), version)))
    if current_txt_path.is_file():
        # A clean checkout has not been packaged, so it has no `current.txt` to
        # move. Creating one would invent an artifact that
        # `read_declared_versions` deliberately ignores when it is absent.
        targets.append((current_txt_path, bump_current_txt(version)))

    # An evicted section can create docs/CHANGELOG-ARCHIVE.md, which has no
    # previous content to compare against.
    changed = [
        (path, new_text)
        for path, new_text in targets
        if not path.is_file() or _read(path) != new_text
    ]
    if not changed:
        print("nothing to change.")
        return 0

    for path, new_text in changed:
        print(f"{'[dry-run] would write' if args.dry_run else 'writing'} {path.relative_to(ROOT)}")
        if not args.dry_run:
            _write(path, new_text)

    if args.dry_run:
        return 0

    extract = ROOT / "scripts" / "extract_release_notes.py"
    if extract.exists():
        print(f"regenerating release-notes.md for {version}")
        subprocess.run([sys.executable, str(extract), "--version", version], check=True)

    print(f"bumped {current_version} -> {version}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
