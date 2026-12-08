#!/usr/bin/env python3
"""Extract a versioned changelog section into a release-notes artifact.

The changelog is clamped to the most recent releases (currently five); sections
that fall out of it move to ``CHANGELOG-ARCHIVE.md``. A release recovery rebuilds
an older published tag, so the notes lookup falls back to that sibling archive
when the version is no longer in the live changelog.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_ARCHIVE_NAME = "CHANGELOG-ARCHIVE.md"
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.app_version import APP_VERSION
from src.python_version_guard import ensure_required_python


def extract_release_notes(changelog_text: str, version: str) -> str:
    lines = changelog_text.splitlines()
    version_heading_index = None
    version_heading = ""

    for index, line in enumerate(lines):
        stripped_line = line.strip()
        if stripped_line.startswith(f"## [{version}]"):
            version_heading_index = index
            version_heading = stripped_line
            break

    if version_heading_index is None:
        raise ValueError(f"Could not find a changelog section for version {version!r}.")

    end_index = len(lines)
    for index in range(version_heading_index + 1, len(lines)):
        if lines[index].startswith("## "):
            end_index = index
            break

    extracted = "\n".join(lines[version_heading_index:end_index]).rstrip()
    if not extracted:
        raise ValueError(f"Changelog section {version_heading!r} was empty.")
    return f"{extracted}\n"


def build_release_notes(
    changelog_path: Path,
    version: str,
    output_path: Path,
    *,
    archive_path: Path | None = None,
) -> Path:
    changelog_path = Path(changelog_path)
    release_notes = _release_notes_for(changelog_path, version, archive_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    # newline="\n" keeps the artifact LF on Windows; the repo is LF-only, and
    # release-notes.md is tracked, so a CRLF write shows up as spurious churn.
    output_path.write_text(release_notes, encoding="utf-8", newline="\n")
    return output_path


def _release_notes_for(changelog_path: Path, version: str, archive_path: Path | None) -> str:
    """The version's section from the live changelog, else from its archive."""
    changelog_text = changelog_path.read_text(encoding="utf-8")
    try:
        return extract_release_notes(changelog_text, version)
    except ValueError:
        archive = (
            Path(archive_path)
            if archive_path is not None
            else changelog_path.with_name(DEFAULT_ARCHIVE_NAME)
        )
        if not archive.is_file():
            raise
    try:
        return extract_release_notes(archive.read_text(encoding="utf-8"), version)
    except ValueError as exc:
        raise ValueError(f"{exc} Looked in {changelog_path.name} and {archive.name}.") from exc


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Extract release notes from docs/CHANGELOG.md.")
    parser.add_argument("--version", default=APP_VERSION)
    parser.add_argument("--changelog", default=str(ROOT / "docs" / "CHANGELOG.md"))
    parser.add_argument(
        "--archive",
        default="",
        help=(
            "Changelog archive for versions the live file no longer carries "
            "(default: CHANGELOG-ARCHIVE.md beside --changelog)"
        ),
    )
    parser.add_argument("--output", default="release-notes.md")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    ensure_required_python()
    args = parse_args(argv)
    output_path = build_release_notes(
        Path(args.changelog).expanduser().resolve(),
        str(args.version).strip(),
        Path(args.output).expanduser().resolve(),
        archive_path=(
            Path(args.archive).expanduser().resolve() if str(args.archive).strip() else None
        ),
    )
    print(str(output_path))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
