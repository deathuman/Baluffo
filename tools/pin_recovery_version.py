#!/usr/bin/env python3
"""Pin the app version and its release notes for a release recovery.

A recovery rebuilds an already published tag's missing assets from ``main``, so
the tree has to declare that tag's version: the build, its manifest, the
packaged smoke and the release-notes guardrail all compare against
``APP_VERSION``. This rewrites both the version and the tracked release-notes
artifact, in one place, so the two channel workflows cannot drift apart.

This is CI-only tooling, so it lives under ``tools/`` rather than ``scripts/``:
``scripts/`` is shipped in the container image and would trip the republish gate
on a version that is already published.

Usage:
  python tools/pin_recovery_version.py 0.3.071
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.bump_version import bump_app_version
from scripts.extract_release_notes import build_release_notes
from src.python_version_guard import ensure_required_python

APP_VERSION_PATH = ROOT / "src" / "app_version.py"
CHANGELOG_PATH = ROOT / "docs" / "CHANGELOG.md"
RELEASE_NOTES_PATH = ROOT / "release-notes.md"


def pin_recovery_version(
    version: str,
    *,
    app_version_path: Path = APP_VERSION_PATH,
    changelog_path: Path = CHANGELOG_PATH,
    release_notes_path: Path = RELEASE_NOTES_PATH,
) -> None:
    """Rewrite the tracked release notes and ``APP_VERSION`` to ``version``.

    The notes are extracted first: a version that is in neither the changelog
    nor its archive fails there, before the tree has been half-rewritten. An
    older published tag has usually left the clamped changelog, so the lookup
    falls back to the sibling ``CHANGELOG-ARCHIVE.md``. ``newline="\\n"`` keeps
    the repo's LF-only contract on a Windows runner. A leading ``v`` is accepted
    so a ``release_tag`` input can be passed directly.
    """
    version = version.strip().removeprefix("v")
    build_release_notes(changelog_path, version, release_notes_path)
    text = app_version_path.read_text(encoding="utf-8")
    app_version_path.write_text(bump_app_version(text, version), encoding="utf-8", newline="\n")


def main(argv: list[str] | None = None) -> int:
    ensure_required_python()
    parser = argparse.ArgumentParser(
        description="Pin the app version and release notes for a release recovery."
    )
    parser.add_argument("version", help="Published version to rebuild, for example 0.3.071")
    args = parser.parse_args(argv)
    version = str(args.version).strip()
    if not version:
        parser.error("version is required")
    pin_recovery_version(version)
    print(f"pinned the recovery to {version}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
