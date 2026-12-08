#!/usr/bin/env python3
"""Fail when a release tag and the tree's declared app version disagree.

A ``v*`` tag push does not pass ``--bundle-version``: both desktop channels
derive the asset version from the tag, while the built app reports the version
compiled into ``src/app_version.py``. A tag pushed on a tree that still declares
an older version therefore ships assets named for the tag whose binary reports
the old version -- the desktop updater and the release-notes guardrail then
disagree about what was released, and ``tools/verify_release.py`` only notices
after the assets are public.

CI-only tooling, so it lives under ``tools/`` rather than ``scripts/``: the
``scripts/`` tree is shipped in the container image, and a fix to this check must
not republish a container tag.

Usage:
  python tools/check_release_version.py --tag v0.3.077
  python tools/check_release_version.py --tag v0.3.070 --declared /tmp/app_version_at_tag.py

The workflow runs it with ``--declared``: the checker comes from the ref the
workflow runs on (where this tool exists), while the version has to come from the
release tag's tree (``git show <tag>:src/app_version.py``). An already-published
tag predates this tool, so running the tool from that tag cannot work.
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.app_version import APP_VERSION
from src.python_version_guard import ensure_required_python

_RELEASE_TAG_RE = re.compile(r"^v(\d+\.\d+\.\d+)$")
_APP_VERSION_RE = re.compile(r"""^APP_VERSION\s*=\s*["']([^"']+)["']""", re.MULTILINE)


def release_version_from_tag(tag: str) -> str:
    """Return ``0.3.077`` for ``v0.3.077``; anything else is not a release tag.

    The leading ``v`` is required: release tags are ``v*`` (that is what
    ``release.yml`` triggers on), so a bare semver is a mistyped input rather
    than a release tag and is refused here instead of failing later at
    ``git show``.
    """
    match = _RELEASE_TAG_RE.match(str(tag or "").strip())
    if match is None:
        raise ValueError(f"not a release tag: {tag!r} (expected v<major>.<minor>.<patch>)")
    return match.group(1)


def read_declared_version(path: Path) -> str:
    """Read ``APP_VERSION`` from an ``app_version.py`` without importing it."""
    try:
        text = Path(path).read_text(encoding="utf-8")
    except OSError as exc:
        raise ValueError(f"cannot read {path}: {exc}") from exc
    match = _APP_VERSION_RE.search(text)
    if match is None:
        raise ValueError(f"{path} declares no APP_VERSION")
    return match.group(1).strip()


def check_release_version(tag: str, *, app_version: str | None = None) -> str:
    """Return the tag's version when it matches ``app_version``, else raise."""
    version = release_version_from_tag(tag)
    declared = str(APP_VERSION if app_version is None else app_version).strip()
    if version != declared:
        raise ValueError(
            f"tag {tag!r} names version {version}, but the declared version is "
            f"{declared!r}; bump the version on the tagged commit "
            f"(scripts/bump_version.py {version}) instead of tagging a tree that "
            "builds a different version"
        )
    return version


def main(argv: list[str] | None = None) -> int:
    ensure_required_python()
    parser = argparse.ArgumentParser(
        description="Check a release tag against the version the tree declares."
    )
    parser.add_argument("--tag", required=True, help="Release tag, for example v0.3.077")
    parser.add_argument(
        "--declared",
        default="",
        help=(
            "app_version.py to read the declared version from "
            "(default: this tree's src/app_version.py)"
        ),
    )
    args = parser.parse_args(argv)
    try:
        declared = read_declared_version(Path(args.declared)) if args.declared else None
        version = check_release_version(args.tag, app_version=declared)
    except ValueError as exc:
        print(f"release tag check failed: {exc}", file=sys.stderr)
        return 1
    print(f"release tag {args.tag} matches APP_VERSION {version}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
