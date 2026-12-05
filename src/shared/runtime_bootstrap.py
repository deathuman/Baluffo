"""Locate the version tree that installed Scrapy sources run from.

The desktop app's child-script mode runs a shipped script from
``<runtime root>/src``, and the app's runtime root is the version directory
``current.txt`` names. Two callers need that root: the frozen jobs adapter
starts from an installed ``src`` tree, and the packaged first-run lane starts
from the executable directory and only *finds* the tree the app runs. This leaf
owns both derivations and the layout they share, so the tree those scripts run
from is described once. It does not own the directory name itself: the updater
composes the same ``runtime-bootstrap`` segment from its own constants because
it must not depend on the tree it repairs.
"""

from __future__ import annotations

from functools import cmp_to_key
from pathlib import Path

from src.baluffo_version import compare_baluffo_versions

RUNTIME_BOOTSTRAP_PARTS = ("ship", "app", "runtime-bootstrap")
SHIPPED_RUNNER_SCRIPT = "scrapers/runner.py"

# The pointer and version directory the app itself resolves. They are spelled here
# rather than imported from ``src.ship`` so this shared leaf stays free of the app
# package; the unpacked bundle's ``ship/app`` tree is what they belong to.
CURRENT_VERSION_FILE = "current.txt"
VERSIONS_DIR_NAME = "versions"


def runtime_root_for_source(src_root: Path) -> Path:
    """Return the runtime root that contains an installed ``src`` tree."""
    return Path(src_root).expanduser().resolve().parent


def adapter_source_root(module_file: Path) -> Path:
    """Return the installed ``src`` tree a jobs adapter module file lives under."""
    return Path(module_file).expanduser().resolve().parents[2]


def adapter_runner_path(module_file: Path) -> Path:
    """Return the shipped Scrapy runner a jobs adapter module file runs."""
    return adapter_source_root(module_file) / SHIPPED_RUNNER_SCRIPT


def _ships_runner(root: Path) -> bool:
    return (root / "src" / SHIPPED_RUNNER_SCRIPT).is_file()


def _active_version_root(app_root: Path) -> Path | None:
    """The version tree ``current.txt`` names, when it ships the runner."""
    try:
        current = (app_root / CURRENT_VERSION_FILE).read_text(encoding="utf-8").strip()
    except (OSError, UnicodeDecodeError):
        # A pointer that cannot be decoded names no tree; the newest shipped tree wins.
        return None
    if not current:
        return None
    active_root = app_root / VERSIONS_DIR_NAME / current
    return active_root if _ships_runner(active_root) else None


def _newest_version_root(app_root: Path) -> Path | None:
    """The newest version tree that ships the runner, by the shipped comparator."""
    versions_root = app_root / VERSIONS_DIR_NAME
    if not versions_root.is_dir():
        return None
    shipped_versions = sorted(
        (
            path.parents[2].name
            for path in versions_root.glob(f"*/src/{SHIPPED_RUNNER_SCRIPT}")
            if path.is_file()
        ),
        key=cmp_to_key(compare_baluffo_versions),
    )
    if not shipped_versions:
        return None
    return versions_root / shipped_versions[-1]


def resolve_runtime_bootstrap_root(exe_path: Path) -> Path | None:
    """Find the runtime root the app's child-script mode runs.

    The tree ``current.txt`` names wins, because that is the tree the app spawns;
    the newest version that ships the runner covers a bundle whose pointer cannot
    be read. ``ship/app/runtime-bootstrap`` is deliberately *not* a root: it is the
    repair source for the files a version health check owns, and running it would
    execute a tree the app never uses. ``None`` means the bundle ships no version
    tree at all.
    """
    exe_dir = Path(exe_path).expanduser().resolve().parent
    app_root = exe_dir.joinpath(*RUNTIME_BOOTSTRAP_PARTS).parent
    return _active_version_root(app_root) or _newest_version_root(app_root)
