#!/usr/bin/env python3
"""Build a portable Windows executable wrapper around the Baluffo ship bundle."""

from __future__ import annotations

import argparse
import importlib.metadata
import importlib.util
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterator
from contextlib import contextmanager
from fnmatch import fnmatchcase
from pathlib import Path
from typing import IO
from zipfile import ZIP_DEFLATED, BadZipFile, ZipFile

ROOT = Path(__file__).resolve().parents[1]
DIST_DIR = ROOT / "dist" / "baluffo-portable"
LATEST_PORTABLE_DIR = ROOT / "_out" / "latest" / "build" / "portable"
BUILD_CACHE_ROOT = ROOT / "_out" / "portable-build-cache"
DEFAULT_EXE_NAME = "Baluffo"
DEFAULT_ICON_PATH = ROOT / "favicon.ico"
PORTABLE_BUILD_PROVENANCE_FILE = ".baluffo-portable-build.json"
CACHE_MANIFEST_FILE = "manifest.json"
CACHE_SCHEMA_VERSION = 2
DEFAULT_CACHE_RETAIN_ENTRIES = 5
PORTABLE_BUILD_LOCK_FILE = ".portable-build.lock"
DEFAULT_BUILD_LOCK_TIMEOUT_SECONDS = 1800.0
PUBLICATION_RENAME_ATTEMPTS = 5
PUBLICATION_RENAME_DELAY_SECONDS = 0.2
STALE_PUBLICATION_SIBLING_AGE_SECONDS = 3600.0
PORTABLE_BUILD_VERSION_ENV = "BALUFFO_PORTABLE_BUILD_VERSION"
PORTABLE_BUILD_CACHE_RETAIN_ENV = "BALUFFO_PORTABLE_BUILD_CACHE_RETAIN"
PLAYWRIGHT_BROWSER_NAME = "chromium-headless-shell"
PLAYWRIGHT_BROWSER_CACHE_PREFIX = "chromium_headless_shell"
PLAYWRIGHT_BROWSER_EXE_NAME = "chrome-headless-shell.exe"
PLAYWRIGHT_BROWSER_CACHE_IGNORE_PATTERNS = ("debug.log",)
# Runtime files the app writes into an extracted tree (the wrapped-key cache) must
# never ship: a smoke run regenerates them inside dist/baluffo-portable, so the
# release archive, its validation and every copy of the tree ignore the same
# generated files while the app's own file stays in place for the next run.
GENERATED_PAYLOAD_EXCLUSIONS = ("*.localkey.json",)
BUILD_INPUT_FILES = (
    "baluffo.config.json",
    "baluffo.config.local.json",
    "favicon.ico",
    "index.html",
    "jobs.html",
    "saved.html",
    "admin.html",
    "theme.js",
    "startup-probe.js",
    "desktop-probe-css.html",
    "desktop-probe.html",
    "desktop-probe-head.html",
    "desktop-probe-inline.html",
    "README.md",
    "package.json",
    "package-lock.json",
    "requirements-lock.txt",
    "docs/RELEASE.md",
    "docs/update-manifest.schema.json",
    "docs/desktop-update-manifest.schema.json",
    "packaging/README.md",
    "packaging/github-app-sync-config.template.json",
    "packaging/github-app-sync-config.json",
    "packaging/github-app-sync-config.localkey.json",
    "packaging/desktop-update-public-keys.json",
    "scripts/build_portable_exe.py",
    "scripts/build_ship_bundle.py",
    "scripts/build_frontend_runtime_config.py",
    "scripts/build_sync_app_config.py",
    # The desktop frontend is bundled by these two, and the exe/archive names
    # come from the release-asset contract. Omitting them let an edit to a
    # bundler or to the asset names reuse a cached EXE built by the old rule.
    "scripts/desktop_frontend_bundle.py",
    "scripts/build_desktop_frontend.mjs",
    "tools/resolve_release_assets.py",
    ".github/release-assets.json",
)
BUILD_INPUT_DIRS = (
    "src",
    "frontend",
    "probes",
    "styles",
    "data/contracts",
    "data/defaults",
)
BUILD_ENV_VALUE_NAMES = (
    "BALUFFO_SYNC_APP_CONFIG_PATH",
    "BALUFFO_SYNC_BUILD_APP_ID",
    "BALUFFO_SYNC_BUILD_INSTALLATION_ID",
    "BALUFFO_SYNC_BUILD_REPO",
    "BALUFFO_SYNC_BUILD_BRANCH",
    "BALUFFO_SYNC_BUILD_PATH",
    "BALUFFO_SYNC_BUILD_ALLOWED_REPO",
    "BALUFFO_SYNC_BUILD_ALLOWED_BRANCH",
    "BALUFFO_SYNC_BUILD_ALLOWED_PATH_PREFIX",
    "BALUFFO_SYNC_BUILD_PRIVATE_KEY_PATH",
    "BALUFFO_SYNC_BUILD_PRIVATE_KEY_PEM",
    "BALUFFO_SYNC_BUILD_KEY_DERIVATION",
    "BALUFFO_SYNC_BUILD_PASSPHRASE_ENV",
    "BALUFFO_SYNC_BUILD_EMBEDDED_KEY_HINT",
    "BALUFFO_SYNC_BUILD_EMBEDDED_KEY_VERSION",
    "BALUFFO_SYNC_BUILD_KEY_SALT",
    "BALUFFO_SYNC_KEY_PASSPHRASE",
    "BALUFFO_DESKTOP_UPDATE_PUBLIC_KEYS_JSON",
    "BALUFFO_DESKTOP_UPDATE_PUBLIC_KEYS_PATH",
    "BALUFFO_DESKTOP_UPDATE_REPO",
)
BUILD_ENV_FILE_VALUE_NAMES = (
    "BALUFFO_SYNC_APP_CONFIG_PATH",
    "BALUFFO_SYNC_BUILD_CONFIG_PATH",
    "BALUFFO_SYNC_BUILD_PRIVATE_KEY_PATH",
    "BALUFFO_DESKTOP_UPDATE_PUBLIC_KEYS_PATH",
)
PACKAGE_VERSION_NAMES = (
    "PyInstaller",
    "playwright",
    "pydantic",
    "scrapy",
    "scrapy-playwright",
    "twisted",
    "certifi",
)


def _available_metadata_packages(package_names: tuple[str, ...]) -> tuple[str, ...]:
    available: list[str] = []
    for package_name in package_names:
        try:
            importlib.metadata.version(package_name)
        except importlib.metadata.PackageNotFoundError:
            continue
        available.append(package_name)
    return tuple(available)


BUILD_SKIP_DIR_NAMES = {"__pycache__", ".pytest_cache", "node_modules"}
BUILD_SKIP_FILE_SUFFIXES = {".pyc", ".pyo"}
OPTIONAL_GITHUB_TLS_RUNTIME_PACKAGES = tuple(
    package_name
    for package_name in ("certifi",)
    if importlib.util.find_spec(package_name) is not None
)
STORAGE_RUNTIME_COLLECT_DATA_PACKAGES = ("src.storage",)
OPTIONAL_SCRAPY_RUNTIME_PACKAGES = tuple(
    package_name
    for package_name in (
        "scrapy",
        "scrapy_playwright",
        "twisted",
        "parsel",
        "w3lib",
        "queuelib",
        "itemadapter",
        "itemloaders",
        "cssselect",
        "protego",
        "service_identity",
        "pydispatch",
    )
    if importlib.util.find_spec(package_name) is not None
)
MAIN_RUNTIME_HIDDEN_IMPORTS = (
    "encodings.idna",
    "src.admin_bridge",
    "src.app_version",
    "src.baluffo_config",
    "src.contracts",
    "src.exceptions",
    "src.fetcher_metrics",
    "src.jobs_fetcher",
    "src.jobs_fetcher_registry",
    "src.local_data_store_attachments",
    "src.local_data_store_backup",
    "src.local_data_store_profiles",
    "src.local_data_store_saved_jobs",
    "src.local_data_store_shared",
    "src.local_data_store_tracking",
    "src.local_data_store",
    "src.pipeline_io",
    "src.shared",
    "src.shared.github_https",
    "src.shared.regex",
    "src.shared.tls_https",
    "src.shared.utils",
    "src.ship.migrations",
    "src.ship.desktop_update",
    "src.ship.desktop_updater",
    "src.ship.runtime_launcher",
    "src.ship.startup_profile",
    "src.ship.update_manager",
    "src.source_discovery",
    "src.source_registry",
    "src.source_sync_config",
    "src.source_sync_crypto",
    "src.source_sync_runtime",
    "src.source_sync_snapshot",
    "src.source_sync",
    *OPTIONAL_GITHUB_TLS_RUNTIME_PACKAGES,
    *OPTIONAL_SCRAPY_RUNTIME_PACKAGES,
    "sqlite3",
    "tkinter",
    "tkinter.ttk",
)
MAIN_RUNTIME_COLLECT_DATA_PACKAGES = (
    # `tldextract` loads its bundled public-suffix snapshot (`.tld_set_snapshot`) from the
    # package directory. PyInstaller does not bundle a package's data files unless asked, so
    # without this the frozen app raises `[Errno 2] No such file or directory:
    # '...\\_internal\\tldextract\\.tld_set_snapshot'` on every `is_rebrand` call, which is the
    # redirect classifier's rebrand path. Measured on the 2026-10-12 portable run: 491 rows
    # failed this way and 2,187 reported "no jobs extracted from source pages". A dev checkout
    # has the snapshot beside the site-packages module, so the defect is invisible without a
    # frozen build.
    "tldextract",
    *OPTIONAL_GITHUB_TLS_RUNTIME_PACKAGES,
    *STORAGE_RUNTIME_COLLECT_DATA_PACKAGES,
)
MAIN_RUNTIME_COLLECT_ALL_PACKAGES = tuple(
    package_name
    for package_name in OPTIONAL_SCRAPY_RUNTIME_PACKAGES
    if package_name not in {"twisted", "queuelib"}
)
SCRAPY_VERSION_METADATA_PACKAGES = (
    "lxml",
    "cssselect",
    "parsel",
    "w3lib",
    "Twisted",
    "cryptography",
)
MAIN_RUNTIME_COPY_METADATA_PACKAGES = _available_metadata_packages(SCRAPY_VERSION_METADATA_PACKAGES)
# PyInstaller's broad Scrapy/Twisted collection otherwise walks test-only dependency
# trees and reports missing optional test plugins; keep runtime packages, exclude tests.
MAIN_RUNTIME_EXCLUDED_MODULES = (
    "twisted.trial.test",
    "twisted.trial._dist.test",
    "twisted.test",
    "twisted.internet.test",
    "twisted.python.test",
    "twisted.protocols.test",
    "twisted.conch.test",
    "twisted.application.test",
    "twisted.web.test",
    "twisted.words.test",
    "twisted._threads.test",
    "queuelib.tests",
    "pytest",
    "_pytest",
    "hypothesis",
    "hypothesis.strategies",
    "pydantic.v1._hypothesis_plugin",
    "hamcrest",
    # PyInstaller's hook-setuptools adds a `pyi_rth_setuptools` runtime hook that imports
    # `setuptools` (and `_distutils_hack`) before the entry script runs. Nothing in this
    # bundle imports either one; the hook is the only importer in the graph, so it is a
    # self-feeding import chain that costs ~110 ms of the packaged bridge child's 220 ms
    # spawn window (frozen boot: 187 ms -> 77 ms measured on 2026-10-18). Leaving the
    # modules out makes PyInstaller skip the hook entirely. Python 3.13 has no stdlib
    # `distutils`, and no runtime dependency here imports it.
    "setuptools",
    "_distutils_hack",
)
UPDATER_HELPER_HIDDEN_IMPORTS = (
    "encodings.idna",
    "src.shared.github_https",
    "src.shared.tls_https",
    *OPTIONAL_GITHUB_TLS_RUNTIME_PACKAGES,
    "tkinter",
    "tkinter.ttk",
)
UPDATER_HELPER_COLLECT_DATA_PACKAGES = OPTIONAL_GITHUB_TLS_RUNTIME_PACKAGES
# The desktop_app facade statically imports both platform modules; PyInstaller
# must bundle them or the packaged EXE crashes at startup. Kept as a build-time
# constant so the frozen-bundle validation below and the regression tests share
# one contract.
REQUIRED_FROZEN_DESKTOP_MODULES = (
    "src.ship.desktop_app._windows",
    "src.ship.desktop_app._linux",
)
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.build_ship_bundle import DEFAULT_BUNDLE_VERSION, build_bundle
from src.python_version_guard import ensure_required_python
from src.shared.hashing import sha256_bytes, sha256_file
from src.ship.update_manager_paths import REQUIRED_VERSION_FILES
from tools.resolve_release_assets import channel_assets


def _sha256_bytes(payload: bytes) -> str:
    return sha256_bytes(payload)


def _sha256_text(text: str) -> str:
    return _sha256_bytes(str(text).encode("utf-8", errors="surrogatepass"))


def _sha256_file(path: Path) -> str:
    return sha256_file(path)


def _relative_key(path: Path) -> str:
    resolved = Path(path).expanduser().resolve()
    try:
        return resolved.relative_to(ROOT).as_posix()
    except ValueError:
        return resolved.name


def _iter_build_input_paths() -> list[Path]:
    paths: list[Path] = []
    seen: set[Path] = set()

    def add(candidate: Path) -> None:
        try:
            resolved = candidate.expanduser().resolve()
        except OSError:
            return
        if resolved in seen or not resolved.is_file():
            return
        seen.add(resolved)
        paths.append(resolved)

    for rel_path in BUILD_INPUT_FILES:
        add(ROOT / rel_path)
    for rel_dir in BUILD_INPUT_DIRS:
        root_dir = ROOT / rel_dir
        if not root_dir.is_dir():
            continue
        for path in root_dir.rglob("*"):
            if not path.is_file():
                continue
            parts = set(path.parts)
            if parts.intersection(BUILD_SKIP_DIR_NAMES):
                continue
            if path.suffix.lower() in BUILD_SKIP_FILE_SUFFIXES:
                continue
            add(path)
    return sorted(paths, key=_relative_key)


def _safe_package_version(package_name: str) -> str:
    try:
        return importlib.metadata.version(package_name)
    except importlib.metadata.PackageNotFoundError:
        return ""


def _installed_playwright_browser_revision() -> str:
    try:
        import playwright

        browsers_json = (
            Path(playwright.__file__).resolve().parent / "driver" / "package" / "browsers.json"
        )
        payload = json.loads(browsers_json.read_text(encoding="utf-8"))
    except Exception:
        return ""
    browsers = payload.get("browsers") if isinstance(payload, dict) else None
    if not isinstance(browsers, list):
        return ""
    for browser in browsers:
        if isinstance(browser, dict) and browser.get("name") == PLAYWRIGHT_BROWSER_NAME:
            return str(browser.get("revision") or "").strip()
    return ""


def _git_remote_digest() -> str:
    try:
        result = subprocess.run(
            ["git", "remote", "get-url", "origin"],
            cwd=ROOT,
            check=False,
            capture_output=True,
            text=True,
        )
    except OSError:
        return ""
    if result.returncode != 0:
        return ""
    return _sha256_text(str(result.stdout or "").strip())


def _env_digests(env: dict[str, str] | None = None) -> dict[str, dict[str, str | bool]]:
    env_map = env if env is not None else os.environ
    rows: dict[str, dict[str, str | bool]] = {}
    for name in sorted(set(BUILD_ENV_VALUE_NAMES).union(BUILD_ENV_FILE_VALUE_NAMES)):
        raw_value = str(env_map.get(name) or "")
        row: dict[str, str | bool] = {
            "present": bool(raw_value),
            "valueSha256": _sha256_text(raw_value) if raw_value else "",
        }
        if name in BUILD_ENV_FILE_VALUE_NAMES and raw_value:
            candidate = Path(raw_value).expanduser()
            try:
                resolved = candidate.resolve()
                row["filePresent"] = resolved.is_file()
                row["fileSha256"] = _sha256_file(resolved) if resolved.is_file() else ""
            except OSError:
                row["filePresent"] = False
                row["fileSha256"] = ""
        rows[name] = row
    return rows


def _file_digests() -> list[dict[str, str]]:
    rows: list[dict[str, str]] = []
    for path in _iter_build_input_paths():
        rows.append({"path": _relative_key(path), "sha256": _sha256_file(path)})
    return rows


def portable_build_fingerprint(
    *,
    version: str,
    exe_name: str = DEFAULT_EXE_NAME,
    icon_path: Path | None = None,
    env: dict[str, str] | None = None,
) -> dict[str, object]:
    resolved_icon = Path(icon_path or DEFAULT_ICON_PATH).expanduser().resolve()
    inputs: dict[str, object] = {
        "schemaVersion": CACHE_SCHEMA_VERSION,
        "bundleVersion": str(version or DEFAULT_BUNDLE_VERSION).strip(),
        "exeName": str(exe_name or DEFAULT_EXE_NAME).strip(),
        "icon": {
            "present": resolved_icon.is_file(),
            "sha256": _sha256_file(resolved_icon) if resolved_icon.is_file() else "",
            "suffix": resolved_icon.suffix.lower(),
        },
        "python": {
            "version": sys.version,
            "executableName": Path(sys.executable).name,
            "platform": sys.platform,
        },
        "packages": {name: _safe_package_version(name) for name in PACKAGE_VERSION_NAMES},
        "playwrightBrowserRevision": _installed_playwright_browser_revision(),
        "gitRemoteSha256": _git_remote_digest(),
        "pyinstaller": {
            "hiddenImports": list(MAIN_RUNTIME_HIDDEN_IMPORTS),
            "collectData": list(MAIN_RUNTIME_COLLECT_DATA_PACKAGES),
            "collectAll": list(MAIN_RUNTIME_COLLECT_ALL_PACKAGES),
            "copyMetadata": list(MAIN_RUNTIME_COPY_METADATA_PACKAGES),
            "excludedModules": list(MAIN_RUNTIME_EXCLUDED_MODULES),
            "updaterHiddenImports": list(UPDATER_HELPER_HIDDEN_IMPORTS),
            "updaterCollectData": list(UPDATER_HELPER_COLLECT_DATA_PACKAGES),
        },
        "envDigests": _env_digests(env),
        "files": _file_digests(),
    }
    fingerprint = _sha256_text(json.dumps(inputs, sort_keys=True, separators=(",", ":")))
    return {"fingerprint": fingerprint, "inputs": inputs}


def _cache_entry_dir(fingerprint: str, cache_root: Path = BUILD_CACHE_ROOT) -> Path:
    return Path(cache_root).expanduser().resolve() / str(fingerprint)


def _cache_portable_dir(fingerprint: str, cache_root: Path = BUILD_CACHE_ROOT) -> Path:
    return _cache_entry_dir(fingerprint, cache_root) / "portable"


def _is_portable_cache_entry(path: Path) -> bool:
    name = str(path.name or "")
    return bool(path.is_dir() and len(name) == 64 and all(ch in "0123456789abcdef" for ch in name))


def _cache_entry_sort_key(path: Path) -> float:
    manifest_path = path / CACHE_MANIFEST_FILE
    try:
        return manifest_path.stat().st_mtime
    except OSError:
        try:
            return path.stat().st_mtime
        except OSError:
            return 0.0


def _prune_portable_build_cache(
    *,
    cache_root: Path = BUILD_CACHE_ROOT,
    retain_entries: int = DEFAULT_CACHE_RETAIN_ENTRIES,
    keep_fingerprints: tuple[str, ...] = (),
) -> list[Path]:
    retain_count = max(0, int(retain_entries or 0))
    if retain_count <= 0:
        return []
    root = Path(cache_root).expanduser().resolve()
    if not root.is_dir():
        return []
    keep_names = {str(fingerprint) for fingerprint in keep_fingerprints if fingerprint}
    entries = sorted(
        (entry for entry in root.iterdir() if _is_portable_cache_entry(entry)),
        key=_cache_entry_sort_key,
        reverse=True,
    )
    retained: set[str] = set(keep_names)
    for entry in entries:
        if len(retained) >= retain_count:
            break
        retained.add(entry.name)
    removed: list[Path] = []
    for entry in entries:
        if entry.name in retained:
            continue
        _remove_path_with_retry(entry)
        removed.append(entry)
    return removed


def _remove_path_with_retry(path: Path) -> None:
    if not path.exists():
        return
    last_error: Exception | None = None
    removal_path = path
    for _ in range(10):
        try:
            if removal_path == path:
                stale_path = path.with_name(f"{path.name}.delete-{os.getpid()}-{time.time_ns()}")
                path.replace(stale_path)
                removal_path = stale_path
            if removal_path.is_dir():
                shutil.rmtree(removal_path)
            else:
                removal_path.unlink()
            last_error = None
            break
        except PermissionError as exc:
            last_error = exc
            time.sleep(0.25)
    if removal_path.exists():
        raise RuntimeError(f"Could not clear path due to a file lock: {path}") from last_error


PYINSTALLER_SCRATCH_DIR_NAMES = (
    ".pyinstaller-work",
    ".pyinstaller-spec",
    ".pyinstaller-helper-work",
    ".pyinstaller-helper-spec",
)


def cleanup_pyinstaller_scratch(output_dir: Path) -> list[Path]:
    """Remove the PyInstaller work and spec folders a successful build leaves beside it."""
    parent = Path(output_dir).expanduser().resolve().parent
    removed: list[Path] = []
    for name in PYINSTALLER_SCRATCH_DIR_NAMES:
        target = parent / name
        if not target.exists():
            continue
        _remove_path_with_retry(target)
        removed.append(target)
    return removed


def _prune_old_portable_archives(archive_path: Path) -> list[Path]:
    """Keep only the just-validated portable archive; remove older version zips."""
    resolved = Path(archive_path).expanduser().resolve()
    removed: list[Path] = []
    for candidate in sorted(resolved.parent.glob("baluffo-portable-*.zip")):
        if candidate.name == resolved.name:
            continue
        _remove_path_with_retry(candidate)
        removed.append(candidate)
    return removed


def _staging_sibling(target: Path) -> Path:
    """Unique hidden sibling path used to stage a publication beside its destination."""
    resolved = Path(target).expanduser().resolve()
    return resolved.with_name(f".{resolved.name}.tmp-{os.getpid()}-{time.time_ns()}")


def _clear_stale_publication_siblings(target: Path, *, suffix: str) -> None:
    """Remove old ``.<name>.<suffix>-*`` siblings an interrupted build left behind.

    Only old siblings are removed: a live build's staging tree is seconds old, and
    deleting it would corrupt that build. The age check keeps this safe even when a
    publication happens outside :func:`portable_build_lock`. ``previous`` siblings
    are only swept once the destination is live again, because an absent
    destination plus a ``previous`` sibling is the state a crash mid-swap leaves.
    """
    resolved = Path(target).expanduser().resolve()
    if not resolved.parent.is_dir():
        return
    cutoff = time.time() - STALE_PUBLICATION_SIBLING_AGE_SECONDS
    for sibling in resolved.parent.glob(f".{resolved.name}.{suffix}-*"):
        try:
            if sibling.stat().st_mtime > cutoff:
                continue
            _remove_path_with_retry(sibling)
        except (OSError, RuntimeError):
            continue


def _rename_with_retry(source: Path, target: Path) -> None:
    last_error: Exception | None = None
    for attempt in range(PUBLICATION_RENAME_ATTEMPTS):
        try:
            source.replace(target)
            return
        except PermissionError as exc:
            last_error = exc
            time.sleep(PUBLICATION_RENAME_DELAY_SECONDS * (attempt + 1))
    raise RuntimeError(
        f"Could not publish {target} from {source}; the destination is locked "
        f"(close whatever is using it and retry): {last_error}"
    ) from last_error


def _sibling_mtime(path: Path) -> float:
    try:
        return path.stat().st_mtime
    except OSError:
        return 0.0


def _recover_interrupted_publication(target: Path) -> None:
    """Restore a previous artifact a crash left beside an absent destination.

    Directory publication renames the old tree aside before renaming the new tree
    in. A crash between those two renames leaves the destination absent and the
    complete old tree in a ``.previous-*`` sibling; restoring it here means the next
    build replaces a usable artifact instead of publishing beside a hole.
    """
    if target.exists() or target.is_symlink() or not target.parent.is_dir():
        return
    candidates = [
        sibling for sibling in target.parent.glob(f".{target.name}.previous-*") if sibling.is_dir()
    ]
    if not candidates:
        return
    _rename_with_retry(max(candidates, key=_sibling_mtime), target)
    print(f"Recovered previous artifact after an interrupted publication: {target}")


def _publish_path(source: Path, target: Path) -> None:
    """Publish ``source`` at ``target`` without exposing a partial artifact.

    A file is renamed straight over its destination, which is one atomic replace. A
    directory cannot be renamed over an existing directory on Windows, so the
    previous tree is first renamed aside, the new tree is renamed in, and only then is
    the previous tree deleted. The destination is never truncated or half-copied: it
    is either the complete old artifact or the complete new one, except for the two
    metadata-only renames themselves (microseconds), and a crash in that window is
    restored from the ``previous`` sibling by the next publication of that artifact.
    """
    resolved_source = Path(source).expanduser().resolve()
    resolved_target = Path(target).expanduser().resolve()
    if resolved_source == resolved_target:
        return
    if not resolved_source.exists():
        raise RuntimeError(f"Publication source is missing: {resolved_source}")
    resolved_target.parent.mkdir(parents=True, exist_ok=True)
    _recover_interrupted_publication(resolved_target)
    if resolved_source.is_file():
        _rename_with_retry(resolved_source, resolved_target)
        return
    previous: Path | None = None
    if resolved_target.exists() or resolved_target.is_symlink():
        previous = resolved_target.with_name(
            f".{resolved_target.name}.previous-{os.getpid()}-{time.time_ns()}"
        )
        _rename_with_retry(resolved_target, previous)
    try:
        _rename_with_retry(resolved_source, resolved_target)
    except BaseException:
        if previous is not None and not (resolved_target.exists() or resolved_target.is_symlink()):
            try:
                previous.replace(resolved_target)
            except OSError as exc:
                print(
                    f"Warning: could not restore previous artifact {resolved_target}: {exc}",
                    file=sys.stderr,
                )
        raise
    if previous is not None:
        try:
            _remove_path_with_retry(previous)
        except RuntimeError as exc:
            print(
                f"Warning: could not remove superseded artifact {previous}: {exc}",
                file=sys.stderr,
            )
    _clear_stale_publication_siblings(resolved_target, suffix="previous")


@contextmanager
def _staged_publication(target: Path) -> Iterator[Path]:
    """Yield a staging sibling for ``target`` and publish it if the block succeeds.

    Every publication path stages, validates, then publishes through this one
    contract, so none of them can leak a multi-hundred-megabyte staging tree or
    publish a copy it never checked.
    """
    resolved_target = Path(target).expanduser().resolve()
    # Sweep before creating this publication's own staging tree: an aged sibling
    # sweep after it exists could delete the tree this block is about to publish.
    _clear_stale_publication_siblings(resolved_target, suffix="tmp")
    staging = _staging_sibling(resolved_target)
    _remove_path_with_retry(staging)
    try:
        yield staging
        _publish_path(staging, resolved_target)
    finally:
        if staging.exists():
            try:
                _remove_path_with_retry(staging)
            except RuntimeError as exc:
                # Reporting this instead of raising keeps the body's real failure
                # visible; the published artifact is already in place or untouched.
                print(
                    f"Warning: could not remove staging tree {staging}: {exc}",
                    file=sys.stderr,
                )


def _copy_portable_tree(source: Path, target: Path, *, exe_name: str = DEFAULT_EXE_NAME) -> None:
    """Copy a portable tree into place, validating the copy before it is published."""
    resolved_source = Path(source).expanduser().resolve()
    resolved_target = Path(target).expanduser().resolve()
    if resolved_source == resolved_target:
        return
    with _staged_publication(resolved_target) as staging:
        shutil.copytree(resolved_source, staging, ignore=_generated_payload_ignore)
        if not _portable_tree_valid(staging, exe_name=exe_name):
            raise RuntimeError(
                f"Copied portable tree failed validation before publication: {staging}"
            )


def _portable_tree_valid(portable_root: Path, *, exe_name: str = DEFAULT_EXE_NAME) -> bool:
    root = Path(portable_root).expanduser().resolve()
    if not (root / f"{exe_name}.exe").is_file():
        return False
    if not (root / "BaluffoUpdater.exe").is_file():
        return False
    if not (root / "ship").is_dir():
        return False
    try:
        validate_playwright_browser_payload(root)
    except RuntimeError:
        return False
    return True


def _cache_entry_dir_valid(
    entry: Path, *, fingerprint: str, exe_name: str = DEFAULT_EXE_NAME
) -> bool:
    resolved = Path(entry).expanduser().resolve()
    manifest_path = resolved / CACHE_MANIFEST_FILE
    portable = resolved / "portable"
    if not manifest_path.is_file() or not portable.is_dir():
        return False
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return False
    if str(manifest.get("fingerprint") or "") != str(fingerprint):
        return False
    return _portable_tree_valid(portable, exe_name=exe_name)


def _cache_entry_valid(
    *,
    fingerprint: str,
    cache_root: Path = BUILD_CACHE_ROOT,
    exe_name: str = DEFAULT_EXE_NAME,
) -> bool:
    return _cache_entry_dir_valid(
        _cache_entry_dir(fingerprint, cache_root),
        fingerprint=fingerprint,
        exe_name=exe_name,
    )


def portable_build_provenance_path(portable_root: Path) -> Path:
    return Path(portable_root).expanduser().resolve() / PORTABLE_BUILD_PROVENANCE_FILE


def read_portable_build_provenance(portable_root: Path) -> dict[str, object]:
    path = portable_build_provenance_path(portable_root)
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    return payload if isinstance(payload, dict) else {}


def _write_portable_build_provenance(
    portable_root: Path,
    *,
    fingerprint: str,
    version: str,
    exe_name: str,
    cache_status: str,
) -> dict[str, object]:
    payload: dict[str, object] = {
        "schemaVersion": CACHE_SCHEMA_VERSION,
        "fingerprint": str(fingerprint),
        "bundleVersion": str(version),
        "exeName": str(exe_name),
        "cacheStatus": str(cache_status),
        "generatedAt": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    portable_build_provenance_path(portable_root).write_text(
        json.dumps(payload, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return payload


def _store_cache_entry(
    output_dir: Path,
    *,
    fingerprint_payload: dict[str, object],
    cache_root: Path = BUILD_CACHE_ROOT,
    exe_name: str = DEFAULT_EXE_NAME,
) -> Path:
    fingerprint = str(fingerprint_payload["fingerprint"])
    if not _portable_tree_valid(output_dir, exe_name=exe_name):
        raise RuntimeError(f"Portable build is incomplete; refusing to cache: {output_dir}")
    entry = _cache_entry_dir(fingerprint, cache_root)
    with _staged_publication(entry) as staging:
        staging.mkdir(parents=True, exist_ok=True)
        shutil.copytree(
            Path(output_dir).expanduser().resolve(),
            staging / "portable",
            ignore=_generated_payload_ignore,
        )
        manifest = {
            "schemaVersion": CACHE_SCHEMA_VERSION,
            "fingerprint": fingerprint,
            "createdAt": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "inputs": fingerprint_payload.get("inputs") or {},
        }
        (staging / CACHE_MANIFEST_FILE).write_text(
            json.dumps(manifest, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        if not _cache_entry_dir_valid(staging, fingerprint=fingerprint, exe_name=exe_name):
            raise RuntimeError(f"Staged portable build cache entry failed validation: {staging}")
    if not _cache_entry_valid(fingerprint=fingerprint, cache_root=cache_root, exe_name=exe_name):
        raise RuntimeError(f"Published portable build cache entry failed validation: {entry}")
    return entry


def portable_build_status(
    portable_root: Path,
    *,
    version: str = DEFAULT_BUNDLE_VERSION,
    exe_name: str = DEFAULT_EXE_NAME,
    icon_path: Path | None = None,
    env: dict[str, str] | None = None,
) -> dict[str, object]:
    resolved_root = Path(portable_root).expanduser().resolve()
    fingerprint_payload = portable_build_fingerprint(
        version=version,
        exe_name=exe_name,
        icon_path=icon_path or DEFAULT_ICON_PATH,
        env=env,
    )
    expected = str(fingerprint_payload["fingerprint"])
    provenance = read_portable_build_provenance(resolved_root)
    actual = str(provenance.get("fingerprint") or "")
    exe_missing = not (resolved_root / f"{exe_name}.exe").is_file()
    tree_valid = bool(not exe_missing and _portable_tree_valid(resolved_root, exe_name=exe_name))
    fresh = bool(tree_valid and actual and actual == expected)
    if exe_missing:
        status = "missing"
    elif not tree_valid:
        status = "unusable"
    elif not actual:
        status = "unproven"
    elif actual != expected:
        status = "stale"
    else:
        status = "fresh"
    return {
        "fresh": fresh,
        "status": status,
        "expectedFingerprint": expected,
        "actualFingerprint": actual,
        "provenance": provenance,
    }


def _playwright_browser_cache_candidates() -> list[Path]:
    candidates: list[Path] = []
    env_path = str(os.environ.get("PLAYWRIGHT_BROWSERS_PATH") or "").strip()
    if env_path and env_path != "0":
        candidates.append(Path(env_path).expanduser())
    local_app_data = str(os.environ.get("LOCALAPPDATA") or "").strip()
    if local_app_data:
        candidates.append(Path(local_app_data) / "ms-playwright")
    candidates.append(Path.home() / "AppData" / "Local" / "ms-playwright")
    try:
        import playwright

        package_cache = (
            Path(playwright.__file__).resolve().parent / "driver" / "package" / ".local-browsers"
        )
        candidates.append(package_cache)
    except Exception:
        pass

    out: list[Path] = []
    seen: set[Path] = set()
    for candidate in candidates:
        resolved = candidate.expanduser().resolve()
        if resolved in seen:
            continue
        seen.add(resolved)
        out.append(resolved)
    return out


def _playwright_package_dir(output_dir: Path) -> Path:
    return output_dir / "_internal" / "playwright" / "driver" / "package"


def _required_playwright_browser_cache_name(package_dir: Path) -> str:
    browsers_json = package_dir / "browsers.json"
    if not browsers_json.is_file():
        raise RuntimeError(f"Packaged Playwright browsers.json missing: {browsers_json}")
    try:
        payload = json.loads(browsers_json.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError(
            f"Could not read packaged Playwright browsers.json: {browsers_json}"
        ) from exc
    browsers = payload.get("browsers") if isinstance(payload, dict) else None
    if not isinstance(browsers, list):
        raise RuntimeError(
            f"Packaged Playwright browsers.json has no browsers list: {browsers_json}"
        )
    for browser in browsers:
        if not isinstance(browser, dict) or browser.get("name") != PLAYWRIGHT_BROWSER_NAME:
            continue
        revision = str(browser.get("revision") or "").strip()
        if not revision:
            raise RuntimeError(
                f"Packaged Playwright {PLAYWRIGHT_BROWSER_NAME} entry has no revision: "
                f"{browsers_json}"
            )
        return f"{PLAYWRIGHT_BROWSER_CACHE_PREFIX}-{revision}"
    raise RuntimeError(
        f"Packaged Playwright browsers.json has no {PLAYWRIGHT_BROWSER_NAME} entry: {browsers_json}"
    )


def _has_chromium_headless_shell(
    cache_dir: Path, *, required_browser_cache_name: str | None = None
) -> bool:
    if not cache_dir.is_dir():
        return False
    candidates = (
        [cache_dir / required_browser_cache_name]
        if required_browser_cache_name
        else [
            child
            for child in cache_dir.iterdir()
            if child.is_dir() and child.name.startswith(f"{PLAYWRIGHT_BROWSER_CACHE_PREFIX}-")
        ]
    )
    for child in candidates:
        if child.is_dir() and any(child.rglob(PLAYWRIGHT_BROWSER_EXE_NAME)):
            return True
    return False


def resolve_playwright_browser_cache(required_browser_cache_name: str | None = None) -> Path | None:
    for candidate in _playwright_browser_cache_candidates():
        if _has_chromium_headless_shell(
            candidate, required_browser_cache_name=required_browser_cache_name
        ):
            return candidate
    return None


def copy_playwright_browser_cache(
    output_dir: Path, *, source_cache: Path | None = None
) -> Path | None:
    package_dir = _playwright_package_dir(output_dir)
    if not package_dir.is_dir():
        raise RuntimeError(f"Packaged Playwright driver directory missing: {package_dir}")
    required_browser_cache_name = _required_playwright_browser_cache_name(package_dir)
    cache = (
        Path(source_cache).expanduser().resolve()
        if source_cache
        else resolve_playwright_browser_cache(required_browser_cache_name)
    )
    if cache is None or not _has_chromium_headless_shell(
        cache, required_browser_cache_name=required_browser_cache_name
    ):
        searched = ", ".join(str(path) for path in _playwright_browser_cache_candidates())
        raise RuntimeError(
            "Portable build requires the packaged Playwright Chromium Headless Shell "
            f"browser cache entry {required_browser_cache_name}. "
            f"Could not find it in: {searched}. "
            "Run `python -m playwright install chromium` and rebuild."
        )
    target = package_dir / ".local-browsers"
    if target.exists():
        shutil.rmtree(target)
    target.mkdir(parents=True, exist_ok=True)
    shutil.copytree(
        cache / required_browser_cache_name,
        target / required_browser_cache_name,
        ignore=shutil.ignore_patterns(*PLAYWRIGHT_BROWSER_CACHE_IGNORE_PATTERNS),
    )
    validate_playwright_browser_payload(output_dir)
    return target


def _copy_tree_contents(src: Path, dst: Path) -> None:
    dst.mkdir(parents=True, exist_ok=True)
    for item in src.iterdir():
        target = dst / item.name
        if item.is_dir():
            if target.exists():
                shutil.rmtree(target)
            shutil.copytree(item, target)
        else:
            shutil.copy2(item, target)


def resolve_icon_path(icon_arg: str = "") -> Path:
    if str(icon_arg or "").strip():
        icon_path = Path(icon_arg).expanduser().resolve()
        if not icon_path.exists():
            raise RuntimeError(f"Icon file not found: {icon_path}")
        return icon_path
    if not DEFAULT_ICON_PATH.exists():
        raise RuntimeError(f"Default icon file not found: {DEFAULT_ICON_PATH}")
    return DEFAULT_ICON_PATH


def build_portable_layout(output_dir: Path, version: str) -> Path:
    # A crashed swap can leave a full portable tree beside the output directory, and
    # a rebuild never publishes through _publish_path for that path. The age-guarded
    # sweep removes that dead weight without touching a live build's staging tree.
    for suffix in ("tmp", "previous"):
        _clear_stale_publication_siblings(output_dir, suffix=suffix)
    if output_dir.exists():
        _remove_path_with_retry(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    build_bundle(output_dir / "ship", version)
    return output_dir


def run_pyinstaller(
    output_dir: Path, *, exe_name: str, icon_path: Path, bundle_version: str
) -> Path:
    pyinstaller_dist = output_dir.parent / ".pyinstaller-dist"
    pyinstaller_work = output_dir.parent / ".pyinstaller-work"
    pyinstaller_spec = output_dir.parent / ".pyinstaller-spec"
    for path in (pyinstaller_dist, pyinstaller_work, pyinstaller_spec):
        if path.exists():
            shutil.rmtree(path)
        path.mkdir(parents=True, exist_ok=True)
    command = [
        sys.executable,
        "-m",
        "PyInstaller",
        "--noconfirm",
        "--clean",
        "--onedir",
        "--windowed",
        "--name",
        exe_name,
        "--icon",
        str(icon_path),
        "--distpath",
        str(pyinstaller_dist),
        "--workpath",
        str(pyinstaller_work),
        "--specpath",
        str(pyinstaller_spec),
    ]
    for module_name in MAIN_RUNTIME_HIDDEN_IMPORTS:
        command.extend(["--hidden-import", module_name])
    for package_name in MAIN_RUNTIME_COLLECT_DATA_PACKAGES:
        command.extend(["--collect-data", package_name])
    for package_name in MAIN_RUNTIME_COLLECT_ALL_PACKAGES:
        command.extend(["--collect-all", package_name])
    for package_name in MAIN_RUNTIME_COPY_METADATA_PACKAGES:
        command.extend(["--copy-metadata", package_name])
    for module_name in MAIN_RUNTIME_EXCLUDED_MODULES:
        command.extend(["--exclude-module", module_name])
    ship_version_dir = output_dir / "ship" / "app" / "versions" / bundle_version
    for rel in REQUIRED_VERSION_FILES:
        src_file = (ship_version_dir / rel).resolve()
        if not src_file.is_file():
            raise RuntimeError(f"Portable build cannot embed missing ship file: {src_file}")
        data_dest = "baluffo_embed/src" if rel.startswith("src/") else "baluffo_embed"
        command.extend(["--add-data", f"{src_file}{os.pathsep}{data_dest}"])
    # Ship desktop app is a package; PyInstaller needs a real script entrypoint.
    command.append(str(ROOT / "src" / "ship" / "desktop_app" / "__main__.py"))
    subprocess.run(command, check=True, cwd=str(ROOT))
    built_dir = pyinstaller_dist / exe_name
    if not built_dir.exists():
        raise RuntimeError(f"PyInstaller output not found: {built_dir}")
    _copy_tree_contents(built_dir, output_dir)
    copy_playwright_browser_cache(output_dir)
    exe_path = output_dir / f"{exe_name}.exe"
    if not exe_path.exists():
        raise RuntimeError(f"Portable executable not found: {exe_path}")
    return exe_path


def read_frozen_pyz_modules(exe_path: Path) -> set[str]:
    """Return the pure-Python module names embedded in a PyInstaller EXE's PYZ.

    PyInstaller 6.x onedir builds embed the module archive inside the bootloader
    executable itself rather than as a separate ``.pkg``/``.pyz`` file; the
    layout is pinned by requirements.txt.
    """
    from PyInstaller.archive.readers import CArchiveReader, ZlibArchiveReader

    resolved = Path(exe_path).expanduser().resolve()
    archive = CArchiveReader(str(resolved))
    if "PYZ.pyz" not in archive.toc:
        raise RuntimeError(
            f"Bundled executable {resolved} has no PYZ.pyz entry; "
            "PyInstaller archive layout may have changed."
        )
    pyz_data = archive.extract("PYZ.pyz")
    fd, temp_name = tempfile.mkstemp(prefix="baluffo-frozen-", suffix=".pyz")
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(pyz_data)
        return set(ZlibArchiveReader(temp_name).toc)
    finally:
        try:
            os.unlink(temp_name)
        except OSError:
            pass


def validate_frozen_desktop_platform_modules(exe_path: Path) -> None:
    """Fail fast when a frozen EXE bundle is missing desktop platform modules.

    The desktop_app facade statically imports both platform modules; if that
    contract regresses to a dynamic importlib dispatch, PyInstaller cannot see
    the inactive module and the packaged EXE crashes at startup with
    ModuleNotFoundError. The portable build calls this right after PyInstaller
    (and on cache hits) so ``npm run verify`` aborts at the PortableEXE stage
    instead of after the long test suites.
    """
    frozen_modules = read_frozen_pyz_modules(exe_path)
    missing = [
        module_name
        for module_name in REQUIRED_FROZEN_DESKTOP_MODULES
        if module_name not in frozen_modules
    ]
    if missing:
        raise RuntimeError(
            "Frozen EXE bundle is missing required desktop platform modules: "
            f"{missing}. The desktop_app facade must statically import both "
            "_windows and _linux so PyInstaller bundles them."
        )


def run_helper_pyinstaller(output_dir: Path, *, icon_path: Path) -> Path:
    helper_dist = output_dir.parent / ".pyinstaller-helper-dist"
    helper_work = output_dir.parent / ".pyinstaller-helper-work"
    helper_spec = output_dir.parent / ".pyinstaller-helper-spec"
    for path in (helper_dist, helper_work, helper_spec):
        if path.exists():
            shutil.rmtree(path)
        path.mkdir(parents=True, exist_ok=True)
    command = [
        sys.executable,
        "-m",
        "PyInstaller",
        "--noconfirm",
        "--clean",
        "--onefile",
        "--windowed",
        "--name",
        "BaluffoUpdater",
        "--icon",
        str(icon_path),
        "--distpath",
        str(helper_dist),
        "--workpath",
        str(helper_work),
        "--specpath",
        str(helper_spec),
    ]
    for module_name in UPDATER_HELPER_HIDDEN_IMPORTS:
        command.extend(["--hidden-import", module_name])
    for package_name in UPDATER_HELPER_COLLECT_DATA_PACKAGES:
        command.extend(["--collect-data", package_name])
    command.append(str(ROOT / "src" / "ship" / "desktop_updater.py"))
    subprocess.run(command, check=True, cwd=str(ROOT))
    helper_exe = helper_dist / "BaluffoUpdater.exe"
    if not helper_exe.exists():
        raise RuntimeError(f"Updater helper executable not found: {helper_exe}")
    target = output_dir / "BaluffoUpdater.exe"
    shutil.copy2(helper_exe, target)
    return target


def _is_generated_payload_excluded(rel_path: str) -> bool:
    """Return whether a generated runtime file must stay out of the payload.

    The match is on the file name, so the class of generated runtime files is
    excluded wherever the app writes it, not only under ``packaging/``.
    """
    name = rel_path.rsplit("/", 1)[-1]
    return any(fnmatchcase(name, pattern) for pattern in GENERATED_PAYLOAD_EXCLUSIONS)


def _generated_payload_ignore(_directory: str, names: list[str]) -> set[str]:
    """Return the generated runtime files a tree copy must leave behind."""
    return {name for name in names if _is_generated_payload_excluded(name)}


def _portable_zip_entries(output_dir: Path) -> set[str]:
    root = Path(output_dir).expanduser().resolve()
    entries: set[str] = set()
    for path in root.rglob("*"):
        rel = path.relative_to(root).as_posix()
        if path.is_dir():
            entries.add(f"{rel}/")
        elif not _is_generated_payload_excluded(rel):
            entries.add(rel)
    return entries


def validate_portable_zip(archive_path: Path, *, output_dir: Path) -> None:
    """Re-read a written archive and check it carries exactly the payload it should."""
    archive = Path(archive_path).expanduser().resolve()
    if not archive.is_file() or archive.stat().st_size <= 0:
        raise RuntimeError(f"Portable archive is missing or empty: {archive}")
    expected = _portable_zip_entries(output_dir)
    try:
        with ZipFile(archive, "r") as zip_file:
            names = set(zip_file.namelist())
            corrupt_entry = zip_file.testzip()
    except (OSError, BadZipFile) as exc:
        raise RuntimeError(f"Portable archive is not a readable ZIP: {archive}") from exc
    if corrupt_entry is not None:
        raise RuntimeError(f"Portable archive contains a corrupt entry {corrupt_entry}: {archive}")
    missing = sorted(expected - names)
    unexpected = sorted(names - expected)
    if missing or unexpected:
        raise RuntimeError(
            f"Portable archive contents do not match {output_dir}: "
            f"missing={missing[:5]}, unexpected={unexpected[:5]}"
        )


def create_zip(output_dir: Path, *, version: str, exe_name: str = DEFAULT_EXE_NAME) -> Path:
    """Write the release archive, replacing the previous one only once it validates.

    Direct callers must hold :func:`portable_build_lock`; the CLI holds it for the
    whole build in ``main()``.
    """
    resolved_output = Path(output_dir).expanduser().resolve()
    validate_playwright_browser_payload(resolved_output)
    if not _portable_tree_valid(resolved_output, exe_name=exe_name):
        raise RuntimeError(
            f"Portable build is incomplete; refusing to create an archive: {resolved_output}"
        )
    archive_path = resolved_output.parent / channel_assets("windows", version)[0]
    with _staged_publication(archive_path) as staging:
        with ZipFile(staging, "w", compression=ZIP_DEFLATED, compresslevel=9) as zip_file:
            for path in sorted(resolved_output.rglob("*")):
                rel = path.relative_to(resolved_output).as_posix()
                if _is_generated_payload_excluded(rel):
                    continue
                if path.is_dir():
                    zip_file.write(path, f"{rel}/")
                else:
                    zip_file.write(path, rel)
        validate_portable_zip(staging, output_dir=resolved_output)
    removed = _prune_old_portable_archives(archive_path)
    if removed:
        print(f"Old portable archives removed: {len(removed)}")
    return archive_path


def validate_playwright_browser_payload(output_dir: Path) -> None:
    package_dir = _playwright_package_dir(output_dir)
    if not package_dir.is_dir():
        return
    required_browser_cache_name = _required_playwright_browser_cache_name(package_dir)
    local_browsers = package_dir / ".local-browsers"
    if not local_browsers.is_dir():
        raise RuntimeError(f"Portable Playwright browser payload missing: {local_browsers}")
    unexpected = sorted(
        child.name
        for child in local_browsers.iterdir()
        if child.name != required_browser_cache_name
    )
    if unexpected:
        raise RuntimeError(
            "Portable Playwright browser payload must contain only "
            f"{required_browser_cache_name}; found unexpected entries: {', '.join(unexpected)}"
        )
    ignored = sorted(
        {
            path.relative_to(local_browsers).as_posix()
            for pattern in PLAYWRIGHT_BROWSER_CACHE_IGNORE_PATTERNS
            for path in local_browsers.rglob(pattern)
            if path.is_file()
        }
    )
    if ignored:
        raise RuntimeError(
            "Portable Playwright browser payload must not contain generated "
            f"{', '.join(PLAYWRIGHT_BROWSER_CACHE_IGNORE_PATTERNS)} files: "
            f"{', '.join(ignored)}"
        )
    if not _has_chromium_headless_shell(
        local_browsers, required_browser_cache_name=required_browser_cache_name
    ):
        raise RuntimeError(
            "Portable Playwright browser payload is missing "
            f"{required_browser_cache_name}/{PLAYWRIGHT_BROWSER_EXE_NAME}"
        )


def mirror_latest_portable(
    output_dir: Path,
    latest_dir: Path = LATEST_PORTABLE_DIR,
    *,
    exe_name: str = DEFAULT_EXE_NAME,
) -> Path:
    """Mirror the successful portable output to the familiar latest artifact path.

    Direct callers must hold :func:`portable_build_lock`; the CLI holds it for the
    whole build in ``main()``.
    """
    source = Path(output_dir).expanduser().resolve()
    target = Path(latest_dir).expanduser().resolve()
    if not (source / f"{exe_name}.exe").is_file():
        raise RuntimeError(f"Portable executable missing; refusing latest mirror: {source}")
    validate_playwright_browser_payload(source)
    if source == target:
        return target
    _copy_portable_tree(source, target, exe_name=exe_name)
    if not _portable_tree_valid(target, exe_name=exe_name):
        raise RuntimeError(f"Latest portable mirror failed validation after publication: {target}")
    return target


def portable_build_lock_path(cache_root: Path = BUILD_CACHE_ROOT) -> Path:
    return Path(cache_root).expanduser().resolve() / PORTABLE_BUILD_LOCK_FILE


def _build_lock_owner_path(path: Path) -> Path:
    return path.with_name(f"{path.name}.owner")


def _write_build_lock_owner(path: Path) -> None:
    payload = {
        "pid": os.getpid(),
        "startedAt": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    try:
        _build_lock_owner_path(path).write_text(
            json.dumps(payload, sort_keys=True) + "\n", encoding="utf-8"
        )
    except OSError:
        # Diagnostics only: losing the holder note must not fail the build.
        return


def _describe_build_lock_owner(path: Path) -> str:
    try:
        payload = json.loads(_build_lock_owner_path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return ""
    if not isinstance(payload, dict):
        return ""
    parts = [
        f"{key}={payload[key]}"
        for key in ("pid", "startedAt")
        if str(payload.get(key) or "").strip()
    ]
    return ", ".join(parts)


def _remove_build_lock_owner(path: Path) -> None:
    try:
        _build_lock_owner_path(path).unlink()
    except OSError:
        return


def _try_acquire_build_lock(handle: IO[bytes]) -> bool:
    if sys.platform == "win32":
        import msvcrt

        handle.seek(0)
        try:
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError:
            return False
        return True
    import fcntl

    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        return False
    return True


def _release_build_lock(handle: IO[bytes]) -> None:
    try:
        if sys.platform == "win32":
            import msvcrt

            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
    except OSError:
        # Closing the handle releases the lock even when the explicit unlock fails.
        return


@contextmanager
def portable_build_lock(
    *,
    lock_path: Path | None = None,
    timeout_seconds: float | None = None,
) -> Iterator[Path]:
    """Hold the exclusive portable-build lock for one whole build.

    ``dist/``, the content-addressed cache, the release ZIP, and the latest mirror
    are shared paths: two builds at once would interleave their staging trees and
    could publish one build's files over another's. The lock is an OS file lock, so
    a crashed build releases it with its process instead of leaving a stale marker
    that blocks every later build. It is keyed to the cache root, so every build
    that writes the same output directory must use the same cache root.
    """
    path = Path(lock_path or portable_build_lock_path()).expanduser().resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    # Append mode never truncates: when two first-ever builds race to create the
    # lock file, both open it, and the loser must not wipe the byte the winner has
    # already locked (a truncating open raises PermissionError there instead of
    # waiting for the lock).
    handle = path.open("a+b")
    try:
        if path.stat().st_size == 0:
            handle.write(b"\0")
            handle.flush()
        timeout = max(
            0.0,
            float(
                DEFAULT_BUILD_LOCK_TIMEOUT_SECONDS if timeout_seconds is None else timeout_seconds
            ),
        )
        deadline = time.monotonic() + timeout
        announced = False
        while not _try_acquire_build_lock(handle):
            if not announced:
                holder = _describe_build_lock_owner(path)
                detail = f" ({holder})" if holder else ""
                print(
                    f"Waiting for another portable build to finish{detail}...",
                    file=sys.stderr,
                )
                announced = True
            if time.monotonic() >= deadline:
                holder = _describe_build_lock_owner(path)
                detail = f" ({holder})" if holder else ""
                raise RuntimeError(
                    f"Another portable build is already running{detail}; "
                    f"waited {timeout:.0f}s for {path}. Stop that build and retry."
                )
            time.sleep(0.1)
        _write_build_lock_owner(path)
        try:
            yield path
        finally:
            _remove_build_lock_owner(path)
            _release_build_lock(handle)
    finally:
        handle.close()


def build_or_reuse_portable(
    *,
    output_dir: Path,
    version: str,
    exe_name: str,
    icon_path: Path,
    force: bool = False,
    cache_root: Path = BUILD_CACHE_ROOT,
    cache_retain_entries: int = DEFAULT_CACHE_RETAIN_ENTRIES,
) -> tuple[Path, Path, dict[str, object]]:
    """Build the portable app, holding the build lock for the cache writes.

    The lock is not re-entrant: callers must not wrap this in
    :func:`portable_build_lock`, because the second acquisition would wait for the
    first to release. Use ``main()`` (or ``_build_or_reuse_portable``) when the
    caller already holds it.
    """
    with portable_build_lock(lock_path=portable_build_lock_path(cache_root)):
        return _build_or_reuse_portable(
            output_dir=output_dir,
            version=version,
            exe_name=exe_name,
            icon_path=icon_path,
            force=force,
            cache_root=cache_root,
            cache_retain_entries=cache_retain_entries,
        )


def _build_or_reuse_portable(
    *,
    output_dir: Path,
    version: str,
    exe_name: str,
    icon_path: Path,
    force: bool = False,
    cache_root: Path = BUILD_CACHE_ROOT,
    cache_retain_entries: int = DEFAULT_CACHE_RETAIN_ENTRIES,
) -> tuple[Path, Path, dict[str, object]]:
    fingerprint_payload = portable_build_fingerprint(
        version=version,
        exe_name=exe_name,
        icon_path=icon_path,
    )
    fingerprint = str(fingerprint_payload["fingerprint"])
    cache_hit = (not force) and _cache_entry_valid(
        fingerprint=fingerprint,
        cache_root=cache_root,
        exe_name=exe_name,
    )
    if cache_hit:
        cache_portable = _cache_portable_dir(fingerprint, cache_root)
        _copy_portable_tree(cache_portable, output_dir, exe_name=exe_name)
        provenance = _write_portable_build_provenance(
            output_dir,
            fingerprint=fingerprint,
            version=version,
            exe_name=exe_name,
            cache_status="hit",
        )
        print(f"Portable build cache hit: {fingerprint}")
        removed_entries = _prune_portable_build_cache(
            cache_root=cache_root,
            retain_entries=cache_retain_entries,
            keep_fingerprints=(fingerprint,),
        )
        if removed_entries:
            print(f"Portable build cache pruned: {len(removed_entries)} old entrie(s)")
        exe_path = output_dir / f"{exe_name}.exe"
        validate_frozen_desktop_platform_modules(exe_path)
        return exe_path, output_dir / "BaluffoUpdater.exe", provenance

    portable_root = build_portable_layout(output_dir, version)
    exe_path = run_pyinstaller(
        portable_root,
        exe_name=exe_name,
        icon_path=icon_path,
        bundle_version=version,
    )
    validate_frozen_desktop_platform_modules(exe_path)
    helper_path = run_helper_pyinstaller(portable_root, icon_path=icon_path)
    provenance = _write_portable_build_provenance(
        portable_root,
        fingerprint=fingerprint,
        version=version,
        exe_name=exe_name,
        cache_status="force-rebuild" if force else "miss",
    )
    _store_cache_entry(
        portable_root,
        fingerprint_payload=fingerprint_payload,
        cache_root=cache_root,
        exe_name=exe_name,
    )
    print(f"Portable build cache stored: {fingerprint}")
    removed_entries = _prune_portable_build_cache(
        cache_root=cache_root,
        retain_entries=cache_retain_entries,
        keep_fingerprints=(fingerprint,),
    )
    if removed_entries:
        print(f"Portable build cache pruned: {len(removed_entries)} old entrie(s)")
    removed_scratch = cleanup_pyinstaller_scratch(portable_root)
    if removed_scratch:
        print(f"PyInstaller scratch removed: {len(removed_scratch)} folder(s)")
    return exe_path, helper_path, provenance


def _resolve_cache_retain_entries(cli_value: int | None, env: dict[str, str] | None = None) -> int:
    if cli_value is not None:
        return max(0, int(cli_value))
    env_map = env if env is not None else os.environ
    raw = str(env_map.get(PORTABLE_BUILD_CACHE_RETAIN_ENV) or "").strip()
    if raw:
        try:
            return max(0, int(raw))
        except ValueError:
            raise RuntimeError(
                f"{PORTABLE_BUILD_CACHE_RETAIN_ENV} must be a non-negative integer."
            ) from None
    return DEFAULT_CACHE_RETAIN_ENTRIES


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build dist/baluffo-portable executable wrapper.")
    parser.add_argument("--output-dir", default=str(DIST_DIR))
    parser.add_argument("--bundle-version", default=DEFAULT_BUNDLE_VERSION)
    parser.add_argument("--exe-name", default=DEFAULT_EXE_NAME)
    parser.add_argument("--icon", default="")
    parser.add_argument("--skip-zip", action="store_true")
    parser.add_argument("--skip-latest-mirror", action="store_true")
    parser.add_argument("--force", action="store_true", help="Bypass the portable build cache.")
    parser.add_argument(
        "--cache-retain",
        type=int,
        default=None,
        help=(
            "Keep this many content-addressed portable build cache entries after the build "
            f"(default: ${PORTABLE_BUILD_CACHE_RETAIN_ENV} or {DEFAULT_CACHE_RETAIN_ENTRIES}; "
            "0 disables pruning)."
        ),
    )
    return parser.parse_args()


def main() -> int:
    ensure_required_python()
    args = parse_args()
    output_dir = Path(args.output_dir).expanduser().resolve()
    version = str(args.bundle_version).strip() or DEFAULT_BUNDLE_VERSION
    exe_name = str(args.exe_name).strip() or DEFAULT_EXE_NAME
    icon_path = resolve_icon_path(str(args.icon or ""))
    with portable_build_lock():
        exe_path, helper_path, provenance = _build_or_reuse_portable(
            output_dir=output_dir,
            version=version,
            exe_name=exe_name,
            icon_path=icon_path,
            force=bool(args.force),
            cache_retain_entries=_resolve_cache_retain_entries(args.cache_retain),
        )
        print(f"Portable executable ready: {exe_path}")
        print(f"Updater helper ready: {helper_path}")
        print(f"Ship bundle root: {output_dir / 'ship'}")
        print(f"Executable icon: {icon_path}")
        print(f"Portable build fingerprint: {provenance.get('fingerprint')}")
        print(f"Portable build cache status: {provenance.get('cacheStatus')}")
        if not args.skip_zip:
            archive = create_zip(output_dir, version=version, exe_name=exe_name)
            print(f"Portable archive: {archive}")
        if not args.skip_latest_mirror:
            latest_path = mirror_latest_portable(output_dir, exe_name=exe_name)
            print(f"Latest portable mirror: {latest_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
