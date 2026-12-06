"""Guardrails for locally-built release artifacts embedding the current version.

`dist/` is gitignored, so a fresh CI checkout has no artifacts and these checks
pass vacuously. On machines where a prior build left artifacts behind, a stale
artifact (built for an older `APP_VERSION`) is drift that must fail the gate so
a release cannot accidentally publish it.
"""

from __future__ import annotations

import json
import sys
import zipfile
from pathlib import Path

from src.app_version import APP_VERSION
from src.ship.desktop_update_manifest import (
    DESKTOP_UPDATE_MANIFEST_ASSET,
    DESKTOP_UPDATE_MANIFEST_ASSET_LINUX,
)

ROOT = Path(__file__).resolve().parents[2]

if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools.resolve_release_assets import channel_assets  # noqa: E402


def check_ship_bundle_embedded_version() -> list[str]:
    """Require `dist/baluffo-ship/app/current.txt` to match APP_VERSION when present."""
    current_path = ROOT / "dist" / "baluffo-ship" / "app" / "current.txt"
    if not current_path.is_file():
        return []
    embedded = current_path.read_text(encoding="utf-8").strip()
    if embedded == APP_VERSION:
        return []
    return [
        f"dist/baluffo-ship/app/current.txt embeds {embedded!r} but APP_VERSION is "
        f"{APP_VERSION!r}; rebuild the ship bundle with "
        f"`npm run build:ship-bundle -- --bundle-version {APP_VERSION}`."
    ]


def check_portable_zip_embedded_version() -> list[str]:
    """Require the current-version portable ZIP to embed a matching current.txt when present."""
    zip_path = ROOT / "dist" / channel_assets("windows", APP_VERSION)[0]
    if not zip_path.is_file():
        return []
    try:
        with zipfile.ZipFile(zip_path) as archive:
            embedded = archive.read("ship/app/current.txt").decode("utf-8", "replace").strip()
    except (KeyError, OSError, RuntimeError, zipfile.BadZipFile) as exc:
        return [f"{zip_path.name} is unreadable or missing ship/app/current.txt: {exc}"]
    if embedded == APP_VERSION:
        return []
    return [
        f"{zip_path.name} embeds current.txt {embedded!r} but "
        f"APP_VERSION is {APP_VERSION!r}; rebuild the portable EXE with "
        f"`npm run build:portable-exe -- --bundle-version {APP_VERSION}`."
    ]


def check_runtime_manifest_names_match_the_contract() -> list[str]:
    """The app looks the manifests up by the names compiled into it.

    ``src`` cannot import ``tools``, so the published names and the runtime
    constants are two copies: a contract rename that left them behind would publish
    a manifest the updater never searches for.
    """
    published = (channel_assets("windows", APP_VERSION)[2], channel_assets("linux", APP_VERSION)[1])
    runtime = (DESKTOP_UPDATE_MANIFEST_ASSET, DESKTOP_UPDATE_MANIFEST_ASSET_LINUX)
    if published != runtime:
        return [f"the release contract names {published} but the app looks up {runtime}."]
    return []


def check_desktop_update_manifest_version() -> list[str]:
    """Require the desktop update manifest to declare the current version when present."""
    manifest_path = ROOT / "dist" / channel_assets("windows", APP_VERSION)[2]
    if not manifest_path.is_file():
        return []
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        return [f"{manifest_path.name} is unreadable: {exc}"]
    version = str(manifest.get("version") or "").strip()
    if version == APP_VERSION:
        return []
    return [
        f"{manifest_path.name} declares version {version!r} but "
        f"APP_VERSION is {APP_VERSION!r}; rebuild the manifest for {APP_VERSION}."
    ]
