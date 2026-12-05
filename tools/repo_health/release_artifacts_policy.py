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


PRODUCER_ASSET_CONSUMERS = (
    ("scripts/build_portable_exe.py", ('channel_assets("windows"',)),
    ("scripts/build_ship_bundle.py", ('channel_assets("windows"',)),
    ("scripts/build_portable_linux.py", ('channel_assets("linux"',)),
    (
        "scripts/build_desktop_update_release.py",
        ('channel_assets("windows"', 'channel_assets("linux"'),
    ),
)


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


# Versioned asset names only: a producer may keep a marker such as
# `.baluffo-portable-build.json` beside the tree without naming a release file.
PRODUCER_ASSET_LITERALS = (
    "baluffo-portable-{",
    "baluffo-ship-{",
    "baluffo-desktop-update-manifest",
    "Baluffo-{",
)


def check_release_asset_producers_use_the_contract() -> list[str]:
    """Every producer must name its release asset from the shared contract.

    The publish workflows, the confirmation and `verify_release` already read the
    contract; a producer that keeps its own copy would still build the old name
    after a rename, so the workflow would upload a different file than it names.
    """
    messages: list[str] = []
    for relative_path, consumers in PRODUCER_ASSET_CONSUMERS:
        path = ROOT / relative_path
        if not path.is_file():
            messages.append(f"{relative_path} is missing; it must name a release asset.")
            continue
        text = path.read_text(encoding="utf-8")
        if "from tools.resolve_release_assets import channel_assets" not in text:
            messages.append(
                f"{relative_path} does not resolve its asset from the release contract."
            )
        for consumer in consumers:
            if consumer not in text:
                messages.append(f"{relative_path} does not name its asset with {consumer}.")
        for literal in PRODUCER_ASSET_LITERALS:
            if literal in text:
                messages.append(
                    f"{relative_path} still hardcodes the release asset name {literal}."
                )
    return messages


def check_build_linux_update_rehearsal_uses_the_contract() -> list[str]:
    """The AppImage rehearsal must name its second build from the contract.

    It hardcoded the AppImage name it builds and hands to the updater, so after a
    contract rename the rehearsal would update to a file the build never wrote.
    """
    workflow_path = ROOT / ".github" / "workflows" / "build-linux.yml"
    text = workflow_path.read_text(encoding="utf-8")
    messages: list[str] = []
    if (
        'python tools/resolve_release_assets.py --channel linux --version "$after_version"'
        not in text
    ):
        messages.append(
            "build-linux.yml resolves the rehearsal AppImage without the release contract."
        )
    if "Baluffo-${after_version}" in text:
        messages.append("build-linux.yml still hardcodes the rehearsal AppImage name.")
    return messages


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
