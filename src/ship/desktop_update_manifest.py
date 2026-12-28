"""Pure desktop update manifest helpers and shared update constants.

This module is safe for build tooling: it imports only the standard library,
shared GitHub HTTPS naming, and optional cryptography, and callers import
`src.ship.desktop_update_manifest` directly.
"""

from __future__ import annotations

import base64
import json
from typing import Any

from src.shared.github_https import GITHUB_CA_BUNDLE_ENV

try:
    from cryptography.hazmat.primitives.asymmetric.ed25519 import (
        Ed25519PrivateKey as _Ed25519SigningClass,
    )
    from cryptography.hazmat.primitives.asymmetric.ed25519 import (
        Ed25519PublicKey as _Ed25519VerifierClass,
    )
except ImportError:
    Ed25519SigningClass: Any = None
    Ed25519VerifierClass: Any = None
else:
    Ed25519SigningClass = _Ed25519SigningClass
    Ed25519VerifierClass = _Ed25519VerifierClass


DESKTOP_UPDATE_SCHEMA_VERSION = 1
DESKTOP_UPDATE_MANIFEST_ASSET = "baluffo-desktop-update-manifest.json"
# A build only installs the artifact its platform can replace -- a portable ZIP
# directory on Windows, a single AppImage on Linux -- so each release carries one
# signed manifest per platform instead of one manifest describing both.
DESKTOP_UPDATE_MANIFEST_ASSET_LINUX = "baluffo-desktop-update-manifest-linux.json"
DESKTOP_UPDATE_CHANNEL = "stable"
DESKTOP_UPDATER_VERSION = "2.0.1"
PUBLIC_KEYS_FILE = "desktop-update-public-keys.json"
DESKTOP_UPDATE_HELPER_NAME = "BaluffoUpdater.exe"
DESKTOP_UPDATE_HELPER_NAME_LINUX = "baluffo-updater"
DEFAULT_RELEASE_CHECK_THROTTLE_SECONDS = 6 * 60 * 60
DOWNLOAD_CHUNK_SIZE = 1024 * 256
GITHUB_API_BASE = "https://api.github.com"
GITHUB_API_BASE_ENV = "BALUFFO_DESKTOP_UPDATE_GITHUB_API_BASE"
DESKTOP_UPDATE_CA_BUNDLE_ENV = "BALUFFO_DESKTOP_UPDATE_CA_BUNDLE"
INSTALL_STATE_FILE = "install-state.json"
INSTALL_PLAN_FILE = "install-plan.json"
MANIFEST_CACHE_FILE = "manifest-cache.json"
SUCCESS_MARKER_FILE = "post-install-success.json"
HANDOFF_REQUEST_FILE = "handoff-requested.json"
HANDOFF_DIAGNOSTICS_FILE = "handoff-diagnostics.json"
REPAIR_PLAN_FILE = "repair-plan.json"
REPAIR_REQUEST_FILE = "repair-requested.json"
HELPER_STDOUT_LOG_FILE = "desktop-updater-helper.stdout.log"
HELPER_STDERR_LOG_FILE = "desktop-updater-helper.stderr.log"
HELPER_DIAGNOSTICS_LOG_FILE = "desktop-updater-helper.diagnostics.jsonl"
HELPER_RUNTIME_TMP_ROOT_NAME = "BaluffoUpdaterRuntime"
DESKTOP_UPDATE_CONFIG_FILE = "desktop-update-config.json"
USER_AGENT = f"BaluffoDesktopUpdater/{DESKTOP_UPDATER_VERSION}"
ATOMIC_WRITE_RETRY_ATTEMPTS = 20
ATOMIC_WRITE_RETRY_BASE_DELAY_S = 0.05
ATOMIC_WRITE_RETRY_MAX_DELAY_S = 0.5
INSTALL_STATE_STAGE_DEFAULTS = {
    "handoff_requested": "preparing",
    "waiting_for_exit": "waiting_for_exit",
    "installing": "installing",
    "verifying": "verifying",
    "installed": "installed",
    "failed": "failed",
}
INSTALL_STAGE_LABELS = {
    "idle": "",
    "preparing": "Preparing update",
    "waiting_for_exit": "Closing Baluffo",
    "extracting": "Installing update",
    "snapshotting": "Installing update",
    "backup": "Installing update",
    "replacing": "Installing update",
    "migrating": "Installing update",
    "relaunching": "Restarting Baluffo",
    "verifying": "Restarting Baluffo",
    "recovering": "Installing update",
    "rolling_back": "Installing update",
    "rollback_failed": "Update repair required",
    "installed": "",
    "failed": "",
}
# A failed rollback is terminal until an operator repairs the install: retrying
# would replace the snapshot kept for that repair.
TERMINAL_INSTALL_STAGES = frozenset({"rollback_failed"})
INSTALL_STATES_PRESERVING_DOWNLOADED_ARTIFACT = frozenset(
    {
        "handoff_requested",
        "waiting_for_exit",
        "installing",
        "verifying",
        "installed",
        "failed",
    }
)
HANDOFF_PENDING_INSTALL_STATES = frozenset({"handoff_requested", "waiting_for_exit"})


def sort_json(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: sort_json(value[key]) for key in sorted(value)}
    if isinstance(value, list):
        return [sort_json(item) for item in value]
    return value


def canonical_manifest_bytes(manifest: dict[str, Any]) -> bytes:
    payload = {key: value for key, value in dict(manifest).items() if key != "signature"}
    canonical = sort_json(payload)
    return json.dumps(canonical, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def sign_manifest(
    manifest: dict[str, Any],
    private_key_bytes: bytes,
    *,
    private_key_cls: Any | None = None,
) -> str:
    key_cls = Ed25519SigningClass if private_key_cls is None else private_key_cls
    if key_cls is None:
        raise RuntimeError("Ed25519 signing is unavailable in this runtime.")
    key = key_cls.from_private_bytes(private_key_bytes)
    signature = key.sign(canonical_manifest_bytes(manifest))
    return base64.b64encode(signature).decode("ascii")


def verify_manifest_signature(
    manifest: dict[str, Any],
    *,
    public_keys: dict[str, bytes],
    public_key_cls: Any | None = None,
) -> None:
    key_cls = Ed25519VerifierClass if public_key_cls is None else public_key_cls
    if key_cls is None:
        raise RuntimeError("Ed25519 verification is unavailable in this runtime.")
    key_id = str(manifest.get("key_id") or "").strip()
    if not key_id:
        raise ValueError("Desktop manifest key_id is required.")
    public_key_bytes = public_keys.get(key_id)
    if not public_key_bytes:
        raise ValueError(f"Desktop manifest key_id is unknown: {key_id}")
    signature_b64 = str(manifest.get("signature") or "").strip()
    if not signature_b64:
        raise ValueError("Desktop manifest signature is required.")
    signature = base64.b64decode(signature_b64)
    public_key = key_cls.from_public_bytes(public_key_bytes)
    public_key.verify(signature, canonical_manifest_bytes(manifest))


__all__ = [
    "ATOMIC_WRITE_RETRY_ATTEMPTS",
    "ATOMIC_WRITE_RETRY_BASE_DELAY_S",
    "ATOMIC_WRITE_RETRY_MAX_DELAY_S",
    "DEFAULT_RELEASE_CHECK_THROTTLE_SECONDS",
    "DESKTOP_UPDATE_CA_BUNDLE_ENV",
    "DESKTOP_UPDATE_CHANNEL",
    "DESKTOP_UPDATE_CONFIG_FILE",
    "DESKTOP_UPDATE_HELPER_NAME",
    "DESKTOP_UPDATE_HELPER_NAME_LINUX",
    "DESKTOP_UPDATE_MANIFEST_ASSET",
    "DESKTOP_UPDATE_MANIFEST_ASSET_LINUX",
    "DESKTOP_UPDATE_SCHEMA_VERSION",
    "DESKTOP_UPDATER_VERSION",
    "DOWNLOAD_CHUNK_SIZE",
    "Ed25519SigningClass",
    "Ed25519VerifierClass",
    "GITHUB_API_BASE",
    "GITHUB_API_BASE_ENV",
    "GITHUB_CA_BUNDLE_ENV",
    "HANDOFF_DIAGNOSTICS_FILE",
    "HANDOFF_PENDING_INSTALL_STATES",
    "HANDOFF_REQUEST_FILE",
    "HELPER_DIAGNOSTICS_LOG_FILE",
    "HELPER_RUNTIME_TMP_ROOT_NAME",
    "HELPER_STDERR_LOG_FILE",
    "HELPER_STDOUT_LOG_FILE",
    "INSTALL_PLAN_FILE",
    "INSTALL_STAGE_LABELS",
    "INSTALL_STATES_PRESERVING_DOWNLOADED_ARTIFACT",
    "INSTALL_STATE_FILE",
    "INSTALL_STATE_STAGE_DEFAULTS",
    "MANIFEST_CACHE_FILE",
    "PUBLIC_KEYS_FILE",
    "REPAIR_PLAN_FILE",
    "REPAIR_REQUEST_FILE",
    "SUCCESS_MARKER_FILE",
    "TERMINAL_INSTALL_STAGES",
    "USER_AGENT",
    "canonical_manifest_bytes",
    "sign_manifest",
    "sort_json",
    "verify_manifest_signature",
]
