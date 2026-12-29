"""Shared desktop update manifest fixtures."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from tests.helpers.desktop_update_leaf_namespace import du


def desktop_update_install_manifest(download_path: Path) -> dict[str, Any]:
    return {
        "schema_version": 2,
        "key_id": "desktop-ed25519-test",
        "channel": "stable",
        "version": "1.4.0",
        "published_at": "2026-04-14T12:00:00Z",
        "release_notes_url": "https://example.com/release",
        "min_desktop_updater_version": "2.0.0",
        "min_supported_current_version": "0.1.0",
        "data_schema_version": "2",
        "rollback_allowed": True,
        "portable_artifact": {
            "url": "https://example.com/baluffo-portable-1.4.0.zip",
            "sha256": du.compute_sha256(download_path),
            "size_bytes": int(download_path.stat().st_size),
        },
        "migration_plan": [],
        "signature": "ignored-for-test",
    }
