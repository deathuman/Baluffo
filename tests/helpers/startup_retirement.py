"""Shared fixtures for autonomous static retirement tests."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from src.jobs.common.http import HttpStatusError
from tests.helpers.inline_root_builders import make_helpers_startup_retirement_43

_NOW = "2026-12-16T02:00:00+00:00"
STATIC_CONTROL_PROBE_URL = "https://job-boards.greenhouse.io/2k"


def _dead_static_probe(url: str, _timeout_s: int) -> str:
    """Fake pipeline transport: live control page, 404 for every static target."""
    if url == STATIC_CONTROL_PROBE_URL:
        return "<html>control</html>"
    raise HttpStatusError(404, url)


def _static_id(url: str) -> str:
    return f"static:listing_url:{url}"


def _static_active(url: str, name: str = "Dead Studio (GameDevMap)") -> dict[str, Any]:
    return {
        "id": _static_id(url),
        "name": name,
        "adapter": "static",
        "studio": name.split(" (")[0],
        "listing_url": url,
        "careersUrl": url,
        "enabledByDefault": True,
        "registryState": "active",
        "hiddenFromDefault": False,
    }


def _provider_active(
    source_id: str, name: str, *, slug: str = "board", adapter: str = "greenhouse"
) -> dict[str, Any]:
    return make_helpers_startup_retirement_43(source_id, name, adapter, slug)


def _state_row(
    failures: int,
    *,
    last_failure_at: str,
    quarantined_until_at: str = "",
    status: str = "excluded",
) -> dict[str, Any]:
    row: dict[str, Any] = {
        "lastStatus": status,
        "consecutiveFailures": failures,
        "lastFailureAt": last_failure_at,
        "lastError": "no jobs extracted from source pages",
    }
    if quarantined_until_at:
        row["quarantinedUntilAt"] = quarantined_until_at
    return row


def _write_registry(
    tmp_path: Path,
    *,
    state_rows: dict[str, dict[str, Any]],
    active_rows: list[dict[str, Any]],
    pending_rows: list[dict[str, Any]] | None = None,
) -> dict[str, Path]:
    paths = {
        "state": tmp_path / "jobs-source-state.json",
        "active": tmp_path / "source-registry-active.json",
        "pending": tmp_path / "source-registry-pending.json",
        "rejected": tmp_path / "source-registry-rejected.json",
    }
    paths["state"].write_text(json.dumps({"sources": state_rows}), encoding="utf-8")
    paths["active"].write_text(json.dumps(active_rows), encoding="utf-8")
    paths["pending"].write_text(json.dumps(pending_rows or []), encoding="utf-8")
    paths["rejected"].write_text("[]", encoding="utf-8")
    return paths
