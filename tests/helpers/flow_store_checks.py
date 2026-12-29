"""Read-only checks on lifecycle stores written by the flow tests."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from src.jobs.state_lifecycle_normalization import read_job_lifecycle_state

LIFECYCLE_FILE_NAME = "jobs-lifecycle-state.json"

__all__ = ["LIFECYCLE_FILE_NAME", "links_by_availability_id", "skipped_diagnostics"]


def links_by_availability_id(data_dir: Path) -> dict[str, str]:
    """Return lifecycle job links keyed by availability id."""
    lifecycle = read_job_lifecycle_state(Path(data_dir) / LIFECYCLE_FILE_NAME)
    links: dict[str, str] = {}
    for entry in lifecycle.values():
        if not isinstance(entry, dict):
            continue
        availability_id = str(entry.get("availabilityId") or "")
        link = str(entry.get("jobLink") or "")
        if availability_id and link:
            links[availability_id] = link
    return links


def skipped_diagnostics(diagnostics: list[dict[str, Any]]) -> dict[str, str]:
    """Return restore-skip rules keyed by availability id from diagnostics."""
    skipped: dict[str, str] = {}
    for item in diagnostics:
        if item.get("code") != "jobs_feed_availability_restore_skipped":
            continue
        raw_details = item.get("details")
        details = raw_details if isinstance(raw_details, dict) else {}
        availability_id = str(details.get("availabilityId") or "")
        if availability_id:
            skipped[availability_id] = str(details.get("rule") or "")
    return skipped
