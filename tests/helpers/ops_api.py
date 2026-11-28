"""One canonical ``OpsApi`` builder for tests that need the real object.

The API is constructed with inert dependencies over a temp data dir; callers
override only the dependency they are exercising (``deps_overrides``) or pass
their own lifecycle row sources. Kept here so route-level tests do not each
re-declare the full ``OpsDeps`` surface.
"""

from __future__ import annotations

import threading
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from src.bridge.ops_api import OpsApi, OpsDeps, OpsPaths
from src.shared.utils import parse_iso as _parse_iso

NOW_ISO = "2026-06-05T10:00:00+00:00"
NOW_UTC = datetime(2026, 6, 5, 10, 0, tzinfo=UTC)


def make_ops_api(
    root: Path,
    *,
    current_runs: Callable[[], list[dict[str, Any]]] | None = None,
    recent_runs: Callable[[], list[dict[str, Any]]] | None = None,
    schedule_entry: Callable[[], dict[str, Any]] | None = None,
    parse_iso_fn: Callable[[Any], datetime | None] | None = None,
    orphan_lifecycle_run: Callable[..., Any] | None = None,
    deps_overrides: dict[str, Any] | None = None,
) -> OpsApi:
    """Build the real ``OpsApi``; every dependency is inert unless overridden."""
    paths = OpsPaths(
        ops_alert_state=root / "ops-alert-state.json",
        jobs_fetch_report=root / "jobs-fetch-report.json",
        active_task_snapshot=root / "admin-active-task-snapshot.json",
        dedup_review_state=root / "dedup-review-state.json",
        jobs_fetch_tasks=root / "jobs-fetch-tasks.json",
        discovery_report=root / "source-discovery-report.json",
        sync_live_task=root / "sync-live-task.json",
        task_state=root / "task-state.json",
    )
    fields: dict[str, Any] = {
        "load_json_object": lambda _path, default: default,
        "save_json_atomic": lambda _path, _payload: None,
        "load_state": lambda: {"active": [], "pending": [], "rejected": []},
        "get_registry_summary_payload": lambda: {},
        "load_tombstones": lambda: {},
        "now_iso": lambda: NOW_ISO,
        "now_utc": lambda: NOW_UTC,
        "parse_iso": parse_iso_fn or _parse_iso,
        "read_tasks_config": lambda: {},
        "ops_state_lock": threading.RLock(),
        "load_run_history": lambda: [],
        "save_run_history": lambda _rows: None,
        "prune_started_rows_for_type": lambda *_args, **_kwargs: None,
        "clear_task_state": lambda _task_type: None,
        "clear_task_state_locked": lambda _task_type: None,
        "upsert_run_history": lambda *_args, **_kwargs: {},
        "report_is_stale_in_progress": lambda *_args, **_kwargs: False,
        "get_active_sync_runs": lambda: set(),
        "get_sync_status_payload": lambda: {},
        "get_jobs_pipeline_status_payload": lambda: {},
        "normalize_fetch_report_contract": lambda payload: payload,
        "normalize_discovery_report_contract": lambda payload: payload,
        "desktop_mode": False,
        "get_desktop_last_activity_at": lambda: "",
        "get_owner_state": lambda: {},
        "ops_schema_version": 1,
        "get_updater_status_payload": lambda: {},
        "app_version": "0.0.0-test",
        "get_lifecycle_current_runs": current_runs or (lambda: []),
        "get_lifecycle_recent_runs": recent_runs or (lambda: []),
        "orphan_lifecycle_run": orphan_lifecycle_run or (lambda *_args, **_kwargs: None),
        "get_jobs_pipeline_schedule_ops_entry": schedule_entry
        or (lambda: {"enabled": False, "note": "disabled"}),
    }
    fields.update(deps_overrides or {})
    return OpsApi(paths=paths, deps=OpsDeps(**fields))
