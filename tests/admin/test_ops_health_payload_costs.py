"""Cost guards for the /ops/health payload after the lifecycle row cache.

The payload must not repeat ledger work it already did: the recent rows it
projects are the rows the pipeline schedule entry needs, and a cached current
row read is already screened for stale terminal progress.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from src.bridge import ops_api as ops_api_module
from tests.helpers.ops_api import make_ops_api

NOW = "2026-06-05T10:00:00+00:00"


def _parse_iso(value: Any) -> datetime | None:
    text = str(value or "").strip()
    if not text:
        return None
    parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _build_api(
    tmp_path,
    *,
    current: list[dict[str, Any]],
    recent: list[dict[str, Any]],
    schedule_entry,
    schedule_entry_for_rows=None,
) -> tuple[ops_api_module.OpsApi, dict[str, int]]:
    calls = {"status": 0}

    def pipeline_status() -> dict[str, Any]:
        calls["status"] += 1
        return {"active": False}

    overrides: dict[str, Any] = {"get_jobs_pipeline_status_payload": pipeline_status}
    if schedule_entry_for_rows is not None:
        overrides["get_jobs_pipeline_schedule_ops_entry_for_rows"] = schedule_entry_for_rows
    api = make_ops_api(
        tmp_path,
        current_runs=lambda: [dict(row) for row in current],
        recent_runs=lambda: [dict(row) for row in recent],
        schedule_entry=schedule_entry,
        parse_iso_fn=_parse_iso,
        deps_overrides=overrides,
    )
    return api, calls


def test_health_passes_projected_recent_rows_to_pipeline_schedule(tmp_path) -> None:
    received: list[list[dict[str, Any]]] = []

    def schedule_entry() -> dict[str, Any]:
        raise AssertionError("schedule entry must reuse the payload's recent rows")

    def schedule_entry_for_rows(rows: list[dict[str, Any]]) -> dict[str, Any]:
        received.append(rows)
        return {"enabled": True, "note": "configured"}

    api, _calls = _build_api(
        tmp_path,
        current=[],
        recent=[
            {
                "taskType": "pipeline",
                "runId": "pipeline_done",
                "status": "ok",
                "finishedAt": "2026-06-05T09:00:00+00:00",
            },
            {
                "taskType": "fetch",
                "runId": "fetch_done",
                "status": "ok",
                "finishedAt": "2026-06-05T09:30:00+00:00",
            },
        ],
        schedule_entry=schedule_entry,
        schedule_entry_for_rows=schedule_entry_for_rows,
    )

    payload = api.compute_ops_health()

    assert payload["schedule"]["pipeline"]["enabled"] is True
    assert [row["runId"] for row in received[0]] == ["pipeline_done", "fetch_done"]


def test_health_skips_repair_scan_when_current_rows_come_from_cache(tmp_path) -> None:
    api, calls = _build_api(
        tmp_path,
        current=[
            {
                "taskType": "fetch",
                "runId": "fetch_live",
                "status": "running",
                "lifecycleStatus": "running",
                "active": True,
                "startedAt": NOW,
                "heartbeatAt": NOW,
            }
        ],
        recent=[],
        schedule_entry=lambda: {},
    )

    api.compute_ops_health()
    api.compute_ops_health()

    # Two payload reads plus one repair scan while the rows were loaded fresh;
    # the cached read must not re-read pipeline status for stale-row repairs.
    assert calls["status"] == 3


def test_idle_health_does_not_read_pipeline_status_for_repairs(tmp_path) -> None:
    api, calls = _build_api(
        tmp_path,
        current=[],
        recent=[],
        schedule_entry=lambda: {},
    )

    api.compute_ops_health()
    api.compute_ops_health()

    # Only the two payload reads themselves; idle rows have nothing to repair.
    assert calls["status"] == 2
