"""Fetch detail payload must not adopt a superseded run's report counts."""

from __future__ import annotations

import pytest

from src import admin_bridge

from ._admin_bridge_live_payloads_shared import (
    active_progress,
    fetch_report,
    start_lifecycle_for_task,
    task_live_payload,
    task_state_entry,
)

pytestmark = pytest.mark.usefixtures("admin_bridge_entrypoint_root")


def test_get_task_live_payload_fetch_does_not_adopt_superseded_report_counts() -> None:
    """A new run starts with no counts of its own; the report is the last run's."""
    live_started_at = admin_bridge.now_iso()
    live_run_id = "fetch_after_previous_1"
    previous_progress = {
        "active": False,
        "phaseKey": "completed",
        "phaseLabel": "Fetcher completed",
        "mode": "determinate",
        "ratio": 1,
        "counts": {
            "sourceCount": 551,
            "resolvedSources": 551,
            "runningTasks": 0,
            "queuedTasks": 0,
            "outputCount": 34081,
            "rawKeptCount": 34081,
            "failedSources": 0,
            "excludedSources": 0,
            "completedTasks": 551,
        },
    }
    previous_report = fetch_report(
        run_id="fetch_previous_1",
        started_at="2026-03-01T00:00:00+00:00",
        finished_at="2026-03-01T00:05:00+00:00",
        task_progress=previous_progress,
        summary={"outputCount": 34081, "sourceCount": 551, "failedSources": 0},
    )
    previous_report["sources"] = [
        {"name": "Old Source", "status": "ok", "keptCount": 34081, "fetchedCount": 34081}
    ]
    previous_report["recentEvents"] = [
        {
            "timestamp": "2026-03-01T00:05:00+00:00",
            "level": "info",
            "message": "Old run completed with raw kept 34081 (pre-dedup)",
        }
    ]
    previous_report["runtime"] = {"lifecycle": {"heartbeatAt": "2026-03-01T00:05:00+00:00"}}
    admin_bridge.save_json_atomic(admin_bridge.JOBS_FETCH_REPORT_PATH, previous_report)
    admin_bridge.save_json_atomic(
        admin_bridge.TASK_STATE_PATH,
        {"fetch": task_state_entry("fetch", run_id=live_run_id, started_at=live_started_at)},
    )
    live_progress = active_progress(
        "executing_sources",
        "Executing sources",
        {"sourceCount": 551, "runningTasks": 1, "resolvedSources": 0},
    )
    admin_bridge.save_json_atomic(
        admin_bridge.JOBS_FETCH_TASKS_PATH,
        {
            "taskType": "fetch",
            "runId": live_run_id,
            "startedAt": live_started_at,
            "heartbeatAt": live_started_at,
            "status": "running",
            "summary": {"running": 1},
            "taskProgress": live_progress,
            "workItems": [],
            "recentEvents": [],
        },
    )
    start_lifecycle_for_task(
        "fetch",
        run_id=live_run_id,
        started_at=live_started_at,
        progress=live_progress,
        summary={"running": 1},
    )

    payload = task_live_payload("fetch")

    assert str(payload.get("runId") or "") == live_run_id
    counts = (payload.get("taskProgress") or {}).get("counts") or {}
    assert counts.get("sourceCount") == 551
    assert counts.get("resolvedSources") == 0
    assert counts.get("completedTasks") == 0
    assert counts.get("outputCount") == 0
    # No kept evidence yet: absent (or zero), never the previous run's count.
    assert counts.get("rawKeptCount") in (None, 0)
    summary = payload.get("summary") or {}
    assert summary.get("outputCount") == 0
    assert summary.get("rawKeptCount") in (None, 0)
    # The old run's sources and events are not this run's work.
    assert payload.get("workItems") == []
    events = payload.get("recentEvents") or []
    assert all("Old run completed" not in str(event.get("message") or "") for event in events)
    assert all("34081" not in str(event.get("message") or "") for event in events)


def test_get_task_live_payload_fetch_ignores_superseded_report_before_task_artifact() -> None:
    """The lifecycle already names the new run before it writes its task artifact."""
    live_started_at = admin_bridge.now_iso()
    live_run_id = "fetch_before_task_artifact_1"
    previous_report = fetch_report(
        run_id="fetch_previous_1",
        started_at="2026-03-01T00:00:00+00:00",
        finished_at="2026-03-01T00:05:00+00:00",
        task_progress={
            "active": False,
            "phaseKey": "completed",
            "phaseLabel": "Fetcher completed",
            "mode": "determinate",
            "ratio": 1,
            "counts": {
                "sourceCount": 551,
                "resolvedSources": 551,
                "outputCount": 34081,
                "rawKeptCount": 34081,
                "completedTasks": 551,
            },
        },
        summary={"outputCount": 34081, "sourceCount": 551, "failedSources": 0},
    )
    previous_report["sources"] = [
        {"name": "Old Source", "status": "ok", "keptCount": 34081, "fetchedCount": 34081}
    ]
    previous_report["recentEvents"] = [
        {
            "timestamp": "2026-03-01T00:05:00+00:00",
            "level": "info",
            "message": "Old run completed with raw kept 34081 (pre-dedup)",
        }
    ]
    previous_report["runtime"] = {"lifecycle": {"heartbeatAt": "2026-03-01T00:05:00+00:00"}}
    admin_bridge.save_json_atomic(admin_bridge.JOBS_FETCH_REPORT_PATH, previous_report)
    start_lifecycle_for_task(
        "fetch",
        run_id=live_run_id,
        started_at=live_started_at,
        progress=active_progress(
            "executing_sources",
            "Executing sources",
            {"sourceCount": 551, "runningTasks": 1, "resolvedSources": 0},
        ),
        summary={"running": 1},
    )

    payload = task_live_payload("fetch")

    assert str(payload.get("runId") or "") == live_run_id
    counts = (payload.get("taskProgress") or {}).get("counts") or {}
    assert counts.get("sourceCount") == 551
    assert counts.get("resolvedSources") == 0
    assert counts.get("completedTasks") == 0
    assert counts.get("outputCount") == 0
    assert counts.get("rawKeptCount") in (None, 0)
    summary = payload.get("summary") or {}
    assert summary.get("outputCount") == 0
    assert summary.get("rawKeptCount") in (None, 0)
    assert payload.get("workItems") == []
    events = payload.get("recentEvents") or []
    assert all("Old run completed" not in str(event.get("message") or "") for event in events)


def test_get_task_live_payload_fetch_terminal_run_keeps_its_own_detail() -> None:
    """A terminal new run beside an older report keeps its own sources/outputs."""
    live_started_at = admin_bridge.now_iso()
    finished_at = admin_bridge.now_iso()
    live_run_id = "fetch_terminal_after_previous_1"
    previous_report = fetch_report(
        run_id="fetch_previous_1",
        started_at="2026-03-01T00:00:00+00:00",
        finished_at="2026-03-01T00:05:00+00:00",
        task_progress={
            "active": False,
            "phaseKey": "completed",
            "phaseLabel": "Fetcher completed",
            "counts": {"sourceCount": 551, "outputCount": 34081, "rawKeptCount": 34081},
        },
        summary={"outputCount": 34081, "sourceCount": 551},
    )
    previous_report["sources"] = [
        {"name": "Old Source", "status": "ok", "keptCount": 34081, "fetchedCount": 34081}
    ]
    previous_report["outputs"] = {"report": "old-report.json"}
    admin_bridge.save_json_atomic(admin_bridge.JOBS_FETCH_REPORT_PATH, previous_report)
    terminal_progress = {
        "active": False,
        "phaseKey": "completed",
        "phaseLabel": "Fetcher completed",
        "mode": "determinate",
        "ratio": 1,
        "counts": {
            "sourceCount": 2,
            "resolvedSources": 2,
            "completedTasks": 2,
            "failedSources": 0,
            "excludedSources": 0,
            "outputCount": 3,
            "rawKeptCount": 3,
        },
    }
    admin_bridge.save_json_atomic(
        admin_bridge.JOBS_FETCH_TASKS_PATH,
        {
            "taskType": "fetch",
            "runId": live_run_id,
            "startedAt": live_started_at,
            "finishedAt": finished_at,
            "status": "ok",
            "active": False,
            "summary": {"outputCount": 3, "sourceCount": 2},
            "taskProgress": terminal_progress,
            "workItems": [{"id": "new_source", "name": "New Source", "status": "ok"}],
            "recentEvents": [],
            "outputs": {"report": "new-report.json"},
        },
    )
    start_lifecycle_for_task(
        "fetch",
        run_id=live_run_id,
        started_at=live_started_at,
        progress=terminal_progress,
        summary={"outputCount": 3, "sourceCount": 2},
    )
    admin_bridge.finish_lifecycle_run(
        live_run_id,
        "fetch",
        finished_at=finished_at,
        progress=terminal_progress,
        summary={"outputCount": 3, "sourceCount": 2},
    )

    payload = task_live_payload("fetch")

    assert payload.get("active") is False
    assert str(payload.get("runId") or "") == live_run_id
    counts = (payload.get("taskProgress") or {}).get("counts") or {}
    assert counts.get("outputCount") == 3
    assert counts.get("rawKeptCount") == 3
    assert counts.get("resolvedSources") == 2
    work_items = payload.get("workItems") or []
    assert [item.get("name") for item in work_items] == ["New Source"]
    assert (payload.get("outputs") or {}).get("report") == "new-report.json"
