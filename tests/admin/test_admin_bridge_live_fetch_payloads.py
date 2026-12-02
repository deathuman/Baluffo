from collections.abc import Mapping
from contextlib import nullcontext
from unittest import mock

import pytest

from src import admin_bridge
from src.bridge import ops_task_fetch_live as fetch_live_mod

from ._admin_bridge_live_payloads_shared import (
    _setup_sparse_fetch_task_artifact_keeps_owner_active,
    _setup_stale_finished_report_with_live_fetch_owner,
    active_progress,
    assert_live_task_event_envelope,
    fetch_report,
    start_lifecycle_for_task,
    task_live_payload,
    task_state_entry,
)

pytestmark = pytest.mark.usefixtures("admin_bridge_entrypoint_root")


def _save_terminal_fetch_artifacts(
    *,
    run_id: str,
    started_at: str,
    finished_at: str,
    summary: Mapping[str, object],
    snapshot_summary: Mapping[str, object],
    task_progress: Mapping[str, object],
    task_summary: Mapping[str, object] | None = None,
    heartbeat_at: str = "",
    write_task_artifact: bool = True,
) -> None:
    """Write the terminal lifecycle, optional task artifact, and report for a fetch run."""
    start_lifecycle_for_task(
        "fetch",
        run_id=run_id,
        started_at=started_at,
        progress=task_progress,
        summary=snapshot_summary,
    )
    admin_bridge.finish_lifecycle_run(
        run_id,
        "fetch",
        finished_at=finished_at,
        progress=task_progress,
        summary=snapshot_summary,
    )
    task_artifact: dict[str, object] = {
        "taskType": "fetch",
        "runId": run_id,
        "startedAt": started_at,
        "status": "ok",
        "active": False,
        "finishedAt": finished_at,
        "summary": task_summary if task_summary is not None else summary,
        "taskProgress": task_progress,
    }
    if heartbeat_at:
        task_artifact["heartbeatAt"] = heartbeat_at
    if write_task_artifact:
        admin_bridge.save_json_atomic(admin_bridge.JOBS_FETCH_TASKS_PATH, task_artifact)
    report = fetch_report(
        run_id=run_id,
        started_at=started_at,
        finished_at=finished_at,
        summary=summary,
        task_progress=task_progress,
    )
    report["status"] = "ok"
    admin_bridge.save_json_atomic(admin_bridge.JOBS_FETCH_REPORT_PATH, report)


def test_get_task_live_payload_fetch_preserves_shared_contract() -> None:
    run_id = "fetch_live_contract_1"
    started_at = "2026-03-08T10:00:00.000Z"
    progress = active_progress(
        "execute_sources",
        "Executing sources",
        {"sourceCount": 4, "completedTasks": 2},
    )
    summary = {"outputCount": 7, "failedSources": 1, "sourceCount": 4}
    admin_bridge.save_json_atomic(
        admin_bridge.TASK_STATE_PATH,
        {
            "fetch": task_state_entry("fetch", run_id=run_id, started_at=started_at),
        },
    )
    admin_bridge.save_json_atomic(
        admin_bridge.JOBS_FETCH_REPORT_PATH,
        fetch_report(
            run_id=run_id,
            started_at=started_at,
            summary=summary,
            task_progress=progress,
        ),
    )
    start_lifecycle_for_task(
        "fetch",
        run_id=run_id,
        started_at=started_at,
        progress=progress,
        summary=summary,
    )
    admin_bridge.save_json_atomic(
        admin_bridge.JOBS_FETCH_TASKS_PATH,
        {
            "taskType": "fetch",
            "runId": run_id,
            "startedAt": started_at,
            "status": "running",
            "summary": {"running": 1},
            "taskProgress": active_progress(
                "execute_sources",
                "Executing sources",
                {"sourceCount": 4, "runningTasks": 1},
            ),
            "workItems": [
                {
                    "id": "source_1",
                    "name": "Source 1",
                    "status": "running",
                    "progress": {
                        "phaseKey": "details",
                        "phaseLabel": "Fetching details",
                        "counts": {"emittedJobs": 3},
                        "updatedAt": started_at,
                    },
                }
            ],
            "recentEvents": [
                {
                    "timestamp": started_at,
                    "phaseKey": "details",
                    "workItemId": "source_1",
                    "message": "Fetching details",
                }
            ],
        },
    )

    payload = task_live_payload("fetch")

    assert str(payload.get("taskType") or "") == "fetch"
    assert bool(payload.get("active")) is True
    assert str(payload.get("status") or "") == "running"
    assert str(payload.get("runId") or "") == run_id
    assert str(payload.get("startedAt") or "") == started_at
    assert (payload.get("summary") or {}).get("outputCount") == 7
    assert (payload.get("summary") or {}).get("running") == 1
    progress = payload.get("taskProgress") or {}
    counts = progress.get("counts") or {}
    assert progress.get("phaseKey") == "execute_sources"
    assert counts.get("sourceCount") == 4
    assert counts.get("completedTasks") == 2
    assert counts.get("runningTasks") == 1
    work_items = payload.get("workItems") or []
    assert len(work_items) == 1
    assert "tasks" not in payload
    assert work_items[0].get("id") == "source_1"
    assert ((work_items[0].get("progress") or {}).get("counts") or {}).get("emittedJobs") == 3
    recent_events = payload.get("recentEvents") or []
    assert len(recent_events) == 1
    assert_live_task_event_envelope(
        recent_events[0],
        task_type="fetch",
        run_id=run_id,
        event_name="details",
        phase_key="details",
    )
    assert recent_events[0].get("message") == "Fetching details"


@pytest.mark.parametrize(
    "evidence_source",
    ["task_artifact", "legacy_task_artifact", "summary_sidecar", "report_prefix"],
    ids=["task", "legacy-task", "sidecar", "report-prefix"],
)
def test_get_task_live_payload_fetch_conflicting_terminal_summaries_use_report_final_output(
    evidence_source: str,
) -> None:
    run_id = "fetch_detail_final_output"
    started_at = "2026-03-08T10:00:00.000Z"
    finished_at = "2026-03-08T10:03:00.000Z"
    summary = {
        "sourceCount": 1,
        "successfulSources": 1,
        "failedSources": 0,
        "excludedSources": 0,
        # Legacy terminal artifact: outputCount is the raw pre-dedup total;
        # finalOutput/uniqueOutputCount carry the deduplicated answer.
        "outputCount": 12,
        # finalOutputCount is authoritative over a stale finalOutput alias.
        "finalOutputCount": 9,
        "finalOutput": 12,
        "uniqueOutputCount": 9,
        "rawKeptCount": 12,
        "sourceKeptCount": 12,
        "canonicalKept": 12,
        "outputBasis": "raw_kept",
    }
    terminal_progress = {
        "active": False,
        "phaseKey": "completed",
        "phaseLabel": "Completed",
        "mode": "determinate",
        "ratio": 1,
        "counts": {
            "sourceCount": 1,
            "resolvedSources": 1,
            "outputCount": 12,
            "rawKeptCount": 12,
            "outputBasis": "raw_kept",
        },
    }
    stale_snapshot_summary = {
        "sourceCount": 1,
        "successfulSources": 1,
        "failedSources": 0,
        "excludedSources": 0,
        "outputCount": 12,
        "finalOutputCount": 12,
        "finalOutput": 12,
        "uniqueOutputCount": 12,
        "rawKeptCount": 12,
        "outputBasis": "raw_kept",
    }
    legacy_task_summary = {"outputCount": 12, "rawKeptCount": 12}
    _save_terminal_fetch_artifacts(
        run_id=run_id,
        started_at=started_at,
        finished_at=finished_at,
        summary=summary,
        snapshot_summary=stale_snapshot_summary,
        task_progress=terminal_progress,
        task_summary=(
            legacy_task_summary if evidence_source == "legacy_task_artifact" else summary
        ),
        write_task_artifact=evidence_source in {"task_artifact", "legacy_task_artifact"},
    )
    if evidence_source == "summary_sidecar":
        admin_bridge.save_json_atomic(
            admin_bridge.JOBS_FETCH_REPORT_PATH.with_name("jobs-fetch-report-summary.json"),
            {
                "runId": run_id,
                "status": "ok",
                "summary": summary,
                "taskProgress": terminal_progress,
            },
        )

    prefix = (
        mock.patch.object(fetch_live_mod, "load_fetch_report_prefix_summary", return_value={})
        if evidence_source == "task_artifact"
        else nullcontext()
    )
    with prefix:
        payloads = (task_live_payload("fetch", summary=True), task_live_payload("fetch"))
    for payload in payloads:
        assert payload.get("active") is False
        counts = (payload.get("taskProgress") or {}).get("counts") or {}
        assert counts.get("outputCount") == 9
        assert counts.get("finalOutputCount") == 9
        assert counts.get("rawKeptCount") == 12
        assert counts.get("outputBasis") == "deduplicated"
        summary_payload = payload.get("summary") or {}
        assert summary_payload.get("outputCount") == 9
        assert summary_payload.get("finalOutputCount") == 9
        assert summary_payload.get("finalOutput") == 9
        assert summary_payload.get("uniqueOutputCount") == 9


def test_get_task_live_payload_fetch_ignores_stale_task_artifact_and_uses_current_report_detail() -> (
    None
):
    run_id = "fetch_live_current_1"
    started_at = "2026-03-08T10:00:00.000Z"
    heartbeat_at = "2026-03-08T10:03:00.000Z"
    progress = active_progress(
        "execute_sources",
        "Executing sources",
        {
            "resolvedSources": 10,
            "sourceCount": 551,
            "runningTasks": 541,
            "queuedTasks": 0,
            "outputCount": 34081,
            "failedSources": 0,
            "excludedSources": 0,
            "completedTasks": 10,
        },
    )
    summary = {
        "successfulSources": 10,
        "failedSources": 0,
        "excludedSources": 0,
        "outputCount": 34081,
        "sourceCount": 551,
    }
    admin_bridge.save_json_atomic(
        admin_bridge.TASK_STATE_PATH,
        {
            "fetch": task_state_entry("fetch", run_id=run_id, started_at=started_at),
        },
    )
    current_report = fetch_report(
        run_id=run_id,
        started_at=started_at,
        summary=summary,
        runtime={"selectedSourceCount": 551, "heartbeatAt": heartbeat_at},
        task_progress=progress,
    )
    current_report["sources"] = [
        {
            "name": "Studio A",
            "status": "running",
            "adapter": "static",
            "studio": "Studio A",
            "keptCount": 17,
            "durationMs": 26000,
        }
    ]
    admin_bridge.save_json_atomic(admin_bridge.JOBS_FETCH_REPORT_PATH, current_report)
    start_lifecycle_for_task(
        "fetch",
        run_id=run_id,
        started_at=started_at,
        progress=progress,
        summary=summary,
    )
    admin_bridge.save_json_atomic(
        admin_bridge.JOBS_FETCH_TASKS_PATH,
        {
            "taskType": "fetch",
            "runId": "fetch_live_stale_1",
            "startedAt": "2026-03-08T09:50:00.000Z",
            "status": "running",
            "taskProgress": active_progress(
                "execute_sources",
                "Executing sources",
                {
                    "resolvedSources": 9,
                    "sourceCount": 551,
                    "runningTasks": 542,
                    "queuedTasks": 3,
                    "outputCount": 29957,
                    "completedTasks": 9,
                },
            ),
        },
    )

    payload = task_live_payload("fetch")

    assert str(payload.get("runId") or "") == run_id
    progress = payload.get("taskProgress") or {}
    counts = progress.get("counts") or {}
    assert counts.get("resolvedSources") == 10
    assert counts.get("sourceCount") == 551
    assert counts.get("outputCount") == 34081
    assert counts.get("runningTasks") == 541
    assert counts.get("queuedTasks") == 0
    work_items = payload.get("workItems") or []
    assert len(work_items) == 1
    assert work_items[0].get("name") == "Studio A"
    recent_events = payload.get("recentEvents") or []
    assert len(recent_events) == 1
    assert "10/551 sources resolved" in str(recent_events[0].get("message") or "")


def test_get_task_live_payload_fetch_supplements_current_run_detail_when_task_artifact_lacks_work_items() -> (
    None
):
    run_id = "fetch_live_partial_1"
    started_at = "2026-03-08T10:00:00.000Z"
    heartbeat_at = "2026-03-08T10:04:00.000Z"
    progress = active_progress(
        "execute_sources",
        "Executing sources",
        {
            "resolvedSources": 10,
            "sourceCount": 551,
            "runningTasks": 541,
            "queuedTasks": 0,
            "outputCount": 34081,
            "completedTasks": 10,
        },
    )
    summary = {
        "successfulSources": 10,
        "failedSources": 0,
        "excludedSources": 0,
        "outputCount": 34081,
        "sourceCount": 551,
    }
    admin_bridge.save_json_atomic(
        admin_bridge.TASK_STATE_PATH,
        {
            "fetch": task_state_entry("fetch", run_id=run_id, started_at=started_at),
        },
    )
    report = fetch_report(
        run_id=run_id,
        started_at=started_at,
        summary=summary,
        runtime={"selectedSourceCount": 551, "heartbeatAt": heartbeat_at},
        task_progress=progress,
    )
    report["sources"] = [
        {
            "name": "Studio A",
            "status": "running",
            "adapter": "static",
            "studio": "Studio A",
            "keptCount": 17,
            "durationMs": 26000,
        }
    ]
    admin_bridge.save_json_atomic(admin_bridge.JOBS_FETCH_REPORT_PATH, report)
    start_lifecycle_for_task(
        "fetch",
        run_id=run_id,
        started_at=started_at,
        progress=progress,
        summary=summary,
    )
    admin_bridge.save_json_atomic(
        admin_bridge.JOBS_FETCH_TASKS_PATH,
        {
            "taskType": "fetch",
            "runId": run_id,
            "startedAt": started_at,
            "status": "running",
            "taskProgress": active_progress(
                "execute_sources",
                "Executing sources",
                {
                    "resolvedSources": 9,
                    "sourceCount": 551,
                    "runningTasks": 541,
                    "queuedTasks": 0,
                    "outputCount": 29957,
                    "completedTasks": 9,
                },
            ),
            "summary": {"running": 541},
        },
    )

    payload = task_live_payload("fetch")

    progress = payload.get("taskProgress") or {}
    counts = progress.get("counts") or {}
    assert counts.get("resolvedSources") == 10
    assert counts.get("runningTasks") == 541
    assert counts.get("sourceCount") == 551
    work_items = payload.get("workItems") or []
    assert len(work_items) == 1
    assert work_items[0].get("name") == "Studio A"
    recent_events = payload.get("recentEvents") or []
    assert len(recent_events) == 1
    assert "raw kept 34081 (pre-dedup)" in str(recent_events[0].get("message") or "")


def test_get_task_live_payload_fetch_summary_keeps_canonical_source_count() -> None:
    run_id = "fetch_summary_source_count"
    started_at = admin_bridge.now_iso()
    progress = active_progress(
        "execute_sources",
        "Executing sources",
        {"sourceCount": 7, "outputCount": 3},
    )
    summary = {"sourceCount": 99, "outputCount": 3}
    admin_bridge.save_json_atomic(
        admin_bridge.JOBS_FETCH_REPORT_PATH,
        fetch_report(
            run_id=run_id,
            started_at=started_at,
            summary=summary,
            task_progress=progress,
        ),
    )
    start_lifecycle_for_task(
        "fetch",
        run_id=run_id,
        started_at=started_at,
        progress=progress,
        summary=summary,
    )
    admin_bridge.save_json_atomic(
        admin_bridge.JOBS_FETCH_TASKS_PATH,
        {
            "taskType": "fetch",
            "runId": run_id,
            "startedAt": started_at,
            "status": "running",
            "summary": summary,
            "taskProgress": progress,
        },
    )

    payload = task_live_payload("fetch", summary=True)

    counts = (payload.get("taskProgress") or {}).get("counts") or {}
    assert counts.get("sourceCount") == 7


def test_get_task_live_payload_fetch_keeps_canonical_zero_source_count() -> None:
    run_id = "fetch_zero_source_count"
    started_at = admin_bridge.now_iso()
    report_progress = active_progress(
        "execute_sources",
        "Executing sources",
        {"sourceCount": 7, "outputCount": 3},
    )
    task_progress = active_progress(
        "execute_sources",
        "Executing sources",
        {"sourceCount": 0, "outputCount": 0},
    )
    admin_bridge.save_json_atomic(
        admin_bridge.JOBS_FETCH_REPORT_PATH,
        fetch_report(
            run_id=run_id,
            started_at=started_at,
            summary={"sourceCount": 7, "outputCount": 3},
            task_progress=report_progress,
        ),
    )
    start_lifecycle_for_task(
        "fetch",
        run_id=run_id,
        started_at=started_at,
        progress=report_progress,
        summary={"sourceCount": 7, "outputCount": 3},
    )
    admin_bridge.save_json_atomic(
        admin_bridge.JOBS_FETCH_TASKS_PATH,
        {
            "taskType": "fetch",
            "runId": run_id,
            "startedAt": started_at,
            "status": "running",
            "summary": {"sourceCount": 0, "outputCount": 0},
            "taskProgress": task_progress,
        },
    )

    payload = task_live_payload("fetch")

    counts = (payload.get("taskProgress") or {}).get("counts") or {}
    assert counts.get("sourceCount") == 0


def test_get_task_live_payload_fetch_prefers_live_owner_state_over_stale_finished_report() -> None:
    _setup_stale_finished_report_with_live_fetch_owner()

    with mock.patch.object(admin_bridge, "pid_is_running", return_value=True):
        payload = task_live_payload("fetch")

    assert bool(payload.get("active")) is True
    assert str(payload.get("status") or "") == "running"
    assert str(payload.get("runId") or "") == "fetch_live_owner_1"
    counts = (payload.get("taskProgress") or {}).get("counts") or {}
    assert counts.get("resolvedSources") == 2
    assert counts.get("runningTasks") == 1
    work_items = payload.get("workItems") or []
    assert len(work_items) == 1
    assert work_items[0].get("id") == "source_live_1"
    task_state = admin_bridge.load_json_object(admin_bridge.TASK_STATE_PATH, {})
    assert str((task_state.get("fetch") or {}).get("runId") or "") == "fetch_live_owner_1"


def test_get_task_live_payload_fetch_keeps_sparse_active_artifact_meaningful() -> None:
    _setup_sparse_fetch_task_artifact_keeps_owner_active()

    with mock.patch.object(admin_bridge, "pid_is_running", return_value=False):
        payload = task_live_payload("fetch")

    assert bool(payload.get("active")) is True
    assert str(payload.get("status") or "") == "running"
    progress = payload.get("taskProgress") or {}
    counts = progress.get("counts") or {}
    assert bool(progress.get("active")) is True
    assert str(progress.get("phaseLabel") or "") == "Executing sources"
    assert counts.get("sourceCount") == 10
    assert counts.get("outputCount") == 4
    assert counts.get("runningTasks") == 1
    work_items = payload.get("workItems") or []
    assert len(work_items) == 1
    assert work_items[0].get("name") == "Sparse Source"
    recent_events = payload.get("recentEvents") or []
    assert len(recent_events) == 1
    assert "Fetch still active" in str(recent_events[0].get("message") or "")


def test_terminal_detail_count_merge_replaces_progress_with_fallback_max() -> None:
    progress = {
        "counts": {
            "sourceCount": 9,
            "resolvedSources": 1,
            "outputCount": 100,
            "failedSources": 1,
            "excludedSources": 0,
            "completedTasks": 1,
            "runningTasks": 2,
            "queuedTasks": 1,
        }
    }
    sources = fetch_live_mod._FetchCountSources(
        task_counts_raw={"sourceCount": 9, "outputCount": 10},
        task_summary_raw={},
        snapshot_counts_raw={"sourceCount": 9},
        report_counts_raw={"sourceCount": 9},
        task_counts={
            "sourceCount": 9,
            "resolvedSources": 1,
            "outputCount": 10,
            "failedSources": 1,
            "excludedSources": 0,
            "completedTasks": 1,
            "runningTasks": 0,
            "queuedTasks": 0,
        },
        snapshot_counts={
            "sourceCount": 9,
            "resolvedSources": 3,
            "outputCount": 20,
            "failedSources": 2,
            "excludedSources": 0,
            "completedTasks": 3,
        },
        report_counts={
            "sourceCount": 9,
            "resolvedSources": 2,
            "outputCount": 30,
            "failedSources": 3,
            "excludedSources": 1,
            "completedTasks": 2,
        },
        snapshot_summary_raw={"rawKeptCount": 50},
        report_summary_raw={},
        payload_summary_raw={},
    )

    counts = fetch_live_mod._merged_terminal_detail_counts(
        progress,
        summary={},
        sources=sources,
        source_count=9,
    )

    assert counts.get("resolvedSources") == 3
    assert counts.get("outputCount") == 30
    assert counts.get("failedSources") == 3
    assert counts.get("excludedSources") == 1
    assert counts.get("completedTasks") == 3
    assert counts.get("rawKeptCount") == 50
    assert counts.get("finalOutputCount") == 30
    assert counts.get("outputBasis") == "deduplicated"
    assert counts.get("runningTasks") == 0
    assert counts.get("queuedTasks") == 0


def test_resolve_final_output_precedence_with_defaulted_and_explicit_zeros() -> None:
    defaulted_zero = {"outputCount": 12, "finalOutputCount": 0}

    # A zero final alias with positive raw output is defaulted, not final.
    assert fetch_live_mod._resolve_final_output((defaulted_zero,)) == 12
    # A raw-only positive candidate outranks a lower-priority zero candidate.
    assert (
        fetch_live_mod._resolve_final_output(
            ({"outputCount": 12}, {"finalOutputCount": 0, "outputCount": 0})
        )
        == 12
    )
    # An earlier defaulted zero fallback survives a later zero-only candidate.
    assert (
        fetch_live_mod._resolve_final_output(
            (defaulted_zero, {"finalOutputCount": 0, "outputCount": 0})
        )
        == 12
    )
    # A genuine positive final alias still wins over an earlier raw fallback.
    assert fetch_live_mod._resolve_final_output((defaulted_zero, {"finalOutputCount": 9})) == 9
    # A zero with no positive raw evidence is a real zero.
    assert fetch_live_mod._resolve_final_output(({"outputCount": 0, "finalOutputCount": 0},)) == 0
    # A higher-priority real zero stops fallback to a lower-priority positive.
    assert (
        fetch_live_mod._resolve_final_output(({"finalOutputCount": 0}, {"finalOutputCount": 9}))
        == 0
    )
    # Alias order stays finalOutputCount, finalOutput, uniqueOutputCount.
    assert fetch_live_mod._resolve_final_output(({"finalOutput": 7, "uniqueOutputCount": 9},)) == 7
    assert fetch_live_mod._resolve_final_output(({"uniqueOutputCount": 9},)) == 9
    assert fetch_live_mod._resolve_final_output(({},)) is None


def test_get_task_live_payload_fetch_terminal_defaulted_final_zero_uses_positive_raw_output() -> (
    None
):
    run_id = "fetch_live_terminal_defaulted_zero"
    started_at = "2026-03-08T10:00:00.000Z"
    finished_at = "2026-03-08T10:05:00.000Z"
    heartbeat_at = "2026-03-08T10:05:01.000Z"
    summary = {
        "sourceCount": 1,
        "successfulSources": 1,
        "failedSources": 0,
        "excludedSources": 0,
        # A defaulted final zero must not hide the positive raw output.
        "outputCount": 12,
        "finalOutputCount": 0,
        "rawKeptCount": 12,
    }
    terminal_progress = {
        "active": False,
        "phaseKey": "completed",
        "phaseLabel": "Completed",
        "mode": "determinate",
        "ratio": 1,
        "counts": {
            "sourceCount": 1,
            "resolvedSources": 1,
            "runningTasks": 0,
            "queuedTasks": 0,
            "outputCount": 12,
            "rawKeptCount": 12,
            "failedSources": 0,
            "excludedSources": 0,
            "completedTasks": 1,
        },
    }
    _save_terminal_fetch_artifacts(
        run_id=run_id,
        started_at=started_at,
        finished_at=finished_at,
        summary=summary,
        snapshot_summary=summary,
        task_progress=terminal_progress,
        heartbeat_at=heartbeat_at,
    )

    for payload in (task_live_payload("fetch", summary=True), task_live_payload("fetch")):
        assert payload.get("active") is False
        assert payload.get("status") == "ok"
        assert payload.get("finishedAt") == finished_at
        assert payload.get("heartbeatAt") == heartbeat_at
        counts = (payload.get("taskProgress") or {}).get("counts") or {}
        assert counts.get("outputCount") == 12
        assert counts.get("finalOutputCount") == 12
        assert counts.get("rawKeptCount") == 12
        assert counts.get("outputBasis") == "deduplicated"
        summary_value = payload.get("summary") or {}
        assert summary_value.get("outputCount") == 12
        assert summary_value.get("finalOutputCount") == 12
        assert summary_value.get("finalOutput") == 12
        assert summary_value.get("uniqueOutputCount") == 12
