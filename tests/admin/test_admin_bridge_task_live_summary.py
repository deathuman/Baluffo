import json
from collections.abc import Mapping
from unittest import mock

import pytest

from src import admin_bridge
from src.bridge import ops_task_fetch_live as ops_task_fetch_live_mod
from src.bridge.task_abort_evidence import repair_fetch_canceled_evidence
from tests.admin._runtime_helpers import active_progress, fetch_report, task_live_payload

pytestmark = pytest.mark.usefixtures("admin_bridge_entrypoint_root")


def _start_fetch_lifecycle(
    *,
    run_id: str,
    started_at: str,
    progress: Mapping[str, object],
    summary: Mapping[str, object],
) -> None:
    admin_bridge.start_lifecycle_run(
        run_id=run_id,
        task_type="fetch",
        started_at=started_at,
        owner_kind="process",
        owner_pid=111,
        progress=progress,
        summary=summary,
    )


def test_get_task_live_payload_fetch_summary_stays_bounded_without_report_detail() -> None:
    run_id = "fetch_live_summary_1"
    started_at = "2026-03-08T10:00:00.000Z"
    progress = active_progress(
        "execute_sources",
        "Executing sources",
        {
            "resolvedSources": 120,
            "sourceCount": 5000,
            "runningTasks": 4,
            "queuedTasks": 4876,
            "outputCount": 12345,
            "failedSources": 7,
            "completedTasks": 120,
        },
    )
    summary = {
        "successfulSources": 113,
        "failedSources": 7,
        "excludedSources": 0,
        "outputCount": 12345,
        "sourceCount": 5000,
    }
    large_report = fetch_report(
        run_id=run_id,
        started_at=started_at,
        summary=summary,
        task_progress=progress,
    )
    large_report["sources"] = [
        {
            "name": f"source_{index}",
            "status": "ok",
            "keptCount": index,
            "durationMs": index,
        }
        for index in range(5000)
    ]
    admin_bridge.save_json_atomic(admin_bridge.JOBS_FETCH_REPORT_PATH, large_report)
    _start_fetch_lifecycle(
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
            "active": True,
            "taskProgress": progress,
            "workItems": [{"id": f"live_{index}", "status": "running"} for index in range(200)],
            "recentEvents": [
                {
                    "timestamp": started_at,
                    "phaseKey": "execute_sources",
                    "message": f"event {index}",
                }
                for index in range(12)
            ],
        },
    )
    original_load_runtime_evidence = ops_task_fetch_live_mod.load_runtime_evidence

    def guarded_load_runtime_evidence(path, default):
        assert path != admin_bridge.JOBS_FETCH_REPORT_PATH
        return original_load_runtime_evidence(path, default)

    with mock.patch.object(
        ops_task_fetch_live_mod,
        "load_runtime_evidence",
        side_effect=guarded_load_runtime_evidence,
    ):
        payload = task_live_payload("fetch", summary=True)

    assert payload.get("summaryView") is True
    assert payload.get("detailLevel") == "summary"
    assert str(payload.get("runId") or "") == run_id
    assert bool(payload.get("active")) is True
    counts = (payload.get("taskProgress") or {}).get("counts") or {}
    assert counts.get("resolvedSources") == 120
    assert counts.get("sourceCount") == 5000
    assert counts.get("outputCount") == 12345
    assert payload.get("workItems") == []
    assert payload.get("workItemCount") == 0
    assert payload.get("recentEventCount") == 12
    assert len(payload.get("recentEvents") or []) == 5
    assert len(json.dumps(payload).encode("utf-8")) < 64 * 1024


def test_get_task_live_payload_prefers_writing_outputs_summary_sidecar() -> None:
    run_id = "fetch_live_summary_writing_outputs"
    started_at = "2026-03-08T10:00:00.000Z"
    stale_progress = active_progress(
        "execute_sources",
        "Executing sources",
        {
            "resolvedSources": 10,
            "sourceCount": 10,
            "runningTasks": 0,
            "queuedTasks": 0,
            "outputCount": 100,
            "failedSources": 0,
            "completedTasks": 10,
        },
    )
    summary = {
        "successfulSources": 10,
        "failedSources": 0,
        "excludedSources": 0,
        "outputCount": 100,
        "sourceCount": 10,
    }
    _start_fetch_lifecycle(
        run_id=run_id,
        started_at=started_at,
        progress=stale_progress,
        summary=summary,
    )
    admin_bridge.save_json_atomic(
        admin_bridge.JOBS_FETCH_TASKS_PATH,
        {
            "taskType": "fetch",
            "runId": run_id,
            "startedAt": started_at,
            "status": "running",
            "active": True,
            "taskProgress": stale_progress,
            "workItems": [],
            "recentEvents": [],
        },
    )
    admin_bridge.save_json_atomic(
        admin_bridge.JOBS_FETCH_REPORT_PATH.with_name("jobs-fetch-report-summary.json"),
        {
            "ok": True,
            "summaryView": True,
            "detailLevel": "summary",
            "runId": run_id,
            "status": "running",
            "startedAt": started_at,
            "summary": summary,
            "taskProgress": {
                "active": True,
                "phaseKey": "writing_outputs",
                "phaseLabel": "Writing outputs",
                "mode": "indeterminate",
                "counts": {"outputCount": 100, "sourceCount": 10, "completedTasks": 10},
            },
        },
    )

    payload = task_live_payload("fetch", summary=True)

    progress = payload.get("taskProgress") or {}
    assert progress.get("phaseKey") == "writing_outputs"
    assert progress.get("phaseLabel") == "Writing outputs"
    assert (progress.get("counts") or {}).get("outputCount") == 100


def test_get_task_live_payload_prefers_finalizing_sources_summary_sidecar() -> None:
    run_id = "fetch_live_summary_finalizing_sources"
    started_at = "2026-03-08T10:00:00.000Z"
    stale_progress = active_progress(
        "executing_sources",
        "Executing sources",
        {
            "resolvedSources": 10,
            "sourceCount": 10,
            "runningTasks": 0,
            "queuedTasks": 0,
            "outputCount": 100,
            "failedSources": 0,
            "completedTasks": 10,
        },
    )
    summary = {
        "successfulSources": 10,
        "failedSources": 0,
        "excludedSources": 0,
        "outputCount": 100,
        "sourceCount": 10,
    }
    _start_fetch_lifecycle(
        run_id=run_id,
        started_at=started_at,
        progress=stale_progress,
        summary=summary,
    )
    admin_bridge.save_json_atomic(
        admin_bridge.JOBS_FETCH_TASKS_PATH,
        {
            "taskType": "fetch",
            "runId": run_id,
            "startedAt": started_at,
            "status": "running",
            "active": True,
            "taskProgress": stale_progress,
            "workItems": [],
            "recentEvents": [],
        },
    )
    admin_bridge.save_json_atomic(
        admin_bridge.JOBS_FETCH_REPORT_PATH.with_name("jobs-fetch-report-summary.json"),
        {
            "ok": True,
            "summaryView": True,
            "detailLevel": "summary",
            "runId": run_id,
            "status": "running",
            "startedAt": started_at,
            "summary": summary,
            "taskProgress": {
                "active": True,
                "phaseKey": "finalizing_sources",
                "phaseLabel": "Finalizing source results",
                "mode": "determinate",
                "ratio": 1,
                "counts": {
                    "sourceCount": 10,
                    "completedTasks": 10,
                    "resolvedSources": 10,
                    "runningTasks": 0,
                    "queuedTasks": 0,
                    "outputCount": 100,
                },
            },
        },
    )

    payload = task_live_payload("fetch", summary=True)

    progress = payload.get("taskProgress") or {}
    counts = progress.get("counts") or {}
    assert progress.get("phaseKey") == "finalizing_sources"
    assert progress.get("phaseLabel") == "Finalizing source results"
    assert counts.get("completedTasks") == 10
    assert counts.get("runningTasks") == 0
    assert counts.get("queuedTasks") == 0


def test_get_task_live_payload_fetch_completed_uses_final_task_state_heartbeat_after_report_finalization() -> (
    None
):
    run_id = "fetch_live_summary_terminal"
    started_at = "2026-03-08T10:00:00.000Z"
    task_finished_at = "2026-03-08T10:05:00.000Z"
    terminal_heartbeat_at = "2026-03-08T10:05:01.000Z"
    report_finished_at = "2026-03-08T10:07:00.000Z"
    report_heartbeat_at = "2026-03-08T10:07:01.000Z"
    progress = active_progress(
        "completed",
        "Completed",
        {
            "resolvedSources": 8,
            "sourceCount": 8,
            "runningTasks": 1,
            "queuedTasks": 1,
            "outputCount": 100,
            "failedSources": 0,
            "excludedSources": 0,
            "completedTasks": 8,
        },
    )
    summary = {
        "successfulSources": 8,
        "failedSources": 0,
        "excludedSources": 0,
        # Legacy terminal shape: outputCount is raw, explicit final fields win.
        "outputCount": 1056,
        "finalOutputCount": 0,
        "finalOutput": 658,
        "uniqueOutputCount": 658,
        "rawKeptCount": 1056,
        "canonicalKept": 1056,
        "sourceCount": 8,
    }
    terminal_progress = {
        "active": False,
        "phaseKey": "completed",
        "phaseLabel": "Completed",
        "mode": "determinate",
        "ratio": 1,
        "counts": {
            "sourceCount": 8,
            "resolvedSources": 8,
            "runningTasks": 0,
            "queuedTasks": 0,
            "completedTasks": 8,
            "outputCount": 1056,
            "rawKeptCount": 1056,
            "failedSources": 0,
            "excludedSources": 0,
        },
    }
    _start_fetch_lifecycle(
        run_id=run_id,
        started_at=started_at,
        progress=progress,
        summary=summary,
    )
    # The lifecycle/report finalization completes after the source task's final
    # task state, so both their finish time and lifecycle heartbeat are
    # deliberately later than the task heartbeat and must not replace it.
    admin_bridge.heartbeat_lifecycle_run(
        run_id,
        "fetch",
        heartbeat_at=report_heartbeat_at,
    )
    admin_bridge.finish_lifecycle_run(
        run_id,
        "fetch",
        finished_at=report_finished_at,
        progress=progress,
        summary=summary,
    )
    admin_bridge.save_json_atomic(
        admin_bridge.JOBS_FETCH_TASKS_PATH,
        {
            "taskType": "fetch",
            "runId": run_id,
            "startedAt": started_at,
            "status": "ok",
            "active": False,
            "finishedAt": task_finished_at,
            "heartbeatAt": terminal_heartbeat_at,
            "taskProgress": terminal_progress,
        },
    )
    report = fetch_report(
        run_id=run_id,
        started_at=started_at,
        finished_at=report_finished_at,
        summary=summary,
        runtime={"lifecycle": {"owner": "fetch_report", "heartbeatAt": report_heartbeat_at}},
        task_progress=terminal_progress,
    )
    report["status"] = "ok"
    admin_bridge.save_json_atomic(admin_bridge.JOBS_FETCH_REPORT_PATH, report)

    for payload in (task_live_payload("fetch", summary=True), task_live_payload("fetch")):
        # Report finalization finishes later, but the task-state heartbeat wins.
        _assert_terminal_fetch_payload(
            payload,
            status="ok",
            phase_key="completed",
            finished_at=report_finished_at,
            heartbeat_at=terminal_heartbeat_at,
            output_count=658,
            raw_kept_count=1056,
        )
        summary_value = payload.get("summary")
        assert isinstance(summary_value, Mapping)
        assert summary_value.get("outputCount") == 658
        assert summary_value.get("finalOutputCount") == 658
        assert summary_value.get("finalOutput") == 658
        assert summary_value.get("rawKeptCount") == 1056


def _assert_terminal_fetch_payload(
    payload: Mapping[str, object],
    *,
    status: str,
    phase_key: str,
    finished_at: str,
    heartbeat_at: str,
    output_count: int,
    raw_kept_count: int,
) -> None:
    progress_value = payload.get("taskProgress")
    progress: Mapping[str, object] = progress_value if isinstance(progress_value, Mapping) else {}
    counts_value = progress.get("counts")
    counts: Mapping[str, object] = counts_value if isinstance(counts_value, Mapping) else {}
    assert payload.get("active") is False
    assert payload.get("status") == status
    assert payload.get("finishedAt") == finished_at
    assert payload.get("heartbeatAt") == heartbeat_at
    assert progress.get("active") is False
    assert progress.get("phaseKey") == phase_key
    assert counts.get("runningTasks") == 0
    assert counts.get("queuedTasks") == 0
    assert counts.get("outputCount") == output_count
    assert counts.get("finalOutputCount") == output_count
    assert counts.get("rawKeptCount") == raw_kept_count
    assert counts.get("outputBasis") == "deduplicated"


def test_get_task_live_payload_fetch_terminal_failed_reports_partial_output_and_stops_work() -> (
    None
):
    run_id = "fetch_live_summary_terminal_failed"
    started_at = "2026-03-08T10:00:00.000Z"
    finished_at = "2026-03-08T10:05:00.000Z"
    terminal_heartbeat_at = "2026-03-08T10:05:01.000Z"
    progress = active_progress(
        "executing_sources",
        "Executing sources",
        {
            "sourceCount": 3,
            "resolvedSources": 1,
            "runningTasks": 2,
            "queuedTasks": 1,
            "outputCount": 5,
            "rawKeptCount": 5,
            "failedSources": 2,
            "excludedSources": 0,
        },
    )
    terminal_progress = {
        "active": False,
        "phaseKey": "failed",
        "phaseLabel": "Failed",
        "mode": "determinate",
        "ratio": 1,
        "counts": {
            "sourceCount": 3,
            "resolvedSources": 3,
            "runningTasks": 2,
            "queuedTasks": 1,
            "completedTasks": 3,
            # The persisted task artifact is an older raw-basis shape. The
            # terminal report summary below owns the deduplicated 3.
            "outputCount": 5,
            "rawKeptCount": 5,
            "sourceKeptCount": 5,
            "canonicalKept": 5,
            "failedSources": 2,
            "excludedSources": 0,
        },
    }
    summary = {
        "status": "failed",
        "error": "two sources failed",
        "sourceCount": 3,
        "successfulSources": 1,
        "failedSources": 2,
        "excludedSources": 0,
        "outputCount": 3,
        "rawKeptCount": 5,
        "sourceKeptCount": 5,
        "canonicalKept": 5,
        "finalOutput": 3,
        "outputBasis": "deduplicated",
    }
    _start_fetch_lifecycle(
        run_id=run_id,
        started_at=started_at,
        progress=progress,
        summary=summary,
    )
    failed_report = fetch_report(
        run_id=run_id,
        started_at=started_at,
        finished_at=finished_at,
        summary=summary,
        task_progress=progress,
    )
    # Deliberately disagree with the task artifact's "failed" status; the
    # terminal task artifact owns the task-live status.
    failed_report["status"] = "error"
    admin_bridge.save_json_atomic(admin_bridge.JOBS_FETCH_REPORT_PATH, failed_report)
    # Do not pass progress here: the lifecycle row keeps its active progress so
    # the terminal task artifact, not the stale lifecycle snapshot, must win.
    admin_bridge.fail_lifecycle_run(
        run_id,
        "fetch",
        finished_at=finished_at,
        terminal_reason="failed",
        summary=summary,
    )
    admin_bridge.save_json_atomic(
        admin_bridge.JOBS_FETCH_TASKS_PATH,
        {
            "taskType": "fetch",
            "runId": run_id,
            "startedAt": started_at,
            "status": "failed",
            "active": False,
            "finishedAt": finished_at,
            "heartbeatAt": terminal_heartbeat_at,
            "summary": summary,
            "taskProgress": terminal_progress,
        },
    )

    for payload in (task_live_payload("fetch", summary=True), task_live_payload("fetch")):
        _assert_terminal_fetch_payload(
            payload,
            status="failed",
            phase_key="failed",
            finished_at=finished_at,
            heartbeat_at=terminal_heartbeat_at,
            output_count=3,
            raw_kept_count=5,
        )
        summary_value = payload.get("summary")
        assert isinstance(summary_value, Mapping)
        assert summary_value.get("outputCount") == 3
        assert summary_value.get("rawKeptCount") == 5


def test_get_task_live_payload_fetch_terminal_failed_without_output_discards_stale_raw_counts() -> (
    None
):
    run_id = "fetch_live_summary_terminal_failed_no_output"
    started_at = "2026-03-08T10:00:00.000Z"
    finished_at = "2026-03-08T10:05:00.000Z"
    terminal_heartbeat_at = "2026-03-08T10:05:01.000Z"
    progress = active_progress(
        "executing_sources",
        "Executing sources",
        {
            "sourceCount": 0,
            "resolvedSources": 0,
            "runningTasks": 1,
            "queuedTasks": 1,
            "outputCount": 4,
            "rawKeptCount": 4,
            "failedSources": 3,
            "excludedSources": 0,
        },
    )
    terminal_progress = {
        "active": False,
        "phaseKey": "failed",
        "phaseLabel": "Failed",
        "mode": "determinate",
        "ratio": 1,
        "counts": {
            "sourceCount": 0,
            "resolvedSources": 0,
            # Stale task counts must not outrank the terminal summary's zero.
            "runningTasks": 1,
            "queuedTasks": 1,
            "outputCount": 4,
            "rawKeptCount": 4,
            "failedSources": 3,
            "excludedSources": 0,
        },
    }
    summary = {
        "status": "failed",
        "error": "all sources failed before output",
        "sourceCount": 0,
        "successfulSources": 0,
        "failedSources": 3,
        "excludedSources": 0,
        "outputCount": 0,
        "rawKeptCount": 0,
        "sourceKeptCount": 0,
        "canonicalKept": 0,
        "finalOutput": 0,
        "outputBasis": "deduplicated",
    }
    _start_fetch_lifecycle(
        run_id=run_id,
        started_at=started_at,
        progress=progress,
        summary=summary,
    )
    admin_bridge.fail_lifecycle_run(
        run_id,
        "fetch",
        finished_at=finished_at,
        terminal_reason="failed",
        summary=summary,
    )
    admin_bridge.save_json_atomic(
        admin_bridge.JOBS_FETCH_TASKS_PATH,
        {
            "taskType": "fetch",
            "runId": run_id,
            "startedAt": started_at,
            "status": "failed",
            "active": False,
            "finishedAt": finished_at,
            "heartbeatAt": terminal_heartbeat_at,
            "summary": summary,
            "taskProgress": terminal_progress,
        },
    )

    for payload in (task_live_payload("fetch", summary=True), task_live_payload("fetch")):
        _assert_terminal_fetch_payload(
            payload,
            status="failed",
            phase_key="failed",
            finished_at=finished_at,
            heartbeat_at=terminal_heartbeat_at,
            output_count=0,
            raw_kept_count=0,
        )
        summary_value = payload.get("summary")
        assert isinstance(summary_value, Mapping)
        assert summary_value.get("outputCount") == 0
        assert summary_value.get("rawKeptCount") == 0


def test_get_task_live_payload_fetch_terminal_canceled_reports_partial_output_and_stops_work() -> (
    None
):
    run_id = "fetch_live_summary_terminal_canceled"
    started_at = "2026-03-08T10:00:00.000Z"
    finished_at = "2026-03-08T10:05:00.000Z"
    heartbeat_at = "2026-03-08T10:05:01.000Z"
    summary = {
        "sourceCount": 3,
        "successfulSources": 1,
        "failedSources": 1,
        "excludedSources": 0,
        "outputCount": 4,
        "rawKeptCount": 6,
        "sourceKeptCount": 6,
        "canonicalKept": 6,
        "finalOutput": 4,
        "outputBasis": "deduplicated",
    }
    progress = active_progress(
        "executing_sources",
        "Executing sources",
        {
            "sourceCount": 3,
            "resolvedSources": 1,
            "runningTasks": 2,
            "queuedTasks": 2,
            # Legacy task artifact raw output; the canceled report summary below
            # owns the partial deduplicated 4.
            "outputCount": 6,
            "rawKeptCount": 6,
            "failedSources": 1,
            "excludedSources": 0,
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
    admin_bridge.save_json_atomic(
        admin_bridge.JOBS_FETCH_TASKS_PATH,
        {
            "taskType": "fetch",
            "runId": run_id,
            "startedAt": started_at,
            "status": "running",
            "active": True,
            "summary": summary,
            "taskProgress": progress,
        },
    )
    _start_fetch_lifecycle(
        run_id=run_id,
        started_at=started_at,
        progress=progress,
        summary=summary,
    )

    repaired = repair_fetch_canceled_evidence(
        report_path=admin_bridge.JOBS_FETCH_REPORT_PATH,
        tasks_path=admin_bridge.JOBS_FETCH_TASKS_PATH,
        run_id=run_id,
        finished_at=finished_at,
        load_json_object=admin_bridge.load_json_object,
        save_json_atomic=admin_bridge.save_json_atomic,
        normalize_report=admin_bridge.normalize_fetch_report_contract,
        overwrite_finished=True,
    )
    # Deliberately make only the report stale (failed) while the task artifact
    # remains canceled; the terminal task artifact owns the payload status.
    report = admin_bridge.load_json_object(admin_bridge.JOBS_FETCH_REPORT_PATH, {})
    report["status"] = "failed"
    admin_bridge.save_json_atomic(admin_bridge.JOBS_FETCH_REPORT_PATH, report)
    # Move the task artifact's heartbeat off the finish timestamp.
    tasks = admin_bridge.load_json_object(admin_bridge.JOBS_FETCH_TASKS_PATH, {})
    tasks["heartbeatAt"] = heartbeat_at
    admin_bridge.save_json_atomic(admin_bridge.JOBS_FETCH_TASKS_PATH, tasks)
    # Keep the lifecycle row's active progress: the repaired terminal task
    # artifact is the authoritative canceled status/progress/heartbeat snapshot.
    admin_bridge.cancel_lifecycle_run(
        run_id,
        "fetch",
        finished_at=finished_at,
        terminal_reason="user_abort_requested",
        summary=repaired["summary"],
    )

    for payload in (task_live_payload("fetch", summary=True), task_live_payload("fetch")):
        _assert_terminal_fetch_payload(
            payload,
            status="canceled",
            phase_key="canceled",
            finished_at=finished_at,
            heartbeat_at=heartbeat_at,
            output_count=4,
            raw_kept_count=6,
        )
        summary_value = payload.get("summary")
        assert isinstance(summary_value, Mapping)
        assert summary_value.get("outputCount") == 4
        assert summary_value.get("rawKeptCount") == 6


def test_get_task_live_payload_fetch_terminal_zero_sources_clears_source_work() -> None:
    run_id = "fetch_live_summary_terminal_zero_sources"
    started_at = "2026-03-08T10:00:00.000Z"
    finished_at = "2026-03-08T10:05:00.000Z"
    progress = active_progress(
        "completed",
        "Completed",
        {"sourceCount": 0, "resolvedSources": 0, "runningTasks": 1, "queuedTasks": 2},
    )
    _start_fetch_lifecycle(
        run_id=run_id,
        started_at=started_at,
        progress=progress,
        summary={"sourceCount": 0},
    )
    admin_bridge.finish_lifecycle_run(
        run_id,
        "fetch",
        finished_at=finished_at,
        progress=progress,
        summary={"sourceCount": 0},
    )

    payload = task_live_payload("fetch", summary=True)
    counts = (payload.get("taskProgress") or {}).get("counts") or {}

    assert payload.get("active") is False
    assert counts.get("runningTasks") == 0
    assert counts.get("queuedTasks") == 0
