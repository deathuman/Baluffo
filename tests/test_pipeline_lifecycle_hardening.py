from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from src.bridge.pipeline_service import PipelineRuntime, PipelineService
from src.jobs.common.contracts_fetch_report import normalize_fetch_report_payload
from src.jobs.pipeline_runtime_summary import (
    PipelineTaskRuntime,
    build_fetch_live_task_payload_from_snapshot,
    build_fetch_task_progress_payload,
    capture_fetch_task_payload_snapshot,
)
from tests.helpers.job_fixtures import _fixture_json
from tests.helpers.mutation import append_and_return
from tests.helpers.report_state import make_parse_iso

make_parse_iso = make_parse_iso


class FakeLock:
    def __enter__(self):
        return self

    def __exit__(self, *args):
        return None


def test_fetch_task_progress_merges_setup_progress_counts() -> None:
    progress = build_fetch_task_progress_payload(
        phase_key="deduplicating",
        phase_label="Deduplicating jobs",
        task_rows={},
        extra_counts={"lifecycleRows": 42},
    )

    assert progress["counts"]["lifecycleRows"] == 42


def test_live_task_progress_carries_setup_progress_counts() -> None:
    runtime = PipelineTaskRuntime(setup_progress_counts={"lifecycleRows": 42})

    payload = build_fetch_live_task_payload_from_snapshot(
        capture_fetch_task_payload_snapshot(runtime), report_path="report.json"
    )

    assert payload["taskProgress"]["counts"]["lifecycleRows"] == 42


def test_terminal_task_payload_uses_report_progress_not_stale_runtime_counts() -> None:
    runtime = PipelineTaskRuntime(run_id="fetch_1", current_output_count=110)
    terminal_progress = {
        "active": False,
        "phaseKey": "completed",
        "phaseLabel": "Completed",
        "mode": "determinate",
        "ratio": 1.0,
        "counts": {
            "sourceCount": 3,
            "outputCount": 87,
            "rawKeptCount": 23,
            "sourceKeptCount": 23,
            "seededCanonicalCount": 87,
            "canonicalKept": 110,
            "finalOutputCount": 87,
            "outputBasis": "deduplicated",
        },
    }

    payload = build_fetch_live_task_payload_from_snapshot(
        capture_fetch_task_payload_snapshot(runtime),
        report_path="report.json",
        finished_at="2026-03-22T12:00:03Z",
        terminal_summary={
            "outputCount": 87,
            "rawKeptCount": 23,
            "canonicalKept": 110,
            "seededCanonicalCount": 87,
            "outputBasis": "deduplicated",
        },
        terminal_progress=terminal_progress,
    )

    assert payload["taskProgress"]["phaseKey"] == "completed"
    assert payload["taskProgress"]["counts"] == terminal_progress["counts"]
    assert payload["summary"]["outputCount"] == 87
    assert payload["summary"]["rawKeptCount"] == 23


def test_fetch_report_live_progress_keeps_relocated_lifecycle_row_count() -> None:
    payload = {
        "taskProgress": {
            "active": True,
            "phaseKey": "deduplicating",
            "phaseLabel": "Deduplicating jobs",
            "mode": "indeterminate",
            "ratio": 0.0,
            "counts": {"lifecycleRows": 12, "sourceCount": 3},
        },
        "runtime": {"setupTiming": {"counts": {"lifecycleRows": 12}}},
    }

    jobs = normalize_fetch_report_payload(payload)

    assert jobs["taskProgress"]["counts"]["lifecycleRows"] == 12
    assert jobs["runtime"]["setupTiming"]["counts"]["lifecycleRows"] == 12


def test_fetch_task_progress_ratio_is_count_based() -> None:
    progress = build_fetch_task_progress_payload(
        phase_key="executing_sources",
        phase_label="Executing sources",
        task_rows={
            "a": {"status": "ok"},
            "b": {"status": "error"},
            "c": {"status": "excluded"},
            "d": {"status": "running"},
            "e": {"status": "queued"},
        },
        output_count=12,
    )

    assert progress["ratio"] == pytest.approx(0.6)
    assert progress["counts"]["resolvedSources"] == 3
    assert progress["counts"]["totalTasks"] == 5


def test_run_worker_skips_registry_adjudication_before_sync_by_default(
    tmp_path: Path,
) -> None:
    status: dict[str, Any] = {
        "active": True,
        "runId": "pipeline_1",
        "stage": "starting",
        "progress": {},
        "startedAt": "2026-03-22T12:00:00Z",
        "finishedAt": "",
        "error": "",
        "updatesFound": False,
        "refreshRecommended": False,
        "baselineOutputCount": 0,
        "finalOutputCount": 0,
        "jobsPageLoadedCount": 0,
    }
    discovery_report_path = tmp_path / "discovery-report.json"
    fetch_report_path = tmp_path / "fetch-report.json"
    registry_calls: list[dict[str, Any]] = []
    sync_calls: list[tuple[str, str, bool]] = []

    def load_json_object(path: Path, default: Any) -> Any:
        if path == discovery_report_path:
            return _fixture_json("inline/test_pipeline_execution_worker_lifecycle_40.json")
        if path == fetch_report_path:
            return {
                "runId": "fetch_1",
                "startedAt": "2026-03-22T12:00:02Z",
                "finishedAt": "2026-03-22T12:00:03Z",
                "summary": {"outputCount": 12},
            }
        return default

    def start_sync_task(action: str, *, reason: str, automatic: bool) -> dict[str, Any]:
        sync_calls.append((action, reason, automatic))
        return {"started": True, "runId": "sync-123"}

    service = PipelineService(
        pipeline_state_lock=FakeLock(),
        pipeline_status=status,
        runtime=PipelineRuntime(),
        bridge_log=lambda *a, **kw: None,
        now_iso=lambda: "2026-03-22T12:00:04Z",
        parse_iso=make_parse_iso(),
        sync_task_running=lambda: False,
        current_fetch_output_count=lambda: 12,
        load_json_object=load_json_object,
        load_runtime_evidence=load_json_object,
        wait_for_sync_completion=lambda x, y: {"status": "ok", "summary": {}},
        discovery_report_path=discovery_report_path,
        fetch_report_path=fetch_report_path,
        trigger_discovery_task=lambda **kw: (
            200,
            {
                "started": True,
                "runId": "discovery_1",
                "startedAt": "2026-03-22T12:00:00Z",
            },
        ),
        start_fetcher_task=lambda x: {
            "started": True,
            "runId": "fetch_1",
            "startedAt": "2026-03-22T12:00:02Z",
        },
        start_sync_task=start_sync_task,
        get_app_version=lambda: "1.0.0",
        get_projected_run_history=lambda: SimpleNamespace(child_tasks={}),
        run_registry_conflict_adjudication=lambda payload: append_and_return(
            registry_calls, payload, {"checkedFamilyCount": 0, "demoted": 0}
        ),
    )

    service._run_worker("pipeline_1")

    assert registry_calls == []
    assert sync_calls == [("push", "jobs_pipeline", False)]
    assert status["active"] is False
    assert status["stage"] == "completed"
