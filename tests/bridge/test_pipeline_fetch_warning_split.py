"""Pipeline fetch warning splits hard errors, zero-kept and skipped counts."""

from __future__ import annotations

from typing import Any

from tests.helpers.mutation import append_and_return
from tests.helpers.pipeline_service_factory import make_pipeline_service


def test_fetch_failure_warning_reports_split_counts() -> None:
    service = make_pipeline_service()
    report = {
        "summary": {
            "sourceCount": 10,
            "failedSources": 2,
            "hardFailedSources": 1,
            "zeroJobsKeptSources": 2,
            "skippedOrExcludedSources": 3,
        }
    }

    warning = service._fetch_failure_warning(report)

    assert warning is not None
    assert warning["kind"] == "fetch_sources_failed"
    assert warning["failedSources"] == 2
    assert warning["hardFailedSources"] == 1
    assert warning["zeroJobsKeptSources"] == 2
    assert warning["skippedOrExcludedSources"] == 3
    assert warning["sourceCount"] == 10
    assert warning["threshold"] == 3
    assert warning["message"] == (
        "1 of 10 sources had hard errors during fetch; 2 sources kept zero jobs; "
        "3 skipped or excluded."
    )


def test_pipeline_fetch_warning_threshold_stays_unchanged() -> None:
    service = make_pipeline_service()

    def warning_for(hard: int, total: int, **extra: Any) -> dict[str, Any] | None:
        return service._fetch_failure_warning(
            {
                "summary": {
                    "sourceCount": total,
                    "failedSources": hard,
                    "hardFailedSources": hard,
                    **extra,
                }
            }
        )

    assert warning_for(29, 1000) is None
    assert warning_for(35, 1180) is None
    assert warning_for(29, 1000, zeroJobsKeptSources=400, skippedOrExcludedSources=500) is None
    at_threshold = warning_for(30, 1000)
    assert at_threshold is not None
    assert at_threshold["kind"] == "fetch_sources_failed"
    above_threshold = warning_for(36, 1180)
    assert above_threshold is not None
    assert above_threshold["kind"] == "fetch_sources_failed"


def test_pipeline_completes_without_fetch_warning_for_one_error_in_large_run() -> None:
    status: dict[str, Any] = {
        "active": True,
        "runId": "pipeline_1",
        "stage": "starting",
        "progress": {},
        "startedAt": "2026-05-06T18:00:00Z",
        "finishedAt": "",
        "error": "",
        "baselineOutputCount": 10,
        "finalOutputCount": 0,
        "jobsPageLoadedCount": 10,
    }
    finished_runs: list[dict[str, Any]] = []
    service = make_pipeline_service(
        pipeline_status=status,
        current_fetch_output_count=lambda: 42,
        start_fetcher_task=lambda _payload: {
            "started": True,
            "runId": "fetch_1",
            "startedAt": "2026-05-06T18:05:00Z",
        },
        start_sync_task=lambda _action, **_kwargs: {
            "started": True,
            "runId": "sync_1",
            "startedAt": "2026-05-06T18:40:00Z",
        },
        wait_for_sync_completion=lambda _run_id, _timeout_s: {"status": "ok", "summary": {}},
        finish_lifecycle_run=lambda run_id, task_type, **kwargs: append_and_return(
            finished_runs, {"runId": run_id, "taskType": task_type, **kwargs}, {}
        ),
    )
    service._run_discovery_stage = lambda run_id: None  # type: ignore[method-assign]
    service._run_registry_conflict_adjudication_stage = lambda run_id: None  # type: ignore[method-assign]
    service._wait_for_child_report = lambda **_kwargs: {  # type: ignore[method-assign]
        "summary": {
            "failedSources": 1,
            "hardFailedSources": 1,
            "sourceCount": 1180,
            "outputCount": 42,
        }
    }

    service._run_worker("pipeline_1")
    payload = service.get_status_payload()

    assert payload["active"] is False
    assert payload["stage"] == "completed"
    assert payload["completedWithWarnings"] is False
    assert payload["warnings"] == []
    assert finished_runs[-1]["terminal_reason"] == "completed"
