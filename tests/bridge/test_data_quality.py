from __future__ import annotations

import json
import threading
from dataclasses import replace as dataclass_replace
from pathlib import Path
from typing import Any

from src.bridge.data_quality_service import (
    DATA_QUALITY_CHECK_TIMEOUT_S,
    TASK_TYPE,
    DataQualityService,
    data_quality_activity_run_id,
)
from src.bridge.task_launch_fetch_lifecycle import (
    FetchLifecycleContext,
    close_fetch_lifecycle_from_report,
    run_fetch_data_quality_check,
)
from src.bridge.task_lifecycle import TaskLifecycleService
from src.jobs.data_quality_check import DATA_QUALITY_ISSUE_KEYS, DATA_QUALITY_LATEST_FILENAME
from tests.helpers.mutation import append_and_return
from tests.helpers.ops_api import make_ops_api
from tests.helpers.pipeline_service_factory import make_pipeline_service

NOW = "2026-12-18T10:00:00+00:00"


def _save(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload), encoding="utf-8")


def _load(path: Path, default: Any) -> Any:
    try:
        payload = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return default
    return payload if isinstance(payload, dict) else default


def _row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "title": "Gameplay Engineer",
        "company": "Acme Games",
        "city": "Berlin",
        "country": "Germany",
        "locationSummary": "Berlin, Germany",
        "locations": [{"city": "Berlin", "country": "Germany"}],
        "jobLink": "https://example.test/jobs/1",
    }
    row.update(overrides)
    return row


def _clean_rows(count: int) -> list[dict[str, Any]]:
    return [
        _row(
            title=f"Gameplay Engineer {index}",
            company=f"Studio {index}",
            jobLink=f"https://example.test/jobs/{index}",
        )
        for index in range(count)
    ]


class FakeLifecycle:
    def __init__(self) -> None:
        self.rows_data: list[dict[str, Any]] = []
        self.calls: list[tuple[str, str, str, dict[str, Any]]] = []

    def rows(self) -> list[dict[str, Any]]:
        return [dict(row) for row in self.rows_data]

    def start_run(self, *, run_id: str, task_type: str, **kwargs: Any) -> dict[str, Any]:
        self.calls.append(("start", run_id, task_type, dict(kwargs)))
        row = {
            "runId": run_id,
            "taskType": task_type,
            "status": "running",
            "summary": dict(kwargs.get("summary") or {}),
        }
        self.rows_data.append(row)
        return dict(row)

    def _end(self, status: str, run_id: str, task_type: str, **kwargs: Any) -> dict[str, Any]:
        self.calls.append((status, run_id, task_type, dict(kwargs)))
        for row in self.rows_data:
            if row["runId"] == run_id and row["taskType"] == task_type:
                row["status"] = status
                row["terminalReason"] = kwargs.get("terminal_reason", "")
                row["summary"] = dict(kwargs.get("summary") or {})
        return {"runId": run_id, "taskType": task_type, "status": status}

    def finish_run(self, run_id: str, task_type: str, **kwargs: Any) -> dict[str, Any]:
        return self._end("succeeded", run_id, task_type, **kwargs)

    def fail_run(self, run_id: str, task_type: str, **kwargs: Any) -> dict[str, Any]:
        return self._end("failed", run_id, task_type, **kwargs)


def _service(
    tmp_path: Path,
    *,
    rows: Any = None,
    lifecycle: Any = None,
    **overrides: Any,
) -> DataQualityService:
    feed_path = tmp_path / "jobs-unified.json"
    if rows is not None:
        _save(feed_path, rows)
    kwargs: dict[str, Any] = {
        "feed_path": feed_path,
        "lifecycle": lifecycle,
        "now_iso": lambda: NOW,
        "bridge_log": lambda *_args, **_kwargs: None,
        "save_json_atomic": _save,
    }
    kwargs.update(overrides)
    return DataQualityService(**kwargs)


def _latest(tmp_path: Path) -> dict[str, Any]:
    payload = json.loads((tmp_path / DATA_QUALITY_LATEST_FILENAME).read_text(encoding="utf-8"))
    return payload if isinstance(payload, dict) else {}


def test_service_writes_latest_result_and_one_activity(tmp_path: Path) -> None:
    lifecycle = FakeLifecycle()
    service = _service(tmp_path, rows=_clean_rows(2), lifecycle=lifecycle)

    result = service.run(run_id="pipeline_1", task_type="pipeline")

    assert result["status"] == "clean"
    assert result["runId"] == "pipeline_1"
    assert result["sourceTaskType"] == "pipeline"
    assert result["activityRecorded"] is True
    assert result["durationMs"] >= 0
    assert _latest(tmp_path) == result
    rows = lifecycle.rows()
    assert len(rows) == 1
    row = rows[0]
    assert row["taskType"] == TASK_TYPE
    assert row["runId"] == "data_quality_pipeline_1"
    assert row["status"] == "succeeded"
    assert row["terminalReason"] == "completed"
    assert row["summary"]["sourceRunId"] == "pipeline_1"
    assert row["summary"]["sourceTaskType"] == "pipeline"
    assert row["summary"]["counts"]["nonJobTitles"] == 0
    assert row["summary"]["percentages"]["duplicates"] == 0.0
    assert row["summary"]["examples"]["nonJobTitles"] == []
    assert row["summary"]["thresholds"]["badSevereRatio"] == 0.05
    assert [call[0] for call in lifecycle.calls] == ["start", "succeeded"]


def test_activity_entry_is_written_once_per_source_run(tmp_path: Path) -> None:
    lifecycle = FakeLifecycle()
    service = _service(tmp_path, rows=_clean_rows(1), lifecycle=lifecycle)

    first = service.run(run_id="pipeline_2", task_type="pipeline")
    second = service.run(run_id="pipeline_2", task_type="pipeline")

    assert first["activityRecorded"] is True
    assert second["activityRecorded"] is False
    assert second["deduplicated"] is True
    assert second["status"] == "clean"
    assert second["schemaVersion"] == 1
    assert second["errorCode"] == ""
    assert set(second["examples"]) == set(DATA_QUALITY_ISSUE_KEYS)
    assert len(lifecycle.rows()) == 1
    assert [call[0] for call in lifecycle.calls] == ["start", "succeeded"]


def test_running_activity_row_is_not_deduped_as_terminal(tmp_path: Path) -> None:
    lifecycle = FakeLifecycle()
    lifecycle.rows_data.append(
        {
            "runId": "data_quality_pipeline_stale",
            "taskType": TASK_TYPE,
            "status": "running",
            "summary": {"stage": "data_quality", "status": "running"},
        }
    )
    service = _service(tmp_path, rows=_clean_rows(1), lifecycle=lifecycle)

    result = service.run(run_id="pipeline_stale", task_type="pipeline")

    assert result["status"] == "clean"
    assert result["activityRecorded"] is True
    assert "deduplicated" not in result
    assert [call[0] for call in lifecycle.calls] == ["start", "succeeded"]


def test_missing_feed_records_visible_failed_activity_and_latest(tmp_path: Path) -> None:
    lifecycle = FakeLifecycle()
    service = _service(tmp_path, lifecycle=lifecycle)

    result = service.run(run_id="fetch_missing", task_type="fetch")

    assert result["status"] == "failed"
    assert result["errorCode"] == "feed_missing"
    assert result["activityRecorded"] is True
    assert _latest(tmp_path)["errorCode"] == "feed_missing"
    row = lifecycle.rows()[0]
    assert row["status"] == "failed"
    assert row["terminalReason"] == "feed_missing"
    assert row["summary"]["status"] == "failed"
    assert row["summary"]["errorCode"] == "feed_missing"
    assert row["summary"]["sourceTaskType"] == "fetch"


def test_bad_and_warning_results_record_expected_statuses(tmp_path: Path) -> None:
    bad_lifecycle = FakeLifecycle()
    bad_dir = tmp_path / "bad"
    bad_dir.mkdir()
    bad_service = _service(bad_dir, rows=[_row(title="Privacy Policy")], lifecycle=bad_lifecycle)
    bad_result = bad_service.run(run_id="pipeline_bad", task_type="pipeline")
    assert bad_result["status"] == "bad"
    bad_row = bad_lifecycle.rows()[0]
    assert bad_row["status"] == "failed"
    assert bad_row["terminalReason"] == "data_quality_bad"
    assert bad_row["summary"]["examples"]["nonJobTitles"]

    warning_dir = tmp_path / "warning"
    warning_dir.mkdir()
    warning_lifecycle = FakeLifecycle()
    warning_service = _service(
        warning_dir,
        rows=[_row(title="Privacy Policy")] + _clean_rows(20),
        lifecycle=warning_lifecycle,
    )
    warning_result = warning_service.run(run_id="pipeline_warning", task_type="pipeline")
    assert warning_result["status"] == "warnings"
    warning_row = warning_lifecycle.rows()[0]
    assert warning_row["status"] == "succeeded"
    assert warning_row["terminalReason"] == "completed_with_warnings"


def test_live_scale_check_timeout_is_a_warning_with_partial_counts(tmp_path: Path) -> None:
    gate = threading.Event()
    total_rows = 39_573

    def slow_check(*_args: Any, progress: Any = None, **_kwargs: Any) -> dict[str, Any]:
        assert callable(progress)
        counts = {key: 0 for key in DATA_QUALITY_ISSUE_KEYS}
        counts["junkLocations"] = 142
        counts["duplicates"] = 37
        progress(total_rows, counts)
        gate.wait(0.5)
        return {"status": "clean"}

    lifecycle = FakeLifecycle()
    service = _service(tmp_path, lifecycle=lifecycle, check_fn=slow_check, timeout_s=0.01)

    try:
        result = service.run(run_id="pipeline_timeout", task_type="pipeline")
    finally:
        gate.set()

    assert result["status"] == "warnings"
    assert result["partial"] is True
    assert result["errorCode"] == "check_timeout"
    assert result["totalRows"] == total_rows
    assert result["counts"]["junkLocations"] == 142
    assert result["counts"]["duplicates"] == 37
    assert result["percentages"]["junkLocations"] == 0.36
    assert "timed out" in result["statusReason"].lower()
    assert "partial" in result["statusReason"].lower()
    assert result["activityRecorded"] is True
    assert _latest(tmp_path)["status"] == "warnings"
    assert _latest(tmp_path)["partial"] is True
    row = lifecycle.rows()[0]
    assert row["status"] == "succeeded"
    assert row["terminalReason"] == "completed_with_warnings"
    assert row["summary"]["partial"] is True
    assert row["summary"]["counts"]["junkLocations"] == 142
    assert lifecycle.calls[-1][3]["progress"]["phaseKey"] == "timeout"
    assert "partial" in lifecycle.calls[-1][3]["progress"]["phaseLabel"].lower()


def test_check_exception_is_visible_as_failed_result(tmp_path: Path) -> None:
    def broken_check(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
        raise RuntimeError("feed parser exploded")

    lifecycle = FakeLifecycle()
    service = _service(tmp_path, lifecycle=lifecycle, check_fn=broken_check)

    result = service.run(run_id="pipeline_crash", task_type="pipeline")

    assert result["status"] == "failed"
    assert result["errorCode"] == "check_exception"
    assert "feed parser exploded" in result["error"]
    assert lifecycle.rows()[0]["terminalReason"] == "check_exception"


def test_service_activity_start_failure_still_runs_check_and_writes_latest(
    tmp_path: Path,
) -> None:
    class BrokenLifecycle:
        def rows(self) -> list[dict[str, Any]]:
            return []

        def start_run(self, **_kwargs: Any) -> dict[str, Any]:
            raise RuntimeError("lifecycle locked")

    service = _service(tmp_path, rows=_clean_rows(1), lifecycle=BrokenLifecycle(), timeout_s=5.0)

    result = service.run(run_id="pipeline_no_activity", task_type="pipeline")

    assert result["status"] == "clean"
    assert result["activityRecorded"] is False
    assert _latest(tmp_path)["status"] == "clean"


def test_data_quality_summary_survives_lifecycle_compaction(tmp_path: Path) -> None:
    lifecycle = TaskLifecycleService(
        path=tmp_path / "task-lifecycle.json",
        lock=threading.RLock(),
        load_json_object=_load,
        save_json_atomic=_save,
        now_iso=lambda: NOW,
        parse_iso=lambda _value: None,
    )
    lifecycle.start_run(
        run_id="data_quality_compact",
        task_type=TASK_TYPE,
        started_at=NOW,
        stage="data_quality",
        progress={"active": True, "phaseKey": "checking"},
        summary={"stage": "data_quality", "status": "running"},
    )
    lifecycle.finish_run(
        "data_quality_compact",
        TASK_TYPE,
        finished_at=NOW,
        terminal_reason="completed",
        summary={
            "stage": "data_quality",
            "status": "clean",
            "statusReason": "all checked data quality rules passed",
            "sourceRunId": "pipeline_compact",
            "sourceTaskType": "pipeline",
            "totalRows": 2,
            "emptyFeed": False,
            "counts": {"nonJobTitles": 0, "duplicates": 1, "totalRows": 2},
            "percentages": {"nonJobTitles": 0.0, "duplicates": 50.0},
            "examples": {
                "nonJobTitles": [],
                "duplicates": [{"title": "Role", "company": "Acme", "value": "Berlin, Germany"}],
                "ignored": "not-a-list",
            },
            "thresholds": {"badSevereRatio": 0.05, "badMetadataRatio": 0.25},
            "errorCode": "",
            "error": "",
            "checkedAt": NOW,
            "durationMs": 12,
            "unexpectedNested": {"drop": "me"},
        },
        progress={"active": False, "phaseKey": "completed"},
    )

    row = lifecycle.rows()[0]
    summary = row["summary"]
    assert summary["status"] == "clean"
    assert summary["sourceRunId"] == "pipeline_compact"
    assert summary["totalRows"] == 2
    assert summary["durationMs"] == 12
    assert summary["counts"]["duplicates"] == 1
    assert summary["percentages"]["duplicates"] == 50.0
    assert summary["thresholds"]["badSevereRatio"] == 0.05
    assert summary["examples"]["duplicates"] == [
        {"title": "Role", "company": "Acme", "value": "Berlin, Germany"}
    ]
    assert summary["examples"]["nonJobTitles"] == []
    assert "ignored" not in summary["examples"]
    assert "unexpectedNested" not in summary


def test_pipeline_completion_runs_data_quality_callback_once() -> None:
    calls: list[dict[str, Any]] = []
    service = make_pipeline_service(
        pipeline_data_quality_callback=lambda payload: append_and_return(
            calls, dict(payload), {"status": "clean", "activityRecorded": True}
        ),
    )
    service._status.update(
        {
            "runId": "pipeline_dq",
            "startedAt": "2026-05-06T19:00:00Z",
            "baselineOutputCount": 0,
            "jobsPageLoadedCount": 0,
        }
    )

    service._set_completed(status="ok", final_output_count=2)
    service._set_completed(status="ok", final_output_count=2)

    assert len(calls) == 1
    assert calls[0]["runId"] == "pipeline_dq"
    assert calls[0]["status"] == "completed"


def test_pipeline_data_quality_callback_skips_failed_runs_and_logs_errors() -> None:
    logs: list[tuple[str, str]] = []
    calls: list[dict[str, Any]] = []
    failed_service = make_pipeline_service(
        pipeline_data_quality_callback=lambda payload: append_and_return(calls, dict(payload), {}),
    )
    failed_service._status.update({"runId": "pipeline_err", "startedAt": "2026-05-06T19:00:00Z"})
    failed_service._set_completed(status="error")
    assert calls == []

    broken_service = make_pipeline_service(
        bridge_log=lambda level, event, **_fields: logs.append((level, event)),
        pipeline_data_quality_callback=lambda _payload: (_ for _ in ()).throw(
            RuntimeError("data quality service down")
        ),
    )
    broken_service._status.update(
        {
            "runId": "pipeline_broken",
            "startedAt": "2026-05-06T19:00:00Z",
            "baselineOutputCount": 0,
            "jobsPageLoadedCount": 0,
        }
    )
    broken_service._set_completed(status="ok", final_output_count=1)
    assert ("warning", "jobs_pipeline_data_quality_failed") in logs


def _fetch_ctx(
    tmp_path: Path, events: list[tuple[str, str]], **overrides: Any
) -> FetchLifecycleContext:
    kwargs: dict[str, Any] = {
        "jobs_fetch_report": tmp_path / "jobs-fetch-report.json",
        "jobs_fetch_tasks": tmp_path / "jobs-fetch-tasks.json",
        "approval_state": tmp_path / "source-approval-state.json",
        "now_iso": lambda: "2026-12-18T10:00:00+00:00",
        "bridge_log": lambda level, event, **_fields: events.append((level, event)),
        "pid_is_running": lambda _pid: True,
        "normalize_fetch_report_contract": lambda payload: payload,
        "load_json_object": _load,
        "load_runtime_evidence": None,
        "save_json_atomic": _save,
        "finish_lifecycle_run": lambda run_id, _task_type, **_kwargs: append_and_return(
            events, ("finish", run_id), {}
        ),
        "fail_lifecycle_run": lambda *_args, **_kwargs: {},
        "cancel_lifecycle_run": lambda *_args, **_kwargs: {},
        "heartbeat_lifecycle_run": lambda *_args, **_kwargs: {},
        "get_lifecycle_row": lambda _run_id, _task_type: None,
        "mirror_fetch_source_runs": lambda _report: True,
        "mirror_jobs_feed_rows": lambda _report: True,
        "run_data_quality_check": lambda run_id: append_and_return(events, ("dq", run_id), {}),
    }
    kwargs.update(overrides)
    return FetchLifecycleContext(**kwargs)


def _write_fetch_report(tmp_path: Path, *, summary: dict[str, Any] | None = None) -> None:
    _save(
        tmp_path / "jobs-fetch-report.json",
        {
            "runId": "fetch_1",
            "startedAt": "2026-12-18T09:59:00+00:00",
            "finishedAt": "2026-12-18T10:00:00+00:00",
            "summary": summary if summary is not None else {"outputCount": 2},
            "taskProgress": {
                "active": False,
                "phaseKey": "completed",
                "counts": {"outputCount": 2},
            },
            "sources": [{"name": "source_1"}],
        },
    )


def test_fetch_close_runs_data_quality_after_lifecycle_finish(tmp_path: Path) -> None:
    _write_fetch_report(tmp_path)
    events: list[tuple[str, str]] = []
    ctx = _fetch_ctx(tmp_path, events)

    assert close_fetch_lifecycle_from_report(ctx, run_id="fetch_1") is True
    assert [item for item in events if item[0] in {"finish", "dq"}] == [
        ("finish", "fetch_1"),
        ("dq", "fetch_1"),
    ]


def test_fetch_close_skips_data_quality_for_pipeline_child_and_failed_reports(
    tmp_path: Path,
) -> None:
    _write_fetch_report(tmp_path)
    events: list[tuple[str, str]] = []
    pipeline_ctx = _fetch_ctx(
        tmp_path,
        events,
        get_lifecycle_row=lambda _run_id, _task_type: {"parentTaskType": "pipeline"},
    )
    assert close_fetch_lifecycle_from_report(pipeline_ctx, run_id="fetch_1") is True
    assert [event for kind, event in events if kind == "dq"] == []

    failure_events: list[tuple[str, str]] = []
    failure_dir = tmp_path / "failure"
    failure_dir.mkdir()
    _write_fetch_report(failure_dir, summary={"status": "error", "error": "boom"})
    failure_ctx = _fetch_ctx(failure_dir, failure_events)
    close_fetch_lifecycle_from_report(failure_ctx, run_id="fetch_1")
    assert [kind for kind, _event in failure_events if kind == "dq"] == []


def test_fetch_data_quality_callback_failure_is_logged_not_raised() -> None:
    events: list[tuple[str, str]] = []

    def fail(_run_id: str) -> None:
        raise RuntimeError("dq down")

    result = run_fetch_data_quality_check(
        fail,
        run_id="fetch_boom",
        bridge_log=lambda level, event, **_fields: events.append((level, event)),
    )
    assert result is None
    assert ("warning", "jobs_fetch_data_quality_check_failed") in events


def test_bootstrap_success_close_runs_fetch_data_quality_hook(tmp_path: Path) -> None:
    from tests.bridge.test_task_launch_bootstrap import (
        _task_launch_api,
        _write_bootstrap_artifacts,
    )

    calls: list[str] = []
    api = _task_launch_api(tmp_path)
    api._deps = dataclass_replace(
        api._deps,
        run_data_quality_check=lambda run_id: append_and_return(calls, run_id, {}),
    )
    staging_dir = api._bootstrap_staging_dir("jobs_bootstrap_test")
    staging_dir.mkdir(parents=True)
    _write_bootstrap_artifacts(staging_dir)

    closed = api._close_bootstrap_from_staging(
        run_id="jobs_bootstrap_test",
        staging_dir=staging_dir,
        report_shell=api._bootstrap_report_shell(
            run_id="jobs_bootstrap_test",
            started_at="2026-12-18T09:59:00+00:00",
            schema_version=1,
        ),
        normalize_fetch_report_contract=lambda payload: payload,
        save_json_atomic=_save,
        finish_lifecycle_run=lambda *_args, **_kwargs: {},
        fail_lifecycle_run=lambda *_args, **_kwargs: {},
    )

    assert closed is True
    assert calls == ["jobs_bootstrap_test"]
    assert not staging_dir.exists()


def test_data_quality_detail_reports_feed_publish_count_mismatch(tmp_path: Path) -> None:
    from src.storage import BaluffoStore, JobRuntimeStore
    from tests.helpers.pipeline_store_shapes import make_store_row

    db_rows = [make_store_row(f"availability_dq_{index:04d}", index=index) for index in (1, 2)]
    with BaluffoStore(tmp_path) as store:
        store.set_authority_mode("jobsFeed", "sqlite", reason="test-seed")
        JobRuntimeStore(store).replace_feed(run_id="seed", rows=db_rows)
    lifecycle = FakeLifecycle()
    service = _service(tmp_path, rows=[_row()], lifecycle=lifecycle)

    result = service.run(run_id="pipeline_mismatch", task_type="pipeline")

    assert result["status"] == "warnings"
    assert result["errorCode"] == "jobs_feed_publish_mismatch"
    assert "feed rows=1, DB published rows=2, feed state rows=2" in result["statusReason"]
    integrity = result["feedPublishIntegrity"]
    assert integrity["ok"] is False
    assert integrity["feedRowCount"] == 1
    assert integrity["dbRowCount"] == 2
    assert integrity["feedStateRowCount"] == 2
    assert integrity["lifecycleReconciliation"]["likelyRemovedWithoutTombstone"] == 0
    assert integrity["lifecycleReconciliation"]["activeMissingFromDb"] == 0
    assert integrity["lifecycleReconciliation"]["archivedWithTombstone"] == 0
    assert _latest(tmp_path)["feedPublishIntegrity"]["ok"] is False
    row = lifecycle.rows()[0]
    assert row["status"] == "succeeded"
    assert row["terminalReason"] == "completed_with_warnings"

    def load(path: Path, default: Any) -> Any:
        try:
            payload = json.loads(Path(path).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return default
        return payload if isinstance(payload, dict) else default

    api = make_ops_api(tmp_path, deps_overrides={"load_json_object": load})
    exposed = api.compute_ops_health()["dataQuality"]["feedPublishIntegrity"]
    assert exposed["ok"] is False
    assert exposed["feedRowCount"] == 1
    assert exposed["dbRowCount"] == 2
    assert exposed["feedStateRowCount"] == 2


def test_ops_api_exposes_latest_data_quality_result(tmp_path: Path) -> None:
    lifecycle = FakeLifecycle()
    service = _service(tmp_path, rows=_clean_rows(1), lifecycle=lifecycle)
    service.run(run_id="pipeline_api", task_type="pipeline")

    def load(path: Path, default: Any) -> Any:
        try:
            payload = json.loads(Path(path).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return default
        return payload if isinstance(payload, dict) else default

    api = make_ops_api(tmp_path, deps_overrides={"load_json_object": load})

    lightweight = api.compute_ops_health()
    assert lightweight["dataQuality"]["runId"] == "pipeline_api"
    assert lightweight["dataQuality"]["status"] == "clean"
    summary = api.compute_ops_dashboard_health_summary()
    assert summary["dataQuality"]["runId"] == "pipeline_api"
    full = api.compute_ops_dashboard_health()
    assert full["dataQuality"]["runId"] == "pipeline_api"


def test_ops_api_data_quality_is_empty_without_sidecar(tmp_path: Path) -> None:
    api = make_ops_api(tmp_path)

    assert api.compute_ops_health()["dataQuality"] == {}
    assert api.compute_ops_dashboard_health_summary()["dataQuality"] == {}
    assert api.compute_ops_dashboard_health()["dataQuality"] == {}


def test_data_quality_constants_are_final() -> None:
    assert TASK_TYPE == "data_quality"
    assert DATA_QUALITY_CHECK_TIMEOUT_S >= 120.0
    assert data_quality_activity_run_id("abc") == "data_quality_abc"
    assert data_quality_activity_run_id("") == "data_quality_unspecified"
