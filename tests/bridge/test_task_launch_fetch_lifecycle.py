from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from src.bridge.task_launch_fetch_lifecycle import (
    FetchLifecycleContext,
    close_fetch_lifecycle_from_report,
    fetch_launch_failure_path,
    heartbeat_fetch_lifecycle_from_tasks,
    watch_fetch_lifecycle,
    write_fetch_launch_failure,
)
from tests.helpers.mutation import append_and_return


def _load_json_object(path: Path, default: Any) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return default


def _save_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def _ctx(
    tmp_path: Path,
    heartbeats: list[dict[str, Any]],
    failures: list[dict[str, Any]] | None = None,
) -> FetchLifecycleContext:
    return FetchLifecycleContext(
        jobs_fetch_report=tmp_path / "jobs-fetch-report.json",
        jobs_fetch_tasks=tmp_path / "jobs-fetch-tasks.json",
        approval_state=tmp_path / "source-approval-state.json",
        now_iso=lambda: "2026-07-02T10:00:00+00:00",
        bridge_log=lambda *_args, **_kwargs: None,
        pid_is_running=lambda _pid: True,
        normalize_fetch_report_contract=lambda payload: payload,
        load_json_object=_load_json_object,
        load_runtime_evidence=None,
        save_json_atomic=_save_json,
        finish_lifecycle_run=lambda *_args, **_kwargs: {},
        fail_lifecycle_run=lambda run_id, task_type, **kwargs: (
            append_and_return(
                failures,
                {"runId": run_id, "taskType": task_type, **kwargs},
                {},
            )
            if failures is not None
            else {}
        ),
        cancel_lifecycle_run=lambda *_args, **_kwargs: {},
        heartbeat_lifecycle_run=lambda run_id, task_type, **kwargs: append_and_return(
            heartbeats, {"runId": run_id, "taskType": task_type, **kwargs}, {}
        ),
        get_lifecycle_row=lambda _run_id, _task_type: None,
        mirror_fetch_source_runs=lambda _report: True,
        mirror_jobs_feed_rows=lambda _report: True,
    )


def _write_task_state(tmp_path: Path, *, phase_key: str, heartbeat_at: str) -> None:
    _save_json(
        tmp_path / "jobs-fetch-tasks.json",
        {
            "runId": "fetch_1",
            "startedAt": "2026-07-02T09:59:00+00:00",
            "finishedAt": "",
            "heartbeatAt": heartbeat_at,
            "taskProgress": {
                "active": True,
                "phaseKey": phase_key,
                "phaseLabel": phase_key.replace("_", " ").title(),
                "counts": {"setupElapsedMs": 1000},
            },
            "summary": {"queued": 0, "running": 0, "ok": 0, "error": 0, "excluded": 0},
        },
    )


def test_close_fetch_lifecycle_from_report_logs_mirror_timing(tmp_path: Path) -> None:
    report = {
        "runId": "fetch_1",
        "startedAt": "2026-07-02T09:59:00+00:00",
        "finishedAt": "2026-07-02T10:00:00+00:00",
        "summary": {"outputCount": 3},
        "taskProgress": {
            "active": False,
            "phaseKey": "completed",
            "counts": {"outputCount": 3, "rawKeptCount": 5},
        },
        "sources": [{"name": "source_1"}, {"name": "source_2"}],
    }
    (tmp_path / "jobs-fetch-report.json").write_text(json.dumps(report), encoding="utf-8")
    logs: list[tuple[str, str, dict[str, Any]]] = []
    finished: list[dict[str, Any]] = []

    def _bridge_log(level: str, event: str, **fields: Any) -> None:
        logs.append((level, event, fields))

    ctx = replace(
        _ctx(tmp_path, []),
        bridge_log=_bridge_log,
        finish_lifecycle_run=lambda run_id, task_type, **kwargs: append_and_return(
            finished, {"runId": run_id, "taskType": task_type, **kwargs}, {}
        ),
    )

    assert close_fetch_lifecycle_from_report(ctx, run_id="fetch_1") is True
    timings = [
        fields for _level, event, fields in logs if event == "jobs_fetch_lifecycle_close_timing"
    ]
    assert len(timings) == 1
    assert timings[0]["sourceRowCount"] == 2
    assert timings[0]["sourceRunsMirrored"] is True
    assert timings[0]["jobsFeedMirrored"] is True
    assert timings[0]["sourceRunsMirrorMs"] >= 0
    assert timings[0]["jobsFeedMirrorMs"] >= 0
    assert timings[0]["mirrorsMs"] >= 0
    assert finished[-1]["terminal_reason"] == "completed"
    # The terminal row must carry the report's completed progress; otherwise a
    # history row keeps its stale "executing sources / queued 3" snapshot.
    assert finished[-1]["progress"]["phaseKey"] == "completed"
    assert finished[-1]["progress"]["counts"]["rawKeptCount"] == 5
    # Mirror timings stay log-only: the pipeline usually finishes this row from
    # the report first, so a summary mutation here would be dropped by the race.
    assert "sourceRunsMirrorMs" not in finished[-1]["summary"]
    assert "jobsFeedMirrorMs" not in finished[-1]["summary"]


def test_close_fetch_lifecycle_logs_timing_without_feed_mirror_on_failed_summary(
    tmp_path: Path,
) -> None:
    report = {
        "runId": "fetch_1",
        "startedAt": "2026-07-02T09:59:00+00:00",
        "finishedAt": "2026-07-02T10:00:00+00:00",
        "summary": {"status": "failed", "error": "boom", "outputCount": 0},
        "sources": [],
    }
    (tmp_path / "jobs-fetch-report.json").write_text(json.dumps(report), encoding="utf-8")
    logs: list[tuple[str, str, dict[str, Any]]] = []
    failures: list[dict[str, Any]] = []

    def _bridge_log(level: str, event: str, **fields: Any) -> None:
        logs.append((level, event, fields))

    ctx = replace(_ctx(tmp_path, [], failures), bridge_log=_bridge_log)

    assert close_fetch_lifecycle_from_report(ctx, run_id="fetch_1") is True
    assert failures[-1]["terminal_reason"] == "failed"
    timings = [
        fields for _level, event, fields in logs if event == "jobs_fetch_lifecycle_close_timing"
    ]
    assert len(timings) == 1
    assert timings[0]["sourceRunsMirrorMs"] >= 0
    assert timings[0]["sourceRowCount"] == 0
    assert timings[0]["mirrorsMs"] >= 0
    # The feed mirror never runs on a failed summary, so it has no timing field.
    assert "jobsFeedMirrorMs" not in timings[0]
    assert "jobsFeedMirrored" not in timings[0]


def test_fetch_lifecycle_heartbeat_compacts_hot_progress_payload(
    tmp_path: Path,
) -> None:
    heartbeats: list[dict[str, Any]] = []
    ctx = _ctx(tmp_path, heartbeats)
    _save_json(
        tmp_path / "jobs-fetch-tasks.json",
        {
            "runId": "fetch_1",
            "startedAt": "2026-07-02T09:59:00+00:00",
            "finishedAt": "",
            "heartbeatAt": "2026-07-02T10:00:00+00:00",
            "taskProgress": {
                "active": True,
                "phaseKey": "executing_sources",
                "phaseLabel": "Executing sources",
                "mode": "determinate",
                "ratio": 0.5,
                "counts": {
                    "sourceCount": 100,
                    "resolvedSources": 50,
                    "runningTasks": 6,
                    "runningSourceNames": [f"Studio {index}" for index in range(10)],
                    "workItems": [{"name": "do not persist"}],
                    "sources": [{"name": "do not persist"}],
                },
                "workItems": [{"name": "do not persist"}],
            },
            "summary": {
                "outputCount": 200,
                "failedSources": 3,
                "reportPath": "C:/data/jobs-fetch-report.json",
                "outputs": {
                    "report": "C:/data/jobs-fetch-report.json",
                    "rows": [{"name": "do not persist"}],
                },
                "sources": [{"name": "do not persist"}],
                "workItems": [{"name": "do not persist"}],
                "error": "kept as terminal/operator signal",
            },
        },
    )

    heartbeat_fetch_lifecycle_from_tasks(ctx, run_id="fetch_1")

    heartbeat = heartbeats[-1]
    progress = heartbeat["progress"]
    counts = progress["counts"]
    summary = heartbeat["summary"]
    assert progress["phaseKey"] == "executing_sources"
    assert "workItems" not in progress
    assert "workItems" not in counts
    assert "sources" not in counts
    assert counts["runningSourceNames"] == ["Studio 0", "Studio 1", "Studio 2"]
    assert counts["runningSourceNamesTruncated"] is True
    assert summary == {
        "outputCount": 200,
        "failedSources": 3,
        "reportPath": "C:/data/jobs-fetch-report.json",
        "outputs": {"report": "C:/data/jobs-fetch-report.json"},
        "error": "kept as terminal/operator signal",
    }


def test_fetch_lifecycle_heartbeat_gate_suppresses_same_phase_rewrites(
    tmp_path: Path,
) -> None:
    heartbeats: list[dict[str, Any]] = []
    ctx = _ctx(tmp_path, heartbeats)
    gate: dict[str, Any] = {}

    _write_task_state(
        tmp_path,
        phase_key="seeding_existing_output",
        heartbeat_at="2026-07-02T10:00:00+00:00",
    )
    heartbeat_fetch_lifecycle_from_tasks(
        ctx,
        run_id="fetch_1",
        heartbeat_gate=gate,
        min_interval_s=60.0,
    )
    _write_task_state(
        tmp_path,
        phase_key="seeding_existing_output",
        heartbeat_at="2026-07-02T10:00:02+00:00",
    )
    heartbeat_fetch_lifecycle_from_tasks(
        ctx,
        run_id="fetch_1",
        heartbeat_gate=gate,
        min_interval_s=60.0,
    )
    _write_task_state(
        tmp_path,
        phase_key="selecting_sources",
        heartbeat_at="2026-07-02T10:00:04+00:00",
    )
    heartbeat_fetch_lifecycle_from_tasks(
        ctx,
        run_id="fetch_1",
        heartbeat_gate=gate,
        min_interval_s=60.0,
    )

    assert [row["stage"] for row in heartbeats] == [
        "seeding_existing_output",
        "selecting_sources",
    ]


def test_fetch_launch_failure_restores_last_good_report(tmp_path: Path) -> None:
    failures: list[dict[str, Any]] = []
    ctx = _ctx(tmp_path, [], failures)
    previous = {
        "runId": "fetch_good_1",
        "startedAt": "2026-07-02T09:00:00+00:00",
        "finishedAt": "2026-07-02T09:20:00+00:00",
        "summary": {"outputCount": 40267, "failedSources": 556, "sourceCount": 2547},
        "sources": [{"name": "google_sheets", "status": "ok", "keptCount": 30948}],
    }
    _save_json(tmp_path / "jobs-fetch-report.json", previous)
    shell = {
        "runId": "fetch_bad_1",
        "startedAt": "2026-07-02T10:00:00+00:00",
        "finishedAt": "",
        "summary": {"outputCount": 0, "failedSources": 0, "sourceCount": 0},
        "sources": [],
    }

    result = write_fetch_launch_failure(
        ctx,
        run_id="fetch_bad_1",
        started_at="2026-07-02T10:00:00+00:00",
        preset="retry_failed",
        spawn_args=["--only-sources-file", "C:/data/.jobs-fetch-retry-sources.txt"],
        error="[WinError 206] The filename or extension is too long",
        report_shell=shell,
        previous_report=previous,
    )

    assert result["started"] is False
    assert _load_json_object(ctx.jobs_fetch_report, {}) == previous
    failure = _load_json_object(fetch_launch_failure_path(ctx.jobs_fetch_report), {})
    assert failure["runId"] == "fetch_bad_1"
    assert failure["summary"]["error"].startswith("[WinError 206]")
    assert [row["name"] for row in failure["sources"]] == ["jobs_fetcher.py"]
    assert len(failures) == 1
    assert failures[0]["terminal_reason"] == "launch_failed"
    assert failures[0]["summary"]["error"].startswith("[WinError 206]")


def test_fetch_launch_failure_without_previous_report_writes_only_the_sidecar(
    tmp_path: Path,
) -> None:
    ctx = _ctx(tmp_path, [])
    shell = {"runId": "fetch_bad_2", "startedAt": "2026-07-02T10:00:00+00:00", "sources": []}

    write_fetch_launch_failure(
        ctx,
        run_id="fetch_bad_2",
        started_at="2026-07-02T10:00:00+00:00",
        preset="retry_failed",
        spawn_args=[],
        error="spawn denied",
        report_shell=shell,
    )

    assert not ctx.jobs_fetch_report.exists()
    assert fetch_launch_failure_path(ctx.jobs_fetch_report).exists()


def test_fetch_lifecycle_heartbeat_without_gate_preserves_direct_heartbeat_behavior(
    tmp_path: Path,
) -> None:
    heartbeats: list[dict[str, Any]] = []
    ctx = _ctx(tmp_path, heartbeats)
    _write_task_state(
        tmp_path,
        phase_key="initializing_runtime",
        heartbeat_at="2026-07-02T10:00:00+00:00",
    )

    heartbeat_fetch_lifecycle_from_tasks(ctx, run_id="fetch_1")
    heartbeat_fetch_lifecycle_from_tasks(ctx, run_id="fetch_1")

    assert [row["stage"] for row in heartbeats] == [
        "initializing_runtime",
        "initializing_runtime",
    ]


def test_fetch_watch_retries_transient_heartbeat_and_terminal_write_failures(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _write_task_state(
        tmp_path,
        phase_key="executing_sources",
        heartbeat_at="2026-07-02T10:00:00+00:00",
    )
    heartbeats: list[dict[str, Any]] = []
    failures: list[dict[str, Any]] = []
    logs: list[tuple[str, str, dict[str, Any]]] = []
    sleeps: list[float] = []

    def bridge_log(level: str, event: str, **fields: Any) -> None:
        logs.append((level, event, fields))

    heartbeat_calls = 0

    def heartbeat(run_id: str, task_type: str, **kwargs: Any) -> dict[str, Any]:
        nonlocal heartbeat_calls
        heartbeat_calls += 1
        if heartbeat_calls == 1:
            raise OSError("heartbeat write failed")
        heartbeats.append({"runId": run_id, "taskType": task_type, **kwargs})
        return {}

    pid_checks = 0

    def pid_is_running(_pid: int) -> bool:
        nonlocal pid_checks
        pid_checks += 1
        return pid_checks <= 2

    failure_calls = 0

    def fail(run_id: str, task_type: str, **kwargs: Any) -> dict[str, Any]:
        nonlocal failure_calls
        failure_calls += 1
        if failure_calls == 1:
            raise OSError("closeout write failed")
        failures.append({"runId": run_id, "taskType": task_type, **kwargs})
        return {}

    def no_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        if len(sleeps) > 10:
            raise AssertionError("fetch watcher did not converge")

    ctx = replace(
        _ctx(tmp_path, heartbeats, failures),
        bridge_log=bridge_log,
        pid_is_running=pid_is_running,
        heartbeat_lifecycle_run=heartbeat,
        fail_lifecycle_run=fail,
    )
    monkeypatch.setattr("src.bridge.task_launch_fetch_lifecycle.time.sleep", no_sleep)

    watch_fetch_lifecycle(ctx, run_id="fetch_1", pid=123)

    assert heartbeat_calls == 2
    assert len(heartbeats) == 1
    assert failure_calls == 2
    assert len(failures) == 1
    assert failures[0]["terminal_reason"] == "owner_inactive_without_terminal_report"
    retries = [entry for entry in logs if entry[1] == "task_lifecycle_watch_retry"]
    assert [(entry[0], entry[2]["stage"], entry[2]["taskType"]) for entry in retries] == [
        ("warn", "heartbeat", "fetch"),
        ("warn", "terminal_closeout", "fetch"),
    ]
    assert "heartbeat write failed" in retries[0][2]["error"]
    assert "closeout write failed" in retries[1][2]["error"]
