import inspect
import json
import threading
import time
from pathlib import Path
from typing import Any

import pytest

import src.bridge.job_availability_service as availability_service_module
import src.jobs.availability_schedule as availability_schedule_module
from src.bridge.job_availability_service import JobAvailabilityService
from src.bridge.task_lifecycle import TaskLifecycleService
from src.jobs import state_lifecycle_normalization as sl_norm
from src.jobs.availability_schedule import build_availability_sweep_plan
from src.jobs.availability_tombstones import read_availability_tombstones
from src.jobs.availability_validator import DirectResponse, classify_direct_response
from src.jobs.common.datetime_utils import parse_datetime
from src.jobs.feed_reconciliation_lock import (
    clear_finalize_pending,
    mark_finalize_pending,
)
from src.shared.json_io import read_json
from src.shared.utils import now_iso
from src.storage import BaluffoStore, JobRuntimeStore
from tests.helpers.jobs_rows import canonical_feed_row


def _wait_for_sweep(service: JobAvailabilityService, timeout_s: float = 30.0) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if getattr(service, "_sweep_thread", None) is None:
            return True
        time.sleep(0.01)
    return False


def _closed_evidence(url: str) -> dict[str, Any]:
    return classify_direct_response(
        DirectResponse(404, url),
        original_url=url,
        checked_at="2026-07-14T12:05:00+00:00",
    )


def _live_evidence(url: str) -> dict[str, Any]:
    return classify_direct_response(
        DirectResponse(200, url, text="<main>Open role</main>"),
        original_url=url,
        checked_at="2026-07-14T12:05:00+00:00",
    )


class _LifecycleRecorder:
    def __init__(self) -> None:
        self.started: list[dict[str, Any]] = []
        self.heartbeats: list[tuple[str, str, dict[str, Any]]] = []
        self.finished: list[tuple[str, str, dict[str, Any]]] = []
        self.failed: list[tuple[str, str, dict[str, Any]]] = []

    def start_run(self, **kwargs: Any) -> dict[str, Any]:
        self.started.append(dict(kwargs))
        return {}

    def heartbeat_run(self, run_id: str, task_type: str, **kwargs: Any) -> dict[str, Any]:
        self.heartbeats.append((run_id, task_type, dict(kwargs)))
        return {}

    def finish_run(self, run_id: str, task_type: str, **kwargs: Any) -> dict[str, Any]:
        self.finished.append((run_id, task_type, dict(kwargs)))
        return {}

    def fail_run(self, run_id: str, task_type: str, **kwargs: Any) -> dict[str, Any]:
        self.failed.append((run_id, task_type, dict(kwargs)))
        return {}


def test_first_closure_commits_early_while_other_checks_block_in_flight(
    tmp_path: Path,
) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    dead_id = "availability_dead_0"
    live_count = 4
    lifecycle: dict[str, dict[str, Any]] = {
        "job-dead-0": {
            "status": "active",
            "availabilityId": dead_id,
            "availabilityStatus": "available",
            "availabilityVerifiedAt": "2026-07-01T10:00:00+00:00",
            "title": "Dead Role",
            "company": "Studio",
            "jobLink": "https://boards.example/dead/0",
            "source": "fixture",
        }
    }
    feed_rows: list[dict[str, Any]] = []
    dead_row = canonical_feed_row(dead_id)
    dead_row.update({"id": "job-dead-0", "jobLink": "https://boards.example/dead/0"})
    feed_rows.append(dead_row)
    for index in range(live_count):
        availability_id = f"availability_live_{index}"
        link = f"https://boards.example/live/{index}"
        lifecycle[f"job-live-{index}"] = {
            "status": "active",
            "availabilityId": availability_id,
            "availabilityStatus": "available",
            "availabilityVerifiedAt": "2026-07-01T10:00:00+00:00",
            "title": f"Live Role {index}",
            "company": "Studio",
            "jobLink": link,
            "source": "fixture",
        }
        row = canonical_feed_row(availability_id)
        row.update({"id": f"job-live-{index}", "jobLink": link})
        feed_rows.append(row)
    sl_norm.write_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json", lifecycle)
    (data_dir / "jobs-unified.json").write_text(json.dumps(feed_rows), encoding="utf-8")
    with BaluffoStore(data_dir) as storage:
        storage.set_authority_mode("jobsFeed", "sqlite", reason="test-cutover")
        JobRuntimeStore(storage).replace_feed(run_id="seed", rows=feed_rows)
    plan = build_availability_sweep_plan(
        lifecycle,
        None,
        finished_at="2026-07-14T12:00:00+00:00",
        direct_checkpoints={
            "schemaVersion": 1,
            "rows": [
                {
                    "availabilityId": dead_id,
                    "checkedAt": "2026-07-14T11:00:00+00:00",
                    "kind": "direct_closed",
                    "confidence": "definitive",
                }
            ],
        },
    )
    assert plan["rows"][0]["availabilityId"] == dead_id
    (data_dir / "jobs-availability-sweep-plan.json").write_text(json.dumps(plan), encoding="utf-8")

    live_started = threading.Event()
    release_live = threading.Event()

    class Validator:
        def check(self, url: str) -> dict[str, Any]:
            if "/dead/" in url:
                return _closed_evidence(url)
            live_started.set()
            release_live.wait(timeout=5.0)
            return _live_evidence(url)

    service = JobAvailabilityService(
        data_dir=data_dir,
        local_store_factory=lambda: None,
        validator=Validator(),
        enforce_direct=True,
    )
    rewrite_calls: list[int] = []
    real_rewrite = service._rewrite_feeds_batch

    def tracking_rewrite(entries: dict[str, dict[str, Any]]):
        rewrite_calls.append(len(entries))
        return real_rewrite(entries)

    service._rewrite_feeds_batch = tracking_rewrite  # type: ignore[method-assign]
    result = service.start_sweep_from_plan(max_concurrent=2)
    assert result["started"] == 1 + live_count
    try:
        assert live_started.wait(timeout=3.0)
        progress: dict[str, Any] = {}
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            progress = read_json(data_dir / "jobs-availability-sweep-progress.json", {})
            if progress.get("closedCount") == 1 and progress.get("checkedCount") == 1:
                break
            time.sleep(0.01)
        assert progress.get("state") == "in_progress"
        assert progress.get("checkedCount") == 1
        assert progress.get("closedCount") == 1
        assert progress.get("leftCount") == live_count
        assert dead_id not in progress.get("pendingIds", [])
        assert rewrite_calls == [1]
        lifecycle_now = sl_norm.read_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json")
        assert lifecycle_now["job-dead-0"]["availabilityStatus"] == "unavailable"
        json_rows = read_json(data_dir / "jobs-unified.json", [])
        assert len(json_rows) == live_count
        assert all(row["availabilityId"] != dead_id for row in json_rows)
        with BaluffoStore(data_dir) as storage:
            sqlite_rows = JobRuntimeStore(storage).current_rows()
        assert len(sqlite_rows) == live_count
        assert all(row["availabilityId"] != dead_id for row in sqlite_rows)
    finally:
        release_live.set()
    assert _wait_for_sweep(service)
    final_progress = read_json(data_dir / "jobs-availability-sweep-progress.json", {})
    assert final_progress["state"] == "completed"
    assert final_progress["checkedCount"] == 1 + live_count
    assert final_progress["closedCount"] == 1
    assert final_progress["leftCount"] == 0
    assert rewrite_calls == [1, live_count]
    assert len(rewrite_calls) == 2


def test_first_commit_falls_back_to_250_rows_without_closures(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    row_count = 260
    lifecycle = {
        f"job-{index}": {
            "status": "active",
            "availabilityId": f"availability_{index}",
            "availabilityStatus": "available",
            "availabilityVerifiedAt": "2026-07-01T10:00:00+00:00",
            "jobLink": f"https://bulk.example/jobs/{index}",
            "source": "fixture",
        }
        for index in range(row_count)
    }
    feed_rows = [
        {
            **canonical_feed_row(f"availability_{index}"),
            "id": f"job-{index}",
            "jobLink": f"https://bulk.example/jobs/{index}",
        }
        for index in range(row_count)
    ]
    sl_norm.write_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json", lifecycle)
    (data_dir / "jobs-unified.json").write_text(json.dumps(feed_rows), encoding="utf-8")
    with BaluffoStore(data_dir) as storage:
        storage.set_authority_mode("jobsFeed", "json", reason="test-json")
    plan = build_availability_sweep_plan(lifecycle, None, finished_at="2026-07-14T12:00:00+00:00")
    (data_dir / "jobs-availability-sweep-plan.json").write_text(json.dumps(plan), encoding="utf-8")

    class Validator:
        def check(self, _url: str) -> dict[str, Any]:
            return {
                "kind": "direct_unverified",
                "confidence": "unknown",
                "checkedAt": "2026-07-14T12:05:00+00:00",
                "source": "bulk.example",
                "httpStatus": 200,
            }

    logs: list[tuple[str, str, dict[str, Any]]] = []
    service = JobAvailabilityService(
        data_dir=data_dir,
        local_store_factory=lambda: None,
        validator=Validator(),
        enforce_direct=True,
        bridge_log=lambda level, event, **fields: logs.append((level, event, fields)),
    )
    rewrite_calls: list[int] = []
    real_rewrite = service._rewrite_feeds_batch

    def tracking_rewrite(entries: dict[str, dict[str, Any]]):
        rewrite_calls.append(len(entries))
        return real_rewrite(entries)

    service._rewrite_feeds_batch = tracking_rewrite  # type: ignore[method-assign]
    service.start_sweep_from_plan(max_concurrent=4)
    assert _wait_for_sweep(service)
    commit_logs = [
        fields for _, event, fields in logs if event == "availability_sweep_batch_committed"
    ]
    first_batch_logs = [fields for fields in commit_logs if fields.get("trigger") == "first_batch"]
    assert len(first_batch_logs) == 1
    assert first_batch_logs[0]["schedulerIdleMs"] >= 0.0
    assert first_batch_logs[0]["rollingChecksPerSec"] is not None
    assert first_batch_logs[0]["timeoutCount"] == 0
    assert first_batch_logs[0]["errorCount"] == 0
    assert first_batch_logs[0]["hostSummary"]["distinctHosts"] >= 1
    first_rows = first_batch_logs[0]["rows"]
    assert 250 <= first_rows <= 254
    assert first_rows < row_count
    assert len(rewrite_calls) >= 2
    assert rewrite_calls[0] == first_rows
    assert sum(rewrite_calls) == row_count
    progress = read_json(data_dir / "jobs-availability-sweep-progress.json", {})
    assert progress["state"] == "completed"
    assert progress["checkedCount"] == row_count
    assert progress["closedCount"] == 0
    assert progress["leftCount"] == 0


def _sweep_decision_state(
    *,
    count: int = 1,
    closure: bool = False,
    commit_count: int = 1,
    last_commit: float = 100.0,
    active: bool = True,
    pending: bool = False,
) -> Any:
    return availability_service_module._SweepRunState(
        completed=[],
        completed_set=set(),
        pending=["queued"] if pending else [],
        active={"future": "in_flight"} if active else {},
        unflushed_ids=[f"id-{index}" for index in range(count)],
        unflushed_results=[{"closesRow": True}] if closure else [],
        closed_count=0,
        commit_count=commit_count,
        last_commit_monotonic=last_commit,
    )


def test_sweep_flush_decision_closure_coalescing_bounds(tmp_path: Path) -> None:
    clock = [100.0]
    service = JobAvailabilityService(
        data_dir=tmp_path,
        local_store_factory=lambda: None,
        validator=object(),
        sweep_clock=lambda: clock[0],
    )
    first_closure = _sweep_decision_state(commit_count=0, closure=True)
    assert service._sweep_flush_decision(first_closure) == "first_closure"
    first_nonclosure = _sweep_decision_state(commit_count=0, count=249)
    assert service._sweep_flush_decision(first_nonclosure) == ""
    first_fallback = _sweep_decision_state(commit_count=0, count=250)
    assert service._sweep_flush_decision(first_fallback) == "first_batch"

    state = _sweep_decision_state(count=1, closure=True, last_commit=100.0)
    clock[0] = 129.0
    assert service._sweep_flush_decision(state) == ""
    clock[0] = 130.0
    assert service._sweep_flush_decision(state) == ""
    clock[0] = 219.0
    assert service._sweep_flush_decision(state) == ""
    clock[0] = 220.0
    assert service._sweep_flush_decision(state) == "closure"
    clock[0] = 130.0
    state_many = _sweep_decision_state(count=250, closure=True, last_commit=100.0)
    assert service._sweep_flush_decision(state_many) == "closure"
    clock[0] = 129.999
    assert service._sweep_flush_decision(state_many) == ""
    clock[0] = 130.0
    state_249 = _sweep_decision_state(count=249, closure=True, last_commit=100.0)
    assert service._sweep_flush_decision(state_249) == ""
    pool_end = _sweep_decision_state(count=1, active=False, pending=False, commit_count=1)
    assert service._sweep_flush_decision(pool_end) == "pool_end"

    small_batch = JobAvailabilityService(
        data_dir=tmp_path,
        local_store_factory=lambda: None,
        validator=object(),
        sweep_clock=lambda: clock[0],
        apply_batch_size=5,
    )
    clock[0] = 100.0
    bulk_ready = _sweep_decision_state(count=5, closure=True, last_commit=100.0)
    assert small_batch._sweep_flush_decision(bulk_ready) == "batch"


def test_auto_concurrency_ramps_steps_back_freezes_and_records_reason(
    tmp_path: Path,
) -> None:
    class Validator:
        def __init__(self) -> None:
            self.snapshot: dict[str, Any] = {
                "timeoutCount": 0.0,
                "errorCount": 0.0,
                "checkFailedCount": 0.0,
            }

        def timingSnapshot(self) -> dict[str, Any]:
            return dict(self.snapshot)

    clock = [60.0]
    cpu = [6.0]
    validator = Validator()
    probe: dict[str, Any] = {
        "adminP95Ms": 50.0,
        "adminErrorCount": 0,
        "acceptStallCount": 0,
        "adminSamples": 12,
    }
    logs: list[tuple[str, str, dict[str, Any]]] = []
    service = JobAvailabilityService(
        data_dir=tmp_path,
        local_store_factory=lambda: None,
        validator=validator,
        sweep_health_probe=lambda: dict(probe),
        sweep_clock=lambda: clock[0],
        sweep_cpu_clock=lambda: cpu[0],
        bridge_log=lambda level, event, **fields: logs.append((level, event, fields)),
    )

    def fresh_state() -> Any:
        state = availability_service_module._SweepRunState(
            completed=[],
            completed_set=set(),
            pending=[],
            active={},
            unflushed_ids=[],
            unflushed_results=[],
            closed_count=0,
        )
        state.auto_concurrency = True
        state.concurrency_limit = 4
        state.concurrency_ceiling = 16
        state.window_started_monotonic = 0.0
        state.window_checks = 20
        state.window_cpu_started = 0.0
        state.window_timing = {
            "timeoutCount": 0.0,
            "errorCount": 0.0,
            "checkFailedCount": 0.0,
        }
        return state

    state = fresh_state()
    service._maybe_adapt_sweep_concurrency(state)
    assert state.concurrency_limit == 6
    assert state.window_baseline_set is True
    assert state.baseline_failure_rate == 0.0
    assert state.last_window_rate == pytest.approx(20.0 / 60.0)
    clock[0] = 120.0
    cpu[0] = 12.0
    state.window_checks = 30
    service._maybe_adapt_sweep_concurrency(state)
    assert state.concurrency_limit == 8
    assert state.last_window_rate == pytest.approx(30.0 / 60.0)
    assert state.concurrency_limited_by == ""
    clock[0] = 180.0
    cpu[0] = 18.0
    state.window_checks = 30
    service._maybe_adapt_sweep_concurrency(state)
    assert state.concurrency_limit == 6
    assert state.concurrency_ceiling == 6
    assert state.concurrency_limited_by == "throughputPlateau"
    frozen_log_count = len(logs)
    clock[0] = 240.0
    cpu[0] = 24.0
    state.window_checks = 100
    service._maybe_adapt_sweep_concurrency(state)
    assert state.concurrency_limit == 6
    assert state.concurrency_limited_by == "throughputPlateau"
    assert len(logs) == frozen_log_count
    adapted = [fields for _, event, fields in logs if event == "availability_sweep_concurrency"]
    assert adapted[-1]["limitReason"] == "throughputPlateau"
    assert adapted[-1]["previousConcurrency"] == 8
    assert adapted[-1]["concurrency"] == 6

    def reason_after_window(configure: Any) -> tuple[int, str]:
        scenario_validator = Validator()
        scenario_clock = [60.0]
        scenario_cpu = [6.0]
        scenario_probe: dict[str, Any] = {
            "adminP95Ms": 50.0,
            "adminErrorCount": 0,
            "acceptStallCount": 0,
            "adminSamples": 12,
        }
        scenario_service = JobAvailabilityService(
            data_dir=tmp_path,
            local_store_factory=lambda: None,
            validator=scenario_validator,
            sweep_health_probe=lambda: dict(scenario_probe),
            sweep_clock=lambda: scenario_clock[0],
            sweep_cpu_clock=lambda: scenario_cpu[0],
        )
        scenario_state = availability_service_module._SweepRunState(
            completed=[],
            completed_set=set(),
            pending=[],
            active={},
            unflushed_ids=[],
            unflushed_results=[],
            closed_count=0,
        )
        scenario_state.auto_concurrency = True
        scenario_state.concurrency_limit = 4
        scenario_state.concurrency_ceiling = 16
        scenario_state.window_started_monotonic = 0.0
        scenario_state.window_checks = 20
        scenario_state.window_cpu_started = 0.0
        scenario_state.window_timing = {
            "timeoutCount": 0.0,
            "errorCount": 0.0,
            "checkFailedCount": 0.0,
        }
        scenario_service._maybe_adapt_sweep_concurrency(scenario_state)
        assert scenario_state.concurrency_limit == 6
        scenario_clock[0] = 120.0
        scenario_cpu[0] = 12.0
        scenario_state.window_checks = 30
        configure(scenario_validator, scenario_probe)
        scenario_service._maybe_adapt_sweep_concurrency(scenario_state)
        return scenario_state.concurrency_limit, scenario_state.concurrency_limited_by

    assert reason_after_window(lambda _v, p: p.update(adminP95Ms=1500.0)) == (
        4,
        "adminHealth",
    )
    assert reason_after_window(lambda _v, p: p.update(acceptStallCount=1)) == (
        4,
        "adminHealth",
    )

    def timeout_rise(v: Any, _p: Any) -> None:
        v.snapshot["timeoutCount"] = 3.0

    assert reason_after_window(timeout_rise) == (4, "timeoutRate")
    assert reason_after_window(lambda _v, p: p.update(cpuFraction=0.75)) == (4, "cpu")

    cap_state = fresh_state()
    cap_state.concurrency_limit = 16
    cap_state.concurrency_ceiling = 16
    service._maybe_adapt_sweep_concurrency(cap_state)
    assert cap_state.concurrency_limit == 16
    assert cap_state.concurrency_limited_by == ""
    cap_log = [fields for _, event, fields in logs if event == "availability_sweep_concurrency"][-1]
    assert cap_log["limitReason"] == ""
    assert cap_log["poolCeilingReached"] is True


def test_sweep_target_map_resolves_custom_saved_rows_once(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    manifest = {
        "schemaVersion": 2,
        "rows": [
            {
                "availabilityId": "availability_custom",
                "jobLink": "https://private.example/jobs/1",
                "priority": "saved_daily",
                "scope": "custom_saved",
            }
        ],
    }
    (data_dir / "jobs-availability-priority.json").write_text(
        json.dumps(manifest), encoding="utf-8"
    )
    sl_norm.write_job_lifecycle_state(
        data_dir / "local-user-data" / "jobs-custom-availability-state.json",
        {
            "availability_custom": {
                "availabilityId": "availability_custom",
                "availabilityStatus": "unavailable",
                "status": "active",
                "jobLink": "https://private.example/jobs/1",
            }
        },
    )
    service = JobAvailabilityService(
        data_dir=data_dir,
        local_store_factory=lambda: None,
        validator=object(),
        enforce_direct=True,
    )
    targets = service._build_sweep_targets(["availability_custom", "availability_missing"])
    assert "availability_missing" not in targets
    lifecycle_key, scope, state_path, entry = targets["availability_custom"]
    assert lifecycle_key == "availability_custom"
    assert scope == "custom_saved"
    assert state_path == service.custom_lifecycle_path
    assert entry["availabilityId"] == "availability_custom"
    assert entry["availabilityStatus"] == "unavailable"
    assert entry["jobLink"] == "https://private.example/jobs/1"
    assert entry["source"] == "custom_saved"


def test_default_sweep_health_probe_uses_admin_routes_and_accept_metrics(
    monkeypatch: Any,
) -> None:
    from src.bridge import performance_profile

    monkeypatch.setattr(
        performance_profile,
        "snapshot_performance_profile",
        lambda: {
            "routeTimings": {
                "routes": [
                    {
                        "label": "GET /ops/task-state",
                        "count": 5,
                        "p95Ms": 120,
                        "errorCount": 1,
                    },
                    {
                        "label": "GET /ops/dashboard-health",
                        "count": 3,
                        "p95Ms": 900,
                        "errorCount": 0,
                    },
                    {
                        "label": "GET /ops/fetch-kpis",
                        "count": 2,
                        "p95Ms": 80,
                        "errorCount": 0,
                    },
                    {
                        "label": "GET /ops/health",
                        "count": 4,
                        "p95Ms": 40,
                        "errorCount": 0,
                    },
                    {
                        "label": "GET /jobs-unified.json",
                        "count": 50,
                        "p95Ms": 5000,
                        "errorCount": 9,
                    },
                ]
            },
            "acceptMetrics": {"stallCount": 2},
        },
    )
    probe = availability_service_module._default_sweep_health_probe()
    assert probe == {
        "adminP95Ms": 900.0,
        "adminErrorCount": 1,
        "acceptStallCount": 2,
        "adminSamples": 14,
    }


def test_start_sweep_default_auto_concurrency_and_explicit_fixed(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    row_count = 2
    lifecycle = {
        f"job-{index}": {
            "status": "active",
            "availabilityId": f"availability_{index}",
            "availabilityStatus": "available",
            "availabilityVerifiedAt": "2026-07-01T10:00:00+00:00",
            "jobLink": f"https://auto.example/jobs/{index}",
        }
        for index in range(row_count)
    }
    sl_norm.write_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json", lifecycle)
    plan = build_availability_sweep_plan(lifecycle, None, finished_at="2026-07-14T12:00:00+00:00")
    (data_dir / "jobs-availability-sweep-plan.json").write_text(json.dumps(plan), encoding="utf-8")

    class Validator:
        def timingSnapshot(self) -> dict[str, Any]:
            return {}

        def check(self, _url: str) -> dict[str, Any]:
            return {
                "kind": "direct_unverified",
                "confidence": "unknown",
                "checkedAt": "2026-07-14T12:05:00+00:00",
                "source": "auto.example",
                "httpStatus": 200,
            }

    logs: list[tuple[str, str, dict[str, Any]]] = []
    service = JobAvailabilityService(
        data_dir=data_dir,
        local_store_factory=lambda: None,
        validator=Validator(),
        enforce_direct=False,
        bridge_log=lambda level, event, **fields: logs.append((level, event, fields)),
    )
    service.start_sweep_from_plan()
    assert _wait_for_sweep(service)
    started = [fields for _, event, fields in logs if event == "availability_sweep_started"]
    completed = [fields for _, event, fields in logs if event == "availability_sweep_completed"]
    assert started[-1]["autoConcurrency"] is True
    assert started[-1]["concurrency"] == 4
    assert started[-1]["hostSummary"] == {
        "distinctHosts": 1,
        "topHost": "auto.example",
        "topHostCount": row_count,
        "topHostShare": 1.0,
    }
    assert completed[-1]["concurrencyCeiling"] == 16
    assert completed[-1]["concurrency"] == 4

    service.start_sweep_from_plan(max_concurrent=1)
    assert _wait_for_sweep(service)
    started = [fields for _, event, fields in logs if event == "availability_sweep_started"]
    completed = [fields for _, event, fields in logs if event == "availability_sweep_completed"]
    assert started[-1]["autoConcurrency"] is False
    assert started[-1]["concurrency"] == 1
    assert completed[-1]["concurrencyCeiling"] == 1
    assert completed[-1]["concurrency"] == 1


def test_large_known_dead_pool_runs_to_end_in_one_sweep_and_closes_every_dead_row(
    tmp_path: Path,
) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    dead_count = 4026
    live_count = 24
    total = dead_count + live_count
    lifecycle: dict[str, dict[str, Any]] = {}
    feed_rows: list[dict[str, Any]] = []
    checkpoint_rows: list[dict[str, Any]] = []
    for index in range(dead_count):
        availability_id = f"availability_dead_{index}"
        link = f"https://boards.example/dead/{index}"
        lifecycle[f"job-dead-{index}"] = {
            "status": "active",
            "availabilityId": availability_id,
            "availabilityStatus": "available",
            "availabilityVerifiedAt": "2026-07-01T10:00:00+00:00",
            "title": f"Dead Role {index}",
            "company": "Studio",
            "jobLink": link,
            "source": "fixture",
        }
        row = canonical_feed_row(availability_id)
        row.update({"id": f"job-dead-{index}", "jobLink": link})
        feed_rows.append(row)
        checkpoint_rows.append(
            {
                "availabilityId": availability_id,
                "checkedAt": "2026-07-14T11:00:00+00:00",
                "kind": "direct_closed",
                "confidence": "definitive",
            }
        )
    for index in range(live_count):
        availability_id = f"availability_live_{index}"
        link = f"https://boards.example/live/{index}"
        lifecycle[f"job-live-{index}"] = {
            "status": "active",
            "availabilityId": availability_id,
            "availabilityStatus": "available",
            "availabilityVerifiedAt": "2026-07-01T10:00:00+00:00",
            "title": f"Live Role {index}",
            "company": "Studio",
            "jobLink": link,
            "source": "fixture",
        }
        row = canonical_feed_row(availability_id)
        row.update({"id": f"job-live-{index}", "jobLink": link})
        feed_rows.append(row)

    sl_norm.write_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json", lifecycle)
    (data_dir / "jobs-unified.json").write_text(json.dumps(feed_rows), encoding="utf-8")
    with BaluffoStore(data_dir) as storage:
        storage.set_authority_mode("jobsFeed", "sqlite", reason="test-cutover")
        JobRuntimeStore(storage).replace_feed(run_id="seed", rows=feed_rows)

    plan = build_availability_sweep_plan(
        lifecycle,
        None,
        finished_at="2026-07-14T12:00:00+00:00",
        direct_checkpoints={"schemaVersion": 1, "rows": checkpoint_rows},
    )
    assert plan["selectedCount"] == total
    assert plan["deferredCount"] == 0
    assert plan["rows"][0]["availabilityId"] == "availability_dead_0"
    (data_dir / "jobs-availability-sweep-plan.json").write_text(json.dumps(plan), encoding="utf-8")

    class Validator:
        def check(self, url: str) -> dict[str, Any]:
            return _closed_evidence(url) if "/dead/" in url else _live_evidence(url)

    lifecycle_recorder = _LifecycleRecorder()
    logs: list[tuple[str, str, dict[str, Any]]] = []
    service = JobAvailabilityService(
        data_dir=data_dir,
        local_store_factory=lambda: None,
        validator=Validator(),
        enforce_direct=True,
        task_lifecycle=lifecycle_recorder,
        bridge_log=lambda level, event, **fields: logs.append((level, event, fields)),
        apply_batch_size=500,
    )
    rewrite_calls: list[int] = []
    real_rewrite = service._rewrite_feeds_batch

    def tracking_rewrite(entries: dict[str, dict[str, Any]]):
        rewrite_calls.append(len(entries))
        return real_rewrite(entries)

    service._rewrite_feeds_batch = tracking_rewrite  # type: ignore[method-assign]
    result = service.start_sweep_from_plan(max_concurrent=4, pipeline_run_id="pipeline_1")

    assert result["planned"] == total
    assert result["started"] == total
    assert result["checked"] == 0
    assert result["closed"] == 0
    assert result["left"] == total
    assert _wait_for_sweep(service, timeout_s=120.0)

    progress = read_json(data_dir / "jobs-availability-sweep-progress.json", {})
    assert progress["state"] == "completed"
    assert progress["plannedCount"] == total
    assert progress["checkedCount"] == total
    assert progress["closedCount"] == dead_count
    assert progress["leftCount"] == 0
    assert progress["leftReason"] == ""
    assert progress["pipelineRunId"] == "pipeline_1"

    assert len(rewrite_calls) == 10
    assert rewrite_calls[0] < 500
    # A loop tick can collect up to 4 finished checks before the >=500 trigger fires.
    assert all(count <= 500 + 4 - 1 for count in rewrite_calls)
    assert sum(rewrite_calls) == total
    lifecycle_after = sl_norm.read_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json")
    for index in range(dead_count):
        assert lifecycle_after[f"job-dead-{index}"]["availabilityStatus"] == "unavailable"
        assert lifecycle_after[f"job-dead-{index}"]["availabilityClosureOrigin"] == "direct"
    for index in range(live_count):
        assert lifecycle_after[f"job-live-{index}"]["availabilityStatus"] == "available"

    json_rows = read_json(data_dir / "jobs-unified.json", [])
    assert len(json_rows) == live_count
    assert all("dead" not in row["availabilityId"] for row in json_rows)
    with BaluffoStore(data_dir) as storage:
        sqlite_rows = JobRuntimeStore(storage).current_rows()
    assert len(sqlite_rows) == live_count
    assert all("dead" not in row["availabilityId"] for row in sqlite_rows)
    tombstones = read_availability_tombstones(data_dir / "jobs-availability-tombstones.json")
    assert len(tombstones) == dead_count
    checkpoints = read_json(data_dir / "jobs-availability-direct-checkpoints.json", {})
    assert len(checkpoints["rows"]) == total

    sweep_starts = [
        call for call in lifecycle_recorder.started if call["task_type"] == "availability_sweep"
    ]
    assert len(sweep_starts) == 1
    start_call = sweep_starts[0]
    assert start_call["progress"]["counts"]["plannedCount"] == total
    assert start_call["progress"]["counts"]["leftCount"] == total
    assert lifecycle_recorder.heartbeats
    data_quality_starts = [
        call for call in lifecycle_recorder.started if call["task_type"] == "data_quality"
    ]
    assert len(data_quality_starts) == len(rewrite_calls)
    sweep_finishes = [
        item for item in lifecycle_recorder.finished if item[1] == "availability_sweep"
    ]
    assert len(sweep_finishes) == 1
    _run_id, task_type, finish_call = sweep_finishes[0]
    assert task_type == "availability_sweep"
    finish_counts = finish_call["summary"]
    assert finish_counts["plannedCount"] == total
    assert finish_counts["checkedCount"] == total
    assert finish_counts["closedCount"] == dead_count
    assert finish_counts["leftCount"] == 0
    assert finish_counts["leftReason"] == ""
    assert finish_call["progress"]["counts"]["leftCount"] == 0
    assert finish_call["terminal_reason"] == "completed"
    sweep_failures = [item for item in lifecycle_recorder.failed if item[1] == "availability_sweep"]
    assert sweep_failures == []

    started_logs = [fields for _, event, fields in logs if event == "availability_sweep_started"]
    completed_logs = [
        fields for _, event, fields in logs if event == "availability_sweep_completed"
    ]
    assert len(started_logs) == 1
    assert started_logs[0]["plannedCount"] == total
    assert started_logs[0]["checkedCount"] == 0
    assert started_logs[0]["closedCount"] == 0
    assert started_logs[0]["leftCount"] == total
    assert len(completed_logs) == 1
    assert completed_logs[0]["plannedCount"] == total
    assert completed_logs[0]["checkedCount"] == total
    assert completed_logs[0]["closedCount"] == dead_count
    assert completed_logs[0]["leftCount"] == 0
    assert completed_logs[0]["leftReason"] == ""


def test_sweep_plan_has_no_fixed_check_cap_over_4000_rows() -> None:
    lifecycle = {
        f"row-{index}": {
            "availabilityId": f"availability_bulk_{index}",
            "availabilityStatus": "available",
            "availabilityVerifiedAt": "2026-07-01T00:00:00+00:00",
            "jobLink": f"https://boards.example/jobs/{index}",
        }
        for index in range(4100)
    }

    plan = build_availability_sweep_plan(
        lifecycle,
        None,
        finished_at="2026-07-14T00:00:00+00:00",
    )

    assert len(plan["rows"]) == 4100
    assert plan["selectedCount"] == 4100
    assert plan["deferredCount"] == 0
    assert plan["degradedCoverage"] is False


def test_availability_sweep_has_no_fixed_work_cap_in_planner_or_service() -> None:
    planner_signature = inspect.signature(build_availability_sweep_plan)
    assert "max_checks" not in planner_signature.parameters
    assert "per_domain_limit" not in planner_signature.parameters
    planner_source = Path(availability_schedule_module.__file__).read_text(encoding="utf-8")
    service_source = Path(availability_service_module.__file__).read_text(encoding="utf-8")
    for token in ("max_checks", "per_domain_limit", "maxChecks", "perDomainLimit"):
        assert token not in planner_source
    for token in ("min(1000", "[:20_000]", "[-500:]"):
        assert token not in service_source


def test_sweep_operations_row_uses_real_lifecycle_with_planned_checked_closed_left(
    tmp_path: Path,
) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    row_count = 3
    lifecycle = {
        f"job-{index}": {
            "status": "active",
            "availabilityId": f"availability_{index}",
            "availabilityStatus": "available",
            "availabilityVerifiedAt": "2026-07-01T10:00:00+00:00",
            "jobLink": f"https://ops.example/jobs/{index}",
        }
        for index in range(row_count)
    }
    sl_norm.write_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json", lifecycle)
    plan = build_availability_sweep_plan(lifecycle, None, finished_at="2026-07-14T12:00:00+00:00")
    (data_dir / "jobs-availability-sweep-plan.json").write_text(json.dumps(plan), encoding="utf-8")

    class Validator:
        def check(self, url: str) -> dict[str, Any]:
            return {
                "kind": "direct_unverified",
                "confidence": "unknown",
                "checkedAt": "2026-07-14T12:05:00+00:00",
                "source": "ops.example",
                "httpStatus": 200,
            }

    def save_lifecycle_json(path: Path, payload: Any) -> None:
        path.write_text(json.dumps(payload), encoding="utf-8")

    task_lifecycle = TaskLifecycleService(
        path=data_dir / "admin-task-lifecycle.json",
        lock=threading.RLock(),
        load_json_object=lambda path, default: read_json(path, default),
        save_json_atomic=save_lifecycle_json,
        now_iso=now_iso,
        parse_iso=parse_datetime,
    )
    service = JobAvailabilityService(
        data_dir=data_dir,
        local_store_factory=lambda: None,
        validator=Validator(),
        enforce_direct=False,
        task_lifecycle=task_lifecycle,
    )
    service.start_sweep_from_plan(max_concurrent=2, pipeline_run_id="pipeline_ops")
    assert _wait_for_sweep(service)

    ledger = read_json(data_dir / "admin-task-lifecycle.json", {})
    rows = ledger.get("rows") if isinstance(ledger, dict) else ledger
    sweep_rows = [
        row
        for row in (rows or [])
        if isinstance(row, dict) and row.get("taskType") == "availability_sweep"
    ]
    assert len(sweep_rows) == 1
    row = sweep_rows[0]
    assert row["status"] == "succeeded"
    assert row["terminalReason"] == "completed"
    assert row["summary"]["plannedCount"] == row_count
    assert row["summary"]["checkedCount"] == row_count
    assert row["summary"]["closedCount"] == 0
    assert row["summary"]["leftCount"] == 0
    assert row["summary"]["leftReason"] == ""
    assert row["progress"]["counts"]["plannedCount"] == row_count
    assert row["progress"]["counts"]["checkedCount"] == row_count
    assert row["progress"]["counts"]["closedCount"] == 0
    assert row["progress"]["counts"]["leftCount"] == 0


def test_in_progress_progress_resumes_after_hard_restart_without_repeats(
    tmp_path: Path,
) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    row_count = 5
    links = [f"https://restart.example/jobs/{index}" for index in range(row_count)]
    lifecycle = {
        f"job-{index}": {
            "status": "active",
            "availabilityId": f"availability_{index}",
            "availabilityStatus": "available",
            "availabilityVerifiedAt": "2026-07-01T10:00:00+00:00",
            "jobLink": links[index],
        }
        for index in range(row_count)
    }
    sl_norm.write_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json", lifecycle)
    plan = build_availability_sweep_plan(lifecycle, None, finished_at="2026-07-14T12:00:00+00:00")
    (data_dir / "jobs-availability-sweep-plan.json").write_text(json.dumps(plan), encoding="utf-8")
    progress = {
        "schemaVersion": 1,
        "state": "in_progress",
        "runId": "sweep_crashed",
        "pipelineRunId": "pipeline_crashed",
        "planCreatedAt": plan.get("createdAt", ""),
        "waveStartedAt": "2026-07-14T12:01:00+00:00",
        "startedAt": "2026-07-14T12:01:00+00:00",
        "updatedAt": "2026-07-14T12:01:05+00:00",
        "finishedAt": "",
        "mode": plan.get("mode", "shadow"),
        "plannedCount": row_count,
        "checkedCount": 2,
        "closedCount": 0,
        "leftCount": row_count - 2,
        "leftReason": "",
        "completedIds": ["availability_0", "availability_1"],
        "pendingIds": [f"availability_{index}" for index in range(2, row_count)],
    }
    (data_dir / "jobs-availability-sweep-progress.json").write_text(
        json.dumps(progress), encoding="utf-8"
    )
    checked_urls: list[str] = []

    class Validator:
        def check(self, url: str) -> dict[str, Any]:
            checked_urls.append(url)
            return {
                "kind": "direct_unverified",
                "confidence": "unknown",
                "checkedAt": "2026-07-14T12:05:00+00:00",
                "source": "restart.example",
                "httpStatus": 200,
            }

    service = JobAvailabilityService(
        data_dir=data_dir,
        local_store_factory=lambda: None,
        validator=Validator(),
        enforce_direct=False,
    )
    result = service.resume_sweep_if_pending()
    assert result["resumed"] is True
    assert result["planned"] == row_count
    assert result["checked"] == 2
    assert result["started"] == row_count - 2
    assert result["left"] == row_count - 2
    assert _wait_for_sweep(service, timeout_s=10.0)
    assert sorted(checked_urls) == sorted(links[2:])
    assert not set(checked_urls) & set(links[:2])
    final_progress = read_json(data_dir / "jobs-availability-sweep-progress.json", {})
    assert final_progress["state"] == "completed"
    assert final_progress["plannedCount"] == row_count
    assert final_progress["checkedCount"] == row_count
    assert final_progress["leftCount"] == 0
    assert final_progress["completedIds"] == []
    assert final_progress["pendingIds"] == []


def test_stop_mid_sweep_resumes_without_losing_or_repeating_rows(
    tmp_path: Path,
) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    row_count = 10
    links = [f"https://stop.example/jobs/{index}" for index in range(row_count)]
    lifecycle = {
        f"job-{index}": {
            "status": "active",
            "availabilityId": f"availability_{index}",
            "availabilityStatus": "available",
            "availabilityVerifiedAt": "2026-07-01T10:00:00+00:00",
            "title": f"Role {index}",
            "company": "Studio",
            "jobLink": link,
            "source": "fixture",
        }
        for index, link in enumerate(links)
    }
    feed_rows = []
    for index, link in enumerate(links):
        row = canonical_feed_row(f"availability_{index}")
        row.update({"id": f"job-{index}", "jobLink": link})
        feed_rows.append(row)
    sl_norm.write_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json", lifecycle)
    (data_dir / "jobs-unified.json").write_text(json.dumps(feed_rows), encoding="utf-8")
    with BaluffoStore(data_dir) as storage:
        storage.set_authority_mode("jobsFeed", "sqlite", reason="test-cutover")
        JobRuntimeStore(storage).replace_feed(run_id="seed", rows=feed_rows)
    plan = build_availability_sweep_plan(lifecycle, None, finished_at="2026-07-14T12:00:00+00:00")
    (data_dir / "jobs-availability-sweep-plan.json").write_text(json.dumps(plan), encoding="utf-8")

    checked_urls: list[str] = []
    service_holder: dict[str, JobAvailabilityService] = {}

    class Validator:
        def check(self, url: str) -> dict[str, Any]:
            checked_urls.append(url)
            if len(checked_urls) == 1:
                service_holder["service"].request_sweep_stop("shutdown")
            return _closed_evidence(url)

    lifecycle_recorder = _LifecycleRecorder()
    logs: list[tuple[str, str, dict[str, Any]]] = []
    service = JobAvailabilityService(
        data_dir=data_dir,
        local_store_factory=lambda: None,
        validator=Validator(),
        enforce_direct=True,
        task_lifecycle=lifecycle_recorder,
        bridge_log=lambda level, event, **fields: logs.append((level, event, fields)),
        apply_batch_size=4,
    )
    service_holder["service"] = service
    first = service.start_sweep_from_plan(max_concurrent=1)

    assert first["started"] == row_count
    assert _wait_for_sweep(service)
    assert checked_urls == links[:1]
    progress = read_json(data_dir / "jobs-availability-sweep-progress.json", {})
    assert progress["state"] == "stopped"
    assert progress["plannedCount"] == row_count
    assert progress["checkedCount"] == 1
    assert progress["closedCount"] == 1
    assert progress["leftCount"] == 9
    assert progress["leftReason"] == "shutdown"
    assert progress["pendingIds"] == [f"availability_{index}" for index in range(1, row_count)]
    stopped_logs = [fields for _, event, fields in logs if event == "availability_sweep_stopped"]
    assert len(stopped_logs) == 1
    assert stopped_logs[0]["plannedCount"] == row_count
    assert stopped_logs[0]["checkedCount"] == 1
    assert stopped_logs[0]["closedCount"] == 1
    assert stopped_logs[0]["leftCount"] == 9
    assert stopped_logs[0]["leftReason"] == "shutdown"
    stopped_activity = lifecycle_recorder.finished[-1][2]
    assert stopped_activity["terminal_reason"] == "stopped_shutdown"
    assert stopped_activity["summary"]["leftCount"] == 9
    assert stopped_activity["summary"]["leftReason"] == "shutdown"
    assert stopped_activity["progress"]["counts"]["leftCount"] == 9

    resumed = service.resume_sweep_if_pending()
    assert resumed["resumed"] is True
    assert resumed["planned"] == row_count
    assert resumed["started"] == 9
    assert resumed["checked"] == 1
    assert resumed["closed"] == 1
    assert resumed["left"] == 9
    assert _wait_for_sweep(service)

    assert checked_urls[0] == links[0]
    assert sorted(checked_urls) == sorted(links)
    assert len(set(checked_urls)) == row_count
    assert links[0] not in checked_urls[1:]
    final_progress = read_json(data_dir / "jobs-availability-sweep-progress.json", {})
    assert final_progress["state"] == "completed"
    assert final_progress["plannedCount"] == row_count
    assert final_progress["checkedCount"] == row_count
    assert final_progress["closedCount"] == row_count
    assert final_progress["leftCount"] == 0
    assert final_progress["leftReason"] == ""
    assert final_progress["pendingIds"] == []
    final_lifecycle = sl_norm.read_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json")
    assert all(entry["availabilityStatus"] == "unavailable" for entry in final_lifecycle.values())
    assert read_json(data_dir / "jobs-unified.json", []) == []
    assert (
        len(read_availability_tombstones(data_dir / "jobs-availability-tombstones.json"))
        == row_count
    )
    resumed_activity = lifecycle_recorder.finished[-1][2]
    assert resumed_activity["terminal_reason"] == "completed"
    assert resumed_activity["summary"]["plannedCount"] == row_count
    assert resumed_activity["summary"]["checkedCount"] == row_count
    assert resumed_activity["summary"]["closedCount"] == row_count
    assert resumed_activity["summary"]["leftCount"] == 0
    assert resumed_activity["summary"]["leftReason"] == ""


def test_finalize_pending_mid_sweep_stops_left_and_resumes_after_clear(
    tmp_path: Path,
) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    row_count = 6
    links = [f"https://finalize.example/jobs/{index}" for index in range(row_count)]
    lifecycle = {
        f"job-{index}": {
            "status": "active",
            "availabilityId": f"availability_{index}",
            "availabilityStatus": "available",
            "availabilityVerifiedAt": "2026-07-01T10:00:00+00:00",
            "jobLink": link,
            "source": "fixture",
        }
        for index, link in enumerate(links)
    }
    sl_norm.write_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json", lifecycle)
    feed_rows = [
        {
            **canonical_feed_row(f"availability_{index}"),
            "id": f"job-{index}",
            "jobLink": link,
        }
        for index, link in enumerate(links)
    ]
    (data_dir / "jobs-unified.json").write_text(json.dumps(feed_rows), encoding="utf-8")
    with BaluffoStore(data_dir) as storage:
        storage.set_authority_mode("jobsFeed", "sqlite", reason="test-cutover")
        JobRuntimeStore(storage).replace_feed(run_id="seed", rows=feed_rows)
    plan = build_availability_sweep_plan(lifecycle, None, finished_at="2026-07-14T12:00:00+00:00")
    (data_dir / "jobs-availability-sweep-plan.json").write_text(json.dumps(plan), encoding="utf-8")

    class Validator:
        def __init__(self) -> None:
            self.calls = 0

        def check(self, url: str) -> dict[str, Any]:
            self.calls += 1
            if self.calls == 2:
                mark_finalize_pending(data_dir, run_id="pipeline_next")
            return _closed_evidence(url)

    lifecycle_recorder = _LifecycleRecorder()
    service = JobAvailabilityService(
        data_dir=data_dir,
        local_store_factory=lambda: None,
        validator=Validator(),
        enforce_direct=True,
        task_lifecycle=lifecycle_recorder,
        apply_batch_size=2,
    )
    service.start_sweep_from_plan(max_concurrent=1)
    assert _wait_for_sweep(service)
    progress = read_json(data_dir / "jobs-availability-sweep-progress.json", {})
    assert progress["state"] == "stopped"
    assert progress["leftReason"] == "finalize_pending"
    assert progress["plannedCount"] == row_count
    assert progress["checkedCount"] == 1
    assert progress["closedCount"] == 1
    assert progress["leftCount"] == row_count - 1
    assert progress["pendingIds"] == [f"availability_{index}" for index in range(1, row_count)]
    stopped_activity = lifecycle_recorder.finished[-1][2]
    assert stopped_activity["terminal_reason"] == "stopped_finalize_pending"
    assert stopped_activity["summary"]["leftCount"] == row_count - 1
    assert stopped_activity["summary"]["leftReason"] == "finalize_pending"
    assert (
        sl_norm.read_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json")["job-0"][
            "availabilityStatus"
        ]
        == "unavailable"
    )

    deferred = service.resume_sweep_if_pending()
    assert deferred["resumed"] is False
    assert deferred["deferred"] is True
    assert deferred["reason"] == "finalize_pending"
    assert deferred["left"] == row_count - 1

    clear_finalize_pending(data_dir)
    resumed = service.resume_sweep_if_pending()
    assert resumed["resumed"] is True
    assert resumed["started"] == row_count - 1
    assert resumed["checked"] == 1
    assert resumed["closed"] == 1
    assert _wait_for_sweep(service)
    final_progress = read_json(data_dir / "jobs-availability-sweep-progress.json", {})
    assert final_progress["state"] == "completed"
    assert final_progress["plannedCount"] == row_count
    assert final_progress["checkedCount"] == row_count
    assert final_progress["closedCount"] == row_count
    assert final_progress["leftCount"] == 0
    assert final_progress["pendingIds"] == []
    final_lifecycle = sl_norm.read_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json")
    assert all(entry["availabilityStatus"] == "unavailable" for entry in final_lifecycle.values())
    assert read_json(data_dir / "jobs-unified.json", []) == []
    assert (
        len(read_availability_tombstones(data_dir / "jobs-availability-tombstones.json"))
        == row_count
    )
