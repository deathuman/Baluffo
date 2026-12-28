import json
import threading
import time
from pathlib import Path
from typing import Any

import src.bridge.job_availability_service as availability_service_module
from src.bridge.job_availability_service import JobAvailabilityService
from src.bridge.task_lifecycle import TaskLifecycleService
from src.jobs.availability_schedule import build_availability_sweep_plan
from src.jobs.availability_validator import DirectResponse, classify_direct_response
from src.jobs.common.datetime_utils import parse_datetime
from src.jobs.state_lifecycle_normalization import (
    read_job_lifecycle_state,
    write_job_lifecycle_state,
)
from src.shared.json_io import read_json
from src.shared.utils import now_iso
from src.storage import BaluffoStore, JobRuntimeStore
from tests.helpers.jobs_rows import canonical_feed_row


def _wait_for_sweep(service: JobAvailabilityService, timeout_s: float = 10.0) -> bool:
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


def _write_sweep_fixture(tmp_path: Path, row_count: int) -> tuple[Path, dict[str, Any]]:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    lifecycle = {
        f"job-{index}": {
            "status": "active",
            "availabilityId": f"availability_{index}",
            "availabilityStatus": "available",
            "availabilityVerifiedAt": "2026-07-01T10:00:00+00:00",
            "title": f"Role {index}",
            "company": "Studio",
            "jobLink": f"https://accounting.example/jobs/{index}",
            "source": "fixture",
        }
        for index in range(row_count)
    }
    feed_rows = [
        {
            **canonical_feed_row(f"availability_{index}"),
            "id": f"job-{index}",
            "jobLink": f"https://accounting.example/jobs/{index}",
        }
        for index in range(row_count)
    ]
    write_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json", lifecycle)
    (data_dir / "jobs-unified.json").write_text(json.dumps(feed_rows), encoding="utf-8")
    with BaluffoStore(data_dir) as storage:
        storage.set_authority_mode("jobsFeed", "sqlite", reason="test-cutover")
        JobRuntimeStore(storage).replace_feed(run_id="seed", rows=feed_rows)
    plan = build_availability_sweep_plan(lifecycle, None, finished_at="2026-07-14T12:00:00+00:00")
    (data_dir / "jobs-availability-sweep-plan.json").write_text(json.dumps(plan), encoding="utf-8")
    return data_dir, plan


def test_failed_check_is_recorded_as_evidence_not_silently_completed(
    tmp_path: Path,
) -> None:
    row_count = 3
    data_dir, _plan = _write_sweep_fixture(tmp_path, row_count)

    class Validator:
        def check(self, url: str) -> dict[str, Any]:
            if url.endswith("/1"):
                raise RuntimeError("validator crashed")
            return _closed_evidence(url)

    service = JobAvailabilityService(
        data_dir=data_dir,
        local_store_factory=lambda: None,
        validator=Validator(),
        enforce_direct=False,
        apply_batch_size=4,
    )
    service.start_sweep_from_plan(max_concurrent=1)
    assert _wait_for_sweep(service)

    progress = read_json(data_dir / "jobs-availability-sweep-progress.json", {})
    assert progress["state"] == "completed"
    assert progress["plannedCount"] == row_count
    assert progress["checkedCount"] == row_count
    assert progress["leftCount"] == 0
    checkpoints = read_json(data_dir / "jobs-availability-direct-checkpoints.json", {})
    checkpoint_kinds = {row["availabilityId"]: row["kind"] for row in checkpoints.get("rows", [])}
    assert len(checkpoint_kinds) == row_count
    assert checkpoint_kinds["availability_1"] == "check_failed"


def test_long_batch_heartbeats_progress_before_commit(tmp_path: Path, monkeypatch: Any) -> None:
    row_count = 3
    data_dir, _plan = _write_sweep_fixture(tmp_path, row_count)
    monkeypatch.setattr(availability_service_module, "SWEEP_PROGRESS_HEARTBEAT_INTERVAL_S", 0.02)
    second_started = threading.Event()
    release = threading.Event()

    class Validator:
        def __init__(self) -> None:
            self.calls = 0
            self.lock = threading.Lock()

        def check(self, url: str) -> dict[str, Any]:
            with self.lock:
                self.calls += 1
                call = self.calls
            if call == 2:
                second_started.set()
                release.wait(timeout=5.0)
            return _closed_evidence(url)

    heartbeats: list[dict[str, Any]] = []

    class Lifecycle:
        def start_run(self, **_kwargs: Any) -> dict[str, Any]:
            return {}

        def heartbeat_run(self, _run_id: str, _task_type: str, **kwargs: Any) -> dict[str, Any]:
            heartbeats.append(dict(kwargs))
            return {}

        def finish_run(self, *_args: Any, **_kwargs: Any) -> dict[str, Any]:
            return {}

        def fail_run(self, *_args: Any, **_kwargs: Any) -> dict[str, Any]:
            return {}

    service = JobAvailabilityService(
        data_dir=data_dir,
        local_store_factory=lambda: None,
        validator=Validator(),
        enforce_direct=False,
        task_lifecycle=Lifecycle(),
        apply_batch_size=4,
    )
    service.start_sweep_from_plan(max_concurrent=1)
    try:
        assert second_started.wait(timeout=5.0)
        deadline = time.monotonic() + 5.0
        saw_in_flight = False
        while time.monotonic() < deadline:
            for heartbeat in heartbeats:
                counts = (heartbeat.get("progress") or {}).get("counts") or {}
                if counts.get("checkedCount", 0) >= 1 and counts.get("leftCount", 0) <= 2:
                    saw_in_flight = True
                    break
            if saw_in_flight:
                break
            time.sleep(0.01)
        assert saw_in_flight, "expected a mid-batch heartbeat with in-flight checked count"
        progress = read_json(data_dir / "jobs-availability-sweep-progress.json", {})
        assert progress["checkedCount"] == 0
    finally:
        release.set()
    assert _wait_for_sweep(service)
    final_progress = read_json(data_dir / "jobs-availability-sweep-progress.json", {})
    assert final_progress["state"] == "completed"
    assert final_progress["checkedCount"] == row_count
    assert final_progress["leftCount"] == 0


def test_heartbeat_and_task_row_show_closed_count_after_first_closure_commit(
    tmp_path: Path, monkeypatch: Any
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
            "title": f"Role {index}",
            "company": "Studio",
            "jobLink": f"https://accounting.example/jobs/{index}",
            "source": "fixture",
        }
        for index in range(row_count)
    }
    feed_rows = [
        {
            **canonical_feed_row(f"availability_{index}"),
            "id": f"job-{index}",
            "jobLink": f"https://accounting.example/jobs/{index}",
        }
        for index in range(row_count)
    ]
    write_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json", lifecycle)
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
                    "availabilityId": "availability_0",
                    "checkedAt": "2026-07-14T11:00:00+00:00",
                    "kind": "direct_closed",
                    "confidence": "definitive",
                }
            ],
        },
    )
    assert plan["rows"][0]["availabilityId"] == "availability_0"
    (data_dir / "jobs-availability-sweep-plan.json").write_text(json.dumps(plan), encoding="utf-8")
    monkeypatch.setattr(availability_service_module, "SWEEP_PROGRESS_HEARTBEAT_INTERVAL_S", 0.02)
    live_started = threading.Event()
    release_live = threading.Event()

    class Validator:
        def check(self, url: str) -> dict[str, Any]:
            if url.endswith("/0"):
                return _closed_evidence(url)
            live_started.set()
            release_live.wait(timeout=5.0)
            return {
                "kind": "direct_unverified",
                "confidence": "unknown",
                "checkedAt": "2026-07-14T12:05:00+00:00",
                "source": "accounting.example",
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
        enforce_direct=True,
        task_lifecycle=task_lifecycle,
    )
    service.start_sweep_from_plan(max_concurrent=2)
    try:
        assert live_started.wait(timeout=3.0)
        progress: dict[str, Any] = {}
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            progress = read_json(data_dir / "jobs-availability-sweep-progress.json", {})
            if progress.get("closedCount") == 1:
                break
            time.sleep(0.01)
        assert progress.get("state") == "in_progress"
        assert progress.get("checkedCount") == 1
        assert progress.get("closedCount") == 1
        assert progress.get("leftCount") == row_count - 1
        ledger = read_json(data_dir / "admin-task-lifecycle.json", {})
        rows = ledger.get("rows") if isinstance(ledger, dict) else ledger
        sweep_rows = [
            row
            for row in (rows or [])
            if isinstance(row, dict) and row.get("taskType") == "availability_sweep"
        ]
        assert len(sweep_rows) == 1
        running_row = sweep_rows[0]
        assert running_row["status"] == "running"
        assert running_row["progress"]["counts"]["closedCount"] == 1
        assert running_row["progress"]["counts"]["checkedCount"] == 1
        assert running_row["summary"]["closedCount"] == 1
        assert running_row["summary"]["leftCount"] == row_count - 1
    finally:
        release_live.set()
    assert _wait_for_sweep(service)
    final_progress = read_json(data_dir / "jobs-availability-sweep-progress.json", {})
    assert final_progress["state"] == "completed"
    assert final_progress["checkedCount"] == row_count
    assert final_progress["closedCount"] == 1
    assert final_progress["leftCount"] == 0
    ledger = read_json(data_dir / "admin-task-lifecycle.json", {})
    rows = ledger.get("rows") if isinstance(ledger, dict) else ledger
    finished_row = [
        row
        for row in (rows or [])
        if isinstance(row, dict) and row.get("taskType") == "availability_sweep"
    ][0]
    assert finished_row["status"] == "succeeded"
    assert finished_row["progress"]["counts"]["closedCount"] == 1
    assert finished_row["summary"]["closedCount"] == 1


def test_check_failed_results_are_counted_and_do_not_close_rows(tmp_path: Path) -> None:
    row_count = 3
    data_dir, _plan = _write_sweep_fixture(tmp_path, row_count)

    class Validator:
        def check(self, url: str) -> dict[str, Any]:
            if url.endswith("/1"):
                raise RuntimeError("validator crashed")
            return _closed_evidence(url)

    logs: list[tuple[str, str, dict[str, Any]]] = []
    service = JobAvailabilityService(
        data_dir=data_dir,
        local_store_factory=lambda: None,
        validator=Validator(),
        enforce_direct=True,
        apply_batch_size=4,
        bridge_log=lambda level, event, **fields: logs.append((level, event, fields)),
    )
    service.start_sweep_from_plan(max_concurrent=1)
    assert _wait_for_sweep(service)
    progress = read_json(data_dir / "jobs-availability-sweep-progress.json", {})
    assert progress["state"] == "completed"
    assert progress["checkedCount"] == row_count
    assert progress["closedCount"] == 2
    assert progress["leftCount"] == 0
    checkpoints = read_json(data_dir / "jobs-availability-direct-checkpoints.json", {})
    checkpoint_kinds = {row["availabilityId"]: row["kind"] for row in checkpoints.get("rows", [])}
    assert checkpoint_kinds == {
        "availability_0": "direct_closed",
        "availability_1": "check_failed",
        "availability_2": "direct_closed",
    }
    lifecycle = read_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json")
    assert lifecycle["job-1"]["availabilityStatus"] == "available"
    completed_logs = [
        fields for _, event, fields in logs if event == "availability_sweep_completed"
    ]
    assert len(completed_logs) == 1
    assert completed_logs[0]["checkedCount"] == row_count
    assert completed_logs[0]["closedCount"] == 2
    assert completed_logs[0]["checkFailedCount"] == 1
    assert completed_logs[0]["schedulerIdleMs"] >= 0.0
    assert completed_logs[0]["targetMapMs"] >= 0.0


def test_prepare_and_worker_failures_record_check_failed_evidence(
    tmp_path: Path, monkeypatch: Any
) -> None:
    data_dir, _plan = _write_sweep_fixture(tmp_path, 2)
    lifecycle = read_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json")
    lifecycle.pop("job-1", None)
    write_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json", lifecycle)
    logs: list[tuple[str, str, dict[str, Any]]] = []
    service = JobAvailabilityService(
        data_dir=data_dir,
        local_store_factory=lambda: None,
        validator=object(),
        enforce_direct=True,
        apply_batch_size=4,
        bridge_log=lambda level, event, **fields: logs.append((level, event, fields)),
    )
    original_check = service._check_sweep_row

    def flaky_check(row: dict[str, Any]) -> dict[str, Any] | None:
        if row.get("availabilityId") == "availability_0":
            raise RuntimeError("worker blew up")
        return original_check(row)

    monkeypatch.setattr(service, "_check_sweep_row", flaky_check)
    service.start_sweep_from_plan(max_concurrent=2)
    assert _wait_for_sweep(service)

    progress = read_json(data_dir / "jobs-availability-sweep-progress.json", {})
    assert progress["state"] == "completed"
    assert progress["checkedCount"] == 2
    assert progress["closedCount"] == 0
    assert progress["leftCount"] == 0
    checkpoints = read_json(data_dir / "jobs-availability-direct-checkpoints.json", {})
    checkpoint_kinds = {row["availabilityId"]: row["kind"] for row in checkpoints.get("rows", [])}
    assert checkpoint_kinds == {
        "availability_0": "check_failed",
        "availability_1": "check_failed",
    }
    lifecycle_after = read_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json")
    assert "" not in lifecycle_after
    assert lifecycle_after["job-0"]["availabilityStatus"] == "available"
    completed_logs = [
        fields for _, event, fields in logs if event == "availability_sweep_completed"
    ]
    assert len(completed_logs) == 1
    assert completed_logs[0]["checkedCount"] == 2
    assert completed_logs[0]["checkFailedCount"] == 2
