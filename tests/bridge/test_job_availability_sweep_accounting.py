import json
import threading
import time
from pathlib import Path
from typing import Any

import src.bridge.job_availability_service as availability_service_module
from src.bridge.job_availability_service import JobAvailabilityService
from src.jobs.availability_schedule import build_availability_sweep_plan
from src.jobs.availability_validator import DirectResponse, classify_direct_response
from src.jobs.state_lifecycle import write_job_lifecycle_state
from src.shared.json_io import read_json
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
