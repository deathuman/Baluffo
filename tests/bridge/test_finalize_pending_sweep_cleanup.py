"""A sweep that yields to a pending finalize must not clean the feed."""

from __future__ import annotations

import json
import threading
import time
from pathlib import Path
from typing import Any

from src.bridge.job_availability_service import JobAvailabilityService
from src.jobs.availability_schedule import build_availability_sweep_plan
from src.jobs.availability_validator import DirectResponse, classify_direct_response
from src.jobs.feed_reconciliation_lock import clear_finalize_pending, mark_finalize_pending
from src.jobs.state_lifecycle_normalization import write_job_lifecycle_state
from src.shared.json_io import read_json
from src.storage import BaluffoStore, JobRuntimeStore
from tests.helpers.jobs_rows import canonical_feed_row


def _wait_for_sweep(service: JobAvailabilityService, timeout_s: float = 30.0) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if getattr(service, "_sweep_thread", None) is None:
            return True
        time.sleep(0.01)
    return False


def test_finalize_pending_sweep_stop_skips_non_game_feed_cleanup(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    links = [f"https://finalize.example/jobs/{index}" for index in range(2)]
    lifecycle = {
        "job-0": {
            "status": "active",
            "availabilityId": "availability_0",
            "availabilityStatus": "available",
            "availabilityVerifiedAt": "2026-07-01T10:00:00+00:00",
            "title": "Shift Manager",
            "company": "Dominos",
            "jobLink": links[0],
            "source": "google_sheets",
        },
        "job-1": {
            "status": "active",
            "availabilityId": "availability_1",
            "availabilityStatus": "available",
            "availabilityVerifiedAt": "2026-07-01T10:00:00+00:00",
            "title": "Engine Programmer",
            "company": "Studio",
            "jobLink": links[1],
            "source": "fixture",
        },
    }
    write_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json", lifecycle)
    feed_rows = []
    for index, link in enumerate(links):
        row = {
            **canonical_feed_row(f"availability_{index}"),
            "id": f"job-{index}",
            "jobLink": link,
        }
        if index == 0:
            row.update(
                {
                    "title": "Shift Manager",
                    "company": "Dominos",
                    "source": "google_sheets",
                    "sector": "Tech",
                }
            )
        feed_rows.append(row)
    for name in ("jobs-unified.json", "jobs-unified-light.json", "jobs-unified-startup.json"):
        (data_dir / name).write_text(json.dumps(feed_rows), encoding="utf-8")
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
            if self.calls == 1:
                mark_finalize_pending(data_dir, run_id="pipeline_next")
            return classify_direct_response(
                DirectResponse(200, url, text="<main>Open role</main>"),
                original_url=url,
                checked_at="2026-07-14T12:05:00+00:00",
            )

    service = JobAvailabilityService(
        data_dir=data_dir,
        local_store_factory=lambda: None,
        validator=Validator(),
        enforce_direct=True,
        apply_batch_size=1,
    )
    cleanup_calls: list[str] = []
    cleanup_done = threading.Event()
    original_cleanup = service._run_non_game_feed_cleanup

    def tracked_cleanup(*, trigger: str) -> dict[str, Any]:
        result = original_cleanup(trigger=trigger)
        cleanup_calls.append(trigger)
        cleanup_done.set()
        return result

    service._run_non_game_feed_cleanup = tracked_cleanup  # type: ignore[method-assign]
    service.start_sweep_from_plan(max_concurrent=1)
    assert _wait_for_sweep(service)
    time.sleep(0.2)
    progress = read_json(data_dir / "jobs-availability-sweep-progress.json", {})
    assert progress["state"] == "stopped"
    assert progress["leftReason"] == "finalize_pending"
    assert cleanup_calls == []
    kept_after_stop = {
        row["availabilityId"] for row in read_json(data_dir / "jobs-unified.json", [])
    }
    assert kept_after_stop == {"availability_0", "availability_1"}

    clear_finalize_pending(data_dir)
    assert service.resume_sweep_if_pending()["resumed"] is True
    assert _wait_for_sweep(service)
    assert cleanup_done.wait(timeout=5.0)
    final_progress = read_json(data_dir / "jobs-availability-sweep-progress.json", {})
    assert final_progress["state"] == "completed"
    assert cleanup_calls == ["availability_sweep"]
    final_rows = read_json(data_dir / "jobs-unified.json", [])
    assert {row["availabilityId"] for row in final_rows} == {"availability_1"}
