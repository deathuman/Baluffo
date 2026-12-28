import json
import time
from pathlib import Path
from typing import Any

import pytest

import src.bridge.task_launch_jobs_feed as jobs_feed_module
from src.bridge.job_availability_service import JobAvailabilityService
from src.jobs.availability_schedule import build_availability_sweep_plan
from src.jobs.availability_tombstones import read_availability_tombstones
from src.jobs.availability_validator import DirectResponse, classify_direct_response
from src.jobs.state_lifecycle_normalization import (
    read_job_lifecycle_state,
    write_job_lifecycle_state,
)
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


def test_sweep_commits_valid_closures_and_skips_malformed_tombstones(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    lifecycle: dict[str, dict[str, Any]] = {}
    feed_rows: list[dict[str, Any]] = []
    for index in range(450):
        availability_id = f"availability_close_{index}"
        link = f"https://boards.example/closure-{index}"
        row = canonical_feed_row(availability_id)
        row.update({"id": f"job-close-{index}", "jobLink": link})
        feed_rows.append(row)
        lifecycle[f"job-close-{index}"] = {
            "status": "active",
            "availabilityId": availability_id,
            "availabilityStatus": "available",
            "availabilityVerifiedAt": "2026-07-01T10:00:00+00:00",
            "jobLink": link,
            "source": "fixture",
        }
    live_link = "https://boards.example/live-row"
    live_row = canonical_feed_row("availability_live_row")
    live_row.update({"id": "job-live-row", "jobLink": live_link})
    feed_rows.append(live_row)
    lifecycle["job-live-row"] = {
        "status": "active",
        "availabilityId": "availability_live_row",
        "availabilityStatus": "available",
        "availabilityVerifiedAt": "2026-07-01T10:00:00+00:00",
        "jobLink": live_link,
        "source": "fixture",
    }
    bad_entries: dict[str, dict[str, Any]] = {}
    for suffix in ("missing_row", "empty_row"):
        availability_id = f"availability_bad_{suffix}"
        link = f"https://boards.example/bad-{suffix}"
        lifecycle[f"job-bad-{suffix}"] = {
            "status": "active",
            "availabilityId": availability_id,
            "availabilityStatus": "available",
            "availabilityCheckedAt": "2026-07-01T10:00:00+00:00",
            "availabilityVerifiedAt": "2026-07-01T10:00:00+00:00",
            "jobLink": link,
            "source": "fixture",
        }
        bad_entries[availability_id] = {
            "retiredAt": "2026-07-02T10:00:00+00:00",
            "reason": "source_absent",
        }
        if suffix == "empty_row":
            bad_entries[availability_id]["canonicalRow"] = {}
    (data_dir / "jobs-availability-tombstones.json").write_text(
        json.dumps({"schemaVersion": 1, "rows": bad_entries}), encoding="utf-8"
    )
    write_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json", lifecycle)
    (data_dir / "jobs-unified.json").write_text(json.dumps(feed_rows), encoding="utf-8")
    with BaluffoStore(data_dir) as storage:
        storage.set_authority_mode("jobsFeed", "sqlite", reason="test-cutover")
        JobRuntimeStore(storage).replace_feed(run_id="seed", rows=feed_rows)
    plan = build_availability_sweep_plan(
        lifecycle, None, finished_at="2026-07-14T12:00:00+00:00", direct_checkpoints={}
    )
    (data_dir / "jobs-availability-sweep-plan.json").write_text(json.dumps(plan), encoding="utf-8")

    class Validator:
        def check(self, url: str) -> dict[str, Any]:
            if "/closure-" in url:
                return classify_direct_response(
                    DirectResponse(404, url),
                    original_url=url,
                    checked_at="2026-07-14T12:05:00+00:00",
                )
            return classify_direct_response(
                DirectResponse(200, url, text="<main>Open role</main>"),
                original_url=url,
                checked_at="2026-07-14T12:05:00+00:00",
            )

    diagnostics: list[dict[str, Any]] = []
    monkeypatch.setattr(
        jobs_feed_module.storage_health_mod,
        "record_storage_diagnostic",
        lambda _data_dir, **fields: diagnostics.append(fields),
    )
    service = JobAvailabilityService(
        data_dir=data_dir,
        local_store_factory=lambda: None,
        validator=Validator(),
        enforce_direct=True,
        apply_batch_size=1000,
    )
    result = service.start_sweep_from_plan(max_concurrent=4)
    assert result["started"] == 453
    assert _wait_for_sweep(service)

    progress = read_json(data_dir / "jobs-availability-sweep-progress.json", {})
    assert progress["state"] == "completed"
    assert progress["leftReason"] == ""
    assert progress["plannedCount"] == 453
    assert progress["checkedCount"] == 453
    assert progress["closedCount"] == 450
    assert progress["leftCount"] == 0
    lifecycle_after = read_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json")
    by_id = {entry["availabilityId"]: entry for entry in lifecycle_after.values()}
    for suffix in ("missing_row", "empty_row"):
        entry = by_id[f"availability_bad_{suffix}"]
        assert entry["availabilityStatus"] == "available"
        assert entry["availabilityCheckedAt"] == "2026-07-01T10:00:00+00:00"
    assert by_id["availability_live_row"]["availabilityStatus"] == "available"
    assert by_id["availability_live_row"]["availabilityCheckedAt"] == "2026-07-14T12:05:00+00:00"
    assert by_id["availability_close_0"]["availabilityEvidence"]["kind"] == "direct_closed"
    json_rows = read_json(data_dir / "jobs-unified.json", [])
    assert len(json_rows) == 1
    assert json_rows[0]["availabilityId"] == "availability_live_row"
    tombstones = read_availability_tombstones(data_dir / "jobs-availability-tombstones.json")
    assert len(tombstones) == 450
    assert "availability_bad_missing_row" not in tombstones
    assert "availability_bad_empty_row" not in tombstones
    skipped = [
        item for item in diagnostics if item.get("code") == "jobs_feed_availability_restore_skipped"
    ]
    assert len(skipped) == 2
    assert {item["details"]["availabilityId"] for item in skipped} == {
        "availability_bad_missing_row",
        "availability_bad_empty_row",
    }
    assert all(
        item["details"]["rule"] == "availability canonical row unavailable" for item in skipped
    )
    assert not any(
        item.get("code") == "jobs_feed_availability_reconcile_failed" for item in diagnostics
    )
