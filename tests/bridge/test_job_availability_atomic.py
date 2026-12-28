import errno
import json
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

import pytest

import src.bridge.job_availability_service as availability_service_module
import src.jobs.feed_reconciliation_lock as feed_lock_module
from src.bridge.job_availability_service import JobAvailabilityService
from src.bridge.task_launch_jobs_feed import (
    JobsFeedContext,
    jobs_feed_reconciliation_transaction,
    mirror_jobs_feed_rows,
    reconcile_jobs_feed_availability,
    rollback_jobs_feed_reconciliation,
)
from src.jobs.availability_schedule import build_availability_sweep_plan
from src.jobs.availability_tombstones import read_availability_tombstones
from src.jobs.availability_validator import DirectResponse, classify_direct_response
from src.jobs.models import CanonicalJob
from src.jobs.pipeline_finalize import _merge_concurrent_direct_live_rows
from src.jobs.state_lifecycle_normalization import (
    read_job_lifecycle_state,
    write_job_lifecycle_state,
)
from src.pipeline_io import write_atomic_if_changed
from src.shared.json_io import read_json
from src.storage import BaluffoStore, JobRuntimeStore
from tests.helpers.bridge_fakes import wait_for_terminal_status
from tests.helpers.jobs_rows import canonical_feed_row

_canonical_feed_row = canonical_feed_row
_wait_for_terminal_status = wait_for_terminal_status


def test_pipeline_finalization_merges_only_concurrent_definitive_direct_reopens() -> None:
    reopened = _canonical_feed_row("availability_reopened")
    unrelated = {**_canonical_feed_row("availability_unrelated"), "id": "job-2"}
    merged = _merge_concurrent_direct_live_rows(
        [],
        [reopened, unrelated],
        {
            "reopened": {
                "availabilityId": "availability_reopened",
                "availabilityStatus": "available",
                "availabilityEvidence": {
                    "kind": "direct_live",
                    "confidence": "definitive",
                },
            },
            "unrelated": {
                "availabilityId": "availability_unrelated",
                "availabilityStatus": "available",
                "availabilityEvidence": {
                    "kind": "source_present",
                    "confidence": "definitive",
                },
            },
        },
    )

    assert all(isinstance(row, CanonicalJob) for row in merged)
    assert [row.availabilityId for row in merged] == ["availability_reopened"]


def test_direct_rotation_checkpoint_does_not_regress_to_stale_evidence(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    service = JobAvailabilityService(data_dir=data_dir, local_store_factory=lambda: None)
    service._record_direct_checkpoint(
        "availability_1",
        {"checkedAt": "2026-07-14T12:00:00+00:00", "kind": "direct_live"},
        "2026-07-14T12:00:00+00:00",
    )
    service._record_direct_checkpoint(
        "availability_1",
        {"checkedAt": "2026-07-14T11:00:00+00:00", "kind": "direct_closed"},
        "2026-07-14T12:01:00+00:00",
    )

    checkpoint = read_json(data_dir / "jobs-availability-direct-checkpoints.json", {})["rows"][0]
    assert checkpoint["checkedAt"] == "2026-07-14T12:00:00+00:00"
    assert checkpoint["kind"] == "direct_live"


def test_pipeline_mirror_waits_for_complete_direct_transition(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    write_job_lifecycle_state(
        data_dir / "jobs-lifecycle-state.json",
        {
            "job-1": {
                "status": "active",
                "availabilityId": "availability_1",
                "availabilityStatus": "available",
                "jobLink": "https://example.com/jobs/1",
            }
        },
    )
    (data_dir / "jobs-unified.json").write_text(
        json.dumps([_canonical_feed_row()]), encoding="utf-8"
    )
    with BaluffoStore(data_dir) as storage:
        storage.set_authority_mode("jobsFeed", "sqlite", reason="test-cutover")
        JobRuntimeStore(storage).replace_feed(run_id="seed", rows=[_canonical_feed_row()])

    entered_lifecycle_write = threading.Event()
    release_lifecycle_write = threading.Event()
    real_write = write_job_lifecycle_state
    blocked = False

    def block_transition_write(path: Path, rows: dict) -> None:
        nonlocal blocked
        if not blocked and any(
            str(entry.get("availabilityStatus") or "") == "unavailable" for entry in rows.values()
        ):
            blocked = True
            entered_lifecycle_write.set()
            assert release_lifecycle_write.wait(2.0)
        real_write(path, rows)

    monkeypatch.setattr(
        availability_service_module, "write_job_lifecycle_state", block_transition_write
    )

    class Validator:
        def check(self, _url: str):
            return {
                "kind": "direct_closed",
                "confidence": "definitive",
                "checkedAt": "2026-07-10T10:00:00+00:00",
                "source": "example.com",
                "httpStatus": 410,
            }

    service = JobAvailabilityService(
        data_dir=data_dir,
        local_store_factory=lambda: None,
        validator=Validator(),
        enforce_direct=True,
    )
    started = service.start({"availabilityId": "availability_1"})
    assert entered_lifecycle_write.wait(1.0)

    pipeline_row = _canonical_feed_row("availability_pipeline")
    pipeline_row["id"] = "job-pipeline"
    pipeline_row["jobLink"] = "https://example.com/jobs/pipeline"
    write_atomic_if_changed(data_dir / "jobs-unified.json", json.dumps([pipeline_row]))
    context = JobsFeedContext(
        data_dir=data_dir,
        jobs_fetch_report=data_dir / "jobs-fetch-report.json",
        now_iso=lambda: "2026-07-10T10:01:00+00:00",
        bridge_log=lambda *_args, **_kwargs: None,
        save_json_atomic=lambda _path, _payload: None,
    )
    mirror_result: list[bool] = []
    mirror_thread = threading.Thread(
        target=lambda: mirror_result.append(
            mirror_jobs_feed_rows(
                context,
                {"runId": "pipeline_new"},
                cleanup_old_generations=False,
            )
        )
    )
    mirror_thread.start()
    time.sleep(0.05)
    assert mirror_result == []

    release_lifecycle_write.set()
    mirror_thread.join(timeout=2.0)
    assert not mirror_thread.is_alive()
    assert _wait_for_terminal_status(service, started["runId"])["status"] == "succeeded"
    assert mirror_result == [True]
    assert read_json(data_dir / "jobs-unified.json", [])[0]["availabilityId"] == (
        "availability_pipeline"
    )
    with BaluffoStore(data_dir) as storage:
        assert (
            JobRuntimeStore(storage).current_rows()[0]["availabilityId"] == "availability_pipeline"
        )


def test_direct_transition_reloads_lifecycle_after_waiting_for_pipeline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    state_path = data_dir / "jobs-lifecycle-state.json"
    write_job_lifecycle_state(
        state_path,
        {
            "job-1": {
                "status": "active",
                "availabilityId": "availability_1",
                "availabilityStatus": "available",
                "jobLink": "https://example.com/jobs/1",
            }
        },
    )

    class Validator:
        def check(self, _url: str):
            return {
                "kind": "direct_closed",
                "confidence": "definitive",
                "checkedAt": "2026-07-10T10:00:00+00:00",
                "source": "example.com",
                "httpStatus": 410,
            }

    service = JobAvailabilityService(
        data_dir=data_dir,
        local_store_factory=lambda: None,
        validator=Validator(),
        enforce_direct=True,
    )
    monkeypatch.setattr(service, "_rewrite_feeds", lambda *_args, **_kwargs: (None, None))
    reached_pre_transaction_read = threading.Event()
    real_apply = service._apply_checked_evidence

    def signal_pre_transaction_read(**kwargs):
        reached_pre_transaction_read.set()
        return real_apply(**kwargs)

    monkeypatch.setattr(service, "_apply_checked_evidence", signal_pre_transaction_read)

    with jobs_feed_reconciliation_transaction(data_dir):
        started = service.start({"availabilityId": "availability_1"})
        assert reached_pre_transaction_read.wait(1.0)
        pipeline_lifecycle = read_job_lifecycle_state(state_path)
        pipeline_lifecycle["job-from-pipeline"] = {
            "status": "active",
            "availabilityId": "availability_pipeline",
            "availabilityStatus": "available",
            "jobLink": "https://example.com/jobs/pipeline",
        }
        write_job_lifecycle_state(state_path, pipeline_lifecycle)

    assert _wait_for_terminal_status(service, started["runId"])["status"] == "succeeded"
    final_lifecycle = read_job_lifecycle_state(state_path)
    assert "job-from-pipeline" in final_lifecycle
    assert final_lifecycle["job-1"]["availabilityStatus"] == "unavailable"


def test_gzip_feed_snapshot_restores_previous_projection(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    initial_row = _canonical_feed_row()
    write_atomic_if_changed(data_dir / "jobs-unified.json", json.dumps([initial_row]))
    context = JobsFeedContext(
        data_dir=data_dir,
        jobs_fetch_report=data_dir / "jobs-fetch-report.json",
        now_iso=lambda: "2026-07-10T10:00:00+00:00",
        bridge_log=lambda *_args, **_kwargs: None,
        save_json_atomic=lambda _path, _payload: None,
        job_runtime_store_factory=lambda: None,
    )
    snapshot = reconcile_jobs_feed_availability(
        context,
        availability_id="availability_1",
        entry={
            **initial_row,
            "availabilityStatus": "unavailable",
            "availabilityUnavailableAt": "2026-07-10T10:00:00+00:00",
        },
    )
    assert snapshot is not None
    assert read_json(data_dir / "jobs-unified.json", None) == []

    rollback_jobs_feed_reconciliation(context, snapshot)

    assert read_json(data_dir / "jobs-unified.json", None) == [initial_row]
    assert (data_dir / "jobs-unified.json.gz").exists()
    assert not (data_dir / "jobs-unified.json").exists()


def test_reconciliation_reuses_snapshot_text_instead_of_rereading_feed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from src.bridge import task_launch_jobs_feed as jobs_feed

    data_dir = tmp_path / "data"
    data_dir.mkdir()
    initial_row = _canonical_feed_row()
    write_atomic_if_changed(data_dir / "jobs-unified.json", json.dumps([initial_row]))
    context = JobsFeedContext(
        data_dir=data_dir,
        jobs_fetch_report=data_dir / "jobs-fetch-report.json",
        now_iso=lambda: "2026-07-10T10:00:00+00:00",
        bridge_log=lambda *_args, **_kwargs: None,
        save_json_atomic=lambda _path, _payload: None,
        job_runtime_store_factory=lambda: None,
    )
    rereads: list[Path] = []
    real_read_json = jobs_feed.read_json

    def tracking_read_json(path, fallback):
        rereads.append(Path(path))
        return real_read_json(path, fallback)

    monkeypatch.setattr(jobs_feed, "read_json", tracking_read_json)

    snapshot = reconcile_jobs_feed_availability(
        context,
        availability_id="availability_1",
        entry={**initial_row, "availabilityStatus": "unavailable"},
    )

    assert snapshot is not None
    assert rereads == []
    assert read_json(data_dir / "jobs-unified.json", None) == []


def test_sqlite_authority_without_generation_fails_closed(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    initial_row = _canonical_feed_row()
    private_feed = json.dumps([initial_row])
    (data_dir / "jobs-unified.json").write_text(private_feed, encoding="utf-8")

    with BaluffoStore(data_dir) as storage:
        storage.set_authority_mode("jobsFeed", "sqlite", reason="test-empty-authority")
        runtime = JobRuntimeStore(storage)
        context = JobsFeedContext(
            data_dir=data_dir,
            jobs_fetch_report=data_dir / "jobs-fetch-report.json",
            now_iso=lambda: "2026-07-10T10:00:00+00:00",
            bridge_log=lambda *_args, **_kwargs: None,
            save_json_atomic=lambda _path, _payload: None,
            job_runtime_store_factory=lambda: runtime,
        )

        snapshot = reconcile_jobs_feed_availability(
            context,
            availability_id="availability_1",
            entry={**initial_row, "availabilityStatus": "unavailable"},
        )

        assert snapshot is None
        assert runtime.current_generation() == ""
        assert runtime.current_rows() == []
        assert storage.get_authority_modes()["jobsFeed"] == "sqlite"
    assert (data_dir / "jobs-unified.json").read_text(encoding="utf-8") == private_feed
    assert not (data_dir / "jobs-unified-light.json").exists()
    assert not (data_dir / "jobs-availability-tombstones.json").exists()


def test_reconciliation_transaction_blocks_another_process(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    marker = tmp_path / "child-acquired.txt"
    script = (
        "import pathlib, sys\n"
        "from src.jobs.feed_reconciliation_lock import jobs_feed_reconciliation_lock\n"
        "data_dir = pathlib.Path(sys.argv[1])\n"
        "marker = pathlib.Path(sys.argv[2])\n"
        "with jobs_feed_reconciliation_lock(data_dir):\n"
        "    marker.write_text('acquired', encoding='utf-8')\n"
    )
    with jobs_feed_reconciliation_transaction(data_dir):
        with jobs_feed_reconciliation_transaction(data_dir):
            process = subprocess.Popen(
                [sys.executable, "-c", script, str(data_dir), str(marker)],
                cwd=Path(__file__).resolve().parents[2],
            )
            time.sleep(0.2)
            assert not marker.exists()

    assert process.wait(timeout=5.0) == 0
    assert marker.read_text(encoding="utf-8") == "acquired"


def test_contended_lock_retry_is_not_limited_to_ten_attempts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    attempts = 0

    def acquire() -> None:
        nonlocal attempts
        attempts += 1
        if attempts <= 12:
            raise OSError(errno.EDEADLK, "contended")

    monkeypatch.setattr(feed_lock_module.time, "sleep", lambda _delay: None)
    feed_lock_module._retry_contended_lock(acquire)  # noqa: SLF001

    assert attempts == 13


@pytest.mark.parametrize("http_status", [404, 410])
def test_definitive_404_or_410_closes_published_row_when_enforced(
    tmp_path: Path, http_status: int
) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    row = _canonical_feed_row("availability_closed")
    row["jobLink"] = "https://example.com/jobs/closed"
    write_job_lifecycle_state(
        data_dir / "jobs-lifecycle-state.json",
        {
            "job-1": {
                "status": "active",
                "availabilityId": "availability_closed",
                "availabilityStatus": "available",
                "availabilityVerifiedAt": "2026-07-01T10:00:00+00:00",
                "title": row["title"],
                "company": row["company"],
                "jobLink": row["jobLink"],
                "source": "fixture",
            }
        },
    )
    (data_dir / "jobs-unified.json").write_text(json.dumps([row]), encoding="utf-8")
    with BaluffoStore(data_dir) as storage:
        storage.set_authority_mode("jobsFeed", "sqlite", reason="test-cutover")
        JobRuntimeStore(storage).replace_feed(run_id="seed", rows=[row])

    class Validator:
        def check(self, url: str) -> dict[str, Any]:
            return classify_direct_response(
                DirectResponse(http_status, url),
                original_url=url,
                checked_at="2026-07-10T10:00:00+00:00",
            )

    logs: list[dict[str, Any]] = []
    service = JobAvailabilityService(
        data_dir=data_dir,
        local_store_factory=lambda: None,
        validator=Validator(),
        enforce_direct=True,
        bridge_log=lambda level, event, **fields: logs.append(
            {"level": level, "event": event, **fields}
        ),
    )
    started = service.start({"availabilityId": "availability_closed"})
    status = _wait_for_terminal_status(service, started["runId"])

    assert status["status"] == "succeeded"
    assert status["result"]["enforced"] is True
    assert status["result"]["applied"] is True
    assert status["result"]["availabilityStatus"] == "unavailable"
    assert status["result"]["availabilityEvidence"]["kind"] == "direct_closed"
    assert status["result"]["availabilityEvidence"]["httpStatus"] == http_status
    lifecycle = read_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json")
    assert lifecycle["job-1"]["availabilityStatus"] == "unavailable"
    assert lifecycle["job-1"]["availabilityClosureOrigin"] == "direct"
    assert read_json(data_dir / "jobs-unified.json", []) == []
    with BaluffoStore(data_dir) as storage:
        assert JobRuntimeStore(storage).current_rows() == []
    tombstones = read_availability_tombstones(data_dir / "jobs-availability-tombstones.json")
    assert "availability_closed" in tombstones
    assert not any(item["event"] == "jobs_feed_publish_integrity_mismatch" for item in logs)


def _wait_for_sweep(service: JobAvailabilityService, timeout_s: float = 5.0) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if getattr(service, "_sweep_thread", None) is None:
            return True
        time.sleep(0.01)
    return False


def test_real_sweep_plan_closes_known_404_row_from_json_and_sqlite(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    closed_row = _canonical_feed_row("availability_closed")
    closed_row["id"] = "job-closed"
    closed_row["jobLink"] = "https://studio.example/careers/role/closed"
    open_rows = []
    lifecycle: dict[str, dict[str, Any]] = {
        "job-closed": {
            "status": "active",
            "availabilityId": "availability_closed",
            "availabilityStatus": "available",
            "availabilityVerifiedAt": "2026-07-01T10:00:00+00:00",
            "title": closed_row["title"],
            "company": closed_row["company"],
            "jobLink": closed_row["jobLink"],
            "source": "fixture",
        }
    }
    for index in range(8):
        row = _canonical_feed_row(f"availability_open_{index}")
        row["id"] = f"job-open-{index}"
        row["jobLink"] = f"https://site{index}.example/jobs/{index}"
        open_rows.append(row)
        lifecycle[f"job-open-{index}"] = {
            "status": "active",
            "availabilityId": f"availability_open_{index}",
            "availabilityStatus": "available",
            "availabilityVerifiedAt": "2026-07-01T10:00:00+00:00",
            "title": row["title"],
            "company": row["company"],
            "jobLink": row["jobLink"],
            "source": "fixture",
        }
    feed_rows = [closed_row, *open_rows]
    write_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json", lifecycle)
    (data_dir / "jobs-unified.json").write_text(json.dumps(feed_rows), encoding="utf-8")
    with BaluffoStore(data_dir) as storage:
        storage.set_authority_mode("jobsFeed", "sqlite", reason="test-cutover")
        JobRuntimeStore(storage).replace_feed(run_id="seed", rows=feed_rows)

    checkpoints = {
        "schemaVersion": 1,
        "rows": [
            {
                "availabilityId": "availability_closed",
                "checkedAt": "2026-07-14T11:00:00+00:00",
                "kind": "direct_closed",
                "confidence": "definitive",
            }
        ],
    }
    plan = build_availability_sweep_plan(
        lifecycle,
        None,
        finished_at="2026-07-14T12:00:00+00:00",
        direct_checkpoints=checkpoints,
    )
    assert plan["selectedCount"] == 9
    assert plan["deferredCount"] == 0
    assert plan["rows"][0]["availabilityId"] == "availability_closed"
    (data_dir / "jobs-availability-sweep-plan.json").write_text(json.dumps(plan), encoding="utf-8")

    class Validator:
        def check(self, url: str) -> dict[str, Any]:
            if url.endswith("/closed"):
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

    monkeypatch.setattr(service, "_rewrite_feeds_batch", tracking_rewrite)
    result = service.start_sweep_from_plan(max_concurrent=4)

    assert result["started"] == 9
    assert result["planned"] == 9
    assert result["left"] == 9
    assert _wait_for_sweep(service)
    assert len(rewrite_calls) == 2
    assert 0 < rewrite_calls[0] < 9
    assert sum(rewrite_calls) == 9
    progress = read_json(data_dir / "jobs-availability-sweep-progress.json", {})
    assert progress["state"] == "completed"
    assert progress["plannedCount"] == 9
    assert progress["checkedCount"] == 9
    assert progress["closedCount"] == 1
    assert progress["leftCount"] == 0
    assert progress["leftReason"] == ""
    assert progress["completedIds"] == []
    assert progress["pendingIds"] == []
    lifecycle_after = read_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json")
    assert lifecycle_after["job-closed"]["availabilityStatus"] == "unavailable"
    assert lifecycle_after["job-closed"]["availabilityClosureOrigin"] == "direct"
    assert lifecycle_after["job-closed"]["availabilityEvidence"]["kind"] == "direct_closed"
    assert lifecycle_after["job-closed"]["availabilityEvidence"]["httpStatus"] == 404
    for index in range(8):
        assert lifecycle_after[f"job-open-{index}"]["availabilityStatus"] == "available"
    json_rows = read_json(data_dir / "jobs-unified.json", [])
    assert len(json_rows) == 8
    assert all(row["availabilityId"] != "availability_closed" for row in json_rows)
    with BaluffoStore(data_dir) as storage:
        sqlite_rows = JobRuntimeStore(storage).current_rows()
    assert len(sqlite_rows) == 8
    assert all(row["availabilityId"] != "availability_closed" for row in sqlite_rows)
    tombstones = read_availability_tombstones(data_dir / "jobs-availability-tombstones.json")
    assert "availability_closed" in tombstones


def test_failed_batch_lifecycle_commit_restores_sqlite_generation_and_feed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    first = _canonical_feed_row("availability_1")
    first["id"] = "job-1"
    first["jobLink"] = "https://example.com/jobs/1"
    second = _canonical_feed_row("availability_2")
    second["id"] = "job-2"
    second["jobLink"] = "https://example.com/jobs/2"
    feed_rows = [first, second]
    write_job_lifecycle_state(
        data_dir / "jobs-lifecycle-state.json",
        {
            "job-1": {
                "status": "active",
                "availabilityId": "availability_1",
                "availabilityStatus": "available",
                "jobLink": first["jobLink"],
            },
            "job-2": {
                "status": "active",
                "availabilityId": "availability_2",
                "availabilityStatus": "available",
                "jobLink": second["jobLink"],
            },
        },
    )
    original_lifecycle = read_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json")
    (data_dir / "jobs-unified.json").write_text(json.dumps(feed_rows), encoding="utf-8")
    expected_rows = read_json(data_dir / "jobs-unified.json", [])
    with BaluffoStore(data_dir) as storage:
        storage.set_authority_mode("jobsFeed", "sqlite", reason="test-cutover")
        original_generation = (
            JobRuntimeStore(storage).replace_feed(run_id="seed", rows=expected_rows).generation
        )
    (data_dir / "jobs-availability-sweep-plan.json").write_text(
        json.dumps(
            {
                "rows": [
                    {"availabilityId": "availability_1"},
                    {"availabilityId": "availability_2"},
                ]
            }
        ),
        encoding="utf-8",
    )

    class Validator:
        def check(self, url: str) -> dict[str, Any]:
            return classify_direct_response(
                DirectResponse(410, url),
                original_url=url,
                checked_at="2026-07-10T10:00:00+00:00",
            )

    real_write = write_job_lifecycle_state
    calls = 0

    def fail_once(path: Path, rows: dict) -> None:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise OSError("lifecycle locked")
        real_write(path, rows)

    monkeypatch.setattr(availability_service_module, "write_job_lifecycle_state", fail_once)
    service = JobAvailabilityService(
        data_dir=data_dir,
        local_store_factory=lambda: None,
        validator=Validator(),
        enforce_direct=True,
    )
    result = service.start_sweep_from_plan(max_concurrent=2)

    assert result["started"] == 2
    assert _wait_for_sweep(service)
    assert calls == 1
    assert read_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json") == original_lifecycle
    restored_rows = read_json(data_dir / "jobs-unified.json", [])
    assert [row["availabilityId"] for row in restored_rows] == [
        "availability_1",
        "availability_2",
    ]
    with BaluffoStore(data_dir) as storage:
        runtime = JobRuntimeStore(storage)
        assert runtime.current_generation() == original_generation
        assert runtime.current_rows() == expected_rows
    progress = read_json(data_dir / "jobs-availability-sweep-progress.json", {})
    assert progress["state"] == "stopped"
    assert progress["leftReason"] == "apply_failed"
    assert progress["plannedCount"] == 2
    assert progress["checkedCount"] == 0
    assert progress["closedCount"] == 0
    assert progress["leftCount"] == 2
    assert progress["pendingIds"] == ["availability_1", "availability_2"]
    checkpoints = read_json(data_dir / "jobs-availability-direct-checkpoints.json", {})
    checkpoint_ids = {row["availabilityId"] for row in checkpoints["rows"]}
    assert checkpoint_ids
    assert checkpoint_ids <= {"availability_1", "availability_2"}
    assert all(row["kind"] == "direct_closed" for row in checkpoints["rows"])
