"""Task-state artifact writes must not hold task_lock."""

from __future__ import annotations

import threading
from pathlib import Path

import pytest

from src.jobs.pipeline_runtime_summary import PipelineTaskRuntime
from src.jobs.pipeline_runtime_writers import make_task_state_writer
from tests.helpers.jobs_rows import task_row


def test_task_state_writer_keeps_task_lock_free_during_artifact_writes(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from src.jobs import pipeline_runtime_writers

    runtime = PipelineTaskRuntime(task_rows={"source_a": task_row()})
    task_state_path = tmp_path / "task-state.json"
    report_path = tmp_path / "report.json"
    active_snapshot_path = tmp_path / "active-snapshot.sqlite3"
    lock_checks: list[tuple[str, bool]] = []

    def lock_is_free() -> bool:
        acquired = runtime.task_lock.acquire(blocking=False)
        if acquired:
            runtime.task_lock.release()
        return acquired

    def fake_write(path: Path, text: str) -> bool:
        lock_checks.append((str(path), lock_is_free()))
        if str(path) == str(task_state_path):
            task_state_path.write_text(text, encoding="utf-8")
        return True

    def fake_upsert(path: Path, _rows: list[dict[str, object]], *, snapshot_at: str) -> None:
        lock_checks.append((str(path), lock_is_free()))

    monkeypatch.setattr(pipeline_runtime_writers, "upsert_snapshot_rows", fake_upsert)
    write_task_state = make_task_state_writer(
        runtime=runtime,
        run_id="run-lock-free",
        started_at="2026-04-19T00:00:00Z",
        report_path=str(report_path),
        task_state_path=task_state_path,
        active_snapshot_path=active_snapshot_path,
        normalize_task_state_payload=lambda payload, **_kwargs: payload,
        write_text_if_changed=fake_write,
        min_interval_s=0.0,
    )

    write_task_state(force=True)

    assert lock_checks
    assert all(lock_free for _path, lock_free in lock_checks)
    assert task_state_path.exists()


def test_task_state_writer_keeps_task_lock_free_during_payload_build_and_normalize(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A slow payload build must not block concurrent task-row updates."""
    from src.jobs import pipeline_runtime_writers

    runtime = PipelineTaskRuntime(task_rows={"source_a": task_row()})
    task_state_path = tmp_path / "task-state.json"
    report_path = tmp_path / "report.json"
    build_started = threading.Event()
    release_build = threading.Event()
    concurrent_acquired = threading.Event()
    lock_checks: list[tuple[str, bool]] = []
    writer_errors: list[BaseException] = []

    def lock_is_free() -> bool:
        acquired = runtime.task_lock.acquire(blocking=False)
        if acquired:
            runtime.task_lock.release()
        return acquired

    real_builder = pipeline_runtime_writers.build_fetch_live_task_payload_from_snapshot

    def slow_builder(snapshot, **kwargs):
        lock_checks.append(("build", lock_is_free()))
        build_started.set()
        release_build.wait(timeout=5.0)
        return real_builder(snapshot, **kwargs)

    def normalize(payload, **_kwargs):
        lock_checks.append(("normalize", lock_is_free()))
        return payload

    monkeypatch.setattr(
        pipeline_runtime_writers,
        "build_fetch_live_task_payload_from_snapshot",
        slow_builder,
    )
    write_task_state = make_task_state_writer(
        runtime=runtime,
        run_id="run-build-lock-free",
        started_at="2026-04-19T00:00:00Z",
        report_path=str(report_path),
        task_state_path=task_state_path,
        active_snapshot_path=None,
        normalize_task_state_payload=normalize,
        write_text_if_changed=lambda path, text: path.write_text(text, encoding="utf-8") or True,
        min_interval_s=0.0,
    )

    def run_writer() -> None:
        try:
            write_task_state(force=True)
        except BaseException as exc:  # noqa: BLE001 - surfaced in the assertion below
            writer_errors.append(exc)

    writer_thread = threading.Thread(target=run_writer)
    writer_thread.start()
    try:
        assert build_started.wait(timeout=5.0)

        def acquire_task_lock() -> None:
            with runtime.task_lock:
                concurrent_acquired.set()

        lock_holder = threading.Thread(target=acquire_task_lock)
        lock_holder.start()
        try:
            assert concurrent_acquired.wait(timeout=5.0)
        finally:
            release_build.set()
            lock_holder.join(timeout=5.0)
            writer_thread.join(timeout=5.0)
    finally:
        release_build.set()
        writer_thread.join(timeout=5.0)

    assert writer_errors == []
    assert not writer_thread.is_alive()
    assert lock_checks == [("build", True), ("normalize", True)]
    assert task_state_path.exists()
