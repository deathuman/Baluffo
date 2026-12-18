"""Task-state artifact writes must not hold task_lock."""

from __future__ import annotations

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
