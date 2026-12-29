"""Normal cleanup trims terminal history and closes/prunes orphan rows itself."""

from __future__ import annotations

import json
import threading
from pathlib import Path
from typing import Any

from src.bridge.admin_task_lifecycle import AdminTaskLifecycle
from src.bridge.lifecycle_cleanup import cleanup_orphaned_startup_tasks
from src.storage import BaluffoStore, TaskRuntimeStore
from tests.bridge._lifecycle_reaper_support import (
    _load_json_object,
    _parse_iso,
    _save_json,
)
from tests.helpers.job_fixtures import _fixture_json


def _row(
    run_id: str,
    *,
    status: str,
    started_at: str,
    finished_at: str = "",
    task_type: str = "fetch",
    terminal_reason: str = "",
    progress: dict[str, Any] | None = None,
) -> dict[str, Any]:
    row: dict[str, Any] = {
        "runId": run_id,
        "taskType": task_type,
        "status": status,
        "startedAt": started_at,
        "heartbeatAt": started_at,
        "finishedAt": finished_at,
        "terminalReason": terminal_reason,
        "ownerKind": "process",
        "ownerPid": 0,
        "progress": progress or {},
        "summary": {},
    }
    return row


def _lifecycle(
    tmp_path: Path,
    runtime: TaskRuntimeStore,
    *,
    now_iso: str,
    max_rows: int = 240,
) -> AdminTaskLifecycle:
    lifecycle_path = tmp_path / "admin-task-lifecycle.json"
    return AdminTaskLifecycle(
        lifecycle_path=lambda: lifecycle_path,
        max_rows=lambda: max_rows,
        lock=threading.RLock(),
        load_json_object=_load_json_object,
        save_json_atomic=_save_json,
        now_iso=lambda: now_iso,
        parse_iso=_parse_iso,
        task_runtime_store=lambda: runtime,
    )


def _reap_as_cleanup(
    tmp_path: Path,
    lifecycle: AdminTaskLifecycle,
    *,
    now_iso: str,
) -> dict[str, Any]:
    return cleanup_orphaned_startup_tasks(
        tmp_path,
        pid_is_running=lambda _pid: True,
        now_iso=lambda: now_iso,
        current_runs=lifecycle.get_current_runs,
        orphan_run=lifecycle.orphan_run,
        cancel_run=lifecycle.cancel_run,
        lifecycle=lifecycle,
        sync_compaction_hold=lifecycle.sync_compaction_hold,
        startup=False,
    )


def test_cleanup_without_stale_rows_trims_ledger_and_prunes_sqlite_terminal_rows(
    tmp_path: Path,
) -> None:
    now = "2026-05-15T03:00:00+00:00"
    rows = [
        _row(
            f"fetch_{index}",
            status="succeeded",
            started_at=f"2026-05-15T0{index}:00:00+00:00",
            finished_at=f"2026-05-15T0{index}:30:00+00:00",
        )
        for index in range(5)
    ]
    _save_json(
        tmp_path / "admin-task-lifecycle.json",
        {"schemaVersion": 1, "updatedAt": now, "rows": rows},
    )
    with BaluffoStore(tmp_path / "storage") as store:
        store.set_authority_mode("taskRuns", "sqlite", reason="seed")
        runtime = TaskRuntimeStore(store, now_iso=lambda: now, task_row_limit=3)
        runtime.upsert_task_runs(rows)
        lifecycle = _lifecycle(tmp_path, runtime, now_iso=now, max_rows=3)

        result = _reap_as_cleanup(tmp_path, lifecycle, now_iso=now)

        assert result["orphaned"] == 0
        assert result["lifecycleCompaction"]["trimmedRows"] == 2
        assert result["lifecycleCompaction"]["retainedRows"] == 3
        lifecycle_rows = json.loads(
            (tmp_path / "admin-task-lifecycle.json").read_text(encoding="utf-8")
        )["rows"]
        assert [row["runId"] for row in lifecycle_rows] == _fixture_json(
            "inline/bridge/test_lifecycle_orphan_retention_116.json"
        )
        assert [row["runId"] for row in runtime.recent_task_runs()] == _fixture_json(
            "inline/bridge/test_lifecycle_orphan_retention_116.json"
        )


def test_cleanup_prunes_old_terminal_orphan_rows_and_closes_recent_orphan_progress(
    tmp_path: Path,
) -> None:
    now = "2026-05-15T03:00:00+00:00"
    rows = [
        _row(
            "fetch_old_orphan",
            status="orphaned",
            started_at="2026-05-13T00:00:00+00:00",
            finished_at="2026-05-13T00:05:00+00:00",
            terminal_reason="owner_inactive_without_terminal_report",
            progress={"active": True, "phaseKey": "fetching"},
            task_type="sync",
        ),
        _row(
            "fetch_recent_orphan",
            status="orphaned",
            started_at="2026-05-15T02:00:00+00:00",
            finished_at="2026-05-15T02:05:00+00:00",
            terminal_reason="owner_inactive_without_terminal_report",
            progress={"active": True, "phaseKey": "fetching"},
            task_type="sync",
        ),
        _row(
            "fetch_done",
            status="succeeded",
            started_at="2026-05-15T01:00:00+00:00",
            finished_at="2026-05-15T01:05:00+00:00",
            task_type="sync",
        ),
    ]
    _save_json(
        tmp_path / "admin-task-lifecycle.json",
        {"schemaVersion": 1, "updatedAt": now, "rows": rows},
    )
    with BaluffoStore(tmp_path / "storage") as store:
        store.set_authority_mode("taskRuns", "sqlite", reason="seed")
        runtime = TaskRuntimeStore(store, now_iso=lambda: now)
        runtime.upsert_task_runs(rows)
        lifecycle = _lifecycle(tmp_path, runtime, now_iso=now)

        result = _reap_as_cleanup(tmp_path, lifecycle, now_iso=now)

        compaction = result["lifecycleCompaction"]
        assert compaction["prunedOrphanRows"] == 1
        assert compaction["closedOrphanRows"] == 1
        lifecycle_rows = json.loads(
            (tmp_path / "admin-task-lifecycle.json").read_text(encoding="utf-8")
        )["rows"]
        assert {row["runId"] for row in lifecycle_rows} == {"fetch_recent_orphan", "fetch_done"}
        recent_orphan = next(row for row in lifecycle_rows if row["runId"] == "fetch_recent_orphan")
        assert recent_orphan["progress"]["active"] is False
        sqlite_ids = {row["runId"] for row in runtime.recent_task_runs()}
        assert sqlite_ids == {"fetch_recent_orphan", "fetch_done"}
