import json
import threading
from pathlib import Path
from typing import Any

from src.admin_bridge import MAX_HISTORY_ROWS
from src.bridge.admin_task_lifecycle import AdminTaskLifecycle
from src.bridge.lifecycle_cleanup import reset_admin_task_lifecycle
from src.bridge.storage_health import storage_compaction_hold_active
from src.storage import BaluffoStore, TaskRuntimeStore
from tests.bridge._lifecycle_reaper_support import (
    _load_json_object,
    _parse_iso,
    _save_json,
    build_lifecycle,
)
from tests.bridge._lifecycle_reaper_support import reap as _reap


def test_cleanup_orphaned_startup_tasks_closes_dead_pipeline_discovery(
    tmp_path: Path,
) -> None:
    fixed_now = "2026-05-07T09:00:00+00:00"
    (tmp_path / "admin-task-state.json").write_text(
        json.dumps(
            {
                "discovery": {
                    "runId": "discovery_1",
                    "taskType": "discovery",
                    "pid": 29068,
                    "status": "running",
                    "startedAt": "2026-05-07T08:18:43+00:00",
                }
            }
        ),
        encoding="utf-8",
    )
    (tmp_path / "admin-task-lifecycle.json").write_text(
        json.dumps(
            {
                "schemaVersion": 1,
                "updatedAt": "2026-05-07T08:18:43+00:00",
                "rows": [
                    {
                        "runId": "pipeline_1",
                        "taskType": "pipeline",
                        "status": "running",
                        "ownerKind": "pipeline",
                        "startedAt": "2026-05-07T08:18:43+00:00",
                    },
                    {
                        "runId": "discovery_1",
                        "taskType": "discovery",
                        "status": "running",
                        "parentRunId": "pipeline_1",
                        "ownerKind": "pipeline",
                        "ownerPid": 29068,
                        "startedAt": "2026-05-07T08:18:43+00:00",
                    },
                ],
            }
        ),
        encoding="utf-8",
    )
    (tmp_path / "admin-run-history.json").write_text(
        json.dumps(
            [
                {
                    "runId": "pipeline_1",
                    "type": "pipeline",
                    "status": "started",
                    "startedAt": "2026-05-07T08:18:43+00:00",
                    "finishedAt": "",
                },
                {
                    "runId": "discovery_1",
                    "type": "discovery",
                    "status": "started",
                    "startedAt": "2026-05-07T08:18:43+00:00",
                    "finishedAt": "",
                },
            ]
        ),
        encoding="utf-8",
    )
    (tmp_path / "source-discovery-report.json").write_text(
        json.dumps(
            {
                "runId": "discovery_1",
                "startedAt": "2026-05-07T08:18:43+00:00",
                "finishedAt": "",
                "summary": {"queuedCandidateCount": 10},
                "taskProgress": {"active": True, "phaseKey": "scan"},
                "runtime": {"lifecycle": {"owner": "discovery_report"}},
            }
        ),
        encoding="utf-8",
    )

    result = _reap(
        tmp_path,
        pid_is_running=lambda _pid: False,
        now_iso=lambda: fixed_now,
    )

    assert result["ok"] is True
    assert int(result["orphaned"] or 0) == 2
    assert "clearedTaskState" not in result
    task_state = json.loads((tmp_path / "admin-task-state.json").read_text(encoding="utf-8"))
    assert task_state == {
        "discovery": {
            "runId": "discovery_1",
            "taskType": "discovery",
            "pid": 29068,
            "status": "running",
            "startedAt": "2026-05-07T08:18:43+00:00",
        }
    }
    lifecycle = json.loads((tmp_path / "admin-task-lifecycle.json").read_text(encoding="utf-8"))
    rows_by_run_id = {row["runId"]: row for row in lifecycle["rows"]}
    assert rows_by_run_id["pipeline_1"]["status"] == "orphaned"
    assert rows_by_run_id["discovery_1"]["status"] == "orphaned"
    assert rows_by_run_id["discovery_1"]["finishedAt"] == fixed_now
    history = json.loads((tmp_path / "admin-run-history.json").read_text(encoding="utf-8"))
    assert {row["runId"]: row["status"] for row in history} == {
        "pipeline_1": "error",
        "discovery_1": "error",
    }
    discovery_report = json.loads(
        (tmp_path / "source-discovery-report.json").read_text(encoding="utf-8")
    )
    assert discovery_report["status"] == "error"
    assert discovery_report["finishedAt"] == fixed_now
    assert discovery_report["taskProgress"]["active"] is False


def test_cleanup_orphaned_startup_tasks_closes_bridge_thread_sync(
    tmp_path: Path,
) -> None:
    fixed_now = "2026-05-15T01:40:00+02:00"
    (tmp_path / "admin-task-lifecycle.json").write_text(
        json.dumps(
            {
                "schemaVersion": 1,
                "updatedAt": "2026-05-15T01:32:33+02:00",
                "rows": [
                    {
                        "runId": "sync_stale",
                        "taskType": "sync",
                        "status": "running",
                        "stage": "pull",
                        "ownerKind": "bridge_thread",
                        "ownerPid": 0,
                        "startedAt": "2026-05-15T01:32:33+02:00",
                        "heartbeatAt": "2026-05-15T01:32:33+02:00",
                        "summary": {
                            "action": "pull",
                            "automatic": True,
                            "reason": "startup",
                        },
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    result = _reap(
        tmp_path,
        pid_is_running=lambda _pid: True,
        now_iso=lambda: fixed_now,
    )

    assert result["ok"] is True
    assert int(result["orphaned"] or 0) == 1
    lifecycle = json.loads((tmp_path / "admin-task-lifecycle.json").read_text(encoding="utf-8"))
    row = lifecycle["rows"][0]
    assert row["status"] == "orphaned"
    assert row["finishedAt"] == fixed_now
    assert row["terminalReason"] == "owner_inactive_without_terminal_report"
    assert row["summary"] == {
        "action": "pull",
        "automatic": True,
        "reason": "startup",
        "error": "owner_inactive_without_terminal_report",
        "orphanReason": "owner_kind_restart",
    }


def test_cleanup_orphaned_startup_tasks_closes_service_current_bridge_thread_row(
    tmp_path: Path,
) -> None:
    fixed_now = "2026-05-15T01:40:00+02:00"
    orphan_calls: list[dict[str, object]] = []

    def orphan_run(run_id: str, task_type: str, **kwargs: object) -> dict[str, object]:
        orphan_calls.append({"runId": run_id, "taskType": task_type, **kwargs})
        return {}

    result = _reap(
        tmp_path,
        pid_is_running=lambda _pid: True,
        now_iso=lambda: fixed_now,
        current_runs=lambda: [
            {
                "runId": "sync_sqlite_only",
                "taskType": "sync",
                "status": "running",
                "active": True,
                "ownerKind": "bridge_thread",
                "ownerPid": 0,
                "stage": "pull",
                "summary": {"action": "pull"},
                "taskProgress": {"active": True, "phaseKey": "remote_read"},
            }
        ],
        orphan_run=orphan_run,
    )

    assert result["ok"] is True
    assert int(result["orphaned"] or 0) == 1
    assert orphan_calls == [
        {
            "runId": "sync_sqlite_only",
            "taskType": "sync",
            "finished_at": fixed_now,
            "terminal_reason": "owner_inactive_without_terminal_report",
            "summary": {
                "action": "pull",
                "error": "owner_inactive_without_terminal_report",
                "orphanReason": "owner_kind_restart",
            },
            "progress": {
                "active": False,
                "phaseKey": "remote_read",
                "updatedAt": fixed_now,
            },
        }
    ]


def test_cleanup_orphaned_startup_tasks_updates_sqlite_authoritative_task_runs(
    tmp_path: Path,
) -> None:
    fixed_now = "2026-05-15T01:40:00+02:00"
    lifecycle_path = tmp_path / "admin-task-lifecycle.json"
    with BaluffoStore(tmp_path / "storage") as store:
        store.set_authority_mode("taskRuns", "shadow", reason="seed")
        runtime = TaskRuntimeStore(store, now_iso=lambda: fixed_now)
        lifecycle = AdminTaskLifecycle(
            lifecycle_path=lambda: lifecycle_path,
            max_rows=lambda: MAX_HISTORY_ROWS,
            lock=threading.RLock(),
            load_json_object=_load_json_object,
            save_json_atomic=_save_json,
            now_iso=lambda: fixed_now,
            parse_iso=_parse_iso,
            task_runtime_store=lambda: runtime,
        )
        lifecycle.start_run(
            run_id="sync_sqlite_active",
            task_type="sync",
            started_at="2026-05-15T01:32:33+02:00",
            stage="pull",
            owner_kind="bridge_thread",
            summary={"action": "pull"},
        )
        store.set_authority_mode("taskRuns", "sqlite", reason="test-cutover")
        _save_json(
            lifecycle_path,
            {"schemaVersion": 1, "updatedAt": "2026-05-15T01:32:33+02:00", "rows": []},
        )

        result = _reap(
            tmp_path,
            pid_is_running=lambda _pid: True,
            now_iso=lambda: fixed_now,
            current_runs=lifecycle.get_current_runs,
            orphan_run=lifecycle.orphan_run,
            sync_compaction_hold=lifecycle.sync_compaction_hold,
        )

        assert result["ok"] is True
        assert int(result["orphaned"] or 0) == 1
        assert runtime.current_task_runs() == []
        recent = runtime.recent_task_runs()
        assert recent[0]["runId"] == "sync_sqlite_active"
        assert recent[0]["lifecycleStatus"] == "orphaned"
        assert recent[0]["summary"]["error"] == "owner_inactive_without_terminal_report"


def test_cleanup_orphaned_startup_tasks_overwrites_finished_abort_evidence(
    tmp_path: Path,
) -> None:
    fixed_now = "2026-05-15T01:40:00+02:00"
    _save_json(
        tmp_path / "admin-task-lifecycle.json",
        {
            "schemaVersion": 1,
            "updatedAt": "2026-05-15T01:32:33+02:00",
            "rows": [
                {
                    "runId": "fetch_abort",
                    "taskType": "fetch",
                    "status": "running",
                    "stage": "aborting",
                    "ownerKind": "process",
                    "ownerPid": 123,
                    "startedAt": "2026-05-15T01:32:33+02:00",
                    "summary": {
                        "abortRequestedAt": "2026-05-15T01:35:00+02:00",
                        "abortReason": "test_abort",
                    },
                    "progress": {"active": True, "phaseKey": "aborting"},
                }
            ],
        },
    )
    _save_json(
        tmp_path / "jobs-fetch-report.json",
        {
            "runId": "fetch_abort",
            "startedAt": "2026-05-15T01:32:33+02:00",
            "finishedAt": "2026-05-15T01:36:00+02:00",
            "status": "ok",
            "summary": {"status": "ok", "outputCount": 4},
            "taskProgress": {"active": True, "phaseKey": "done"},
        },
    )
    _save_json(
        tmp_path / "jobs-fetch-tasks.json",
        {
            "runId": "fetch_abort",
            "finishedAt": "2026-05-15T01:36:00+02:00",
            "status": "ok",
            "taskProgress": {"active": True, "phaseKey": "done"},
        },
    )

    result = _reap(
        tmp_path,
        pid_is_running=lambda _pid: False,
        now_iso=lambda: fixed_now,
    )

    assert result["ok"] is True
    lifecycle = json.loads((tmp_path / "admin-task-lifecycle.json").read_text(encoding="utf-8"))
    row = lifecycle["rows"][0]
    assert row["status"] == "canceled"
    assert row["terminalReason"] == "user_abort_requested"
    report = json.loads((tmp_path / "jobs-fetch-report.json").read_text(encoding="utf-8"))
    assert report["status"] == "canceled"
    assert report["terminalReason"] == "user_abort_requested"
    assert report["summary"]["terminalReason"] == "user_abort_requested"
    assert report["taskProgress"]["active"] is False
    tasks = json.loads((tmp_path / "jobs-fetch-tasks.json").read_text(encoding="utf-8"))
    assert tasks["status"] == "canceled"
    assert tasks["taskProgress"]["active"] is False


def test_cleanup_orphaned_startup_tasks_keeps_running_process_owned_task(
    tmp_path: Path,
) -> None:
    (tmp_path / "admin-task-lifecycle.json").write_text(
        json.dumps(
            {
                "schemaVersion": 1,
                "updatedAt": "2026-05-07T08:00:00+00:00",
                "rows": [
                    {
                        "runId": "fetch_1",
                        "taskType": "fetch",
                        "status": "running",
                        "ownerKind": "process",
                        "ownerPid": 123,
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    result = _reap(
        tmp_path,
        pid_is_running=lambda _pid: True,
        now_iso=lambda: "2026-05-07T09:00:00+00:00",
    )

    assert result["ok"] is True
    assert int(result["orphaned"] or 0) == 0
    lifecycle = json.loads((tmp_path / "admin-task-lifecycle.json").read_text(encoding="utf-8"))
    assert lifecycle["rows"][0]["status"] == "running"


def test_cleanup_orphaned_startup_tasks_reaps_pidless_sqlite_row_with_cold_heartbeat(
    tmp_path: Path,
) -> None:
    """A pid-less, owner-less running row with a frozen heartbeat is reaped.

    Regression: two sync rows in the SQLite task_runs projection carried no
    ownerPid and no ownerKind, so neither the pid check nor the owner-kind
    allowlist could ever stale them; they blocked every later pipeline run.
    """

    fixed_now = "2026-09-02T13:00:00+00:00"
    lifecycle_path = tmp_path / "admin-task-lifecycle.json"
    with BaluffoStore(tmp_path / "storage") as store:
        store.set_authority_mode("taskRuns", "sqlite", reason="seed")
        runtime = TaskRuntimeStore(store, now_iso=lambda: fixed_now)
        runtime.upsert_task_run(
            {
                "runId": "sync_zombie_old",
                "taskType": "sync",
                "status": "running",
                "ownerPid": 0,
                "startedAt": "2026-08-27T17:50:12+00:00",
                "heartbeatAt": "2026-08-27T17:50:12+00:00",
            }
        )
        runtime.upsert_task_run(
            {
                "runId": "sync_zombie_recent",
                "taskType": "sync",
                "status": "running",
                "ownerPid": 0,
                "startedAt": "2026-09-02T12:50:00+00:00",
                "heartbeatAt": "2026-09-02T12:50:00+00:00",
            }
        )
        _save_json(
            lifecycle_path,
            {"schemaVersion": 1, "updatedAt": fixed_now, "rows": []},
        )

        result = _reap(
            tmp_path,
            pid_is_running=lambda _pid: True,
            now_iso=lambda: fixed_now,
            current_runs=runtime.current_task_runs,
            orphan_run=lambda run_id, task_type, **kwargs: runtime.upsert_task_run(
                {
                    "runId": run_id,
                    "taskType": task_type,
                    "status": "orphaned",
                    "finishedAt": kwargs.get("finished_at", ""),
                    "terminalReason": kwargs.get("terminal_reason", ""),
                    "summary": kwargs.get("summary") or {},
                    "progress": kwargs.get("progress") or {},
                    "error": kwargs.get("error", ""),
                }
            ),
        )

        assert result["ok"] is True
        assert int(result["orphaned"] or 0) == 1
        remaining_ids = {row["runId"] for row in runtime.current_task_runs()}
        assert remaining_ids == {"sync_zombie_recent"}  # fresh heartbeat survives
        recent_ids = {row["runId"] for row in runtime.recent_task_runs()}
        assert "sync_zombie_old" in recent_ids


def test_reset_admin_task_lifecycle_resets_runtime_artifacts_and_keeps_runid_history_only(
    tmp_path: Path,
) -> None:
    (tmp_path / "admin-run-history.json").write_text(
        json.dumps(
            [
                {
                    "id": "legacy_1",
                    "type": "fetch",
                    "status": "started",
                    "startedAt": "2026-03-01T00:00:00+00:00",
                    "finishedAt": "",
                },
                {
                    "id": "fetch_1",
                    "runId": "fetch_1",
                    "type": "fetch",
                    "status": "ok",
                    "startedAt": "2026-03-01T00:00:00+00:00",
                    "finishedAt": "2026-03-01T00:05:00+00:00",
                },
            ]
        ),
        encoding="utf-8",
    )
    (tmp_path / "admin-task-state.json").write_text(
        json.dumps({"fetch": {"runId": "fetch_live_1", "pid": 123}}), encoding="utf-8"
    )
    (tmp_path / "jobs-fetch-report.json").write_text(
        json.dumps({"runId": "fetch_live_1"}), encoding="utf-8"
    )
    (tmp_path / "jobs-fetch-tasks.json").write_text(
        json.dumps({"runId": "fetch_live_1"}), encoding="utf-8"
    )
    (tmp_path / "source-discovery-report.json").write_text(
        json.dumps({"runId": "discovery_live_1"}),
        encoding="utf-8",
    )

    result = reset_admin_task_lifecycle(tmp_path)

    assert result["ok"] is True
    assert int(result["keptHistoryRows"] or 0) == 1
    history = json.loads((tmp_path / "admin-run-history.json").read_text(encoding="utf-8"))
    assert len(history) == 1
    assert str(history[0].get("runId") or "") == "fetch_1"
    assert int(history[0].get("durationMs") or 0) == 300000
    lifecycle = json.loads((tmp_path / "admin-task-lifecycle.json").read_text(encoding="utf-8"))
    assert lifecycle == {"schemaVersion": 1, "updatedAt": "", "rows": []}
    assert not (tmp_path / "admin-run-history.legacy-pre-runid.json").exists()
    task_state = json.loads((tmp_path / "admin-task-state.json").read_text(encoding="utf-8"))
    assert task_state == {"fetch": {"runId": "fetch_live_1", "pid": 123}}
    fetch_report = json.loads((tmp_path / "jobs-fetch-report.json").read_text(encoding="utf-8"))
    assert str(fetch_report.get("runId") or "") == ""
    assert (
        str(((fetch_report.get("runtime") or {}).get("lifecycle") or {}).get("owner") or "")
        == "fetch_report"
    )
    fetch_tasks = json.loads((tmp_path / "jobs-fetch-tasks.json").read_text(encoding="utf-8"))
    assert str(fetch_tasks.get("runId") or "") == ""
    assert str(fetch_tasks.get("heartbeatAt") or "") == ""
    discovery_report = json.loads(
        (tmp_path / "source-discovery-report.json").read_text(encoding="utf-8")
    )
    assert str(discovery_report.get("runId") or "") == ""
    assert (
        str(((discovery_report.get("runtime") or {}).get("lifecycle") or {}).get("owner") or "")
        == "discovery_report"
    )


def test_cleanup_without_stale_rows_does_not_rehold_run_finished_mid_tick(
    tmp_path: Path,
) -> None:
    """A fresh row is not stale, so the no-stale path must ask the service for the hold.

    A live run can finish while the tick runs: the entry snapshot still lists it
    as active, so a hold derived from those rows would re-take a hold the run
    already released and report it active.
    """
    now = "2026-05-15T03:00:00+00:00"
    lifecycle = build_lifecycle(tmp_path, now_iso=lambda: now)

    def current_runs() -> list[dict[str, Any]]:
        rows = lifecycle.get_current_runs()
        # The live owner reports its terminal transition while the tick runs.
        lifecycle.finish_run(
            "fetch_live_tick",
            "fetch",
            finished_at="2026-05-15T03:00:02+00:00",
            terminal_reason="completed",
        )
        return rows

    lifecycle.start_run(
        run_id="fetch_live_tick",
        task_type="fetch",
        started_at="2026-05-15T02:59:00+00:00",
        owner_kind="process",
        owner_pid=456,
    )
    assert storage_compaction_hold_active() is True

    result = _reap(
        tmp_path,
        pid_is_running=lambda _pid: True,
        now_iso=lambda: now,
        current_runs=current_runs,
        sync_compaction_hold=lifecycle.sync_compaction_hold,
        startup=False,
    )

    assert result["orphaned"] == 0
    assert result["compactionHold"]["hasActiveTask"] is False
    assert storage_compaction_hold_active() is False


def test_cleanup_without_stale_rows_takes_hold_for_run_started_mid_tick(
    tmp_path: Path,
) -> None:
    """The no-stale path must also take the hold for a run that starts mid-tick."""
    now = "2026-05-15T03:00:00+00:00"
    lifecycle = build_lifecycle(tmp_path, now_iso=lambda: now)

    def current_runs() -> list[dict[str, Any]]:
        # The live owner starts its run while the tick is reading the ledger.
        lifecycle.start_run(
            run_id="fetch_started_mid_tick",
            task_type="fetch",
            started_at="2026-05-15T02:59:00+00:00",
            owner_kind="process",
            owner_pid=456,
            hold_compaction=False,
        )
        return []

    assert storage_compaction_hold_active() is False
    result = _reap(
        tmp_path,
        pid_is_running=lambda _pid: True,
        now_iso=lambda: now,
        current_runs=current_runs,
        sync_compaction_hold=lifecycle.sync_compaction_hold,
        startup=False,
    )

    assert result["orphaned"] == 0
    assert result["compactionHold"]["hasActiveTask"] is True
    assert result["compactionHold"]["activeRunIds"] == ["fetch_started_mid_tick"]
    assert storage_compaction_hold_active() is True


def test_startup_cleanup_resets_active_task_snapshot(tmp_path: Path) -> None:
    """The startup pass wipes the hot snapshot so a dead task cannot linger."""
    snapshot_path = tmp_path / "admin-active-task-snapshot.json"
    _save_json(
        snapshot_path,
        {
            "schemaVersion": 1,
            "summary": True,
            "source": "hot-active-snapshot",
            "snapshotAt": "2026-05-15T02:59:00+00:00",
            "tasks": [{"runId": "fetch_previous", "taskType": "fetch"}],
            "count": 1,
        },
    )

    _reap(
        tmp_path,
        pid_is_running=lambda _pid: True,
        now_iso=lambda: "2026-05-15T03:00:00+00:00",
    )

    snapshot = json.loads(snapshot_path.read_text(encoding="utf-8"))
    assert snapshot["snapshotAt"] == ""
    assert snapshot["tasks"] == []
    assert snapshot["count"] == 0
    assert snapshot["source"] == "hot-active-snapshot"


def test_cleanup_reports_compaction_hold_read_error_without_losing_reap(
    tmp_path: Path,
) -> None:
    """A hold read failure is carried in the result, not raised over the reap."""
    fixed_now = "2026-05-15T01:40:00+02:00"
    _save_json(
        tmp_path / "admin-task-lifecycle.json",
        {
            "schemaVersion": 1,
            "updatedAt": "2026-05-15T01:32:33+02:00",
            "rows": [
                {
                    "runId": "fetch_stale",
                    "taskType": "fetch",
                    "status": "running",
                    "ownerKind": "process",
                    "ownerPid": 4321,
                    "startedAt": "2026-05-15T01:32:33+02:00",
                }
            ],
        },
    )

    result = _reap(
        tmp_path,
        pid_is_running=lambda _pid: False,
        now_iso=lambda: fixed_now,
        sync_compaction_hold=lambda: {
            "hasActiveTask": False,
            "activeTaskCount": 0,
            "activeTaskTypes": [],
            "activeRunIds": [],
            "held": False,
            "changed": False,
            "error": "ledger read failed",
        },
    )

    assert result["ok"] is True
    assert result["orphaned"] == 1
    assert result["reaped"] == [
        {
            "runId": "fetch_stale",
            "taskType": "fetch",
            "reason": "owner_pid_dead",
            "aborted": False,
        }
    ]
    assert result["compactionHold"]["error"] == "ledger read failed"
    assert result["compactionHold"]["hasActiveTask"] is False


def test_tick_keeps_live_sync_and_pipeline_owners(tmp_path: Path) -> None:
    """A periodic tick judges a long-running in-process owner by its heartbeat."""
    now = "2026-05-15T03:00:00+00:00"
    _save_json(
        tmp_path / "admin-task-lifecycle.json",
        {
            "schemaVersion": 1,
            "updatedAt": now,
            "rows": [
                {
                    "runId": "sync_live",
                    "taskType": "sync",
                    "status": "running",
                    "stage": "pull",
                    "ownerKind": "bridge_thread",
                    "startedAt": "2026-05-15T00:00:00+00:00",
                    "heartbeatAt": "2026-05-15T02:59:30+00:00",
                    "summary": {"action": "pull"},
                },
                {
                    "runId": "pipeline_live",
                    "taskType": "pipeline",
                    "status": "running",
                    "stage": "starting",
                    "ownerKind": "pipeline",
                    "startedAt": "2026-05-15T02:59:00+00:00",
                    "heartbeatAt": "2026-05-15T02:59:30+00:00",
                },
            ],
        },
    )

    result = _reap(
        tmp_path,
        pid_is_running=lambda _pid: True,
        now_iso=lambda: now,
        startup=False,
    )

    assert result["orphaned"] == 0
    assert result["reaped"] == []
    assert storage_compaction_hold_active() is True
    payload = json.loads((tmp_path / "admin-task-lifecycle.json").read_text(encoding="utf-8"))
    rows = {row["runId"]: row for row in payload["rows"]}
    assert rows["sync_live"]["status"] == "running"
    assert rows["pipeline_live"]["status"] == "running"


def test_startup_reaps_previous_process_owners_with_fresh_heartbeats(tmp_path: Path) -> None:
    """The startup pass still treats in-process owner kinds as restart evidence."""
    now = "2026-05-15T03:00:00+00:00"
    _save_json(
        tmp_path / "admin-task-lifecycle.json",
        {
            "schemaVersion": 1,
            "updatedAt": now,
            "rows": [
                {
                    "runId": "sync_previous",
                    "taskType": "sync",
                    "status": "running",
                    "stage": "pull",
                    "ownerKind": "bridge_thread",
                    "startedAt": "2026-05-15T02:59:00+00:00",
                    "heartbeatAt": "2026-05-15T02:59:30+00:00",
                    "summary": {"action": "pull"},
                },
                {
                    "runId": "pipeline_previous",
                    "taskType": "pipeline",
                    "status": "running",
                    "stage": "starting",
                    "ownerKind": "pipeline",
                    "startedAt": "2026-05-15T02:59:00+00:00",
                    "heartbeatAt": "2026-05-15T02:59:30+00:00",
                },
            ],
        },
    )

    result = _reap(
        tmp_path,
        pid_is_running=lambda _pid: True,
        now_iso=lambda: now,
    )

    assert result["orphaned"] == 2
    assert {item["runId"] for item in result["reaped"]} == {
        "sync_previous",
        "pipeline_previous",
    }
    payload = json.loads((tmp_path / "admin-task-lifecycle.json").read_text(encoding="utf-8"))
    rows = {row["runId"]: row for row in payload["rows"]}
    assert rows["sync_previous"]["status"] == "orphaned"
    assert rows["pipeline_previous"]["status"] == "orphaned"
    assert rows["sync_previous"]["summary"]["orphanReason"] == "owner_kind_restart"
    assert rows["pipeline_previous"]["summary"]["orphanReason"] == "owner_kind_restart"
