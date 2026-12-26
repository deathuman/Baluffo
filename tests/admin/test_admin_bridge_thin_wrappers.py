"""Tests for small admin_bridge utility helpers."""

import json
import threading
from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import pytest

from src import admin_bridge
from src.bridge import admin_entrypoint_runtime, admin_task_runtime, startup_work_budget
from src.bridge.server import runtime_state


@pytest.fixture(autouse=True)
def _isolated_startup_work_budget() -> Iterator[None]:
    # The budget is a process singleton; a listener bound by an earlier test
    # would otherwise make these direct startup calls look like a served bridge.
    startup_work_budget.reset_startup_work_budget()
    yield
    startup_work_budget.reset_startup_work_budget()


def test_parse_iso_handles_supported_and_invalid_inputs() -> None:
    cases = [
        (None, None),
        ("", None),
        ("   ", None),
        ("not-a-date", None),
        ("2026-03", None),
    ]
    for value, expected in cases:
        assert admin_bridge.parse_iso(value) is expected

    result = admin_bridge.parse_iso("2026-03-21T12:00:00")
    assert result is not None
    assert (result.year, result.month, result.day, result.hour) == (2026, 3, 21, 12)
    timezone_result = admin_bridge.parse_iso("2026-03-21T12:00:00+00:00")
    z_result = admin_bridge.parse_iso("2026-03-21T12:00:00Z")
    assert timezone_result is not None and timezone_result.tzinfo is not None
    assert z_result is not None and z_result.tzinfo is not None


def test_pid_is_running_rejects_non_positive_and_missing_pids() -> None:
    for pid in (0, -1, -100, None):
        assert admin_bridge.pid_is_running(pid) is False


def test_pid_is_running_rejects_posix_zombie_pid(
    admin_bridge_entrypoint_root, tmp_path, monkeypatch
):
    proc_dir = tmp_path / "proc" / "4242"
    proc_dir.mkdir(parents=True)
    (proc_dir / "stat").write_text("4242 (python) Z 1 1 1\n", encoding="utf-8")
    monkeypatch.setattr(admin_bridge.admin_entrypoint_runtime_mod.sys, "platform", "linux")
    monkeypatch.setattr(admin_bridge.admin_entrypoint_runtime_mod, "_PROC_ROOT", tmp_path / "proc")
    monkeypatch.setattr(admin_bridge.os, "kill", lambda _pid, _signal: None)

    assert admin_bridge.pid_is_running(4242) is False


def test_pid_is_running_accepts_posix_live_pid(admin_bridge_entrypoint_root, tmp_path, monkeypatch):
    proc_dir = tmp_path / "proc" / "4242"
    proc_dir.mkdir(parents=True)
    (proc_dir / "stat").write_text("4242 (python) S 1 1 1\n", encoding="utf-8")
    monkeypatch.setattr(admin_bridge.admin_entrypoint_runtime_mod.sys, "platform", "linux")
    monkeypatch.setattr(admin_bridge.admin_entrypoint_runtime_mod, "_PROC_ROOT", tmp_path / "proc")
    monkeypatch.setattr(admin_bridge.os, "kill", lambda _pid, _signal: None)

    assert admin_bridge.pid_is_running(4242) is True


def test_log_enabled_with_default_config(admin_bridge_entrypoint_root) -> None:
    assert isinstance(admin_bridge._log_enabled("info"), bool)


def test_on_bridge_started_runs_lifecycle_cleanup_before_startup_sync_without_legacy_reconcile(
    admin_bridge_entrypoint_root,
) -> None:
    calls: list[str] = []
    legacy_history_path = admin_bridge_entrypoint_root / "admin-run-history.json"
    legacy_history_path.write_text(
        json.dumps(
            [
                {
                    "runId": "legacy_history_only",
                    "type": "fetch",
                    "status": "ok",
                    "startedAt": "2026-05-06T18:00:00+00:00",
                    "finishedAt": "2026-05-06T18:01:00+00:00",
                }
            ]
        ),
        encoding="utf-8",
    )
    legacy_task_state_path = admin_bridge_entrypoint_root / "admin-task-state.json"
    legacy_task_state_path.write_text(
        json.dumps(
            {
                "discovery": {
                    "runId": "legacy_task_state_only",
                    "startedAt": "2026-05-06T18:02:00+00:00",
                    "heartbeatAt": "2026-05-06T18:03:00+00:00",
                    "pid": 789,
                }
            }
        ),
        encoding="utf-8",
    )

    def cleanup() -> dict[str, object]:
        calls.append("cleanup")
        return {"ok": True, "orphaned": 2}

    def runtime_cleanup(_data_dir) -> dict[str, object]:
        calls.append("runtime_cleanup")
        return {"ok": True, "checked": 5, "quarantined": [], "errors": []}

    def registry_compact(_data_dir) -> dict[str, object]:
        calls.append("registry_compact")
        return {"ok": True, "checked": 4, "compacted": [], "skipped": [], "errors": []}

    def startup_sync() -> dict[str, object]:
        calls.append("startup_sync")
        return {"ok": True, "scheduled": True}

    def startup_pipeline_schedule() -> dict[str, object]:
        calls.append("pipeline_schedule")
        return {"started": False, "enabled": False}

    pipeline_schedule_service = mock.Mock(
        start_background_polling=mock.Mock(side_effect=startup_pipeline_schedule)
    )

    with (
        mock.patch(
            "src.bridge.admin_task_runtime.cleanup_runtime_evidence_journals",
            side_effect=runtime_cleanup,
        ),
        mock.patch(
            "src.bridge.admin_task_runtime.compact_registry_journals",
            side_effect=registry_compact,
        ),
        mock.patch.object(admin_bridge, "cleanup_stale_startup_tasks", side_effect=cleanup),
        mock.patch.object(admin_bridge, "schedule_startup_sync_pull", side_effect=startup_sync),
        mock.patch.object(
            admin_bridge.admin_entrypoint_services_mod,
            "get_pipeline_schedule_service",
            return_value=pipeline_schedule_service,
        ),
    ):
        result = admin_bridge.on_bridge_started()

    assert calls == [
        "runtime_cleanup",
        "registry_compact",
        "cleanup",
        "startup_sync",
        "pipeline_schedule",
    ]
    lifecycle_path = admin_bridge_entrypoint_root / "admin-task-lifecycle.json"
    lifecycle_rows = (
        json.loads(lifecycle_path.read_text(encoding="utf-8")).get("rows", [])
        if lifecycle_path.exists()
        else []
    )
    assert {str(row.get("runId") or "") for row in lifecycle_rows}.isdisjoint(
        {"legacy_history_only", "legacy_task_state_only"}
    )
    assert legacy_history_path.exists() and legacy_task_state_path.exists()
    compaction_hold = result.pop("compactionHold")
    assert not compaction_hold["hasActiveTask"] and not compaction_hold["held"]
    assert result.pop("runtimeBackup")["ok"] is True
    assert result == {
        "runtimeEvidenceJournals": {"ok": True, "checked": 5, "quarantined": [], "errors": []},
        "registryJournals": {
            "ok": True,
            "checked": 4,
            "compacted": [],
            "skipped": [],
            "errors": [],
        },
        "cleanup": {"ok": True, "orphaned": 2},
        "discoveryReconciliation": 0,
        "startupSync": {"ok": True, "scheduled": True},
        "pipelineSchedule": {"started": False, "enabled": False},
    }


def test_sync_worker_writes_completed_row_with_summary(admin_bridge_entrypoint_root):
    admin_bridge.update_saved_sync_settings({"enabled": True})
    started_at = admin_bridge.now_iso()
    history_path = admin_bridge.OPS_HISTORY_PATH
    history_before = history_path.read_bytes() if history_path.exists() else None
    admin_bridge.start_lifecycle_run(
        run_id="sync_test_1",
        task_type="sync",
        started_at=started_at,
        owner_kind="bridge_thread",
        summary={"action": "pull"},
    )
    original_pull = admin_bridge.sync_pull_sources
    try:
        admin_bridge.sync_pull_sources = lambda: {
            "ok": True,
            "changed": True,
            "remoteFound": True,
            "remoteSha": "abc123",
            "remoteGeneratedAt": "2026-03-09T10:00:00+00:00",
            "summary": {"activeCount": 1, "pendingCount": 2, "rejectedCount": 3},
        }
        admin_bridge._run_sync_task_worker("sync_test_1", "pull", started_at)  # noqa: SLF001
        rows = admin_bridge.get_lifecycle_recent_runs()
        finished = [
            row
            for row in rows
            if str(row.get("runId") or "") == "sync_test_1"
            and str(row.get("type") or "") == "sync"
            and str(row.get("finishedAt") or "")
        ]
        assert len(finished) == 1
        last = finished[-1]
        assert str(last.get("lifecycleStatus") or "") == "succeeded"
        assert str(last.get("status") or "") == "ok"
        summary = last.get("summary") or {}
        assert str(summary.get("action") or "") == "pull"
        assert int(summary.get("activeCount") or 0) == 1
        assert int(summary.get("pendingCount") or 0) == 2
        assert int(summary.get("rejectedCount") or 0) == 3
        assert (history_path.read_bytes() if history_path.exists() else None) == history_before
    finally:
        admin_bridge.sync_pull_sources = original_pull


def test_sync_worker_failure_writes_error_row(admin_bridge_entrypoint_root):
    started_at = admin_bridge.now_iso()
    history_path = admin_bridge.OPS_HISTORY_PATH
    history_before = history_path.read_bytes() if history_path.exists() else None
    admin_bridge.start_lifecycle_run(
        run_id="sync_test_err",
        task_type="sync",
        started_at=started_at,
        owner_kind="bridge_thread",
        summary={"action": "push"},
    )
    original_push = admin_bridge.sync_push_sources
    try:

        def _boom():
            raise RuntimeError("network down")

        admin_bridge.sync_push_sources = _boom
        admin_bridge._run_sync_task_worker("sync_test_err", "push", started_at)  # noqa: SLF001
        rows = admin_bridge.get_lifecycle_recent_runs()
        finished = [
            row
            for row in rows
            if str(row.get("runId") or "") == "sync_test_err" and str(row.get("finishedAt") or "")
        ]
        assert len(finished) == 1
        assert str(finished[0].get("lifecycleStatus") or "") == "failed"
        assert str(finished[0].get("status") or "") == "error"
        assert "network down" in str((finished[0].get("summary") or {}).get("error") or "")
        assert (history_path.read_bytes() if history_path.exists() else None) == history_before
    finally:
        admin_bridge.sync_push_sources = original_push


def test_sync_worker_over_cap_summary_keeps_size_fields(admin_bridge_entrypoint_root):
    started_at = admin_bridge.now_iso()
    admin_bridge.start_lifecycle_run(
        run_id="sync_test_large",
        task_type="sync",
        started_at=started_at,
        owner_kind="bridge_thread",
        summary={"action": "push"},
    )
    original_push = admin_bridge.sync_push_sources

    class SnapshotTooLarge(RuntimeError):
        code = "snapshot_too_large"
        fields = {
            "sizeBytes": 12_000_000,
            "maxSnapshotSizeBytes": 10_000_000,
            "sizeWarning": True,
            "snapshotFormat": "sharded-v3",
            "shardCount": 1,
            "changedShardCount": 1,
            "shardsPushedBytes": 12_000_000,
            "manifestSizeBytes": 400,
            "shardCapBytes": 10_000_000,
            "shardHashes": {"shard-path": "sha"},
        }

    try:

        def _too_large():
            raise SnapshotTooLarge("Snapshot too large")

        admin_bridge.sync_push_sources = _too_large
        admin_bridge._run_sync_task_worker("sync_test_large", "push", started_at)  # noqa: SLF001
        rows = admin_bridge.get_lifecycle_recent_runs()
        finished = [
            row
            for row in rows
            if str(row.get("runId") or "") == "sync_test_large" and str(row.get("finishedAt") or "")
        ]
        assert len(finished) == 1
        assert str(finished[0].get("lifecycleStatus") or "") == "failed"
        summary = finished[0].get("summary") or {}
        assert summary["errorCode"] == "snapshot_too_large"
        assert summary["sizeBytes"] == 12_000_000
        assert summary["maxSnapshotSizeBytes"] == 10_000_000
        assert summary["sizeWarning"] is True
        assert summary["snapshotFormat"] == "sharded-v3"
        assert summary["shardCount"] == 1
        assert summary["changedShardCount"] == 1
        assert summary["shardsPushedBytes"] == 12_000_000
        assert summary["manifestSizeBytes"] == 400
        assert summary["shardCapBytes"] == 10_000_000
        assert summary["shardHashes"] == {"shard-path": "sha"}
    finally:
        admin_bridge.sync_push_sources = original_push


def test_wait_for_report_completion_ignores_stale_flag_until_report_finishes(
    admin_bridge_entrypoint_root,
):
    started_at = admin_bridge.now_iso()
    finished_at = admin_bridge.now_iso()
    reports = [
        {"startedAt": started_at, "finishedAt": ""},
        {"startedAt": started_at, "finishedAt": finished_at},
    ]

    def _next_report(*_args, **_kwargs):
        if len(reports) > 1:
            return reports.pop(0)
        return reports[0]

    class _NoWaitEvent:
        def wait(self, _seconds):
            return None

    with (
        mock.patch.object(admin_bridge, "load_json_object", side_effect=_next_report),
        mock.patch.object(admin_bridge, "report_is_stale_in_progress", return_value=True),
        mock.patch.object(admin_bridge.threading, "Event", return_value=_NoWaitEvent()),
    ):
        result = admin_bridge._wait_for_report_completion(  # noqa: SLF001
            report_path=admin_bridge_entrypoint_root / "source-discovery-report.json",
            started_at=started_at,
            timeout_s=10.0,
            report_name="discovery report",
        )
    assert str(result.get("finishedAt") or "") == finished_at


def test_wait_for_report_completion_can_fail_fast_when_stale_guard_enabled(
    admin_bridge_entrypoint_root,
):
    started_at = admin_bridge.now_iso()
    reports = [{"startedAt": started_at, "finishedAt": ""}]

    with (
        mock.patch.object(admin_bridge, "load_json_object", side_effect=reports),
        mock.patch.object(admin_bridge, "report_is_stale_in_progress", return_value=True),
    ):
        with pytest.raises(RuntimeError):
            admin_bridge._wait_for_report_completion(  # noqa: SLF001
                report_path=admin_bridge_entrypoint_root / "jobs-fetch-report.json",
                started_at=started_at,
                timeout_s=10.0,
                report_name="fetch report",
                fail_on_stale=True,
            )


def test_on_bridge_started_records_each_startup_step_metric(
    admin_bridge_entrypoint_root,
) -> None:
    metrics: list[tuple[str, dict[str, object] | None]] = []
    pipeline_schedule_service = mock.Mock(
        start_background_polling=mock.Mock(return_value={"started": True})
    )

    with (
        mock.patch.object(
            admin_bridge,
            "append_startup_metric",
            side_effect=lambda event, payload=None: metrics.append((event, payload)),
        ),
        mock.patch.object(
            admin_bridge._TASK_LIFECYCLE,  # noqa: SLF001
            "sync_compaction_hold",
            return_value={
                "hasActiveTask": True,
                "held": True,
                "changed": True,
                "activeTaskCount": 1,
                "activeTaskTypes": ["fetch"],
                "activeRunIds": ["fetch_live"],
                "error": "",
            },
        ),
        mock.patch(
            "src.bridge.admin_task_runtime.cleanup_runtime_evidence_journals",
            return_value={"checked": 0, "quarantined": [], "errors": []},
        ),
        mock.patch(
            "src.bridge.admin_task_runtime.compact_registry_journals",
            return_value={"checked": 0, "compacted": [], "errors": []},
        ),
        mock.patch.object(admin_bridge, "cleanup_stale_startup_tasks", return_value={}),
        mock.patch.object(admin_bridge, "schedule_startup_sync_pull", return_value={}),
        mock.patch.object(
            admin_bridge.admin_entrypoint_services_mod,
            "get_pipeline_schedule_service",
            return_value=pipeline_schedule_service,
        ),
        mock.patch.object(
            admin_bridge,
            "_get_discovery_service",
            return_value=mock.Mock(drain_pending_registry_reconciliation=mock.Mock(return_value=2)),
        ),
    ):
        admin_bridge.on_bridge_started()

    expected_steps = [
        "compaction_hold_seed",
        "runtime_evidence_journal_cleanup",
        "registry_sqlite_authority_move",
        "registry_journal_compaction",
        "stale_task_cleanup",
        "lifecycle_tombstone_repair",
        "runtime_backup",
        "discovery_reconciliation_retry_drain",
        "startup_sync_schedule",
        "pipeline_schedule_polling",
    ]
    started_steps = [
        payload["step"]
        for event, payload in metrics
        if event == "desktop_bridge_startup_step_started" and payload
    ]
    finished = [
        payload
        for event, payload in metrics
        if event == "desktop_bridge_startup_step_finished" and payload
    ]
    assert started_steps == expected_steps
    assert [payload["step"] for payload in finished] == expected_steps
    assert all(
        isinstance(payload["durationMs"], int) and payload["durationMs"] >= 0
        for payload in finished
    )

    # A rebuild held from a task that predates this bridge is visible here.
    seeded = next(payload for payload in finished if payload["step"] == "compaction_hold_seed")
    assert seeded["seededFromActiveTask"] is True
    assert seeded["held"] is True
    assert seeded["holdChanged"] is True
    assert seeded["activeTaskCount"] == 1
    assert seeded["activeTaskTypes"] == ["fetch"]
    assert seeded["activeRunIds"] == ["fetch_live"]
    drained = next(
        payload for payload in finished if payload["step"] == "discovery_reconciliation_retry_drain"
    )
    assert drained["attempted"] == 2


def test_on_bridge_started_seeds_the_compaction_hold_before_startup_steps(
    admin_bridge_entrypoint_root,
) -> None:
    calls: list[str] = []
    metrics: list[tuple[str, dict[str, object] | None]] = []

    def hold() -> dict[str, object]:
        calls.append("hold")
        return {
            "hasActiveTask": True,
            "held": True,
            "changed": True,
            "activeTaskCount": 1,
            "activeTaskTypes": ["fetch"],
            "activeRunIds": ["fetch_live"],
            "error": "",
        }

    def runtime_cleanup(_data_dir) -> dict[str, object]:
        calls.append("runtime_cleanup")
        return {"ok": True, "checked": 0, "quarantined": [], "errors": []}

    with (
        mock.patch.object(
            admin_bridge,
            "append_startup_metric",
            side_effect=lambda event, payload=None: metrics.append((event, payload)),
        ),
        mock.patch.object(
            admin_bridge._TASK_LIFECYCLE,  # noqa: SLF001
            "sync_compaction_hold",
            side_effect=hold,
        ),
        mock.patch(
            "src.bridge.admin_task_runtime.cleanup_runtime_evidence_journals",
            side_effect=runtime_cleanup,
        ),
        mock.patch(
            "src.bridge.admin_task_runtime.compact_registry_journals",
            return_value={"checked": 0, "compacted": [], "errors": []},
        ),
        mock.patch.object(admin_bridge, "cleanup_stale_startup_tasks", return_value={}),
        mock.patch.object(admin_bridge, "schedule_startup_sync_pull", return_value={}),
        mock.patch.object(
            admin_bridge.admin_entrypoint_services_mod,
            "get_pipeline_schedule_service",
            return_value=mock.Mock(
                start_background_polling=mock.Mock(return_value={"started": False})
            ),
        ),
    ):
        result = admin_bridge.on_bridge_started()

    # A task can already be running when this bridge starts, so the hold is seeded
    # from the ledger before any startup step can write.
    assert calls[0] == "hold"
    assert "runtime_cleanup" in calls
    assert result["compactionHold"]["hasActiveTask"] is True
    seeded = next(
        payload
        for event, payload in metrics
        if event == "desktop_bridge_startup_step_finished"
        and payload
        and payload["step"] == "compaction_hold_seed"
    )
    assert seeded["seededFromActiveTask"] is True
    assert seeded["held"] is True
    assert seeded["activeTaskTypes"] == ["fetch"]


def test_on_bridge_started_records_failed_step_before_reraising(
    admin_bridge_entrypoint_root,
) -> None:
    metrics: list[tuple[str, dict[str, object] | None]] = []

    with (
        mock.patch.object(
            admin_bridge,
            "append_startup_metric",
            side_effect=lambda event, payload=None: metrics.append((event, payload)),
        ),
        mock.patch(
            "src.bridge.admin_task_runtime.cleanup_runtime_evidence_journals",
            return_value={"checked": 0, "quarantined": [], "errors": []},
        ),
        mock.patch(
            "src.bridge.admin_task_runtime.compact_registry_journals",
            return_value={"checked": 0, "compacted": [], "errors": []},
        ),
        mock.patch.object(
            admin_bridge,
            "cleanup_stale_startup_tasks",
            side_effect=OSError("task ledger unavailable"),
        ),
    ):
        with pytest.raises(OSError, match="task ledger unavailable"):
            admin_bridge.on_bridge_started()

    finished = [
        payload
        for event, payload in metrics
        if event == "desktop_bridge_startup_step_finished" and payload
    ]
    assert [payload["step"] for payload in finished][-1] == "stale_task_cleanup"


def test_reclaim_startup_checks_use_the_configured_data_dir_without_an_open_store(
    admin_bridge_entrypoint_root, tmp_path, monkeypatch
) -> None:
    seen: list[tuple[str, Path, dict[str, object]]] = []
    triggers = admin_entrypoint_runtime.storage_reclaim_triggers

    def record(name: str):
        def call(path, **kwargs):
            seen.append((name, Path(path), kwargs))
            return {} if name != "idle" else True

        return call

    monkeypatch.setattr(triggers, "maintain_auto", record("maintain"))
    monkeypatch.setattr(triggers, "schedule_startup_check", record("startup"))
    monkeypatch.setattr(triggers, "start_idle_probe", record("idle"))

    # The store is opened lazily, so a bridge that has not served an Admin route
    # yet has no "released" row. Its own data dir must still get the checks.
    admin_entrypoint_runtime._schedule_reclaim_startup_checks(
        [], desktop_mode=True, data_dir=tmp_path
    )

    assert [name for name, _path, _kwargs in seen] == ["maintain", "startup", "idle"]
    assert {path for _name, path, _kwargs in seen} == {tmp_path.resolve()}
    assert all(kwargs["hold"] is False for _name, _path, kwargs in seen)


def test_reclaim_startup_checks_dedupe_the_released_and_configured_data_dir(
    admin_bridge_entrypoint_root, tmp_path, monkeypatch
) -> None:
    seen: list[tuple[str, Path, dict[str, object]]] = []
    triggers = admin_entrypoint_runtime.storage_reclaim_triggers

    def record(name: str):
        def call(path, **kwargs):
            seen.append((name, Path(path), kwargs))
            return {} if name != "idle" else True

        return call

    monkeypatch.setattr(triggers, "maintain_auto", record("maintain"))
    monkeypatch.setattr(triggers, "schedule_startup_check", record("startup"))
    monkeypatch.setattr(triggers, "start_idle_probe", record("idle"))

    admin_entrypoint_runtime._schedule_reclaim_startup_checks(
        [{"dataDir": str(tmp_path)}], desktop_mode=False, data_dir=str(tmp_path)
    )

    assert [name for name, _path, _kwargs in seen] == ["maintain", "startup", "idle"]
    assert {path for _name, path, _kwargs in seen} == {tmp_path.resolve()}
    # Container presentation holds task starts; the duplicate row must not make
    # the configured path a second scheduling target.
    assert all(kwargs["hold"] is True for _name, _path, kwargs in seen)


def test_finish_bridge_startup_hooks_releases_storage_maintenance_when_hooks_fail(
    admin_bridge_entrypoint_root,
) -> None:
    # The first-paint budget is a process singleton, and a test that bound a real
    # listener in this worker leaves it started -- admission would then read back
    # as "opened"/"budget-expired". This case is about a bridge that never bound.
    startup_work_budget.reset_startup_work_budget()
    released: list[dict[str, object]] = []
    phases: list[tuple[str, dict[str, object] | None]] = []

    def fail_startup_hooks() -> None:
        raise RuntimeError("startup hooks exploded")

    def release_maintenance(**kwargs) -> list[dict[str, object]]:
        released.append(dict(kwargs))
        return []

    with mock.patch.object(
        admin_bridge.admin_entrypoint_runtime_mod.storage_health,
        "resume_storage_maintenance",
        side_effect=release_maintenance,
    ):
        with pytest.raises(RuntimeError, match="startup hooks exploded"):
            admin_bridge.admin_entrypoint_runtime_mod.finish_bridge_startup_hooks(
                on_started=fail_startup_hooks,
                append_startup_metric=lambda event, payload=None: phases.append((event, payload)),
            )

    assert released == [{"reason": "bridge-served"}]
    # The chain is admitted through the first-paint budget first; a hooks failure
    # must still release storage maintenance immediately after. The budget is not
    # armed here (no listener bound), so admission is reported as such.
    assert [event for event, _payload in phases] == [
        "desktop_bridge_startup_work_admitted",
        "desktop_bridge_storage_maintenance_resumed",
    ]
    assert (phases[0][1] or {})["admission"] == "not-armed"


def test_compaction_hold_seed_finished_row_hits_the_startup_journal(tmp_path) -> None:
    metrics_path = tmp_path / "desktop-startup-metrics.jsonl"
    previous_path = runtime_state.STARTUP_METRICS_PATH
    root = mock.Mock()
    root.append_startup_metric = lambda event, payload=None: runtime_state.append_startup_metric(
        event, payload, now_iso=lambda: "2026-10-17T09:00:00+00:00"
    )
    seed = {
        "hasActiveTask": True,
        "held": True,
        "changed": True,
        "activeTaskCount": 1,
        "activeTaskTypes": ["fetch"],
        "activeRunIds": ["fetch_live"],
        "error": "",
    }
    try:
        runtime_state.STARTUP_METRICS_PATH = metrics_path
        admin_task_runtime._run_startup_step(  # noqa: SLF001
            root,
            "compaction_hold_seed",
            lambda: dict(seed),
            summarize=admin_task_runtime._compaction_hold_metric_fields,  # noqa: SLF001
        )
    finally:
        runtime_state.STARTUP_METRICS_PATH = previous_path

    rows = [
        json.loads(line)
        for line in metrics_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    assert [row["event"] for row in rows] == [
        "desktop_bridge_startup_step_started",
        "desktop_bridge_startup_step_finished",
    ]
    payload = rows[-1]["payload"]
    assert payload == {
        "step": "compaction_hold_seed",
        "durationMs": payload["durationMs"],
        "seededFromActiveTask": True,
        "held": True,
        "holdChanged": True,
        "activeTaskCount": 1,
        "activeTaskTypes": ["fetch"],
        "activeRunIds": ["fetch_live"],
        "error": "",
    }
    assert isinstance(payload["durationMs"], int)


def test_start_jobs_pipeline_task_does_not_wait_for_priority_manifest(monkeypatch) -> None:
    events: list[str] = []
    release = threading.Event()

    class _Pipeline:
        def start_task(self, payload=None) -> dict[str, object]:
            events.append("pipeline_started")
            return {"started": True, "runId": "pipeline_1"}

    class _Availability:
        def prepare_priority_manifest(self) -> dict[str, object]:
            events.append("manifest_started")
            release.wait(5)
            events.append("manifest_finished")
            return {}

    root = SimpleNamespace(
        _get_pipeline_service=lambda: _Pipeline(),
        _get_job_availability_service=lambda: _Availability(),
        bridge_log=lambda *_args, **_kwargs: events.append("manifest_warn"),
    )
    threads = []
    real_refresh = admin_task_runtime.refresh_priority_manifest_in_background

    def record_refresh(service, **kwargs):
        thread = real_refresh(service, **kwargs)
        threads.append(thread)
        return thread

    monkeypatch.setattr(
        admin_task_runtime, "refresh_priority_manifest_in_background", record_refresh
    )

    result = admin_task_runtime.start_jobs_pipeline_task({}, root_mod=root)

    assert result == {"started": True, "runId": "pipeline_1"}
    assert events[0] == "pipeline_started"
    assert "manifest_finished" not in events, "the launch response must not wait on the rebuild"
    release.set()
    assert threads, "a successful start must schedule the rebuild"
    threads[0].join(5)
    assert events[-1] == "manifest_finished"


def test_start_jobs_pipeline_task_skips_manifest_refresh_when_start_is_refused(monkeypatch) -> None:
    events: list[str] = []

    class _Pipeline:
        def start_task(self, payload=None) -> dict[str, object]:
            return {"started": False, "error": "Jobs pipeline already running"}

    class _Availability:
        def prepare_priority_manifest(self) -> dict[str, object]:
            events.append("manifest_started")
            return {}

    def fail_refresh(*_args, **_kwargs):
        raise AssertionError("a refused start must not rebuild the manifest")

    monkeypatch.setattr(admin_task_runtime, "refresh_priority_manifest_in_background", fail_refresh)
    root = SimpleNamespace(
        _get_pipeline_service=lambda: _Pipeline(),
        _get_job_availability_service=lambda: _Availability(),
        bridge_log=lambda *_args, **_kwargs: events.append("log"),
    )

    result = admin_task_runtime.start_jobs_pipeline_task({}, root_mod=root)

    assert result["started"] is False
    assert events == []
