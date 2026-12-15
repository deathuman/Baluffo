from __future__ import annotations

import threading

from src.bridge.sync_service import SyncService
from src.bridge.sync_state import ACTIVE_SYNC_RUNS, ACTIVE_SYNC_THREADS, SYNC_STATE_LOCK
from tests.bridge.test_sync_service import (
    _EMPTY_REGISTRY_STATE,
    _FakeSourceSync,
    _TaskLifecycle,
)
from tests.helpers.temp_paths import workspace_tmpdir


def test_sync_service_start_refuses_manual_sync_while_pipeline_active() -> None:
    with workspace_tmpdir("sync-service-pipeline-guard") as data_dir:
        with SYNC_STATE_LOCK:
            ACTIVE_SYNC_RUNS.clear()
            ACTIVE_SYNC_THREADS.clear()
        source_sync = _FakeSourceSync()
        lifecycle = _TaskLifecycle()
        svc = SyncService(
            data_dir=data_dir,
            source_sync=source_sync,
            bridge_log=lambda level, message, **fields: None,
            load_state=lambda: _EMPTY_REGISTRY_STATE,
            persist_state=lambda state: state,
            summarize_state=lambda _state: {
                "activeCount": 0,
                "pendingCount": 0,
                "rejectedCount": 0,
            },
            ops_state_lock=threading.RLock(),
            get_security_defaults=lambda: {"github_app_enabled_default": True},
            task_lifecycle=lifecycle,
            pipeline_active=lambda: True,
        )
        svc.update_saved_sync_settings({"enabled": True})
        try:
            refused = svc.start_sync_task("pull", reason="manual_pull", automatic=False)

            assert refused["started"] is False
            assert refused["error"] == "Jobs pipeline already running"
            assert source_sync.pull_calls == 0
            assert lifecycle.started == []
            assert svc.sync_task_running() is False

            started = svc.start_sync_task("push", reason="jobs_pipeline", automatic=False)
            assert started["started"] is True
            svc.wait_for_sync_tasks(timeout_s=5.0)
            assert source_sync.push_calls == 1
        finally:
            with SYNC_STATE_LOCK:
                ACTIVE_SYNC_RUNS.clear()
                ACTIVE_SYNC_THREADS.clear()
