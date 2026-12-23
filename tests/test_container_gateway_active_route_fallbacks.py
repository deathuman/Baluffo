from __future__ import annotations

import json
import os
import threading
import time
import uuid
from pathlib import Path
from urllib.error import URLError

import pytest

from src import container_gateway
from src.bridge.pipeline_control_files import write_pipeline_status
from src.bridge.stale_temp_cleanup import cleanup_stale_data_temps
from src.container_gateway import _GatewayState
from src.shared.json_io import atomic_temp_path


class _AliveBridgeProcess:
    def poll(self) -> None:
        return None


class _FakeResponse:
    status = 200
    headers = type("_Headers", (), {"get_content_charset": lambda self: "utf-8"})()

    def __init__(self, payload: dict[str, object]) -> None:
        self._payload = payload

    def __enter__(self) -> _FakeResponse:
        return self

    def __exit__(self, *_args: object) -> None:
        return None

    def read(self) -> bytes:
        return json.dumps(self._payload).encode("utf-8")


def _state(tmp_path: Path) -> _GatewayState:
    data_dir = tmp_path / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    return _GatewayState(
        data_dir=data_dir,
        static_root=Path(__file__).resolve().parents[1],
        internal_base_url="http://127.0.0.1:9",
        bridge_process=_AliveBridgeProcess(),
    )


def _write_schedule(data_dir: Path) -> None:
    (data_dir / "jobs-pipeline-schedule-config.json").write_text(
        json.dumps(
            {"enabled": True, "intervalHours": 11, "configuredAt": "2026-06-26T09:00:00+00:00"}
        ),
        encoding="utf-8",
    )


def test_storage_maintenance_preview_reuses_the_heavy_proxy_budget() -> None:
    timeout = container_gateway._proxy_timeout_for("GET", "/ops/storage-maintenance/preview")

    assert timeout == container_gateway.HEAVY_ROUTE_PROXY_TIMEOUT_SECONDS


def test_gateway_sync_summary_timeout_returns_delayed_fallback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    state = _state(tmp_path)
    monkeypatch.setattr(state, "bridge_listening", lambda timeout=0.15: True)
    monkeypatch.setattr(
        "src.container_gateway.urlopen",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(TimeoutError("slow sync summary")),
    )

    payload = state.sync_status_summary_payload()

    assert payload["ok"] is True
    assert payload["summaryView"] is True
    assert payload["degraded"] is True
    assert payload["delayed"] is True
    assert payload["source"] == "container-gateway-sync-delayed"
    assert "config" not in payload


def test_gateway_sync_summary_timeout_uses_last_ready_cache(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    state = _state(tmp_path)
    ready_payload = {
        "ok": True,
        "summaryView": True,
        "config": {"enabled": True, "ready": True, "state": "ready", "repo": "owner/repo"},
        "savedConfig": {"enabled": True},
        "runtime": {"state": "idle"},
    }
    monkeypatch.setattr(state, "bridge_listening", lambda timeout=0.15: True)
    monkeypatch.setattr(
        "src.container_gateway.urlopen", lambda *_args, **_kwargs: _FakeResponse(ready_payload)
    )
    assert state.sync_status_summary_payload()["config"]["ready"] is True

    monkeypatch.setattr(
        "src.container_gateway.urlopen",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(URLError("slow sync summary")),
    )

    payload = state.sync_status_summary_payload()

    assert payload["config"]["ready"] is True
    assert payload["config"]["state"] == "ready"
    assert payload["degraded"] is True
    assert payload["delayed"] is True
    assert payload["source"] == "container-gateway-sync-cache"


def _backdate(path: Path, *, age_s: float = 7200.0) -> None:
    old = time.time() - age_s
    os.utime(path, (old, old))


def test_gateway_startup_removes_stale_atomic_temps(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    stale = [
        data_dir / "jobs-pipeline-schedule-cache.json.tmp",
        data_dir / "jobs-pipeline-schedule-cache.json.37.1797728145072126907.tmp",
        data_dir / "sync-status-summary-cache.json.tmp",
        data_dir / "admin-task-lifecycle.json.37.1797728145072126907.tmp",
        data_dir / "source-registry-active.json.41.1797728145072126908.tmp",
        data_dir / "desktop-session.json.42.1797728145072126909.tmp",
        data_dir / f"jobs-unified.json.37.{uuid.uuid4().hex}.tmp",
        data_dir / f"baluffo-runtime.db.37.140.{uuid.uuid4().hex}.tmp",
        data_dir / f"local-data-store.json.{uuid.uuid4().hex}.tmp",
        data_dir / "baluffo-runtime.db.compact-37-deadbeef.tmp",
        data_dir / ".runtime-restore-db-abcdef1234.tmp",
    ]
    for path in stale:
        path.write_text("{}", encoding="utf-8")
        _backdate(path)
    real_files = [
        data_dir / "jobs-pipeline-schedule-cache.json",
        data_dir / "admin-task-lifecycle.json",
        data_dir / "source-registry-active.json",
        data_dir / "desktop-session.json",
    ]
    for path in real_files:
        path.write_text('{"ok": true}', encoding="utf-8")
        _backdate(path)
    unrelated = data_dir / "other.json.tmp"
    unrelated.write_text("{}", encoding="utf-8")
    _backdate(unrelated)

    _GatewayState(
        data_dir=data_dir,
        static_root=Path(__file__).resolve().parents[1],
        internal_base_url="http://127.0.0.1:9",
        bridge_process=_AliveBridgeProcess(),
    )

    assert all(not path.exists() for path in stale)
    assert all(path.read_text(encoding="utf-8") == '{"ok": true}' for path in real_files)
    assert unrelated.exists()


def test_gateway_startup_keeps_fresh_and_current_process_temps(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    fresh = data_dir / "admin-task-lifecycle.json.37.1797728145072126907.tmp"
    fresh.write_text("{}", encoding="utf-8")
    fresh_uuid = data_dir / f"jobs-unified.json.37.140.{uuid.uuid4().hex}.tmp"
    fresh_uuid.write_text("{}", encoding="utf-8")
    current_pid = data_dir / f"admin-task-lifecycle.json.{os.getpid()}.1797728145072126908.tmp"
    current_pid.write_text("{}", encoding="utf-8")
    _backdate(current_pid)
    current_uuid = data_dir / (f"jobs-unified.json.{os.getpid()}.140.{uuid.uuid4().hex}.tmp")
    current_uuid.write_text("{}", encoding="utf-8")
    _backdate(current_uuid)

    _GatewayState(
        data_dir=data_dir,
        static_root=Path(__file__).resolve().parents[1],
        internal_base_url="http://127.0.0.1:9",
        bridge_process=_AliveBridgeProcess(),
    )

    assert fresh.exists()
    assert fresh_uuid.exists()
    assert current_pid.exists()
    assert current_uuid.exists()


def test_atomic_temp_path_is_swept_when_stale(tmp_path: Path) -> None:
    target = tmp_path / "jobs-unified.json"
    temp = atomic_temp_path(target)
    assert temp.parent == target.parent
    assert temp.name.startswith(f"{target.name}.{os.getpid()}.")
    assert temp.suffix == ".tmp"
    temp.write_text("{}", encoding="utf-8")
    _backdate(temp)

    removed = cleanup_stale_data_temps(tmp_path, current_pid=os.getpid() + 1)

    assert removed == [temp.name]
    assert not temp.exists()


def test_cleanup_stale_data_temps_recurses_but_keeps_backups_and_real_files(
    tmp_path: Path,
) -> None:
    run_dir = tmp_path / "artifacts" / "fetch" / "run1"
    user_dir = tmp_path / "local-user-data" / "users" / "u1"
    nested_temps = [
        run_dir / f"evidence.json.gz.37.140.{uuid.uuid4().hex}.tmp",
        user_dir / f"saved-jobs.json.{uuid.uuid4().hex}.tmp",
        tmp_path / "updater" / f"install-state.json.37.140.{uuid.uuid4().hex}.tmp",
    ]
    for path in nested_temps:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("{}", encoding="utf-8")
        _backdate(path)
    fresh = run_dir / f"evidence.json.gz.37.140.{uuid.uuid4().hex}.tmp"
    fresh.write_text("{}", encoding="utf-8")
    real = user_dir / "saved-jobs.json"
    real.write_text("[]", encoding="utf-8")
    backup_temp = tmp_path / "backups" / "backup-1" / f"manifest.json.37.{uuid.uuid4().hex}.tmp"
    backup_temp.parent.mkdir(parents=True, exist_ok=True)
    backup_temp.write_text("{}", encoding="utf-8")
    _backdate(backup_temp)

    removed = cleanup_stale_data_temps(tmp_path, current_pid=os.getpid() + 1)

    assert sorted(removed) == sorted(path.name for path in nested_temps)
    assert all(not path.exists() for path in nested_temps)
    assert fresh.exists()
    assert real.read_text(encoding="utf-8") == "[]"
    assert backup_temp.exists()


def test_gateway_json_write_uses_unique_temp_name(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    target = data_dir / "jobs-pipeline-schedule-cache.json"
    # A stale fixed-name sibling must not be consumed or overwritten by a new write.
    stale_fixed = data_dir / "jobs-pipeline-schedule-cache.json.tmp"
    stale_fixed.write_text("stale", encoding="utf-8")

    container_gateway._write_json_file(target, {"ok": True, "status": {"nextRunAt": ""}})

    assert json.loads(target.read_text(encoding="utf-8"))["ok"] is True
    assert stale_fixed.read_text(encoding="utf-8") == "stale"
    assert [path.name for path in data_dir.glob("*.tmp")] == [stale_fixed.name]


def test_gateway_json_write_concurrent_writers_leave_no_temp(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    target = data_dir / "jobs-pipeline-schedule-cache.json"
    barrier = threading.Barrier(4)
    errors: list[BaseException] = []

    def _writer(index: int) -> None:
        barrier.wait()
        try:
            for attempt in range(20):
                container_gateway._write_json_file(target, {"writer": index, "attempt": attempt})
        except BaseException as exc:  # pragma: no cover - asserted below
            errors.append(exc)

    threads = [threading.Thread(target=_writer, args=(i,)) for i in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert errors == []
    assert json.loads(target.read_text(encoding="utf-8"))["writer"] in range(4)
    assert list(data_dir.glob("*.tmp")) == []


def test_gateway_direct_schedule_rejects_past_next_run_during_active_pipeline(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    state = _state(tmp_path)
    _write_schedule(state.data_dir)
    write_pipeline_status(
        state.data_dir,
        {"active": True, "runId": "pipeline_active", "stage": "fetch"},
        now_iso="2026-06-27T09:00:00Z",
    )
    monkeypatch.setattr(state, "bridge_listening", lambda timeout=0.15: True)
    monkeypatch.setattr(
        container_gateway,
        "urlopen",
        lambda *_args, **_kwargs: _FakeResponse(
            {
                "ok": True,
                "savedConfig": {"enabled": True, "intervalHours": 11},
                "status": {
                    "enabled": True,
                    "pending": False,
                    "due": False,
                    "nextRunAt": "2026-06-27T11:14:44+02:00",
                    "lastPipelineFinishedAt": "2026-06-27T00:14:44+02:00",
                },
            }
        ),
    )

    payload = state.jobs_pipeline_schedule_payload()

    assert payload["source"] == "container-gateway-fallback"
    assert payload["status"]["pipeline"]["active"] is True
    assert payload["status"]["due"] is False
    assert payload["status"]["nextRunAt"] == ""
    assert payload["status"]["nextAfterCurrentCompletes"] is True
