"""Runtime backup restore round-trip, verification, busy refusal, and routes."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from src.bridge import runtime_backup as runtime_backup_mod
from src.bridge import storage_rebuild as storage_rebuild_mod
from src.bridge.routes.get_ops_status import handle_ops_status_routes
from src.bridge.routes.post_routes_admin import handle_post
from src.bridge.runtime_backup import (
    RuntimeBackupError,
    create_runtime_backup,
    runtime_backups_payload,
)
from src.bridge.runtime_restore import restore_runtime_backup
from src.storage.baluffo_store import DEFAULT_DB_NAME
from tests.helpers.bridge_api import FakeHandler

ADMIN_TOKEN = "restore-admin-token"


class _HeaderHandler(FakeHandler):
    def __init__(self, headers: dict[str, str] | None = None) -> None:
        super().__init__()
        self.headers = headers or {}


def _write_state(data_dir: Path) -> None:
    data_dir.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(str(data_dir / DEFAULT_DB_NAME))
    try:
        connection.execute("CREATE TABLE registry_rows (id TEXT PRIMARY KEY, name TEXT)")
        connection.execute("INSERT INTO registry_rows VALUES ('r1', 'Studio One')")
        connection.execute("CREATE TABLE task_runs (task_type TEXT, run_id TEXT, status TEXT)")
        connection.commit()
    finally:
        connection.close()
    (data_dir / "source-registry-active.json").write_text(
        '[{"id":"r1","name":"Studio One"}]', encoding="utf-8"
    )
    (data_dir / "source-registry-pending.json").write_text("[]", encoding="utf-8")
    (data_dir / "admin-task-lifecycle.json").write_text('{"rows":[]}', encoding="utf-8")
    (data_dir / "jobs-pipeline-schedule-config.json").write_text(
        '{"schemaVersion":1,"enabled":true,"time":"09:00"}', encoding="utf-8"
    )
    (data_dir / "runtime").mkdir(exist_ok=True)
    (data_dir / "runtime" / "pipeline-status.json").write_text('{"active":false}', encoding="utf-8")
    (data_dir / "local-user-data" / "u1").mkdir(parents=True, exist_ok=True)
    (data_dir / "local-user-data" / "u1" / "saved.json").write_text(
        '{"saved":["job-1"]}', encoding="utf-8"
    )


def _db_rows(data_dir: Path) -> list[tuple[str, str]]:
    connection = sqlite3.connect(str(data_dir / DEFAULT_DB_NAME))
    try:
        rows = connection.execute("SELECT id, name FROM registry_rows ORDER BY id").fetchall()
    finally:
        connection.close()
    return [(str(row[0]), str(row[1])) for row in rows]


def _mutate_live_state(data_dir: Path) -> None:
    connection = sqlite3.connect(str(data_dir / DEFAULT_DB_NAME))
    try:
        connection.execute("UPDATE registry_rows SET name = 'Live Mutated' WHERE id = 'r1'")
        connection.execute("INSERT INTO task_runs VALUES ('fetch', 'fetch-mutated', 'succeeded')")
        connection.commit()
    finally:
        connection.close()
    (data_dir / "source-registry-active.json").write_text(
        '[{"id":"r1","name":"Live Mutated"}]', encoding="utf-8"
    )
    (data_dir / "jobs-pipeline-schedule-config.json").write_text(
        '{"schemaVersion":1,"enabled":false,"time":"22:00"}', encoding="utf-8"
    )
    (data_dir / "runtime" / "pipeline-status.json").write_text(
        '{"active":false,"stale":true}', encoding="utf-8"
    )
    (data_dir / "local-user-data" / "u1" / "saved.json").write_text(
        '{"saved":[]}', encoding="utf-8"
    )
    (data_dir / "local-user-data" / "u1" / "extra.json").write_text("{}", encoding="utf-8")


def _make_backup(tmp_path: Path, name: str = "data") -> tuple[Path, str]:
    data_dir = tmp_path / name
    _write_state(data_dir)
    created = create_runtime_backup(
        data_dir,
        trigger="startup",
        app_version="1.2.3",
        build={"commit": "abc123", "builtAt": "2026-12-19T00:00:00Z"},
    )
    return data_dir, str(created["backupId"])


def test_restore_round_trip_restores_sqlite_registry_config_and_local_data(
    tmp_path: Path,
) -> None:
    data_dir, backup_id = _make_backup(tmp_path)
    _mutate_live_state(data_dir)

    result = restore_runtime_backup(data_dir, backup_id, confirm=True)

    assert result["ok"] is True
    assert result["backupId"] == backup_id
    assert result["sqliteQuickCheck"] == "ok"
    assert result["appVersion"] == "1.2.3"
    assert result["build"]["commit"] == "abc123"
    assert result["fileCount"] == len(result["restoredFiles"])
    assert _db_rows(data_dir) == [("r1", "Studio One")]
    assert (data_dir / "source-registry-active.json").read_text(encoding="utf-8") == (
        '[{"id":"r1","name":"Studio One"}]'
    )
    assert (data_dir / "jobs-pipeline-schedule-config.json").read_text(encoding="utf-8") == (
        '{"schemaVersion":1,"enabled":true,"time":"09:00"}'
    )
    assert (data_dir / "runtime" / "pipeline-status.json").read_text(encoding="utf-8") == (
        '{"active":false}'
    )
    assert (data_dir / "local-user-data" / "u1" / "saved.json").read_text(encoding="utf-8") == (
        '{"saved":["job-1"]}'
    )
    assert not (data_dir / "local-user-data" / "u1" / "extra.json").exists()
    assert not list(data_dir.glob(".runtime-restore-*"))
    assert "local-user-data/u1/saved.json" in result["restoredFiles"]
    assert DEFAULT_DB_NAME in result["restoredFiles"]


def test_restore_requires_confirm_and_checksum_failure_leaves_live_state(
    tmp_path: Path,
) -> None:
    data_dir, backup_id = _make_backup(tmp_path)
    _mutate_live_state(data_dir)
    live_registry = (data_dir / "source-registry-active.json").read_text(encoding="utf-8")

    with pytest.raises(RuntimeBackupError) as unconfirmed:
        restore_runtime_backup(data_dir, backup_id)
    assert unconfirmed.value.code == "confirmation_required"
    assert _db_rows(data_dir) == [("r1", "Live Mutated")]
    assert (data_dir / "source-registry-active.json").read_text(encoding="utf-8") == live_registry

    backup_file = data_dir / "backups" / backup_id / "source-registry-active.json"
    backup_file.write_text('[{"id":"r1","name":"Tampered"}]', encoding="utf-8")

    with pytest.raises(RuntimeBackupError) as tampered:
        restore_runtime_backup(data_dir, backup_id, confirm=True)
    assert tampered.value.code == "backup_checksum_mismatch"
    assert _db_rows(data_dir) == [("r1", "Live Mutated")]
    assert (data_dir / "source-registry-active.json").read_text(encoding="utf-8") == live_registry
    assert (data_dir / "local-user-data" / "u1" / "extra.json").exists()


@pytest.mark.parametrize("busy_case", ["lifecycle", "pipeline", "sqlite", "rebuild", "extra_busy"])
def test_restore_refuses_while_task_pipeline_or_rebuild_is_active(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, busy_case: str
) -> None:
    data_dir, backup_id = _make_backup(tmp_path, f"data-{busy_case}")
    _mutate_live_state(data_dir)
    extra_busy = None
    if busy_case == "lifecycle":
        (data_dir / "admin-task-lifecycle.json").write_text(
            json.dumps(
                {"rows": [{"taskType": "pipeline", "runId": "run-active", "status": "running"}]}
            ),
            encoding="utf-8",
        )
    elif busy_case == "pipeline":
        (data_dir / "runtime" / "pipeline-status.json").write_text(
            '{"active":true,"runId":"pipeline-active"}', encoding="utf-8"
        )
    elif busy_case == "sqlite":
        connection = sqlite3.connect(str(data_dir / DEFAULT_DB_NAME))
        try:
            connection.execute("INSERT INTO task_runs VALUES ('fetch', 'fetch-active', 'running')")
            connection.commit()
        finally:
            connection.close()
    elif busy_case == "rebuild":
        monkeypatch.setattr(
            storage_rebuild_mod,
            "get_storage_rebuild_payload",
            lambda _root: {
                "ok": True,
                "storageRebuild": {"status": "running", "runId": "rebuild-active"},
            },
        )
    else:
        extra_busy = lambda: {"kind": "task", "taskType": "storage_reclaim", "runId": "reclaim-1"}

    with pytest.raises(RuntimeBackupError) as busy:
        restore_runtime_backup(data_dir, backup_id, confirm=True, extra_busy=extra_busy)

    assert busy.value.code == "backup_busy"
    assert busy.value.details["busy"]
    assert _db_rows(data_dir) == [("r1", "Live Mutated")]
    assert (data_dir / "source-registry-active.json").read_text(encoding="utf-8") == (
        '[{"id":"r1","name":"Live Mutated"}]'
    )
    assert (data_dir / "local-user-data" / "u1" / "extra.json").exists()


class _RestoreRouteApi:
    def __init__(self, data_dir: Path) -> None:
        self.data_dir = data_dir
        self.logs: list[tuple[str, str, dict[str, Any]]] = []

    def restore_runtime_backup(self, backup_id: str, *, confirm: bool = False) -> dict[str, Any]:
        return restore_runtime_backup(self.data_dir, backup_id, confirm=confirm)

    def bridge_log(self, level: str, event: str, **fields: Any) -> None:
        self.logs.append((level, event, fields))


def _post_restore(
    api: _RestoreRouteApi,
    payload: dict[str, Any],
    *,
    headers: dict[str, str] | None = None,
) -> dict[str, Any]:
    handler = _HeaderHandler(headers)
    handled = handle_post(
        handler,
        api=cast(Any, api),
        path="/ops/backups/restore",
        payload=payload,
    )
    assert handled is True
    return handler.sent[-1]


def test_backup_routes_list_require_token_confirm_and_map_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_dir, backup_id = _make_backup(tmp_path)
    listed_payload = runtime_backups_payload(data_dir)
    assert listed_payload["ok"] is True
    assert listed_payload["count"] == 1
    assert listed_payload["backups"][0]["backupId"] == backup_id
    assert listed_payload["policy"]["dailyKeep"] == 7
    assert listed_payload["policy"]["weeklyKeep"] == 4
    assert listed_payload["policy"]["preChangeRetentionDays"] == 30

    get_handler = FakeHandler()
    handled = handle_ops_status_routes(
        get_handler,
        api=cast(
            Any,
            SimpleNamespace(list_runtime_backups=lambda: runtime_backups_payload(data_dir)),
        ),
        path="/ops/backups",
        query={},
    )
    assert handled is True
    assert get_handler.sent[-1]["status"] == 200
    assert get_handler.sent[-1]["payload"]["count"] == 1

    api = _RestoreRouteApi(data_dir)
    monkeypatch.setenv("BALUFFO_ADMIN_TOKEN", ADMIN_TOKEN)

    missing_token = _post_restore(api, {"backupId": backup_id, "confirm": True})
    assert missing_token["status"] == 401
    assert missing_token["payload"]["errorCode"] == "admin_token_required"

    wrong_token = _post_restore(
        api,
        {"backupId": backup_id, "confirm": True},
        headers={"Authorization": "Bearer wrong"},
    )
    assert wrong_token["status"] == 401
    assert wrong_token["payload"]["errorCode"] == "admin_token_invalid"

    no_confirm = _post_restore(
        api,
        {"backupId": backup_id},
        headers={"Authorization": f"Bearer {ADMIN_TOKEN}"},
    )
    assert no_confirm["status"] == 400
    assert no_confirm["payload"]["errorCode"] == "confirmation_required"

    no_id = _post_restore(
        api,
        {"confirm": True},
        headers={"Authorization": f"Bearer {ADMIN_TOKEN}"},
    )
    assert no_id["status"] == 400
    assert no_id["payload"]["errorCode"] == "invalid_backup_id"

    not_found = _post_restore(
        api,
        {"backupId": "runtime-backup-20000101T000000Z", "confirm": True},
        headers={"Authorization": f"Bearer {ADMIN_TOKEN}"},
    )
    assert not_found["status"] == 404
    assert not_found["payload"]["errorCode"] == "backup_not_found"

    _mutate_live_state(data_dir)
    (data_dir / "runtime" / "pipeline-status.json").write_text(
        '{"active":true,"runId":"pipeline-active"}', encoding="utf-8"
    )
    busy = _post_restore(
        api,
        {"backupId": backup_id, "confirm": True},
        headers={"X-Admin-Token": ADMIN_TOKEN},
    )
    assert busy["status"] == 409
    assert busy["payload"]["errorCode"] == "backup_busy"
    assert busy["payload"]["busy"]
    assert _db_rows(data_dir) == [("r1", "Live Mutated")]

    (data_dir / "runtime" / "pipeline-status.json").write_text('{"active":false}', encoding="utf-8")
    restored = _post_restore(
        api,
        {"backupId": backup_id, "confirm": True},
        headers={"Authorization": f"Bearer {ADMIN_TOKEN}"},
    )
    assert restored["status"] == 200
    assert restored["payload"]["ok"] is True
    assert restored["payload"]["sqliteQuickCheck"] == "ok"
    assert _db_rows(data_dir) == [("r1", "Studio One")]
    assert api.logs[-1][1] == "runtime_backup_restored"

    monkeypatch.delenv("BALUFFO_ADMIN_TOKEN")
    unconfigured = _post_restore(
        api,
        {"backupId": backup_id, "confirm": True},
        headers={"Authorization": f"Bearer {ADMIN_TOKEN}"},
    )
    assert unconfigured["status"] == 401
    assert unconfigured["payload"]["errorCode"] == "admin_token_not_configured"
    assert runtime_backup_mod.runtime_backups_payload(data_dir)["count"] == 1
