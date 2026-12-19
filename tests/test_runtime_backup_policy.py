"""Automatic runtime backup policy, manifest, and retirement backup checks."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

from src.bridge.runtime_backup import (
    clear_backup_restore_active,
    create_runtime_backup,
    list_runtime_backups,
    mark_backup_restore_active,
    maybe_run_automatic_backup,
    prune_pre_change_backups,
    prune_runtime_backups,
    runtime_backups_payload,
)
from src.jobs.fetch_failure_retirement import (
    backup_registry_retirement_files,
    mark_retirement_backup_applied,
)
from src.storage.baluffo_store import DEFAULT_DB_NAME
from src.storage.sqlite_backup import sqlite_quick_check


def _create_live_db(data_dir: Path) -> None:
    connection = sqlite3.connect(str(data_dir / DEFAULT_DB_NAME))
    try:
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute("CREATE TABLE registry_rows (id TEXT PRIMARY KEY, name TEXT)")
        connection.execute("INSERT INTO registry_rows VALUES ('r1', 'Studio One')")
        connection.commit()
    finally:
        connection.close()


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_runtime_backup_copies_sqlite_registry_runtime_state_and_hashes(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    _create_live_db(data_dir)
    (data_dir / "source-registry-active.json").write_text('[{"id":"r1"}]', encoding="utf-8")
    (data_dir / "source-registry-pending.json").write_text("[]", encoding="utf-8")
    (data_dir / "source-registry-tombstones.json").write_text("{}", encoding="utf-8")
    (data_dir / "admin-task-lifecycle.json").write_text(
        '{"rows":[{"taskType":"pipeline","runId":"run1"}]}', encoding="utf-8"
    )
    (data_dir / "jobs-fetch-report.json").write_text('{"summary":{}}', encoding="utf-8")
    (data_dir / "jobs-pipeline-schedule-config.json").write_text(
        '{"schemaVersion":1,"enabled":true}', encoding="utf-8"
    )
    (data_dir / "runtime").mkdir()
    (data_dir / "runtime" / "pipeline-status.json").write_text('{"active":false}', encoding="utf-8")
    (data_dir / "local-user-data" / "u1").mkdir(parents=True)
    (data_dir / "local-user-data" / "u1" / "saved.json").write_text(
        '{"saved":["job-1"]}', encoding="utf-8"
    )

    created = create_runtime_backup(
        data_dir,
        trigger="startup",
        app_version="1.2.3",
        build_commit="abc123",
        now=datetime(2026, 12, 19, 10, 30, tzinfo=UTC),
    )

    assert created["ok"] is True
    assert created["backupId"].startswith("runtime-backup-20261219T103000Z")
    backup_dir = Path(created["path"])
    assert backup_dir.parent == data_dir / "backups"
    manifest = json.loads((backup_dir / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["createdAt"] == "2026-12-19T10:30:00Z"
    assert manifest["appVersion"] == "1.2.3"
    assert manifest["build"]["commit"] == "abc123"
    assert manifest["trigger"] == "startup"
    assert manifest["sqlite"]["quickCheck"] == "ok"
    assert sqlite_quick_check(backup_dir / DEFAULT_DB_NAME) == "ok"

    copied_db = sqlite3.connect(str(backup_dir / DEFAULT_DB_NAME))
    try:
        rows = copied_db.execute("SELECT id, name FROM registry_rows").fetchall()
    finally:
        copied_db.close()
    assert rows == [("r1", "Studio One")]

    by_path = {entry["path"]: entry for entry in manifest["files"]}
    expected_paths = {
        DEFAULT_DB_NAME,
        "source-registry-active.json",
        "source-registry-pending.json",
        "source-registry-tombstones.json",
        "admin-task-lifecycle.json",
        "jobs-fetch-report.json",
        "jobs-pipeline-schedule-config.json",
        "runtime/pipeline-status.json",
        "local-user-data/u1/saved.json",
    }
    assert expected_paths <= set(by_path)
    for rel, entry in by_path.items():
        assert entry["sha256"] == _sha256(backup_dir / rel)
        assert entry["bytes"] == (backup_dir / rel).stat().st_size
    assert (backup_dir / "local-user-data" / "u1" / "saved.json").read_text(
        encoding="utf-8"
    ) == '{"saved":["job-1"]}'
    assert list_runtime_backups(data_dir)[0]["backupId"] == created["backupId"]


def test_automatic_backup_runs_once_per_day_for_startup_and_pipeline(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    _create_live_db(data_dir)
    day_one = datetime(2026, 12, 19, 8, 0, tzinfo=UTC)

    startup = maybe_run_automatic_backup(
        data_dir, trigger="startup", app_version="1.0.0", now=day_one
    )
    assert startup["ran"] is True
    assert startup["backup"]["backupId"].startswith("runtime-backup-20261219T080000Z")

    pipeline = maybe_run_automatic_backup(
        data_dir, trigger="pipeline", app_version="1.0.0", now=day_one + timedelta(hours=4)
    )
    assert pipeline["ran"] is False
    assert pipeline["skippedReason"] == "already_backed_up_today"
    assert len(list_runtime_backups(data_dir)) == 1

    next_day = maybe_run_automatic_backup(
        data_dir, trigger="startup", app_version="1.0.0", now=day_one + timedelta(days=1)
    )
    assert next_day["ran"] is True
    rows = list_runtime_backups(data_dir)
    assert len(rows) == 1
    assert rows[0]["backupId"] == next_day["backup"]["backupId"]
    assert startup["backup"]["backupId"] in next_day["prunedRuntimeBackups"]


def test_runtime_backup_retention_keeps_one_latest_backup(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    _create_live_db(data_dir)
    start = datetime(2026, 11, 1, 12, 0, tzinfo=UTC)
    created = [
        create_runtime_backup(
            data_dir,
            trigger="manual",
            app_version="1.0.0",
            now=start + timedelta(days=index),
        )
        for index in range(20)
    ]
    # Two backups on the same newest day: only the newest of that day is a daily keeper.
    newest_extra = create_runtime_backup(
        data_dir,
        trigger="manual",
        app_version="1.0.0",
        now=start + timedelta(days=19, hours=3),
    )

    moments: dict[str, datetime] = {}
    for row in created + [newest_extra]:
        manifest = json.loads((Path(row["path"]) / "manifest.json").read_text(encoding="utf-8"))
        moments[row["backupId"]] = datetime.fromisoformat(
            manifest["createdAt"].replace("Z", "+00:00")
        )
    expected = {newest_extra["backupId"]}
    payload = runtime_backups_payload(data_dir)
    assert payload["keptBackupId"] == newest_extra["backupId"]
    assert payload["keptAt"] == newest_extra["createdAt"]
    assert payload["policy"]["keepCount"] == 1
    assert payload["policy"]["dailyKeep"] == 1
    assert payload["policy"]["weeklyKeep"] == 1
    assert [row["kept"] for row in payload["backups"]].count(True) == 1

    pruned = prune_runtime_backups(data_dir)
    remaining = {row["backupId"] for row in list_runtime_backups(data_dir)}
    assert remaining == expected
    assert set(pruned) == set(moments) - expected


def test_retention_does_not_delete_a_backup_being_restored(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    _create_live_db(data_dir)
    older = create_runtime_backup(
        data_dir,
        trigger="startup",
        app_version="1.0.0",
        now=datetime(2026, 12, 18, 8, 0, tzinfo=UTC),
    )
    newer = create_runtime_backup(
        data_dir,
        trigger="startup",
        app_version="1.0.0",
        now=datetime(2026, 12, 19, 8, 0, tzinfo=UTC),
    )
    marker = mark_backup_restore_active(data_dir, older["backupId"])
    try:
        assert marker.is_file()
        assert prune_runtime_backups(data_dir) == []
        remaining = {row["backupId"] for row in list_runtime_backups(data_dir)}
        assert remaining == {older["backupId"], newer["backupId"]}
    finally:
        clear_backup_restore_active(data_dir, older["backupId"])
    assert prune_runtime_backups(data_dir) == [older["backupId"]]
    remaining = {row["backupId"] for row in list_runtime_backups(data_dir)}
    assert remaining == {newer["backupId"]}


def test_retirement_backup_uses_sqlite_backup_api_and_prunes_only_applied_old_backups(
    tmp_path: Path,
) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    _create_live_db(data_dir)
    active = data_dir / "source-registry-active.json"
    pending = data_dir / "source-registry-pending.json"
    rejected = data_dir / "source-registry-rejected.json"
    active.write_text('[{"id":"r1"}]', encoding="utf-8")
    pending.write_text("[]", encoding="utf-8")
    rejected.write_text("[]", encoding="utf-8")
    backup_dir = data_dir / "backups"

    manifest_path = backup_registry_retirement_files(
        state_path=None,
        active_path=active,
        pending_path=pending,
        rejected_path=rejected,
        backup_dir=backup_dir,
        stamp_source="2026-11-01T00:00:00Z",
    )
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["sqlite"]["quickCheck"] == "ok"
    assert manifest["applied"] is False
    assert not list(backup_dir.glob("*-wal"))
    assert not list(backup_dir.glob("*-shm"))
    sqlite_entry = next(item for item in manifest["files"] if item["label"] == "sqlite_registry_db")
    db_copy = Path(sqlite_entry["backup"])
    assert sqlite_quick_check(db_copy) == "ok"
    connection = sqlite3.connect(str(db_copy))
    try:
        assert connection.execute("SELECT id FROM registry_rows").fetchall() == [("r1",)]
    finally:
        connection.close()

    # An old but unapplied backup is evidence and is kept.
    now = datetime(2026, 12, 19, tzinfo=UTC)
    assert prune_pre_change_backups(backup_dir, now=now) == []
    assert manifest_path.exists()

    assert mark_retirement_backup_applied(manifest_path, applied_at="2026-11-01T00:01:00Z")
    marked = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert marked["applied"] is True
    assert marked["appliedAt"] == "2026-11-01T00:01:00Z"
    assert prune_pre_change_backups(backup_dir, now=now) == [manifest_path.name]
    assert not manifest_path.exists()
    assert not db_copy.exists()
