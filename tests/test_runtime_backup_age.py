"""Backup age reporting in runtime backup status and /ops/health."""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

from src.bridge.runtime_backup import (
    create_runtime_backup,
    runtime_backup_age_status,
    runtime_backups_payload,
)
from src.storage.baluffo_store import DEFAULT_DB_NAME


def _create_live_db(data_dir: Path) -> None:
    data_dir.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(str(data_dir / DEFAULT_DB_NAME))
    try:
        connection.execute("CREATE TABLE registry_rows (id TEXT PRIMARY KEY, name TEXT)")
        connection.execute("INSERT INTO registry_rows VALUES ('r1', 'Studio One')")
        connection.commit()
    finally:
        connection.close()


def test_backup_age_status_reports_age_and_warns_after_48_hours(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    _create_live_db(data_dir)
    moment = datetime(2026, 12, 19, 12, 0, tzinfo=UTC)
    created = create_runtime_backup(
        data_dir,
        trigger="startup",
        app_version="1.0.0",
        build_commit="age123",
        now=moment - timedelta(hours=50),
    )

    status = runtime_backup_age_status(data_dir, now=moment)
    assert status["lastBackupAt"] == created["createdAt"]
    assert status["lastBackupId"] == created["backupId"]
    assert status["ageSeconds"] == 50 * 3600
    assert status["ageHours"] == 50.0
    assert status["age"] == "2d 2h"
    assert status["stale"] is True
    assert status["olderThan48Hours"] is True
    assert "48 hours" in status["warning"]

    fresh = runtime_backup_age_status(data_dir, now=moment - timedelta(hours=49))
    assert fresh["age"] == "1h 0m"
    assert fresh["stale"] is False
    assert fresh["warning"] == ""

    payload = runtime_backups_payload(data_dir)
    assert payload["backupAge"]["lastBackupAt"] == created["createdAt"]
    assert payload["backupAge"]["stale"] is True


def test_backup_age_status_warns_when_no_backup_exists(tmp_path: Path) -> None:
    status = runtime_backup_age_status(tmp_path / "empty")
    assert status["lastBackupAt"] == ""
    assert status["ageSeconds"] is None
    assert status["age"] == "never"
    assert status["stale"] is True
    assert "No automatic backup" in status["warning"]
