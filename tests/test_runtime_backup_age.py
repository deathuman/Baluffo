"""Backup age reporting in runtime backup status and /ops/health."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

from src.bridge.runtime_backup import (
    create_runtime_backup,
    runtime_backup_age_status,
    runtime_backups_payload,
)
from tests.helpers.sqlite_fixtures import create_live_db as _create_live_db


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
