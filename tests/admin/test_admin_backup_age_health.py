"""Admin /ops/health payload includes runtime backup age and warning."""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

from src import admin_bridge
from src.bridge.runtime_backup import create_runtime_backup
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


def test_ops_health_and_ready_include_backup_age(admin_bridge_entrypoint_root: Path) -> None:
    data_dir = admin_bridge.JOBS_FETCH_REPORT_PATH.parent
    _create_live_db(data_dir)
    created = create_runtime_backup(
        data_dir,
        trigger="startup",
        app_version="1.0.0",
        build_commit="agehealth",
        now=datetime.now(UTC) - timedelta(hours=50),
    )
    api = admin_bridge._get_ops_api()

    health = api.compute_ops_health()
    assert health["backup"]["lastBackupAt"] == created["createdAt"]
    assert health["backup"]["lastBackupId"] == created["backupId"]
    assert health["backup"]["stale"] is True
    assert "48 hours" in health["backup"]["warning"]
    assert health["backup"]["ageSeconds"] >= 48 * 3600

    ready = api.compute_ops_health_ready()
    assert ready["backup"]["lastBackupAt"] == created["createdAt"]
    assert ready["backup"]["stale"] is True
