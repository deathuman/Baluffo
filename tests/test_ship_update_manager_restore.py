"""Data-backup restore must not replay a WAL left by the failed new build."""

from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
from pathlib import Path
from zipfile import ZipFile

import pytest

from src.ship.update_manager_apply import create_data_backup, restore_data_backup
from src.ship.update_manager_paths import ShipPaths
from tests.helpers.temp_paths import workspace_tmpdir

_CHILD_UNCHECKPOINTED_WRITE = """
import os, sqlite3, sys

conn = sqlite3.connect(sys.argv[1])
conn.execute("INSERT INTO t VALUES ('post-backup-row')")
conn.commit()
os._exit(0)
"""


def _seed_snapshot_database(db: Path) -> None:
    conn = sqlite3.connect(db)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("CREATE TABLE t(v TEXT)")
    conn.execute("INSERT INTO t VALUES ('snapshot-row')")
    conn.commit()
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    conn.close()


def _leave_uncheckpointed_write(db: Path) -> None:
    subprocess.run(
        [sys.executable, "-c", _CHILD_UNCHECKPOINTED_WRITE, str(db).replace("\\", "/")],
        check=True,
    )


def test_create_data_backup_excludes_updater_payload_trees() -> None:
    with workspace_tmpdir("ship-backup-updater-payload") as tmp:
        paths = ShipPaths.from_root(Path(tmp))
        paths.data.mkdir(parents=True, exist_ok=True)
        (paths.data / "user-data.json").write_text("keep", encoding="utf-8")
        updater = paths.data / "updater"
        updater.mkdir(parents=True, exist_ok=True)
        (updater / "install-state.json").write_text("keep", encoding="utf-8")
        excluded = {
            "updater/downloads/baluffo-portable-update.zip",
            "updater/staging/release/Baluffo.exe",
            "updater/rollback/0.3.070/runtime/Baluffo.exe",
        }
        for relative in excluded:
            path = paths.data.joinpath(*relative.split("/"))
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("drop", encoding="utf-8")
        lookalike = paths.data / "notes" / "updater" / "downloads" / "keep.txt"
        lookalike.parent.mkdir(parents=True, exist_ok=True)
        lookalike.write_text("keep", encoding="utf-8")

        backup = create_data_backup(paths)

        with ZipFile(backup) as archive:
            names = set(archive.namelist())
        assert "user-data.json" in names
        assert "updater/install-state.json" in names
        assert "notes/updater/downloads/keep.txt" in names
        assert names.isdisjoint(excluded)


def test_create_data_backup_captures_a_consistent_database() -> None:
    with workspace_tmpdir("ship-backup-consistent-db") as tmp:
        paths = ShipPaths.from_root(Path(tmp))
        paths.data.mkdir(parents=True, exist_ok=True)
        db = paths.data / "baluffo-runtime.db"
        conn = sqlite3.connect(db)
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("CREATE TABLE t(v TEXT)")
            conn.execute("INSERT INTO t VALUES ('snapshot-row')")
            conn.commit()
            assert (paths.data / "baluffo-runtime.db-wal").is_file()
            assert (paths.data / "baluffo-runtime.db-shm").is_file()

            backup = create_data_backup(paths)
        finally:
            conn.close()

        with ZipFile(backup) as archive:
            names = set(archive.namelist())
            assert "baluffo-runtime.db" in names
            assert "baluffo-runtime.db-wal" not in names
            assert "baluffo-runtime.db-shm" not in names
            metadata = json.loads(archive.read("data-backup-quick-check.json"))
            assert metadata["quickCheck"] == {"baluffo-runtime.db": "ok"}
            extracted = Path(tmp) / "extracted.db"
            extracted.write_bytes(archive.read("baluffo-runtime.db"))

        conn = sqlite3.connect(extracted)
        try:
            assert conn.execute("SELECT v FROM t").fetchall() == [("snapshot-row",)]
            assert conn.execute("PRAGMA quick_check").fetchone() == ("ok",)
        finally:
            conn.close()


def test_restore_keeps_a_wal_that_was_archived() -> None:
    with workspace_tmpdir("ship-restore-archived-wal") as tmp:
        paths = ShipPaths.from_root(Path(tmp))
        paths.data.mkdir(parents=True, exist_ok=True)
        paths.backups.mkdir(parents=True, exist_ok=True)
        source = paths.data / "baluffo-runtime.db"
        conn = sqlite3.connect(source)
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("CREATE TABLE t(v TEXT)")
            conn.execute("INSERT INTO t VALUES ('snapshot-row')")
            conn.commit()
            wal = source.with_name(f"{source.name}-wal")
            assert wal.is_file()
            backup = paths.backups / "data-backup-legacy.zip"
            with ZipFile(backup, "w") as archive:
                archive.write(source, source.name)
                archive.write(wal, wal.name)
        finally:
            conn.close()

        restore_data_backup(paths, backup)

        conn = sqlite3.connect(source)
        try:
            assert conn.execute("SELECT v FROM t").fetchall() == [("snapshot-row",)]
        finally:
            conn.close()


def test_restore_drops_a_wal_left_by_the_failed_build() -> None:
    with workspace_tmpdir("ship-restore-stale-wal") as tmp:
        paths = ShipPaths.from_root(Path(tmp))
        paths.data.mkdir(parents=True, exist_ok=True)
        db = paths.data / "baluffo-runtime.db"
        _seed_snapshot_database(db)
        backup = create_data_backup(paths)

        _leave_uncheckpointed_write(db)
        assert (paths.data / "baluffo-runtime.db-wal").is_file()
        assert (paths.data / "baluffo-runtime.db-shm").is_file()

        restore_data_backup(paths, backup)

        assert not (paths.data / "baluffo-runtime.db-wal").exists()
        assert not (paths.data / "baluffo-runtime.db-shm").exists()
        conn = sqlite3.connect(db)
        try:
            assert conn.execute("SELECT v FROM t ORDER BY rowid").fetchall() == [("snapshot-row",)]
            assert conn.execute("PRAGMA quick_check").fetchone() == ("ok",)
        finally:
            conn.close()


def test_restore_rejects_a_database_that_fails_quick_check() -> None:
    with workspace_tmpdir("ship-restore-corrupt") as tmp:
        paths = ShipPaths.from_root(Path(tmp))
        paths.data.mkdir(parents=True, exist_ok=True)
        paths.backups.mkdir(parents=True, exist_ok=True)
        backup = paths.backups / "data-backup-corrupt.zip"
        with ZipFile(backup, "w") as archive:
            archive.writestr("baluffo-runtime.db", b"not a sqlite database")

        with pytest.raises(RuntimeError, match="Restored database"):
            restore_data_backup(paths, backup)
