"""Refusal branch of ``BaluffoStore._validate_database_file`` and its install callers."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from src.storage import BaluffoStore, BaluffoStoreError
from tests.helpers.temp_paths import workspace_tmpdir

_QUICK_CHECK_FAILED = "quick_check failed for"
_UNREADABLE_DATABASE = "SQLite database is unreadable for"


def test_validate_database_file_reports_a_non_ok_quick_check(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    class _NonOkQuickCheck:
        def execute(self, _sql: str) -> _NonOkQuickCheck:
            return self

        def fetchone(self) -> tuple[str, ...]:
            return ("*** in database main ***",)

        def close(self) -> None:
            pass

    monkeypatch.setattr(sqlite3, "connect", lambda *_args, **_kwargs: _NonOkQuickCheck())

    with pytest.raises(BaluffoStoreError, match=_QUICK_CHECK_FAILED):
        BaluffoStore._validate_database_file(tmp_path / "corrupt.db")


def _write_corrupt_copy(store: BaluffoStore, target: Path) -> Path:
    """Checkpoint, copy the live DB, and break its ``schema_migrations`` page."""
    store.checkpoint_required(mode="TRUNCATE")
    target.write_bytes(store.db_path.read_bytes())
    conn = sqlite3.connect(target)
    try:
        root_page = int(
            conn.execute(
                "SELECT rootpage FROM sqlite_schema WHERE name = 'schema_migrations'"
            ).fetchone()[0]
        )
        page_size = int(conn.execute("PRAGMA page_size").fetchone()[0])
    finally:
        conn.close()
    data = bytearray(target.read_bytes())
    start = (root_page - 1) * page_size
    # Page header: type(1), first freeblock(2), cell count(2). More cells than
    # fit makes quick_check reject the page instead of the file failing to open.
    data[start + 3 : start + 5] = b"\xff\xff"
    target.write_bytes(bytes(data))
    return target


def test_install_rebuilt_database_refuses_a_corrupt_staging_copy() -> None:
    with workspace_tmpdir("store-staging-rebuild") as data_dir:
        with BaluffoStore(data_dir) as store:
            store.write(
                lambda conn: conn.execute(
                    "CREATE TABLE canary (id INTEGER PRIMARY KEY, label TEXT NOT NULL)"
                )
            )
            store.write(
                lambda conn: conn.execute("INSERT INTO canary(id, label) VALUES (1, 'live')")
            )
            staging = _write_corrupt_copy(store, data_dir / "staged-rebuild.db")

            # SQLite reports a corrupt copy either as a non-ok quick_check result or,
            # depending on the platform build, as a DatabaseError while it runs it.
            with pytest.raises(
                BaluffoStoreError,
                match=f"{_QUICK_CHECK_FAILED}|{_UNREADABLE_DATABASE}",
            ):
                store.install_rebuilt_database(
                    staging, expected_transactions=store.write_transaction_count()
                )

            assert store.execute_read("SELECT id, label FROM canary") == [
                {"id": 1, "label": "live"}
            ]
            assert store.quick_check(limit=1) == "ok"
            assert store.rebuilt_database_status()["backupExists"] is False


def test_install_rebuilt_database_refuses_an_unreadable_staging_copy() -> None:
    with workspace_tmpdir("store-staging-rebuild-unreadable") as data_dir:
        with BaluffoStore(data_dir) as store:
            store.write(
                lambda conn: conn.execute(
                    "CREATE TABLE canary (id INTEGER PRIMARY KEY, label TEXT NOT NULL)"
                )
            )
            store.write(
                lambda conn: conn.execute("INSERT INTO canary(id, label) VALUES (1, 'live')")
            )
            staging = data_dir / "unreadable-rebuild.db"
            staging.write_bytes(b"not a sqlite database")

            with pytest.raises(BaluffoStoreError, match="SQLite database is unreadable"):
                store.install_rebuilt_database(
                    staging, expected_transactions=store.write_transaction_count()
                )

            assert store.execute_read("SELECT id, label FROM canary") == [
                {"id": 1, "label": "live"}
            ]
            assert store.quick_check(limit=1) == "ok"
            assert store.rebuilt_database_status()["backupExists"] is False


def test_restore_rebuilt_database_rollback_rejects_an_unreadable_backup() -> None:
    """The rollback API shares the guard's typed unreadable-backup error."""
    with workspace_tmpdir("store-staging-rollback-unreadable") as data_dir:
        with BaluffoStore(data_dir) as store:
            store.write(
                lambda conn: conn.execute(
                    "CREATE TABLE canary (id INTEGER PRIMARY KEY, label TEXT NOT NULL)"
                )
            )
            store.write(
                lambda conn: conn.execute("INSERT INTO canary(id, label) VALUES (1, 'live')")
            )
            backup = data_dir / "unreadable-backup.db"
            backup.write_bytes(b"not a sqlite database")

            with pytest.raises(BaluffoStoreError, match="SQLite database is unreadable"):
                store.restore_rebuilt_database(backup_path=backup)

            assert store.execute_read("SELECT id, label FROM canary") == [
                {"id": 1, "label": "live"}
            ]
            assert store.quick_check(limit=1) == "ok"


def test_compact_database_cleans_staging_when_the_copy_raises_database_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with workspace_tmpdir("store-staging-copy-error") as data_dir:
        with BaluffoStore(data_dir) as store:
            store.write(lambda conn: conn.execute("CREATE TABLE marker(value TEXT)"))
            store.write(lambda conn: conn.execute("INSERT INTO marker(value) VALUES ('kept')"))
            staged: list[Path] = []

            def broken_copy(self: BaluffoStore, staging: Path) -> None:
                staged.append(staging)
                staging.write_bytes(b"partial")
                raise sqlite3.DatabaseError("raw vacuum failure")

            monkeypatch.setattr(BaluffoStore, "_vacuum_into_copy", broken_copy)

            with pytest.raises(sqlite3.DatabaseError, match="raw vacuum failure"):
                store._compact_database_locked(reason="test")

            assert len(staged) == 1
            assert not staged[0].exists()
            assert store.execute_read("SELECT value FROM marker") == [{"value": "kept"}]


def test_compact_database_refuses_a_corrupt_staging_copy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with workspace_tmpdir("store-staging-compact") as data_dir:
        with BaluffoStore(data_dir) as store:
            store.write(lambda conn: conn.execute("CREATE TABLE marker(value TEXT)"))
            store.write(lambda conn: conn.execute("INSERT INTO marker(value) VALUES ('kept')"))
            corrupt = _write_corrupt_copy(store, data_dir / "corrupt-compact.db")
            staged: list[Path] = []

            def corrupt_copy(self: BaluffoStore, staging: Path) -> None:
                staged.append(staging)
                staging.write_bytes(corrupt.read_bytes())

            monkeypatch.setattr(BaluffoStore, "_vacuum_into_copy", corrupt_copy)

            status = store._compact_database_locked(reason="test")

            assert status["status"] == "failed"
            assert _QUICK_CHECK_FAILED in status["error"] or _UNREADABLE_DATABASE in status["error"]
            assert len(staged) == 1
            assert not staged[0].exists()
            assert store.execute_read("SELECT value FROM marker") == [{"value": "kept"}]
            assert store.quick_check(limit=1) == "ok"


def test_compact_database_treats_an_unreadable_staging_copy_as_a_failed_rewrite(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with workspace_tmpdir("store-staging-unreadable") as data_dir:
        with BaluffoStore(data_dir) as store:
            store.write(lambda conn: conn.execute("CREATE TABLE marker(value TEXT)"))
            store.write(lambda conn: conn.execute("INSERT INTO marker(value) VALUES ('kept')"))

            staged: list[Path] = []

            def unreadable_copy(self: BaluffoStore, staging: Path) -> None:
                staged.append(staging)
                staging.write_bytes(b"not a sqlite database")

            monkeypatch.setattr(BaluffoStore, "_vacuum_into_copy", unreadable_copy)

            status = store._compact_database_locked(reason="test")

            assert status["status"] == "failed"
            assert len(staged) == 1
            assert not staged[0].exists()
            assert store.execute_read("SELECT value FROM marker") == [{"value": "kept"}]
            assert store.quick_check(limit=1) == "ok"
