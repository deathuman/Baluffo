"""Consistent SQLite copies through the SQLite online backup API.

A raw file copy of a live WAL database can miss committed pages that are still
in ``-wal`` or catch an active writer mid-page. ``sqlite3.Connection.backup``
reads one consistent snapshot and writes a standalone database file; the
caller then verifies the copy with ``PRAGMA quick_check`` before trusting it.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

DEFAULT_BACKUP_TIMEOUT_S = 60.0


def sqlite_quick_check(path: Path | str) -> str:
    """Return ``"ok"`` for a healthy database, else the quick_check output."""
    target = Path(path)
    if not target.is_file():
        return "missing"
    connection: sqlite3.Connection | None = None
    try:
        connection = sqlite3.connect(str(target), timeout=DEFAULT_BACKUP_TIMEOUT_S)
        rows = connection.execute("PRAGMA quick_check").fetchall()
    except sqlite3.Error as exc:
        return str(exc)
    finally:
        if connection is not None:
            connection.close()
    values = [str(row[0]) for row in rows if row]
    if values == ["ok"]:
        return "ok"
    return "; ".join(values) or "quick_check returned no rows"


def copy_sqlite_database(
    source: Path | str,
    target: Path | str,
    *,
    timeout_s: float = DEFAULT_BACKUP_TIMEOUT_S,
    checkpoint: bool = False,
) -> str:
    """Copy ``source`` into ``target`` with SQLite's backup API.

    Returns the ``quick_check`` result of the copy. Raises ``RuntimeError`` when
    the copy is not healthy. A missing source produces a new empty valid
    database at ``target`` so callers always get a quick-checkable artifact.
    """
    source_path = Path(source)
    target_path = Path(target)
    target_path.parent.mkdir(parents=True, exist_ok=True)
    source_connection: sqlite3.Connection | None = None
    target_connection: sqlite3.Connection | None = None
    try:
        if source_path.is_file():
            source_connection = sqlite3.connect(str(source_path), timeout=float(timeout_s))
        target_connection = sqlite3.connect(str(target_path), timeout=float(timeout_s))
        target_connection.execute(f"PRAGMA busy_timeout = {int(float(timeout_s) * 1000)}")
        if source_connection is not None:
            source_connection.backup(target_connection)
        target_connection.commit()
        if checkpoint:
            try:
                target_connection.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()
            except sqlite3.Error:
                pass
    except sqlite3.Error as exc:
        raise RuntimeError(f"SQLite backup failed: {exc}") from exc
    finally:
        if source_connection is not None:
            source_connection.close()
        if target_connection is not None:
            target_connection.close()
    check = sqlite_quick_check(target_path)
    if check != "ok":
        raise RuntimeError(f"SQLite quick_check failed for {target_path.name}: {check}")
    return check
