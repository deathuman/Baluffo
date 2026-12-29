"""SQLite fixture helpers shared by store and backup tests."""

from __future__ import annotations

import sqlite3
from pathlib import Path

from src.storage.baluffo_store import DEFAULT_DB_NAME

__all__ = ["copy_database", "create_live_db"]


def create_live_db(data_dir: Path) -> None:
    """Create a minimal live store database with one registry row."""
    data_dir.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(str(data_dir / DEFAULT_DB_NAME))
    try:
        connection.execute("CREATE TABLE registry_rows (id TEXT PRIMARY KEY, name TEXT)")
        connection.execute("INSERT INTO registry_rows VALUES ('r1', 'Studio One')")
        connection.commit()
    finally:
        connection.close()


def copy_database(source_dir: Path, target_dir: Path) -> None:
    """Copy the store database with SQLite's backup API."""
    target_dir.mkdir(parents=True, exist_ok=True)
    source_connection = sqlite3.connect(
        f"{(source_dir / DEFAULT_DB_NAME).as_uri()}?mode=ro", uri=True
    )
    target_connection = sqlite3.connect(target_dir / DEFAULT_DB_NAME)
    try:
        source_connection.backup(target_connection)
    finally:
        target_connection.close()
        source_connection.close()
