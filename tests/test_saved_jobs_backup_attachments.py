"""Saved Jobs attachments are included in automatic backups and exports by default."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

from src.bridge.runtime_backup import create_runtime_backup
from src.local_data_store import LocalDataStore
from src.local_data_store_shared import LocalDataPaths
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


def test_runtime_backup_includes_saved_jobs_attachments_by_default(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    _create_live_db(data_dir)
    users_dir = data_dir / "local-user-data" / "users" / "u1"
    files_dir = users_dir / "attachment-files"
    files_dir.mkdir(parents=True, exist_ok=True)
    (users_dir / "saved-jobs.json").write_text(
        '[{"jobKey":"job_1","title":"Art"}]', encoding="utf-8"
    )
    (users_dir / "attachments.json").write_text(
        json.dumps(
            [
                {
                    "id": "att_1",
                    "jobKey": "job_1",
                    "name": "cv.pdf",
                    "type": "application/pdf",
                    "size": 9,
                    "path": "att_1-cv.pdf",
                }
            ]
        ),
        encoding="utf-8",
    )
    (files_dir / "att_1-cv.pdf").write_bytes(b"%PDF-1.4")
    legacy_files = data_dir / "local-user-data" / "attachment-files"
    legacy_files.mkdir(parents=True, exist_ok=True)
    (legacy_files / "legacy.pdf").write_bytes(b"legacy")
    (data_dir / "local-user-data" / "attachments.json").write_text("[]", encoding="utf-8")

    created = create_runtime_backup(
        data_dir,
        trigger="startup",
        app_version="2.0.0",
        build_commit="attachments123",
    )
    backup_dir = Path(created["path"])
    manifest = json.loads((backup_dir / "manifest.json").read_text(encoding="utf-8"))
    paths = {entry["path"] for entry in manifest["files"]}
    assert "local-user-data/users/u1/saved-jobs.json" in paths
    assert "local-user-data/users/u1/attachments.json" in paths
    assert "local-user-data/users/u1/attachment-files/att_1-cv.pdf" in paths
    assert "local-user-data/attachment-files/legacy.pdf" in paths
    assert "local-user-data/attachments.json" in paths
    assert (backup_dir / "local-user-data" / "attachment-files" / "legacy.pdf").read_bytes() == (
        b"legacy"
    )
    attachment_entry = next(
        entry
        for entry in manifest["files"]
        if entry["path"] == "local-user-data/users/u1/attachment-files/att_1-cv.pdf"
    )
    assert attachment_entry["bytes"] == 8


def test_saved_jobs_export_includes_attachment_files_by_default(tmp_path: Path) -> None:
    paths = LocalDataPaths.from_data_dir(tmp_path / "data")
    store = LocalDataStore(paths)
    uid = str(store.sign_in("Backup User")["uid"])
    job_key = store.save_job_for_user(
        uid,
        {"title": "Technical Artist", "company": "Studio One", "jobLink": "https://example.com/1"},
    )
    store.add_attachment_for_job(
        uid,
        job_key,
        {"name": "portfolio.txt", "type": "text/plain", "size": 4},
        "data:text/plain;base64,UE9SVA==",
    )

    backup = store.export_profile_data(uid)
    assert backup["includesFiles"] is True
    assert backup["counts"]["attachments"] == 1
    attachment = backup["attachments"][0]
    assert attachment["blobDataUrl"].startswith("data:text/plain;base64,")
    stored_files = list(paths.attachment_dir(uid).iterdir())
    assert len(stored_files) == 1
    assert stored_files[0].read_bytes() == b"PORT"
