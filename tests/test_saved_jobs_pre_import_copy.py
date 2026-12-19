from __future__ import annotations

import base64
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

from src.local_data_store import LocalDataPaths, LocalDataStore
from src.local_data_store_backup import (
    PRE_IMPORT_COPIES_DIRNAME,
    PRE_IMPORT_KEEP_COUNT,
    create_pre_import_copy,
)


def _store(tmp_path: Path) -> LocalDataStore:
    return LocalDataStore(LocalDataPaths.from_data_dir(tmp_path / "data"))


def _copies_root(tmp_path: Path) -> Path:
    return tmp_path / "data" / PRE_IMPORT_COPIES_DIRNAME


def _seed_profile(store: LocalDataStore) -> tuple[str, str, str]:
    profile = store.sign_in("Pre Import User")
    uid = str(profile["uid"])
    job_key = store.save_job_for_user(
        uid,
        {
            "title": "Old Backup Title",
            "company": "Backup Co",
            "location": "Lisbon",
            "jobLink": "https://example.test/job/old",
        },
        {},
    )
    store.update_job_notes(uid, job_key, "old backup notes", {})
    attachment_id = store.add_attachment_for_job(
        uid,
        job_key,
        {"name": "cv.txt", "mimeType": "text/plain"},
        "data:text/plain;base64," + base64.b64encode(b"old attachment").decode("ascii"),
    )
    return uid, job_key, attachment_id


def test_import_creates_pre_import_copy_with_saved_jobs_and_attachments(tmp_path: Path) -> None:
    store = _store(tmp_path)
    uid, job_key, _attachment_id = _seed_profile(store)
    backup = store.export_profile_data(uid)

    store.update_job_notes(uid, job_key, "newer notes before import", {})
    store.add_attachment_for_job(
        uid,
        job_key,
        {"name": "newer.txt", "mimeType": "text/plain"},
        "data:text/plain;base64," + base64.b64encode(b"newer attachment").decode("ascii"),
    )

    result = store.import_profile_data(uid, backup)
    pre_import = result["preImportCopy"]
    backup_id = str(pre_import["backupId"])
    assert backup_id.startswith("pre-import-")
    assert pre_import["counts"]["savedJobs"] == 1
    assert pre_import["counts"]["attachments"] == 2
    assert pre_import["counts"]["attachmentFiles"] == 2

    copy_dir = _copies_root(tmp_path) / backup_id
    manifest = json.loads((copy_dir / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["uid"] == uid
    assert manifest["counts"] == {"savedJobs": 1, "attachments": 2, "attachmentFiles": 2}
    assert "saved-jobs.json" in manifest["files"]
    assert "attachments.json" in manifest["files"]
    saved_copy = json.loads((copy_dir / "saved-jobs.json").read_text(encoding="utf-8"))
    assert "newer notes before import" in json.dumps(saved_copy)
    attachments_copy = json.loads((copy_dir / "attachments.json").read_text(encoding="utf-8"))
    assert len(attachments_copy) == 2
    copied_files = list((copy_dir / "attachment-files").rglob("*"))
    copied_bytes = b"".join(path.read_bytes() for path in copied_files if path.is_file())
    assert b"old attachment" in copied_bytes
    assert b"newer attachment" in copied_bytes

    listed = store.list_pre_import_copies(uid)
    assert [row["backupId"] for row in listed] == [backup_id]


def test_preview_import_profile_data_is_read_only_and_matches_store(tmp_path: Path) -> None:
    store = _store(tmp_path)
    uid, _job_key, _attachment_id = _seed_profile(store)

    preview = store.preview_import_profile_data(
        uid, {"savedJobs": [{"jobKey": "a"}, {"jobKey": "b"}], "attachments": []}
    )

    assert preview["current"] == {"savedJobs": 1, "attachments": 1, "attachmentFiles": 1}
    assert preview["incoming"] == {"savedJobs": 2, "attachments": 0, "attachmentFiles": 0}
    assert preview["preImportCopyWillBeCreated"] is True
    assert preview["keepCopies"] == PRE_IMPORT_KEEP_COUNT
    assert "Pre Import User" in preview["message"]
    assert store.list_pre_import_copies(uid) == []


def test_pre_import_copies_keep_only_last_five(tmp_path: Path) -> None:
    store = _store(tmp_path)
    uid, _job_key, _attachment_id = _seed_profile(store)
    start = datetime(2026, 12, 19, 10, 0, tzinfo=UTC)

    created_ids = [
        create_pre_import_copy(store.paths, uid, now=start + timedelta(minutes=index))["backupId"]
        for index in range(PRE_IMPORT_KEEP_COUNT + 2)
    ]

    listed = store.list_pre_import_copies(uid)
    assert len(listed) == PRE_IMPORT_KEEP_COUNT
    expected_ids = list(reversed(created_ids[-PRE_IMPORT_KEEP_COUNT:]))
    assert [row["backupId"] for row in listed] == expected_ids
    root = _copies_root(tmp_path)
    assert {path.name for path in root.iterdir()} == set(expected_ids)


def test_pre_import_prune_keeps_copies_per_profile(tmp_path: Path) -> None:
    store = _store(tmp_path)
    uid, _job_key, _attachment_id = _seed_profile(store)
    start = datetime(2026, 12, 19, 11, 0, tzinfo=UTC)

    for index in range(PRE_IMPORT_KEEP_COUNT + 1):
        create_pre_import_copy(store.paths, uid, now=start + timedelta(minutes=index))
    other_ids = [
        create_pre_import_copy(store.paths, "other-profile", now=start + timedelta(minutes=index))[
            "backupId"
        ]
        for index in range(2)
    ]

    assert len(store.list_pre_import_copies(uid)) == PRE_IMPORT_KEEP_COUNT
    assert [row["backupId"] for row in store.list_pre_import_copies("other-profile")] == list(
        reversed(other_ids)
    )
    assert len(list(_copies_root(tmp_path).iterdir())) == PRE_IMPORT_KEEP_COUNT + 2
