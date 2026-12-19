"""Fresh-install restore from an uploaded runtime backup archive."""

from __future__ import annotations

import base64
import hashlib
import io
import json
import zipfile
from pathlib import Path
from typing import Any, cast

import pytest

import src.bridge.runtime_restore as runtime_restore_mod
from src.bridge.routes.post_routes_admin import handle_post
from src.bridge.runtime_backup import RuntimeBackupError, create_runtime_backup
from src.bridge.runtime_restore import (
    _local_data_row_counts,
    restore_runtime_backup_archive,
)
from src.storage.baluffo_store import DEFAULT_DB_NAME
from tests.test_runtime_backup_restore import (
    _db_rows,
    _HeaderHandler,
    _make_backup,
    _mutate_live_state,
    _RestoreRouteApi,
)


def _post_restore_upload(
    api: _RestoreRouteApi, payload: dict[str, Any], *, headers: dict[str, str] | None = None
) -> dict[str, Any]:
    handler = _HeaderHandler(headers)
    handled = handle_post(
        handler,
        api=cast(Any, api),
        path="/ops/backups/restore-upload",
        payload=payload,
    )
    assert handled is True
    return handler.sent[-1]


def _backup_dir(data_dir: Path, backup_id: str) -> Path:
    return data_dir / "backups" / backup_id


def _archive_bytes(backup_dir: Path) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for path in sorted(backup_dir.rglob("*")):
            if path.is_file():
                archive.write(path, path.relative_to(backup_dir).as_posix())
    return buffer.getvalue()


def test_fresh_install_restores_uploaded_backup_file_after_preview_and_confirm(
    tmp_path: Path,
) -> None:
    source_dir, _backup_id = _make_backup(tmp_path, "source")
    users_dir = source_dir / "local-user-data" / "users" / "u1"
    users_dir.mkdir(parents=True, exist_ok=True)
    (users_dir / "saved-jobs.json").write_text('[{"id":"job-1"},{"id":"job-2"}]', encoding="utf-8")
    (users_dir / "attachments.json").write_text('[{"id":"att-1"}]', encoding="utf-8")
    attachments_dir = source_dir / "local-user-data" / "attachment-files" / "u1"
    attachments_dir.mkdir(parents=True, exist_ok=True)
    (attachments_dir / "cv.pdf").write_bytes(b"%PDF-1.4 fresh")
    created = create_runtime_backup(
        source_dir,
        trigger="startup",
        app_version="2.0.0",
        build_commit="fresh123",
    )
    archive_bytes = _archive_bytes(Path(created["path"]))

    fresh_dir = tmp_path / "fresh-install"
    preview = restore_runtime_backup_archive(fresh_dir, archive_bytes)
    assert preview["ok"] is True
    assert preview["requiresConfirmation"] is True
    summary = preview["summary"]
    assert summary["appVersion"] == "2.0.0"
    assert summary["date"] == created["createdAt"][:10]
    assert summary["fileCount"] >= 5
    assert summary["quickCheck"] == "ok"
    assert summary["rowCounts"]["database"]["registry_rows"] == 1
    assert summary["rowCounts"]["savedJobs"] == 2
    assert summary["rowCounts"]["attachments"] == 1
    assert not (fresh_dir / DEFAULT_DB_NAME).exists()
    assert not list(fresh_dir.glob(".runtime-upload-*"))

    restored = restore_runtime_backup_archive(fresh_dir, archive_bytes, confirm=True)
    assert restored["ok"] is True
    assert restored["sqliteQuickCheck"] == "ok"
    assert restored["fileCount"] >= 5
    assert _db_rows(fresh_dir) == [("r1", "Studio One")]
    assert (fresh_dir / "source-registry-active.json").read_text(encoding="utf-8") == (
        '[{"id":"r1","name":"Studio One"}]'
    )
    assert (fresh_dir / "local-user-data" / "users" / "u1" / "saved-jobs.json").exists()
    assert (fresh_dir / "local-user-data" / "users" / "u1" / "attachments.json").exists()
    restored_attachment = fresh_dir / "local-user-data" / "attachment-files" / "u1" / "cv.pdf"
    assert restored_attachment.read_bytes() == b"%PDF-1.4 fresh"
    assert not list(fresh_dir.glob(".runtime-upload-*"))
    assert not list(fresh_dir.glob(".runtime-restore-*"))


def test_uploaded_restore_refuses_bad_archive_and_keeps_live_data(tmp_path: Path) -> None:
    data_dir, backup_id = _make_backup(tmp_path)
    _mutate_live_state(data_dir)
    live_registry = (data_dir / "source-registry-active.json").read_text(encoding="utf-8")

    with pytest.raises(RuntimeBackupError) as invalid:
        restore_runtime_backup_archive(data_dir, b"not a zip file", confirm=True)
    assert invalid.value.code == "backup_invalid"
    assert _db_rows(data_dir) == [("r1", "Live Mutated")]

    no_manifest = io.BytesIO()
    with zipfile.ZipFile(no_manifest, "w") as archive:
        archive.writestr("readme.txt", "bad file")
    with pytest.raises(RuntimeBackupError) as missing_manifest:
        restore_runtime_backup_archive(data_dir, no_manifest.getvalue())
    assert missing_manifest.value.code == "backup_invalid"

    backup_dir = _backup_dir(data_dir, backup_id)
    (backup_dir / DEFAULT_DB_NAME).write_bytes(b"not a sqlite database")
    manifest_path = backup_dir / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    for entry in manifest["files"]:
        if entry["path"] == DEFAULT_DB_NAME:
            entry["sha256"] = hashlib.sha256(b"not a sqlite database").hexdigest()
            entry["bytes"] = len(b"not a sqlite database")
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    corrupt_archive = _archive_bytes(backup_dir)
    with pytest.raises(RuntimeBackupError) as bad_db:
        restore_runtime_backup_archive(data_dir, corrupt_archive, confirm=True)
    assert bad_db.value.code == "backup_quick_check_failed"
    assert _db_rows(data_dir) == [("r1", "Live Mutated")]
    assert (data_dir / "source-registry-active.json").read_text(encoding="utf-8") == live_registry
    assert (data_dir / "local-user-data" / "u1" / "extra.json").exists()
    assert not list(data_dir.glob(".runtime-upload-*"))


def test_uploaded_restore_refuses_while_pipeline_is_active(tmp_path: Path) -> None:
    source_dir, backup_id = _make_backup(tmp_path, "source")
    archive_bytes = _archive_bytes(_backup_dir(source_dir, backup_id))
    fresh_dir = tmp_path / "fresh-busy"
    fresh_dir.mkdir()
    (fresh_dir / "runtime").mkdir()
    (fresh_dir / "runtime" / "pipeline-status.json").write_text(
        '{"active":true,"runId":"pipeline-active"}', encoding="utf-8"
    )
    with pytest.raises(RuntimeBackupError) as busy:
        restore_runtime_backup_archive(fresh_dir, archive_bytes, confirm=True)
    assert busy.value.code == "backup_busy"
    assert "pipeline" in str(busy.value).lower()
    assert busy.value.details["busy"]
    assert not (fresh_dir / DEFAULT_DB_NAME).exists()
    assert not list(fresh_dir.glob(".runtime-upload-*"))


def test_upload_restore_rolls_back_when_a_staged_file_replace_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source_dir, backup_id = _make_backup(tmp_path, "source")
    archive_bytes = _archive_bytes(_backup_dir(source_dir, backup_id))
    data_dir, _live_backup_id = _make_backup(tmp_path, "live-rollback")
    _mutate_live_state(data_dir)
    live_registry = (data_dir / "source-registry-active.json").read_text(encoding="utf-8")

    def _fail_replace(staged: Path, target: Path) -> None:
        del staged, target
        raise OSError("simulated disk failure")

    monkeypatch.setattr(runtime_restore_mod, "_staging_replace", _fail_replace)
    with pytest.raises(OSError):
        restore_runtime_backup_archive(data_dir, archive_bytes, confirm=True)

    assert _db_rows(data_dir) == [("r1", "Live Mutated")]
    assert (data_dir / "source-registry-active.json").read_text(encoding="utf-8") == live_registry
    assert (data_dir / "local-user-data" / "u1" / "extra.json").exists()
    assert not list(data_dir.glob(".runtime-restore-rollback-*"))
    assert not list(data_dir.glob(".runtime-upload-*"))


def test_local_data_row_counts_include_legacy_root_files(tmp_path: Path) -> None:
    backup_dir = tmp_path / "backup"
    user_dir = backup_dir / "local-user-data" / "users" / "u1"
    user_dir.mkdir(parents=True)
    (user_dir / "saved-jobs.json").write_text(json.dumps([{"jobKey": "a"}]), encoding="utf-8")
    (user_dir / "attachments.json").write_text(json.dumps([{"id": "att-1"}]), encoding="utf-8")
    local_root = backup_dir / "local-user-data"
    (local_root / "saved-jobs.json").write_text(
        json.dumps([{"jobKey": "b"}, {"jobKey": "c"}]), encoding="utf-8"
    )
    (local_root / "attachments.json").write_text(
        json.dumps([{"id": "att-2"}, {"id": "att-3"}]), encoding="utf-8"
    )

    assert _local_data_row_counts(backup_dir) == {"savedJobs": 3, "attachments": 3}


def test_upload_restore_route_needs_no_token_and_returns_summary(tmp_path: Path) -> None:
    source_dir, backup_id = _make_backup(tmp_path, "source")
    archive_b64 = base64.b64encode(_archive_bytes(_backup_dir(source_dir, backup_id))).decode()
    fresh_dir = tmp_path / "fresh-route"
    api = _RestoreRouteApi(fresh_dir)

    bad = _post_restore_upload(api, {"archiveBase64": "%%%not-base64", "confirm": True})
    assert bad["status"] == 400
    assert bad["payload"]["errorCode"] == "backup_invalid"

    preview = _post_restore_upload(
        api, {"archiveBase64": archive_b64, "fileName": "latest.zip", "confirm": False}
    )
    assert preview["status"] == 200
    assert preview["payload"]["requiresConfirmation"] is True
    assert preview["payload"]["summary"]["appVersion"] == "1.2.3"
    assert not (fresh_dir / DEFAULT_DB_NAME).exists()

    restored = _post_restore_upload(
        api, {"archiveBase64": archive_b64, "fileName": "latest.zip", "confirm": True}
    )
    assert restored["status"] == 200
    assert restored["payload"]["ok"] is True
    assert restored["payload"]["sqliteQuickCheck"] == "ok"
    assert _db_rows(fresh_dir) == [("r1", "Studio One")]
    assert api.logs[-1][1] == "runtime_backup_restored_from_file"
