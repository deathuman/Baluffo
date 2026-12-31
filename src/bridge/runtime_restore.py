"""Verified restore of automatic runtime backups.

Restore is a destructive admin operation: it requires an explicit confirmation,
refuses while any task, pipeline, or storage rebuild/reclaim is active, verifies
every manifest checksum and the SQLite quick_check, then replaces the live files
and restores the SQLite database through the SQLite online backup API.
"""

from __future__ import annotations

import io
import json
import os
import re
import shutil
import sqlite3
import uuid
import zipfile
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from src.bridge import storage_health as storage_health_mod
from src.bridge import storage_rebuild as storage_rebuild_mod
from src.bridge.pipeline_control_files import read_pipeline_status
from src.bridge.runtime_backup import (
    BACKUP_SCHEMA_VERSION,
    DEFAULT_DB_NAME,
    RUNTIME_BACKUP_MANIFEST,
    RuntimeBackupError,
    _backups_root,
    _load_manifest,
    clear_backup_restore_active,
    mark_backup_restore_active,
)
from src.shared.hashing import sha256_file
from src.storage.sqlite_backup import copy_sqlite_database, sqlite_quick_check

_BACKUP_ID_RE = re.compile(r"^runtime-backup-[A-Za-z0-9._-]+$")
_MAX_RESTORE_ENTRIES = 20000
_MAX_RESTORE_UNCOMPRESSED_BYTES = 512 * 1024 * 1024


def _safe_relative_path(root: Path, raw: str) -> Path:
    text = str(raw or "").strip().replace("\\", "/")
    if not text or text.startswith("/") or ":" in text:
        raise RuntimeBackupError("backup_invalid", f"unsafe backup path: {raw!r}")
    parts = [part for part in text.split("/") if part not in {"", "."}]
    if not parts or any(part == ".." for part in parts):
        raise RuntimeBackupError("backup_invalid", f"unsafe backup path: {raw!r}")
    candidate = root.joinpath(*parts).resolve()
    try:
        candidate.relative_to(root.resolve())
    except ValueError as exc:
        raise RuntimeBackupError("backup_invalid", f"unsafe backup path: {raw!r}") from exc
    return candidate


def get_runtime_backup_dir(data_dir: Path | str, backup_id: str) -> Path:
    clean_id = str(backup_id or "").strip()
    if not _BACKUP_ID_RE.fullmatch(clean_id):
        raise RuntimeBackupError("backup_not_found", "backup not found")
    backups_dir = _backups_root(data_dir)
    candidate = (backups_dir / clean_id).resolve()
    if candidate.parent != backups_dir.resolve() or not candidate.is_dir():
        raise RuntimeBackupError("backup_not_found", f"backup not found: {clean_id}")
    if not (candidate / RUNTIME_BACKUP_MANIFEST).is_file():
        raise RuntimeBackupError("backup_not_found", f"backup not found: {clean_id}")
    return candidate


def _iso(moment: datetime) -> str:
    return moment.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _require_manifest_header(manifest: Mapping[str, Any]) -> None:
    for key in ("createdAt", "appVersion", "build"):
        if key not in manifest:
            raise RuntimeBackupError("backup_invalid", f"backup manifest lacks {key}")
    build = manifest.get("build")
    if not isinstance(build, Mapping) or "commit" not in build:
        raise RuntimeBackupError("backup_invalid", "backup manifest lacks build.commit")


def _verify_file_hash(entry: Mapping[str, Any], path: Path, rel: str) -> None:
    expected_hash = str(entry.get("sha256") or "").strip().lower()
    actual_hash = sha256_file(path)
    if not expected_hash or actual_hash != expected_hash:
        raise RuntimeBackupError("backup_checksum_mismatch", f"checksum mismatch for {rel}")
    expected_bytes = entry.get("bytes")
    if expected_bytes is not None and int(expected_bytes) != int(path.stat().st_size):
        raise RuntimeBackupError("backup_invalid", f"size mismatch for {rel}")


def _verify_file_entry(backup_dir: Path, entry: Any, seen_paths: set[str]) -> str:
    if not isinstance(entry, Mapping):
        raise RuntimeBackupError("backup_invalid", "backup file entry is malformed")
    rel = str(entry.get("path") or "")
    if rel in seen_paths:
        raise RuntimeBackupError("backup_invalid", f"duplicate backup path: {rel}")
    seen_paths.add(rel)
    path = _safe_relative_path(backup_dir, rel)
    if not path.is_file():
        raise RuntimeBackupError("backup_invalid", f"backup file missing: {rel}")
    _verify_file_hash(entry, path, rel)
    return rel


def _verified_manifest_files(
    backup_dir: Path, manifest: Mapping[str, Any]
) -> tuple[list[str], set[str]]:
    files = manifest.get("files")
    if not isinstance(files, list) or not files:
        raise RuntimeBackupError("backup_invalid", "backup manifest has no files")
    verified: list[str] = []
    seen_paths: set[str] = set()
    for entry in files:
        verified.append(_verify_file_entry(backup_dir, entry, seen_paths))
    return verified, seen_paths


def _sqlite_path_for(manifest: Mapping[str, Any]) -> str:
    sqlite_info = manifest.get("sqlite")
    if isinstance(sqlite_info, Mapping):
        return str(sqlite_info.get("path") or DEFAULT_DB_NAME)
    return DEFAULT_DB_NAME


def _verify_backup_directory(backup_dir: Path) -> dict[str, Any]:
    manifest = _load_manifest(backup_dir)
    _require_manifest_header(manifest)
    if manifest.get("schemaVersion") != BACKUP_SCHEMA_VERSION:
        raise RuntimeBackupError("backup_invalid", "backup manifest schemaVersion is unsupported")
    verified, seen_paths = _verified_manifest_files(backup_dir, manifest)
    db_rel = _sqlite_path_for(manifest)
    if db_rel not in seen_paths:
        raise RuntimeBackupError("backup_invalid", "backup manifest lacks the SQLite database")
    db_path = _safe_relative_path(backup_dir, db_rel)
    quick_check = sqlite_quick_check(db_path)
    if quick_check != "ok":
        raise RuntimeBackupError(
            "backup_quick_check_failed",
            f"backup SQLite quick_check failed: {quick_check}",
        )
    return {
        "backupDir": backup_dir,
        "manifest": manifest,
        "files": verified,
        "quickCheck": quick_check,
    }


def verify_runtime_backup(data_dir: Path | str, backup_id: str) -> dict[str, Any]:
    """Validate manifest structure, every SHA-256, and the SQLite quick_check."""
    return _verify_backup_directory(get_runtime_backup_dir(data_dir, backup_id))


def _read_lifecycle_active_rows(data_dir: Path) -> list[dict[str, Any]]:
    lifecycle_path = data_dir / "admin-task-lifecycle.json"
    try:
        payload = json.loads(lifecycle_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return []
    rows = payload.get("rows") if isinstance(payload, dict) else None
    if not isinstance(rows, list):
        return []
    active: list[dict[str, Any]] = []
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        status = str(row.get("status") or "").strip().lower()
        if status not in {"queued", "running"}:
            continue
        active.append(
            {
                "kind": "task",
                "taskType": str(row.get("taskType") or row.get("type") or ""),
                "runId": str(row.get("runId") or row.get("id") or ""),
                "status": status,
            }
        )
    return active


def _read_sqlite_active_rows(data_dir: Path) -> list[dict[str, Any]]:
    db_path = data_dir / DEFAULT_DB_NAME
    if not db_path.is_file():
        return []
    connection: sqlite3.Connection | None = None
    try:
        connection = sqlite3.connect(str(db_path), timeout=2.0)
        rows = connection.execute(
            "SELECT task_type, run_id, status FROM task_runs "
            "WHERE lower(status) IN ('queued', 'running')"
        ).fetchall()
    except sqlite3.Error:
        return []
    finally:
        if connection is not None:
            connection.close()
    return [
        {
            "kind": "task",
            "taskType": str(row[0] or ""),
            "runId": str(row[1] or ""),
            "status": str(row[2] or ""),
        }
        for row in rows
    ]


def _normalize_busy_reasons(raw: Any) -> list[dict[str, str]]:
    reasons: list[dict[str, str]] = []
    if isinstance(raw, Mapping):
        raw = [raw]
    if isinstance(raw, (str, bool, int)) or raw is None:
        raw = [raw] if raw else []
    if not isinstance(raw, Sequence):
        return reasons
    for item in raw:
        if isinstance(item, Mapping):
            reasons.append(
                {
                    "kind": str(item.get("kind") or item.get("type") or "task"),
                    "taskType": str(item.get("taskType") or ""),
                    "runId": str(item.get("runId") or item.get("id") or ""),
                    "status": str(item.get("status") or ""),
                    "reason": str(item.get("reason") or ""),
                }
            )
        elif item:
            reasons.append({"kind": "task", "reason": str(item)})
    return reasons


def _pipeline_busy_entries(root: Path) -> list[dict[str, str]]:
    try:
        pipeline = read_pipeline_status(root)
    except (OSError, TypeError, ValueError):
        return []
    if isinstance(pipeline, Mapping) and bool(pipeline.get("active")):
        return [
            {
                "kind": "pipeline",
                "taskType": "pipeline",
                "runId": str(pipeline.get("runId") or ""),
                "status": str(pipeline.get("stage") or "running"),
            }
        ]
    return []


def _rebuild_busy_entries(root: Path) -> list[dict[str, str]]:
    try:
        payload = storage_rebuild_mod.get_storage_rebuild_payload(root)
    except (OSError, RuntimeError, TypeError, ValueError):
        return []
    rebuild = payload.get("storageRebuild") if isinstance(payload, dict) else None
    if not storage_rebuild_mod.copy_status_running(rebuild):
        return []
    record = rebuild if isinstance(rebuild, Mapping) else {}
    return [
        {
            "kind": "rebuild",
            "taskType": "storage_rebuild",
            "runId": str(record.get("runId") or ""),
            "status": str(record.get("status") or "running"),
        }
    ]


def _reclaim_busy_entries() -> list[dict[str, str]]:
    try:
        hold = storage_health_mod.storage_reclaim_hold_status()
    except (OSError, RuntimeError, TypeError, ValueError):
        return []
    if isinstance(hold, Mapping) and bool(hold.get("active")):
        return [
            {
                "kind": "rebuild",
                "taskType": "storage_reclaim",
                "runId": str(hold.get("runId") or ""),
                "status": str(hold.get("reason") or "running"),
            }
        ]
    return []


def _extra_busy_entries(extra_busy: Callable[[], Any] | None) -> list[dict[str, str]]:
    if extra_busy is None:
        return []
    try:
        return _normalize_busy_reasons(extra_busy())
    except (OSError, RuntimeError, TypeError, ValueError):
        return []


def _normalize_active_entry(entry: dict[str, Any]) -> dict[str, Any]:
    if str(entry.get("taskType") or "").lower() == "pipeline":
        return {**entry, "kind": "pipeline"}
    return entry


def _add_busy(
    reasons: list[dict[str, Any]],
    seen: set[tuple[str, str, str]],
    entry: dict[str, Any],
) -> None:
    key = (
        str(entry.get("kind") or ""),
        str(entry.get("taskType") or ""),
        str(entry.get("runId") or ""),
    )
    if key in seen:
        return
    seen.add(key)
    reasons.append(entry)


def active_runtime_work(
    data_dir: Path | str,
    *,
    extra_busy: Callable[[], Any] | None = None,
) -> list[dict[str, Any]]:
    """Return active task, pipeline, rebuild, or reclaim reasons from disk/runtime."""
    root = Path(data_dir).expanduser().resolve()
    entries = [
        *_read_lifecycle_active_rows(root),
        *_read_sqlite_active_rows(root),
        *_pipeline_busy_entries(root),
        *_rebuild_busy_entries(root),
        *_reclaim_busy_entries(),
        *_extra_busy_entries(extra_busy),
    ]
    reasons: list[dict[str, Any]] = []
    seen: set[tuple[str, str, str]] = set()
    for entry in entries:
        _add_busy(reasons, seen, _normalize_active_entry(entry))
    return reasons


def _staging_replace(staged: Path, target: Path) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    os.replace(staged, target)


def _validate_archive_entries(archive: zipfile.ZipFile) -> list[zipfile.ZipInfo]:
    infos = archive.infolist()
    if not infos:
        raise RuntimeBackupError("backup_invalid", "backup archive is empty")
    entry_count = 0
    uncompressed_bytes = 0
    for info in infos:
        if info.is_dir() or info.filename.endswith("/"):
            continue
        entry_count += 1
        uncompressed_bytes += max(0, int(info.file_size or 0))
        if (
            entry_count > _MAX_RESTORE_ENTRIES
            or uncompressed_bytes > _MAX_RESTORE_UNCOMPRESSED_BYTES
        ):
            raise RuntimeBackupError("backup_invalid", "backup archive is too large")
    return infos


def _extract_archive_to_dir(archive_bytes: bytes, staging_root: Path) -> None:
    try:
        archive = zipfile.ZipFile(io.BytesIO(archive_bytes))
    except (zipfile.BadZipFile, OSError) as exc:
        raise RuntimeBackupError(
            "backup_invalid", "backup file is not a valid zip archive"
        ) from exc
    with archive:
        for info in _validate_archive_entries(archive):
            if info.is_dir() or info.filename.endswith("/"):
                continue
            mode = info.external_attr >> 16
            if (mode & 0o170000) == 0o120000:
                raise RuntimeBackupError("backup_invalid", "backup archive contains a symlink")
            target = _safe_relative_path(staging_root, info.filename)
            target.parent.mkdir(parents=True, exist_ok=True)
            with archive.open(info) as source, target.open("wb") as destination:
                shutil.copyfileobj(source, destination, length=1024 * 1024)


def _sqlite_row_counts(db_path: Path) -> dict[str, int]:
    connection: sqlite3.Connection | None = None
    try:
        connection = sqlite3.connect(str(db_path), timeout=5.0)
        tables = [
            str(row[0])
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' "
                "AND name NOT LIKE 'sqlite_%' ORDER BY name"
            ).fetchall()
        ]
        counts: dict[str, int] = {}
        for table in tables:
            quoted = table.replace('"', '""')
            counts[table] = int(
                connection.execute(f'SELECT COUNT(*) FROM "{quoted}"').fetchone()[0]
            )
        return counts
    except sqlite3.Error as exc:
        raise RuntimeBackupError("backup_invalid", f"cannot read backup database: {exc}") from exc
    finally:
        if connection is not None:
            connection.close()


def _json_row_count(path: Path) -> int:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return 0
    return len(payload) if isinstance(payload, list) else 0


def _local_data_row_counts(backup_dir: Path) -> dict[str, int]:
    local_root = backup_dir / "local-user-data"
    saved_jobs = 0
    attachments = 0
    for path in local_root.glob("users/*/*.json"):
        if path.name == "saved-jobs.json":
            saved_jobs += _json_row_count(path)
        elif path.name == "attachments.json":
            attachments += _json_row_count(path)
    saved_jobs += _json_row_count(local_root / "saved-jobs.json")
    attachments += _json_row_count(local_root / "attachments.json")
    return {"savedJobs": saved_jobs, "attachments": attachments}


def _archive_summary(backup_dir: Path, verified: Mapping[str, Any]) -> dict[str, Any]:
    manifest = verified["manifest"]
    db_rel = _sqlite_path_for(manifest)
    db_path = _safe_relative_path(backup_dir, db_rel)
    database_rows = _sqlite_row_counts(db_path)
    local_rows = _local_data_row_counts(backup_dir)
    files = list(verified["files"])
    created_at = str(manifest.get("createdAt") or "")
    total_bytes = sum(
        int((backup_dir / rel).stat().st_size) for rel in files if (backup_dir / rel).is_file()
    )
    return {
        "appVersion": str(manifest.get("appVersion") or ""),
        "createdAt": created_at,
        "date": created_at[:10],
        "trigger": str(manifest.get("trigger") or ""),
        "fileCount": len(files),
        "files": files,
        "bytes": total_bytes,
        "quickCheck": str(verified.get("quickCheck") or ""),
        "rowCounts": {
            "database": database_rows,
            "totalDatabaseRows": sum(database_rows.values()),
            "savedJobs": local_rows["savedJobs"],
            "attachments": local_rows["attachments"],
        },
    }


def _snapshot_live_file(source: Path, rollback_dir: Path, rel: str) -> bool:
    if not source.is_file():
        return False
    destination = _safe_relative_path(rollback_dir, rel)
    destination.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(source, destination)
    return True


def _restore_rollback_file(
    root: Path,
    rollback_dir: Path,
    rel: str,
    existed: bool,
    db_rel: str,
) -> None:
    target = _safe_relative_path(root, rel)
    if existed:
        snapshot = _safe_relative_path(rollback_dir, rel)
        if snapshot.is_file():
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(snapshot, target)
    else:
        target.unlink(missing_ok=True)
    if rel == db_rel:
        for suffix in ("-wal", "-shm"):
            (target.parent / f"{target.name}{suffix}").unlink(missing_ok=True)


def _install_staged_backup(
    root: Path, staging_root: Path, manifest: Mapping[str, Any]
) -> tuple[list[str], str]:
    files = [entry for entry in manifest.get("files") or [] if isinstance(entry, Mapping)]
    db_rel = _sqlite_path_for(manifest)
    staged_db = _safe_relative_path(staging_root, db_rel)
    live_db = _safe_relative_path(root, db_rel)
    live_db.parent.mkdir(parents=True, exist_ok=True)
    temp_db = root / f".runtime-restore-db-{uuid.uuid4().hex[:10]}.tmp"
    rollback_dir = root / f".runtime-restore-rollback-{uuid.uuid4().hex[:10]}"
    rollback_dir.mkdir(parents=True, exist_ok=True)
    file_rels = sorted(
        str(entry.get("path") or "") for entry in files if entry.get("path") != db_rel
    )
    for rel in file_rels:
        if not _safe_relative_path(staging_root, rel).is_file():
            raise RuntimeBackupError("backup_invalid", f"backup file missing: {rel}")
    restored_paths: list[str] = []
    existed: dict[str, bool] = {}
    try:
        quick_check = copy_sqlite_database(staged_db, temp_db, timeout_s=60.0, checkpoint=True)
        if quick_check != "ok":
            raise RuntimeBackupError(
                "backup_quick_check_failed",
                f"restored SQLite quick_check failed: {quick_check}",
            )
        existed[db_rel] = _snapshot_live_file(live_db, rollback_dir, db_rel)
        for rel in file_rels:
            existed[rel] = _snapshot_live_file(_safe_relative_path(root, rel), rollback_dir, rel)
        try:
            os.replace(temp_db, live_db)
            for suffix in ("-wal", "-shm"):
                (live_db.parent / f"{live_db.name}{suffix}").unlink(missing_ok=True)
            restored_paths.append(db_rel)
            for rel in file_rels:
                target = _safe_relative_path(root, rel)
                target.parent.mkdir(parents=True, exist_ok=True)
                _staging_replace(_safe_relative_path(staging_root, rel), target)
            restored_paths.extend(file_rels)
            _mirror_local_user_data(root, file_rels)
        except Exception:
            for rel in [db_rel, *file_rels]:
                _restore_rollback_file(root, rollback_dir, rel, existed.get(rel, False), db_rel)
            raise
    finally:
        temp_db.unlink(missing_ok=True)
        shutil.rmtree(rollback_dir, ignore_errors=True)
    return sorted(restored_paths), quick_check


def restore_runtime_backup_archive(
    data_dir: Path | str,
    archive_bytes: bytes,
    *,
    confirm: bool = False,
    extra_busy: Callable[[], Any] | None = None,
) -> dict[str, Any]:
    """Validate a backup archive, preview it, then restore it after confirmation."""
    root = Path(data_dir).expanduser().resolve()
    root.mkdir(parents=True, exist_ok=True)
    busy = active_runtime_work(root, extra_busy=extra_busy)
    if busy:
        raise RuntimeBackupError(
            "backup_busy",
            "cannot restore while a pipeline run or task is active",
            details={"busy": busy},
        )
    if not isinstance(archive_bytes, (bytes, bytearray)) or not archive_bytes:
        raise RuntimeBackupError("backup_invalid", "backup file is empty or missing")
    staging_root = root / f".runtime-upload-{uuid.uuid4().hex[:10]}"
    staging_root.mkdir(parents=True, exist_ok=False)
    try:
        _extract_archive_to_dir(bytes(archive_bytes), staging_root)
        verified = _verify_backup_directory(staging_root)
        summary = _archive_summary(staging_root, verified)
        if confirm is not True:
            return {"ok": True, "requiresConfirmation": True, "summary": summary}
        busy = active_runtime_work(root, extra_busy=extra_busy)
        if busy:
            raise RuntimeBackupError(
                "backup_busy",
                "cannot restore while a pipeline run or task is active",
                details={"busy": busy},
            )
        manifest = verified["manifest"]
        restored_files, quick_check = _install_staged_backup(root, staging_root, manifest)
        return {
            "ok": True,
            "backupId": str(manifest.get("backupId") or ""),
            "restoredAt": _iso(datetime.now(UTC)),
            "restoredFiles": restored_files,
            "fileCount": len(restored_files),
            "sqliteQuickCheck": quick_check,
            "appVersion": str(manifest.get("appVersion") or ""),
            "build": dict(manifest.get("build") or {}),
            "summary": summary,
        }
    finally:
        shutil.rmtree(staging_root, ignore_errors=True)


def _stage_backup_files(
    backup_dir: Path,
    files: Sequence[Mapping[str, Any]],
    db_rel: str,
    staging_root: Path,
) -> list[str]:
    staged_rels: list[str] = []
    for entry in files:
        rel = str(entry.get("path") or "")
        if rel == db_rel:
            continue
        source = _safe_relative_path(backup_dir, rel)
        staged = staging_root / rel
        staged.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, staged)
        staged_rels.append(rel)
    return sorted(staged_rels)


def _replace_staged_files(root: Path, staging_root: Path, rels: Sequence[str]) -> None:
    for rel in rels:
        staged = staging_root / rel
        target = _safe_relative_path(root, rel)
        target.parent.mkdir(parents=True, exist_ok=True)
        _staging_replace(staged, target)


def _mirror_local_user_data(root: Path, backup_rel_files: Sequence[str]) -> None:
    local_root = _safe_relative_path(root, "local-user-data")
    if not local_root.is_dir():
        return
    backup_local = {rel for rel in backup_rel_files if rel.startswith("local-user-data/")}
    for path in sorted(local_root.rglob("*"), reverse=True):
        if path.is_file():
            rel = path.relative_to(root).as_posix()
            if rel not in backup_local:
                path.unlink(missing_ok=True)
        elif path.is_dir():
            try:
                path.rmdir()
            except OSError:
                pass


def restore_runtime_backup(
    data_dir: Path | str,
    backup_id: str,
    *,
    confirm: bool = False,
    extra_busy: Callable[[], Any] | None = None,
) -> dict[str, Any]:
    """Restore a verified runtime backup over the active data directory."""
    if confirm is not True:
        raise RuntimeBackupError("confirmation_required", "restore requires confirm: true")
    root = Path(data_dir).expanduser().resolve()
    backup_dir = get_runtime_backup_dir(root, backup_id)
    busy = active_runtime_work(root, extra_busy=extra_busy)
    if busy:
        raise RuntimeBackupError(
            "backup_busy",
            "cannot restore while a task, pipeline, or rebuild is active",
            details={"busy": busy},
        )
    verified = verify_runtime_backup(root, backup_id)
    manifest = verified["manifest"]
    files: list[Mapping[str, Any]] = [
        entry for entry in manifest.get("files") or [] if isinstance(entry, Mapping)
    ]
    db_rel = _sqlite_path_for(manifest)
    staging_root = root / f".runtime-restore-{uuid.uuid4().hex[:10]}"
    staging_root.mkdir(parents=True, exist_ok=False)
    restored_paths: list[str] = []
    quick_check = ""
    mark_backup_restore_active(root, backup_id)
    try:
        backup_rel_files = _stage_backup_files(backup_dir, files, db_rel, staging_root)
        backup_db = _safe_relative_path(backup_dir, db_rel)
        live_db = root / DEFAULT_DB_NAME
        quick_check = copy_sqlite_database(backup_db, live_db, timeout_s=60.0, checkpoint=True)
        if quick_check != "ok":
            raise RuntimeBackupError(
                "backup_quick_check_failed",
                f"restored SQLite quick_check failed: {quick_check}",
            )
        restored_paths.append(DEFAULT_DB_NAME)
        _replace_staged_files(root, staging_root, backup_rel_files)
        restored_paths.extend(backup_rel_files)
        _mirror_local_user_data(root, backup_rel_files)
    finally:
        clear_backup_restore_active(root, backup_id)
        shutil.rmtree(staging_root, ignore_errors=True)
    return {
        "ok": True,
        "backupId": backup_id,
        "restoredAt": _iso(datetime.now(UTC)),
        "restoredFiles": sorted(restored_paths),
        "fileCount": len(restored_paths),
        "sqliteQuickCheck": quick_check,
        "appVersion": str(manifest.get("appVersion") or ""),
        "build": dict(manifest.get("build") or {}),
    }
