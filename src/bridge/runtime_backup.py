"""Automatic runtime backups for bridge-owned data.

A runtime backup is a directory under ``<data_dir>/backups/`` containing:

- a standalone SQLite copy made with the SQLite online backup API and checked
  with ``PRAGMA quick_check``;
- the registry JSON exports and metadata sidecar;
- the small runtime state and config JSON files, including
  ``jobs-pipeline-schedule-config.json``;
- ``local-user-data/``;
- ``manifest.json`` with ``createdAt``, ``appVersion``, ``build.commit`` and the
  SHA-256 + byte size of every backed-up file.

Automatic backups run at most once per UTC day at startup or after a successful
pipeline. Retention keeps only the newest automatic backup; a new backup replaces
the previous one. A backup with an active restore marker is never pruned.
Pre-change retirement backups older than 30 days are pruned only when their
manifest records that the change was applied.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import threading
import uuid
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from src.app_version import get_app_version
from src.build_info import read_build_info
from src.source_registry_io import registry_storage_files
from src.storage.baluffo_store import DEFAULT_DB_NAME
from src.storage.sqlite_backup import copy_sqlite_database

BACKUP_DIR_NAME = "backups"
RUNTIME_BACKUP_PREFIX = "runtime-backup-"
RUNTIME_BACKUP_MANIFEST = "manifest.json"
RUNTIME_BACKUP_KEEP_COUNT = 1
DAILY_KEEP_COUNT = RUNTIME_BACKUP_KEEP_COUNT
WEEKLY_KEEP_COUNT = RUNTIME_BACKUP_KEEP_COUNT
PRE_CHANGE_RETENTION_DAYS = 30
BACKUP_SCHEMA_VERSION = 1
_LOCAL_USER_DATA_DIR = "local-user-data"
_RESTORE_MARKER_PREFIX = ".restore-active-"
_RUNTIME_BACKUP_LOCK = threading.RLock()

RUNTIME_STATE_FILES: tuple[str, ...] = (
    "admin-alert-state.json",
    "admin-active-task-snapshot.json",
    "admin-run-history.json",
    "admin-task-lifecycle.json",
    "admin-task-state.json",
    "dedup-review-state.json",
    "jobs-fetch-report.json",
    "jobs-fetch-report-summary.json",
    "jobs-fetch-tasks.json",
    "jobs-pipeline-schedule-config.json",
    "registry-repair-review.json",
    "runtime/pipeline-status.json",
    "source-approval-state.json",
    "source-discovery-candidates.json",
    "source-discovery-config.json",
    "source-discovery-report.json",
    "source-policy-recommendations.json",
    "source-policy-review-state.json",
    "source-quality-scores.json",
    "source-sync-runtime.json",
    "source-sync-config.json",
    "sync-live-task.json",
)
REGISTRY_EXTRA_FILES: tuple[str, ...] = (
    "source-registry-tombstones.json",
    "source-registry-tombstones.json.gz",
    "source-registry-metadata.json.gz",
)


class RuntimeBackupError(RuntimeError):
    """A backup operation was refused; ``code`` is route-facing."""

    def __init__(
        self,
        code: str,
        message: str = "",
        *,
        details: Mapping[str, Any] | None = None,
    ) -> None:
        super().__init__(message or code)
        self.code = code
        self.details = dict(details or {})


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _iso(moment: datetime) -> str:
    normalized = moment.astimezone(UTC)
    return normalized.isoformat().replace("+00:00", "Z")


def _parse_iso(value: Any) -> datetime | None:
    text = str(value or "").strip()
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _backups_root(data_dir: Path | str) -> Path:
    return Path(data_dir).expanduser().resolve() / BACKUP_DIR_NAME


def mark_backup_restore_active(data_dir: Path | str, backup_id: str) -> Path:
    """Mark a backup as being restored so retention cannot delete it."""
    backups_dir = _backups_root(data_dir)
    backups_dir.mkdir(parents=True, exist_ok=True)
    marker = backups_dir / f"{_RESTORE_MARKER_PREFIX}{backup_id}"
    marker.write_text(str(backup_id), encoding="utf-8")
    return marker


def clear_backup_restore_active(data_dir: Path | str, backup_id: str) -> None:
    marker = _backups_root(data_dir) / f"{_RESTORE_MARKER_PREFIX}{backup_id}"
    marker.unlink(missing_ok=True)


def _active_restore_backup_ids(backups_dir: Path) -> set[str]:
    if not backups_dir.is_dir():
        return set()
    return {
        child.name.removeprefix(_RESTORE_MARKER_PREFIX)
        for child in backups_dir.iterdir()
        if child.name.startswith(_RESTORE_MARKER_PREFIX)
    }


def _existing_relative_files(data_dir: Path, names: Sequence[str]) -> list[tuple[str, Path]]:
    entries: list[tuple[str, Path]] = []
    seen: set[str] = set()
    for name in names:
        rel = name.replace("\\", "/")
        candidate = data_dir / rel
        if rel in seen or not candidate.is_file():
            continue
        seen.add(rel)
        entries.append((rel, candidate))
    return entries


def _registry_files(data_dir: Path) -> list[tuple[str, Path]]:
    entries: list[tuple[str, Path]] = []
    seen: set[str] = set()
    for path in registry_storage_files(data_dir):
        try:
            rel = path.resolve().relative_to(data_dir).as_posix()
        except ValueError:
            continue
        if rel not in seen and path.is_file():
            seen.add(rel)
            entries.append((rel, path))
    for rel, path in _existing_relative_files(data_dir, REGISTRY_EXTRA_FILES):
        if rel not in seen:
            seen.add(rel)
            entries.append((rel, path))
    return entries


def _local_user_data_files(data_dir: Path) -> list[tuple[str, Path]]:
    root = data_dir / _LOCAL_USER_DATA_DIR
    if not root.is_dir():
        return []
    entries: list[tuple[str, Path]] = []
    for path in sorted(root.rglob("*")):
        if not path.is_file():
            continue
        rel = path.relative_to(data_dir).as_posix()
        entries.append((rel, path))
    return entries


def _category_for(rel: str) -> str:
    if rel == DEFAULT_DB_NAME:
        return "sqlite"
    if rel.startswith(f"{_LOCAL_USER_DATA_DIR}/"):
        return "local-user-data"
    if rel.startswith("source-registry-") or rel == "source-approval-state.json":
        return "registry"
    if rel == "jobs-pipeline-schedule-config.json" or rel.startswith("runtime/"):
        return "config" if rel == "jobs-pipeline-schedule-config.json" else "runtime-state"
    return "runtime-state"


def _new_backup_id(backups_dir: Path, moment: datetime) -> str:
    base = f"{RUNTIME_BACKUP_PREFIX}{moment.astimezone(UTC).strftime('%Y%m%dT%H%M%SZ')}"
    candidate = base
    suffix = 2
    while (backups_dir / candidate).exists():
        candidate = f"{base}-{suffix}"
        suffix += 1
    return candidate


def _build_manifest_identity(
    *,
    app_version: str | None,
    build: Mapping[str, Any] | None,
    build_commit: str | None,
) -> tuple[str, dict[str, Any]]:
    info = read_build_info()
    resolved_build = {
        "commit": str(
            (build or {}).get("commit")
            if (build or {}).get("commit") is not None
            else (build_commit if build_commit is not None else info.get("commit") or "")
        ),
        "builtAt": str(
            (build or {}).get("builtAt")
            if (build or {}).get("builtAt") is not None
            else (info.get("builtAt") or "")
        ),
    }
    resolved_version = str(app_version) if app_version is not None else str(get_app_version() or "")
    return resolved_version, resolved_build


def _file_entry(rel: str, path: Path) -> dict[str, Any]:
    return {
        "path": rel,
        "sha256": _sha256_file(path),
        "bytes": int(path.stat().st_size),
        "category": _category_for(rel),
    }


def create_runtime_backup(
    data_dir: Path | str,
    *,
    trigger: str = "manual",
    app_version: str | None = None,
    build: Mapping[str, Any] | None = None,
    build_commit: str | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Create one complete runtime backup directory and return its payload."""
    root = Path(data_dir).expanduser().resolve()
    root.mkdir(parents=True, exist_ok=True)
    backups_dir = _backups_root(root)
    backups_dir.mkdir(parents=True, exist_ok=True)
    moment = (now or _utc_now()).astimezone(UTC)
    backup_id = _new_backup_id(backups_dir, moment)
    final_dir = backups_dir / backup_id
    staging_dir = backups_dir / f".{backup_id}.tmp-{os.getpid()}-{uuid.uuid4().hex[:8]}"
    staging_dir.mkdir(parents=True, exist_ok=False)
    resolved_version, resolved_build = _build_manifest_identity(
        app_version=app_version,
        build=build,
        build_commit=build_commit,
    )
    try:
        source_db = root / DEFAULT_DB_NAME
        db_target = staging_dir / DEFAULT_DB_NAME
        quick_check = copy_sqlite_database(source_db, db_target)
        entries: list[tuple[str, Path]] = []
        seen: set[str] = set()
        for rel, path in [
            *_registry_files(root),
            *_existing_relative_files(root, RUNTIME_STATE_FILES),
            *_local_user_data_files(root),
        ]:
            if rel in seen or rel == DEFAULT_DB_NAME:
                continue
            seen.add(rel)
            destination = staging_dir / rel
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(path, destination)
            entries.append((rel, destination))
        db_entry = _file_entry(DEFAULT_DB_NAME, db_target)
        file_entries = [db_entry] + [
            _file_entry(rel, versioned_path) for rel, versioned_path in sorted(entries)
        ]
        manifest: dict[str, Any] = {
            "schemaVersion": BACKUP_SCHEMA_VERSION,
            "backupId": backup_id,
            "createdAt": _iso(moment),
            "trigger": str(trigger or "manual"),
            "appVersion": resolved_version,
            "build": resolved_build,
            "sqlite": {
                "path": DEFAULT_DB_NAME,
                "quickCheck": quick_check,
                "sha256": db_entry["sha256"],
            },
            "files": file_entries,
        }
        (staging_dir / RUNTIME_BACKUP_MANIFEST).write_text(
            json.dumps(manifest, indent=2, ensure_ascii=False, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        with _RUNTIME_BACKUP_LOCK:
            os.replace(staging_dir, final_dir)
    except Exception:
        shutil.rmtree(staging_dir, ignore_errors=True)
        raise
    payload = dict(manifest)
    payload.update(
        {
            "ok": True,
            "path": str(final_dir),
            "manifestPath": str(final_dir / RUNTIME_BACKUP_MANIFEST),
        }
    )
    return payload


def _load_manifest(backup_dir: Path) -> dict[str, Any]:
    manifest_path = backup_dir / RUNTIME_BACKUP_MANIFEST
    try:
        payload = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeBackupError("backup_invalid", f"cannot read backup manifest: {exc}") from exc
    if not isinstance(payload, dict) or not isinstance(payload.get("files"), list):
        raise RuntimeBackupError("backup_invalid", "backup manifest is malformed")
    return payload


def _summary(backup_dir: Path, manifest: Mapping[str, Any]) -> dict[str, Any]:
    files = [entry for entry in manifest.get("files") or [] if isinstance(entry, dict)]
    return {
        "backupId": backup_dir.name,
        "createdAt": str(manifest.get("createdAt") or ""),
        "appVersion": str(manifest.get("appVersion") or ""),
        "build": dict(manifest.get("build") or {}),
        "trigger": str(manifest.get("trigger") or ""),
        "fileCount": len(files),
        "bytes": sum(int(entry.get("bytes") or 0) for entry in files),
        "sqliteQuickCheck": str((manifest.get("sqlite") or {}).get("quickCheck") or ""),
        "path": str(backup_dir),
    }


def list_runtime_backups(data_dir: Path | str) -> list[dict[str, Any]]:
    """List valid runtime backups newest first."""
    backups_dir = _backups_root(data_dir)
    if not backups_dir.is_dir():
        return []
    rows: list[dict[str, Any]] = []
    for child in backups_dir.iterdir():
        if not child.is_dir() or not child.name.startswith(RUNTIME_BACKUP_PREFIX):
            continue
        if child.name.startswith("."):
            continue
        try:
            manifest = _load_manifest(child)
        except RuntimeBackupError:
            continue
        rows.append(_summary(child, manifest))
    rows.sort(
        key=lambda row: (str(row.get("createdAt") or ""), str(row.get("backupId") or "")),
        reverse=True,
    )
    return rows


def runtime_backups_payload(data_dir: Path | str) -> dict[str, Any]:
    """Ops listing payload for ``GET /ops/backups``."""
    rows = list_runtime_backups(data_dir)
    kept = rows[0] if rows else None
    kept_id = str(kept.get("backupId") or "") if kept else ""
    for row in rows:
        row["kept"] = bool(kept_id and row.get("backupId") == kept_id)
    return {
        "ok": True,
        "backups": rows,
        "count": len(rows),
        "keptBackupId": kept_id,
        "keptBackup": kept,
        "keptAt": str(kept.get("createdAt") or "") if kept else "",
        "policy": {
            "keepCount": RUNTIME_BACKUP_KEEP_COUNT,
            "dailyKeep": DAILY_KEEP_COUNT,
            "weeklyKeep": WEEKLY_KEEP_COUNT,
            "preChangeRetentionDays": PRE_CHANGE_RETENTION_DAYS,
            "automaticTriggers": ["startup", "pipeline"],
        },
    }


def _backup_moment(manifest: Mapping[str, Any]) -> datetime | None:
    return _parse_iso(manifest.get("createdAt"))


_BackupEntry = tuple[str, datetime, Path, dict[str, Any]]


def _runtime_backup_entries(backups_dir: Path) -> list[_BackupEntry]:
    entries: list[_BackupEntry] = []
    if not backups_dir.is_dir():
        return entries
    for child in backups_dir.iterdir():
        if not child.is_dir() or not child.name.startswith(RUNTIME_BACKUP_PREFIX):
            continue
        try:
            manifest = _load_manifest(child)
        except RuntimeBackupError:
            continue
        moment = _backup_moment(manifest)
        if moment is not None:
            entries.append((child.name, moment, child, manifest))
    entries.sort(key=lambda item: (item[1], item[0]), reverse=True)
    return entries


def _runtime_backup_keepers(
    entries: Sequence[_BackupEntry], *, active_restore_ids: set[str] | None = None
) -> set[str]:
    keep_ids: set[str] = set()
    if entries:
        keep_ids.add(entries[0][0])
    if active_restore_ids:
        keep_ids.update(active_restore_ids)
    return keep_ids


def prune_runtime_backups(data_dir: Path | str, *, now: datetime | None = None) -> list[str]:
    """Keep one newest runtime backup plus any backup being restored."""
    _ = now
    with _RUNTIME_BACKUP_LOCK:
        backups_dir = _backups_root(data_dir)
        entries = _runtime_backup_entries(backups_dir)
        keep_ids = _runtime_backup_keepers(
            entries, active_restore_ids=_active_restore_backup_ids(backups_dir)
        )
        pruned: list[str] = []
        for backup_id, _moment, path, _manifest in entries:
            if backup_id in keep_ids:
                continue
            shutil.rmtree(path, ignore_errors=True)
            pruned.append(backup_id)
        return pruned


def _remove_retirement_backup_files(root: Path, manifest: Mapping[str, Any]) -> None:
    for entry in manifest.get("files") or []:
        if not isinstance(entry, Mapping):
            continue
        raw_backup = str(entry.get("backup") or "").strip()
        if not raw_backup:
            continue
        backup_path = Path(raw_backup).resolve()
        if backup_path.parent != root:
            continue
        try:
            backup_path.unlink(missing_ok=True)
        except OSError:
            continue


def _is_applied_old_retirement_manifest(
    manifest_path: Path, cutoff: datetime
) -> Mapping[str, Any] | None:
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    if not isinstance(manifest, dict) or manifest.get("applied") is not True:
        return None
    created_at = _parse_iso(manifest.get("createdAt"))
    if created_at is None or created_at >= cutoff:
        return None
    return manifest


def prune_pre_change_backups(
    backup_dir: Path | str,
    *,
    now: datetime | None = None,
    retention_days: int = PRE_CHANGE_RETENTION_DAYS,
) -> list[str]:
    """Prune old retirement backups only when their manifest says applied=True."""
    root = Path(backup_dir).expanduser().resolve()
    if not root.is_dir():
        return []
    cutoff = (now or _utc_now()).astimezone(UTC) - timedelta(days=int(retention_days))
    pruned: list[str] = []
    for manifest_path in sorted(root.glob("registry-retirement-backup.*.json")):
        manifest = _is_applied_old_retirement_manifest(manifest_path, cutoff)
        if manifest is None:
            continue
        _remove_retirement_backup_files(root, manifest)
        try:
            manifest_path.unlink(missing_ok=True)
        except OSError:
            continue
        pruned.append(manifest_path.name)
    return pruned


def maybe_run_automatic_backup(
    data_dir: Path | str,
    *,
    trigger: str = "startup",
    app_version: str | None = None,
    build: Mapping[str, Any] | None = None,
    build_commit: str | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Run one daily runtime backup for startup/pipeline triggers, then prune.

    Manual triggers always create a backup. Startup and pipeline triggers skip
    creation when a runtime backup already exists for the current UTC day.
    """
    moment = (now or _utc_now()).astimezone(UTC)
    root = Path(data_dir).expanduser().resolve()
    trigger_name = str(trigger or "startup").strip().lower() or "startup"
    backups_dir = _backups_root(root)
    existing_today: dict[str, Any] | None = None
    if trigger_name in {"startup", "pipeline"}:
        for row in list_runtime_backups(root):
            created_at = _parse_iso(row.get("createdAt"))
            if created_at is not None and created_at.date() == moment.date():
                existing_today = row
                break
    created: dict[str, Any] | None = None
    ran = False
    if existing_today is None or trigger_name not in {"startup", "pipeline"}:
        created = create_runtime_backup(
            root,
            trigger=trigger_name,
            app_version=app_version,
            build=build,
            build_commit=build_commit,
            now=moment,
        )
        ran = True
    runtime_pruned = prune_runtime_backups(root, now=moment)
    pre_change_pruned = prune_pre_change_backups(backups_dir, now=moment)
    return {
        "ok": True,
        "ran": ran,
        "trigger": trigger_name,
        "backup": _summary(Path(created["path"]), created) if created else None,
        "skippedReason": "" if ran else "already_backed_up_today",
        "prunedRuntimeBackups": runtime_pruned,
        "prunedPreChangeBackups": pre_change_pruned,
    }
