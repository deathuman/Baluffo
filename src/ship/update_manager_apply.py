from __future__ import annotations

"""Apply/update orchestration for ship bundles."""

import json
import shutil
import sqlite3
import tempfile
from contextlib import closing, suppress
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import Any
from zipfile import ZIP_DEFLATED, ZipFile

from src.ship.migrations import resolve_migrations

from .update_manager_bootstrap import refresh_runtime_bootstrap
from .update_manager_paths import ShipPaths
from .update_manager_state import (
    ensure_state,
    log_event,
    read_json,
    write_json_atomic,
    write_state,
    write_text_atomic,
)
from .update_manager_validation import (
    health_check_version,
    is_downgrade,
    validate_manifest,
    verify_artifact,
)

_SQLITE_DATABASE_SUFFIXES = (".db", ".sqlite", ".sqlite3")
_SQLITE_SIDECAR_SUFFIXES = ("-wal", "-shm", "-journal")
_BACKUP_QUICK_CHECK_NAME = "data-backup-quick-check.json"
# The updater stages its release inside the data root while an install runs.
# Those trees are install machinery, not user data: archiving them makes the
# install compress its own downloaded ZIP, extracted release, and rollback
# snapshot again, which is enough to push a large release past the runtime gate.
_DATA_BACKUP_EXCLUDED_UPDATER_TREES = frozenset(
    {("updater", "downloads"), ("updater", "staging"), ("updater", "rollback")}
)


def _has_sqlite_header(path: Path) -> bool:
    try:
        with path.open("rb") as handle:
            return handle.read(16) == b"SQLite format 3\x00"
    except OSError:
        return False


def _sidecar_database_name(rel: str) -> str | None:
    for suffix in _SQLITE_SIDECAR_SUFFIXES:
        if rel.endswith(suffix):
            return rel.removesuffix(suffix)
    return None


def _copy_database_with_sqlite_backup(source: Path, target: Path) -> None:
    with closing(sqlite3.connect(str(source))) as source_conn:
        with closing(sqlite3.connect(str(target))) as target_conn:
            source_conn.backup(target_conn)


def _quick_check_database(path: Path) -> str:
    with closing(sqlite3.connect(str(path), isolation_level=None)) as conn:
        return str(conn.execute("PRAGMA quick_check").fetchone()[0] or "")


def create_data_backup(paths: ShipPaths) -> Path:
    """Archive the data dir with a consistent copy of every SQLite database.

    A live database is copied through SQLite's backup API, never by reading its
    files: the archive therefore carries one standalone database and no
    ``-wal``/``-shm``/``-journal`` pair that could describe a different instant.
    The copy is checked with ``PRAGMA quick_check`` and the result is written to
    ``data-backup-quick-check.json`` inside the archive.

    The updater's ``downloads``, ``staging``, and ``rollback`` trees are excluded:
    they hold the release being installed and its snapshots, not user data.
    """
    timestamp = datetime.now(UTC).strftime("%Y%m%d-%H%M%S")
    backup_path = paths.backups / f"data-backup-{timestamp}.zip"
    paths.backups.mkdir(parents=True, exist_ok=True)
    files = [
        path
        for path in sorted(paths.data.rglob("*"))
        if path.is_file()
        and paths.backups not in path.parents
        and tuple(part.lower() for part in path.relative_to(paths.data).parts[:2])
        not in _DATA_BACKUP_EXCLUDED_UPDATER_TREES
    ]
    database_paths = {
        path.relative_to(paths.data).as_posix(): path
        for path in files
        if path.suffix.lower() in _SQLITE_DATABASE_SUFFIXES and _has_sqlite_header(path)
    }
    quick_checks: dict[str, str] = {}
    try:
        with tempfile.TemporaryDirectory(prefix="baluffo-data-backup-") as scratch:
            with ZipFile(backup_path, "w", compression=ZIP_DEFLATED) as archive:
                for index, (rel, source) in enumerate(sorted(database_paths.items())):
                    copy = Path(scratch) / f"database-{index}.sqlite"
                    _copy_database_with_sqlite_backup(source, copy)
                    result = _quick_check_database(copy)
                    if result != "ok":
                        raise RuntimeError(f"data backup quick_check failed for {rel}: {result}")
                    quick_checks[rel] = result
                    archive.write(copy, rel)
                for path in files:
                    rel = path.relative_to(paths.data).as_posix()
                    if rel in database_paths or _sidecar_database_name(rel) in database_paths:
                        continue
                    archive.write(path, rel)
                archive.writestr(
                    _BACKUP_QUICK_CHECK_NAME,
                    json.dumps({"quickCheck": quick_checks}, indent=2, sort_keys=True),
                )
    except BaseException:
        backup_path.unlink(missing_ok=True)
        raise
    return backup_path


def prune_data_backups(paths: ShipPaths) -> None:
    """Keep only the newest ``data-backup-*.zip`` archive.

    Callers run retention only when the completed update attempt created a data
    backup, so the backup from that attempt is the newest one and the previous
    copies are no longer needed for rollback. A failed discovery or delete is
    skipped rather than turning a successful update into a rollback.
    """
    try:
        backups = sorted(
            (path for path in paths.backups.glob("data-backup-*.zip") if path.is_file()),
            key=lambda path: path.name,
        )
    except OSError:
        return
    for path in backups[:-1]:
        with suppress(OSError):
            path.unlink()


def _restored_database_names(archive_names: set[str]) -> list[str]:
    return sorted(
        name for name in archive_names if name.lower().endswith(_SQLITE_DATABASE_SUFFIXES)
    )


def _remove_unarchived_sidecars(
    data_dir: Path, archive_names: set[str], database_names: list[str]
) -> None:
    """Drop sidecars for restored databases that the backup did not contain.

    The failed build can leave a ``-wal``/``-shm`` pair behind that describes the
    database it was writing, not the one the backup restores. SQLite would replay
    that WAL on the next open, undoing part of the rollback. Sidecars that came
    from the backup stay: an older archive may need its own WAL or journal.
    """
    sidecar_names = {
        f"{name}{suffix}" for name in database_names for suffix in _SQLITE_SIDECAR_SUFFIXES
    }
    for name in sorted(sidecar_names - archive_names):
        data_dir.joinpath(*PurePosixPath(name).parts).unlink(missing_ok=True)


def _validate_restored_databases(data_dir: Path, database_names: list[str]) -> None:
    for name in database_names:
        path = data_dir.joinpath(*PurePosixPath(name).parts)
        try:
            result = _quick_check_database(path)
        except sqlite3.DatabaseError as exc:
            raise RuntimeError(f"Restored database is unreadable: {path}: {exc}") from exc
        if result != "ok":
            raise RuntimeError(f"Restored database failed quick_check: {path}: {result}")


def restore_data_backup(paths: ShipPaths, backup_path: Path) -> None:
    """Restore a data snapshot without replaying sidecars from the failed build.

    The backup is an overlay, so a database it contains still has to be checked
    after extraction: archived sidecars are kept, sidecars the archive does not
    contain are removed, and every restored database must pass ``quick_check``.
    """
    if not backup_path.exists():
        raise FileNotFoundError(f"Backup file not found: {backup_path}")
    with ZipFile(backup_path, "r") as archive:
        archive_names = {name for name in archive.namelist() if not name.endswith("/")}
        archive.extractall(paths.data)
    database_names = _restored_database_names(archive_names)
    _remove_unarchived_sidecars(paths.data, archive_names, database_names)
    _validate_restored_databases(paths.data, database_names)


def run_migrations(paths: ShipPaths, migration_names: Any, backup_ref: Path) -> dict[str, Any]:
    report: dict[str, Any] = {"applied": [], "verified": [], "rolled_back": []}
    migrations = resolve_migrations(migration_names)
    for migration in migrations:
        result = migration.apply(paths.data)
        report["applied"].append({"name": migration.name, "ok": result.ok, "detail": result.detail})
        if not result.ok:
            raise RuntimeError(f"Migration apply failed: {migration.name}")
        verify_result = migration.verify(paths.data)
        report["verified"].append(
            {"name": migration.name, "ok": verify_result.ok, "detail": verify_result.detail}
        )
        if not verify_result.ok:
            raise RuntimeError(f"Migration verify failed: {migration.name}")
    return report


def rollback_migrations(paths: ShipPaths, migration_names: Any, backup_ref: Path) -> dict[str, Any]:
    report: dict[str, Any] = {"rolled_back": []}
    for migration in reversed(resolve_migrations(migration_names)):
        result = migration.rollback(paths.data, backup_ref)
        report["rolled_back"].append(
            {"name": migration.name, "ok": result.ok, "detail": result.detail}
        )
    return report


def locate_staged_version_dir(stage_root: Path, version: str) -> Path:
    candidates = list(stage_root.rglob(f"app/versions/{version}"))
    if len(candidates) != 1:
        raise RuntimeError(
            f"Expected one app/versions/{version} in artifact, found {len(candidates)}."
        )
    return candidates[0]


def apply_update(
    root: Path, bundle_zip: Path, manifest_path: Path, signing_key: str
) -> dict[str, Any]:
    paths = ShipPaths.from_root(root.resolve())
    state = ensure_state(paths)
    manifest = read_json(manifest_path)
    validate_manifest(manifest)
    verify_artifact(bundle_zip, manifest, signing_key)

    current_version = str(state.get("current_version") or "").strip()
    next_version = str(manifest["version"]).strip()
    if not current_version:
        raise RuntimeError("Current version missing in state.")
    if next_version == current_version:
        raise RuntimeError("Update target matches current version.")
    if is_downgrade(current_version, next_version) and not bool(manifest.get("rollback_allowed")):
        raise RuntimeError("Downgrade rejected by manifest policy.")

    state["previous_version"] = current_version
    write_state(paths, state, status="updating", error="")
    log_event(paths, "update_started", {"from": current_version, "to": next_version})

    stage_root = paths.staging / next_version
    if stage_root.exists():
        shutil.rmtree(stage_root)
    stage_root.mkdir(parents=True, exist_ok=True)

    backup_ref = create_data_backup(paths)
    migration_report: dict[str, Any] = {
        "backup_ref": str(backup_ref),
        "applied": [],
        "verified": [],
        "rolled_back": [],
    }
    target_dir = paths.versions / next_version
    if target_dir.exists():
        shutil.rmtree(target_dir)

    try:
        with ZipFile(bundle_zip, "r") as archive:
            archive.extractall(stage_root)

        staged_version = locate_staged_version_dir(stage_root, next_version)
        shutil.copytree(staged_version, target_dir)

        migration_report.update(
            run_migrations(paths, manifest.get("migration_plan") or [], backup_ref)
        )
        ok, health_error = health_check_version(target_dir)
        if not ok:
            raise RuntimeError(f"Health check failed: {health_error}")

        write_text_atomic(paths.current, f"{next_version}\n")
        state["current_version"] = next_version
        write_state(paths, state, status="ready", error="")
        refresh_runtime_bootstrap(paths, target_dir, version_name=next_version)
        log_event(paths, "update_succeeded", {"from": current_version, "to": next_version})
        prune_data_backups(paths)
    except BaseException as exc:
        # Treat apply as a transactional cleanup boundary, then re-raise every failure.
        rollback_report = rollback_migrations(
            paths, manifest.get("migration_plan") or [], backup_ref
        )
        migration_report["rolled_back"] = rollback_report["rolled_back"]
        restore_data_backup(paths, backup_ref)
        if target_dir.exists():
            shutil.rmtree(target_dir)
        write_text_atomic(paths.current, f"{current_version}\n")
        state["current_version"] = current_version
        write_state(paths, state, status="failed", error=str(exc))
        log_event(
            paths, "update_failed", {"from": current_version, "to": next_version, "error": str(exc)}
        )
        raise
    finally:
        report_path = (
            paths.migration_reports
            / f"{datetime.now(UTC).strftime('%Y%m%d-%H%M%S')}-{next_version}.json"
        )
        write_json_atomic(report_path, migration_report)
        if stage_root.exists():
            shutil.rmtree(stage_root)

    return {"ok": True, "current_version": next_version, "previous_version": current_version}
