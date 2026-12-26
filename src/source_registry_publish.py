"""SQLite-first source-registry publish, export repair, and one-time JSON move.

SQLite is the only registry authority.  JSON files are a one-way export written
after a verified SQLite publish.  A mismatch between an export and the stored
generation repairs the export and never changes the authority mode.
"""

from __future__ import annotations

import gzip
import json
import shutil
import sqlite3
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from src.shared.json_io import loads_object
from src.source_registry_io_load import load_json_array_with_status
from src.source_registry_io_paths import _json_storage_candidates
from src.source_registry_io_save import save_json_atomic, save_registry_state_atomic
from src.source_registry_write_lock import source_registry_write_lock
from src.storage.baluffo_store import (
    DEFAULT_DB_NAME,
    BaluffoStore,
    BaluffoStoreError,
    read_authority_mode_readonly,
)
from src.storage.source_registry_runtime import (
    SourceRegistryRuntimeStore,
    SourceRegistryWriteSummary,
    source_registry_state_hash,
    source_registry_tombstone_hash,
)

_AUTHORITY_ERRORS = (
    BaluffoStoreError,
    OSError,
    RuntimeError,
    sqlite3.Error,
    TypeError,
    ValueError,
)

STALE_SQLITE_TOMBSTONE_IDS = (
    "ashby:api_url:https://api.ashbyhq.com/posting-api/job-board/weekend",
    "static:listing_url:https://careers.smartrecruiters.com/nvizziocreations",
)

DiagnosticRecorder = Callable[..., None]
RegistryState = dict[str, list[dict[str, Any]]]


def _export_paths(
    data_dir: Path,
    *,
    active_path: Path | None = None,
    pending_path: Path | None = None,
    rejected_path: Path | None = None,
) -> dict[str, Path]:
    resolved = Path(data_dir).expanduser().resolve()
    active = (
        Path(active_path) if active_path is not None else resolved / "source-registry-active.json"
    )
    pending = (
        Path(pending_path)
        if pending_path is not None
        else resolved / "source-registry-pending.json"
    )
    rejected = (
        Path(rejected_path)
        if rejected_path is not None
        else resolved / "source-registry-rejected.json"
    )
    tombstones = active.with_name("source-registry-tombstones.json")
    return {"active": active, "pending": pending, "rejected": rejected, "tombstones": tombstones}


def _default_diagnostic(**fields: Any) -> None:
    from src.bridge.storage_health import record_storage_diagnostic

    data_dir = fields.pop("data_dir")
    record_storage_diagnostic(data_dir, **fields)


def _record(
    recorder: DiagnosticRecorder | None,
    data_dir: Path,
    *,
    code: str,
    ok: bool,
    message: str = "",
    details: dict[str, Any] | None = None,
) -> None:
    target: Callable[..., Any] = recorder or _default_diagnostic
    try:
        target(
            data_dir=data_dir,
            surface="sourceRegistry",
            code=code,
            ok=ok,
            message=message,
            details=dict(details or {}),
        )
    except TypeError:
        target(
            data_dir,
            surface="sourceRegistry",
            code=code,
            ok=ok,
            message=message,
            details=dict(details or {}),
        )


def _normalized_state(state: Mapping[str, Any]) -> RegistryState:
    return {
        bucket: [dict(row) for row in (state.get(bucket) or []) if isinstance(row, Mapping)]
        for bucket in ("active", "pending", "rejected")
    }


def load_registry_state_from_authority(
    data_dir: Path | str,
    *,
    active_path: Path | None = None,
    pending_path: Path | None = None,
    rejected_path: Path | None = None,
) -> tuple[RegistryState, str]:
    """Load the registry from SQLite when it is authority, else from JSON exports."""
    resolved = Path(data_dir).expanduser().resolve()
    mode = str(read_authority_mode_readonly(resolved, "sourceRegistry") or "json").lower()
    if mode == "sqlite":
        db_path = resolved / DEFAULT_DB_NAME
        if not db_path.is_file():
            raise BaluffoStoreError(f"source registry SQLite store is missing: {db_path}")
        store = BaluffoStore(resolved, defer_maintenance=True)
        try:
            runtime = SourceRegistryRuntimeStore(store)
            if not runtime.current_generation():
                return {"active": [], "pending": [], "rejected": []}, mode
            return _normalized_state(runtime.current_state()), mode
        finally:
            store.close()
    paths = _export_paths(
        resolved,
        active_path=active_path,
        pending_path=pending_path,
        rejected_path=rejected_path,
    )
    state: RegistryState = {}
    for bucket in ("active", "pending", "rejected"):
        rows, _status = _read_export_bucket(paths[bucket])
        state[bucket] = rows or []
    return state, mode


def _normalized_tombstones(tombstones: Mapping[str, Any] | None) -> dict[str, dict[str, Any]]:
    return {
        str(key): dict(value) if isinstance(value, Mapping) else {"value": value}
        for key, value in dict(tombstones or {}).items()
        if str(key or "").strip()
    }


def _open_runtime_store(
    data_dir: Path, runtime_store: SourceRegistryRuntimeStore | None
) -> SourceRegistryRuntimeStore | None:
    if runtime_store is not None:
        return runtime_store
    db_path = Path(data_dir).expanduser().resolve() / DEFAULT_DB_NAME
    if not db_path.is_file():
        return None
    store = BaluffoStore(Path(data_dir), defer_maintenance=True)
    return SourceRegistryRuntimeStore(store)


def _close_runtime_store(runtime_store: SourceRegistryRuntimeStore | None) -> None:
    if runtime_store is None:
        return
    try:
        runtime_store.store.close()
    except (BaluffoStoreError, OSError, RuntimeError):
        pass


def publish_state_and_export(
    data_dir: Path | str,
    state: Mapping[str, Any],
    tombstones: Mapping[str, Any] | None = None,
    *,
    reason: str,
    active_path: Path | None = None,
    pending_path: Path | None = None,
    rejected_path: Path | None = None,
    runtime_store: SourceRegistryRuntimeStore | None = None,
    lock_timeout_s: float | None = None,
    save_state_atomic: Callable[..., Any] | None = None,
    save_json_atomic_fn: Callable[..., Any] | None = None,
    storage_snapshot: Mapping[str, Mapping[str, Any]] | None = None,
    metadata_cache: dict[str, tuple[dict[str, Any], str]] | None = None,
    cleanup_old_generations: bool = True,
    record_diagnostic: DiagnosticRecorder | None = None,
) -> SourceRegistryWriteSummary:
    """Stage, publish, verify SQLite, then export the same rows to JSON."""
    resolved = Path(data_dir).expanduser().resolve()
    normalized = _normalized_state(state)
    normalized_tombstones = _normalized_tombstones(tombstones)
    own_runtime = runtime_store is None
    runtime = _open_runtime_store(resolved, runtime_store)
    if runtime is None:
        raise ValueError("source registry SQLite publish requires an existing runtime store")
    save_state = save_state_atomic or save_registry_state_atomic
    save_json = save_json_atomic_fn or save_json_atomic
    paths = _export_paths(
        resolved,
        active_path=active_path,
        pending_path=pending_path,
        rejected_path=rejected_path,
    )
    try:
        with source_registry_write_lock(resolved, timeout_s=lock_timeout_s):
            mode = str(runtime.store.get_authority_modes().get("sourceRegistry") or "").lower()
            if mode != "sqlite":
                raise ValueError(
                    f"source registry SQLite publish requires sqlite authority, got {mode!r}"
                )
            summary = runtime.replace_state(
                state=normalized,
                tombstones=normalized_tombstones,
                reason=reason,
            )
            expected_state_hash = source_registry_state_hash(normalized)
            expected_tombstone_hash = source_registry_tombstone_hash(normalized_tombstones)
            parity = runtime.parity_hash() if hasattr(runtime, "parity_hash") else {}
            stored_state_hash = str(parity.get("stateHash") or "")
            stored_tombstone_hash = str(parity.get("tombstoneHash") or "")
            if (
                stored_state_hash != expected_state_hash
                or stored_tombstone_hash != expected_tombstone_hash
            ):
                _record(
                    record_diagnostic,
                    resolved,
                    code="source_registry_projection_mismatch",
                    ok=False,
                    message="SQLite source-registry projection did not match published state",
                    details={
                        "generation": summary.generation,
                        "expectedStateHash": expected_state_hash,
                        "storedStateHash": stored_state_hash,
                        "expectedTombstoneHash": expected_tombstone_hash,
                        "storedTombstoneHash": stored_tombstone_hash,
                    },
                )
                raise ValueError("source registry projection mismatch")
            save_kwargs: dict[str, Any] = {}
            if storage_snapshot is not None:
                save_kwargs["storage_snapshot"] = storage_snapshot
            if metadata_cache is not None:
                save_kwargs["metadata_cache"] = metadata_cache
            stored_state = (
                runtime.state_for_generation(summary.generation)
                if hasattr(runtime, "state_for_generation")
                else normalized
            )
            stored_tombstones = (
                runtime.tombstones_for_generation(summary.generation)
                if hasattr(runtime, "tombstones_for_generation")
                else normalized_tombstones
            )
            save_state(
                paths["active"],
                paths["pending"],
                paths["rejected"],
                stored_state,
                **save_kwargs,
            )
            save_json(paths["tombstones"], stored_tombstones)
            if cleanup_old_generations:
                runtime.cleanup_old_generations()
            return summary
    finally:
        if own_runtime:
            _close_runtime_store(runtime)


def _read_export_bucket(path: Path) -> tuple[list[dict[str, Any]] | None, str]:
    rows, status = load_json_array_with_status(path, [])
    if status not in {"ok", "journal"}:
        return None, status
    return [dict(row) for row in rows if isinstance(row, Mapping)], status


def _read_export_tombstones(path: Path) -> dict[str, dict[str, Any]] | None:
    candidates = [*_json_storage_candidates(Path(path)), Path(path).with_suffix(".jsonl")]
    candidate = next((item for item in candidates if item.is_file()), None)
    if candidate is None:
        return None
    try:
        if candidate.suffix == ".gz":
            with gzip.open(candidate, mode="rt", encoding="utf-8") as handle:
                payload = json.load(handle)
        else:
            raw = candidate.read_text(encoding="utf-8").strip()
            if candidate.suffix == ".jsonl":
                lines = [line for line in raw.splitlines() if line.strip()]
                if not lines:
                    return {}
                payload = json.loads(lines[-1])
            else:
                payload = json.loads(raw)
    except (OSError, EOFError, ValueError, json.JSONDecodeError):
        return None
    if not isinstance(payload, Mapping):
        return None
    return _normalized_tombstones(payload)


def _exports_match_stored(
    paths: Mapping[str, Path],
    stored_state: Mapping[str, Any],
    stored_tombstones: Mapping[str, Any],
) -> tuple[bool, dict[str, Any]]:
    export_state: RegistryState = {}
    statuses: dict[str, str] = {}
    missing_or_bad: list[str] = []
    for bucket in ("active", "pending", "rejected"):
        rows, status = _read_export_bucket(paths[bucket])
        statuses[bucket] = status
        if rows is None:
            missing_or_bad.append(bucket)
            rows = []
        export_state[bucket] = rows
    export_tombstones = _read_export_tombstones(paths["tombstones"])
    if export_tombstones is None:
        missing_or_bad.append("tombstones")
    expected_state_hash = source_registry_state_hash(stored_state)
    actual_state_hash = source_registry_state_hash(export_state)
    expected_tombstone_hash = source_registry_tombstone_hash(stored_tombstones)
    actual_tombstone_hash = source_registry_tombstone_hash(export_tombstones or {})
    matched = (
        not missing_or_bad
        and actual_state_hash == expected_state_hash
        and actual_tombstone_hash == expected_tombstone_hash
    )
    return matched, {
        "statuses": statuses,
        "missingOrUnreadable": missing_or_bad,
        "storedStateHash": expected_state_hash,
        "exportStateHash": actual_state_hash,
        "storedTombstoneHash": expected_tombstone_hash,
        "exportTombstoneHash": actual_tombstone_hash,
    }


def repair_json_export_from_authority(
    data_dir: Path | str,
    *,
    active_path: Path | None = None,
    pending_path: Path | None = None,
    rejected_path: Path | None = None,
    runtime_store: SourceRegistryRuntimeStore | None = None,
    lock_timeout_s: float | None = None,
    save_state_atomic: Callable[..., Any] | None = None,
    save_json_atomic_fn: Callable[..., Any] | None = None,
    record_diagnostic: DiagnosticRecorder | None = None,
    reason: str = "source_registry_export_repair",
) -> dict[str, Any]:
    """Rewrite JSON exports when they disagree with the stored SQLite generation."""
    resolved = Path(data_dir).expanduser().resolve()
    paths = _export_paths(
        resolved,
        active_path=active_path,
        pending_path=pending_path,
        rejected_path=rejected_path,
    )
    own_runtime = runtime_store is None
    runtime = _open_runtime_store(resolved, runtime_store)
    if runtime is None:
        return {"repaired": False, "reason": "no_sqlite_store", "authorityMode": "json"}
    save_state = save_state_atomic or save_registry_state_atomic
    save_json = save_json_atomic_fn or save_json_atomic
    try:
        mode = str(runtime.store.get_authority_modes().get("sourceRegistry") or "").lower()
        if mode != "sqlite":
            return {"repaired": False, "reason": "not_sqlite_authority", "authorityMode": mode}
        with source_registry_write_lock(resolved, timeout_s=lock_timeout_s):
            generation = runtime.current_generation()
            if not generation:
                return {"repaired": False, "reason": "no_generation", "authorityMode": mode}
            stored_state = runtime.current_state()
            stored_tombstones = (
                runtime.current_tombstones() if hasattr(runtime, "current_tombstones") else {}
            )
            matched, details = _exports_match_stored(paths, stored_state, stored_tombstones)
            details["generation"] = generation
            if matched:
                return {
                    "repaired": False,
                    "reason": "match",
                    "generation": generation,
                    "authorityMode": mode,
                    **details,
                }
            try:
                save_state(
                    paths["active"],
                    paths["pending"],
                    paths["rejected"],
                    stored_state,
                )
                save_json(paths["tombstones"], stored_tombstones)
                after_matched, after_details = _exports_match_stored(
                    paths, stored_state, stored_tombstones
                )
                if not after_matched:
                    raise OSError("rewritten JSON exports still disagree with SQLite authority")
            except _AUTHORITY_ERRORS as exc:
                _record(
                    record_diagnostic,
                    resolved,
                    code="source_registry_export_repair_failed",
                    ok=False,
                    message=str(exc),
                    details=details,
                )
                raise
            _record(
                record_diagnostic,
                resolved,
                code="source_registry_export_repaired",
                ok=True,
                message="Rewrote JSON source-registry exports from SQLite authority",
                details={**details, **after_details, "reason": reason},
            )
            return {
                "repaired": True,
                "reason": reason,
                "generation": generation,
                "authorityMode": mode,
                **details,
                **after_details,
            }
    finally:
        if own_runtime:
            _close_runtime_store(runtime)


def _registry_export_files(paths: Mapping[str, Path]) -> list[Path]:
    files: list[Path] = []
    for base in paths.values():
        for candidate in (Path(base), Path(f"{base}.gz"), Path(base).with_suffix(".jsonl")):
            if candidate.is_file() and candidate not in files:
                files.append(candidate)
    extra = Path(paths["active"]).parent / "source-registry-metadata.json.gz"
    if extra.is_file() and extra not in files:
        files.append(extra)
    return files


def _export_newer_than_generation(
    paths: Mapping[str, Path], generation_published_at: str
) -> tuple[bool, float, float]:
    files = _registry_export_files(paths)
    if not files:
        return False, 0.0, 0.0
    export_mtime = max(path.stat().st_mtime for path in files)
    generation_epoch = 0.0
    text = str(generation_published_at or "").strip()
    if text:
        try:
            parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=UTC)
            generation_epoch = parsed.timestamp()
        except ValueError:
            generation_epoch = 0.0
    return export_mtime > generation_epoch + 1.0, export_mtime, generation_epoch


def _backup_export_files(
    data_dir: Path, paths: Mapping[str, Path], stamp: str
) -> tuple[Path, list[dict[str, str]]]:
    backup_dir = data_dir / f"source-registry-sqlite-move-backup-{stamp}"
    backup_dir.mkdir(parents=True, exist_ok=True)
    copied: list[dict[str, str]] = []
    for source in _registry_export_files(paths):
        target = backup_dir / source.name
        shutil.copy2(source, target)
        copied.append({"source": str(source), "backup": str(target)})
    return backup_dir, copied


def _tombstones_across_generations(
    runtime: SourceRegistryRuntimeStore,
) -> dict[str, dict[str, Any]]:
    rows = runtime.store.execute_read(
        """
        SELECT tombstone_key, payload_json
        FROM source_registry_tombstones
        WHERE tombstone_key IN (?, ?)
        ORDER BY rowid DESC
        """,
        STALE_SQLITE_TOMBSTONE_IDS,
    )
    found: dict[str, dict[str, Any]] = {}
    for row in rows:
        key = str(row.get("tombstone_key") or "").strip()
        if key and key not in found:
            payload = loads_object(row.get("payload_json"), {})
            if payload:
                found[key] = dict(payload)
    return found


def move_json_authority_to_sqlite(
    data_dir: Path | str,
    *,
    load_state: Callable[[], Mapping[str, Any]],
    load_tombstones: Callable[[], Mapping[str, Any]],
    now_iso: str,
    record_diagnostic: DiagnosticRecorder | None = None,
    lock_timeout_s: float | None = None,
) -> dict[str, Any]:
    """One-time startup move from legacy JSON authority to SQLite authority.

    Returns a result dict with ``applied`` false on every no-op so callers can
    log the move exactly once.  Never sets ``sourceRegistry`` to ``json``.
    """
    resolved = Path(data_dir).expanduser().resolve()
    paths = _export_paths(resolved)
    db_path = resolved / DEFAULT_DB_NAME
    if not db_path.is_file():
        return {"applied": False, "reason": "no_sqlite_store"}
    # Only stored SQLite metadata for a fully migrated store confirms a warm no-op.
    # Missing schema or rows still initialize the store and recheck under the lock;
    # read errors refuse.
    precheck_mode = (
        str(
            read_authority_mode_readonly(resolved, "sourceRegistry", require_initialized=True) or ""
        )
        .strip()
        .lower()
    )
    if precheck_mode == "sqlite":
        return {"applied": False, "reason": "already_sqlite", "authorityMode": "sqlite"}
    store = BaluffoStore(resolved, defer_maintenance=True)
    runtime = SourceRegistryRuntimeStore(store)
    try:
        with source_registry_write_lock(resolved, timeout_s=lock_timeout_s):
            mode = str(store.get_authority_modes().get("sourceRegistry") or "").lower()
            if mode != "json":
                return {"applied": False, "reason": "already_sqlite", "authorityMode": mode}
            summary = runtime.current_summary()
            generation = str(summary.get("generation") or "").strip()
            stale, export_mtime, generation_epoch = _export_newer_than_generation(
                paths, str(summary.get("publishedAt") or summary.get("updatedAt") or "")
            )
            if generation and not stale:
                return {
                    "applied": False,
                    "reason": "export_not_newer_than_generation",
                    "generation": generation,
                    "authorityMode": mode,
                }
            if not _registry_export_files(paths):
                return {"applied": False, "reason": "no_registry_exports"}
            # Copy the JSON files before any loader can normalize, seed, or quarantine
            # them; the move must preserve the exact pre-move export.
            stamp = "".join(ch if ch.isalnum() else "" for ch in str(now_iso or ""))[
                :24
            ] or datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
            backup_dir, backup_files = _backup_export_files(resolved, paths, stamp)
            state = _normalized_state(load_state())
            json_tombstones = _normalized_tombstones(load_tombstones())
            old_tombstones = runtime.current_tombstones() if generation else {}
            stale_tombstones = _tombstones_across_generations(runtime)
            merged_tombstones = {
                **old_tombstones,
                **stale_tombstones,
                **json_tombstones,
            }
            new_summary = runtime.replace_state(
                state=state,
                tombstones=merged_tombstones,
                reason="source_registry_sqlite_authority_move",
            )
            stored_state = runtime.state_for_generation(new_summary.generation)
            stored_tombstones = runtime.tombstones_for_generation(new_summary.generation)
            expected_state_hash = source_registry_state_hash(state)
            expected_tombstone_hash = source_registry_tombstone_hash(merged_tombstones)
            if (
                source_registry_state_hash(stored_state) != expected_state_hash
                or source_registry_tombstone_hash(stored_tombstones) != expected_tombstone_hash
            ):
                raise ValueError("source registry move generation digest mismatch")
            save_registry_state_atomic(
                paths["active"],
                paths["pending"],
                paths["rejected"],
                stored_state,
            )
            save_json_atomic(paths["tombstones"], stored_tombstones)
            store.set_authority_mode(
                "sourceRegistry",
                "sqlite",
                reason="source_registry_sqlite_authority_move",
            )
            verified_mode = str(store.get_authority_modes().get("sourceRegistry") or "").lower()
            if verified_mode != "sqlite":
                raise RuntimeError("source registry authority did not switch to sqlite")
            verified_state = runtime.current_state()
            verified_tombstones = runtime.current_tombstones()
            if (
                source_registry_state_hash(verified_state) != expected_state_hash
                or source_registry_tombstone_hash(verified_tombstones) != expected_tombstone_hash
            ):
                raise RuntimeError("source registry move digest parity failed after switch")
            runtime.cleanup_old_generations()
            details = {
                "generation": new_summary.generation,
                "previousGeneration": generation,
                "activeCount": len(state["active"]),
                "pendingCount": len(state["pending"]),
                "rejectedCount": len(state["rejected"]),
                "tombstoneCount": len(merged_tombstones),
                "reconciledTombstoneIds": sorted(
                    key for key in STALE_SQLITE_TOMBSTONE_IDS if key in merged_tombstones
                ),
                "backupDir": str(backup_dir),
                "backupFileCount": len(backup_files),
                "stateHash": expected_state_hash,
                "tombstoneHash": expected_tombstone_hash,
                "exportMtime": export_mtime,
                "previousGenerationPublishedAt": generation_epoch,
            }
            _record(
                record_diagnostic,
                resolved,
                code="source_registry_sqlite_authority_moved",
                ok=True,
                message="Moved source-registry authority from JSON to SQLite",
                details=details,
            )
            return {
                "applied": True,
                "reason": "moved_to_sqlite_authority",
                "authorityMode": "sqlite",
                **details,
            }
    finally:
        store.close()


__all__ = [
    "STALE_SQLITE_TOMBSTONE_IDS",
    "load_registry_state_from_authority",
    "move_json_authority_to_sqlite",
    "publish_state_and_export",
    "repair_json_export_from_authority",
]
