"""Source registry atomic save entrypoints.

AI boundary owns: payload/existing comparison, atomic JSON payload writes, and the public
``save_json_atomic`` / ``save_registry_state_atomic`` entrypoints.
AI boundary implement in: this leaf for saves; retry/atomic primitives come from
``source_registry_io_paths.py``, journal appends from ``source_registry_io_journal.py``, and
loaders from ``source_registry_io_load.py``.
"""

from __future__ import annotations

import gzip
import json
import os
import time
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path
from typing import Any

from src import source_registry_io_journal, source_registry_io_paths
from src.report_history_slots import (
    DISCOVERY_REPORT_HISTORY_DIR_NAME,
    upsert_terminal_report_history_payloads,
)
from src.source_registry_io_journal import (
    _compact_json_journal_if_needed,
    _json_journal_image_payload,
    _json_journal_path_for,
    _registry_journal_record_text,
)
from src.source_registry_io_load import (
    _load_json_payload_from_file,
    load_json_array,
    load_json_object,
)
from src.source_registry_io_paths import (
    _WRITE_POLICY_BEST_EFFORT,
    _WRITE_POLICY_REQUIRED,
    _fsync_file,
    _fsync_parent_dir,
    _gzip_path_for,
    _is_lean_registry_entrypoint,
    _is_runtime_evidence_file,
    _json_storage_candidates,
    _prepare_lean_registry_rows_for_batch_write,
    _prepare_lean_registry_rows_for_write,
    _registry_metadata_path_for,
    _storage_base_name,
    _storage_metrics_data_dir_for,
    _uses_gzip_storage,
    _uses_json_journal,
    ensure_data_dir,
)
from src.source_registry_write_lock import (
    ensure_source_registry_writes_allowed,
    is_source_registry_write_path,
)
from src.storage_metrics import duration_ms, record_json_write

# Discovery-report evidence preservation: source-discovery-report.json is a
# single-slot runtime-evidence artifact, so a new run overwrites the previous
# run's terminal evidence. Terminal payloads are snapshotted per-run into
# data/discovery-report-history/ (shared invariant: src/report_history_slots.py).
_DISCOVERY_REPORT_HISTORY_NAMES = {"source-discovery-report.json"}
_REGISTRY_QUARANTINE_DIR_NAME = "source-registry-quarantine"
_UNSET = object()
_WRITE_CAPTURE: ContextVar[dict[str, Any] | None] = ContextVar(
    "baluffo_registry_write_capture", default=None
)


@contextmanager
def capture_registry_writes() -> Iterator[dict[str, Any]]:
    """Capture logical payloads written on this thread for in-memory verification."""
    captured: dict[str, Any] = {}
    token = _WRITE_CAPTURE.set(captured)
    try:
        yield captured
    finally:
        _WRITE_CAPTURE.reset(token)


def _capture_write(path: Path, payload: Any) -> None:
    captured = _WRITE_CAPTURE.get()
    if captured is None:
        return
    captured[str(Path(path).resolve())] = _json_journal_image_payload(payload)


def _snapshot_discovery_report_history(path: Path, payload: Any) -> None:
    if Path(path).name not in _DISCOVERY_REPORT_HISTORY_NAMES:
        return
    existing = next(
        (candidate for candidate in _json_storage_candidates(path) if candidate.exists()), None
    )
    existing_payload: Any = None
    if existing is not None:
        try:
            existing_payload = _load_json_payload_from_file(existing)
        except (OSError, json.JSONDecodeError):
            existing_payload = None
    try:
        upsert_terminal_report_history_payloads(
            path=path,
            existing_payload=existing_payload,
            incoming_payload=payload,
            report_names=_DISCOVERY_REPORT_HISTORY_NAMES,
            history_dir_name=DISCOVERY_REPORT_HISTORY_DIR_NAME,
            file_stem="source-discovery-report",
        )
    except OSError:
        pass


def _write_json_payload_atomic(
    path: Path,
    payload: Any,
    *,
    policy: str = _WRITE_POLICY_REQUIRED,
) -> bool:
    path = Path(path)
    if is_source_registry_write_path(path):
        ensure_source_registry_writes_allowed(path.parent)
    target = _gzip_path_for(path) if _uses_gzip_storage(path) else path
    path.parent.mkdir(parents=True, exist_ok=True)
    ensure_data_dir(path.parent)
    # Use a unique temp file per write to avoid collisions across threads/processes.
    tmp = target.with_suffix(target.suffix + f".{os.getpid()}.{time.time_ns()}.tmp")
    try:
        serialization_started_at = time.perf_counter()
        serialized = json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n"
        serialization_duration_ms = duration_ms(serialization_started_at)
        uncompressed_size_bytes = len(serialized.encode("utf-8"))
        if target.suffix == ".gz":
            with gzip.open(tmp, mode="wt", encoding="utf-8") as handle:
                handle.write(serialized)
        else:
            # newline="\n" is load-bearing: the default newline=None applies
            # os.linesep translation, so on Windows every plain JSON write here
            # produced CRLF -- including the committed data/defaults seed
            # registries. The tree is LF-only (.gitattributes `* text=auto
            # eol=lf`) and git normalizes CRLF away when diffing, so the drift
            # left `git status` clean while the worktree EOL guardrail failed.
            tmp.write_text(serialized, encoding="utf-8", newline="\n")
        _fsync_file(tmp)
        try:
            compressed_size_bytes = tmp.stat().st_size
        except OSError:
            compressed_size_bytes = uncompressed_size_bytes
        replace_started_at = time.perf_counter()
        replaced = source_registry_io_paths._replace_path_with_retry(tmp, target, policy=policy)
        if replaced:
            _fsync_parent_dir(target)
        record_json_write(
            path=path,
            target=target,
            storage_kind="gzip" if target.suffix == ".gz" else "json",
            serialization_duration_ms=serialization_duration_ms,
            atomic_replace_duration_ms=duration_ms(replace_started_at),
            compressed_size_bytes=compressed_size_bytes,
            uncompressed_size_bytes=uncompressed_size_bytes,
            replaced=replaced,
            data_dir=_storage_metrics_data_dir_for(path),
        )
        if replaced and target.suffix == ".gz" and path.suffix != ".gz":
            _remove_stale_plain_json_storage_file(path)
        return replaced
    finally:
        try:
            if tmp.exists():
                tmp.unlink()
        except OSError:
            pass


def quarantine_registry_storage(path: Path, *, reason: str = "") -> dict[str, Any]:
    """Move an unreadable registry's files (base + journal) into a quarantine folder.

    Preserves the bytes for repair instead of letting the default-seeding path
    overwrite them. Raises OSError if a move fails, so the caller can refuse to reseed
    rather than destroy the only copy.
    """
    registry_path = Path(path)
    ensure_source_registry_writes_allowed(registry_path.parent)
    quarantine_dir = registry_path.parent / _REGISTRY_QUARANTINE_DIR_NAME
    stamp = time.strftime("%Y%m%dT%H%M%S", time.gmtime()) + f".{os.getpid()}"
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    moved: list[dict[str, str]] = []
    # The lean metadata sidecar describes the *active* bucket, and one file is
    # shared by both entrypoints. A corrupt pending file must not take it away:
    # the next save regenerates it, but a save that then fails would leave a
    # healthy active bucket without its metadata.
    metadata_path = (
        _registry_metadata_path_for(registry_path)
        if _storage_base_name(registry_path) == "source-registry-active.json"
        else None
    )
    for candidate in (
        *_json_storage_candidates(registry_path),
        _json_journal_path_for(registry_path),
        *([metadata_path] if metadata_path is not None else []),
    ):
        if not candidate.exists():
            continue
        target = quarantine_dir / f"{candidate.name}.{stamp}"
        os.replace(candidate, target)
        moved.append({"source": str(candidate), "target": str(target)})
    return {"reason": reason, "quarantineDir": str(quarantine_dir), "quarantined": moved}


def _remove_stale_plain_json_storage_file(path: Path) -> None:
    """Remove the legacy plain JSON copy after gzip-backed storage is written."""
    if not _uses_gzip_storage(path):
        return
    plain_path = Path(path)
    if plain_path.suffix == ".gz":
        plain_path = plain_path.with_suffix("")
    compressed_path = _gzip_path_for(plain_path)
    if plain_path == compressed_path or not plain_path.exists():
        return
    try:
        plain_path.unlink()
    except OSError:
        pass


def _json_payload_matches_existing(
    path: Path, payload: Any, *, existing_payload: Any = _UNSET
) -> bool:
    if existing_payload is not _UNSET and isinstance(payload, (list, dict)):
        if isinstance(payload, list):
            return bool(existing_payload == _json_journal_image_payload(payload))
        return bool(existing_payload == dict(payload))
    if not _uses_json_journal(path):
        return _canonical_json_payload_matches_existing(
            path, payload, existing_payload=existing_payload
        )
    if isinstance(payload, list):
        if not any(candidate.exists() for candidate in _json_storage_candidates(path)) and not (
            _json_journal_path_for(path).exists()
        ):
            return False
        return bool(load_json_array(path, []) == _json_journal_image_payload(payload))
    if isinstance(payload, dict):
        if not any(candidate.exists() for candidate in _json_storage_candidates(path)) and not (
            _json_journal_path_for(path).exists()
        ):
            return False
        return bool(load_json_object(path, {}) == dict(payload))
    target = _gzip_path_for(path) if _uses_gzip_storage(path) else path
    if not target.exists():
        return False
    return bool(_load_json_payload_from_file(target) == payload)


def _canonical_json_payload_matches_existing(
    path: Path, payload: Any, *, existing_payload: Any = _UNSET
) -> bool:
    if existing_payload is not _UNSET:
        return bool(existing_payload == _json_journal_image_payload(payload))
    existing = next(
        (candidate for candidate in _json_storage_candidates(path) if candidate.exists()),
        None,
    )
    if existing is None:
        return False
    try:
        return bool(_load_json_payload_from_file(existing) == _json_journal_image_payload(payload))
    except (OSError, json.JSONDecodeError):
        return False


def save_json_atomic(
    path: Path,
    payload: Any,
    *,
    existing_payload: Any = _UNSET,
    journal_base_payload: Any = _UNSET,
) -> None:
    path = Path(path)
    if is_source_registry_write_path(path):
        ensure_source_registry_writes_allowed(path.parent)
    _capture_write(path, payload)
    if _is_runtime_evidence_file(path):
        if _canonical_json_payload_matches_existing(
            path, payload, existing_payload=existing_payload
        ):
            return
        _snapshot_discovery_report_history(path, payload)
        _write_json_payload_atomic(path, _json_journal_image_payload(payload))
        return
    if not _uses_json_journal(path):
        if _canonical_json_payload_matches_existing(
            path, payload, existing_payload=existing_payload
        ):
            return
        _write_json_payload_atomic(path, _json_journal_image_payload(payload))
        return
    if _json_payload_matches_existing(path, payload, existing_payload=existing_payload):
        if _uses_gzip_storage(path) and _gzip_path_for(path).exists():
            _remove_stale_plain_json_storage_file(path)
        return
    journal_payload = _json_journal_image_payload(payload)
    base_payload = None if journal_base_payload is _UNSET else journal_base_payload
    if (
        _is_lean_registry_entrypoint(path)
        and isinstance(journal_payload, list)
        and all(isinstance(row, dict) for row in journal_payload)
    ):
        core_rows, metadata_map = _prepare_lean_registry_rows_for_write(path, journal_payload)
        source_registry_io_journal._append_json_journal_record(
            path, journal_payload, base_payload=base_payload
        )
        _write_json_payload_atomic(path, core_rows)
        metadata_path = _registry_metadata_path_for(path)
        if metadata_path is not None:
            _write_json_payload_atomic(
                metadata_path,
                metadata_map,
                policy=_WRITE_POLICY_BEST_EFFORT,
            )
        _compact_json_journal_if_needed(path, journal_payload)
        return
    source_registry_io_journal._append_json_journal_record(
        path, journal_payload, base_payload=base_payload
    )
    _write_json_payload_atomic(path, journal_payload)
    _compact_json_journal_if_needed(path, journal_payload)


def _existing_registry_core_rows(path: Path) -> list[Any] | None:
    for candidate in _json_storage_candidates(path):
        if candidate.exists():
            payload = _load_json_payload_from_file(candidate)
            return payload if isinstance(payload, list) else None
    return None


def _replace_journal_for_metadata_change(
    path: Path,
    payload: list[dict[str, Any]],
) -> None:
    journal_path = _json_journal_path_for(path)
    if not journal_path.exists():
        return
    source_registry_io_journal._write_text_atomic(
        journal_path,
        _registry_journal_record_text(path, payload, base_payload=payload),
        policy=_WRITE_POLICY_REQUIRED,
    )


def _registry_snapshot_value(
    snapshot: Mapping[str, Mapping[str, Any]] | None, bucket: str, key: str
) -> tuple[Any, bool]:
    entry = (snapshot or {}).get(bucket)
    if isinstance(entry, Mapping) and key in entry:
        return entry[key], True
    return None, False


def _rejected_save_kwargs(
    snapshot: Mapping[str, Mapping[str, Any]] | None,
) -> dict[str, Any]:
    existing, has_existing = _registry_snapshot_value(snapshot, "rejected", "loaded_payload")
    base, has_base = _registry_snapshot_value(snapshot, "rejected", "base_payload")
    status, _ = _registry_snapshot_value(snapshot, "rejected", "status")
    kwargs: dict[str, Any] = {}
    if has_existing and status != "absent":
        kwargs["existing_payload"] = existing
    if has_base and status != "absent":
        kwargs["journal_base_payload"] = base
    return kwargs


def _existing_lean_registry_core(
    snapshot: Mapping[str, Mapping[str, Any]] | None, bucket: str, path: Path
) -> list[Any] | None:
    existing, has_raw = _registry_snapshot_value(snapshot, bucket, "raw_rows")
    if not has_raw:
        return _existing_registry_core_rows(path)
    if isinstance(existing, list):
        return existing
    return None


def _state_payload_rows(rows: Any) -> list[dict[str, Any]]:
    return [dict(row) for row in list(rows or []) if isinstance(row, dict)]


def save_registry_state_atomic(
    active_path: Path,
    pending_path: Path,
    rejected_path: Path,
    state: dict[str, list[dict[str, Any]]],
    *,
    storage_snapshot: Mapping[str, Mapping[str, Any]] | None = None,
    metadata_cache: dict[str, tuple[dict[str, Any], str]] | None = None,
) -> None:
    for registry_path in (active_path, pending_path, rejected_path):
        ensure_source_registry_writes_allowed(Path(registry_path).parent)
    active_payload = _state_payload_rows(state.get("active"))
    pending_payload = _state_payload_rows(state.get("pending"))
    rejected_payload = _state_payload_rows(state.get("rejected"))
    _capture_write(active_path, active_payload)
    _capture_write(pending_path, pending_payload)
    _capture_write(rejected_path, rejected_payload)
    rejected_kwargs = _rejected_save_kwargs(storage_snapshot)

    if not (
        _is_lean_registry_entrypoint(active_path) and _is_lean_registry_entrypoint(pending_path)
    ):
        save_json_atomic(active_path, active_payload)
        save_json_atomic(pending_path, pending_payload)
        save_json_atomic(rejected_path, rejected_payload, **rejected_kwargs)
        return
    active_core, pending_core, metadata_map = _prepare_lean_registry_rows_for_batch_write(
        active_payload,
        pending_payload,
    )
    existing_active_core = _existing_lean_registry_core(storage_snapshot, "active", active_path)
    existing_pending_core = _existing_lean_registry_core(storage_snapshot, "pending", pending_path)
    active_base, has_active_base = _registry_snapshot_value(
        storage_snapshot, "active", "base_payload"
    )
    pending_base, has_pending_base = _registry_snapshot_value(
        storage_snapshot, "pending", "base_payload"
    )
    if existing_active_core == active_core and existing_pending_core == pending_core:
        # Metadata-only edits (such as sheet cleanup) leave both lean cores
        # byte-equivalent. Write the shared sidecar first so a failed write
        # leaves the old journal and old state intact, then replace any stale
        # journal with a valid no-op delta against the new base.
        metadata_path = _registry_metadata_path_for(active_path)
        if metadata_path is not None:
            metadata_saved = bool(
                _write_json_payload_atomic(
                    metadata_path,
                    metadata_map,
                    policy=_WRITE_POLICY_BEST_EFFORT,
                )
            )
            if not metadata_saved:
                raise OSError("cannot save source registry metadata sidecar")
            _replace_journal_for_metadata_change(active_path, active_payload)
            _replace_journal_for_metadata_change(pending_path, pending_payload)
            save_json_atomic(rejected_path, rejected_payload, **rejected_kwargs)
            return
    shared_metadata_cache = metadata_cache if metadata_cache is not None else {}
    source_registry_io_journal._append_json_journal_record(
        active_path,
        active_payload,
        base_payload=active_base if has_active_base else None,
        metadata_cache=shared_metadata_cache,
    )
    source_registry_io_journal._append_json_journal_record(
        pending_path,
        pending_payload,
        base_payload=pending_base if has_pending_base else None,
        metadata_cache=shared_metadata_cache,
    )
    _write_json_payload_atomic(active_path, active_core)
    _write_json_payload_atomic(pending_path, pending_core)
    metadata_path = _registry_metadata_path_for(active_path)
    metadata_written = True
    if metadata_path is not None:
        metadata_written = bool(
            _write_json_payload_atomic(
                metadata_path,
                metadata_map,
                policy=_WRITE_POLICY_BEST_EFFORT,
            )
        )
    for path, payload in ((active_path, active_payload), (pending_path, pending_payload)):
        _compact_json_journal_if_needed(
            path,
            payload,
            base_payload=payload if metadata_written else None,
            metadata_cache=shared_metadata_cache,
        )
    save_json_atomic(rejected_path, rejected_payload, **rejected_kwargs)
