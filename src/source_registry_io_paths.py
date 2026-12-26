"""Source registry paths, lean row shaping, and write-retry foundations.

AI boundary owns: paths derived from the effective data root, storage-format classification
(gzip / journal / lean registry), lean-registry row shaping, and the atomic-write retry engine.
AI boundary implement in: this base leaf for storage foundations; loaders live in
``source_registry_io_load.py`` and the journal subsystem in ``source_registry_io_journal.py``.
AI boundary seam: ``source_registry_paths`` is the single path construction rule; environment
overrides resolve from the effective root at import, configured roots are passed explicitly.
"""

from __future__ import annotations

import inspect
import os
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from src.baluffo_config import get_storage_defaults

_STORAGE_DEFAULTS = get_storage_defaults()
_DEFAULT_DATA_DIR = _STORAGE_DEFAULTS["data_dir"]


@dataclass(frozen=True)
class SourceRegistryPaths:
    data_dir: Path
    defaults_dir: Path
    active_path: Path
    pending_path: Path
    active_seed_path: Path
    pending_seed_path: Path
    rejected_path: Path
    discovery_report_path: Path
    discovery_candidates_path: Path
    m5_strategic_backlog_path: Path
    url_patch_manifest_path: Path
    approval_state_path: Path
    tombstones_path: Path


def effective_data_dir(data_dir: Path | str | None = None) -> Path:
    raw = data_dir if data_dir is not None else os.getenv("BALUFFO_DATA_DIR") or _DEFAULT_DATA_DIR
    return Path(raw).expanduser().resolve()


def source_registry_paths(data_dir: Path | str | None = None) -> SourceRegistryPaths:
    """Build every registry path from one effective data root."""
    root = effective_data_dir(data_dir)
    defaults = root / "defaults"
    return SourceRegistryPaths(
        data_dir=root,
        defaults_dir=defaults,
        active_path=root / "source-registry-active.json",
        pending_path=root / "source-registry-pending.json",
        active_seed_path=defaults / "source-registry-active.seed.json",
        pending_seed_path=defaults / "source-registry-pending.seed.json",
        rejected_path=root / "source-registry-rejected.json",
        discovery_report_path=root / "source-discovery-report.json",
        discovery_candidates_path=root / "source-discovery-candidates.json",
        m5_strategic_backlog_path=root / "m5-strategic-backlog.json",
        url_patch_manifest_path=root / "url-patch-manifest.json",
        approval_state_path=root / "source-approval-state.json",
        tombstones_path=root / "source-registry-tombstones.json",
    )


_PATH_ATTRS = (
    ("DATA_DIR", "data_dir"),
    ("DEFAULTS_DIR", "defaults_dir"),
    ("ACTIVE_PATH", "active_path"),
    ("PENDING_PATH", "pending_path"),
    ("ACTIVE_SEED_PATH", "active_seed_path"),
    ("PENDING_SEED_PATH", "pending_seed_path"),
    ("REJECTED_PATH", "rejected_path"),
    ("DISCOVERY_REPORT_PATH", "discovery_report_path"),
    ("DISCOVERY_CANDIDATES_PATH", "discovery_candidates_path"),
    ("M5_STRATEGIC_BACKLOG_PATH", "m5_strategic_backlog_path"),
    ("URL_PATCH_MANIFEST_PATH", "url_patch_manifest_path"),
    ("APPROVAL_STATE_PATH", "approval_state_path"),
    ("TOMBSTONES_PATH", "tombstones_path"),
)


def bind_source_registry_paths(
    module: Any, data_dir: Path | str | None = None
) -> SourceRegistryPaths:
    """Bind one module's registry path attributes from the shared builder."""
    paths = source_registry_paths(data_dir)
    for attr_name, field_name in _PATH_ATTRS:
        setattr(module, attr_name, getattr(paths, field_name))
    return paths


_PATHS = source_registry_paths()
DATA_DIR = _PATHS.data_dir
DEFAULTS_DIR = _PATHS.defaults_dir
ACTIVE_PATH = _PATHS.active_path
PENDING_PATH = _PATHS.pending_path
ACTIVE_SEED_PATH = _PATHS.active_seed_path
PENDING_SEED_PATH = _PATHS.pending_seed_path
REJECTED_PATH = _PATHS.rejected_path
DISCOVERY_REPORT_PATH = _PATHS.discovery_report_path
DISCOVERY_CANDIDATES_PATH = _PATHS.discovery_candidates_path
M5_STRATEGIC_BACKLOG_PATH = _PATHS.m5_strategic_backlog_path
URL_PATCH_MANIFEST_PATH = _PATHS.url_patch_manifest_path
APPROVAL_STATE_PATH = _PATHS.approval_state_path
TOMBSTONES_PATH = _PATHS.tombstones_path

_REGISTRY_SEED_NAMES = {
    "source-registry-active.json": "source-registry-active.seed.json",
    "source-registry-pending.json": "source-registry-pending.seed.json",
}


def callable_accepts_kwarg(fn: Callable[..., Any], name: str) -> bool:
    try:
        parameters = inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return False
    if name in parameters:
        return True
    return any(parameter.kind == inspect.Parameter.VAR_KEYWORD for parameter in parameters.values())


_LEAN_REGISTRY_ENTRYPOINT_NAMES = {
    "source-registry-active.json",
    "source-registry-pending.json",
}

_GZIP_REGISTRY_NAMES = {
    "source-registry-active.json",
    "source-registry-pending.json",
    "source-registry-rejected.json",
    "source-registry-tombstones.json",
    "source-registry-metadata.json",
    # A failed reconciliation's retry entry can carry hundreds of cap-deferred
    # candidates; gzip keeps the queue small without changing a stored row.
    "source-registry-reconcile-retry.json",
}

_JSON_JOURNAL_SCHEMA_VERSION = 1
_JSON_JOURNAL_DELTA_SCHEMA_VERSION = 2
_JSON_JOURNAL_COMPACT_MAX_BYTES = 1_048_576
_JSON_JOURNAL_HARD_MAX_BYTES = _JSON_JOURNAL_COMPACT_MAX_BYTES * 4
_WRITE_POLICY_REQUIRED = "required"
_WRITE_POLICY_BEST_EFFORT = "best_effort"
_WRITE_RETRY_ATTEMPTS = 18
_WRITE_RETRY_BACKOFF_BASE_S = 0.012

# Files that must never use load_json_array; they are runtime evidence artifacts
# that should be read via load_runtime_evidence or load_runtime_evidence_array.
_RUNTIME_EVIDENCE_FILE_NAMES = {
    "admin-active-task-snapshot.json",
    "jobs-fetch-report.json",
    "jobs-fetch-tasks.json",
    "source-discovery-candidates.json",
    "source-discovery-report.json",
    "sync-live-task.json",
}

_REGISTRY_JOURNAL_FILE_NAMES = {
    "source-registry-active.json",
    "source-registry-pending.json",
    "source-registry-rejected.json",
    "source-registry-tombstones.json",
}

_RUNTIME_EVIDENCE_JOURNAL_QUARANTINE_DIR = "runtime-evidence-journal-quarantine"


def ensure_data_dir(data_dir: Path | str | None = None) -> None:
    effective_data_dir(data_dir).mkdir(parents=True, exist_ok=True)


def _storage_base_name(path: Path) -> str:
    return Path(path).name.removesuffix(".gz")


def _is_runtime_evidence_file(path: Path) -> bool:
    return _storage_base_name(Path(path)) in _RUNTIME_EVIDENCE_FILE_NAMES


def _uses_json_journal(path: Path) -> bool:
    return _storage_base_name(Path(path)) in _REGISTRY_JOURNAL_FILE_NAMES


def _uses_gzip_storage(path: Path) -> bool:
    return _storage_base_name(path) in _GZIP_REGISTRY_NAMES


def _gzip_path_for(path: Path) -> Path:
    return path if path.suffix == ".gz" else path.with_name(path.name + ".gz")


def _json_storage_candidates(path: Path) -> list[Path]:
    path = Path(path)
    if not _uses_gzip_storage(path):
        return [path]
    compressed = _gzip_path_for(path)
    if compressed == path:
        return [path, path.with_suffix("")]
    return [compressed, path]


def registry_seed_path_for(path: Path) -> Path | None:
    seed_name = _REGISTRY_SEED_NAMES.get(_storage_base_name(Path(path)))
    if seed_name is None:
        return None
    return Path(path).parent / "defaults" / seed_name


_LEAN_REGISTRY_CORE_FIELDS = (
    "id",
    "name",
    "adapter",
    "studio",
    "registryState",
    "pendingReason",
    "stateChangedAt",
    "stateChangedBy",
    "lastPromotedAt",
    "lastDemotedAt",
)


def _is_lean_registry_entrypoint(path: Path) -> bool:
    return _storage_base_name(Path(path)) in _LEAN_REGISTRY_ENTRYPOINT_NAMES


def _registry_metadata_path_for(path: Path) -> Path | None:
    if not _is_lean_registry_entrypoint(path):
        return None
    return Path(path).with_name("source-registry-metadata.json.gz")


def _registry_counterpart_path(path: Path) -> Path | None:
    base_name = _storage_base_name(Path(path))
    if base_name == "source-registry-active.json":
        return Path(path).with_name("source-registry-pending.json")
    if base_name == "source-registry-pending.json":
        return Path(path).with_name("source-registry-active.json")
    return None


def source_registry_bucket_paths(
    data_dir: Path | str,
) -> tuple[Path, Path, Path]:
    """Active, pending, and rejected registry entrypoints under ``data_dir``."""
    paths = source_registry_paths(data_dir)
    return paths.active_path, paths.pending_path, paths.rejected_path


def _load_runtime_json_array(
    path: Path, default: list[dict[str, Any]] | None = None
) -> list[dict[str, Any]]:
    from src import source_registry_io_load

    return source_registry_io_load.load_json_array(path, default)


def _lean_registry_core_row(row: dict[str, Any]) -> dict[str, Any]:
    return {key: row[key] for key in _LEAN_REGISTRY_CORE_FIELDS if key in row}


def _lean_registry_sparse_row(row: dict[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in row.items() if key not in _LEAN_REGISTRY_CORE_FIELDS}


def _lean_registry_metadata_map(rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    metadata: dict[str, dict[str, Any]] = {}
    for row in rows:
        source_id = str(row.get("id") or "").strip()
        if not source_id:
            continue
        sparse = _lean_registry_sparse_row(row)
        if sparse:
            metadata[source_id] = sparse
    return metadata


def _merge_lean_registry_rows(
    rows: list[dict[str, Any]], metadata_map: dict[str, Any]
) -> list[dict[str, Any]]:
    merged: list[dict[str, Any]] = []
    for row in rows:
        merged_row = dict(row)
        source_id = str(merged_row.get("id") or "").strip()
        metadata = metadata_map.get(source_id)
        if source_id and isinstance(metadata, dict):
            for key, value in metadata.items():
                if key not in _LEAN_REGISTRY_CORE_FIELDS:
                    merged_row[key] = value
        merged.append(merged_row)
    return merged


def _prepare_lean_registry_rows_for_write(
    path: Path, payload: list[dict[str, Any]]
) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]]]:
    full_merged_rows: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for row in payload:
        row_copy = dict(row)
        source_id = str(row_copy.get("id") or "").strip()
        if not source_id:
            raise ValueError("registry rows must include a source id")
        if source_id in seen_ids:
            raise ValueError(f"duplicate registry source id in payload: {source_id}")
        seen_ids.add(source_id)
        full_merged_rows.append(row_copy)
    counterpart_path = _registry_counterpart_path(path)
    counterpart_rows = _load_runtime_json_array(counterpart_path, []) if counterpart_path else []
    combined_rows = full_merged_rows + counterpart_rows
    combined_by_id: dict[str, dict[str, Any]] = {}
    for row in combined_rows:
        source_id = str(row.get("id") or "").strip()
        if not source_id:
            raise ValueError("registry rows must include a source id")
        if source_id in combined_by_id:
            raise ValueError(f"duplicate registry source id across active and pending: {source_id}")
        combined_by_id[source_id] = dict(row)
    return (
        [_lean_registry_core_row(row) for row in full_merged_rows],
        _lean_registry_metadata_map(list(combined_by_id.values())),
    )


def _prepare_lean_registry_rows_for_batch_write(
    active_payload: list[dict[str, Any]], pending_payload: list[dict[str, Any]]
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, dict[str, Any]]]:
    combined_by_id: dict[str, dict[str, Any]] = {}
    for scope, payload in (("active", active_payload), ("pending", pending_payload)):
        seen_ids: set[str] = set()
        for row in payload:
            row_copy = dict(row)
            source_id = str(row_copy.get("id") or "").strip()
            if not source_id:
                raise ValueError("registry rows must include a source id")
            if source_id in seen_ids:
                raise ValueError(f"duplicate registry source id in {scope} payload: {source_id}")
            if source_id in combined_by_id:
                raise ValueError(
                    f"duplicate registry source id across active and pending: {source_id}"
                )
            seen_ids.add(source_id)
            combined_by_id[source_id] = row_copy
    return (
        [_lean_registry_core_row(row) for row in active_payload],
        [_lean_registry_core_row(row) for row in pending_payload],
        _lean_registry_metadata_map(list(combined_by_id.values())),
    )


def _sleep_after_write_failure(attempt: int) -> None:
    time.sleep(_WRITE_RETRY_BACKOFF_BASE_S * (attempt + 1))


def _finish_write_failure(error: OSError, policy: str) -> bool:
    if policy == _WRITE_POLICY_BEST_EFFORT:
        return False
    raise error


def _run_write_with_retries(operation, *, policy: str = _WRITE_POLICY_REQUIRED) -> bool:
    last_error: OSError | None = None
    for attempt in range(_WRITE_RETRY_ATTEMPTS):
        try:
            operation()
            return True
        except OSError as exc:
            last_error = exc
            _sleep_after_write_failure(attempt)
    if last_error is None:
        return True
    return _finish_write_failure(last_error, policy)


def _fsync_file(path: Path) -> None:
    """Flush a written temp file to disk before it is renamed over the target.

    ``os.replace`` is atomic for visibility, not durability: a power loss after the
    rename can leave the new name pointing at unwritten blocks. The registry exports
    and its journal are recovery evidence, so their bytes reach the disk first.
    """
    try:
        handle = open(path, "rb")
    except OSError:
        return
    try:
        os.fsync(handle.fileno())
    except OSError:
        return
    finally:
        handle.close()


def _fsync_parent_dir(path: Path) -> None:
    """Persist the directory entry the rename created (where the OS supports it)."""
    if os.name == "nt":
        return
    try:
        fd = os.open(str(Path(path).parent), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        return
    finally:
        os.close(fd)


def _replace_path_with_retry(
    tmp: Path,
    target: Path,
    *,
    policy: str = _WRITE_POLICY_REQUIRED,
    allow_target_unlink: bool = True,
) -> bool:
    """Atomically replace ``target``, with a move-aside fallback on Windows locks.

    ``allow_target_unlink`` keeps its name for its callers, but the fallback no longer
    unlinks the target: it moves it aside first and restores it if the replacement
    still fails. The old unlink-then-replace could leave the registry with no file.
    """
    last_error: OSError | None = None
    for attempt in range(_WRITE_RETRY_ATTEMPTS):
        try:
            os.replace(tmp, target)
            return True
        except OSError as exc:
            last_error = exc
            _sleep_after_write_failure(attempt)
    if (
        last_error is not None
        and policy == _WRITE_POLICY_REQUIRED
        and target.exists()
        and allow_target_unlink
    ):
        backup = target.with_name(f"{target.name}.{os.getpid()}.{time.time_ns()}.bak")
        try:
            os.replace(target, backup)
        except OSError as exc:
            last_error = exc
        else:
            try:
                os.replace(tmp, target)
                try:
                    backup.unlink()
                except OSError:
                    pass
                return True
            except OSError as exc:
                last_error = exc
                try:
                    os.replace(backup, target)
                except OSError:
                    pass
    if last_error is None:
        return True
    return _finish_write_failure(last_error, policy)


def _storage_metrics_data_dir_for(path: Path) -> Path:
    return Path(path).expanduser().resolve().parent
