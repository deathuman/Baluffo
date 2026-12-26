"""JSON IO and path defaults for source registry files (thin coordinator).

AI boundary owns: source registry file locations, JSON/JSONL persistence, backups, and storage
metric recording; the public re-export surface stays here.
AI boundary implement in: this coordinator re-exports the implementation leaves (paths, load,
journal, save); path construction lives in ``source_registry_io_paths``.
AI boundary search before contracts: source registry policy, source sync modules, bridge registry routes, and registry IO tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused source registry IO tests.
"""

from __future__ import annotations

import os as os
from pathlib import Path
from typing import Any

from src import source_registry_io_paths as _paths_mod
from src.source_registry_io_journal import (
    _append_json_journal_record as _append_json_journal_record,
)
from src.source_registry_io_journal import (
    _compact_json_journal_if_needed as _compact_json_journal_if_needed,
)
from src.source_registry_io_journal import (
    _json_journal_path_for as _json_journal_path_for,
)
from src.source_registry_io_journal import (
    _json_journal_payload_hash as _json_journal_payload_hash,
)
from src.source_registry_io_journal import (
    _json_journal_record_text as _json_journal_record_text,
)
from src.source_registry_io_journal import (
    _registry_journal_repair_payload as _registry_journal_repair_payload,
)
from src.source_registry_io_journal import (
    _write_text_atomic as _write_text_atomic,
)
from src.source_registry_io_journal import (
    cleanup_runtime_evidence_journals as _cleanup_runtime_evidence_journals,
)
from src.source_registry_io_journal import (
    compact_registry_journals as _compact_registry_journals,
)
from src.source_registry_io_load import (
    REGISTRY_ABSENT_READ_STATUS as REGISTRY_ABSENT_READ_STATUS,
)
from src.source_registry_io_load import (
    REGISTRY_CORRUPT_READ_STATUSES as REGISTRY_CORRUPT_READ_STATUSES,
)
from src.source_registry_io_load import (
    SourceRegistryCorruptError as SourceRegistryCorruptError,
)
from src.source_registry_io_load import (
    _load_json_array_from_file as _load_json_array_from_file,
)
from src.source_registry_io_load import (
    _load_json_array_from_storage as _load_json_array_from_storage,
)
from src.source_registry_io_load import (
    _load_json_journal_latest_payload as _load_json_journal_latest_payload,
)
from src.source_registry_io_load import (
    _load_json_object_from_storage as _load_json_object_from_storage,
)
from src.source_registry_io_load import (
    load_json_array as load_json_array,
)
from src.source_registry_io_load import (
    load_json_array_with_status as load_json_array_with_status,
)
from src.source_registry_io_load import (
    load_json_object as load_json_object,
)
from src.source_registry_io_load import (
    load_runtime_evidence as load_runtime_evidence,
)
from src.source_registry_io_load import (
    load_runtime_evidence_array as load_runtime_evidence_array,
)
from src.source_registry_io_load import (
    summarize_json_array_storage as summarize_json_array_storage,
)
from src.source_registry_io_paths import (
    _JSON_JOURNAL_COMPACT_MAX_BYTES as _JSON_JOURNAL_COMPACT_MAX_BYTES,
)
from src.source_registry_io_paths import (
    _JSON_JOURNAL_HARD_MAX_BYTES as _JSON_JOURNAL_HARD_MAX_BYTES,
)
from src.source_registry_io_paths import (
    _WRITE_POLICY_REQUIRED as _WRITE_POLICY_REQUIRED,
)
from src.source_registry_io_paths import (
    _WRITE_RETRY_ATTEMPTS as _WRITE_RETRY_ATTEMPTS,
)
from src.source_registry_io_paths import (
    _WRITE_RETRY_BACKOFF_BASE_S as _WRITE_RETRY_BACKOFF_BASE_S,
)
from src.source_registry_io_paths import (
    _finish_write_failure as _finish_write_failure,
)
from src.source_registry_io_paths import (
    _json_storage_candidates as _json_storage_candidates,
)
from src.source_registry_io_paths import (
    _registry_metadata_path_for as _registry_metadata_path_for,
)
from src.source_registry_io_paths import (
    _replace_path_with_retry as _replace_path_with_retry,
)
from src.source_registry_io_paths import (
    ensure_data_dir as _ensure_data_dir,
)
from src.source_registry_io_paths import (
    registry_seed_path_for as registry_seed_path_for,
)
from src.source_registry_io_paths import (
    source_registry_bucket_paths as source_registry_bucket_paths,
)
from src.source_registry_io_save import (
    _write_json_payload_atomic as _write_json_payload_atomic,
)
from src.source_registry_io_save import (
    quarantine_registry_storage as quarantine_registry_storage,
)
from src.source_registry_io_save import (
    save_json_atomic as save_json_atomic,
)
from src.source_registry_io_save import (
    save_registry_state_atomic as save_registry_state_atomic,
)

_PATHS = _paths_mod.source_registry_paths()
ACTIVE_PATH = _PATHS.active_path
ACTIVE_SEED_PATH = _PATHS.active_seed_path
APPROVAL_STATE_PATH = _PATHS.approval_state_path
DATA_DIR = _PATHS.data_dir
DEFAULTS_DIR = _PATHS.defaults_dir
DISCOVERY_CANDIDATES_PATH = _PATHS.discovery_candidates_path
DISCOVERY_REPORT_PATH = _PATHS.discovery_report_path
M5_STRATEGIC_BACKLOG_PATH = _PATHS.m5_strategic_backlog_path
PENDING_PATH = _PATHS.pending_path
PENDING_SEED_PATH = _PATHS.pending_seed_path
REJECTED_PATH = _PATHS.rejected_path
TOMBSTONES_PATH = _PATHS.tombstones_path
URL_PATCH_MANIFEST_PATH = _PATHS.url_patch_manifest_path


def ensure_data_dir(data_dir: Path | str | None = None) -> None:
    _ensure_data_dir(DATA_DIR if data_dir is None else data_dir)


def cleanup_runtime_evidence_journals(data_dir: Path | None = None) -> dict[str, Any]:
    return _cleanup_runtime_evidence_journals(DATA_DIR if data_dir is None else data_dir)


def compact_registry_journals(data_dir: Path | None = None) -> dict[str, Any]:
    return _compact_registry_journals(DATA_DIR if data_dir is None else data_dir)


def registry_storage_files(data_dir: Path | str) -> list[Path]:
    """Return existing registry storage files under ``data_dir`` for backup/restore."""
    active, pending, rejected = source_registry_bucket_paths(data_dir)
    candidates: list[Path] = []
    for path in (active, pending, rejected):
        candidates.extend(_json_storage_candidates(path))
        candidates.append(_json_journal_path_for(path))
    metadata = _registry_metadata_path_for(active)
    if metadata is not None:
        candidates.extend(_json_storage_candidates(metadata))
    files: list[Path] = []
    for candidate in dict.fromkeys(candidates):
        if candidate.is_file():
            files.append(candidate)
    return files
