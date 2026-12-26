"""Registry service for source registry operations.

This module provides RegistryService for managing active/pending/rejected
source registry state.

AI boundary owns: bridge-owned source registry state operations, summaries, and auto-sync coordination.
AI boundary implement in: this file for registry service orchestration; row/table formatting stays in route/source-table helpers.
AI boundary search before contracts: registry routes, post admin routes, source registry IO, and frontend registry callers.
AI boundary verify: `npm run lint:repo-guardrails` plus focused registry service tests.
"""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from hashlib import sha256
from pathlib import Path
from typing import Any, cast

from src.bridge import registry_tombstones as registry_tombstones_module
from src.bridge.registry_conflicts import apply_registry_conflict_safe_demotions
from src.bridge.registry_source_table import compact_registry_source_table_row
from src.bridge.registry_tombstones import filter_tombstoned_rows
from src.bridge.registry_tombstones import load_tombstones as load_registry_tombstones
from src.bridge.registry_tombstones import normalize_tombstones as normalize_registry_tombstones
from src.bridge.registry_tombstones import save_tombstones as save_registry_tombstones
from src.bridge.source_quality import (
    SOURCE_QUALITY_FILENAME,
    apply_source_quality_to_registry_row,
    load_source_quality_payload,
    source_quality_lookup_index,
)
from src.bridge.storage_health import (
    get_storage_store,
)
from src.bridge.storage_health import (
    record_storage_diagnostic as default_record_storage_diagnostic,
)
from src.shared.coerce import as_text
from src.source_registry import (
    REGISTRY_ABSENT_READ_STATUS,
    REGISTRY_CORRUPT_READ_STATUSES,
    SourceRegistryCorruptError,
    canonicalize_registry_row,
    demote_duplicate_active_variants,
    ensure_source_id,
    hide_repeated_zero_job_pending,
    load_json_array_with_status,
    load_json_object,
    normalize_source_url,
    quarantine_registry_storage,
    save_json_atomic,
    save_registry_state_atomic,
    source_identity,
    source_url_fingerprint,
    summarize_json_array_storage,
    unique_sources,
)
from src.source_registry_io_load import _load_json_object_from_storage_checked
from src.source_registry_io_paths import _registry_metadata_path_for
from src.source_registry_pending_pool import pending_pool_counts
from src.source_registry_publish import (
    publish_state_and_export,
    repair_json_export_from_authority,
)
from src.source_registry_read_view import time_safe_demotion_protected_ids
from src.source_registry_review import (
    PendingReviewIndex,
    apply_pending_review_annotations,
    build_pending_review_index,
)
from src.source_registry_state import is_deferred_pending, is_hidden_from_default
from src.source_registry_write_lock import source_registry_write_lock
from src.storage.baluffo_store import BaluffoStoreError
from src.storage.source_registry_runtime import (
    SourceRegistryRuntimeStore,
    source_registry_state_hash,
    source_registry_tombstone_hash,
)

NormalizeManualStaticFunc = Callable[[dict[str, Any]], dict[str, Any]]
RuntimeStoreFactory = Callable[[], SourceRegistryRuntimeStore]

# A summary read costs ~0.4s on a Pi (state row plus JSON export scan) and the Ops
# summary routes repeated it on every poll. Registry writes bump `generation`, so
# that value keys an exact cache: stale counts are impossible, only re-reads are
# skipped. SQLite-authority only; the JSON-authority path stays uncached.
_SQLITE_SUMMARY_CACHE: dict[str, tuple[tuple[str, ...], dict[str, Any]]] = {}
_SQLITE_SUMMARY_CACHE_LOCK = threading.Lock()
_SQLITE_SUMMARY_CACHE_LIMIT = 8

# JSON-authority source tables rebuild the normalized registry and rerun the
# safe-demotion conflict derivation on every open (~7s on a Pi during a fetch
# run). The result is deterministic for unchanged inputs, so key a cache by the
# mtime/size signature of every input file and skip the rebuild.
_JSON_TABLE_STATE_CACHE_TTL_S = 120.0
StorageDiagnosticRecorder = Callable[..., None]

_DUPLICATE_STATE_FIELDS = {
    "id",
    "sourceId",
    "registryState",
    "candidateState",
    "transitionReason",
    "pendingReason",
    "quarantineReason",
    "quarantinedAt",
    "quarantinedBy",
    "reason",
    "stateChangedAt",
    "stateChangedBy",
    "lastPromotedAt",
    "lastDemotedAt",
    "approvedAt",
    "approvedBy",
    "liveAt",
}

_STORAGE_OPERATION_ERRORS = (
    BaluffoStoreError,
    OSError,
    RuntimeError,
    sqlite3.Error,
    TypeError,
    ValueError,
)
_DEFAULT_TOMBSTONES_PATH = Path(registry_tombstones_module.TOMBSTONES_PATH)


@dataclass(frozen=True)
class RegistryPaths:
    active: Any
    pending: Any
    rejected: Any


@dataclass
class _RegistryOperation:
    metadata_cache: dict[str, tuple[dict[str, Any], str]] = field(default_factory=dict)
    storage_caches: dict[str, dict[str, Any]] = field(default_factory=dict)
    bucket_rows: dict[str, tuple[list[dict[str, Any]], str]] = field(default_factory=dict)
    tombstones: dict[str, dict[str, Any]] | None = None
    tombstones_loaded: bool = False
    tombstones_read_failed: bool = False
    seeding_sqlite_from_json: bool = False
    seeding_tombstones_strict: bool = False
    json_tombstones: dict[str, dict[str, Any]] | None = None
    json_tombstones_loaded: bool = False
    source_state_payload: dict[str, Any] | None = None
    source_state_loaded: bool = False


class RegistryService:
    def __init__(
        self,
        *,
        paths: RegistryPaths,
        default_active: list[dict[str, Any]],
        normalize_manual_static: NormalizeManualStaticFunc,
        runtime_store_factory: RuntimeStoreFactory | None = None,
        record_storage_diagnostic: StorageDiagnosticRecorder | None = None,
    ) -> None:
        self._paths = paths
        self._data_dir = Path(paths.active).expanduser().resolve().parent
        self._default_active = [
            dict(row) for row in (default_active or []) if isinstance(row, dict)
        ]
        self._normalize_manual_static = normalize_manual_static
        self._runtime_store_factory = runtime_store_factory
        self._record_storage_diagnostic = (
            record_storage_diagnostic or default_record_storage_diagnostic
        )
        self._table_state_cache: (
            tuple[
                tuple[tuple[str, int, int], ...],
                float,
                dict[str, list[dict[str, Any]]],
            ]
            | None
        ) = None
        self._review_index_cache: tuple[str, PendingReviewIndex] | None = None
        self._json_review_index_cache: (
            tuple[tuple[tuple[str, int, int], ...], PendingReviewIndex] | None
        ) = None
        self._operation_local = threading.local()
        self._last_auto_heal_report: dict[str, Any] = {
            "autoHealed": False,
            "duplicateSourceIdCount": 0,
            "duplicates": [],
            "safeAutomation": self._empty_safe_automation_report(),
        }
        self._source_quality_cache: (
            tuple[tuple[int, int, str], dict[str, dict[str, Any]]] | None
        ) = None

    @contextmanager
    def operation(self) -> Iterator[_RegistryOperation]:
        """Share one registry read/save cache across a single logical operation."""
        stack = getattr(self._operation_local, "stack", None)
        if stack is None:
            stack = []
            self._operation_local.stack = stack
        if stack:
            yield stack[-1]
            return
        operation = _RegistryOperation()
        stack.append(operation)
        try:
            yield operation
        finally:
            stack.pop()

    def _current_operation(self) -> _RegistryOperation | None:
        stack = getattr(self._operation_local, "stack", None)
        return stack[-1] if stack else None

    def _metadata_cache(self) -> dict[str, tuple[dict[str, Any], str]] | None:
        operation = self._current_operation()
        return operation.metadata_cache if operation is not None else None

    def _storage_cache_for_path(self, path: Any) -> dict[str, Any] | None:
        operation = self._current_operation()
        if operation is None:
            return None
        key = str(Path(path).resolve())
        cache = operation.storage_caches.get(key)
        if cache is None:
            cache = {}
            operation.storage_caches[key] = cache
        return cache

    def _storage_snapshot(self) -> dict[str, dict[str, Any]] | None:
        operation = self._current_operation()
        if operation is None:
            return None
        return {
            "active": self._storage_cache_for_path(self._paths.active) or {},
            "pending": self._storage_cache_for_path(self._paths.pending) or {},
            "rejected": self._storage_cache_for_path(self._paths.rejected) or {},
        }

    def _invalidate_operation_cache(self) -> None:
        operation = self._current_operation()
        if operation is not None:
            operation.metadata_cache.clear()
            operation.storage_caches.clear()
            operation.bucket_rows.clear()
            operation.tombstones = None
            operation.tombstones_loaded = False
            operation.tombstones_read_failed = False
            operation.json_tombstones = None
            operation.json_tombstones_loaded = False
            operation.source_state_payload = None
            operation.source_state_loaded = False
        self._table_state_cache = None

    def _load_array_with_cache(
        self,
        path: Any,
        default: list[dict[str, Any]] | None = None,
        *,
        metadata_cache: dict[str, tuple[dict[str, Any], str]] | None = None,
        storage_cache: dict[str, Any] | None = None,
    ) -> tuple[list[dict[str, Any]], str]:
        effective_metadata_cache = (
            metadata_cache if metadata_cache is not None else self._metadata_cache()
        )
        effective_storage_cache = (
            storage_cache if storage_cache is not None else self._storage_cache_for_path(path)
        )
        if effective_metadata_cache is None and effective_storage_cache is None:
            return load_json_array_with_status(path, default)
        operation = self._current_operation()
        if operation is not None:
            key = str(Path(path).resolve())
            cached = operation.bucket_rows.get(key)
            if cached is not None:
                if storage_cache is not None and not storage_cache:
                    previous = operation.storage_caches.get(key)
                    if previous is not None:
                        storage_cache.update(previous)
                return [dict(row) for row in cached[0]], cached[1]
        rows, status = load_json_array_with_status(
            path,
            default,
            metadata_cache=effective_metadata_cache,
            storage_cache=effective_storage_cache,
        )
        if operation is not None:
            operation.bucket_rows[str(Path(path).resolve())] = (
                [dict(row) for row in rows],
                status,
            )
        return rows, status

    def _runtime_store(self) -> SourceRegistryRuntimeStore:
        if self._runtime_store_factory is not None:
            return self._runtime_store_factory()
        return SourceRegistryRuntimeStore(get_storage_store(self._data_dir))

    def _record_registry_diagnostic(
        self,
        code: str,
        *,
        ok: bool,
        message: str = "",
        details: dict[str, Any] | None = None,
    ) -> None:
        self._record_storage_diagnostic(
            self._data_dir,
            surface="sourceRegistry",
            code=code,
            ok=ok,
            message=message,
            details=details or {},
        )

    def _record_export_diagnostic(
        self,
        data_dir: Any = None,
        *,
        surface: str = "sourceRegistry",
        code: str = "",
        ok: bool = False,
        message: str = "",
        details: dict[str, Any] | None = None,
    ) -> None:
        del data_dir, surface
        self._record_registry_diagnostic(code, ok=ok, message=message, details=details)

    def _authority_mode(self) -> str:
        try:
            mode = self._runtime_store().store.get_authority_modes().get("sourceRegistry")
        except _STORAGE_OPERATION_ERRORS as exc:
            self._record_registry_diagnostic(
                "source_registry_authority_read_failed",
                ok=False,
                message=str(exc),
            )
            return "sqlite"
        return str(mode or "sqlite").strip().lower()

    def _tombstones_path(self) -> Path:
        service_path = Path(self._paths.active).with_name("source-registry-tombstones.json")
        module_path = Path(registry_tombstones_module.TOMBSTONES_PATH)
        if (
            module_path != _DEFAULT_TOMBSTONES_PATH
            and module_path != service_path
            and module_path.exists()
            and not service_path.exists()
        ):
            return module_path
        return service_path

    def _load_tombstones_json(self, *, raise_on_error: bool = False) -> dict[str, dict[str, Any]]:
        operation = self._current_operation()
        if (
            not raise_on_error
            and operation is not None
            and operation.json_tombstones_loaded
            and operation.json_tombstones is not None
        ):
            return operation.json_tombstones
        path = self._tombstones_path()
        try:
            _payload, status = _load_json_object_from_storage_checked(path, {})
            if status in REGISTRY_CORRUPT_READ_STATUSES:
                raise ValueError(f"{path.name} is {status}")
            tombstones = load_registry_tombstones(path)
        except _STORAGE_OPERATION_ERRORS:
            if operation is not None:
                operation.tombstones_read_failed = True
            if raise_on_error:
                raise
            return {}
        if operation is not None:
            operation.json_tombstones = tombstones
            operation.json_tombstones_loaded = True
        return tombstones

    def _save_tombstones_json(
        self, tombstones: dict[str, dict[str, Any]]
    ) -> dict[str, dict[str, Any]]:
        return save_registry_tombstones(tombstones, path=self._tombstones_path())

    def _save_state_json(
        self,
        state: dict[str, list[dict[str, Any]]],
        *,
        storage_snapshot: dict[str, dict[str, Any]] | None = None,
        metadata_cache: dict[str, tuple[dict[str, Any], str]] | None = None,
    ) -> None:
        save_registry_state_atomic(
            self._paths.active,
            self._paths.pending,
            self._paths.rejected,
            state,
            storage_snapshot=(
                storage_snapshot if storage_snapshot is not None else self._storage_snapshot()
            ),
            metadata_cache=(
                metadata_cache if metadata_cache is not None else self._metadata_cache()
            ),
        )

    def _save_state_exports(
        self,
        active: Any,
        pending: Any,
        rejected: Any,
        state: dict[str, list[dict[str, Any]]],
        **kwargs: Any,
    ) -> None:
        save_registry_state_atomic(
            active,
            pending,
            rejected,
            state,
            storage_snapshot=kwargs.get("storage_snapshot", self._storage_snapshot()),
            metadata_cache=kwargs.get("metadata_cache", self._metadata_cache()),
        )

    def _json_review_index_for(
        self,
        state: dict[str, list[dict[str, Any]]],
        signature: tuple[tuple[str, int, int], ...],
    ) -> PendingReviewIndex:
        cached = self._json_review_index_cache
        if cached is not None and cached[0] == signature:
            return cached[1]
        index = build_pending_review_index(state)
        self._json_review_index_cache = (signature, index)
        return index

    def _json_state_signature(self) -> tuple[tuple[str, int, int], ...]:
        """Mtime/size identity of every file the JSON table state depends on.

        Includes gzip variants and adjacent ``.jsonl`` journal overlays: either
        can silently supersede the base file in the shared loaders.
        """
        signature: list[tuple[str, int, int]] = []
        for path in (
            self._paths.active,
            self._paths.pending,
            self._paths.rejected,
            self._tombstones_path(),
            Path(self._paths.active).with_name("jobs-source-state.json"),
        ):
            base = Path(path)
            candidates = [base]
            if base.suffix != ".gz":
                candidates.append(base.with_name(base.name + ".gz"))
                candidates.append(base.with_name(f"{base.stem}.jsonl"))
            for candidate in candidates:
                try:
                    stat = candidate.stat()
                except OSError:
                    continue
                signature.append((str(candidate), stat.st_mtime_ns, stat.st_size))
        metadata_path = _registry_metadata_path_for(Path(self._paths.active))
        if metadata_path is not None:
            for candidate in (metadata_path, metadata_path.with_suffix("")):
                try:
                    stat = candidate.stat()
                except OSError:
                    continue
                signature.append((str(candidate), stat.st_mtime_ns, stat.st_size))
        return tuple(signature)

    def registry_storage_signature(self) -> tuple[tuple[str, int, int], ...]:
        return self._json_state_signature()

    def _json_table_state(self) -> dict[str, list[dict[str, Any]]]:
        """Normalized, demotion-applied JSON state for the compact table.

        Cold derivation measured ~7s on the Pi's 3.9k-row registry while a fetch
        run competed for CPU. Cached by input signature; bucket lists are
        shallow-copied so callers cannot reorder or append to the cache.
        """
        signature = self._json_state_signature()
        cached = self._table_state_cache
        if (
            cached is not None
            and cached[0] == signature
            and time.monotonic() - cached[1] <= _JSON_TABLE_STATE_CACHE_TTL_S
        ):
            return {bucket: list(rows) for bucket, rows in cached[2].items()}
        state = self._load_json_state_normalized()
        self._table_state_cache = (signature, time.monotonic(), state)
        return {bucket: list(rows) for bucket, rows in state.items()}

    @staticmethod
    def _value_is_missing(value: Any) -> bool:
        return value in ("", None) or value == [] or value == {}

    @staticmethod
    def _empty_auto_heal_report() -> dict[str, Any]:
        return {
            "autoHealed": False,
            "duplicateSourceIdCount": 0,
            "duplicates": [],
            "safeAutomation": RegistryService._empty_safe_automation_report(),
        }

    @staticmethod
    def _empty_safe_automation_report() -> dict[str, Any]:
        return {
            "autoDemoted": False,
            "demoted": 0,
            "skipped": 0,
            "applied": [],
            "skippedRows": [],
        }

    def _record_duplicate_auto_heal(
        self,
        report: dict[str, Any],
        *,
        source_id: str,
        kept_bucket: str,
        skipped_bucket: str,
        kept_row: dict[str, Any],
        skipped_row: dict[str, Any],
    ) -> None:
        merged_fields: list[str] = []
        for key, value in skipped_row.items():
            if key in _DUPLICATE_STATE_FIELDS:
                continue
            if self._value_is_missing(kept_row.get(key)) and not self._value_is_missing(value):
                kept_row[key] = value
                merged_fields.append(key)
        report["autoHealed"] = True
        duplicates = report.setdefault("duplicates", [])
        duplicates.append(
            {
                "sourceId": source_id,
                "keptBucket": kept_bucket,
                "removedBucket": skipped_bucket,
                "keptName": str(kept_row.get("name") or "").strip(),
                "removedName": str(skipped_row.get("name") or "").strip(),
                "mergedFields": sorted(merged_fields),
            }
        )
        report["duplicateSourceIdCount"] = len(
            {str(row.get("sourceId") or "") for row in duplicates if isinstance(row, dict)}
        )

    def get_auto_heal_report(self) -> dict[str, Any]:
        safe_automation = self._last_auto_heal_report.get("safeAutomation")
        if not isinstance(safe_automation, dict):
            safe_automation = self._empty_safe_automation_report()
        return {
            "autoHealed": bool(self._last_auto_heal_report.get("autoHealed")),
            "duplicateSourceIdCount": int(
                self._last_auto_heal_report.get("duplicateSourceIdCount") or 0
            ),
            "duplicates": [
                dict(row)
                for row in list(self._last_auto_heal_report.get("duplicates") or [])
                if isinstance(row, dict)
            ],
            "safeAutomation": {
                "autoDemoted": bool(safe_automation.get("autoDemoted")),
                "demoted": int(safe_automation.get("demoted") or 0),
                "skipped": int(safe_automation.get("skipped") or 0),
                "applied": [
                    dict(row)
                    for row in list(safe_automation.get("applied") or [])
                    if isinstance(row, dict)
                ],
                "skippedRows": [
                    dict(row)
                    for row in list(safe_automation.get("skippedRows") or [])
                    if isinstance(row, dict)
                ],
            },
        }

    def ensure_active_registry(
        self,
        *,
        metadata_cache: dict[str, tuple[dict[str, Any], str]] | None = None,
        storage_cache: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        rows, status = self._load_array_with_cache(
            self._paths.active,
            [],
            metadata_cache=metadata_cache,
            storage_cache=storage_cache,
        )
        if status == REGISTRY_ABSENT_READ_STATUS:
            return self._seed_default_active_registry()
        if status not in REGISTRY_CORRUPT_READ_STATUSES:
            # An empty but readable registry is intentional, not a fresh install.
            return filter_tombstoned_rows(rows, self.load_tombstones())
        # A live file that exists but cannot be read is not a fresh install. Take the
        # writer lock and re-check before touching anything: another process may have
        # repaired or seeded it while this one decided.
        with source_registry_write_lock(self._data_dir):
            rows, status = self._load_array_with_cache(
                self._paths.active,
                [],
                metadata_cache=metadata_cache,
                storage_cache=storage_cache,
            )
            if status == REGISTRY_ABSENT_READ_STATUS:
                return self._seed_default_active_registry_locked()
            if status not in REGISTRY_CORRUPT_READ_STATUSES:
                return filter_tombstoned_rows(rows, self.load_tombstones())
            self._quarantine_corrupt_registry(self._paths.active, status=status)
            return self._seed_default_active_registry_locked()

    def _seed_default_active_registry(self) -> list[dict[str, Any]]:
        with source_registry_write_lock(self._data_dir):
            rows, status = self._load_array_with_cache(self._paths.active, [])
            if status == REGISTRY_ABSENT_READ_STATUS:
                return self._seed_default_active_registry_locked()
            if status in REGISTRY_CORRUPT_READ_STATUSES:
                # The file turned unreadable between the caller's check and this
                # one. Returning the forgiving loader's fallback ([] here) would
                # seed nothing and lose the file; quarantine it and seed defaults.
                self._quarantine_corrupt_registry(self._paths.active, status=status)
                return self._seed_default_active_registry_locked()
            return filter_tombstoned_rows(rows, self.load_tombstones())

    def _seed_default_active_registry_locked(self) -> list[dict[str, Any]]:
        active = [
            canonicalize_registry_row(dict(row), bucket="active") for row in self._default_active
        ]
        save_json_atomic(self._paths.active, active)
        return active

    def _quarantine_corrupt_registry(
        self, path: Any, *, status: str, code: str = "source_registry_active_corrupt"
    ) -> None:
        """Move an unreadable registry aside instead of overwriting it.

        The loader's fallback is right for readers and destructive for the writer:
        without this, an unreadable active file is indistinguishable from a fresh
        install and is replaced by the compiled defaults. Quarantine preserves the
        bytes for repair and leaves a storage diagnostic naming them.
        """
        try:
            result = quarantine_registry_storage(path, reason=status)
        except OSError as exc:
            raise SourceRegistryCorruptError(
                f"source registry {Path(path).name} is {status} and could not be quarantined: {exc}"
            ) from exc
        self._record_registry_diagnostic(
            code,
            ok=False,
            message=f"{Path(path).name} is {status}; quarantined before rewriting",
            details={"status": status, **result},
        )

    def load_tombstones(self, *, raise_on_error: bool = False) -> dict[str, dict[str, Any]]:
        operation = self._current_operation()
        if operation is None and raise_on_error:
            with self.operation():
                return self.load_tombstones(raise_on_error=True)
        if operation is not None and operation.seeding_sqlite_from_json:
            # Seeding reads JSON exports only; a tombstone read here must never
            # re-enter the SQLite seed path.
            return self._load_tombstones_json(
                raise_on_error=raise_on_error or operation.seeding_tombstones_strict
            )
        if (
            operation is not None
            and operation.tombstones_loaded
            and operation.tombstones is not None
            and not (raise_on_error and operation.tombstones_read_failed)
        ):
            return operation.tombstones
        tombstones = self._load_tombstones_uncached(raise_on_error=raise_on_error)
        if operation is not None:
            operation.tombstones = tombstones
            operation.tombstones_loaded = True
        return tombstones

    def _load_tombstones_uncached(
        self, *, raise_on_error: bool = False
    ) -> dict[str, dict[str, Any]]:
        operation = self._current_operation()
        if operation is not None:
            operation.tombstones_read_failed = False
        if operation is not None and operation.seeding_sqlite_from_json:
            return self._load_tombstones_json(
                raise_on_error=raise_on_error or operation.seeding_tombstones_strict
            )
        if self._authority_mode() == "sqlite":
            try:
                runtime_store = self._runtime_store()
                if not runtime_store.current_generation():
                    self._seed_sqlite_registry_from_json(
                        runtime_store, raise_on_tombstone_error=raise_on_error
                    )
                tombstones = runtime_store.current_tombstones()
                try:
                    repair_json_export_from_authority(
                        self._data_dir,
                        active_path=self._paths.active,
                        pending_path=self._paths.pending,
                        rejected_path=self._paths.rejected,
                        runtime_store=runtime_store,
                        save_state_atomic=self._save_state_exports,
                        save_json_atomic_fn=save_json_atomic,
                        record_diagnostic=self._record_export_diagnostic,
                        reason="source_registry_tombstone_read",
                    )
                except _STORAGE_OPERATION_ERRORS as exc:
                    self._record_registry_diagnostic(
                        "source_registry_tombstone_export_repair_failed",
                        ok=False,
                        message=str(exc),
                    )
                return tombstones
            except _STORAGE_OPERATION_ERRORS as exc:
                self._record_registry_diagnostic(
                    "source_registry_tombstone_read_failed",
                    ok=False,
                    message=str(exc),
                )
                if operation is not None:
                    operation.tombstones_read_failed = True
                if raise_on_error:
                    raise
                return {}
        return self._load_tombstones_json(raise_on_error=raise_on_error)

    def save_tombstones(self, tombstones: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
        normalized = normalize_registry_tombstones(tombstones)
        saved = self._save_tombstones_uncached(normalized)
        operation = self._current_operation()
        if operation is not None:
            operation.tombstones = saved
            operation.tombstones_loaded = True
            operation.json_tombstones = saved
            operation.json_tombstones_loaded = True
        return saved

    def _save_tombstones_uncached(
        self, normalized: dict[str, dict[str, Any]]
    ) -> dict[str, dict[str, Any]]:
        mode = self._authority_mode()
        if mode == "sqlite":
            state = self.load_state()
            try:
                publish_state_and_export(
                    self._data_dir,
                    state,
                    normalized,
                    reason="source_registry_tombstones_sqlite",
                    active_path=self._paths.active,
                    pending_path=self._paths.pending,
                    rejected_path=self._paths.rejected,
                    runtime_store=self._runtime_store(),
                    save_state_atomic=self._save_state_exports,
                    save_json_atomic_fn=save_json_atomic,
                    record_diagnostic=self._record_export_diagnostic,
                )
                return normalized
            except _STORAGE_OPERATION_ERRORS as exc:
                self._record_registry_diagnostic(
                    "source_registry_tombstone_write_failed",
                    ok=False,
                    message=str(exc),
                )
                raise
        saved = self._save_tombstones_json(normalized)
        if mode == "shadow":
            self._mirror_state_to_sqlite(
                self._load_json_state_normalized(),
                reason="source_registry_tombstones_shadow_mirror",
            )
        return saved

    def normalize_state(
        self, state: dict[str, list[dict[str, Any]]]
    ) -> dict[str, list[dict[str, Any]]]:
        # Precedence is explicit: active > pending > rejected.
        seen: set[str] = set()
        seen_buckets: dict[str, str] = {}
        seen_rows: dict[str, dict[str, Any]] = {}
        auto_heal_report = self._empty_auto_heal_report()
        normalized: dict[str, list[dict[str, Any]]] = {"active": [], "pending": [], "rejected": []}
        tombstones = self.load_tombstones()
        for bucket in ("active", "pending", "rejected"):
            bucket_rows = filter_tombstoned_rows(
                [dict(row) for row in state.get(bucket, []) if isinstance(row, dict)],
                tombstones,
            )
            for row in bucket_rows:
                if not isinstance(row, dict):
                    continue
                if str(row.get("adapter") or "").strip().lower() == "static":
                    row = self._normalize_manual_static(row)
                row = canonicalize_registry_row(row, bucket=bucket)
                if bucket == "pending":
                    row = hide_repeated_zero_job_pending(row)
                key = source_identity(row)
                if key in seen:
                    self._record_duplicate_auto_heal(
                        auto_heal_report,
                        source_id=key,
                        kept_bucket=seen_buckets.get(key, ""),
                        skipped_bucket=bucket,
                        kept_row=seen_rows[key],
                        skipped_row=row,
                    )
                    continue
                seen.add(key)
                seen_buckets[key] = bucket
                kept_row = ensure_source_id(row)
                seen_rows[key] = kept_row
                normalized[bucket].append(kept_row)
        self._last_auto_heal_report = auto_heal_report
        return normalized

    def _load_source_state_payload(self) -> dict[str, Any]:
        operation = self._current_operation()
        if operation is not None and operation.source_state_loaded:
            return dict(operation.source_state_payload or {})
        source_state_path = Path(self._paths.active).with_name("jobs-source-state.json")
        payload = load_json_object(source_state_path, {})
        if operation is not None:
            operation.source_state_payload = dict(payload)
            operation.source_state_loaded = True
        return payload

    @staticmethod
    def _load_time_safe_demotion_protected_ids(
        state: dict[str, list[dict[str, Any]]],
    ) -> set[str]:
        """Ids an explicit approve owns, unless that host is already active."""
        return time_safe_demotion_protected_ids(state)

    def _read_view_now(self) -> str:
        """Fixed timestamp for load-time safe demotions: generation publish time."""
        if self._authority_mode() != "sqlite":
            return ""
        try:
            summary = self._runtime_store().current_summary()
        except _STORAGE_OPERATION_ERRORS:
            return ""
        return str(summary.get("publishedAt") or summary.get("updatedAt") or "")

    def _apply_safe_conflict_demotions(
        self, state: dict[str, list[dict[str, Any]]]
    ) -> dict[str, list[dict[str, Any]]]:
        result = apply_registry_conflict_safe_demotions(
            state,
            self._load_source_state_payload(),
            now=self._read_view_now(),
            protected_ids=self._load_time_safe_demotion_protected_ids(state),
        )
        safe_automation_report = {
            "autoDemoted": bool(result.get("demoted")),
            "demoted": int(result.get("demoted") or 0),
            "skipped": int(result.get("skipped") or 0),
            "applied": [
                dict(row) for row in list(result.get("applied") or []) if isinstance(row, dict)
            ],
            "skippedRows": [
                dict(row) for row in list(result.get("skippedRows") or []) if isinstance(row, dict)
            ],
        }
        self._last_auto_heal_report["safeAutomation"] = safe_automation_report
        if safe_automation_report["autoDemoted"]:
            self._last_auto_heal_report["autoHealed"] = True
        return cast(dict[str, list[dict[str, Any]]], result["state"])

    def load_state(self) -> dict[str, list[dict[str, Any]]]:
        if self._current_operation() is None:
            with self.operation():
                return self.load_state()
        if self._authority_mode() == "sqlite":
            return self._load_state_from_sqlite()
        return self._load_json_state_normalized()

    def _load_json_state_normalized(self) -> dict[str, list[dict[str, Any]]]:
        """Normalize the JSON registry for readers without writing to it.

        This used to persist normalization whenever a read changed the state. That is
        a read-modify-write with no lock: a mutation landing between the read and this
        write was silently replaced by the normalized copy read before it. Normalization
        is deterministic from the files just read and every consumer uses the returned
        value, so the next explicit mutation persists it instead.
        """
        if self._current_operation() is None:
            with self.operation():
                return self._load_json_state_normalized()
        metadata_cache = self._metadata_cache()
        active_cache = self._storage_cache_for_path(self._paths.active)
        pending_cache = self._storage_cache_for_path(self._paths.pending)
        rejected_cache = self._storage_cache_for_path(self._paths.rejected)
        pending, _pending_status = self._load_array_with_cache(
            self._paths.pending,
            [],
            metadata_cache=metadata_cache,
            storage_cache=pending_cache,
        )
        rejected, _rejected_status = self._load_array_with_cache(
            self._paths.rejected,
            [],
            metadata_cache=metadata_cache,
            storage_cache=rejected_cache,
        )
        state = {
            "active": self.ensure_active_registry(
                metadata_cache=metadata_cache, storage_cache=active_cache
            ),
            "pending": pending,
            "rejected": rejected,
        }
        normalized = self.normalize_state(state)
        return self._apply_safe_conflict_demotions(normalized)

    def _seed_sqlite_registry_from_json(
        self, runtime_store: Any, *, raise_on_tombstone_error: bool = False
    ) -> dict[str, list[dict[str, Any]]]:
        """Publish the first SQLite generation from the JSON exports, once.

        A read route reaches this path on a fresh install, so it is a locked,
        re-checked write: two bridge processes starting together used to publish two
        generations from the same inputs.
        """
        with source_registry_write_lock(self._data_dir):
            if runtime_store.current_generation():
                # Another process published while this one waited; read its state.
                return self._load_state_from_sqlite()
            with self.operation() as operation:
                previous_seeding = operation.seeding_sqlite_from_json
                previous_strict = operation.seeding_tombstones_strict
                operation.seeding_sqlite_from_json = True
                operation.seeding_tombstones_strict = raise_on_tombstone_error
                try:
                    state = self._load_json_state_normalized()
                finally:
                    operation.seeding_sqlite_from_json = previous_seeding
                    operation.seeding_tombstones_strict = previous_strict
            publish_state_and_export(
                self._data_dir,
                state,
                self._load_tombstones_json(raise_on_error=raise_on_tombstone_error),
                reason="source_registry_seed_from_json",
                active_path=self._paths.active,
                pending_path=self._paths.pending,
                rejected_path=self._paths.rejected,
                runtime_store=runtime_store,
                save_state_atomic=self._save_state_exports,
                save_json_atomic_fn=save_json_atomic,
                record_diagnostic=self._record_export_diagnostic,
            )
            self._record_registry_diagnostic(
                "source_registry_seeded_from_json",
                ok=True,
                message="Seeded SQLite source-registry authority from JSON exports",
                details=runtime_store.current_summary(),
            )
            return state

    def _load_state_from_sqlite(self) -> dict[str, list[dict[str, Any]]]:
        try:
            runtime_store = self._runtime_store()
            generation = runtime_store.current_generation()
            if not generation:
                state = self._seed_sqlite_registry_from_json(runtime_store)
                return state
            state = runtime_store.current_state()
            normalized = self.normalize_state(state)
            normalized = self._apply_safe_conflict_demotions(normalized)
            try:
                repair_json_export_from_authority(
                    self._data_dir,
                    active_path=self._paths.active,
                    pending_path=self._paths.pending,
                    rejected_path=self._paths.rejected,
                    runtime_store=runtime_store,
                    save_state_atomic=self._save_state_exports,
                    save_json_atomic_fn=save_json_atomic,
                    record_diagnostic=self._record_export_diagnostic,
                    reason="source_registry_sqlite_read",
                )
            except _STORAGE_OPERATION_ERRORS as exc:
                self._record_registry_diagnostic(
                    "source_registry_export_repair_failed",
                    ok=False,
                    message=str(exc),
                )
            # A read returns the normalized view; persisting it belongs to the next
            # explicit mutation. Saving here was the same unguarded read-modify-write
            # the JSON path no longer performs.
            return normalized
        except _STORAGE_OPERATION_ERRORS as exc:
            self._record_registry_diagnostic(
                "source_registry_sqlite_read_failed",
                ok=False,
                message=str(exc),
            )
            return {"active": [], "pending": [], "rejected": []}

    @staticmethod
    def summarize_state(state: dict[str, list[dict[str, Any]]]) -> dict[str, int]:
        pending_pool = pending_pool_counts(state["pending"])
        return {
            "activeCount": len(state["active"]),
            "pendingCount": len(state["pending"]),
            "pendingParkedCount": int(pending_pool["pendingParkedCount"]),
            "pendingReviewBacklogCount": int(pending_pool["pendingReviewBacklogCount"]),
            "rejectedCount": len(state["rejected"]),
        }

    _summary_text = staticmethod(as_text)

    @classmethod
    def _summary_lower(cls, value: Any) -> str:
        return cls._summary_text(value).lower()

    @staticmethod
    def _summary_int(value: Any) -> int:
        try:
            return max(0, int(value))
        except (TypeError, ValueError, OverflowError):
            return 0

    @classmethod
    def _pending_is_duplicate_for_summary(cls, row: dict[str, Any]) -> bool:
        return bool(cls._summary_text(row.get("duplicateOfSourceId"))) or (
            "duplicate" in cls._summary_lower(row.get("pendingReason"))
        )

    def _load_json_state_for_summary_exact(self) -> dict[str, list[dict[str, Any]]]:
        metadata_cache = self._metadata_cache()
        active, _active_status = self._load_array_with_cache(
            self._paths.active,
            [],
            metadata_cache=metadata_cache,
            storage_cache=self._storage_cache_for_path(self._paths.active),
        )
        if active:
            active = filter_tombstoned_rows(active, self._load_tombstones_json())
        else:
            active = [
                canonicalize_registry_row(dict(row), bucket="active")
                for row in self._default_active
            ]
        pending, _pending_status = self._load_array_with_cache(
            self._paths.pending,
            [],
            metadata_cache=metadata_cache,
            storage_cache=self._storage_cache_for_path(self._paths.pending),
        )
        rejected, _rejected_status = self._load_array_with_cache(
            self._paths.rejected,
            [],
            metadata_cache=metadata_cache,
            storage_cache=self._storage_cache_for_path(self._paths.rejected),
        )
        state = {"active": active, "pending": pending, "rejected": rejected}
        normalized = self.normalize_state(state)
        return self._apply_safe_conflict_demotions(normalized)

    def _load_state_for_summary_exact(
        self, mode: str
    ) -> tuple[dict[str, list[dict[str, Any]]], str]:
        if mode == "sqlite":
            return self._load_state_from_sqlite(), mode
        return self._load_json_state_for_summary_exact(), mode

    def get_exact_summary_payload(self) -> dict[str, Any]:
        if self._current_operation() is None:
            with self.operation():
                return self.get_exact_summary_payload()
        mode = self._authority_mode()
        state, authority_mode = self._load_state_for_summary_exact(mode)
        pending_rows = [row for row in state.get("pending", []) if isinstance(row, dict)]
        tombstones = self.load_tombstones()
        return {
            **self.summarize_state(state),
            **pending_pool_counts(pending_rows),
            "tombstoneCount": len(tombstones),
            "hiddenPendingCount": sum(1 for row in pending_rows if is_hidden_from_default(row)),
            "deferredPendingCount": sum(1 for row in pending_rows if is_deferred_pending(row)),
            "duplicatePendingCount": sum(
                1 for row in pending_rows if self._pending_is_duplicate_for_summary(row)
            ),
            "invalidRowsCount": 0,
            "stateHash": source_registry_state_hash(state),
            "tombstoneHash": source_registry_tombstone_hash(tombstones),
            "stateFingerprint": source_registry_state_hash(state),
            "generation": "",
            "reason": "exact_summary",
            "publishedAt": "",
            "updatedAt": "",
            "summaryStatus": "ready",
            "summaryExact": True,
            "countBasis": "normalized",
            "authorityMode": authority_mode,
        }

    def _cheap_json_summary_payload(self, *, reason: str) -> dict[str, Any]:
        metadata_cache = self._metadata_cache()
        active_summary = summarize_json_array_storage(
            self._paths.active, self._default_active, metadata_cache=metadata_cache
        )
        pending_summary = summarize_json_array_storage(
            self._paths.pending, [], metadata_cache=metadata_cache
        )
        rejected_summary = summarize_json_array_storage(
            self._paths.rejected, [], metadata_cache=metadata_cache
        )
        tombstones = self._load_tombstones_json()
        evidence = {
            "active": active_summary,
            "pending": pending_summary,
            "rejected": rejected_summary,
            "tombstoneCount": len(tombstones),
            "tombstoneHash": source_registry_tombstone_hash(tombstones),
        }
        fingerprint = sha256(
            json.dumps(evidence, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")
        ).hexdigest()
        return {
            "activeCount": int(active_summary.get("count") or 0),
            "pendingCount": int(pending_summary.get("count") or 0),
            "rejectedCount": int(rejected_summary.get("count") or 0),
            "tombstoneCount": len(tombstones),
            "hiddenPendingCount": int(pending_summary.get("hiddenCount") or 0),
            "deferredPendingCount": int(pending_summary.get("deferredCount") or 0),
            "duplicatePendingCount": int(pending_summary.get("duplicateCount") or 0),
            "pendingParkedCount": int(pending_summary.get("pendingParkedCount") or 0),
            "pendingReviewBacklogCount": int(pending_summary.get("pendingReviewBacklogCount") or 0),
            "pendingParkedByReason": dict(pending_summary.get("pendingParkedByReason") or {}),
            "pendingReviewBacklogByReason": dict(
                pending_summary.get("pendingReviewBacklogByReason") or {}
            ),
            "invalidRowsCount": int(active_summary.get("invalidCount") or 0)
            + int(pending_summary.get("invalidCount") or 0)
            + int(rejected_summary.get("invalidCount") or 0),
            "stateHash": "",
            "tombstoneHash": source_registry_tombstone_hash(tombstones),
            "stateFingerprint": fingerprint,
            "generation": "",
            "reason": reason,
            "publishedAt": "",
            "updatedAt": "",
            "summaryStatus": "ready",
            "summaryExact": False,
            "countBasis": "storage",
            "storage": {
                "active": active_summary,
                "pending": pending_summary,
                "rejected": rejected_summary,
            },
        }

    @staticmethod
    def _empty_sqlite_summary() -> dict[str, Any]:
        return {
            "generation": "",
            "reason": "",
            "activeCount": 0,
            "pendingCount": 0,
            "pendingParkedCount": 0,
            "pendingReviewBacklogCount": 0,
            "pendingParkedByReason": {},
            "pendingReviewBacklogByReason": {},
            "hiddenPendingCount": 0,
            "deferredPendingCount": 0,
            "duplicatePendingCount": 0,
            "rejectedCount": 0,
            "tombstoneCount": 0,
            "stateHash": "",
            "tombstoneHash": "",
            "publishedAt": "",
            "updatedAt": "",
        }

    def get_summary_payload(self) -> dict[str, Any]:
        if self._current_operation() is None:
            with self.operation():
                return self.get_summary_payload()
        mode = self._authority_mode()
        if mode == "sqlite":
            runtime_store = None
            summary: dict[str, Any] = {}
            try:
                runtime_store = self._runtime_store()
                summary = runtime_store.current_summary()
                if not str(summary.get("generation") or "").strip():
                    self._load_state_from_sqlite()
                    summary = runtime_store.current_summary()
            except _STORAGE_OPERATION_ERRORS as exc:
                self._record_registry_diagnostic(
                    "source_registry_summary_sqlite_read_failed",
                    ok=False,
                    message=str(exc),
                )
                summary = self._empty_sqlite_summary()
            generation = str(summary.get("generation") or "").strip()
            payload = {
                **(summary if summary else self._empty_sqlite_summary()),
                "authorityMode": mode,
                "summaryExact": False,
                "countBasis": "storage",
                "summaryStatus": "ready" if generation else "unavailable",
            }
            if generation:
                cache_key = str(self._paths.active)
                cache_signature = (
                    mode,
                    generation,
                    str(summary.get("stateHash") or ""),
                    str(summary.get("tombstoneHash") or ""),
                    str(summary.get("updatedAt") or ""),
                )
                with _SQLITE_SUMMARY_CACHE_LOCK:
                    cached = _SQLITE_SUMMARY_CACHE.get(cache_key)
                if cached is not None and cached[0] == cache_signature:
                    return dict(cached[1])
                with _SQLITE_SUMMARY_CACHE_LOCK:
                    if len(_SQLITE_SUMMARY_CACHE) >= _SQLITE_SUMMARY_CACHE_LIMIT:
                        _SQLITE_SUMMARY_CACHE.pop(next(iter(_SQLITE_SUMMARY_CACHE)))
                    _SQLITE_SUMMARY_CACHE[cache_key] = (cache_signature, dict(payload))
            return payload
        return {
            **self._cheap_json_summary_payload(reason=f"{mode}_summary"),
            "authorityMode": mode,
        }

    def get_compact_table_payload(
        self,
        *,
        buckets: list[str],
        limit_per_bucket: int,
        include_hidden_pending: bool = False,
        cursors: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        mode = self._authority_mode()
        selected = [bucket for bucket in buckets if bucket in {"pending", "active", "rejected"}]
        limit = max(1, int(limit_per_bucket or 1))
        after_ids = self._table_after_ids(cursors, selected)
        if mode != "sqlite":
            # ponytail: JSON-authority deployments (default outside sqlite
            # migration) have no compact storage lane; the old stub returned
            # degraded+empty rows, which left Admin source tables stuck on
            # "refreshing" forever. Serve real limited rows instead.
            return self._json_compact_table_payload(
                buckets=selected,
                limit_per_bucket=limit,
                include_hidden_pending=include_hidden_pending,
                authority_mode=mode,
                after_ids=after_ids,
            )
        try:
            summary = {
                **self._runtime_store().current_summary(),
                "authorityMode": mode,
                "summaryExact": True,
                "countBasis": "storage",
            }
        except _STORAGE_OPERATION_ERRORS as exc:
            self._record_registry_diagnostic(
                "source_registry_compact_sqlite_read_failed",
                ok=False,
                message=str(exc),
            )
            summary = {
                **self._empty_sqlite_summary(),
                "authorityMode": mode,
            }
            return {
                "ok": True,
                "summaryView": True,
                "detailLevel": "table",
                "degraded": True,
                "source": "registry-sqlite-compact-fallback",
                "sources": {bucket: [] for bucket in selected},
                "summary": {
                    **summary,
                    "tableLimitPerBucket": limit,
                    "tableTruncatedBuckets": {},
                },
            }
        try:
            pages = {
                bucket: self._sqlite_table_page(
                    bucket,
                    limit=limit,
                    after_id=after_ids.get(bucket, ""),
                    include_hidden_pending=include_hidden_pending,
                )
                for bucket in selected
            }
        except _STORAGE_OPERATION_ERRORS:
            return {
                "ok": True,
                "summaryView": True,
                "detailLevel": "table",
                "degraded": True,
                "source": "registry-sqlite-compact-fallback",
                "sources": {bucket: [] for bucket in selected},
                "summary": {
                    **summary,
                    "tableLimitPerBucket": limit,
                    "tableTruncatedBuckets": {},
                },
            }
        rows = {bucket: page["rows"] for bucket, page in pages.items()}
        review_index = (
            self._sqlite_review_index(str(summary.get("generation") or ""))
            if "pending" in rows
            else None
        )
        if "pending" in rows and review_index is not None:
            rows["pending"] = apply_pending_review_annotations(rows["pending"], review_index)
        quality_index = self._source_quality_lookup_index()
        rows = {
            bucket: [
                apply_source_quality_to_registry_row(row, quality_index) for row in bucket_rows
            ]
            for bucket, bucket_rows in rows.items()
        }
        return {
            "ok": True,
            "summaryView": True,
            "detailLevel": "table",
            "source": "registry-sqlite-compact",
            "sources": rows,
            "summary": {
                **summary,
                **(review_index.summary_counts() if review_index else {}),
                "tableLimitPerBucket": limit,
                **self._table_paging_meta(summary, pages),
            },
        }

    @staticmethod
    def _table_after_ids(cursors: dict[str, str] | None, selected: list[str]) -> dict[str, str]:
        return {
            str(bucket): str(value).strip().lower()
            for bucket, value in dict(cursors or {}).items()
            if str(bucket) in selected and str(value or "").strip()
        }

    @staticmethod
    def _table_paging_meta(
        summary: dict[str, Any], pages: dict[str, dict[str, Any]]
    ) -> dict[str, Any]:
        """Paging metadata for one compact-table page.

        ``tableBucketTotals`` is the bucket size, not the page size.  A client
        follows ``tableNextCursors`` until it is empty; ``tableTruncatedBuckets``
        keeps its old meaning (a bucket whose page is not the whole bucket) and
        is now actually reported.
        """
        totals = {
            bucket: RegistryService._summary_int(summary.get(f"{bucket}Count")) for bucket in pages
        }
        next_cursors: dict[str, str] = {}
        for bucket, page in pages.items():
            cursor = str(page.get("nextCursor") or "").strip()
            next_cursors[bucket] = f"{bucket}:{cursor}" if cursor else ""
        return {
            "tableBucketTotals": totals,
            "tablePageRows": {bucket: len(page["rows"]) for bucket, page in pages.items()},
            "tableNextCursors": next_cursors,
            "tableTruncatedBuckets": {
                bucket: True for bucket, page in pages.items() if page["hasMore"]
            },
        }

    def _sqlite_table_page(
        self,
        bucket: str,
        *,
        limit: int,
        after_id: str,
        include_hidden_pending: bool,
    ) -> dict[str, Any]:
        """One page of a bucket, read in stored key order and filled to ``limit``.

        The hidden-pending filter is applied after the read, so the loop keeps
        reading from the last key it saw until the page is full or the bucket
        ends.  A short page therefore means the bucket is exhausted, never that
        hidden rows were skipped.
        """
        store = self._runtime_store()
        rows: list[dict[str, Any]] = []
        cursor = after_id
        want = limit + 1
        filtered = bucket == "pending" and not include_hidden_pending
        for _attempt in range(40):
            chunk = want if not filtered else max(want * 3, 60)
            page = (
                store.table_rows_for_current_generation(
                    buckets=[bucket],
                    limit_per_bucket=chunk,
                    after_id_by_bucket={bucket: cursor} if cursor else None,
                ).get(bucket)
                or []
            )
            if not page:
                break
            for row in page:
                if filtered and is_hidden_from_default(row):
                    continue
                rows.append(row)
                if len(rows) >= want:
                    break
            next_cursor = str(source_identity(dict(page[-1])) or "").lower()
            if len(rows) >= want or not next_cursor or next_cursor == cursor:
                cursor = next_cursor or cursor
                break
            cursor = next_cursor
        has_more = len(rows) > limit
        kept = rows[:limit]
        return {
            "rows": kept,
            "hasMore": has_more,
            "nextCursor": (str(source_identity(dict(kept[-1])) or "") if kept and has_more else ""),
        }

    def _sqlite_review_index(self, generation: str) -> PendingReviewIndex | None:
        """Build or reuse the chain/evidence index for one registry generation."""
        try:
            if generation and self._review_index_cache is not None:
                cached_generation, cached = self._review_index_cache
                if cached_generation == generation:
                    return cached
            review_rows = self._runtime_store().table_rows_for_current_generation(
                buckets=["pending", "active"],
                limit_per_bucket=1_000_000,
            )
            index = build_pending_review_index(
                {"pending": review_rows.get("pending", []), "active": review_rows.get("active", [])}
            )
            if generation:
                self._review_index_cache = (generation, index)
            return index
        except _STORAGE_OPERATION_ERRORS:
            return None

    def _json_compact_table_payload(
        self,
        *,
        buckets: list[str],
        limit_per_bucket: int,
        include_hidden_pending: bool,
        authority_mode: str,
        after_ids: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        try:
            state = self._json_table_state()
        except _STORAGE_OPERATION_ERRORS as exc:
            self._record_registry_diagnostic(
                "source_registry_json_compact_read_failed",
                ok=False,
                message=str(exc),
            )
            return {
                "ok": True,
                "summaryView": True,
                "detailLevel": "table",
                "degraded": True,
                "source": "registry-json-compact-fallback",
                "sources": {bucket: [] for bucket in buckets},
                "summary": {
                    **self._cheap_json_summary_payload(reason=f"{authority_mode}_compact_summary"),
                    "tableLimitPerBucket": limit_per_bucket,
                    "tableTruncatedBuckets": {},
                },
            }
        pending_rows = [dict(row) for row in state.get("pending") or [] if isinstance(row, dict)]
        signature = (
            self._table_state_cache[0]
            if self._table_state_cache is not None
            else self._json_state_signature()
        )
        review_index = self._json_review_index_for(state, signature)
        if not include_hidden_pending:
            pending_rows = [row for row in pending_rows if not is_hidden_from_default(row)]
        row_sources: dict[str, list[dict[str, Any]]] = {
            "pending": pending_rows,
            "active": [dict(r) for r in state.get("active") or [] if isinstance(r, dict)],
            "rejected": [dict(r) for r in state.get("rejected") or [] if isinstance(r, dict)],
        }
        cursors = dict(after_ids or {})
        pages = {
            bucket: self._json_table_page(
                row_sources.get(bucket, []),
                limit=limit_per_bucket,
                after_id=cursors.get(bucket, ""),
            )
            for bucket in buckets
        }
        quality_index = self._source_quality_lookup_index()
        compact_sources = {
            bucket: [
                compact_registry_source_table_row(
                    apply_source_quality_to_registry_row(row, quality_index)
                )
                for row in pages[bucket]["rows"]
            ]
            for bucket in buckets
        }
        if "pending" in compact_sources:
            compact_sources["pending"] = apply_pending_review_annotations(
                compact_sources["pending"], review_index
            )
        summary_counts = self.summarize_state(state)
        return {
            "ok": True,
            "summaryView": True,
            "detailLevel": "table",
            "source": "registry-json-table",
            "sources": compact_sources,
            "summary": {
                **summary_counts,
                **review_index.summary_counts(),
                "authorityMode": authority_mode,
                "summaryExact": True,
                "countBasis": "normalized",
                "tableLimitPerBucket": limit_per_bucket,
                **self._table_paging_meta(summary_counts, pages),
            },
        }

    def _source_quality_lookup_index(self) -> dict[str, dict[str, Any]]:
        try:
            path = self._data_dir / SOURCE_QUALITY_FILENAME
            if not path.is_file():
                self._source_quality_cache = None
                return {}
            stat = path.stat()
            signature = (
                int(stat.st_mtime_ns),
                int(stat.st_size),
                sha256(path.read_bytes()).hexdigest(),
            )
            cached = self._source_quality_cache
            if cached is not None and cached[0] == signature:
                return cached[1]
            index = source_quality_lookup_index(load_source_quality_payload(self._data_dir))
            self._source_quality_cache = (signature, index)
            return index
        except _STORAGE_OPERATION_ERRORS:
            return {}

    @staticmethod
    def _json_table_page(
        rows: list[dict[str, Any]], *, limit: int, after_id: str
    ) -> dict[str, Any]:
        """One page of JSON rows in stored key order, after ``after_id``."""
        ordered = sorted(rows, key=lambda row: str(source_identity(dict(row)) or "").lower())
        start = 0
        if after_id:
            start = len(ordered)
            for index, row in enumerate(ordered):
                if str(source_identity(dict(row)) or "").lower() > after_id:
                    start = index
                    break
        page = ordered[start : start + limit + 1]
        kept = page[:limit]
        has_more = len(page) > limit
        return {
            "rows": kept,
            "hasMore": has_more,
            "nextCursor": (str(source_identity(dict(kept[-1])) or "") if kept and has_more else ""),
        }

    def load_state_with_source_state(
        self,
    ) -> tuple[dict[str, list[dict[str, Any]]], dict[str, Any]]:
        if self._current_operation() is None:
            with self.operation():
                state = self.load_state()
                return state, self._load_source_state_payload()
        state = self.load_state()
        return state, self._load_source_state_payload()

    def persist_state(
        self, state: dict[str, list[dict[str, Any]]]
    ) -> dict[str, list[dict[str, Any]]]:
        if self._current_operation() is None:
            with self.operation():
                return self.persist_state(state)
        with source_registry_write_lock(self._data_dir):
            self._quarantine_corrupt_state_files()
            normalized = self.normalize_state(state)
            self._save_state(normalized)
            self._invalidate_operation_cache()
        return normalized

    def _quarantine_corrupt_state_files(self) -> None:
        """Preserve corrupt pending/rejected files before a mutation rewrites them.

        ``load_state`` is forgiving, so a corrupt bucket reads as empty; persisting that
        view would overwrite the only copy. The active bucket is repaired by
        ``ensure_active_registry``; these two have no reader that would notice the loss.
        """
        for path in (self._paths.pending, self._paths.rejected):
            storage_cache = self._storage_cache_for_path(path)
            if storage_cache is not None and "status" in storage_cache:
                status = str(storage_cache.get("status") or "")
            else:
                _rows, status = self._load_array_with_cache(path, [], storage_cache=storage_cache)
            if status in REGISTRY_CORRUPT_READ_STATUSES:
                self._quarantine_corrupt_registry(
                    path, status=status, code="source_registry_state_corrupt"
                )

    def _save_state(self, state: dict[str, list[dict[str, Any]]]) -> None:
        mode = self._authority_mode()
        if mode == "sqlite":
            tombstones = self.load_tombstones()
            try:
                publish_state_and_export(
                    self._data_dir,
                    state,
                    tombstones,
                    reason="source_registry_sqlite_publish",
                    active_path=self._paths.active,
                    pending_path=self._paths.pending,
                    rejected_path=self._paths.rejected,
                    runtime_store=self._runtime_store(),
                    save_state_atomic=self._save_state_exports,
                    save_json_atomic_fn=save_json_atomic,
                    storage_snapshot=self._storage_snapshot(),
                    metadata_cache=self._metadata_cache(),
                    record_diagnostic=self._record_export_diagnostic,
                )
                return
            except _STORAGE_OPERATION_ERRORS as exc:
                self._record_registry_diagnostic(
                    "source_registry_sqlite_write_failed",
                    ok=False,
                    message=str(exc),
                )
                raise
        self._save_state_json(state)
        if mode == "shadow":
            self._mirror_state_to_sqlite(state, reason="source_registry_shadow_mirror")

    def _mirror_state_to_sqlite(
        self,
        state: dict[str, list[dict[str, Any]]],
        *,
        reason: str,
    ) -> None:
        tombstones = self._load_tombstones_json()
        try:
            summary, deleted_generations = self._publish_state_to_sqlite(
                state,
                tombstones=tombstones,
                reason=reason,
            )
            self._record_registry_diagnostic(
                "source_registry_projection_match",
                ok=True,
                message="SQLite source-registry projection matched JSON authority",
                details={
                    **summary.to_dict(),
                    "deletedOldGenerations": deleted_generations,
                },
            )
        except _STORAGE_OPERATION_ERRORS as exc:
            self._record_registry_diagnostic(
                "source_registry_projection_mismatch"
                if "projection mismatch" in str(exc)
                else "source_registry_shadow_write_failed",
                ok=False,
                message=str(exc),
            )

    def _publish_state_to_sqlite(
        self,
        state: dict[str, list[dict[str, Any]]],
        *,
        tombstones: dict[str, dict[str, Any]],
        reason: str,
    ) -> tuple[Any, int]:
        runtime_store = self._runtime_store()
        summary = runtime_store.replace_state(
            state=state,
            tombstones=tombstones,
            reason=reason,
        )
        sqlite_hashes = runtime_store.parity_hash()
        json_state_hash = source_registry_state_hash(state)
        json_tombstone_hash = source_registry_tombstone_hash(tombstones)
        if (
            sqlite_hashes["stateHash"] != json_state_hash
            or sqlite_hashes["tombstoneHash"] != json_tombstone_hash
        ):
            self._record_registry_diagnostic(
                "source_registry_projection_mismatch",
                ok=False,
                message="SQLite source-registry projection did not match published state",
                details={
                    "generation": summary.generation,
                    "jsonStateHash": json_state_hash,
                    "sqliteStateHash": sqlite_hashes["stateHash"],
                    "jsonTombstoneHash": json_tombstone_hash,
                    "sqliteTombstoneHash": sqlite_hashes["tombstoneHash"],
                },
            )
            raise ValueError("source registry projection mismatch")
        deleted_generations = runtime_store.cleanup_old_generations()
        return summary, deleted_generations

    @staticmethod
    def move_entries(
        pending: list[dict[str, Any]], selected_ids: list[str]
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        selected = set(str(item) for item in selected_ids)
        moved: list[dict[str, Any]] = []
        remaining: list[dict[str, Any]] = []
        for row in pending:
            if source_identity(row) in selected:
                moved.append(row)
            else:
                remaining.append(row)
        return moved, remaining

    @staticmethod
    def unique_sources(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return unique_sources(rows)

    @staticmethod
    def source_identity(row: dict[str, Any]) -> str:
        return source_identity(row)

    @staticmethod
    def source_url_fingerprint(row: dict[str, Any]) -> str:
        return source_url_fingerprint(row)

    @staticmethod
    def normalize_source_url(url: str) -> str:
        return normalize_source_url(url)

    @staticmethod
    def demote_duplicate_active_variants(
        active_rows: list[dict[str, Any]],
        *,
        target_families: list[str] | None = None,
        source_state: Any = None,
        actor: str = "registry_noise_cleanup",
        at: str | None = None,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        return demote_duplicate_active_variants(
            active_rows,
            target_families=target_families,
            source_state=source_state,
            actor=actor,
            at=at,
        )


__all__ = ["RegistryPaths", "RegistryService"]
