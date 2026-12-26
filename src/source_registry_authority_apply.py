"""Publish a discovery auto-approval through the registry's storage authority.

The discovery worker used to call ``save_registry_state_atomic`` directly. With
``sourceRegistry=sqlite`` that JSON write is not the authority, and because it
writes a whole state built from the run's start-of-run snapshot, it can erase a
registry change the admin made while discovery ran. This leaf merges the run's
pending rows into the *current* authority state and applies the approval delta
under the registry write lock, so concurrent mutations compose; then it publishes
through SQLite first (when SQLite is the authority) and regenerates the JSON
exports exactly like ``RegistryService._save_state`` does.
"""

from __future__ import annotations

import inspect
import sqlite3
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

from src import source_registry_io as _registry_io
from src.source_registry_auto_approval import apply_discovery_auto_approval
from src.source_registry_identity import source_identity
from src.source_registry_io_journal import _json_journal_path_for
from src.source_registry_io_paths import (
    _json_storage_candidates,
    _registry_metadata_path_for,
    callable_accepts_kwarg,
)
from src.source_registry_pending_merge import merge_run_pending_rows
from src.source_registry_publish import publish_state_and_export
from src.source_registry_read_view import apply_registry_read_view, load_source_state_payload
from src.source_registry_state import transition_fetch_failure_retire
from src.source_registry_write_lock import source_registry_write_lock
from src.storage.baluffo_store import (
    DEFAULT_DB_NAME,
    BaluffoStore,
    BaluffoStoreError,
)
from src.storage.baluffo_store import (
    read_authority_mode_readonly as read_source_registry_authority_mode,
)
from src.storage.source_registry_runtime import (
    SourceRegistryRuntimeStore,
)

_AUTHORITY_ERRORS = (BaluffoStoreError, OSError, RuntimeError, TypeError, ValueError)

JsonState = dict[str, list[dict[str, Any]]]


def _loader_accepts_cache_kwargs(loader: Callable[..., Any]) -> bool:
    try:
        parameters = inspect.signature(loader).parameters
    except (TypeError, ValueError):
        return False
    return "metadata_cache" in parameters or any(
        parameter.kind == inspect.Parameter.VAR_KEYWORD for parameter in parameters.values()
    )


def _load_bucket_rows(
    loader: Callable[..., Any],
    path: Path,
    *,
    metadata_cache: dict[str, tuple[dict[str, Any], str]] | None,
    storage_cache: dict[str, Any] | None,
) -> list[dict[str, Any]]:
    if metadata_cache is not None and _loader_accepts_cache_kwargs(loader):
        rows = loader(
            path,
            [],
            metadata_cache=metadata_cache,
            storage_cache=storage_cache,
        )
    else:
        rows = loader(path, [])
    return [dict(row) for row in rows if isinstance(row, Mapping)]


def _json_bucket_state(
    *,
    active_path: Path,
    pending_path: Path,
    rejected_path: Path,
    load_json_array: Callable[..., Any],
    metadata_cache: dict[str, tuple[dict[str, Any], str]] | None = None,
    storage_caches: dict[str, dict[str, Any]] | None = None,
) -> JsonState:
    def _cache_for(path: Path) -> dict[str, Any] | None:
        if storage_caches is None:
            return None
        return storage_caches.setdefault(str(Path(path).resolve()), {})

    return {
        "active": _load_bucket_rows(
            load_json_array,
            active_path,
            metadata_cache=metadata_cache,
            storage_cache=_cache_for(active_path),
        ),
        "pending": _load_bucket_rows(
            load_json_array,
            pending_path,
            metadata_cache=metadata_cache,
            storage_cache=_cache_for(pending_path),
        ),
        "rejected": _load_bucket_rows(
            load_json_array,
            rejected_path,
            metadata_cache=metadata_cache,
            storage_cache=_cache_for(rejected_path),
        ),
    }


def _bucket_storage_snapshot(
    active_path: Path,
    pending_path: Path,
    rejected_path: Path,
    storage_caches: Mapping[str, Mapping[str, Any]] | None,
) -> dict[str, Mapping[str, Any]] | None:
    if not storage_caches:
        return None
    snapshot: dict[str, Mapping[str, Any]] = {}
    for bucket, path in (
        ("active", active_path),
        ("pending", pending_path),
        ("rejected", rejected_path),
    ):
        cache = storage_caches.get(str(Path(path).resolve()))
        if cache is not None:
            snapshot[bucket] = cache
    return snapshot or None


def _registry_json_storage_signature(
    active_path: Path,
    pending_path: Path,
    rejected_path: Path,
) -> tuple[tuple[str, int, int], ...]:
    signature: list[tuple[str, int, int]] = []
    paths = [Path(active_path), Path(pending_path), Path(rejected_path)]
    tombstones_path = Path(active_path).with_name("source-registry-tombstones.json")
    try:
        tombstones_stat = tombstones_path.stat()
    except OSError:
        pass
    else:
        signature.append(
            (str(tombstones_path), tombstones_stat.st_mtime_ns, tombstones_stat.st_size)
        )
    metadata_path = _registry_metadata_path_for(Path(active_path))
    if metadata_path is not None:
        for candidate in (metadata_path, metadata_path.with_suffix("")):
            try:
                stat = candidate.stat()
            except OSError:
                continue
            signature.append((str(candidate), stat.st_mtime_ns, stat.st_size))
    for base in paths:
        candidates = [*_json_storage_candidates(base), _json_journal_path_for(base)]
        for candidate in candidates:
            try:
                stat = candidate.stat()
            except OSError:
                continue
            signature.append((str(candidate), stat.st_mtime_ns, stat.st_size))
    signature.sort()
    return tuple(signature)


def registry_storage_signature(
    active_path: Path,
    pending_path: Path,
    rejected_path: Path,
) -> tuple[tuple[str, int, int], ...]:
    return _registry_json_storage_signature(active_path, pending_path, rejected_path)


def _open_store(data_dir: Path) -> BaluffoStore | None:
    db_path = data_dir / DEFAULT_DB_NAME
    if not db_path.exists():
        return None
    try:
        stored_mode = (
            read_source_registry_authority_mode(data_dir, require_initialized=True).strip().lower()
        )
    except sqlite3.Error as exc:
        raise BaluffoStoreError(f"source registry SQLite read failed: {exc}") from exc
    if not stored_mode:
        raise BaluffoStoreError("source registry SQLite store is not initialized")
    # A transient read must not schedule maintenance: its write path starts a
    # compaction, and close() would join it while this lock is held.
    try:
        return BaluffoStore(data_dir, defer_maintenance=True)
    except sqlite3.Error as exc:
        raise BaluffoStoreError(f"source registry SQLite read failed: {exc}") from exc


def _read_authority_mode(store: BaluffoStore) -> str:
    try:
        return str(store.get_authority_modes().get("sourceRegistry") or "").strip().lower()
    except sqlite3.Error as exc:
        raise BaluffoStoreError(f"source registry SQLite read failed: {exc}") from exc


def _json_authority_tombstones(active_path: Path) -> dict[str, dict[str, Any]]:
    """Read normalized JSON tombstones for the approved file-backed paths."""
    # Imported lazily: bridge.registry_tombstones imports src.source_registry,
    # which re-exports this authority-apply leaf.
    from src.bridge.registry_tombstones import load_tombstones

    return load_tombstones(Path(active_path).with_name("source-registry-tombstones.json"))


def _runtime_current_generation(runtime: SourceRegistryRuntimeStore) -> str:
    try:
        return runtime.current_generation()
    except sqlite3.Error as exc:
        raise BaluffoStoreError(f"source registry SQLite read failed: {exc}") from exc


def _read_published_generation_snapshot(
    runtime: SourceRegistryRuntimeStore,
) -> tuple[JsonState, dict[str, dict[str, Any]], str]:
    """Read raw buckets and tombstones for one pinned SQLite generation."""
    try:
        generation = _runtime_current_generation(runtime)
        if not generation:
            raise BaluffoStoreError("source registry SQLite authority has no published generation")
        state = runtime.state_for_generation(generation)
        tombstones = runtime.tombstones_for_generation(generation)
        if _runtime_current_generation(runtime) != generation:
            raise BaluffoStoreError(
                "source registry SQLite generation changed during snapshot read"
            )
    except sqlite3.Error as exc:
        raise BaluffoStoreError(f"source registry SQLite snapshot read failed: {exc}") from exc
    return state, tombstones, generation


def _record_authority_publish_error(
    data_dir: Path,
    code: str,
    message: str,
    details: dict[str, Any] | None = None,
) -> None:
    try:
        from src.bridge.storage_health import record_storage_diagnostic

        record_storage_diagnostic(
            data_dir,
            surface="sourceRegistry",
            code=code,
            ok=False,
            message=message,
            details=details or {},
        )
    except Exception:
        return


def _publish_authority_state(
    *,
    runtime: SourceRegistryRuntimeStore,
    state: JsonState,
    tombstones: dict[str, dict[str, Any]],
    reason: str = "discovery_auto_approval",
    active_path: Path | None = None,
    pending_path: Path | None = None,
    rejected_path: Path | None = None,
    save_registry_state_atomic: Callable[..., Any] | None = None,
    save_json_atomic: Callable[..., Any] | None = None,
    storage_snapshot: Mapping[str, Mapping[str, Any]] | None = None,
    metadata_cache: dict[str, tuple[dict[str, Any], str]] | None = None,
) -> None:
    data_dir = Path(getattr(runtime.store, "data_dir", Path(active_path or ".").parent)).resolve()
    publish_state_and_export(
        data_dir,
        state,
        tombstones,
        reason=reason,
        active_path=active_path,
        pending_path=pending_path,
        rejected_path=rejected_path,
        runtime_store=runtime,
        save_state_atomic=save_registry_state_atomic,
        save_json_atomic_fn=save_json_atomic,
        storage_snapshot=storage_snapshot,
        metadata_cache=metadata_cache,
        record_diagnostic=_record_authority_publish_error,
    )


def _merge_pending_rows(
    *,
    current: JsonState,
    run_pending: Sequence[Mapping[str, Any]],
    tombstones: Mapping[str, Any],
    merge_audit: dict[str, int] | None = None,
    merge_conflicts: list[dict[str, Any]] | None = None,
    active_merge_conflicts: list[dict[str, Any]] | None = None,
    routing_conflict_ids: set[str] | None = None,
) -> list[dict[str, Any]]:
    """Merge the run's pending rows through the shared pending merge.

    Current pending rows win on identity, routing, display and lifecycle because
    they may carry admin or sync edits. A candidate the admin approved, rejected,
    or deleted while the run was going must not come back through the run's stale
    pending snapshot. The run's newer observations (jobsFound, lastProbedAt, probe
    evidence) are carried forward, blank display/routing fields may be filled, and
    the run's repeated-zero-job hide remains a run-owned lifecycle exception.
    ``merge_audit``, when passed, receives the merge's drop and skip counters;
    ``merge_conflicts`` receives the bounded sample of kept-authority conflicts.
    ``routing_conflict_ids`` receives every routing-field conflict identity, not
    just the sampled ones, so auto-approval cannot promote a conflicted route.
    ``active_merge_conflicts`` receives the bounded sample of fill-only conflicts
    found on run rows already placed in the active or rejected bucket; those rows
    are compared read-only and never changed.
    """
    placed_rows = {
        source_identity(row): row
        for bucket in ("active", "rejected")
        for row in current[bucket]
        if source_identity(row)
    }
    merged, _, _ = merge_run_pending_rows(
        current["pending"],
        run_pending,
        placed_ids=placed_rows,
        placed_rows=placed_rows,
        tombstones=tombstones,
        audit=merge_audit,
        conflicts=merge_conflicts,
        active_conflicts=active_merge_conflicts,
        routing_conflict_ids=routing_conflict_ids,
    )
    return merged


def _shared_bucket_state(
    current_state: Mapping[str, Any] | None,
) -> JsonState:
    source_state = current_state or {}

    def _rows(key: str) -> list[dict[str, Any]]:
        value = source_state.get(key)
        if not isinstance(value, Sequence) or isinstance(value, (str, bytes)):
            return []
        return [dict(row) for row in value if isinstance(row, Mapping)]

    return {
        "active": _rows("active"),
        "pending": _rows("pending"),
        "rejected": _rows("rejected"),
    }


def _write_json_exports(
    *,
    active_path: Path,
    pending_path: Path,
    rejected_path: Path,
    state: JsonState,
    tombstones: dict[str, dict[str, Any]],
    save_registry_state_atomic: Callable[..., Any],
    save_json_atomic: Callable[..., Any],
    storage_snapshot: Mapping[str, Mapping[str, Any]] | None = None,
    metadata_cache: dict[str, tuple[dict[str, Any], str]] | None = None,
) -> None:
    save_kwargs: dict[str, Any] = {}
    if storage_snapshot is not None and callable_accepts_kwarg(
        save_registry_state_atomic, "storage_snapshot"
    ):
        save_kwargs["storage_snapshot"] = storage_snapshot
    if metadata_cache is not None and callable_accepts_kwarg(
        save_registry_state_atomic, "metadata_cache"
    ):
        save_kwargs["metadata_cache"] = metadata_cache
    save_registry_state_atomic(active_path, pending_path, rejected_path, state, **save_kwargs)
    save_json_atomic(Path(active_path).with_name("source-registry-tombstones.json"), tombstones)


def apply_discovery_approval_to_authority(
    *,
    active_path: Path,
    pending_path: Path,
    rejected_path: Path,
    pending_rows: Sequence[Mapping[str, Any]],
    report: dict[str, Any],
    auto_approve_enabled: bool,
    tombstones: Mapping[str, Any],
    approval_state_path: Path,
    now_iso_fn: Callable[[], str],
    save_registry_state_atomic: Callable[..., Any],
    save_json_atomic: Callable[..., Any],
    load_json_array: Callable[..., Any],
    merge_audit: dict[str, int] | None = None,
    merge_conflicts: list[dict[str, Any]] | None = None,
    active_merge_conflicts: list[dict[str, Any]] | None = None,
    lock_timeout_s: float | None = None,
    current_state: Mapping[str, Any] | None = None,
    current_state_signature: Any | None = None,
) -> tuple[JsonState, int, str]:
    """Merge and publish a discovery run; return (state, approved, authority).

    The run contributes pending candidates only: they are unioned into the
    current pending bucket (current rows win on identity, because they may carry
    admin edits) and the approval policy then runs against that merged state.
    The authority keeps its own active/rejected buckets, so a stale run snapshot
    cannot overwrite a concurrent admin decision. Publishing through the current
    authority under the write lock keeps that read-merge-write atomic.

    The published state is the registry read view (normalized identities plus
    the safe conflict automation every reader applies), not the stored rows.
    Without it the run report and the storage summary counted rows the registry
    tab never showed, for example the 13 rows a mid-run auto-heal demoted.
    """
    data_dir = Path(active_path).resolve().parent
    with source_registry_write_lock(data_dir, timeout_s=lock_timeout_s):
        store = _open_store(data_dir)
        try:
            runtime: SourceRegistryRuntimeStore | None = None
            current: JsonState
            current_tombstones: dict[str, dict[str, Any]] = {}
            authority = "json"
            metadata_cache: dict[str, tuple[dict[str, Any], str]] = {}
            storage_caches: dict[str, dict[str, Any]] = {}
            shared_signature_ok = current_state is not None and (
                current_state_signature is None
                or current_state_signature
                == _registry_json_storage_signature(active_path, pending_path, rejected_path)
            )
            mode = _read_authority_mode(store) if store is not None else "json"
            if store is not None and mode == "sqlite":
                runtime = SourceRegistryRuntimeStore(store)
                current, current_tombstones, _pinned_generation = (
                    _read_published_generation_snapshot(runtime)
                )
                authority = "sqlite"
            elif store is not None and mode != "json":
                raise BaluffoStoreError(
                    f"source registry authority mode is not readable: {mode or 'unknown'}"
                )
            elif shared_signature_ok:
                current = _shared_bucket_state(current_state)
            else:
                current = _json_bucket_state(
                    active_path=active_path,
                    pending_path=pending_path,
                    rejected_path=rejected_path,
                    load_json_array=load_json_array,
                    metadata_cache=metadata_cache,
                    storage_caches=storage_caches,
                )
            publish_storage_snapshot = _bucket_storage_snapshot(
                active_path, pending_path, rejected_path, storage_caches
            )
            publish_metadata_cache = metadata_cache if storage_caches else None

            merged_tombstones = {
                **dict(tombstones or {}),
                **current_tombstones,
            }
            routing_conflict_ids: set[str] = set()
            merged_pending = _merge_pending_rows(
                current=current,
                run_pending=[dict(row) for row in pending_rows if isinstance(row, Mapping)],
                tombstones=merged_tombstones,
                merge_audit=merge_audit,
                merge_conflicts=merge_conflicts,
                active_merge_conflicts=active_merge_conflicts,
                routing_conflict_ids=routing_conflict_ids,
            )
            merged: JsonState = {
                "active": current["active"],
                "pending": merged_pending,
                "rejected": current["rejected"],
            }
            next_state, approved = apply_discovery_auto_approval(
                merged,
                report,
                auto_approve_enabled=auto_approve_enabled,
                approval_state_path=approval_state_path,
                blocked_ids=routing_conflict_ids,
                now_iso_fn=now_iso_fn,
            )
            # Store and report the view every reader shows. A row the safe
            # automation demotes is pending here even when the run's start
            # snapshot still had it active.
            next_state = apply_registry_read_view(
                next_state, load_source_state_payload(active_path)
            )
            if runtime is not None:
                publish_error: Exception | None = None
                for attempt in range(2):
                    try:
                        _publish_authority_state(
                            runtime=runtime,
                            state=next_state,
                            tombstones=merged_tombstones,
                            reason="discovery_auto_approval",
                            active_path=active_path,
                            pending_path=pending_path,
                            rejected_path=rejected_path,
                            save_registry_state_atomic=save_registry_state_atomic,
                            save_json_atomic=save_json_atomic,
                            storage_snapshot=publish_storage_snapshot,
                            metadata_cache=publish_metadata_cache,
                        )
                        authority = "sqlite"
                        publish_error = None
                        break
                    except _AUTHORITY_ERRORS as exc:
                        publish_error = exc
                        _record_authority_publish_error(
                            data_dir,
                            "discovery_auto_approval_write_failed",
                            str(exc),
                            {"attempt": attempt + 1, "authorityMode": "sqlite"},
                        )
                if publish_error is not None:
                    raise publish_error
            else:
                _write_json_exports(
                    active_path=active_path,
                    pending_path=pending_path,
                    rejected_path=rejected_path,
                    state=next_state,
                    tombstones=merged_tombstones,
                    save_registry_state_atomic=save_registry_state_atomic,
                    save_json_atomic=save_json_atomic,
                    storage_snapshot=publish_storage_snapshot,
                    metadata_cache=publish_metadata_cache,
                )
            return next_state, approved, authority
        finally:
            if store is not None:
                store.close()


def _load_current_state_under_lock(
    *,
    active_path: Path,
    pending_path: Path,
    rejected_path: Path,
    load_json_array: Callable[..., Any],
    metadata_cache: dict[str, tuple[dict[str, Any], str]] | None = None,
    storage_caches: dict[str, dict[str, Any]] | None = None,
) -> tuple[
    JsonState,
    dict[str, dict[str, Any]],
    str,
    BaluffoStore | None,
    SourceRegistryRuntimeStore | None,
    str | None,
]:
    data_dir = Path(active_path).resolve().parent
    store: BaluffoStore | None = None
    try:
        store = _open_store(data_dir)
        runtime: SourceRegistryRuntimeStore | None = None
        current: JsonState | None = None
        current_tombstones: dict[str, dict[str, Any]] = {}
        authority = "json"
        generation: str | None = None
        if store is not None:
            mode = _read_authority_mode(store)
            if mode == "sqlite":
                runtime = SourceRegistryRuntimeStore(store)
                current, current_tombstones, generation = _read_published_generation_snapshot(
                    runtime
                )
                authority = "sqlite"
            elif mode != "json":
                raise BaluffoStoreError(
                    f"source registry authority mode is not readable: {mode or 'unknown'}"
                )
        if current is None:
            current = _json_bucket_state(
                active_path=active_path,
                pending_path=pending_path,
                rejected_path=rejected_path,
                load_json_array=load_json_array,
                metadata_cache=metadata_cache,
                storage_caches=storage_caches,
            )
            current_tombstones = _json_authority_tombstones(active_path)
        return current, current_tombstones, authority, store, runtime, generation
    except sqlite3.Error as exc:
        if store is not None:
            store.close()
        raise BaluffoStoreError(f"source registry SQLite read failed: {exc}") from exc
    except BaseException:
        if store is not None:
            store.close()
        raise


def load_registry_read_view_with_snapshot(
    *,
    active_path: Path,
    pending_path: Path,
    rejected_path: Path,
    source_state_payload: Mapping[str, Any] | None = None,
    load_json_array: Callable[..., Any] | None = None,
) -> tuple[JsonState, str, dict[str, Any]]:
    """Load the reader view and keep the raw state read for a delta apply."""
    loader = load_json_array or _registry_io.load_json_array
    signature = _registry_json_storage_signature(active_path, pending_path, rejected_path)
    metadata_cache: dict[str, tuple[dict[str, Any], str]] = {}
    storage_caches: dict[str, dict[str, Any]] = {}
    current, tombstones, authority, store, _runtime, generation = _load_current_state_under_lock(
        active_path=active_path,
        pending_path=pending_path,
        rejected_path=rejected_path,
        load_json_array=loader,
        metadata_cache=metadata_cache,
        storage_caches=storage_caches,
    )
    try:
        payload = (
            source_state_payload
            if source_state_payload is not None
            else load_source_state_payload(active_path)
        )
        view = apply_registry_read_view(current, payload)
        snapshot: dict[str, Any] = {
            "current": current,
            "tombstones": tombstones,
            "authority": authority,
            "signature": signature,
            "generation": generation,
            "storage_snapshot": _bucket_storage_snapshot(
                active_path, pending_path, rejected_path, storage_caches
            ),
            "metadata_cache": metadata_cache if storage_caches else None,
            "source_state_payload": payload,
        }
        return view, authority, snapshot
    finally:
        if store is not None:
            store.close()


def load_registry_read_view(
    *,
    active_path: Path,
    pending_path: Path,
    rejected_path: Path,
    source_state_payload: Mapping[str, Any] | None = None,
    load_json_array: Callable[..., Any] | None = None,
    snapshot_out: dict[str, Any] | None = None,
) -> tuple[JsonState, str]:
    """Load the current authority's reader view without mutating it."""
    view, authority, snapshot = load_registry_read_view_with_snapshot(
        active_path=active_path,
        pending_path=pending_path,
        rejected_path=rejected_path,
        source_state_payload=source_state_payload,
        load_json_array=load_json_array,
    )
    if snapshot_out is not None:
        snapshot_out.update(snapshot)
    return view, authority


def _retired_row_on_current(
    active_row: Mapping[str, Any], retired_row: Mapping[str, Any], *, fallback_at: str
) -> dict[str, Any]:
    """Apply retirement metadata to the current authority row, not a stale snapshot."""
    evidence = retired_row.get("retirementEvidence")
    updated = transition_fetch_failure_retire(
        dict(active_row),
        retired_by=str(retired_row.get("stateChangedBy") or "fetch_failure_retirement"),
        at=str(retired_row.get("retiredAt") or fallback_at),
        evidence=evidence if isinstance(evidence, Mapping) else None,
    )
    for key in (
        "candidateState",
        "hiddenFromDefault",
        "pendingReason",
        "retiredAt",
        "retiredReason",
        "retiredBy",
        "retirementEvidence",
    ):
        if key in retired_row:
            updated[key] = retired_row[key]
    return updated


def _resolve_retirement_authority_state(
    *,
    active_path: Path,
    pending_path: Path,
    rejected_path: Path,
    loader: Callable[..., Any],
    store: BaluffoStore | None,
    current_state: Mapping[str, Any] | None,
    current_tombstones: Mapping[str, Any] | None,
    current_state_signature: Any | None,
    current_generation: Any | None,
    metadata_cache: dict[str, tuple[dict[str, Any], str]],
    storage_caches: dict[str, dict[str, Any]],
) -> tuple[JsonState, dict[str, dict[str, Any]], SourceRegistryRuntimeStore | None]:
    if store is not None:
        mode = _read_authority_mode(store)
        if mode == "sqlite":
            runtime = SourceRegistryRuntimeStore(store)
            runtime_generation = _runtime_current_generation(runtime)
            if (
                runtime_generation
                and current_state is not None
                and current_generation is not None
                and str(runtime_generation) == str(current_generation)
            ):
                return (
                    _shared_bucket_state(current_state),
                    dict(current_tombstones or {}),
                    runtime,
                )
            pinned_state, pinned_tombstones, _pinned_generation = (
                _read_published_generation_snapshot(runtime)
            )
            return pinned_state, pinned_tombstones, runtime
        if mode != "json":
            raise BaluffoStoreError(
                f"source registry authority mode is not readable: {mode or 'unknown'}"
            )
    shared_signature_ok = current_state is not None and (
        current_state_signature is None
        or current_state_signature
        == _registry_json_storage_signature(active_path, pending_path, rejected_path)
    )
    if shared_signature_ok:
        return (
            _shared_bucket_state(current_state),
            dict(current_tombstones)
            if current_tombstones is not None
            else _json_authority_tombstones(active_path),
            None,
        )
    return (
        _json_bucket_state(
            active_path=active_path,
            pending_path=pending_path,
            rejected_path=rejected_path,
            load_json_array=loader,
            metadata_cache=metadata_cache,
            storage_caches=storage_caches,
        ),
        _json_authority_tombstones(active_path),
        None,
    )


def apply_registry_retirement_delta_to_authority(
    *,
    active_path: Path,
    pending_path: Path,
    rejected_path: Path,
    retired_rows: Sequence[Mapping[str, Any]],
    reason: str,
    source_state_payload: Mapping[str, Any] | None = None,
    load_json_array: Callable[..., Any] | None = None,
    save_registry_state_atomic: Callable[..., Any] | None = None,
    save_json_atomic: Callable[..., Any] | None = None,
    lock_timeout_s: float | None = None,
    current_state: Mapping[str, Any] | None = None,
    current_tombstones: Mapping[str, Any] | None = None,
    current_state_signature: Any | None = None,
    current_generation: Any | None = None,
    current_storage_snapshot: Mapping[str, Mapping[str, Any]] | None = None,
    current_metadata_cache: dict[str, tuple[dict[str, Any], str]] | None = None,
    current_source_state_payload: Mapping[str, Any] | None = None,
) -> tuple[JsonState, dict[str, Any], str]:
    """Move active rows to hidden pending under the authority lock and publish.

    The delta is applied to the current authority state, so concurrent admin edits
    to the row survive; only the retirement lifecycle and audit fields change.
    SQLite is published first when it is the authority, mirroring
    ``apply_discovery_approval_to_authority``; JSON exports are regenerated from
    the read view every reader sees.
    """
    loader = load_json_array or _registry_io.load_json_array
    save_state = save_registry_state_atomic or _registry_io.save_registry_state_atomic
    save_json = save_json_atomic or _registry_io.save_json_atomic
    requested = [dict(row) for row in retired_rows if isinstance(row, Mapping)]
    retired_lookup: dict[str, dict[str, Any]] = {}
    for row in requested:
        identity = source_identity(row)
        if identity:
            retired_lookup[identity] = row
    data_dir = Path(active_path).resolve().parent
    with source_registry_write_lock(data_dir, timeout_s=lock_timeout_s):
        store = _open_store(data_dir)
        metadata_cache = dict(current_metadata_cache or {})
        storage_caches: dict[str, dict[str, Any]] = {}
        try:
            current, tombstones, runtime = _resolve_retirement_authority_state(
                active_path=active_path,
                pending_path=pending_path,
                rejected_path=rejected_path,
                loader=loader,
                store=store,
                current_state=current_state,
                current_tombstones=current_tombstones,
                current_state_signature=current_state_signature,
                current_generation=current_generation,
                metadata_cache=metadata_cache,
                storage_caches=storage_caches,
            )
            publish_storage_snapshot = (
                current_storage_snapshot
                if current_storage_snapshot is not None and not storage_caches
                else _bucket_storage_snapshot(
                    active_path, pending_path, rejected_path, storage_caches
                )
            )
            publish_metadata_cache = (
                current_metadata_cache
                if current_storage_snapshot is not None and not storage_caches
                else (metadata_cache if storage_caches else None)
            )
            fallback_at = str(next(iter(retired_lookup.values()), {}).get("retiredAt") or "")
            kept_active: list[dict[str, Any]] = []
            moved: list[dict[str, Any]] = []
            matched_ids: set[str] = set()
            for active_row in current["active"]:
                identity = source_identity(active_row)
                retired = retired_lookup.get(identity)
                if retired is None:
                    kept_active.append(dict(active_row))
                    continue
                moved.append(_retired_row_on_current(active_row, retired, fallback_at=fallback_at))
                matched_ids.add(identity)
            moved_ids = {source_identity(row) for row in moved}
            pending = [
                dict(row) for row in current["pending"] if source_identity(row) not in moved_ids
            ]
            pending.extend(moved)
            raw_state: JsonState = {
                "active": kept_active,
                "pending": pending,
                "rejected": [dict(row) for row in current["rejected"]],
            }
            payload = (
                source_state_payload
                if source_state_payload is not None
                else (
                    current_source_state_payload
                    if current_source_state_payload is not None
                    else load_source_state_payload(active_path)
                )
            )
            next_state = apply_registry_read_view(raw_state, payload)
            publish_authority = "json"
            if runtime is not None:
                publish_error: Exception | None = None
                for attempt in range(2):
                    try:
                        _publish_authority_state(
                            runtime=runtime,
                            state=next_state,
                            tombstones=tombstones,
                            reason=reason,
                            active_path=active_path,
                            pending_path=pending_path,
                            rejected_path=rejected_path,
                            save_registry_state_atomic=save_state,
                            save_json_atomic=save_json,
                            storage_snapshot=publish_storage_snapshot,
                            metadata_cache=publish_metadata_cache,
                        )
                        publish_authority = "sqlite"
                        publish_error = None
                        break
                    except _AUTHORITY_ERRORS as exc:
                        publish_error = exc
                        _record_authority_publish_error(
                            data_dir,
                            f"{reason}_write_failed",
                            str(exc),
                            {"attempt": attempt + 1, "authorityMode": "sqlite"},
                        )
                if publish_error is not None:
                    raise publish_error
            else:
                _write_json_exports(
                    active_path=active_path,
                    pending_path=pending_path,
                    rejected_path=rejected_path,
                    state=next_state,
                    tombstones=tombstones,
                    save_registry_state_atomic=save_state,
                    save_json_atomic=save_json,
                    storage_snapshot=publish_storage_snapshot,
                    metadata_cache=publish_metadata_cache,
                )
            missing_active_ids = sorted(
                source_id
                for source_id, row in ((str(row.get("id") or ""), row) for row in requested)
                if source_identity(row) and source_identity(row) not in matched_ids
            )
            return (
                next_state,
                {
                    "requested": len(requested),
                    "retired": len(moved),
                    "matchedSourceIds": sorted(matched_ids),
                    "missingActiveIds": missing_active_ids,
                },
                publish_authority,
            )
        finally:
            if store is not None:
                store.close()


__all__ = [
    "apply_discovery_approval_to_authority",
    "apply_registry_retirement_delta_to_authority",
    "load_registry_read_view",
    "read_source_registry_authority_mode",
]
