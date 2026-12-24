"""Sync service for Baluffo admin bridge.

This module extracts the sync business logic from admin_bridge.py
to improve modularity and reduce the "God Object" complexity.

The SyncService class provides:
- Configuration management (load, update, test sync config)
- Status tracking (get sync status payload)
- Sync operations (pull, push sources)
- Task management (start sync tasks, wait for completion)

AI boundary owns: sync configuration, status payloads, push/pull orchestration, and sync task launch behavior.
AI boundary implement in: this file for bridge sync orchestration; low-level sync state and source sync IO stay in dedicated leaves.
AI boundary search before contracts: sync routes, post admin routes, sync state helpers, and frontend sync callers.
AI boundary verify: `npm run lint:repo-guardrails` plus focused sync service tests.
"""

from __future__ import annotations

import contextlib
import os
import sqlite3
import threading
import time
import uuid
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol, cast

from src.bridge import storage_health as storage_health_mod
from src.bridge import sync_task_flow as _sync_task_flow
from src.bridge.sync_state import (
    SYNC_CONFIG_LOCK,
    SYNC_STATE_LOCK,
    SyncState,
    now_iso,
    now_utc,
)
from src.bridge.sync_timing import (
    SyncTimingRecorder,
    append_sync_timing_record,
    load_sync_timing_history,
)
from src.shared.json_shapes import as_json_object
from src.shared.profile_utils import run_profiled
from src.shared.utils import parse_iso as parse_iso_from_utils
from src.source_registry import load_json_object, save_json_atomic
from src.source_registry_pending_pool import pending_pool_counts
from src.storage.task_runtime import TaskRuntimeStore

_SYNC_SHARD_FIELD_NAMES = (
    "snapshotFormat",
    "shardCount",
    "changedShardCount",
    "shardsPushedBytes",
    "shardsReadBytes",
    "totalShardBytes",
    "manifestSizeBytes",
    "shardCapBytes",
    "shardHashes",
)
_STARTUP_SYNC_ERRORS = (RuntimeError, OSError, sqlite3.Error, TypeError, ValueError)
# Progress-driven sync beat throttle. Keep it well below
# lifecycle_cleanup.SYNC_STALL_CAP_SECONDS so a progressing sync refreshes its
# row before the reaper's stall cap closes it.
SYNC_LIFECYCLE_HEARTBEAT_S = 30.0


def _beat_sync_lifecycle(
    lifecycle: Any,
    run_id: str,
    *,
    last_beat: list[float | None],
    clock: Callable[[], float] = time.monotonic,
) -> None:
    """Refresh the sync row's lease from worker progress, at most once per interval.

    The beat is driven by progress, not a timer: a wedged pull or push reports
    nothing, so its heartbeat goes cold and the reaper's sync stall cap closes
    it. Throttling keeps a per-shard progress stream from writing the ledger on
    every event.
    """
    now = clock()
    previous = last_beat[0]
    if previous is not None and now - previous < SYNC_LIFECYCLE_HEARTBEAT_S:
        return
    last_beat[0] = now
    with contextlib.suppress(*_STARTUP_SYNC_ERRORS):
        lifecycle.heartbeat_run(run_id, "sync", heartbeat_at=now_iso())


_PENDING_POOL_COUNT_KEYS = ("pendingParkedCount", "pendingReviewBacklogCount")


def _pending_pool_progress_fields(source: Mapping[str, Any]) -> dict[str, int]:
    return {key: int(source.get(key) or 0) for key in _PENDING_POOL_COUNT_KEYS if key in source}


def _local_pending_pool_fields(pool: Mapping[str, Any], *, pending_total: int) -> dict[str, int]:
    if int(pool.get("pendingCount") or 0) != int(pending_total or 0):
        return {}
    return {key: int(pool.get(key) or 0) for key in _PENDING_POOL_COUNT_KEYS}


def _sync_shard_fields(payload: Mapping[str, Any]) -> dict[str, Any]:
    if not isinstance(payload, Mapping):
        return {}
    fields: dict[str, Any] = {}
    if "snapshotFormat" in payload:
        fields["snapshotFormat"] = str(payload.get("snapshotFormat") or "")
    for key in _SYNC_SHARD_FIELD_NAMES:
        if key in {"snapshotFormat", "shardHashes"} or key not in payload:
            continue
        fields[key] = int(payload.get(key) or 0)
    if "shardHashes" in payload:
        fields["shardHashes"] = dict(payload.get("shardHashes") or {})
    return fields


class SourceSyncModule(Protocol):
    """Protocol for the source_sync module interface."""

    def config_status(self, config: Any) -> dict[str, Any]: ...
    def resolve_sync_config(
        self, settings: dict[str, Any] | None = None, env: Mapping[str, str] | None = None
    ) -> Any: ...
    def read_remote_snapshot(self, config: Any) -> dict[str, Any]: ...
    def pull_and_merge_sources(
        self,
        config: Any,
        local_state: dict[str, Any],
        *,
        progress_callback: Callable[..., None] | None = None,
        known_remote_sha: str = "",
    ) -> dict[str, Any]: ...
    def push_sources_snapshot(self, config: Any, state: dict[str, Any]) -> dict[str, Any]: ...
    def rate_limit_payload(self) -> dict[str, Any]: ...


class BridgeLogFunc(Protocol):
    """Protocol for the bridge_log function."""

    def __call__(self, level: str, message: str, **fields: Any) -> None: ...


class LoadStateFunc(Protocol):
    """Protocol for load_state function."""

    def __call__(self) -> dict[str, list[dict[str, Any]]]: ...


class PersistStateFunc(Protocol):
    """Protocol for persist_state function."""

    def __call__(
        self, state: dict[str, list[dict[str, Any]]]
    ) -> dict[str, list[dict[str, Any]]]: ...


class SummarizeStateFunc(Protocol):
    """Protocol for summarize_state function."""

    def __call__(self, state: dict[str, list[dict[str, Any]]]) -> dict[str, int]: ...


class SyncService:
    """Service for managing source synchronization with GitHub.

    This class encapsulates all sync-related business logic, providing
    a clean interface for configuration, operations, and task management.

    Dependencies are injected via constructor for testability and modularity.
    """

    def __init__(
        self,
        data_dir: Path,
        source_sync: SourceSyncModule,
        bridge_log: BridgeLogFunc,
        load_state: LoadStateFunc,
        persist_state: PersistStateFunc,
        summarize_state: SummarizeStateFunc,
        ops_state_lock: threading.RLock,
        get_security_defaults: Callable[[], dict[str, Any]],
        sync_state: SyncState | None = None,
        get_registry_auto_heal_report: Callable[[], dict[str, Any]] | None = None,
        task_lifecycle: Any | None = None,
        task_runtime_store: Callable[[], TaskRuntimeStore] | None = None,
        pipeline_active: Callable[[], bool] | None = None,
    ):
        """Initialize SyncService with dependencies.

        Args:
            data_dir: Base data directory for sync files
            source_sync: The source_sync module (or mock for testing)
            bridge_log: Logging function
            load_state: Function to load registry state
            persist_state: Function to persist registry state
            summarize_state: Function to summarize registry state
            ops_state_lock: Lock for operations state
            get_security_defaults: Function to get security defaults
            sync_state: Optional SyncState instance (created if not provided)
        """
        self._data_dir = data_dir
        self._source_sync = source_sync
        self._bridge_log = bridge_log
        self._load_state = load_state
        self._persist_state = persist_state
        self._summarize_state = summarize_state
        self._ops_state_lock = ops_state_lock
        self._get_security_defaults = get_security_defaults
        self._get_registry_auto_heal_report = get_registry_auto_heal_report or (
            lambda: {
                "autoHealed": False,
                "duplicateSourceIdCount": 0,
                "duplicates": [],
                "safeAutomation": {
                    "autoDemoted": False,
                    "demoted": 0,
                    "skipped": 0,
                    "applied": [],
                    "skippedRows": [],
                },
            }
        )
        self._task_lifecycle = task_lifecycle
        self._task_runtime_store = task_runtime_store
        self._pipeline_active = pipeline_active

        # Initialize sync state
        self._sync_state = sync_state or SyncState(data_dir=data_dir)

        # Path for sync config
        self._sync_config_path = data_dir / "source-sync-config.json"
        self._sync_live_task_path = data_dir / "sync-live-task.json"
        self._sync_timing_history_path = data_dir / "sync-timing-history.json"

        # Initialize sync config
        self._sync_config = self._resolve_effective_sync_config()

    def _runtime_store(self) -> TaskRuntimeStore:
        if self._task_runtime_store is not None:
            return self._task_runtime_store()
        return TaskRuntimeStore(
            storage_health_mod.get_storage_store(self._data_dir),
            now_iso=now_iso,
        )

    def _storage_mode(self, runtime_store: TaskRuntimeStore, surface: str) -> str:
        return str(runtime_store.store.get_authority_modes().get(surface) or "json").strip().lower()

    def _record_storage_diagnostic(
        self,
        *,
        surface: str,
        code: str,
        ok: bool = False,
        message: str = "",
        details: dict[str, Any] | None = None,
    ) -> None:
        storage_health_mod.record_storage_diagnostic(
            self._data_dir,
            surface=surface,
            code=code,
            ok=ok,
            message=message,
            details=dict(details or {}),
        )

    def _rollback_storage_surface(
        self, runtime_store: TaskRuntimeStore, surface: str, code: str
    ) -> None:
        if surface == "sourceRegistry":
            self._record_storage_diagnostic(
                surface=surface,
                code=f"{code}_rollback_refused",
                ok=False,
                message="sourceRegistry rollback to json refused",
            )
            return
        try:
            runtime_store.store.set_authority_mode(surface, "json", reason=code)
        except (RuntimeError, OSError, sqlite3.Error, TypeError, ValueError) as exc:
            self._record_storage_diagnostic(
                surface=surface,
                code=f"{code}_rollback_failed",
                ok=False,
                message=str(exc),
            )

    def _write_shadow_surface(
        self,
        surface: str,
        payload: dict[str, Any],
        *,
        write: Callable[[TaskRuntimeStore, dict[str, Any]], object],
        ok_code: str,
        failed_code: str,
    ) -> None:
        """Best-effort shadow write of ``payload`` to ``surface``.

        Skips silently unless the surface's storage mode is ``shadow``/``sqlite``;
        a failed write rolls the surface back to JSON and records a diagnostic.
        """
        runtime_store: TaskRuntimeStore | None = None
        try:
            runtime_store = self._runtime_store()
            if self._storage_mode(runtime_store, surface) not in {"shadow", "sqlite"}:
                return
            write(runtime_store, payload)
            self._record_storage_diagnostic(
                surface=surface,
                code=ok_code,
                ok=True,
                details={"runId": str(payload.get("runId") or "")},
            )
        except (RuntimeError, OSError, sqlite3.Error, TypeError, ValueError) as exc:
            if runtime_store is not None:
                self._rollback_storage_surface(runtime_store, surface, failed_code)
            self._record_storage_diagnostic(
                surface=surface,
                code=failed_code,
                ok=False,
                message=str(exc),
            )

    def _record_sync_task_event(self, event: dict[str, Any]) -> None:
        self._write_shadow_surface(
            "taskEvents",
            event,
            write=lambda store, payload: store.append_task_event(payload),
            ok_code="task_event_shadow_write_ok",
            failed_code="task_event_shadow_write_failed",
        )

    def _upsert_sync_run(self, entry: dict[str, Any]) -> None:
        self._write_shadow_surface(
            "syncRuns",
            entry,
            write=lambda store, payload: store.upsert_sync_run(payload),
            ok_code="sync_run_shadow_write_ok",
            failed_code="sync_run_shadow_write_failed",
        )

    # === Configuration Methods ===

    def _normalize_sync_settings(self, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        """Normalize sync settings payload.

        Args:
            payload: Raw settings payload

        Returns:
            Normalized settings dict with 'enabled' key
        """
        security_defaults = self._get_security_defaults()
        data = payload if isinstance(payload, dict) else {}
        enabled_raw = data.get("enabled", bool(security_defaults["github_app_enabled_default"]))
        if isinstance(enabled_raw, bool):
            enabled = enabled_raw
        else:
            enabled = str(enabled_raw or "").strip().lower() not in {"", "0", "false", "no", "off"}
        return {"enabled": bool(enabled)}

    def load_saved_sync_settings(self) -> dict[str, Any]:
        """Load saved sync settings from file.

        Returns:
            Settings dict or empty dict if not configured
        """
        raw = load_json_object(self._sync_config_path, {})
        if isinstance(raw, dict) and "enabled" in raw:
            return self._normalize_sync_settings(raw)
        return {}

    def _resolve_effective_sync_config(self) -> Any:
        """Resolve the effective sync configuration.

        Returns:
            SyncConfig from source_sync module
        """
        return self._source_sync.resolve_sync_config(
            settings=self.load_saved_sync_settings(), env=os.environ
        )

    def refresh_sync_config(self) -> Any:
        """Refresh and return the current sync configuration.

        Updates the internal _sync_config and returns it.

        Returns:
            The current SyncConfig
        """
        with SYNC_CONFIG_LOCK:
            self._sync_config = self._resolve_effective_sync_config()
            import src.bridge.sync_state as state_module

            state_module.SYNC_CONFIG = self._sync_config
            return self._sync_config

    def get_saved_sync_config_payload(self) -> dict[str, Any]:
        """Get the saved sync config as a payload dict.

        Returns:
            Dict with 'enabled' key
        """
        settings = self.load_saved_sync_settings()
        if "enabled" in settings:
            return {"enabled": bool(settings.get("enabled"))}
        return {
            "enabled": bool(
                self._source_sync.config_status(self.refresh_sync_config()).get("enabled")
            )
        }

    def update_saved_sync_settings(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Update saved sync settings.

        Args:
            payload: New settings to save

        Returns:
            The normalized settings that were saved
        """
        normalized = self._normalize_sync_settings(payload)
        save_json_atomic(self._sync_config_path, normalized)
        self.refresh_sync_config()
        return normalized

    def test_sync_config(self) -> dict[str, Any]:
        """Test the sync configuration.

        Returns:
            Dict with test results
        """
        config = self.refresh_sync_config()
        guard = self._sync_guard()
        if guard:
            return guard
        remote = self._source_sync.read_remote_snapshot(config)
        return {
            "ok": True,
            "remoteFound": bool(remote.get("exists")),
            "remoteSha": str(remote.get("sha") or ""),
            "message": "GitHub sync connection verified.",
        }

    # === Status Methods ===

    def _sync_guard(self) -> dict[str, Any] | None:
        """Check if sync is enabled and configured.

        Returns:
            None if sync is ready, or error dict if not
        """
        config_status = self._source_sync.config_status(self.refresh_sync_config())
        if not config_status.get("enabled"):
            return {"ok": False, "error": "Sync is disabled", "config": config_status}
        if not config_status.get("ready"):
            return {"ok": False, "error": "Sync is not configured", "config": config_status}
        return None

    def get_sync_status_payload(self) -> dict[str, Any]:
        """Get comprehensive sync status payload.

        Returns:
            Dict with config, savedConfig, and runtime state
        """
        from src.app_version import get_app_version

        config_status = self._source_sync.config_status(self.refresh_sync_config())
        with SYNC_STATE_LOCK:
            runtime_state = {**self._sync_state.get_sync_status()}
        rate_limit_payload = getattr(self._source_sync, "rate_limit_payload", None)
        if callable(rate_limit_payload):
            runtime_state["rateLimit"] = as_json_object(rate_limit_payload())
        else:
            # `source_sync_runtime` drags in cryptography's Fernet layer; this fallback
            # branch is the only caller on the bridge side, so keep it off startup.
            from src import source_sync_runtime

            runtime_state["rateLimit"] = as_json_object(
                source_sync_runtime.rate_limit_payload(self._source_sync)
            )
        timing_history = load_sync_timing_history(self._sync_timing_history_path)
        return {
            "ok": True,
            "appVersion": get_app_version(),
            "config": config_status,
            "savedConfig": self.get_saved_sync_config_payload(),
            "runtime": runtime_state,
            "registryAutoHeal": self._get_registry_auto_heal_report(),
            "timing": timing_history[-1] if timing_history else {},
            "timingHistory": timing_history,
        }

    def sync_config_status(self) -> dict[str, Any]:
        return self._source_sync.config_status(self.refresh_sync_config())

    def set_sync_status(
        self,
        *,
        action: str = "",
        result: str = "",
        error: str = "",
        pulled: bool = False,
        pushed: bool = False,
        last_pull_remote_sha: str | None = None,
        last_pull_remote_generated_at: str | None = None,
        last_pull_snapshot_format: str | None = None,
    ) -> None:
        self._sync_state.set_sync_status(
            action=action,
            result=result,
            error=error,
            pulled=bool(pulled),
            pushed=bool(pushed),
            last_pull_remote_sha=last_pull_remote_sha,
            last_pull_remote_generated_at=last_pull_remote_generated_at,
            last_pull_snapshot_format=last_pull_snapshot_format,
        )

    # === Sync Operations ===

    def sync_pull_sources(
        self, *, progress_callback: Callable[..., None] | None = None
    ) -> dict[str, Any]:
        """Pull sources from remote and merge with local.

        Returns:
            Dict with pull results
        """
        guard = self._sync_guard()
        if guard:
            return guard

        timing = SyncTimingRecorder()
        emit_progress = progress_callback or (lambda **_kwargs: None)
        emit_progress(
            phase_key="prepare",
            phase_label="Preparing sync pull",
            counts={"action": "pull"},
            event_level="info",
            message="Preparing sync pull.",
        )
        with timing.record_stage("loadLocalRegistry"):
            local_state = self._load_state()
        runtime_state = self._sync_state.load_sync_runtime_state()
        local_has_synced_rows = bool(local_state.get("active") or local_state.get("pending"))
        known_remote_sha = (
            str(runtime_state.get("lastPullRemoteSha") or "") if local_has_synced_rows else ""
        )
        emit_progress(
            phase_key="remote_read",
            phase_label="Reading remote manifest",
            counts={"action": "pull"},
            event_level="muted",
            message="Reading remote source-sync manifest.",
        )
        with timing.record_stage("pullMergeRemote"):
            result = run_profiled(
                self._source_sync.pull_and_merge_sources,
                self._sync_config,
                local_state,
                profile_name="sync_pull_merge",
                progress_callback=emit_progress,
                known_remote_sha=known_remote_sha,
            )
        merged_state = local_state
        if isinstance(result.get("mergedState"), dict):
            merged_state = cast(dict[str, list[dict[str, Any]]], result.get("mergedState"))
        emit_progress(
            phase_key="merge_apply",
            phase_label="Applying remote changes",
            counts={
                "action": "pull",
                "changed": bool(result.get("changed")),
                "remoteFound": bool(result.get("remoteFound")),
            },
            event_level="muted",
            message="Applying remote sync results.",
        )

        summary_state = local_state
        if bool(result.get("changed")):
            emit_progress(
                phase_key="persist_state",
                phase_label="Persisting merged state",
                counts={"action": "pull"},
                event_level="muted",
                message="Persisting merged registry state.",
            )
            with timing.record_stage("applyLocal"):
                persisted_state = self._persist_state(merged_state)
            summary_state = persisted_state if isinstance(persisted_state, dict) else merged_state

        self.set_sync_status(
            action="pull",
            result="ok",
            pulled=True,
            error="",
            last_pull_remote_sha=str(result.get("remoteSha") or ""),
            last_pull_remote_generated_at=str(result.get("remoteGeneratedAt") or ""),
            last_pull_snapshot_format=str(result.get("snapshotFormat") or ""),
        )

        counters = as_json_object(result.get("counters"))
        if counters:
            self._sync_state.save_sync_runtime_state({"counters": counters})

        with timing.record_stage("summarizeLocal"):
            summary = self._summarize_state(summary_state)
        timing_record = timing.finish(
            {
                "action": "pull",
                "ok": True,
                "changed": bool(result.get("changed")),
                "remoteFound": bool(result.get("remoteFound")),
                "pushed": False,
                "pulled": True,
                "skipped": bool(result.get("skipped")),
                "skipReason": str(result.get("skipReason") or ""),
                "shardReadDurationMs": int(result.get("shardReadDurationMs") or 0),
                **_sync_shard_fields(result),
            }
        )
        append_sync_timing_record(self._sync_timing_history_path, timing_record)
        pull_progress_counts = {
            "action": "pull",
            "activeCount": int(summary.get("activeCount") or 0),
            "pendingCount": int(summary.get("pendingCount") or 0),
            "rejectedCount": int(summary.get("rejectedCount") or 0),
            "changed": bool(result.get("changed")),
            "skipped": bool(result.get("skipped")),
        }
        pull_progress_counts.update(_pending_pool_progress_fields(summary))
        emit_progress(
            phase_key="finalize",
            phase_label="Finalizing pull",
            counts=pull_progress_counts,
            event_level="success",
            message="Sync pull skipped; remote manifest unchanged."
            if bool(result.get("skipped"))
            else "Sync pull summary updated.",
        )
        return {
            "ok": True,
            "changed": bool(result.get("changed")),
            "remoteFound": bool(result.get("remoteFound")),
            "remoteSha": str(result.get("remoteSha") or ""),
            "remoteGeneratedAt": str(result.get("remoteGeneratedAt") or ""),
            "skipped": bool(result.get("skipped")),
            "skipReason": str(result.get("skipReason") or ""),
            **_sync_shard_fields(result),
            "counters": counters,
            "summary": summary,
            "timing": timing_record,
        }

    def sync_push_sources(
        self,
        *,
        progress_callback: Callable[..., None] | None = None,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        """Push local sources snapshot to remote.

        Args:
            progress_callback: Optional live-task progress sink.
            dry_run: Preview the push without writing anything to the remote.

        Returns:
            Dict with push results
        """
        guard = self._sync_guard()
        if guard:
            return guard

        timing = SyncTimingRecorder()
        emit_progress = progress_callback or (lambda **_kwargs: None)
        action = "preview" if dry_run else "push"
        runtime_state = self._sync_state.load_sync_runtime_state()
        known_remote_sha = str(runtime_state.get("lastPushRemoteSha") or "")
        known_local_revision = str(runtime_state.get("lastPushLocalRevision") or "")
        emit_progress(
            phase_key="prepare",
            phase_label="Preparing sync preview" if dry_run else "Preparing sync push",
            counts={"action": action},
            event_level="info",
            message="Preparing sync preview." if dry_run else "Preparing sync push.",
        )
        with timing.record_stage("loadLocalRegistry"):
            state = self._load_state()
        local_pending_pool = pending_pool_counts(state.get("pending") or [])
        emit_progress(
            phase_key="snapshot_build",
            phase_label="Building local snapshot",
            counts={
                "action": action,
                "activeCount": len(state.get("active") or []),
                "pendingCount": len(state.get("pending") or []),
                "pendingParkedCount": int(local_pending_pool["pendingParkedCount"]),
                "pendingReviewBacklogCount": int(local_pending_pool["pendingReviewBacklogCount"]),
                "rejectedCount": len(state.get("rejected") or []),
            },
            event_level="muted",
            message="Building local source snapshot.",
        )
        emit_progress(
            phase_key="remote_write",
            phase_label="Comparing remote snapshot" if dry_run else "Writing remote snapshot",
            counts={"action": action},
            event_level="muted",
            message="Comparing local and remote snapshots."
            if dry_run
            else "Writing remote snapshot.",
        )
        with timing.record_stage("pushRemote"):
            result = run_profiled(
                self._source_sync.push_sources_snapshot,
                self._sync_config,
                state,
                dry_run=dry_run,
                known_remote_sha=known_remote_sha,
                known_local_revision=known_local_revision,
                profile_name="sync_push_preview" if dry_run else "sync_push_remote",
                progress_callback=emit_progress,
            )
        snapshot = as_json_object(result.get("snapshot"))
        pushed = bool(result.get("pushed", True))
        size_bytes = int(result.get("sizeBytes") or 0)
        max_snapshot_size_bytes = int(result.get("maxSnapshotSizeBytes") or 0)
        size_warning = bool(result.get("sizeWarning"))
        shard_fields = _sync_shard_fields(result)
        warnings = [str(item) for item in list(result.get("warnings") or []) if str(item or "")]
        detail_timing = as_json_object(result.get("detailTiming"))
        remote_timing = as_json_object(result.get("remoteTiming"))
        if size_warning:
            self._bridge_log(
                "warn",
                "sync_push_snapshot_size_warning",
                sizeBytes=size_bytes,
                maxSnapshotSizeBytes=max_snapshot_size_bytes,
            )

        with timing.record_stage("summarizeSnapshot"):
            result_counts = as_json_object(result.get("counts"))
            counts = (
                {
                    "active": int(result_counts.get("active") or 0),
                    "pending": int(result_counts.get("pending") or 0),
                    "rejected": int(result_counts.get("rejected") or 0),
                }
                if result_counts
                else {
                    "active": len(snapshot.get("active") or []),
                    "pending": len(snapshot.get("pending") or []),
                    "rejected": len(state.get("rejected") or []),
                }
            )
            counts.update(
                _local_pending_pool_fields(local_pending_pool, pending_total=int(counts["pending"]))
            )
        if dry_run:
            preview_record = timing.finish(
                {
                    "action": "preview",
                    "ok": True,
                    "changed": bool(result.get("wouldChange")),
                    "remoteFound": bool(result.get("remotePreviouslyExisted")),
                    "pushed": False,
                    "pulled": False,
                    "noOp": not bool(result.get("wouldChange")),
                    "wouldChange": bool(result.get("wouldChange")),
                    "skipReason": str(result.get("skipReason") or ""),
                    "remoteReadSkipped": bool(result.get("remoteReadSkipped")),
                    "sizeBytes": size_bytes,
                    "maxSnapshotSizeBytes": max_snapshot_size_bytes,
                    "sizeWarning": size_warning,
                    **shard_fields,
                    "warnings": warnings,
                    "detailTiming": detail_timing,
                    "remoteTiming": remote_timing,
                }
            )
            preview_progress_counts = {
                "action": "preview",
                "activeCount": counts["active"],
                "pendingCount": counts["pending"],
                "rejectedCount": counts["rejected"],
                "wouldChange": bool(result.get("wouldChange")),
            }
            preview_progress_counts.update(_pending_pool_progress_fields(counts))
            emit_progress(
                phase_key="finalize",
                phase_label="Finalizing preview",
                counts=preview_progress_counts,
                event_level="success",
                message="Push preview found changes to write."
                if bool(result.get("wouldChange"))
                else "Push preview found nothing to push.",
            )
            return {
                "ok": True,
                "dryRun": True,
                "wouldChange": bool(result.get("wouldChange")),
                "remoteSha": str(result.get("remoteSha") or ""),
                "remotePreviouslyExisted": bool(result.get("remotePreviouslyExisted")),
                "pushed": False,
                "skipped": bool(result.get("skipped", True)),
                "skipReason": str(result.get("skipReason") or ""),
                "remoteReadSkipped": bool(result.get("remoteReadSkipped")),
                "sizeBytes": size_bytes,
                "maxSnapshotSizeBytes": max_snapshot_size_bytes,
                "sizeWarning": size_warning,
                **shard_fields,
                "warnings": warnings,
                "counts": counts,
                "timing": preview_record,
                "remoteTiming": remote_timing,
            }

        self.set_sync_status(
            action="push",
            result="ok",
            pushed=pushed,
            error="",
        )
        local_revision = str(result.get("localRevision") or "")
        remote_sha = str(result.get("remoteSha") or "")
        if (
            local_revision
            and remote_sha
            and (remote_sha != known_remote_sha or local_revision != known_local_revision)
        ):
            self._sync_state.save_sync_runtime_state(
                {
                    "lastPushRemoteSha": remote_sha,
                    "lastPushLocalRevision": local_revision,
                }
            )
        counters = as_json_object(result.get("counters"))
        if counters:
            self._sync_state.save_sync_runtime_state({"counters": counters})
        timing_record = timing.finish(
            {
                "action": "push",
                "ok": True,
                "changed": pushed,
                "remoteFound": bool(result.get("remotePreviouslyExisted")),
                "pushed": pushed,
                "pulled": False,
                "noOp": not pushed,
                "skipReason": str(result.get("skipReason") or ""),
                "remoteReadSkipped": bool(result.get("remoteReadSkipped")),
                "sizeBytes": size_bytes,
                "maxSnapshotSizeBytes": max_snapshot_size_bytes,
                "sizeWarning": size_warning,
                **shard_fields,
                "warnings": warnings,
                "detailTiming": detail_timing,
                "remoteTiming": remote_timing,
            }
        )
        append_sync_timing_record(self._sync_timing_history_path, timing_record)
        push_progress_counts = {
            "action": "push",
            "activeCount": counts["active"],
            "pendingCount": counts["pending"],
            "rejectedCount": counts["rejected"],
        }
        push_progress_counts.update(_pending_pool_progress_fields(counts))
        emit_progress(
            phase_key="finalize",
            phase_label="Finalizing push",
            counts=push_progress_counts,
            event_level="success",
            message="Sync push summary updated."
            if pushed
            else "Sync push skipped; snapshot unchanged.",
        )

        return {
            "ok": True,
            "remoteSha": str(result.get("remoteSha") or ""),
            "remotePreviouslyExisted": bool(result.get("remotePreviouslyExisted")),
            "pushed": pushed,
            "skipped": bool(result.get("skipped")),
            "skipReason": str(result.get("skipReason") or ""),
            "remoteReadSkipped": bool(result.get("remoteReadSkipped")),
            "sizeBytes": size_bytes,
            "maxSnapshotSizeBytes": max_snapshot_size_bytes,
            "sizeWarning": size_warning,
            **shard_fields,
            "warnings": warnings,
            "counters": counters,
            "counts": counts,
            "timing": timing_record,
            "remoteTiming": remote_timing,
        }

    def startup_sync_pull(self) -> None:
        """Perform startup sync pull if configured.

        This is called at bridge startup to sync from remote.
        """
        config_status = self._source_sync.config_status(self.refresh_sync_config())
        if not config_status.get("enabled"):
            return
        if not config_status.get("ready"):
            missing = ",".join(config_status.get("missing") or [])
            self._bridge_log(
                "warn", "sync_startup_skipped", reason="misconfigured", missing=missing
            )
            return
        try:
            result = self.sync_pull_sources()
            summary = as_json_object(result.get("summary"))
            self._bridge_log(
                "info",
                "sync_startup_pull_done",
                changed=bool(result.get("changed")),
                remoteFound=bool(result.get("remoteFound")),
                active=int(summary.get("activeCount") or 0),
                pending=int(summary.get("pendingCount") or 0),
                rejected=int(summary.get("rejectedCount") or 0),
            )
        except _STARTUP_SYNC_ERRORS as exc:
            self.set_sync_status(action="pull", result="error", error=str(exc), pulled=False)
            self._bridge_log("warn", "sync_startup_pull_failed", error=str(exc))

    def schedule_startup_sync_pull(self) -> dict[str, Any]:
        """Schedule startup sync pull without blocking bridge startup."""
        config_status = self._source_sync.config_status(self.refresh_sync_config())
        if not config_status.get("enabled"):
            return {
                "started": False,
                "task": "source_sync",
                "action": "pull",
                "reason": "disabled",
            }
        if not config_status.get("ready"):
            missing = ",".join(config_status.get("missing") or [])
            self._bridge_log(
                "warn", "sync_startup_skipped", reason="misconfigured", missing=missing
            )
            return {
                "started": False,
                "task": "source_sync",
                "action": "pull",
                "reason": "misconfigured",
                "missing": config_status.get("missing") or [],
            }
        try:
            result = self.start_sync_task("pull", reason="startup", automatic=True)
        except _STARTUP_SYNC_ERRORS as exc:
            self.set_sync_status(action="pull", result="error", error=str(exc), pulled=False)
            self._bridge_log("warn", "sync_startup_schedule_failed", error=str(exc))
            return {
                "started": False,
                "task": "source_sync",
                "action": "pull",
                "reason": "startup",
                "error": str(exc),
            }
        if bool(result.get("started")):
            self._bridge_log(
                "info",
                "sync_startup_pull_scheduled",
                runId=str(result.get("runId") or ""),
            )
        else:
            self._bridge_log(
                "info",
                "sync_startup_pull_not_started",
                reason=str(result.get("error") or result.get("reason") or ""),
            )
        return result

    # === Task Management ===

    def sync_task_running(self) -> bool:
        """Check if a sync task is currently running.

        Returns:
            True if a sync task is running
        """
        with self._ops_state_lock:
            threads = self._sync_state.get_active_sync_threads()
            if any(getattr(worker, "is_alive", lambda: False)() for worker in threads.values()):
                return True
            if self._sync_state.get_active_sync_runs():
                return True
            return False

    def wait_for_sync_tasks(self, timeout_s: float = 5.0) -> None:
        """Wait for all active sync tasks to complete.

        Args:
            timeout_s: Maximum time to wait in seconds
        """
        deadline = datetime.now(UTC).timestamp() + max(0.0, float(timeout_s))

        while True:
            with self._ops_state_lock:
                items = list(self._sync_state.get_active_sync_threads().items())

            pending = False
            for run_id, worker in items:
                remaining = max(0.0, deadline - datetime.now(UTC).timestamp())
                is_alive = getattr(worker, "is_alive", None)
                join = getattr(worker, "join", None)
                alive = bool(is_alive()) if callable(is_alive) else False
                if alive and callable(join) and remaining > 0.0:
                    worker.join(timeout=min(0.2, remaining))
                    alive = bool(is_alive()) if callable(is_alive) else False
                if alive:
                    pending = True
                    continue
                with self._ops_state_lock:
                    self._sync_state.remove_active_sync_thread(run_id)

            if not pending or datetime.now(UTC).timestamp() >= deadline:
                return

    def _run_sync_task_worker(
        self,
        run_id: str,
        action: str,
        started_at: str,
        *,
        reason: str = "",
        automatic: bool = False,
    ) -> None:
        def prune_started_rows_for_type(entry_type: str, *, finished_at: str) -> None:
            return None

        def upsert_run_history(entry: dict[str, Any]) -> None:
            if self._task_lifecycle is None:
                return
            run_id_text = str(entry.get("runId") or run_id or "").strip()
            finished_at = str(entry.get("finishedAt") or "").strip()
            summary = as_json_object(entry.get("summary"))
            if str(entry.get("status") or "").strip().lower() == "error":
                self._task_lifecycle.fail_run(
                    run_id_text,
                    "sync",
                    finished_at=finished_at,
                    terminal_reason="failed",
                    summary=summary,
                )
            else:
                self._task_lifecycle.finish_run(
                    run_id_text,
                    "sync",
                    finished_at=finished_at,
                    terminal_reason="completed",
                    summary=summary,
                )

        last_beat: list[float | None] = [None]

        def mark_progress() -> None:
            if self._task_lifecycle is not None:
                _beat_sync_lifecycle(self._task_lifecycle, run_id, last_beat=last_beat)

        _sync_task_flow.run_sync_task_worker(
            run_id=run_id,
            action=action,
            started_at=started_at,
            reason=reason,
            automatic=automatic,
            parse_iso=self._parse_iso,
            now_utc=now_utc,
            run_sync_pull=self.sync_pull_sources,
            run_sync_push=self.sync_push_sources,
            set_sync_status=self._sync_state.set_sync_status,
            remove_active_sync_run=self._sync_state.remove_active_sync_run,
            remove_active_sync_thread=self._sync_state.remove_active_sync_thread,
            prune_started_rows_for_type=prune_started_rows_for_type,
            upsert_run_history=upsert_run_history,
            bridge_log=self._bridge_log,
            save_json_atomic=save_json_atomic,
            live_task_path=self._sync_live_task_path,
            active_snapshot_path=self._data_dir / "admin-active-task-snapshot.json",
            record_task_event=self._record_sync_task_event,
            upsert_sync_run=self._upsert_sync_run,
            on_progress=mark_progress,
        )

    def start_sync_task(
        self, action: str, *, reason: str = "", automatic: bool = False
    ) -> dict[str, Any]:
        """Start an asynchronous sync task.

        Args:
            action: Action to perform (pull/push)
            reason: Optional reason for the sync
            automatic: Whether this was automatically triggered

        Returns:
            Dict with task start status
        """
        normalized_action = str(action or "").strip().lower()
        if normalized_action not in {"pull", "push"}:
            raise ValueError("Invalid sync action")
        internal_pipeline_push = (
            normalized_action == "push" and str(reason or "").strip().lower() == "jobs_pipeline"
        )
        if (
            not internal_pipeline_push
            and self._pipeline_active is not None
            and bool(self._pipeline_active())
        ):
            return {
                "started": False,
                "task": "source_sync",
                "action": normalized_action,
                "error": "Jobs pipeline already running",
            }

        with self._ops_state_lock:
            if self.sync_task_running():
                return {
                    "started": False,
                    "task": "source_sync",
                    "action": normalized_action,
                    "error": "Sync task already running",
                }
            run_id = f"sync_{uuid.uuid4().hex[:10]}"
            self._sync_state.add_active_sync_run(run_id)

        started_at = now_iso()
        if self._task_lifecycle is not None:
            self._task_lifecycle.start_run(
                run_id=run_id,
                task_type="sync",
                started_at=started_at,
                stage=normalized_action,
                owner_kind="bridge_thread",
                summary={
                    "action": normalized_action,
                    "reason": str(reason or ""),
                    "automatic": bool(automatic),
                },
            )

        worker = threading.Thread(
            target=self._run_sync_task_worker,
            args=(run_id, normalized_action, started_at),
            kwargs={"reason": str(reason or ""), "automatic": bool(automatic)},
            name=f"sync-task-{normalized_action}-{run_id}",
            daemon=True,
        )

        with self._ops_state_lock:
            self._sync_state.set_active_sync_thread(run_id, worker)

        worker.start()
        self._bridge_log(
            "info",
            "sync_task_started",
            runId=run_id,
            action=normalized_action,
            reason=reason,
            automatic=automatic,
        )

        return {
            "started": True,
            "runId": run_id,
            "task": "source_sync",
            "action": normalized_action,
            "automatic": bool(automatic),
            "reason": str(reason or ""),
        }

    _parse_iso = staticmethod(parse_iso_from_utils)


__all__ = [
    "SyncService",
    "SourceSyncModule",
    "BridgeLogFunc",
    "LoadStateFunc",
    "PersistStateFunc",
    "SummarizeStateFunc",
]
