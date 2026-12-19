"""Persisted admin task lifecycle ledger — task lifecycle core.

AI boundary owns: admin task lifecycle persistence, run state transitions, event rows, and task status recovery.
AI boundary implement in: this task_lifecycle_core.py leaf.
AI boundary search before contracts: task runtime storage, run history API, lifecycle cleanup, and task lifecycle tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused bridge task lifecycle tests.
"""

from __future__ import annotations

import sqlite3
import threading
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from src.shared.coerce import as_text as _clean_text

SCHEMA_VERSION = 1

# Terminal orphan rows are crash diagnostics, not completed history. Keep them
# long enough for an operator to see the crash, then let normal reaper cleanup
# trim them without any manual reset command.
ORPHAN_TERMINAL_RETENTION_SECONDS = 24 * 60 * 60

ACTIVE_STATUSES = {"queued", "running"}

TERMINAL_STATUSES = {"succeeded", "failed", "canceled", "orphaned"}

ALLOWED_STATUSES = ACTIVE_STATUSES | TERMINAL_STATUSES

_LedgerSignature = tuple[int, int, int, int]
_LedgerCacheKey = tuple[str, _LedgerSignature, int]


def _trim_lifecycle_rows(rows: list[dict[str, Any]], max_rows: int) -> list[dict[str, Any]]:
    """Keep every non-terminal row and only trim the oldest terminal rows.

    Active rows are live state: dropping one would hide the run from Current
    Runs, release the compaction hold, and make abort or watcher closeout lose
    the run. Non-terminal rows therefore override the cap when they alone
    exceed it; terminal rows fill the remaining budget. Rows are expected in
    chronological order, so the last terminal rows are the newest.
    """
    terminal_flags = [_clean_text(row.get("status")).lower() in TERMINAL_STATUSES for row in rows]
    terminal_budget = max(0, max_rows - (len(rows) - sum(terminal_flags)))
    terminal_indexes = [index for index, terminal in enumerate(terminal_flags) if terminal]
    keep_terminal = set(terminal_indexes[-terminal_budget:]) if terminal_budget else set()
    return [
        row for index, row in enumerate(rows) if not terminal_flags[index] or index in keep_terminal
    ]


def _ledger_signature(path: Path) -> _LedgerSignature | None:
    try:
        stat = path.stat()
    except OSError:
        return None
    return (int(stat.st_ino), int(stat.st_size), int(stat.st_mtime_ns), int(stat.st_ctime_ns))


class TaskLifecycleState:
    """Shared instance state + cross-mixin surface for the TaskLifecycleService mixins."""

    _path: Path
    _lock: threading.RLock
    _load_json_object: Callable[[Path, dict[str, Any]], dict[str, Any]]
    _save_json_atomic: Callable[[Path, Any], None]
    _now_iso: Callable[[], str]
    _parse_iso: Callable[[Any], Any]
    _task_runtime_store: Callable[[], Any] | None
    _record_storage_diagnostic: Callable[..., None] | None
    _max_rows: int
    _rows_cache_key: _LedgerCacheKey | None = None
    _rows_cache: tuple[dict[str, Any], ...] = ()

    def _load_rows_locked(self) -> list[dict[str, Any]]:
        raise NotImplementedError

    def _save_rows_locked(
        self, rows: list[dict[str, Any]], *, allow_terminal_override: bool = False
    ) -> None:
        raise NotImplementedError

    def _write_rows_json_locked(self, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        raise NotImplementedError

    def _mirror_row_to_storage(self, row: dict[str, Any]) -> None:
        raise NotImplementedError

    def _normalize_row(self, row: dict[str, Any]) -> dict[str, Any]:
        raise NotImplementedError

    def _to_route_row(self, row: dict[str, Any], *, active: bool) -> dict[str, Any]:
        raise NotImplementedError


class TaskLifecycleCoreMixin(TaskLifecycleState):
    def _load_rows_locked(self) -> list[dict[str, Any]]:
        signature = _ledger_signature(self._path)
        cache_key = (str(self._path), signature, self._max_rows) if signature is not None else None
        if cache_key is not None and self._rows_cache_key == cache_key:
            # Top-level copies only: heartbeats and aborts update the rows they
            # load in place, and those edits must never reach the cached ledger.
            return [dict(row) for row in self._rows_cache]
        payload = self._load_json_object(self._path, {})
        raw_rows = payload.get("rows") if isinstance(payload, dict) else []
        rows = (
            [self._normalize_row(row) for row in raw_rows if isinstance(row, dict)]
            if isinstance(raw_rows, list)
            else []
        )
        rows.sort(key=lambda row: _clean_text(row.get("startedAt") or row.get("finishedAt")))
        trimmed = _trim_lifecycle_rows(rows, self._max_rows)
        self._register_rows_cache(trimmed)
        return trimmed

    def _register_rows_cache(self, rows: list[dict[str, Any]]) -> None:
        """Cache the ledger rows against the file version just read or written.

        Ops reads project the same ledger twice per request (current + recent),
        and every heartbeat rewrites it. Keying on the artifact's own signature
        makes a steady-state poll a stat plus shallow copies instead of two full
        JSON parses, while an external rewrite still invalidates the entry.
        """
        signature = _ledger_signature(self._path)
        if signature is None:
            self._rows_cache_key = None
            self._rows_cache = ()
            return
        self._rows_cache_key = (str(self._path), signature, self._max_rows)
        self._rows_cache = tuple(dict(row) for row in rows)

    def _save_rows_locked(
        self, rows: list[dict[str, Any]], *, allow_terminal_override: bool = False
    ) -> None:
        trimmed = self._write_rows_json_locked(rows)
        self._mirror_rows_to_storage(trimmed, allow_terminal_override=allow_terminal_override)

    def _write_rows_json_locked(self, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        rows = [self._normalize_row(row) for row in rows if isinstance(row, dict)]
        rows.sort(key=lambda row: _clean_text(row.get("startedAt") or row.get("finishedAt")))
        trimmed = _trim_lifecycle_rows(rows, self._max_rows)
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._save_json_atomic(
            self._path,
            {
                "schemaVersion": SCHEMA_VERSION,
                "updatedAt": self._now_iso(),
                "rows": trimmed,
            },
        )
        # Seed the cache with what was just written: the next Ops read after a
        # heartbeat must not re-parse the artifact it already has in memory.
        self._register_rows_cache(trimmed)
        return trimmed

    def _mirror_row_to_storage(self, row: dict[str, Any]) -> None:
        runtime_store = self._runtime_store()
        if runtime_store is None:
            return
        mode = self._storage_mode(runtime_store)
        if mode not in {"shadow", "sqlite"}:
            return
        try:
            runtime_store.upsert_task_run(row)
        except (RuntimeError, OSError, sqlite3.Error, TypeError, ValueError) as exc:
            self._rollback_task_runs_to_json(
                runtime_store,
                code="task_runs_shadow_write_failed",
                message=str(exc),
            )

    def _record_storage_parity(
        self,
        *,
        code: str,
        ok: bool,
        message: str = "",
        details: dict[str, Any] | None = None,
    ) -> None:
        if self._record_storage_diagnostic is None:
            return
        self._record_storage_diagnostic(
            surface="taskRuns",
            code=code,
            ok=ok,
            message=message,
            details=dict(details or {}),
        )

    def _runtime_store(self) -> Any | None:
        if self._task_runtime_store is None:
            return None
        try:
            return self._task_runtime_store()
        except (RuntimeError, OSError, sqlite3.Error, TypeError, ValueError) as exc:
            self._record_storage_parity(
                code="task_runtime_store_unavailable",
                ok=False,
                message=str(exc),
            )
            return None

    def _storage_mode(self, runtime_store: Any) -> str:
        try:
            modes = runtime_store.store.get_authority_modes()
        except (AttributeError, RuntimeError, OSError, sqlite3.Error, TypeError, ValueError) as exc:
            self._record_storage_parity(
                code="task_runs_authority_mode_unavailable",
                ok=False,
                message=str(exc),
            )
            return "json"
        return str((modes or {}).get("taskRuns") or "json").strip().lower()

    def _rollback_task_runs_to_json(
        self,
        runtime_store: Any,
        *,
        code: str,
        message: str,
        details: dict[str, Any] | None = None,
    ) -> None:
        try:
            runtime_store.store.set_authority_mode("taskRuns", "json", reason=code)
        except (AttributeError, RuntimeError, OSError, sqlite3.Error, TypeError, ValueError) as exc:
            message = f"{message}; rollback failed: {exc}"
        self._record_storage_parity(
            code=code,
            ok=False,
            message=message,
            details=dict(details or {}),
        )

    def _route_rows_from_lifecycle_rows(self, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        route_rows: list[dict[str, Any]] = []
        for row in rows:
            status = _clean_text(row.get("status")).lower()
            active = status in ACTIVE_STATUSES
            route_rows.append(self._to_route_row(row, active=active))
        return route_rows

    def _parity_rows(self, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        selected_fields = (
            "runId",
            "taskType",
            "status",
            "lifecycleStatus",
            "active",
            "startedAt",
            "heartbeatAt",
            "finishedAt",
            "durationMs",
            "terminalReason",
            "parentRunId",
            "parentTaskType",
            "ownerKind",
            "ownerPid",
            "stage",
            "taskProgress",
            "summary",
        )
        normalized = [
            {field: row.get(field) for field in selected_fields}
            for row in rows
            if _clean_text(row.get("runId")) and _clean_text(row.get("taskType"))
        ]
        normalized.sort(
            key=lambda row: (
                _clean_text(row.get("taskType")),
                _clean_text(row.get("runId")),
                _clean_text(row.get("startedAt")),
            )
        )
        return normalized

    def _compare_storage_projection(
        self,
        runtime_store: Any,
        rows: list[dict[str, Any]],
    ) -> None:
        json_rows = self._route_rows_from_lifecycle_rows(rows)
        json_keys = {
            (_clean_text(row.get("taskType")), _clean_text(row.get("runId"))) for row in json_rows
        }
        sqlite_rows = [
            row
            for row in [
                *runtime_store.current_task_runs(),
                *runtime_store.recent_task_runs(),
            ]
            if (_clean_text(row.get("taskType")), _clean_text(row.get("runId"))) in json_keys
        ]
        json_projection = self._parity_rows(json_rows)
        sqlite_projection = self._parity_rows(sqlite_rows)
        if sqlite_projection != json_projection:
            self._rollback_task_runs_to_json(
                runtime_store,
                code="task_runs_projection_mismatch",
                message="SQLite task_runs projection did not match lifecycle JSON",
                details={
                    "jsonCount": len(json_projection),
                    "sqliteCount": len(sqlite_projection),
                },
            )
            return
        self._record_storage_parity(
            code="task_runs_projection_match",
            ok=True,
            details={"rowCount": len(json_projection)},
        )

    @staticmethod
    def _lifecycle_row_keys(rows: list[dict[str, Any]]) -> set[tuple[str, str]]:
        return {
            (
                _clean_text(row.get("taskType") or row.get("type")).lower(),
                _clean_text(row.get("runId") or row.get("id")),
            )
            for row in rows
            if _clean_text(row.get("taskType") or row.get("type"))
            and _clean_text(row.get("runId") or row.get("id"))
        }

    def _prune_terminal_storage_rows(self, rows: list[dict[str, Any]]) -> int:
        runtime_store = self._runtime_store()
        if runtime_store is None:
            return 0
        mode = self._storage_mode(runtime_store)
        if mode not in {"shadow", "sqlite"}:
            return 0
        prune = getattr(runtime_store, "prune_terminal_task_runs", None)
        if not callable(prune):
            return 0
        try:
            return int(prune(self._lifecycle_row_keys(rows)) or 0)
        except (RuntimeError, OSError, sqlite3.Error, TypeError, ValueError) as exc:
            self._rollback_task_runs_to_json(
                runtime_store,
                code="task_runs_shadow_write_failed",
                message=str(exc),
            )
            return 0

    @staticmethod
    def _is_terminal_orphan_row(row: dict[str, Any]) -> bool:
        status = _clean_text(row.get("status")).lower()
        return status == "orphaned" or _clean_text(row.get("terminalReason")) == (
            "owner_inactive_without_terminal_report"
        )

    def _close_terminal_orphan_rows(self, rows: list[dict[str, Any]]) -> int:
        """Mark terminal orphan rows closed so no stale active progress remains."""
        closed = 0
        for row in rows:
            if _clean_text(row.get("status")).lower() not in TERMINAL_STATUSES:
                continue
            if not self._is_terminal_orphan_row(row):
                continue
            progress = row.get("progress")
            if isinstance(progress, dict) and progress.get("active") is not False:
                row["progress"] = {
                    **progress,
                    "active": False,
                    "updatedAt": progress.get("updatedAt") or _clean_text(row.get("finishedAt")),
                }
                closed += 1
        return closed

    def _prune_old_terminal_orphan_rows(
        self, rows: list[dict[str, Any]]
    ) -> tuple[list[dict[str, Any]], int]:
        now_utc = self._parse_iso(self._now_iso()) or datetime.now(UTC)
        if now_utc.tzinfo is None:
            now_utc = now_utc.replace(tzinfo=UTC)
        cutoff = now_utc - timedelta(seconds=ORPHAN_TERMINAL_RETENTION_SECONDS)
        kept: list[dict[str, Any]] = []
        pruned = 0
        for row in rows:
            if (
                not self._is_terminal_orphan_row(row)
                or _clean_text(row.get("status")).lower() not in TERMINAL_STATUSES
            ):
                kept.append(row)
                continue
            finished_at = self._parse_iso(row.get("finishedAt"))
            if finished_at is not None and finished_at.tzinfo is None:
                finished_at = finished_at.replace(tzinfo=UTC)
            if finished_at is not None and finished_at < cutoff:
                pruned += 1
                continue
            kept.append(row)
        return kept, pruned

    def compact_rows(self) -> dict[str, Any]:
        """Close, age out, and trim terminal history, then prune SQLite to match.

        Normal cleanup ticks call this even when there are no stale active rows:
        the JSON ledger trim alone used to leave terminal rows in the SQLite
        projection and never persisted the trim while the bridge was idle.
        """
        with self._lock:
            exists = self._path.exists()
            payload = self._load_json_object(self._path, {})
            raw_rows = payload.get("rows") if isinstance(payload, dict) else []
            raw_entries = (
                [dict(row) for row in raw_rows if isinstance(row, dict)]
                if isinstance(raw_rows, list)
                else []
            )
            raw_entries.sort(
                key=lambda row: _clean_text(row.get("startedAt") or row.get("finishedAt"))
            )
            rows = []
            for row in raw_entries:
                try:
                    rows.append(self._normalize_row(row))
                except (TypeError, ValueError):
                    # Keep a malformed active row untouched for the reaper's
                    # raw snapshot; cleanup must not fail on an old ledger row.
                    rows.append(dict(row))
            rows.sort(key=lambda row: _clean_text(row.get("startedAt") or row.get("finishedAt")))
            rows, pruned_orphans = self._prune_old_terminal_orphan_rows(rows)
            closed = self._close_terminal_orphan_rows(rows)
            trimmed = _trim_lifecycle_rows(rows, self._max_rows)
            trimmed_count = max(0, len(rows) - len(trimmed))
            pruned_storage = 0
            changed = exists and trimmed != raw_entries
            if changed or (not exists and trimmed):
                self._save_rows_locked(trimmed)
            else:
                pruned_storage = self._prune_terminal_storage_rows(trimmed)
            return {
                "ok": True,
                "changed": bool(changed or (not exists and trimmed)),
                "closedOrphanRows": closed,
                "prunedOrphanRows": pruned_orphans,
                "trimmedRows": trimmed_count,
                "prunedStorageRows": pruned_storage,
                "retainedRows": len(trimmed),
            }

    def _mirror_rows_to_storage(
        self, rows: list[dict[str, Any]], *, allow_terminal_override: bool = False
    ) -> None:
        runtime_store = self._runtime_store()
        if runtime_store is None:
            return
        mode = self._storage_mode(runtime_store)
        if mode not in {"shadow", "sqlite"}:
            return
        try:
            # The projection is bounded (task_row_limit) but every lifecycle save
            # mirrors all of it. Per-row upserts cost one SQLite commit each, which
            # is ~15 s on a mature runtime database and used to hold the bridge's
            # `startup_sync_schedule` startup step for that long. One batched write
            # keeps the same rows with a single commit.
            upsert_many = getattr(runtime_store, "upsert_task_runs", None)
            if callable(upsert_many):
                if allow_terminal_override:
                    upsert_many(rows, allow_terminal_override=True)
                else:
                    upsert_many(rows)
            else:
                for row in rows:
                    if allow_terminal_override:
                        runtime_store.upsert_task_run(row, allow_terminal_override=True)
                    else:
                        runtime_store.upsert_task_run(row)
            prune = getattr(runtime_store, "prune_terminal_task_runs", None)
            if callable(prune):
                prune(self._lifecycle_row_keys(rows))
            self._compare_storage_projection(runtime_store, rows)
        except (RuntimeError, OSError, sqlite3.Error, TypeError, ValueError) as exc:
            self._rollback_task_runs_to_json(
                runtime_store,
                code="task_runs_shadow_write_failed",
                message=str(exc),
            )
