from __future__ import annotations

import json
import threading
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, NoReturn, Protocol, cast

from src.bridge import startup_work_budget
from src.bridge.fetch_report_summary import FETCH_REPORT_SUMMARY_FILE_NAME
from src.bridge.job_availability_service import refresh_priority_manifest_in_background
from src.bridge.lifecycle_reaper import start_lifecycle_reaper
from src.bridge.report_normalizer import safe_int
from src.bridge.runtime_backup import maybe_run_automatic_backup
from src.bridge.source_registry_seed_sync import run_seed_sync
from src.bridge.source_registry_sheet_cleanup_automatic import run_automatic_sheet_cleanup
from src.shared.fetch_report_identity import fetch_report_identity
from src.shared.fetch_report_progress import FINAL_OUTPUT_KEYS, resolve_final_output_count
from src.source_registry_io import (
    cleanup_runtime_evidence_journals,
    compact_registry_journals,
    load_runtime_evidence,
)
from src.source_registry_publish import move_json_authority_to_sqlite
from src.source_registry_write_lock import (
    refuse_source_registry_writes,
    source_registry_write_refusal_reason,
)

JsonObject = dict[str, Any]


class SourceRegistryAuthorityMoveRefusedError(RuntimeError):
    """Startup stopped because the source registry SQLite move was refused."""


class _SyncStateLike(Protocol):
    def set_sync_status(
        self,
        *,
        action: str = "",
        result: str = "",
        error: str = "",
        pulled: bool = False,
        pushed: bool = False,
    ) -> None: ...

    def save_sync_runtime_state(self, payload: JsonObject) -> None: ...


class _SyncServiceLike(Protocol):
    def get_sync_status_payload(self) -> JsonObject: ...
    def _sync_guard(self) -> JsonObject | None: ...
    def sync_pull_sources(self) -> JsonObject: ...
    def sync_push_sources(self, *, dry_run: bool = False) -> JsonObject: ...
    def startup_sync_pull(self) -> None: ...
    def schedule_startup_sync_pull(self) -> JsonObject: ...
    def sync_task_running(self) -> bool: ...
    def wait_for_sync_tasks(self, timeout_s: float = 5.0) -> None: ...


class _RegistrySyncFlowLike(Protocol):
    def maybe_trigger_auto_sync_push(
        self,
        *,
        reason: str,
        sync_guard: Callable[[], JsonObject | None],
        sync_task_running: Callable[[], bool],
        start_sync_task: Callable[..., JsonObject],
    ) -> bool: ...


class _SyncTaskFlowLike(Protocol):
    def run_sync_task_worker(self, **kwargs: Any) -> None: ...


class _PipelineServiceLike(Protocol):
    def get_status_payload(self) -> JsonObject: ...

    def wait_for_report_completion(
        self,
        *,
        report_path: Any,
        started_at: str,
        timeout_s: float,
        report_name: str,
        load_json_object: Callable[..., JsonObject],
        report_is_stale_in_progress: Callable[..., bool],
        fail_on_stale: bool = False,
    ) -> JsonObject: ...

    def start_task(self, payload: JsonObject | None = None) -> JsonObject: ...


class _TaskLaunchApiLike(Protocol):
    def start_fetcher_task(
        self, payload: JsonObject | None = None, **kwargs: Any
    ) -> JsonObject: ...

    def start_jobs_bootstrap_task(
        self, payload: JsonObject | None = None, **kwargs: Any
    ) -> JsonObject: ...


class _AdminTaskRuntimeRoot(Protocol):
    TASKS_CONFIG_PATH: Path
    _TASK_LIFECYCLE: Any
    OPS_STATE_LOCK: Any
    SYNC_STATE_LOCK: Any
    _registry_sync_flow: _RegistrySyncFlowLike
    _sync_task_flow: _SyncTaskFlowLike
    SyncState: Any
    parse_iso: Callable[[Any], Any]
    now_iso: Callable[[], str]
    now_utc: Callable[[], datetime]
    load_run_history: Callable[..., Any]
    save_run_history: Callable[..., Any]
    save_json_atomic: Callable[..., Any]
    prune_started_rows_for_type: Callable[..., Any]
    clear_task_state: Callable[..., Any]
    _clear_task_state_locked: Callable[..., Any]
    upsert_run_history: Callable[..., Any]
    report_is_stale_in_progress: Callable[..., bool]
    load_json_object: Callable[..., JsonObject]
    normalize_fetch_report_contract: Callable[[JsonObject], JsonObject]
    normalize_discovery_report_contract: Callable[[JsonObject], JsonObject]
    summarize_discovery_report: Callable[[JsonObject], JsonObject]
    JOBS_FETCH_REPORT_PATH: Any
    JOBS_FETCH_TASKS_PATH: Any
    DISCOVERY_REPORT_PATH: Any
    TASK_STATE_PATH: Any
    _sync_guard: Callable[[], JsonObject | None]
    sync_task_running: Callable[[], bool]
    start_sync_task: Callable[..., JsonObject]
    _set_sync_status: Callable[..., None]
    bridge_log: Callable[..., Any]
    cleanup_stale_startup_tasks: Callable[..., JsonObject]
    SYNC_LIVE_TASK_PATH: Any
    SCHEMA_VERSION: int
    append_run_history: Callable[..., Any]
    run_background_script: Callable[..., Any]
    sync_pull_sources: Callable[[], JsonObject]
    sync_push_sources: Callable[..., JsonObject]
    threading: Any

    def _get_sync_state(self) -> _SyncStateLike: ...
    def _get_sync_service(self) -> _SyncServiceLike: ...
    def _get_discovery_service(self) -> Any: ...
    def _get_pipeline_service(self) -> _PipelineServiceLike: ...
    def _get_job_availability_service(self) -> Any: ...
    def _get_task_launch_api(self) -> _TaskLaunchApiLike: ...


def read_tasks_config(*, root_mod: Any) -> JsonObject:
    root_mod = cast(_AdminTaskRuntimeRoot, root_mod)
    try:
        parsed = json.loads(root_mod.TASKS_CONFIG_PATH.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


def background_process_flags(subprocess_mod: Any) -> JsonObject:
    return {
        "create_no_window": int(getattr(subprocess_mod, "CREATE_NO_WINDOW", 0)),
        "create_new_process_group": int(getattr(subprocess_mod, "CREATE_NEW_PROCESS_GROUP", 0)),
    }


def set_sync_status(
    *,
    action: str = "",
    result: str = "",
    error: str = "",
    pulled: bool = False,
    pushed: bool = False,
    root_mod: Any,
) -> None:
    root_mod = cast(_AdminTaskRuntimeRoot, root_mod)
    root_mod._get_sync_state().set_sync_status(
        action=action,
        result=result,
        error=error,
        pulled=bool(pulled),
        pushed=bool(pushed),
    )


def get_sync_status_payload(*, root_mod: Any) -> JsonObject:
    return cast(_AdminTaskRuntimeRoot, root_mod)._get_sync_service().get_sync_status_payload()


def sync_guard(*, root_mod: Any) -> JsonObject | None:
    return cast(_AdminTaskRuntimeRoot, root_mod)._get_sync_service()._sync_guard()  # noqa: SLF001


def sync_pull_sources(*, root_mod: Any) -> JsonObject:
    return cast(_AdminTaskRuntimeRoot, root_mod)._get_sync_service().sync_pull_sources()


def sync_push_sources(*, root_mod: Any, dry_run: bool = False) -> JsonObject:
    return (
        cast(_AdminTaskRuntimeRoot, root_mod)._get_sync_service().sync_push_sources(dry_run=dry_run)
    )


def startup_sync_pull(*, root_mod: Any) -> None:
    cast(_AdminTaskRuntimeRoot, root_mod)._get_sync_service().startup_sync_pull()


def schedule_startup_sync_pull(*, root_mod: Any) -> JsonObject:
    return cast(_AdminTaskRuntimeRoot, root_mod)._get_sync_service().schedule_startup_sync_pull()


def _append_startup_step_metric(root_mod: Any, event: str, **fields: Any) -> None:
    append = getattr(root_mod, "append_startup_metric", None)
    if not callable(append):
        return
    try:
        append(event, fields or None)
    except (OSError, RuntimeError, TypeError, ValueError):
        return


def _run_startup_step(
    root_mod: Any,
    step: str,
    callback: Callable[[], Any],
    *,
    summarize: Callable[[Any], JsonObject] | None = None,
) -> Any:
    """Run one post-bind startup step and record both its start and its cost.

    A step that never returns leaves its `_started` event as the last line in the
    journal, which is what makes a stalled startup bisectable in the field.
    `summarize` adds step-specific evidence to the `_finished` row without a
    second journal event.
    """
    started = time.perf_counter()
    _append_startup_step_metric(root_mod, "desktop_bridge_startup_step_started", step=step)
    completed = False
    result: Any = None
    try:
        result = callback()
        completed = True
        return result
    finally:
        fields: JsonObject = {
            "step": step,
            "durationMs": int(round((time.perf_counter() - started) * 1000)),
        }
        if completed and summarize is not None:
            try:
                fields.update(summarize(result))
            except (AttributeError, TypeError, ValueError):
                pass
        _append_startup_step_metric(root_mod, "desktop_bridge_startup_step_finished", **fields)


def _compaction_hold_metric_fields(seeded: Any) -> JsonObject:
    """Startup-journal evidence for whether the rebuild hold came from a live task."""
    summary = seeded if isinstance(seeded, dict) else {}
    return {
        "seededFromActiveTask": bool(summary.get("hasActiveTask")),
        "held": bool(summary.get("held")),
        "holdChanged": bool(summary.get("changed")),
        "activeTaskCount": int(summary.get("activeTaskCount") or 0),
        "activeTaskTypes": [str(item) for item in summary.get("activeTaskTypes") or []],
        "activeRunIds": [str(item) for item in summary.get("activeRunIds") or []],
        "error": str(summary.get("error") or ""),
    }


def _startup_sheet_cleanup_metric_fields(result: Any) -> JsonObject:
    payload = result if isinstance(result, dict) else {}
    return {
        "status": str(payload.get("status") or ""),
        "changed": bool(payload.get("changed")),
        "changedCount": _safe_startup_int(payload.get("changedCount")),
        "activeSheetRows": _safe_startup_int(payload.get("activeSheetRows")),
        "pendingSheetRows": _safe_startup_int(payload.get("pendingSheetRows")),
        "activityRecorded": bool(payload.get("activityRecorded")),
        "errorCode": str(payload.get("errorCode") or ""),
    }


def _startup_runtime_backup_metric_fields(result: Any) -> JsonObject:
    payload = result if isinstance(result, dict) else {}
    if payload.get("queued"):
        return {
            "queued": True,
            "deferred": True,
            "deferredLabel": str(payload.get("label") or "runtime_backup"),
        }
    raw_backup = payload.get("backup")
    backup = raw_backup if isinstance(raw_backup, dict) else {}
    return {
        "ran": bool(payload.get("ran")),
        "skippedReason": str(payload.get("skippedReason") or ""),
        "backupId": str(backup.get("backupId") or ""),
        "prunedRuntimeBackups": len(payload.get("prunedRuntimeBackups") or []),
        "prunedPreChangeBackups": len(payload.get("prunedPreChangeBackups") or []),
    }


def _defer_startup_runtime_backup(root_mod: Any) -> JsonObject:
    data_dir = Path(root_mod.RUNTIME_CONFIG.data_dir).resolve()
    get_version = getattr(root_mod, "get_app_version", None)

    def run() -> JsonObject:
        app_version = str(get_version() if callable(get_version) else "")
        try:
            return cast(
                JsonObject,
                maybe_run_automatic_backup(data_dir, trigger="startup", app_version=app_version),
            )
        except Exception as exc:  # A backup failure must not break bridge startup.
            root_mod.bridge_log("warning", "runtime_backup_startup_failed", error=str(exc))
            return {"ok": False, "error": str(exc)}

    def run_deferred() -> JsonObject:
        started = time.perf_counter()
        result = run()
        fields: JsonObject = {
            "step": "runtime_backup",
            "deferred": True,
            "durationMs": int(round((time.perf_counter() - started) * 1000)),
        }
        try:
            fields.update(_startup_runtime_backup_metric_fields(result))
        except (AttributeError, TypeError, ValueError):
            pass
        _append_startup_step_metric(root_mod, "desktop_bridge_startup_step_finished", **fields)
        return result

    if startup_work_budget.is_started() and startup_work_budget.submit_startup_work(
        "runtime_backup", run_deferred
    ):
        return {"queued": True, "label": "runtime_backup"}
    return run()


def _safe_startup_int(value: Any) -> int:
    return safe_int(value, 0, 0, 1_000_000_000)


def _run_startup_sheet_cleanup(root_mod: Any) -> JsonObject:
    """Run autonomous sheet cleanup without letting a failure stop startup."""
    try:
        data_dir = Path(root_mod.RUNTIME_CONFIG.data_dir).resolve()
        result = run_automatic_sheet_cleanup(
            data_dir,
            lifecycle=root_mod._TASK_LIFECYCLE,
            now_iso=root_mod.now_iso,
        )
    except Exception as exc:
        result = {
            "ok": False,
            "status": "failed",
            "changed": False,
            "changedCount": 0,
            "activeSheetRows": 0,
            "pendingSheetRows": 0,
            "changedRows": 0,
            "duplicateUrlFixesSkipped": 0,
            "unresolvedUrlFixesSkipped": 0,
            "backupPath": "",
            "activityRecorded": False,
            "errorCode": "startup_cleanup_failed",
            "error": str(exc),
        }
    payload = result if isinstance(result, dict) else {}
    status = str(payload.get("status") or "")
    try:
        if status in {"failed", "timeout"}:
            root_mod.bridge_log(
                "warn",
                "registry_sheet_cleanup_startup_failed",
                status=status,
                errorCode=payload.get("errorCode"),
                error=payload.get("error"),
            )
        elif status == "applied":
            root_mod.bridge_log(
                "info",
                "registry_sheet_cleanup_startup_applied",
                changedCount=payload.get("changedCount"),
                activeSheetRows=payload.get("activeSheetRows"),
                pendingSheetRows=payload.get("pendingSheetRows"),
                backupPath=payload.get("backupPath"),
            )
    except (AttributeError, OSError, RuntimeError, TypeError, ValueError):
        pass
    return payload


def _startup_seed_sync_metric_fields(result: Any) -> JsonObject:
    payload = result if isinstance(result, dict) else {}
    auto = payload.get("autoReprobe")
    auto_reprobe = auto if isinstance(auto, dict) else {}
    return {
        "status": str(payload.get("status") or ""),
        "changed": bool(payload.get("changed")),
        "changedCount": _safe_startup_int(payload.get("changedCount")),
        "addedCount": len(payload.get("addedActiveRows") or []),
        "retiredCount": len(payload.get("retiredRows") or []),
        "reprobeStatus": str(auto_reprobe.get("status") or ""),
        "reprobeProbed": _safe_startup_int(auto_reprobe.get("probedCount")),
        "reprobeApproved": _safe_startup_int(auto_reprobe.get("approvedCount")),
        "reprobeRetired": _safe_startup_int(auto_reprobe.get("retiredCount")),
        "reprobeKeptPending": _safe_startup_int(auto_reprobe.get("keptPendingCount")),
        "reprobeFailed": _safe_startup_int(auto_reprobe.get("failedCount")),
        "reprobeSkippedRecent": _safe_startup_int(auto_reprobe.get("skippedRecentCount")),
        "reprobeSkippedLimit": _safe_startup_int(auto_reprobe.get("skippedLimitCount")),
        "reprobeSkippedTime": _safe_startup_int(auto_reprobe.get("skippedTimeCount")),
        "reprobeErrorCode": str(auto_reprobe.get("errorCode") or ""),
        "reprobeError": str(auto_reprobe.get("error") or ""),
        "reprobeResults": list(auto_reprobe.get("results") or []),
        "reprobeStatePath": str(auto_reprobe.get("statePath") or ""),
        "errorCode": str(payload.get("errorCode") or ""),
    }


def _log_startup_auto_reprobe(root_mod: Any, payload: dict[str, Any]) -> None:
    auto = payload.get("autoReprobe")
    auto_reprobe = auto if isinstance(auto, dict) else {}
    if not auto_reprobe:
        return
    if auto_reprobe.get("ok") is False:
        root_mod.bridge_log(
            "warn",
            "registry_pending_reprobe_startup_failed",
            errorCode=auto_reprobe.get("errorCode"),
            error=auto_reprobe.get("error"),
            statePath=auto_reprobe.get("statePath"),
        )
    elif _safe_startup_int(auto_reprobe.get("targetCount")) > 0:
        root_mod.bridge_log(
            "info",
            "registry_pending_reprobe_startup_recorded",
            probedCount=auto_reprobe.get("probedCount"),
            approvedCount=auto_reprobe.get("approvedCount"),
            retiredCount=auto_reprobe.get("retiredCount"),
            keptPendingCount=auto_reprobe.get("keptPendingCount"),
            failedCount=auto_reprobe.get("failedCount"),
            skippedRecentCount=auto_reprobe.get("skippedRecentCount"),
            skippedLimitCount=auto_reprobe.get("skippedLimitCount"),
            skippedTimeCount=auto_reprobe.get("skippedTimeCount"),
            statePath=auto_reprobe.get("statePath"),
        )


def _startup_authority_move_refusal_reason(move_result: Any) -> str:
    payload = move_result if isinstance(move_result, dict) else {}
    if payload.get("applied"):
        return ""
    reason = str(payload.get("reason") or "").strip().lower()
    if reason == "no_sqlite_store":
        return ""
    if reason == "already_sqlite":
        mode = str(payload.get("authorityMode") or "").strip().lower()
        return "" if mode == "sqlite" else "unexpected_authority_mode"
    if reason in {"no_registry_exports", "export_not_newer_than_generation"}:
        return reason
    return reason or "unknown_move_result"


def _log_startup_authority_move_failure(root_mod: Any, **fields: Any) -> None:
    try:
        root_mod.bridge_log(
            "warn",
            "registry_sqlite_authority_move_failed",
            **{key: value for key, value in fields.items() if value is not None},
        )
    except (AttributeError, OSError, RuntimeError, TypeError, ValueError):
        pass


def _halt_startup_authority_move(
    root_mod: Any,
    data_dir: Path,
    message: str,
    *,
    reason: str,
    phase: str | None = None,
    authority_mode: str = "",
    error: str = "",
    cause: Exception | None = None,
) -> NoReturn:
    refuse_source_registry_writes(data_dir, reason=message)
    _log_startup_authority_move_failure(
        root_mod,
        reason=reason,
        phase=phase,
        authorityMode=authority_mode or None,
        error=error or message,
    )
    error_obj = SourceRegistryAuthorityMoveRefusedError(message)
    if cause is not None:
        raise error_obj from cause
    raise error_obj


def _refuse_startup_sqlite_authority_move(
    root_mod: Any,
    data_dir: Path,
    move_result: Any,
    reason: str,
) -> NoReturn:
    payload = move_result if isinstance(move_result, dict) else {}
    mode = str(payload.get("authorityMode") or "")
    detail = f" (authorityMode={mode!r})" if reason == "unexpected_authority_mode" else ""
    message = (
        f"source registry sqlite authority move failed (refused: {reason}{detail}); "
        "startup stopped and registry writes are blocked until approved"
    )
    _halt_startup_authority_move(
        root_mod,
        data_dir,
        message,
        reason=reason,
        authority_mode=mode,
    )


def _fail_startup_sqlite_authority_move_exception(
    root_mod: Any, data_dir: Path, exc: Exception
) -> NoReturn:
    phase = "unknown_switch_state"
    try:
        from src.storage.baluffo_store import read_authority_mode_readonly

        mode = read_authority_mode_readonly(data_dir)
        phase = "after_switch" if mode == "sqlite" else "before_switch"
    except Exception:
        pass
    reason = f"exception_{phase}"
    message = (
        f"source registry sqlite authority move failed ({phase}): {exc}; "
        "startup stopped and registry writes are blocked until approved"
    )
    _halt_startup_authority_move(
        root_mod,
        data_dir,
        message,
        reason=reason,
        phase=phase,
        error=str(exc),
        cause=exc,
    )


def _run_startup_sqlite_authority_move(root_mod: Any, data_dir: Path) -> JsonObject:
    """Sole startup owner of the JSON-to-SQLite registry authority move."""
    persisted_refusal = source_registry_write_refusal_reason(data_dir)
    if persisted_refusal:
        _halt_startup_authority_move(
            root_mod,
            data_dir,
            persisted_refusal,
            reason="persisted_refusal",
        )
    from src.storage.baluffo_store import DEFAULT_DB_NAME

    if not (data_dir / DEFAULT_DB_NAME).is_file():
        return {"applied": False, "reason": "no_sqlite_store"}
    from src.bridge.admin_entrypoint_services import get_registry_service

    try:
        service = get_registry_service(root_mod=root_mod)
        move_result = move_json_authority_to_sqlite(
            data_dir,
            load_state=service.load_state,
            load_tombstones=service.load_tombstones,
            now_iso=str(root_mod.now_iso() or ""),
        )
    except Exception as exc:
        _fail_startup_sqlite_authority_move_exception(root_mod, data_dir, exc)
    refusal_reason = _startup_authority_move_refusal_reason(move_result)
    if refusal_reason:
        _refuse_startup_sqlite_authority_move(root_mod, data_dir, move_result, refusal_reason)
    _log_startup_sqlite_authority_move(root_mod, move_result)
    return move_result


def _log_startup_sqlite_authority_move(root_mod: Any, move_result: JsonObject) -> None:
    if move_result.get("applied"):
        root_mod.bridge_log(
            "info",
            "registry_sqlite_authority_moved",
            generation=move_result.get("generation"),
            activeCount=move_result.get("activeCount"),
            pendingCount=move_result.get("pendingCount"),
            tombstoneCount=move_result.get("tombstoneCount"),
            backupDir=move_result.get("backupDir"),
        )


def _startup_lifecycle_tombstone_repair_fields(result: Any) -> JsonObject:
    payload = result if isinstance(result, dict) else {}
    before = payload.get("countsBefore") if isinstance(payload.get("countsBefore"), dict) else {}
    after = payload.get("countsAfter") if isinstance(payload.get("countsAfter"), dict) else {}
    return {
        "applied": bool(payload.get("applied")),
        "reason": str(payload.get("reason") or ""),
        "closedCount": _safe_startup_int(payload.get("closedCount")),
        "tombstonesWritten": _safe_startup_int(payload.get("tombstonesWritten")),
        "tombstonesRemoved": _safe_startup_int(payload.get("tombstonesRemoved")),
        "likelyRemovedWithoutTombstoneBefore": _safe_startup_int(
            (before or {}).get("likelyRemovedWithoutTombstone")
        ),
        "activeMissingFromDbBefore": _safe_startup_int((before or {}).get("activeMissingFromDb")),
        "archivedWithTombstoneBefore": _safe_startup_int(
            (before or {}).get("archivedWithTombstone")
        ),
        "likelyRemovedWithoutTombstoneAfter": _safe_startup_int(
            (after or {}).get("likelyRemovedWithoutTombstone")
        ),
        "activeMissingFromDbAfter": _safe_startup_int((after or {}).get("activeMissingFromDb")),
        "archivedWithTombstoneAfter": _safe_startup_int((after or {}).get("archivedWithTombstone")),
        "backupDir": str(payload.get("backupDir") or ""),
    }


def _run_startup_lifecycle_tombstone_repair(root_mod: Any, data_dir: Path) -> JsonObject:
    """Run the one-time lifecycle/tombstone repair without blocking startup."""
    try:
        from src.jobs.lifecycle_removal_owner import repair_lifecycle_tombstones_on_startup

        result = repair_lifecycle_tombstones_on_startup(
            data_dir, now_iso=str(root_mod.now_iso() or "")
        )
    except Exception as exc:  # A repair failure must not block bridge startup.
        try:
            root_mod.bridge_log(
                "warn", "jobs_lifecycle_tombstone_repair_startup_failed", error=str(exc)
            )
        except Exception:
            pass
        return {"applied": False, "reason": "failed", "error": str(exc)}
    fields = _startup_lifecycle_tombstone_repair_fields(result)
    if result.get("applied"):
        try:
            root_mod.bridge_log("info", "jobs_lifecycle_tombstone_repair_startup_applied", **fields)
        except Exception:
            pass
    return result


def _run_startup_seed_sync(root_mod: Any, move_result: JsonObject | None = None) -> JsonObject:
    """Run startup seed sync after the early authority move owner has returned."""
    try:
        data_dir = Path(root_mod.RUNTIME_CONFIG.data_dir).resolve()
        authority_move = move_result if isinstance(move_result, dict) else {}
        result = run_seed_sync(data_dir, now_iso_fn=root_mod.now_iso)
        if authority_move.get("applied") and isinstance(result, dict):
            result["sqliteAuthorityMove"] = authority_move
    except Exception as exc:
        result = {
            "ok": False,
            "status": "failed",
            "changed": False,
            "changedCount": 0,
            "addedActiveRows": [],
            "updatedActiveRows": [],
            "removedInactiveRows": [],
            "retiredRows": [],
            "tombstonedIds": [],
            "backupPath": "",
            "verification": None,
            "errorCode": "startup_seed_sync_failed",
            "error": str(exc),
        }
    payload = result if isinstance(result, dict) else {}
    status = str(payload.get("status") or "")
    try:
        if status in {"failed", "timeout"}:
            root_mod.bridge_log(
                "warn",
                "registry_seed_sync_startup_failed",
                status=status,
                errorCode=payload.get("errorCode"),
                error=payload.get("error"),
            )
        elif status == "skipped":
            root_mod.bridge_log(
                "info",
                "registry_seed_sync_startup_skipped",
                errorCode=payload.get("errorCode"),
                error=payload.get("error"),
            )
        elif status == "applied":
            auto = payload.get("autoReprobe")
            auto_reprobe = auto if isinstance(auto, dict) else {}
            root_mod.bridge_log(
                "info",
                "registry_seed_sync_startup_applied",
                migrationId=payload.get("migrationId"),
                changedCount=payload.get("changedCount"),
                addedCount=len(payload.get("addedActiveRows") or []),
                retiredCount=len(payload.get("retiredRows") or []),
                backupPath=payload.get("backupPath"),
                reprobeProbed=auto_reprobe.get("probedCount", 0),
                reprobeApproved=auto_reprobe.get("approvedCount", 0),
                reprobeRetired=auto_reprobe.get("retiredCount", 0),
                reprobeStatePath=auto_reprobe.get("statePath", ""),
            )
        _log_startup_auto_reprobe(root_mod, payload)
    except (AttributeError, OSError, RuntimeError, TypeError, ValueError):
        pass
    return payload


def _defer_startup_sync_pull(root_mod: Any) -> JsonObject:
    """Queue the startup pull behind the first-paint barrier.

    A direct call with no served bridge schedules inline, as does a refused
    queue submission, so the pull is never lost.
    """
    schedule = root_mod.schedule_startup_sync_pull
    if startup_work_budget.is_started() and startup_work_budget.submit_startup_work(
        "startup_sync_pull", schedule
    ):
        return {"queued": True, "label": "startup_sync_pull"}
    return cast(JsonObject, schedule())


def _drain_discovery_reconciliation_retries(root_mod: Any) -> int:
    """Retry queued discovery reports without letting a bad retry file stop startup."""
    try:
        attempted = root_mod._get_discovery_service().drain_pending_registry_reconciliation()
    except (OSError, RuntimeError, TypeError, ValueError) as exc:
        root_mod.bridge_log(
            "warn",
            "discovery_registry_reconciliation_retry_drain_failed",
            error=str(exc),
        )
        return 0
    return int(attempted or 0)


def _resume_availability_sweep(root_mod: Any) -> None:
    """Continue an unfinished availability sweep after restart.

    Startup cleanup has already reaped the previous process's task row. A
    missing progress file or a completed sweep is a no-op; a sweep left with
    work resumes from its durable pending ids in the same priority order.
    """
    try:
        availability = root_mod._get_job_availability_service()
    except (AttributeError, OSError, RuntimeError, TypeError, ValueError):
        return
    resume = getattr(availability, "resume_sweep_if_pending", None)
    if not callable(resume):
        return
    try:
        resume()
    except Exception as exc:  # A resume failure must not block bridge startup.
        root_mod.bridge_log("warn", "availability_sweep_resume_failed", error=type(exc).__name__)


def on_bridge_started(*, root_mod: Any) -> JsonObject:
    root_mod = cast(_AdminTaskRuntimeRoot, root_mod)
    # A task can already be running when this bridge starts (desktop reconnect to
    # a live fetch). Seed the rebuild hold from the ledger before the steps below
    # and before the post-bind maintenance release, so a rebuild cannot land on
    # that task's writes. The step row records whether the seed found an active
    # task, which is the only way a held rebuild at launch is visible in the
    # startup journal.
    compaction_hold = _run_startup_step(
        root_mod,
        "compaction_hold_seed",
        lambda: root_mod._TASK_LIFECYCLE.sync_compaction_hold(),
        summarize=_compaction_hold_metric_fields,
    )
    runtime_journals = _run_startup_step(
        root_mod,
        "runtime_evidence_journal_cleanup",
        lambda: cleanup_runtime_evidence_journals(Path(root_mod.RUNTIME_CONFIG.data_dir).resolve()),
    )
    if runtime_journals.get("quarantined") or runtime_journals.get("errors"):
        root_mod.bridge_log(
            "info" if not runtime_journals.get("errors") else "warn",
            "runtime_evidence_journal_startup_cleanup",
            checked=runtime_journals.get("checked", 0),
            quarantined=len(runtime_journals.get("quarantined") or []),
            errors=len(runtime_journals.get("errors") or []),
        )
    startup_data_dir = Path(root_mod.RUNTIME_CONFIG.data_dir).resolve()
    sqlite_move = _run_startup_step(
        root_mod,
        "registry_sqlite_authority_move",
        lambda: _run_startup_sqlite_authority_move(root_mod, startup_data_dir),
    )
    registry_journals = _run_startup_step(
        root_mod,
        "registry_journal_compaction",
        lambda: compact_registry_journals(Path(root_mod.RUNTIME_CONFIG.data_dir).resolve()),
    )
    if registry_journals.get("compacted") or registry_journals.get("errors"):
        root_mod.bridge_log(
            "info" if not registry_journals.get("errors") else "warn",
            "registry_journal_startup_maintenance",
            checked=registry_journals.get("checked", 0),
            compacted=len(registry_journals.get("compacted") or []),
            errors=len(registry_journals.get("errors") or []),
        )
    seed_sync = _run_startup_step(
        root_mod,
        "registry_seed_sync",
        lambda: _run_startup_seed_sync(root_mod, sqlite_move),
        summarize=_startup_seed_sync_metric_fields,
    )
    sheet_cleanup = _run_startup_step(
        root_mod,
        "registry_sheet_cleanup",
        lambda: _run_startup_sheet_cleanup(root_mod),
        summarize=_startup_sheet_cleanup_metric_fields,
    )
    cleanup = _run_startup_step(
        root_mod, "stale_task_cleanup", lambda: root_mod.cleanup_stale_startup_tasks()
    )
    _run_startup_step(
        root_mod,
        "lifecycle_tombstone_repair",
        lambda: _run_startup_lifecycle_tombstone_repair(root_mod, startup_data_dir),
        summarize=_startup_lifecycle_tombstone_repair_fields,
    )
    _resume_availability_sweep(root_mod)
    runtime_backup = _run_startup_step(
        root_mod,
        "runtime_backup",
        lambda: _defer_startup_runtime_backup(root_mod),
        summarize=_startup_runtime_backup_metric_fields,
    )
    discovery_retries = _run_startup_step(
        root_mod,
        "discovery_reconciliation_retry_drain",
        lambda: _drain_discovery_reconciliation_retries(root_mod),
        summarize=lambda attempted: {"attempted": int(attempted or 0)},
    )
    startup_sync = _run_startup_step(
        root_mod,
        "startup_sync_schedule",
        lambda: _defer_startup_sync_pull(root_mod),
        summarize=lambda result: {
            "queued": bool(result.get("queued")),
            "deferredLabel": str(result.get("label") or ""),
        },
    )
    pipeline_schedule = _run_startup_step(
        root_mod,
        "pipeline_schedule_polling",
        lambda: root_mod.admin_entrypoint_services_mod.get_pipeline_schedule_service(
            root_mod=root_mod
        ).start_background_polling(),
    )
    start_lifecycle_reaper(
        cleanup=lambda: root_mod.cleanup_stale_startup_tasks(startup=False),
        on_error=lambda exc: root_mod.bridge_log(
            "warn", "lifecycle_reaper_tick_failed", error=str(exc)
        ),
    )
    return {
        "compactionHold": compaction_hold,
        "runtimeEvidenceJournals": runtime_journals,
        "registryJournals": registry_journals,
        "seedSync": seed_sync,
        "sheetCleanup": sheet_cleanup,
        "cleanup": cleanup,
        "runtimeBackup": runtime_backup,
        "discoveryReconciliation": discovery_retries,
        "startupSync": startup_sync,
        "pipelineSchedule": pipeline_schedule,
    }


def sync_task_running(*, root_mod: Any) -> bool:
    root_mod = cast(_AdminTaskRuntimeRoot, root_mod)
    return bool(root_mod._get_sync_service().sync_task_running())


def wait_for_sync_tasks(timeout_s: float = 5.0, *, root_mod: Any) -> None:
    cast(_AdminTaskRuntimeRoot, root_mod)._get_sync_service().wait_for_sync_tasks(
        timeout_s=float(timeout_s)
    )


def mark_discovery_sync_finished(finished_at: str, *, root_mod: Any) -> None:
    root_mod = cast(_AdminTaskRuntimeRoot, root_mod)
    with root_mod.SYNC_STATE_LOCK:
        root_mod._get_sync_state().save_sync_runtime_state(
            {"lastDiscoverySyncFinishedAt": str(finished_at or "")}
        )


def maybe_trigger_auto_sync_push(reason: str, *, root_mod: Any) -> bool:
    root_mod = cast(_AdminTaskRuntimeRoot, root_mod)
    return bool(
        root_mod._registry_sync_flow.maybe_trigger_auto_sync_push(
            reason=reason,
            sync_guard=root_mod._sync_guard,
            sync_task_running=root_mod.sync_task_running,
            start_sync_task=root_mod.start_sync_task,
        )
    )


def migrate_legacy_task_state_to_lifecycle(*, root_mod: Any) -> JsonObject:
    """Migration function: import legacy task state/run-history into the lifecycle ledger.

    This is an explicit migration function, not a normal lifecycle path.  Call
    it once after upgrading from a version that used admin-task-state.json /
    admin-run-history.json as lifecycle authority.
    """
    root_mod = cast(_AdminTaskRuntimeRoot, root_mod)
    history_rows = root_mod.load_run_history()
    task_state = root_mod.load_json_object(root_mod.TASK_STATE_PATH, {})
    rows = root_mod.reconcile_lifecycle_from_legacy(
        history_rows=history_rows,
        task_state=task_state if isinstance(task_state, dict) else {},
        pid_is_running=root_mod.pid_is_running,
    )
    return {
        "ok": True,
        "rowCount": len(rows),
        "historyRows": len(history_rows),
        "taskStateRows": len(task_state) if isinstance(task_state, dict) else 0,
    }


def run_sync_task_worker(
    run_id: str,
    action: str,
    started_at: str,
    *,
    reason: str = "",
    automatic: bool = False,
    root_mod: Any,
) -> None:
    root_mod = cast(_AdminTaskRuntimeRoot, root_mod)
    root_mod._sync_task_flow.run_sync_task_worker(
        run_id=run_id,
        action=action,
        started_at=started_at,
        reason=reason,
        automatic=automatic,
        parse_iso=root_mod.parse_iso,
        now_utc=root_mod.now_utc,
        run_sync_pull=root_mod.sync_pull_sources,
        run_sync_push=root_mod.sync_push_sources,
        set_sync_status=root_mod._set_sync_status,
        remove_active_sync_run=root_mod.SyncState.remove_active_sync_run,
        remove_active_sync_thread=root_mod.SyncState.remove_active_sync_thread,
        prune_started_rows_for_type=lambda _entry_type, *, finished_at: None,
        upsert_run_history=lambda entry: (
            root_mod.fail_lifecycle_run(
                str(entry.get("runId") or run_id or ""),
                "sync",
                finished_at=str(entry.get("finishedAt") or ""),
                terminal_reason="failed",
                summary=dict(entry.get("summary") or {}),
            )
            if str(entry.get("status") or "").strip().lower() == "error"
            else root_mod.finish_lifecycle_run(
                str(entry.get("runId") or run_id or ""),
                "sync",
                finished_at=str(entry.get("finishedAt") or ""),
                terminal_reason="completed",
                summary=dict(entry.get("summary") or {}),
            )
        ),
        bridge_log=root_mod.bridge_log,
        save_json_atomic=root_mod.save_json_atomic,
        live_task_path=root_mod.SYNC_LIVE_TASK_PATH,
        active_snapshot_path=Path(
            getattr(
                root_mod,
                "ADMIN_ACTIVE_TASK_SNAPSHOT_PATH",
                Path(root_mod.RUNTIME_CONFIG.data_dir) / "admin-active-task-snapshot.json",
            )
        ),
    )


_FETCH_OUTPUT_COUNT_CACHE_LIMIT = 8
_FETCH_OUTPUT_COUNT_CACHE_LOCK = threading.Lock()
# ``path -> ((report stat, sidecar stat), outputCount)``. Keyed by path rather
# than by root object so a re-rooted data dir gets its own entry.
_FETCH_OUTPUT_COUNT_CACHE: dict[str, tuple[tuple[Any, ...], int]] = {}
# Mirrors the fetch-report route's terminal statuses; a sidecar reporting one of
# these (or a finishedAt) describes a run that will not grow its output count.
_FETCH_REPORT_TERMINAL_STATUSES = frozenset(
    {"ok", "completed", "complete", "error", "failed", "aborted", "cancelled", "canceled"}
)


def _stat_signature(path: Path) -> tuple[int, int] | None:
    try:
        stat = path.stat()
    except OSError:
        return None
    return (int(stat.st_mtime_ns), int(stat.st_size))


def _output_count_from_summary(payload: Any) -> int | None:
    """``None`` means "this payload does not carry a count", not "the count is 0".

    Explicit final aliases outrank ``outputCount``: a legacy terminal artifact
    keeps the raw pre-dedup total in ``outputCount`` beside the deduplicated
    ``finalOutputCount``, and a launch baseline must compare like with like. A
    raw-basis payload with no final alias has no deduplicated count to offer.
    """
    summary = payload.get("summary") if isinstance(payload, dict) else None
    if not isinstance(summary, dict):
        return None
    if not any(key in summary for key in (*FINAL_OUTPUT_KEYS, "outputCount")):
        return None
    return resolve_final_output_count(summary)


def _summary_sidecar_is_usable(payload: dict[str, Any]) -> bool:
    """Reject the live mid-run sidecar; only a finished run may supply the count."""
    progress = payload.get("taskProgress")
    if isinstance(progress, dict) and progress.get("active"):
        return False
    status = str(payload.get("status") or "").strip().lower()
    if status in _FETCH_REPORT_TERMINAL_STATUSES:
        return True
    return bool(str(payload.get("finishedAt") or "").strip())


def _sidecar_describes_report(payload: dict[str, Any], report_path: Path) -> bool:
    """True when the sidecar's run identity matches the report's.

    This replaces an mtime-ordering check: file timestamps advance in coarse
    ticks, so a small report and the sidecar written right after it can share a
    timestamp (or a rewritten identical report can keep an older one), and the
    count then fell back to a full report parse although the sidecar was current.
    """
    finished_at = str(payload.get("finishedAt") or "").strip()
    if not finished_at:
        return False
    identity = fetch_report_identity(report_path)
    if identity is None:
        return False
    run_id = str(payload.get("runId") or "").strip()
    return identity == (run_id, finished_at)


def clear_fetch_output_count_cache() -> None:
    """Drop memoized counts; tests and measurement tools call this between arms."""
    with _FETCH_OUTPUT_COUNT_CACHE_LOCK:
        _FETCH_OUTPUT_COUNT_CACHE.clear()


def current_fetch_output_count(*, root_mod: Any) -> int:
    """Output count of the last fetch report, without normalizing the report.

    The count is the run's deduplicated final output: an explicit
    ``finalOutputCount``/``finalOutput``/``uniqueOutputCount`` first, then
    ``summary.outputCount`` for payloads that do not declare a raw basis.
    Report normalization never changes it, so the multi-megabyte normalize
    pass this used to run contributed nothing but cost. Two cheaper sources are
    tried in order: the finished-run summary sidecar beside the report, then the
    report itself. The sidecar supplies the count only when its ``runId`` and
    ``finishedAt`` match the report's bounded run identity, so a stale, live, or
    other-run sidecar cannot be read as this report's count. The result is
    memoized on the two files' stat identity, because this runs on the pipeline
    launch path and on every terminal status write.
    """
    root_mod = cast(_AdminTaskRuntimeRoot, root_mod)
    report_path = Path(root_mod.JOBS_FETCH_REPORT_PATH)
    report_signature = _stat_signature(report_path)
    if report_signature is None:
        return 0
    sidecar_path = report_path.with_name(FETCH_REPORT_SUMMARY_FILE_NAME)
    sidecar_signature = _stat_signature(sidecar_path)
    cache_key = str(report_path)
    cache_signature = (report_signature, sidecar_signature)
    with _FETCH_OUTPUT_COUNT_CACHE_LOCK:
        cached = _FETCH_OUTPUT_COUNT_CACHE.get(cache_key)
    if cached is not None and cached[0] == cache_signature:
        return cached[1]

    count: int | None = None
    if sidecar_signature is not None:
        sidecar = load_runtime_evidence(sidecar_path, {})
        if _summary_sidecar_is_usable(sidecar) and _sidecar_describes_report(sidecar, report_path):
            count = _output_count_from_summary(sidecar)
    if count is None:
        count = _output_count_from_summary(load_runtime_evidence(report_path, {}))
    value = int(count or 0)

    with _FETCH_OUTPUT_COUNT_CACHE_LOCK:
        _FETCH_OUTPUT_COUNT_CACHE[cache_key] = (cache_signature, value)
        while len(_FETCH_OUTPUT_COUNT_CACHE) > _FETCH_OUTPUT_COUNT_CACHE_LIMIT:
            _FETCH_OUTPUT_COUNT_CACHE.pop(next(iter(_FETCH_OUTPUT_COUNT_CACHE)))
    return value


def get_jobs_pipeline_status_payload(*, root_mod: Any) -> JsonObject:
    return cast(_AdminTaskRuntimeRoot, root_mod)._get_pipeline_service().get_status_payload()


def wait_for_report_completion(
    *,
    report_path: Any,
    started_at: str,
    timeout_s: float,
    report_name: str,
    fail_on_stale: bool = False,
    root_mod: Any,
) -> JsonObject:
    root_mod = cast(_AdminTaskRuntimeRoot, root_mod)
    return cast(
        JsonObject,
        root_mod._get_pipeline_service().wait_for_report_completion(
            report_path=report_path,
            started_at=started_at,
            timeout_s=timeout_s,
            report_name=report_name,
            load_json_object=root_mod.load_json_object,
            report_is_stale_in_progress=root_mod.report_is_stale_in_progress,
            fail_on_stale=fail_on_stale,
        ),
    )


def wait_for_sync_completion(run_id: str, timeout_s: float = 900.0, *, root_mod: Any) -> JsonObject:
    root_mod = cast(_AdminTaskRuntimeRoot, root_mod)
    deadline = datetime.now(UTC) + timedelta(seconds=max(10.0, float(timeout_s)))
    while datetime.now(UTC) < deadline:
        projection = root_mod.get_projected_run_history()
        history = list(projection.rows if hasattr(projection, "rows") else [])
        for row in reversed(history):
            if str(row.get("runId") or row.get("id") or "") != str(run_id or ""):
                continue
            if str(row.get("type") or "").strip().lower() != "sync":
                continue
            lifecycle_status = str(row.get("lifecycleStatus") or "").strip().lower()
            status = str(row.get("status") or lifecycle_status or "").strip().lower()
            if (
                lifecycle_status in {"succeeded", "failed", "canceled", "orphaned"}
                or status in {"ok", "warning", "error", "succeeded", "failed", "canceled"}
            ) and str(row.get("finishedAt") or "").strip():
                return cast(JsonObject, row)
        time.sleep(1.0)
    raise TimeoutError("sync task did not finish within timeout")


def start_fetcher_task(payload: JsonObject | None = None, *, root_mod: Any) -> JsonObject:
    root_mod = cast(_AdminTaskRuntimeRoot, root_mod)
    return cast(
        JsonObject,
        root_mod._get_task_launch_api().start_fetcher_task(
            payload,
            normalize_fetch_report_contract=root_mod.normalize_fetch_report_contract,
            run_background_script=root_mod.run_background_script,
            save_json_atomic=root_mod.save_json_atomic,
            schema_version=root_mod.SCHEMA_VERSION,
            load_json_object=root_mod.load_json_object,
            start_lifecycle_run=root_mod.start_lifecycle_run,
            finish_lifecycle_run=root_mod.finish_lifecycle_run,
            fail_lifecycle_run=root_mod.fail_lifecycle_run,
            cancel_lifecycle_run=root_mod.cancel_lifecycle_run,
            heartbeat_lifecycle_run=root_mod.heartbeat_lifecycle_run,
            get_lifecycle_current_runs=root_mod.get_lifecycle_current_runs,
        ),
    )


def start_jobs_bootstrap_task(payload: JsonObject | None = None, *, root_mod: Any) -> JsonObject:
    root_mod = cast(_AdminTaskRuntimeRoot, root_mod)
    return cast(
        JsonObject,
        root_mod._get_task_launch_api().start_jobs_bootstrap_task(
            payload,
            normalize_fetch_report_contract=root_mod.normalize_fetch_report_contract,
            run_background_script=root_mod.run_background_script,
            save_json_atomic=root_mod.save_json_atomic,
            schema_version=root_mod.SCHEMA_VERSION,
            start_lifecycle_run=root_mod.start_lifecycle_run,
            finish_lifecycle_run=root_mod.finish_lifecycle_run,
            fail_lifecycle_run=root_mod.fail_lifecycle_run,
            cancel_lifecycle_run=root_mod.cancel_lifecycle_run,
            heartbeat_lifecycle_run=root_mod.heartbeat_lifecycle_run,
            get_lifecycle_current_runs=root_mod.get_lifecycle_current_runs,
            get_lifecycle_run_history_rows=root_mod.get_lifecycle_run_history_rows,
        ),
    )


def start_jobs_pipeline_task(payload: JsonObject | None = None, *, root_mod: Any) -> JsonObject:
    root_mod = cast(_AdminTaskRuntimeRoot, root_mod)
    result = cast(JsonObject, root_mod._get_pipeline_service().start_task(payload))
    # The availability manifest rebuild queues on the cross-process jobs-feed
    # lock, so it must not hold the launch response: a feed publication can make
    # that wait longer than the Jobs page's request timeout, which then reported
    # a failed start for a pipeline that had in fact started.
    if bool(result.get("started")):
        try:
            availability = root_mod._get_job_availability_service()
        except (AttributeError, OSError, RuntimeError, TypeError, ValueError):
            availability = None
        if availability is not None:
            refresh_priority_manifest_in_background(
                availability,
                on_error=lambda exc: root_mod.bridge_log(
                    "warn",
                    "availability_priority_manifest_failed",
                    error=type(exc).__name__,
                ),
            )
    return result
