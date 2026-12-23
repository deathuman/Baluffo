"""Admin bridge runtime helpers.

AI boundary owns: bridge runtime logging, diagnostics, paths, and process/session helpers.
AI boundary implement in: this file for entrypoint runtime plumbing; service behavior belongs in bridge service leaves.
AI boundary search before contracts: admin_bridge compatibility root, packaged desktop smoke, and runtime config tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused admin runtime tests.
"""

from __future__ import annotations

import json
import sys
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

from src.bridge import startup_work_budget, storage_health, storage_reclaim_triggers
from src.bridge.server import runtime_state as bridge_runtime_state
from src.bridge.stale_temp_cleanup import cleanup_stale_data_temps
from src.bridge.storage_task_rows import STORAGE_TASK_TYPES
from src.jobs.pipeline_bootstrap import ensure_review_state_files
from src.local_data_store import LocalDataPaths, LocalDataStore
from src.shared.utils import parse_iso as _shared_parse_iso_from_utils

_PROC_ROOT = Path("/proc")
BRIDGE_LAUNCH_MONO = 0.0

# A reclaim or rebuild copy holds the exit the way a pipeline does: it can run
# for hours, and killing it wastes the copy. The automatic maintenance pass is
# bounded housekeeping that the next serve repeats, and its original database
# stays in place until a compact copy validates, so it must not hold the exit.
# These types are lifecycle rows, not job launches, so the launch path need not
# know about them.
_EXIT_BLOCKING_TASK_TYPES = frozenset({"fetch", "discovery", "pipeline", "sync"}) | (
    STORAGE_TASK_TYPES - {"storage_maintenance"}
)


def begin_bridge_startup(*, append_startup_metric: Callable[..., Any] | None = None) -> None:
    """Start the bridge startup clock and hold SQLite maintenance until serving.

    Checkpoints and VACUUMs take the store write lock for their whole run, so a
    single write during startup must not be allowed to schedule them. The
    first-paint work budget is installed here too: from this point on, heavy
    startup work is queued behind the page's first request burst.
    """
    global BRIDGE_LAUNCH_MONO
    BRIDGE_LAUNCH_MONO = time.perf_counter()
    storage_health.set_storage_maintenance_deferred(True)
    startup_work_budget.configure_startup_work_budget(metric_sink=append_startup_metric)


def append_startup_phase(
    event: str, *, append_startup_metric: Callable[..., Any], **fields: Any
) -> None:
    """Record one bridge startup phase with its elapsed time since process start."""
    payload = dict(fields)
    if BRIDGE_LAUNCH_MONO > 0.0:
        payload["elapsedMs"] = int(round((time.perf_counter() - BRIDGE_LAUNCH_MONO) * 1000))
    try:
        append_startup_metric(event, payload or None)
    except (OSError, RuntimeError, TypeError, ValueError):
        return


def prepare_bridge_runtime(
    config: Any,
    *,
    configure: Callable[[Any], None],
    refresh_sync_config: Callable[[], Any],
    ensure_active_registry: Callable[[], Any],
    build_bridge_api: Callable[[Any], Any],
    append_startup_metric: Callable[..., Any],
) -> Any:
    """Run the pre-listen bridge startup chain, recording a phase after each step."""
    begin_bridge_startup(append_startup_metric=append_startup_metric)
    configure(config)
    cleanup_stale_data_temps(Path(config.data_dir).resolve())
    db_sizes = storage_health.runtime_db_file_sizes(Path(config.data_dir).resolve())
    append_startup_phase(
        "desktop_bridge_configured",
        append_startup_metric=append_startup_metric,
        databaseBytes=int(db_sizes.get("databaseBytes") or 0),
        walBytes=int(db_sizes.get("walBytes") or 0),
        storageMaintenanceDeferred=bool(storage_health.storage_maintenance_deferred()),
    )
    refresh_sync_config()
    append_startup_phase(
        "desktop_bridge_sync_config_refreshed", append_startup_metric=append_startup_metric
    )
    ensure_active_registry()
    append_startup_phase(
        "desktop_bridge_registry_ready", append_startup_metric=append_startup_metric
    )
    api = build_bridge_api(config)
    append_startup_phase("desktop_bridge_api_built", append_startup_metric=append_startup_metric)
    return api


def finish_bridge_startup_hooks(
    *,
    on_started: Callable[[], Any],
    append_startup_metric: Callable[..., Any],
    desktop_mode: bool = False,
    data_dir: Path | str | None = None,
) -> None:
    """Run the post-bind startup work, then release deferred SQLite maintenance.

    The chain is admitted through the first-paint budget first: the page's
    request burst is answered before registry parsing, journal compaction and the
    startup sync pull start competing with it. A launch with no page is admitted
    when the budget expires, so this wait is bounded.
    """
    admission = startup_work_budget.wait_for_first_paint()
    append_startup_phase(
        "desktop_bridge_startup_work_admitted",
        append_startup_metric=append_startup_metric,
        admission=admission,
        **{
            key: value
            for key, value in startup_work_budget.startup_work_budget_snapshot().items()
            if key != "pendingLabels"
        },
    )
    try:
        on_started()
    finally:
        try:
            released = storage_health.resume_storage_maintenance(reason="bridge-served")
        except (OSError, RuntimeError, ValueError) as exc:
            append_startup_phase(
                "desktop_bridge_storage_maintenance_resume_failed",
                append_startup_metric=append_startup_metric,
                error=str(exc),
            )
        else:
            append_startup_phase(
                "desktop_bridge_storage_maintenance_resumed",
                append_startup_metric=append_startup_metric,
                stores=len(released),
                scheduled=sum(1 for row in released if row.get("scheduled")),
            )
            _schedule_reclaim_startup_checks(released, desktop_mode=desktop_mode, data_dir=data_dir)


def _schedule_reclaim_startup_checks(
    released: list[dict[str, Any]],
    *,
    desktop_mode: bool,
    data_dir: Path | str | None = None,
) -> None:
    """Offer each known data dir one delayed reclaim check, ~60 s from now.

    A host with no open store yet still gets its checks from the configured data
    dir: the bridge opens the store only when a route first needs it, so requiring
    a resumed store here would leave an unopened Admin page permanently unmeasured
    and unarmed — the exact state this feature exists to avoid.

    The delay keeps the startup copy off the first paint, and the trigger itself
    runs the pre-flight, so a container with no Admin tab open can still reclaim
    while a host whose verdict is not bloat does nothing.
    """
    configured = str(data_dir or "").strip()
    seen: set[Path] = set()
    directories: list[Path] = []
    for candidate in [str(row.get("dataDir") or "").strip() for row in released]:
        if candidate:
            directories.append(Path(candidate))
    if configured:
        directories.append(Path(configured))
    for directory in directories:
        try:
            resolved = directory.resolve()
        except (OSError, RuntimeError, ValueError):
            continue
        if resolved in seen:
            continue
        seen.add(resolved)
        try:
            # An unarmed host, or one whose measurement has gone stale, rehearses
            # first (same delay, so the first paint stays clear); a measured host
            # goes straight to the startup check.
            storage_reclaim_triggers.maintain_auto(
                resolved,
                hold=not desktop_mode,
                delay_s=storage_reclaim_triggers.RECLAIM_TRIGGER_STARTUP_DELAY_S,
            )
            storage_reclaim_triggers.schedule_startup_check(resolved, hold=not desktop_mode)
            storage_reclaim_triggers.start_idle_probe(resolved, hold=not desktop_mode)
        except (OSError, RuntimeError, ValueError):
            # A trigger is opportunistic; startup keeps serving either way.
            continue


def log_enabled(level: str, *, root_mod: Any) -> bool:
    current = root_mod.LOG_LEVEL_ORDER.get(
        root_mod._normalize_log_level(root_mod.RUNTIME_CONFIG.log_level), 20
    )
    target = root_mod.LOG_LEVEL_ORDER.get(root_mod._normalize_log_level(level), 20)
    return bool(target >= current)


def bridge_log(level: str, message: str, *, root_mod: Any, **fields: Any) -> None:
    normalized_level = root_mod._normalize_log_level(level, "info")
    if not root_mod._log_enabled(normalized_level):
        return
    payload = {
        "ts": datetime.now(UTC).isoformat(),
        "level": normalized_level,
        "message": str(message or ""),
        **{key: value for key, value in fields.items() if value is not None and value != ""},
    }
    try:
        event = root_mod.diagnostic_events.build_bridge_event(
            normalized_level,
            str(message or ""),
            fields,
            payload["ts"],
        )
        root_mod.diagnostic_events.append_bridge_event(root_mod.ADMIN_BRIDGE_EVENTS_PATH, event)
    except OSError:
        pass
    if root_mod._normalize_log_format(root_mod.RUNTIME_CONFIG.log_format) == "jsonl":
        try:
            print(json.dumps(payload, ensure_ascii=False), flush=True)
        except OSError:
            pass
        return
    field_text = " ".join(
        f"{key}={value}" for key, value in payload.items() if key not in {"ts", "level", "message"}
    )
    line = f"[admin_bridge][{normalized_level.upper()}] {payload['message']}"
    if field_text:
        line = f"{line} {field_text}"
    try:
        print(line, flush=True)
    except OSError:
        pass


def configure_runtime_paths(config: Any, *, root_mod: Any) -> None:
    root_mod.RUNTIME_CONFIG = config
    data_dir = Path(config.data_dir).resolve()
    data_dir.mkdir(parents=True, exist_ok=True)

    root_mod.OPS_HISTORY_PATH = data_dir / "admin-run-history.json"
    root_mod.TASK_LIFECYCLE_PATH = data_dir / "admin-task-lifecycle.json"
    root_mod.OPS_ALERT_STATE_PATH = data_dir / "admin-alert-state.json"
    root_mod.JOBS_FETCH_REPORT_PATH = data_dir / "jobs-fetch-report.json"
    root_mod.ADMIN_ACTIVE_TASK_SNAPSHOT_PATH = data_dir / "admin-active-task-snapshot.json"
    root_mod.JOBS_PIPELINE_SCHEDULE_CONFIG_PATH = data_dir / "jobs-pipeline-schedule-config.json"
    root_mod.SOURCE_POLICY_RECOMMENDATIONS_PATH = data_dir / "source-policy-recommendations.json"
    root_mod.SOURCE_POLICY_REVIEW_STATE_PATH = data_dir / "source-policy-review-state.json"
    root_mod.DEDUP_REVIEW_STATE_PATH = data_dir / "dedup-review-state.json"
    root_mod.REGISTRY_REPAIR_REVIEW_PATH = data_dir / "registry-repair-review.json"
    root_mod.JOBS_FETCH_TASKS_PATH = data_dir / "jobs-fetch-tasks.json"
    root_mod.TASK_STATE_PATH = data_dir / "admin-task-state.json"
    root_mod.SYNC_LIVE_TASK_PATH = data_dir / "sync-live-task.json"
    root_mod.DISCOVERY_LOG_PATH = data_dir / "source-discovery.log"
    root_mod.FETCHER_LOG_PATH = data_dir / "jobs-fetcher.log"
    root_mod.ADMIN_BRIDGE_EVENTS_PATH = data_dir / "admin-bridge-events.jsonl"
    root_mod.SYNC_CONFIG_PATH = data_dir / root_mod.SYNC_CONFIG_PATH_DEFAULT.name
    root_mod.DISCOVERY_CONFIG_PATH = data_dir / "source-discovery-config.json"
    root_mod.SYNC_RUNTIME_PATH = data_dir / root_mod.SYNC_RUNTIME_PATH_DEFAULT.name
    root_mod.STARTUP_METRICS_PATH = data_dir / "desktop-startup-metrics.jsonl"
    root_mod.DESKTOP_UPDATE_STATE_PATH = data_dir / "updater" / "install-state.json"
    root_mod.ACTIVE_PATH = data_dir / "source-registry-active.json"
    root_mod.PENDING_PATH = data_dir / "source-registry-pending.json"
    root_mod.DEFAULTS_DIR = data_dir / "defaults"
    root_mod.ACTIVE_SEED_PATH = root_mod.DEFAULTS_DIR / "source-registry-active.seed.json"
    root_mod.PENDING_SEED_PATH = root_mod.DEFAULTS_DIR / "source-registry-pending.seed.json"
    root_mod.REJECTED_PATH = data_dir / "source-registry-rejected.json"
    root_mod.DISCOVERY_CANDIDATES_PATH = data_dir / "source-discovery-candidates.json"
    root_mod.TOMBSTONES_PATH = data_dir / "source-registry-tombstones.json"
    root_mod.DISCOVERY_REPORT_PATH = data_dir / "source-discovery-report.json"
    root_mod.APPROVAL_STATE_PATH = data_dir / "source-approval-state.json"
    root_mod.TASKS_CONFIG_PATH = Path(config.root) / ".vscode" / "tasks.json"
    ensure_review_state_files(data_dir)

    root_mod.source_registry_module.DATA_DIR = data_dir
    root_mod.source_registry_module.DEFAULTS_DIR = root_mod.DEFAULTS_DIR
    root_mod.source_registry_module.ACTIVE_PATH = root_mod.ACTIVE_PATH
    root_mod.source_registry_module.PENDING_PATH = root_mod.PENDING_PATH
    root_mod.source_registry_module.ACTIVE_SEED_PATH = root_mod.ACTIVE_SEED_PATH
    root_mod.source_registry_module.PENDING_SEED_PATH = root_mod.PENDING_SEED_PATH
    root_mod.source_registry_module.REJECTED_PATH = root_mod.REJECTED_PATH
    root_mod.source_registry_module.TOMBSTONES_PATH = root_mod.TOMBSTONES_PATH
    root_mod.source_registry_module.DISCOVERY_REPORT_PATH = root_mod.DISCOVERY_REPORT_PATH
    root_mod.source_registry_module.DISCOVERY_CANDIDATES_PATH = root_mod.DISCOVERY_CANDIDATES_PATH
    root_mod.source_registry_module.APPROVAL_STATE_PATH = root_mod.APPROVAL_STATE_PATH
    bridge_runtime_state.configure_runtime_paths(
        startup_metrics_path=root_mod.STARTUP_METRICS_PATH,
        desktop_local_data_store=LocalDataStore(LocalDataPaths.from_data_dir(data_dir)),
        now_iso=root_mod.now_iso,
        owner_mode=config.owner_mode,
        owner_token=config.owner_token,
        desktop_session_id=config.desktop_session_id,
        started_by=config.started_by,
        owner_idle_timeout_s=config.owner_idle_timeout_s,
    )
    with root_mod.BRIDGE_SERVICES.sync_service_lock:
        root_mod.BRIDGE_SERVICES.reset_sync_service()
    with root_mod.BRIDGE_SERVICES.registry_service_lock:
        root_mod.BRIDGE_SERVICES.reset_registry_service()
    with root_mod.BRIDGE_SERVICES.discovery_service_lock:
        root_mod.BRIDGE_SERVICES.reset_discovery_service()
    with root_mod.BRIDGE_SERVICES.pipeline_service_lock:
        root_mod.BRIDGE_SERVICES.reset_pipeline_service()
    with root_mod.BRIDGE_SERVICES.availability_service_lock:
        root_mod.BRIDGE_SERVICES.reset_availability_service()
    with root_mod.BRIDGE_SERVICES.desktop_update_service_lock:
        root_mod.BRIDGE_SERVICES.reset_desktop_update_service()


def startup_banner(config: Any, *, root_mod: Any) -> None:
    root_mod.bridge_config.startup_banner(config=config, bridge_log=root_mod.bridge_log)


def append_startup_metric(
    event: str, payload: dict[str, Any] | None = None, *, root_mod: Any
) -> None:
    bridge_runtime_state.append_startup_metric(event, payload, now_iso=root_mod.now_iso)


def read_startup_metrics(limit: int = 200) -> list[dict[str, Any]]:
    return bridge_runtime_state.read_startup_metrics(limit)


def get_desktop_session_payload() -> dict[str, Any]:
    return bridge_runtime_state.get_desktop_session_payload()


def update_desktop_session_lifecycle(
    *,
    owner_token: str,
    session_id: str,
    page_id: str,
    state: str,
    reason: str = "",
    root_mod: Any,
) -> tuple[int, dict[str, Any]]:
    previous_session = bridge_runtime_state.get_desktop_session_payload()
    previous_shutdown_reason = str(previous_session.get("shutdownReason") or "").strip().lower()
    previous_shutdown_page_id = str(previous_session.get("shutdownPageId") or "").strip()
    status_code, result = bridge_runtime_state.update_desktop_session_lifecycle(
        owner_token=owner_token,
        session_id=session_id,
        page_id=page_id,
        state=state,
        reason=reason,
        now_iso=root_mod.now_iso,
    )
    normalized_reason = str(reason or "").strip().lower()
    if (
        status_code == 200
        and str(state or "").strip().lower() == "alive"
        and previous_shutdown_reason == bridge_runtime_state.ACTIVE_WORK_CLOSE_ATTEMPT_REASON
        and (
            not previous_shutdown_page_id or previous_shutdown_page_id == str(page_id or "").strip()
        )
    ):
        owner_state = bridge_runtime_state.get_owner_state()
        append_startup_metric(
            "desktop_active_work_close_attempt_cleared",
            {
                "sessionId": str(owner_state.get("sessionId") or session_id or ""),
                "pageId": str(page_id or ""),
                "reason": bridge_runtime_state.ACTIVE_WORK_CLOSE_ATTEMPT_REASON,
            },
            root_mod=root_mod,
        )
    if (
        status_code == 200
        and str(state or "").strip().lower() == "closing"
        and normalized_reason
        in {
            bridge_runtime_state.CONFIRMED_ACTIVE_WORK_CLOSE_REASON,
            bridge_runtime_state.ACTIVE_WORK_CLOSE_ATTEMPT_REASON,
            *bridge_runtime_state.REGULAR_DESKTOP_CLOSE_REASONS,
        }
    ):
        owner_state = bridge_runtime_state.get_owner_state()
        payload = {
            "sessionId": str(owner_state.get("sessionId") or session_id or ""),
            "pageId": str(page_id or ""),
            "reason": normalized_reason,
        }
        if normalized_reason == bridge_runtime_state.CONFIRMED_ACTIVE_WORK_CLOSE_REASON:
            event_name = "desktop_confirmed_active_work_shutdown_requested"
            log_event_name = "admin_bridge_confirmed_active_work_shutdown_requested"
        elif normalized_reason == bridge_runtime_state.ACTIVE_WORK_CLOSE_ATTEMPT_REASON:
            event_name = "desktop_active_work_close_attempt_requested"
            log_event_name = "admin_bridge_desktop_active_work_close_attempt_requested"
        else:
            event_name = "desktop_regular_close_shutdown_requested"
            log_event_name = "admin_bridge_desktop_regular_close_shutdown_requested"
        root_mod.bridge_log(
            "info",
            log_event_name,
            session_id=payload["sessionId"],
            page_id=payload["pageId"],
            reason=payload["reason"],
        )
        append_startup_metric(event_name, payload, root_mod=root_mod)
    return status_code, result


def note_desktop_page_boot(*, root_mod: Any) -> dict[str, Any] | None:
    cancelled = bridge_runtime_state.note_desktop_page_boot()
    if not cancelled:
        return None
    session_payload = bridge_runtime_state.get_desktop_session_payload()
    payload = {
        "sessionId": str(session_payload.get("sessionId") or ""),
        "pageId": str(cancelled.get("pageId") or ""),
        "reason": str(cancelled.get("reason") or ""),
        "cancelledBy": "page_boot",
        "requestedAt": str(cancelled.get("requestedAt") or ""),
    }
    root_mod.bridge_log(
        "info",
        "admin_bridge_desktop_regular_close_shutdown_cancelled",
        session_id=payload["sessionId"],
        page_id=payload["pageId"],
        reason=payload["reason"],
    )
    append_startup_metric("desktop_regular_close_shutdown_cancelled", payload, root_mod=root_mod)
    return payload


def _desktop_update_handoff_active(root_mod: Any) -> bool:
    try:
        status = root_mod._get_desktop_update_service().get_status_payload()
    except (OSError, RuntimeError, ValueError):
        return False
    if not isinstance(status, dict):
        return False
    download_state = str(status.get("downloadState") or "").strip().lower()
    install_state = str(status.get("installState") or "").strip().lower()
    if download_state == "downloading":
        return True
    return install_state in {"handoff_requested", "waiting_for_exit", "installing", "verifying"}


def owner_session_should_exit(*, root_mod: Any) -> bool:
    expired = bridge_runtime_state.owner_session_should_exit(
        parse_iso=root_mod.parse_iso,
        now_utc=root_mod.now_utc,
    )
    if expired:
        try:
            active_tasks_payload = root_mod._get_ops_api().get_current_task_state_payload()
        except (OSError, RuntimeError, ValueError):
            active_tasks_payload = {}
        active_task_rows = (
            active_tasks_payload.get("tasks") if isinstance(active_tasks_payload, dict) else []
        )
        active_tasks = [
            {
                "taskType": str(task.get("taskType") or task.get("type") or "").strip().lower(),
                "runId": str(task.get("runId") or "").strip(),
            }
            for task in (active_task_rows if isinstance(active_task_rows, list) else [])
            if isinstance(task, dict)
            and bool(task.get("active"))
            and str(task.get("taskType") or task.get("type") or "").strip().lower()
            in _EXIT_BLOCKING_TASK_TYPES
        ]
        shutdown_reason = (
            str(bridge_runtime_state.get_desktop_session_payload().get("shutdownReason") or "")
            .strip()
            .lower()
        )
        if _desktop_update_handoff_active(root_mod):
            owner_state = bridge_runtime_state.get_owner_state()
            root_mod.bridge_log(
                "info",
                "admin_bridge_owner_session_exit_suppressed_for_update_handoff",
                owner_mode=str(owner_state.get("ownerMode") or ""),
                owner_token=str(owner_state.get("ownerToken") or ""),
                session_id=str(owner_state.get("sessionId") or ""),
                shutdown_reason=shutdown_reason,
            )
            return False
        if (
            active_tasks
            and shutdown_reason != bridge_runtime_state.CONFIRMED_ACTIVE_WORK_CLOSE_REASON
        ):
            owner_state = bridge_runtime_state.get_owner_state()
            root_mod.bridge_log(
                "info",
                "admin_bridge_owner_session_exit_suppressed_for_active_tasks",
                owner_mode=str(owner_state.get("ownerMode") or ""),
                owner_token=str(owner_state.get("ownerToken") or ""),
                session_id=str(owner_state.get("sessionId") or ""),
                active_tasks=active_tasks,
            )
            return False
        owner_state = bridge_runtime_state.get_owner_state()
        root_mod.bridge_log(
            "info",
            "admin_bridge_owner_session_exit_requested",
            owner_mode=str(owner_state.get("ownerMode") or ""),
            owner_token=str(owner_state.get("ownerToken") or ""),
            session_id=str(owner_state.get("sessionId") or ""),
            started_by=str(owner_state.get("startedBy") or ""),
            last_activity_at=str(owner_state.get("lastActivityAt") or ""),
            idle_timeout_seconds=float(owner_state.get("idleTimeoutSeconds") or 0.0),
        )
    return expired


parse_iso = _shared_parse_iso_from_utils


def _posix_pid_is_zombie(pid: int) -> bool:
    stat_path = _PROC_ROOT / str(int(pid)) / "stat"
    try:
        stat_text = stat_path.read_text(encoding="utf-8", errors="replace").strip()
    except OSError:
        stat_text = ""
    if stat_text:
        try:
            state = stat_text.rsplit(") ", 1)[1].split(maxsplit=1)[0]
        except (IndexError, ValueError):
            state = ""
        if state.upper() == "Z":
            return True

    status_path = _PROC_ROOT / str(int(pid)) / "status"
    try:
        for line in status_path.read_text(encoding="utf-8", errors="replace").splitlines():
            if line.startswith("State:"):
                return line.split(":", 1)[1].strip().upper().startswith("Z")
    except OSError:
        return False
    return False


def pid_is_running(pid: int | None, *, root_mod: Any) -> bool:
    if int(pid if pid is not None else 0) <= 0:
        return False
    if sys.platform == "win32":
        try:
            import ctypes
            from ctypes import wintypes

            process_query_limited_information = 0x1000
            still_active = 259
            handle = ctypes.windll.kernel32.OpenProcess(
                process_query_limited_information,
                False,
                int(pid if pid is not None else 0),
            )
            if not handle:
                return False
            exit_code = wintypes.DWORD()
            try:
                if not ctypes.windll.kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code)):
                    return False
                return int(exit_code.value) == still_active
            finally:
                ctypes.windll.kernel32.CloseHandle(handle)
        except (OSError, TypeError, ValueError, AttributeError):
            return False
    try:
        root_mod.os.kill(int(pid or 0), 0)
    except OSError:
        return False
    return not _posix_pid_is_zombie(int(pid or 0))


def desktop_local_data_store() -> LocalDataStore:
    return cast(LocalDataStore, bridge_runtime_state.get_desktop_local_data_store())
