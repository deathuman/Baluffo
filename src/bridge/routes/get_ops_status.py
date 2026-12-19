"""Ops status GET route handlers.

AI boundary owns: ops status and health GET route response wiring only.
AI boundary implement in: ops health, task live summary, and pipeline KPI helpers.
AI boundary search before contracts: frontend callers, bridge route inventory, API docs.
AI boundary verify: `npm run lint:repo-guardrails` plus focused GET route tests.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any, Protocol, cast

from src.bridge.discovery_audit_artifacts import (
    PAGE_FETCH_LIFECYCLE_SIDECAR_FILENAME,
    PROBE_LIFECYCLE_RECEIPT_FILENAME,
)
from src.bridge.fetch_report_summary import fetch_report_summary_path
from src.bridge.performance_profile import time_operation
from src.bridge.routes.response_writer import BridgeResponseWriter
from src.bridge.runtime_backup import RuntimeBackupError, iter_runtime_backup_zip_chunks
from src.bridge.source_quality import SOURCE_QUALITY_FILENAME
from src.shared.hashing import sha256_file

# ponytail: idle-device Pi measurements put the uncached summary chains at
# 0.5-1.6s per poll (registry scans + alert-state rewrite), and the container
# gateway cuts dashboard-health?view=summary off at 0.75s -> degraded-stub
# flapping. TTL in-memory caches bound staleness to one poll interval; both
# caches also key on the sidecar stats their payloads embed, so a republished
# browser-fallback, probe or page-fetch receipt does not wait out the TTL.
# Ceiling: last-writer-wins across threads, benign for read-only summaries.
OPS_DASHBOARD_SUMMARY_CACHE_TTL_S = 10.0
OPS_FETCH_KPIS_CACHE_TTL_S = 15.0


class _OpsStatusRouteApi(Protocol):
    def compute_ops_fetch_kpis_summary(self) -> dict[str, Any]: ...

    def compute_ops_health(self) -> dict[str, Any]: ...

    def compute_ops_health_ready(self) -> dict[str, Any]: ...

    def compute_ops_dashboard_health(self) -> dict[str, Any]: ...

    def compute_ops_dashboard_health_summary(self) -> dict[str, Any]: ...

    def get_current_task_state_payload(self) -> dict[str, Any]: ...

    def get_current_task_state_summary_payload(self) -> dict[str, Any]: ...

    def get_lifecycle_run_history_rows(self) -> list[Any]: ...

    def get_task_live_payload(self, task_type: str, *, summary: bool = False) -> dict[str, Any]: ...


def _active_pipeline_or_fetch(api: _OpsStatusRouteApi) -> dict[str, Any]:
    """In-memory pipeline-status probe; never touches disk.

    Active-run payloads must bypass the caches so run transitions surface
    immediately instead of after a TTL window.
    """
    probe = getattr(api, "_active_pipeline_or_fetch_summary", None)
    if not callable(probe):
        probe = getattr(api, "get_jobs_pipeline_status_payload", None)
    if not callable(probe):
        return {}
    try:
        raw_payload: Any = probe()
    except (OSError, TypeError, ValueError):
        return {}
    if not isinstance(raw_payload, dict):
        return {}
    payload = raw_payload
    if not bool(payload.get("active")):
        return {}
    return {
        "active": True,
        "runId": str(payload.get("runId") or "").strip(),
        "stage": str(payload.get("stage") or "").strip(),
        "activeChildTaskType": str(payload.get("activeChildTaskType") or "").strip(),
        "activeChildRunId": str(payload.get("activeChildRunId") or "").strip(),
    }


_SUMMARY_CACHE_LOCKS: dict[str, threading.Lock] = {}
_SUMMARY_CACHE_LOCKS_GUARD = threading.Lock()


def _summary_cache_lock(cache_attr: str) -> threading.Lock:
    with _SUMMARY_CACHE_LOCKS_GUARD:
        lock = _SUMMARY_CACHE_LOCKS.get(cache_attr)
        if lock is None:
            lock = threading.Lock()
            _SUMMARY_CACHE_LOCKS[cache_attr] = lock
        return lock


def _summary_with_cache(
    api: _OpsStatusRouteApi,
    cache_attr: str,
    ttl_s: float,
    compute: Callable[[], dict[str, Any]],
    *,
    cache_key: tuple[Any, ...] | None = None,
) -> dict[str, Any]:
    """Single-flight TTL cache; entries are (expiresAt, payload, active, cacheKey).

    ponytail: one lock per cache serializes fill and read. Polls are 10s apart,
    so contention is nil and this prevents duplicate expensive computes plus
    older-overwrites-newer races across ThreadingHTTPServer threads.
    """
    with _summary_cache_lock(cache_attr):
        if _active_pipeline_or_fetch(api):
            # Active runs always recompute so stage transitions surface at once.
            payload = compute()
            setattr(api, cache_attr, (time.monotonic() + ttl_s, payload, True, cache_key))
            return payload
        cached = getattr(api, cache_attr, None)
        if (
            isinstance(cached, tuple)
            and len(cached) == 4
            and isinstance(cached[1], dict)
            and isinstance(cached[2], bool)
            and cached[3] == cache_key
            and cached[0] > time.monotonic()
            and cached[2] is False
        ):
            # Never serve a payload computed during an active run once idle:
            # it carries deferredDuringActiveRun / empty-alert markers.
            return cached[1]
        payload = compute()
        # Expiry measured after completion so slow computes don't shorten TTL.
        setattr(api, cache_attr, (time.monotonic() + ttl_s, payload, False, cache_key))
        return payload


_SIDECAR_SIGNATURE_HASH_MAX_BYTES = 1024 * 1024


def _sidecar_signature(path: Path) -> tuple[int, int, str] | None:
    """Content identity for a small sidecar whose bytes drive a cached payload.

    Size and mtime alone are not enough: Windows file timestamps advance in
    coarse ticks, so a same-size republish can land with an identical stat and
    leave the TTL cache serving the previous receipt. Hash the bounded sidecar
    content so the cache key changes with the bytes.
    """
    try:
        stat = path.stat()
    except (OSError, TypeError, ValueError):
        return None
    size = int(stat.st_size)
    digest = ""
    if size <= _SIDECAR_SIGNATURE_HASH_MAX_BYTES:
        try:
            digest = sha256_file(path)
        except OSError:
            return None
    return (int(stat.st_mtime_ns), size, digest)


def _fetch_kpis_sidecar_cache_key(api: _OpsStatusRouteApi) -> tuple[int, int, str] | None:
    """Content identity for the browser-fallback sidecar feeding the KPI payload.

    The KPI route's TTL cache must not hide a changed sidecar until expiry; the
    Admin Action Center reads browser fallback health from this payload.
    """
    report_path = getattr(api, "JOBS_FETCH_REPORT_PATH", None)
    if not report_path:
        return None
    return _sidecar_signature(fetch_report_summary_path(report_path))


def _dashboard_health_sidecar_cache_key(api: _OpsStatusRouteApi) -> tuple[Any, ...] | None:
    """Content identity for the sidecars the dashboard summary payload embeds.

    `compute_ops_dashboard_health_summary` reads the probe-wave receipt, the
    page-fetch lifecycle sidecar, the fetch-report summary (the browser
    alert's source), and the source-quality scores on every compute, so a
    republished, removed or recreated sidecar must invalidate the TTL entry
    instead of waiting out the window.
    Storage health is a live cached read, not a file, so it is not keyed here.
    """
    discovery_report = getattr(api, "DISCOVERY_REPORT_PATH", None)
    if not discovery_report:
        return None
    data_dir = Path(discovery_report).parent
    signatures: list[Any] = []
    for filename in (
        PROBE_LIFECYCLE_RECEIPT_FILENAME,
        PAGE_FETCH_LIFECYCLE_SIDECAR_FILENAME,
        SOURCE_QUALITY_FILENAME,
    ):
        signatures.append(_sidecar_signature(data_dir / filename))
    report_path = getattr(api, "JOBS_FETCH_REPORT_PATH", None)
    signatures.append(
        _sidecar_signature(fetch_report_summary_path(report_path)) if report_path else None
    )
    if report_path:
        from src.jobs.data_quality_check import DATA_QUALITY_LATEST_FILENAME

        signatures.append(
            _sidecar_signature(Path(report_path).with_name(DATA_QUALITY_LATEST_FILENAME))
        )
    else:
        signatures.append(None)
    return tuple(signatures)


def _handle_ops_health_route(
    handler: BridgeResponseWriter,
    *,
    api: _OpsStatusRouteApi,
    query: dict[str, list[str]],
) -> bool:
    view = str((query.get("view") or ["full"])[0] or "full").strip().lower()
    if view not in {"", "full", "ready"}:
        handler.send_json(
            {"ok": False, "error": f"unsupported ops health view: {view}"},
            status=400,
        )
        return True
    op_label = "ops.health.ready.route_payload" if view == "ready" else "ops.health.route_payload"
    with time_operation(op_label):
        payload = api.compute_ops_health_ready() if view == "ready" else api.compute_ops_health()
    handler.send_json(payload)
    return True


def _handle_ops_dashboard_health_route(
    handler: BridgeResponseWriter,
    *,
    api: _OpsStatusRouteApi,
    query: dict[str, list[str]],
) -> bool:
    view = str((query.get("view") or ["full"])[0] or "full").strip().lower()
    if view not in {"", "full", "summary"}:
        handler.send_json(
            {"ok": False, "error": f"unsupported dashboard-health view: {view}"},
            status=400,
        )
        return True
    dashboard_health_fn = cast(
        Callable[[], dict[str, Any]] | None,
        (
            getattr(api, "compute_ops_dashboard_health_summary", None)
            if view == "summary"
            else getattr(api, "compute_ops_dashboard_health", None)
        ),
    )
    op_label = (
        "ops.dashboard_health.summary.route_payload"
        if view == "summary"
        else "ops.dashboard_health.route_payload"
    )
    with time_operation(op_label):
        if view == "summary" and callable(dashboard_health_fn):
            payload = _summary_with_cache(
                api,
                "_ops_dashboard_summary_cache",
                OPS_DASHBOARD_SUMMARY_CACHE_TTL_S,
                dashboard_health_fn,
                cache_key=_dashboard_health_sidecar_cache_key(api),
            )
        else:
            payload = (
                dashboard_health_fn() if callable(dashboard_health_fn) else api.compute_ops_health()
            )
    handler.send_json(payload)
    return True


def _handle_ops_fetch_kpis_route(
    handler: BridgeResponseWriter,
    *,
    api: _OpsStatusRouteApi,
    query: dict[str, list[str]],
) -> bool:
    view = str((query.get("view") or ["summary"])[0] or "summary").strip().lower()
    if view not in {"", "summary"}:
        handler.send_json(
            {"ok": False, "error": f"unsupported fetch-kpis view: {view}"},
            status=400,
        )
        return True
    with time_operation("ops.fetch_kpis.summary.route_payload"):
        payload = _summary_with_cache(
            api,
            "_ops_fetch_kpis_cache",
            OPS_FETCH_KPIS_CACHE_TTL_S,
            api.compute_ops_fetch_kpis_summary,
            cache_key=_fetch_kpis_sidecar_cache_key(api),
        )
    handler.send_json(payload)
    return True


def _handle_ops_backups_route(handler: BridgeResponseWriter, *, api: _OpsStatusRouteApi) -> bool:
    lister = getattr(api, "list_runtime_backups", None)
    payload = (
        lister() if callable(lister) else {"ok": True, "backups": [], "count": 0, "policy": {}}
    )
    handler.send_json(payload)
    return True


def _handle_ops_backup_routes(
    handler: BridgeResponseWriter,
    *,
    api: _OpsStatusRouteApi,
    path: str,
    query: dict[str, list[str]],
) -> bool:
    if path == "/ops/backups":
        return _handle_ops_backups_route(handler, api=api)
    return _handle_ops_backup_download_route(handler, api=api, query=query)


def _handle_ops_backup_download_route(
    handler: BridgeResponseWriter,
    *,
    api: _OpsStatusRouteApi,
    query: dict[str, list[str]],
) -> bool:
    prepare = getattr(api, "prepare_runtime_backup_download", None)
    if not callable(prepare):
        handler.send_json(
            {
                "ok": False,
                "error": "runtime backup download not available",
                "errorCode": "not_implemented",
            },
            status=501,
        )
        return True
    backup_id = str((query.get("backupId") or [""])[0] or "").strip()
    try:
        info = prepare(backup_id)
    except RuntimeBackupError as exc:
        status = 404 if exc.code == "backup_not_found" else 400
        handler.send_json({"ok": False, "error": str(exc), "errorCode": exc.code}, status=status)
        return True
    if not isinstance(info, dict) or not bool(info.get("ok")):
        payload = (
            info
            if isinstance(info, dict)
            else {
                "ok": False,
                "error": "runtime backup download not available",
                "errorCode": "not_implemented",
            }
        )
        status = 501 if payload.get("errorCode") == "not_implemented" else 404
        handler.send_json({**payload, "ok": False}, status=status)
        return True
    chunks = iter_runtime_backup_zip_chunks(str(info.get("path") or ""))
    content_length = int(info.get("size") or 0)
    filename = str(info.get("fileName") or "runtime-backup.zip")
    send_stream = getattr(handler, "send_stream", None)
    if callable(send_stream):
        send_stream(
            chunks,
            content_type="application/zip",
            content_length=content_length,
            filename=filename,
            disposition="attachment",
            status=200,
            cache_control="no-store",
        )
    else:
        handler.send_bytes(
            b"".join(chunks),
            content_type="application/zip",
            filename=filename,
            disposition="attachment",
            status=200,
            cache_control="no-store",
        )
    return True


def _handle_ops_task_live_route(
    handler: BridgeResponseWriter,
    *,
    api: _OpsStatusRouteApi,
    path: str,
    query: dict[str, list[str]],
) -> bool:
    if not path.startswith("/ops/task-live/"):
        return False
    task_type = path.removeprefix("/ops/task-live/").strip().lower()
    if task_type not in {"fetch", "discovery", "sync"}:
        handler.send_json(
            {"ok": False, "error": f"unsupported task type: {task_type or 'unknown'}"},
            status=404,
        )
        return True
    view = str((query.get("view") or ["full"])[0] or "full").strip().lower()
    if view not in {"", "full", "summary"}:
        handler.send_json(
            {"ok": False, "error": f"unsupported task-live view: {view}"},
            status=400,
        )
        return True
    handler.send_json(api.get_task_live_payload(task_type, summary=view == "summary"))
    return True


def handle_ops_status_routes(
    handler: BridgeResponseWriter,
    *,
    api: _OpsStatusRouteApi,
    path: str,
    query: dict[str, list[str]],
) -> bool:
    if path == "/ops/health":
        return _handle_ops_health_route(handler, api=api, query=query)

    if path == "/ops/dashboard-health":
        return _handle_ops_dashboard_health_route(handler, api=api, query=query)

    if path == "/ops/fetch-kpis":
        return _handle_ops_fetch_kpis_route(handler, api=api, query=query)

    if path == "/ops/history":
        limit_raw = (query.get("limit") or ["30"])[0]
        try:
            limit = max(1, min(200, int(limit_raw)))
        except ValueError:
            limit = 30
        rows = list(api.get_lifecycle_run_history_rows() or [])
        handler.send_json({"runs": rows[-limit:], "count": len(rows)})
        return True

    if path == "/ops/task-state":
        view = str((query.get("view") or [""])[0] or "").strip().lower()
        if view == "summary":
            with time_operation("ops.task_state.summary"):
                payload = api.get_current_task_state_summary_payload()
        else:
            with time_operation("ops.task_state.full"):
                payload = api.get_current_task_state_payload()
        handler.send_json(payload)
        return True

    if path in {"/ops/backups", "/ops/backups/download"}:
        return _handle_ops_backup_routes(handler, api=api, path=path, query=query)

    if _handle_ops_task_live_route(handler, api=api, path=path, query=query):
        return True

    return False
