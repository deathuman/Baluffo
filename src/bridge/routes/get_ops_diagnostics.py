"""Ops diagnostics GET route handlers.

AI boundary owns: ops diagnostic GET route response wiring only.
AI boundary implement in: metrics, logs, diagnostics, and performance-profile helpers.
AI boundary search before contracts: frontend callers, bridge route inventory, API docs.
AI boundary verify: `npm run lint:repo-guardrails` plus focused GET route tests.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Protocol

from src.bridge.container_mode import is_container_runtime
from src.bridge.discovery_audit_artifacts import get_discovery_audit_artifacts_payload
from src.bridge.performance_profile import snapshot_performance_profile
from src.bridge.routes.response_writer import BridgeResponseWriter
from src.bridge.routes.route_storage_metrics import storage_metrics_data_dir
from src.bridge.support_bundle import collect_support_bundle
from src.bridge.task_failure_attempts import get_task_failure_attempts_payload
from src.jobs.common.browser_fallback_queue_diagnostics import (
    LEGACY_BROWSER_FALLBACK_QUEUE_FILENAME,
    build_browser_fallback_queue_diagnostics,
)
from src.shared.timing_counters import snapshot_counters
from src.shared.utils import coerce_int
from src.storage_metrics import snapshot_storage_metrics


class _OpsDiagnosticsRouteApi(Protocol):
    DISCOVERY_LOG_PATH: Path
    DISCOVERY_REPORT_PATH: Path
    FETCHER_LOG_PATH: Path
    JOBS_FETCH_REPORT_PATH: Path
    app_version: str
    runtime_config: Any

    def compute_fetcher_metrics(self, *, window_runs: int = 20) -> dict[str, Any]: ...

    def probe_browser_fallback_health(self, *, timeout_s: int = 10) -> dict[str, Any]: ...

    def get_current_task_state_summary_payload(self) -> dict[str, Any]: ...

    def get_storage_health_payload(self) -> dict[str, Any]: ...

    def get_storage_maintenance_preview(self) -> dict[str, Any]: ...

    def get_storage_diagnostic_payload(self) -> dict[str, Any]: ...

    def get_storage_rebuild_payload(self) -> dict[str, Any]: ...

    def get_storage_reclaim_payload(
        self, *, refresh: bool = False, scope: str = "modal"
    ) -> dict[str, Any]: ...

    def load_json_object(self, path: Path, default: Any) -> dict[str, Any]: ...


def _performance_profile_runtime(api: _OpsDiagnosticsRouteApi) -> dict[str, Any]:
    runtime_config = getattr(api, "runtime_config", None)
    owner_mode = str(getattr(runtime_config, "owner_mode", "") or "")
    if is_container_runtime(api):
        runtime_mode = "container"
    elif bool(getattr(runtime_config, "desktop_mode", False)):
        runtime_mode = "desktop"
    else:
        runtime_mode = "bridge"
    return {
        "appVersion": str(getattr(api, "app_version", "") or ""),
        "runtimeMode": runtime_mode,
        "ownerMode": owner_mode,
    }


def _storage_reclaim_scope(api: _OpsDiagnosticsRouteApi) -> str:
    """The container blocks behind a modal; desktop renders the same run inline."""
    if is_container_runtime(api):
        return "modal"
    runtime_config = getattr(api, "runtime_config", None)
    return "inline" if bool(getattr(runtime_config, "desktop_mode", False)) else "modal"


def _query_flag(query: dict[str, list[str]], name: str) -> bool:
    raw = str((query.get(name) or ["0"])[0]).strip().lower()
    return raw in {"1", "true", "yes", "on"}


def _fetcher_metrics_window_runs(query: dict[str, list[str]]) -> int:
    window_raw = (query.get("windowRuns") or ["20"])[0]
    try:
        return max(1, min(200, int(window_raw)))
    except (TypeError, ValueError, OverflowError):
        return 20


def _handle_storage_get_routes(
    handler: BridgeResponseWriter,
    *,
    api: _OpsDiagnosticsRouteApi,
    path: str,
    query: dict[str, list[str]],
) -> bool:
    if path == "/ops/storage-health":
        handler.send_json(api.get_storage_health_payload())
        return True
    if path == "/ops/storage-reclaim":
        handler.send_json(
            api.get_storage_reclaim_payload(
                refresh=_query_flag(query, "refresh"),
                scope=_storage_reclaim_scope(api),
            )
        )
        return True
    if path == "/ops/storage-maintenance/preview":
        handler.send_json(api.get_storage_maintenance_preview())
        return True
    if path == "/ops/storage-diagnostic":
        handler.send_json(api.get_storage_diagnostic_payload())
        return True
    if path == "/ops/storage-rebuild":
        handler.send_json(api.get_storage_rebuild_payload())
        return True
    return False


def handle_ops_browser_probe_route(
    handler: BridgeResponseWriter,
    *,
    api: _OpsDiagnosticsRouteApi,
    path: str,
    query: dict[str, list[str]],
) -> bool:
    """Handle the one on-demand browser probe, clamping its timeout to 1-30s."""
    if path == "/ops/browser-probe":
        timeout_raw = (query.get("timeoutS") or ["10"])[0]
        timeout_s = coerce_int(timeout_raw, 10, minimum=1, maximum=30)
        payload = api.probe_browser_fallback_health(timeout_s=timeout_s)
        handler.send_json(payload, status=409 if payload.get("busy") else 200)
        return True
    return False


def handle_ops_diagnostic_routes(
    handler: BridgeResponseWriter,
    *,
    api: _OpsDiagnosticsRouteApi,
    path: str,
    query: dict[str, list[str]],
) -> bool:
    if path == "/ops/fetcher-metrics":
        window_runs = _fetcher_metrics_window_runs(query)
        handler.send_json(api.compute_fetcher_metrics(window_runs=window_runs))
        return True

    if path == "/ops/perf-counters":
        handler.send_json({"ok": True, "counters": snapshot_counters()})
        return True

    if path == "/ops/support-bundle":
        body, filename = collect_support_bundle(api)
        handler.send_bytes(
            body,
            content_type="application/zip",
            filename=filename,
            disposition="attachment",
        )
        return True

    if path == "/ops/performance-profile":
        # snapshot_performance_profile already includes acceptMetrics, so a
        # listener accept stall is visible next to the route timings that
        # explain it.
        handler.send_json(snapshot_performance_profile(runtime=_performance_profile_runtime(api)))
        return True

    if path == "/ops/storage-metrics":
        handler.send_json(
            {
                "ok": True,
                "storageMetrics": snapshot_storage_metrics(storage_metrics_data_dir(api)),
                "routeCounters": snapshot_counters(),
            }
        )
        return True

    if _handle_storage_get_routes(handler, api=api, path=path, query=query):
        return True

    if path == "/ops/discovery-audit-artifacts":
        handler.send_json(get_discovery_audit_artifacts_payload(api))
        return True

    if path == "/ops/task-failure-attempts":
        handler.send_json(get_task_failure_attempts_payload(api))
        return True

    if path == "/ops/browser-fallback-queue":
        handler.send_json(
            build_browser_fallback_queue_diagnostics(
                storage_metrics_data_dir(api) / LEGACY_BROWSER_FALLBACK_QUEUE_FILENAME
            )
        )
        return True

    return False
