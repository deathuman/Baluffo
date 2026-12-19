from __future__ import annotations

import ast
import re
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
ADMIN_BRIDGE_API = "docs/admin-bridge-api.md"

ROUTE_HANDLER_METHODS = {
    "src/bridge/routes/get_admin_bootstrap.py": "GET",
    "src/bridge/routes/get_admin_ops_tab_counts.py": "GET",
    "src/bridge/routes/get_app.py": "GET",
    "src/bridge/routes/get_discovery.py": "GET",
    "src/bridge/routes/get_fetch_report.py": "GET",
    "src/bridge/routes/get_local_data.py": "GET",
    "src/bridge/routes/get_ops_diagnostics.py": "GET",
    "src/bridge/routes/get_ops_status.py": "GET",
    "src/bridge/routes/get_pipeline_tasks.py": "GET",
    "src/bridge/routes/get_registry.py": "GET",
    "src/bridge/routes/get_registry_conflicts.py": "GET",
    "src/bridge/routes/get_routes.py": "GET",
    "src/bridge/routes/get_source_policy.py": "GET",
    "src/bridge/routes/get_sync.py": "GET",
    "src/bridge/routes/post_routes_admin.py": "POST",
    "src/bridge/routes/post_routes_local_data.py": "POST",
    "src/bridge/routes/post_routes_update.py": "POST",
}

EXACT = "exact"
PREFIX = "prefix"
SURFACES = {"public", "support", "internal"}
MATCH_KINDS = {EXACT, PREFIX}


@dataclass(frozen=True)
class BridgeRoute:
    method: str
    pattern: str
    match_kind: str
    handler_file: str
    surface: str
    caller_files: tuple[str, ...] = ()
    contract_doc: str = ADMIN_BRIDGE_API
    verification: str = (
        "python -m pytest tests/bridge/test_routes_get.py tests/bridge/test_routes_smoke.py -q"
    )
    doc_pattern: str = ""
    rationale: str = ""

    def key(self) -> tuple[str, str, str, str]:
        return (self.method, self.match_kind, self.pattern, self.handler_file)

    def doc_token(self) -> str:
        return self.doc_pattern or self.pattern


@dataclass(frozen=True)
class DiscoveredRoute:
    method: str
    pattern: str
    match_kind: str
    handler_file: str
    line: int

    def key(self) -> tuple[str, str, str, str]:
        return (self.method, self.match_kind, self.pattern, self.handler_file)


GET_HANDLER = "src/bridge/routes/get_routes.py"
GET_ADMIN_BOOTSTRAP_HANDLER = "src/bridge/routes/get_admin_bootstrap.py"
GET_ADMIN_OPS_TAB_COUNTS_HANDLER = "src/bridge/routes/get_admin_ops_tab_counts.py"
GET_APP_HANDLER = "src/bridge/routes/get_app.py"
GET_DISCOVERY_HANDLER = "src/bridge/routes/get_discovery.py"
GET_FETCH_REPORT_HANDLER = "src/bridge/routes/get_fetch_report.py"
GET_LOCAL_DATA_HANDLER = "src/bridge/routes/get_local_data.py"
GET_OPS_DIAGNOSTICS_HANDLER = "src/bridge/routes/get_ops_diagnostics.py"
GET_OPS_STATUS_HANDLER = "src/bridge/routes/get_ops_status.py"
GET_PIPELINE_TASKS_HANDLER = "src/bridge/routes/get_pipeline_tasks.py"
GET_REGISTRY_HANDLER = "src/bridge/routes/get_registry.py"
GET_REGISTRY_CONFLICTS_HANDLER = "src/bridge/routes/get_registry_conflicts.py"
GET_SOURCE_POLICY_HANDLER = "src/bridge/routes/get_source_policy.py"
GET_SYNC_HANDLER = "src/bridge/routes/get_sync.py"
POST_ADMIN_HANDLER = "src/bridge/routes/post_routes_admin.py"
POST_LOCAL_DATA_HANDLER = "src/bridge/routes/post_routes_local_data.py"
POST_UPDATE_HANDLER = "src/bridge/routes/post_routes_update.py"

ADMIN_DISCOVERY_CALLERS = (
    "frontend/admin/app/discovery.js",
    "frontend/admin/app/discovery/logs.js",
    "frontend/admin/app/discovery/progress.js",
    "frontend/admin/app/discovery/watch.js",
)
ADMIN_FETCHER_CALLERS = (
    "frontend/admin/app/fetcher.js",
    "frontend/admin/app/fetcher/logs.js",
    "frontend/admin/app/fetcher/report.js",
    "frontend/admin/app/fetcher/watch.js",
)
ADMIN_OPS_CALLERS = (
    "frontend/admin/app/ops/bridge-status.js",
    "frontend/admin/app/ops/health.js",
    "frontend/admin/app/ops/task-state.js",
)
ADMIN_REGISTRY_CALLERS = (
    "frontend/admin/app/registry/load.js",
    "frontend/admin/app/registry/mutations.js",
)
ADMIN_SYNC_CALLERS = ("frontend/admin/app/sync.js",)
LOCAL_DATA_CALLERS = (
    "frontend/shared/local-data/desktop/api.js",
    "frontend/shared/local-data/desktop/lifecycle.js",
    "frontend/shared/local-data/desktop/state.js",
)
PIPELINE_CALLERS = (
    "frontend/jobs/app/runtime.js",
    "frontend/jobs/app/runtime/pipeline-controller.js",
)
JOBS_BOOTSTRAP_CALLERS = (
    "frontend/jobs/app/feed.js",
    "frontend/jobs/app/runtime/boot.js",
)
STARTUP_METRIC_CALLERS = (
    "frontend/admin/data-source.js",
    "frontend/saved/app/runtime/composition.js",
)
UPDATE_CALLERS = (
    "frontend/jobs/app/desktop-update-controller.js",
    "frontend/shared/app-version.js",
)
ADMIN_BOOTSTRAP_CALLERS = (
    "frontend/admin/app/auth.js",
    "frontend/admin/app/runtime/composition.js",
)


def _route(
    method: str,
    pattern: str,
    match_kind: str,
    handler_file: str,
    surface: str,
    *,
    caller_files: tuple[str, ...] = (),
    contract_doc: str = ADMIN_BRIDGE_API,
    verification: str = "python -m pytest tests/bridge/test_routes_get.py tests/bridge/test_routes_smoke.py -q",
    doc_pattern: str = "",
    rationale: str = "",
) -> BridgeRoute:
    return BridgeRoute(
        method=method,
        pattern=pattern,
        match_kind=match_kind,
        handler_file=handler_file,
        surface=surface,
        caller_files=caller_files,
        contract_doc=contract_doc,
        verification=verification,
        doc_pattern=doc_pattern,
        rationale=rationale,
    )


BRIDGE_ROUTES: tuple[BridgeRoute, ...] = (
    _route(
        "GET",
        "/admin/bootstrap",
        EXACT,
        GET_ADMIN_BOOTSTRAP_HANDLER,
        "public",
        caller_files=ADMIN_BOOTSTRAP_CALLERS,
    ),
    _route(
        "GET",
        "/admin/ops-tab-counts",
        EXACT,
        GET_ADMIN_OPS_TAB_COUNTS_HANDLER,
        "support",
        caller_files=ADMIN_OPS_CALLERS,
    ),
    _route(
        "GET",
        "/app/ready",
        EXACT,
        GET_APP_HANDLER,
        "public",
        caller_files=ADMIN_OPS_CALLERS,
    ),
    _route(
        "GET",
        "/discovery/report",
        EXACT,
        GET_DISCOVERY_HANDLER,
        "support",
        caller_files=ADMIN_DISCOVERY_CALLERS,
    ),
    _route(
        "GET",
        "/discovery/candidates",
        EXACT,
        GET_DISCOVERY_HANDLER,
        "public",
        caller_files=ADMIN_DISCOVERY_CALLERS,
    ),
    _route(
        "GET",
        "/desktop-local-data/session",
        EXACT,
        GET_LOCAL_DATA_HANDLER,
        "public",
        caller_files=LOCAL_DATA_CALLERS,
    ),
    _route(
        "GET",
        "/desktop-local-data/profiles",
        EXACT,
        GET_LOCAL_DATA_HANDLER,
        "public",
        caller_files=LOCAL_DATA_CALLERS,
    ),
    _route(
        "GET",
        "/desktop-local-data/saved-jobs",
        EXACT,
        GET_LOCAL_DATA_HANDLER,
        "public",
        caller_files=LOCAL_DATA_CALLERS,
    ),
    _route(
        "GET",
        "/desktop-local-data/saved-job-keys",
        EXACT,
        GET_LOCAL_DATA_HANDLER,
        "public",
        caller_files=LOCAL_DATA_CALLERS,
    ),
    _route(
        "GET",
        "/desktop-local-data/availability-attention",
        EXACT,
        GET_LOCAL_DATA_HANDLER,
        "public",
        caller_files=LOCAL_DATA_CALLERS,
        verification="python -m pytest tests/bridge/test_job_availability_routes.py -q",
    ),
    _route(
        "GET",
        "/desktop-local-data/availability-overlay",
        EXACT,
        GET_LOCAL_DATA_HANDLER,
        "public",
        caller_files=LOCAL_DATA_CALLERS,
        verification="python -m pytest tests/test_local_data_store_availability.py -q",
    ),
    _route(
        "GET",
        "/desktop-local-data/attachments",
        EXACT,
        GET_LOCAL_DATA_HANDLER,
        "public",
        caller_files=LOCAL_DATA_CALLERS,
    ),
    _route(
        "GET",
        "/desktop-local-data/attachments/content",
        EXACT,
        GET_LOCAL_DATA_HANDLER,
        "public",
        caller_files=LOCAL_DATA_CALLERS,
    ),
    _route(
        "GET",
        "/desktop-local-data/backup/export-file",
        EXACT,
        GET_LOCAL_DATA_HANDLER,
        "public",
        caller_files=LOCAL_DATA_CALLERS,
    ),
    _route(
        "GET",
        "/desktop-local-data/backup/pre-import-copies",
        EXACT,
        GET_LOCAL_DATA_HANDLER,
        "public",
        caller_files=LOCAL_DATA_CALLERS,
    ),
    _route(
        "GET",
        "/desktop-local-data/activity",
        EXACT,
        GET_LOCAL_DATA_HANDLER,
        "public",
        caller_files=LOCAL_DATA_CALLERS,
    ),
    _route(
        "GET",
        "/desktop-local-data/startup-metrics",
        EXACT,
        GET_LOCAL_DATA_HANDLER,
        "support",
        caller_files=STARTUP_METRIC_CALLERS,
    ),
    _route(
        "POST",
        "/desktop-local-data/startup-metrics/batch",
        EXACT,
        POST_LOCAL_DATA_HANDLER,
        "support",
        caller_files=STARTUP_METRIC_CALLERS,
    ),
    _route(
        "GET",
        "/app/update-status",
        EXACT,
        GET_APP_HANDLER,
        "public",
        caller_files=UPDATE_CALLERS,
    ),
    _route(
        "GET",
        "/registry/sources",
        EXACT,
        GET_REGISTRY_HANDLER,
        "public",
        caller_files=ADMIN_REGISTRY_CALLERS,
    ),
    _route(
        "GET",
        "/discovery/log",
        EXACT,
        GET_DISCOVERY_HANDLER,
        "support",
        caller_files=ADMIN_DISCOVERY_CALLERS,
    ),
    _route(
        "GET",
        "/fetcher/log",
        EXACT,
        GET_FETCH_REPORT_HANDLER,
        "support",
        caller_files=ADMIN_FETCHER_CALLERS,
    ),
    _route(
        "GET",
        "/registry/summary",
        EXACT,
        GET_REGISTRY_HANDLER,
        "public",
        caller_files=ADMIN_REGISTRY_CALLERS,
    ),
    _route(
        "GET",
        "/ops/health",
        EXACT,
        GET_OPS_STATUS_HANDLER,
        "support",
        caller_files=ADMIN_OPS_CALLERS + ("frontend/shared/admin-bridge-button.js",),
    ),
    _route(
        "GET",
        "/ops/backups",
        EXACT,
        GET_OPS_STATUS_HANDLER,
        "support",
        caller_files=("frontend/admin/app/storage-breakdown.js",),
    ),
    _route(
        "GET",
        "/ops/backups/download",
        EXACT,
        GET_OPS_STATUS_HANDLER,
        "support",
        caller_files=("frontend/admin/app/storage-breakdown.js",),
    ),
    _route(
        "GET",
        "/ops/dashboard-health",
        EXACT,
        GET_OPS_STATUS_HANDLER,
        "support",
        caller_files=ADMIN_OPS_CALLERS,
    ),
    _route(
        "GET",
        "/ops/fetch-kpis",
        EXACT,
        GET_OPS_STATUS_HANDLER,
        "support",
        caller_files=ADMIN_OPS_CALLERS,
    ),
    _route(
        "GET",
        "/ops/history",
        EXACT,
        GET_OPS_STATUS_HANDLER,
        "support",
        caller_files=ADMIN_OPS_CALLERS,
    ),
    _route(
        "GET",
        "/discovery/config",
        EXACT,
        GET_DISCOVERY_HANDLER,
        "public",
        caller_files=ADMIN_DISCOVERY_CALLERS,
    ),
    _route(
        "GET",
        "/ops/task-state",
        EXACT,
        GET_OPS_STATUS_HANDLER,
        "support",
        caller_files=ADMIN_OPS_CALLERS + PIPELINE_CALLERS,
    ),
    _route(
        "GET",
        "/ops/task-live/",
        PREFIX,
        GET_OPS_STATUS_HANDLER,
        "support",
        caller_files=("frontend/admin/app/live-task.js",),
    ),
    _route(
        "GET",
        "/ops/fetcher-metrics",
        EXACT,
        GET_OPS_DIAGNOSTICS_HANDLER,
        "support",
        caller_files=ADMIN_FETCHER_CALLERS,
    ),
    _route(
        "GET",
        "/ops/perf-counters",
        EXACT,
        GET_OPS_DIAGNOSTICS_HANDLER,
        "internal",
        contract_doc="",
        rationale="Internal diagnostics snapshot for route timing and perf-counter tests.",
    ),
    _route(
        "GET",
        "/ops/performance-profile",
        EXACT,
        GET_OPS_DIAGNOSTICS_HANDLER,
        "support",
        caller_files=ADMIN_OPS_CALLERS,
    ),
    _route(
        "GET",
        "/ops/storage-metrics",
        EXACT,
        GET_OPS_DIAGNOSTICS_HANDLER,
        "support",
        caller_files=ADMIN_OPS_CALLERS,
    ),
    _route(
        "GET",
        "/ops/support-bundle",
        EXACT,
        GET_OPS_DIAGNOSTICS_HANDLER,
        "support",
        caller_files=("frontend/admin/app/support-bundle.js",),
        rationale="One-click redacted support snapshot; read-only and never starts storage work.",
    ),
    _route(
        "GET",
        "/ops/storage-health",
        EXACT,
        GET_OPS_DIAGNOSTICS_HANDLER,
        "support",
        caller_files=ADMIN_OPS_CALLERS,
    ),
    _route(
        "GET",
        "/ops/storage-maintenance/preview",
        EXACT,
        GET_OPS_DIAGNOSTICS_HANDLER,
        "support",
        caller_files=("frontend/admin/app/storage-breakdown.js",),
    ),
    _route(
        "GET",
        "/ops/storage-diagnostic",
        EXACT,
        GET_OPS_DIAGNOSTICS_HANDLER,
        "support",
        caller_files=("frontend/admin/app/storage-breakdown.js",),
    ),
    _route(
        "GET",
        "/ops/discovery-audit-artifacts",
        EXACT,
        GET_OPS_DIAGNOSTICS_HANDLER,
        "support",
        caller_files=ADMIN_OPS_CALLERS,
    ),
    _route(
        "GET",
        "/ops/task-failure-attempts",
        EXACT,
        GET_OPS_DIAGNOSTICS_HANDLER,
        "support",
        caller_files=ADMIN_OPS_CALLERS,
    ),
    _route(
        "GET",
        "/ops/browser-fallback-queue",
        EXACT,
        GET_OPS_DIAGNOSTICS_HANDLER,
        "support",
        caller_files=ADMIN_OPS_CALLERS,
    ),
    _route(
        "GET",
        "/ops/browser-probe",
        EXACT,
        GET_OPS_DIAGNOSTICS_HANDLER,
        "support",
        rationale=(
            "On-demand bounded browser health probe for container diagnosis; "
            "the Admin UI does not poll it."
        ),
        verification=(
            "python -m pytest tests/bridge/test_routes_get.py "
            "tests/bridge/test_ops_browser_probe.py -q"
        ),
    ),
    _route(
        "GET",
        "/ops/fetch-report",
        EXACT,
        GET_FETCH_REPORT_HANDLER,
        "support",
        caller_files=ADMIN_FETCHER_CALLERS,
    ),
    _route(
        "GET",
        "/ops/fetch-report-history",
        EXACT,
        GET_FETCH_REPORT_HANDLER,
        "support",
    ),
    _route(
        "GET",
        "/source-policy/recommendations",
        EXACT,
        GET_SOURCE_POLICY_HANDLER,
        "support",
        caller_files=ADMIN_OPS_CALLERS,
    ),
    _route(
        "GET",
        "/registry/conflicts",
        EXACT,
        GET_REGISTRY_CONFLICTS_HANDLER,
        "support",
        caller_files=ADMIN_REGISTRY_CALLERS,
    ),
    _route(
        "GET", "/sync/status", EXACT, GET_SYNC_HANDLER, "public", caller_files=ADMIN_SYNC_CALLERS
    ),
    _route(
        "GET",
        "/tasks/run-jobs-pipeline-status",
        EXACT,
        GET_PIPELINE_TASKS_HANDLER,
        "public",
        caller_files=PIPELINE_CALLERS,
    ),
    _route(
        "GET",
        "/tasks/job-availability-check-status",
        EXACT,
        GET_PIPELINE_TASKS_HANDLER,
        "public",
        caller_files=(*PIPELINE_CALLERS, *LOCAL_DATA_CALLERS),
        verification="python -m pytest tests/bridge/test_job_availability_routes.py -q",
    ),
    _route(
        "GET",
        "/tasks/jobs-pipeline-schedule",
        EXACT,
        GET_PIPELINE_TASKS_HANDLER,
        "support",
        caller_files=ADMIN_OPS_CALLERS,
        verification="python -m pytest tests/bridge/test_pipeline_schedule_routes.py -q",
    ),
    _route(
        "POST",
        "/dedup/review-action",
        EXACT,
        POST_ADMIN_HANDLER,
        "support",
        caller_files=ADMIN_OPS_CALLERS,
    ),
    _route(
        "POST",
        "/source-policy/review-action",
        EXACT,
        POST_ADMIN_HANDLER,
        "support",
        caller_files=ADMIN_OPS_CALLERS,
    ),
    _route(
        "POST",
        "/source-policy/migration-link-action",
        EXACT,
        POST_ADMIN_HANDLER,
        "support",
        caller_files=ADMIN_OPS_CALLERS,
    ),
    _route(
        "POST",
        "/sources/manual",
        EXACT,
        POST_ADMIN_HANDLER,
        "public",
        caller_files=ADMIN_REGISTRY_CALLERS,
    ),
    _route(
        "POST",
        "/discovery/check-source",
        EXACT,
        POST_ADMIN_HANDLER,
        "public",
        caller_files=ADMIN_DISCOVERY_CALLERS,
    ),
    _route(
        "POST",
        "/registry/conflicts/check-sources",
        EXACT,
        POST_ADMIN_HANDLER,
        "support",
        caller_files=ADMIN_REGISTRY_CALLERS,
    ),
    _route(
        "POST",
        "/registry/approve",
        EXACT,
        POST_ADMIN_HANDLER,
        "public",
        caller_files=ADMIN_REGISTRY_CALLERS,
    ),
    _route(
        "POST",
        "/registry/approve-chain",
        EXACT,
        POST_ADMIN_HANDLER,
        "public",
        caller_files=ADMIN_REGISTRY_CALLERS,
    ),
    _route(
        "POST",
        "/registry/reject",
        EXACT,
        POST_ADMIN_HANDLER,
        "public",
        caller_files=ADMIN_REGISTRY_CALLERS,
    ),
    _route(
        "POST",
        "/registry/reject-chain",
        EXACT,
        POST_ADMIN_HANDLER,
        "public",
        caller_files=ADMIN_REGISTRY_CALLERS,
    ),
    _route(
        "POST",
        "/registry/demote-active",
        EXACT,
        POST_ADMIN_HANDLER,
        "support",
        caller_files=ADMIN_REGISTRY_CALLERS,
    ),
    _route(
        "POST",
        "/registry/conflicts/auto-demote-safe",
        EXACT,
        POST_ADMIN_HANDLER,
        "support",
        caller_files=ADMIN_REGISTRY_CALLERS,
    ),
    _route(
        "POST",
        "/registry/restore-rejected",
        EXACT,
        POST_ADMIN_HANDLER,
        "public",
        caller_files=ADMIN_REGISTRY_CALLERS,
    ),
    _route(
        "POST",
        "/registry/delete",
        EXACT,
        POST_ADMIN_HANDLER,
        "public",
        caller_files=ADMIN_REGISTRY_CALLERS,
    ),
    _route(
        "POST",
        "/registry/sheet-cleanup",
        EXACT,
        POST_ADMIN_HANDLER,
        "support",
        verification="python -m pytest tests/admin/test_admin_bridge_sheet_cleanup_route.py -q",
    ),
    _route(
        "POST",
        "/tasks/run-discovery",
        EXACT,
        POST_ADMIN_HANDLER,
        "public",
        caller_files=ADMIN_DISCOVERY_CALLERS,
    ),
    _route(
        "POST",
        "/tasks/run-jobs-pipeline",
        EXACT,
        POST_ADMIN_HANDLER,
        "public",
        caller_files=PIPELINE_CALLERS,
    ),
    _route(
        "POST",
        "/tasks/job-availability-check",
        EXACT,
        POST_ADMIN_HANDLER,
        "public",
        caller_files=(*PIPELINE_CALLERS, *LOCAL_DATA_CALLERS),
        verification="python -m pytest tests/bridge/test_job_availability_routes.py -q",
    ),
    _route(
        "POST",
        "/tasks/jobs-pipeline-schedule",
        EXACT,
        POST_ADMIN_HANDLER,
        "support",
        caller_files=ADMIN_OPS_CALLERS,
        verification="python -m pytest tests/bridge/test_pipeline_schedule_routes.py -q",
    ),
    _route(
        "POST",
        "/tasks/abort",
        EXACT,
        POST_ADMIN_HANDLER,
        "public",
        caller_files=(*PIPELINE_CALLERS, *ADMIN_OPS_CALLERS),
    ),
    _route(
        "POST",
        "/tasks/run-jobs-bootstrap",
        EXACT,
        POST_ADMIN_HANDLER,
        "public",
        caller_files=JOBS_BOOTSTRAP_CALLERS,
        verification="python -m pytest tests/bridge/test_routes_post.py "
        "tests/bridge/test_task_launch_bootstrap.py -q",
    ),
    _route(
        "POST",
        "/tasks/run-sync-pull",
        EXACT,
        POST_ADMIN_HANDLER,
        "public",
        caller_files=ADMIN_SYNC_CALLERS,
    ),
    _route(
        "POST",
        "/tasks/run-sync-push",
        EXACT,
        POST_ADMIN_HANDLER,
        "public",
        caller_files=ADMIN_SYNC_CALLERS,
    ),
    _route(
        "POST",
        "/tasks/run-fetcher",
        EXACT,
        POST_ADMIN_HANDLER,
        "public",
        caller_files=ADMIN_FETCHER_CALLERS,
    ),
    _route(
        "POST",
        "/discovery/config",
        EXACT,
        POST_ADMIN_HANDLER,
        "public",
        caller_files=ADMIN_DISCOVERY_CALLERS,
    ),
    _route(
        "POST",
        "/ops/alerts/ack",
        EXACT,
        POST_ADMIN_HANDLER,
        "support",
        caller_files=ADMIN_OPS_CALLERS,
    ),
    _route(
        "POST",
        "/ops/storage-diagnostic",
        EXACT,
        POST_ADMIN_HANDLER,
        "support",
        caller_files=("frontend/admin/app/storage-breakdown.js",),
    ),
    _route(
        "POST",
        "/ops/storage-diagnostic/cancel",
        EXACT,
        POST_ADMIN_HANDLER,
        "support",
        caller_files=("frontend/admin/app/storage-breakdown.js",),
    ),
    _route(
        "POST",
        "/ops/storage-maintenance",
        EXACT,
        POST_ADMIN_HANDLER,
        "support",
        caller_files=("frontend/admin/app/storage-breakdown.js",),
    ),
    _route(
        "POST",
        "/ops/storage-maintenance/cancel",
        EXACT,
        POST_ADMIN_HANDLER,
        "support",
        caller_files=("frontend/admin/app/storage-breakdown.js",),
    ),
    _route(
        "GET",
        "/ops/storage-rebuild",
        EXACT,
        GET_OPS_DIAGNOSTICS_HANDLER,
        "support",
        caller_files=("frontend/admin/app/storage-breakdown.js",),
    ),
    _route(
        "GET",
        "/ops/storage-reclaim",
        EXACT,
        GET_OPS_DIAGNOSTICS_HANDLER,
        "support",
        caller_files=(),
        rationale=(
            "Read-only reclaim verdict, status and journal; cached for 60 s and never "
            "starts work. The storage panel is its caller once the presentation slice lands."
        ),
    ),
    _route(
        "POST",
        "/ops/storage-reclaim",
        EXACT,
        POST_ADMIN_HANDLER,
        "support",
        caller_files=(),
        rationale=(
            "Starts one journaled reclaim run or answers the blocker that refused it; the "
            "storage panel is its caller once the presentation slice lands."
        ),
    ),
    _route(
        "POST",
        "/ops/storage-reclaim/cancel",
        EXACT,
        POST_ADMIN_HANDLER,
        "support",
        caller_files=(),
        rationale=(
            "Cancels a reclaim run by runId, delegating to the rebuild cancel once the "
            "copy owns it; the storage panel is its caller once presentation lands."
        ),
    ),
    _route(
        "POST",
        "/ops/storage-rebuild",
        EXACT,
        POST_ADMIN_HANDLER,
        "support",
        caller_files=("frontend/admin/app/storage-breakdown.js",),
    ),
    _route(
        "POST",
        "/ops/storage-rebuild/cancel",
        EXACT,
        POST_ADMIN_HANDLER,
        "support",
        caller_files=("frontend/admin/app/storage-breakdown.js",),
    ),
    _route(
        "POST",
        "/ops/storage-rebuild/rollback",
        EXACT,
        POST_ADMIN_HANDLER,
        "support",
        caller_files=("frontend/admin/app/storage-breakdown.js",),
    ),
    _route(
        "POST",
        "/ops/storage-rebuild/backup-delete",
        EXACT,
        POST_ADMIN_HANDLER,
        "support",
        caller_files=("frontend/admin/app/storage-breakdown.js",),
    ),
    _route(
        "POST",
        "/ops/backups/restore",
        EXACT,
        POST_ADMIN_HANDLER,
        "support",
        caller_files=("frontend/admin/app/storage-breakdown.js",),
    ),
    _route(
        "POST",
        "/ops/backups/restore-upload",
        EXACT,
        POST_ADMIN_HANDLER,
        "support",
        caller_files=("frontend/admin/app/storage-breakdown.js",),
    ),
    _route(
        "POST", "/sync/config", EXACT, POST_ADMIN_HANDLER, "public", caller_files=ADMIN_SYNC_CALLERS
    ),
    _route(
        "POST", "/sync/test", EXACT, POST_ADMIN_HANDLER, "public", caller_files=ADMIN_SYNC_CALLERS
    ),
    _route(
        "POST", "/sync/pull", EXACT, POST_ADMIN_HANDLER, "public", caller_files=ADMIN_SYNC_CALLERS
    ),
    _route(
        "POST", "/sync/push", EXACT, POST_ADMIN_HANDLER, "public", caller_files=ADMIN_SYNC_CALLERS
    ),
    _route(
        "POST",
        "/desktop-local-data/sign-in",
        EXACT,
        POST_LOCAL_DATA_HANDLER,
        "public",
        caller_files=LOCAL_DATA_CALLERS,
    ),
    _route(
        "POST",
        "/desktop-local-data/sign-out",
        EXACT,
        POST_LOCAL_DATA_HANDLER,
        "public",
        caller_files=LOCAL_DATA_CALLERS,
    ),
    _route(
        "POST",
        "/desktop-local-data/saved-jobs/save",
        EXACT,
        POST_LOCAL_DATA_HANDLER,
        "public",
        caller_files=LOCAL_DATA_CALLERS,
    ),
    _route(
        "POST",
        "/desktop-local-data/saved-jobs/remove",
        EXACT,
        POST_LOCAL_DATA_HANDLER,
        "public",
        caller_files=LOCAL_DATA_CALLERS,
    ),
    _route(
        "POST",
        "/desktop-local-data/saved-jobs/status",
        EXACT,
        POST_LOCAL_DATA_HANDLER,
        "public",
        caller_files=LOCAL_DATA_CALLERS,
    ),
    _route(
        "POST",
        "/desktop-local-data/saved-jobs/tracking",
        EXACT,
        POST_LOCAL_DATA_HANDLER,
        "public",
        caller_files=LOCAL_DATA_CALLERS,
    ),
    _route(
        "POST",
        "/desktop-local-data/saved-jobs/notes",
        EXACT,
        POST_LOCAL_DATA_HANDLER,
        "public",
        caller_files=LOCAL_DATA_CALLERS,
    ),
    _route(
        "POST",
        "/desktop-local-data/availability-attention/acknowledge",
        EXACT,
        POST_LOCAL_DATA_HANDLER,
        "public",
        caller_files=LOCAL_DATA_CALLERS,
        verification="python -m pytest tests/bridge/test_job_availability_routes.py -q",
    ),
    _route(
        "POST",
        "/desktop-local-data/availability/report",
        EXACT,
        POST_LOCAL_DATA_HANDLER,
        "public",
        caller_files=LOCAL_DATA_CALLERS,
        verification="python -m pytest tests/bridge/test_job_availability_routes.py -q",
    ),
    _route(
        "POST",
        "/desktop-local-data/attachments/add",
        EXACT,
        POST_LOCAL_DATA_HANDLER,
        "public",
        caller_files=LOCAL_DATA_CALLERS,
    ),
    _route(
        "POST",
        "/desktop-local-data/attachments/delete",
        EXACT,
        POST_LOCAL_DATA_HANDLER,
        "public",
        caller_files=LOCAL_DATA_CALLERS,
    ),
    _route(
        "POST",
        "/desktop-local-data/backup/export",
        EXACT,
        POST_LOCAL_DATA_HANDLER,
        "public",
        caller_files=LOCAL_DATA_CALLERS,
    ),
    _route(
        "POST",
        "/desktop-local-data/backup/import",
        EXACT,
        POST_LOCAL_DATA_HANDLER,
        "public",
        caller_files=LOCAL_DATA_CALLERS,
    ),
    _route(
        "POST",
        "/desktop-local-data/backup/import-preview",
        EXACT,
        POST_LOCAL_DATA_HANDLER,
        "public",
        caller_files=LOCAL_DATA_CALLERS,
    ),
    _route(
        "POST",
        "/desktop-local-data/admin/overview",
        EXACT,
        POST_LOCAL_DATA_HANDLER,
        "support",
        caller_files=LOCAL_DATA_CALLERS,
    ),
    _route(
        "POST",
        "/desktop-local-data/admin/wipe",
        EXACT,
        POST_LOCAL_DATA_HANDLER,
        "support",
        caller_files=LOCAL_DATA_CALLERS,
    ),
    _route(
        "POST",
        "/app/desktop-session-lifecycle",
        EXACT,
        POST_LOCAL_DATA_HANDLER,
        "public",
        caller_files=LOCAL_DATA_CALLERS,
    ),
    _route(
        "POST",
        "/desktop-local-data/startup-metric",
        EXACT,
        POST_LOCAL_DATA_HANDLER,
        "support",
        caller_files=STARTUP_METRIC_CALLERS,
    ),
    _route(
        "POST",
        "/desktop-local-data/open-url",
        EXACT,
        POST_LOCAL_DATA_HANDLER,
        "public",
        caller_files=LOCAL_DATA_CALLERS,
    ),
    _route(
        "POST",
        "/app/check-for-update",
        EXACT,
        POST_UPDATE_HANDLER,
        "public",
        caller_files=UPDATE_CALLERS,
    ),
    _route(
        "POST",
        "/app/download-update",
        EXACT,
        POST_UPDATE_HANDLER,
        "public",
        caller_files=UPDATE_CALLERS,
    ),
    _route(
        "POST",
        "/app/install-update",
        EXACT,
        POST_UPDATE_HANDLER,
        "public",
        caller_files=UPDATE_CALLERS,
    ),
    _route(
        "POST",
        "/app/repair-update",
        EXACT,
        POST_UPDATE_HANDLER,
        "public",
        caller_files=UPDATE_CALLERS,
    ),
)


def bridge_routes() -> tuple[BridgeRoute, ...]:
    return BRIDGE_ROUTES


def _repo_root(repo_root: Path | None) -> Path:
    return ROOT if repo_root is None else repo_root


def _is_path_name(node: ast.AST) -> bool:
    return isinstance(node, ast.Name) and node.id == "path"


def _string_literal(node: ast.AST) -> str | None:
    if (
        isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and node.value.startswith("/")
    ):
        return node.value
    return None


def _string_literals(node: ast.AST) -> tuple[str, ...]:
    if not isinstance(node, ast.Set | ast.Tuple | ast.List):
        return ()
    return tuple(value for element in node.elts if (value := _string_literal(element)) is not None)


def _route_sort_key(route: DiscoveredRoute) -> tuple[str, int, str, str]:
    return (route.handler_file, route.line, route.match_kind, route.pattern)


def _discover_routes_in_tree(
    tree: ast.AST, *, method: str, handler_file: str
) -> tuple[DiscoveredRoute, ...]:
    routes: list[DiscoveredRoute] = []

    for node in ast.walk(tree):
        if isinstance(node, ast.Compare):
            expressions = [node.left, *node.comparators]
            for index, op in enumerate(node.ops):
                left = expressions[index]
                right = expressions[index + 1]
                if isinstance(op, ast.Eq):
                    for candidate in (right, left):
                        if candidate is right and not _is_path_name(left):
                            continue
                        if candidate is left and not _is_path_name(right):
                            continue
                        pattern = _string_literal(candidate)
                        if pattern is not None:
                            routes.append(
                                DiscoveredRoute(method, pattern, EXACT, handler_file, node.lineno)
                            )
                if isinstance(op, ast.In) and _is_path_name(left):
                    for pattern in _string_literals(right):
                        routes.append(
                            DiscoveredRoute(method, pattern, EXACT, handler_file, node.lineno)
                        )

        if isinstance(node, ast.Call):
            func = node.func
            if (
                isinstance(func, ast.Attribute)
                and func.attr == "startswith"
                and _is_path_name(func.value)
                and node.args
            ):
                pattern = _string_literal(node.args[0])
                if pattern is not None:
                    routes.append(
                        DiscoveredRoute(method, pattern, PREFIX, handler_file, node.lineno)
                    )

    return tuple(sorted(routes, key=_route_sort_key))


def discover_bridge_routes(repo_root: Path | None = None) -> tuple[DiscoveredRoute, ...]:
    root = _repo_root(repo_root)
    discovered: list[DiscoveredRoute] = []
    for handler_file, method in ROUTE_HANDLER_METHODS.items():
        source_path = root / handler_file
        tree = ast.parse(source_path.read_text(encoding="utf-8"), filename=str(source_path))
        discovered.extend(_discover_routes_in_tree(tree, method=method, handler_file=handler_file))
    return tuple(sorted(discovered, key=_route_sort_key))


def _duplicates(keys: list[tuple[str, str, str, str]]) -> list[tuple[str, str, str, str]]:
    counts = Counter(keys)
    return sorted(key for key, count in counts.items() if count > 1)


def _format_key(key: tuple[str, str, str, str]) -> str:
    method, match_kind, pattern, handler_file = key
    return f"{method} {match_kind} {pattern} in {handler_file}"


def _rel_path_valid(rel_path: str) -> bool:
    path = Path(rel_path)
    return bool(rel_path) and not path.is_absolute() and ".." not in path.parts


def _doc_mentions_route(route: BridgeRoute, doc_text: str) -> bool:
    route_pattern = re.escape(route.doc_token())
    row_pattern = rf"\|\s*{route.method}\s*\|\s*`{route_pattern}(?=[`?<])"
    return re.search(row_pattern, doc_text) is not None


def _validate_inventory_entries(repo_root: Path) -> list[str]:
    failures: list[str] = []
    inventory_keys = [route.key() for route in BRIDGE_ROUTES]
    for key in _duplicates(inventory_keys):
        failures.append(f"duplicate bridge route inventory entry: {_format_key(key)}")

    doc_cache: dict[str, str] = {}
    for route in BRIDGE_ROUTES:
        label = _format_key(route.key())
        if route.method not in {"GET", "POST"}:
            failures.append(f"{label} has unsupported method `{route.method}`.")
        if route.match_kind not in MATCH_KINDS:
            failures.append(f"{label} has unsupported match kind `{route.match_kind}`.")
        if route.surface not in SURFACES:
            failures.append(f"{label} has unsupported surface `{route.surface}`.")
        if not route.pattern.startswith("/"):
            failures.append(f"{label} pattern must start with `/`.")
        if not _rel_path_valid(route.handler_file):
            failures.append(f"{label} handler file must be repo-relative.")
        elif not (repo_root / route.handler_file).is_file():
            failures.append(f"{label} handler file is missing.")

        for caller_file in route.caller_files:
            if not _rel_path_valid(caller_file):
                failures.append(f"{label} caller file must be repo-relative: {caller_file}")
            elif not (repo_root / caller_file).is_file():
                failures.append(f"{label} caller file is missing: {caller_file}")

        if route.surface == "internal":
            if not route.rationale.strip():
                failures.append(f"{label} internal route must include a rationale.")
            continue

        if not route.contract_doc.strip():
            failures.append(f"{label} public/support route must list a contract doc.")
            continue
        if not _rel_path_valid(route.contract_doc):
            failures.append(f"{label} contract doc must be repo-relative.")
            continue
        contract_path = repo_root / route.contract_doc
        if not contract_path.is_file():
            failures.append(f"{label} contract doc is missing: {route.contract_doc}")
            continue
        doc_text = doc_cache.setdefault(
            route.contract_doc, contract_path.read_text(encoding="utf-8")
        )
        if not _doc_mentions_route(route, doc_text):
            failures.append(f"{label} is missing from {route.contract_doc}.")

    return failures


def check_bridge_route_inventory(repo_root: Path | None = None) -> list[str]:
    root = _repo_root(repo_root)
    failures = _validate_inventory_entries(root)
    inventory_by_key = {route.key(): route for route in BRIDGE_ROUTES}
    discovered = discover_bridge_routes(root)
    discovered_by_key = {route.key(): route for route in discovered}

    for route in discovered:
        if route.key() not in inventory_by_key:
            failures.append(
                f"{_format_key(route.key())}:{route.line} is missing from bridge route inventory."
            )

    for key in sorted(inventory_by_key):
        if key not in discovered_by_key:
            failures.append(
                f"{_format_key(key)} is listed in bridge route inventory but was not found."
            )

    return sorted(failures)
