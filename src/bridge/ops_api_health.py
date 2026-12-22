"""Ops API health — dashboard health, KPIs, and readiness payloads plus OpsHealthDeps.

AI boundary owns: dashboard health, KPIs, and readiness payloads plus OpsHealthDeps.
AI boundary implement in: this leaf for the OpsApi mixin group; the coordinator
composes `OpsApi` from the mixin leaves and keeps the public construction surface.
AI boundary verify: `npm run lint:repo-guardrails` plus focused ops API tests.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from src.bridge import active_task_snapshot as _active_snapshot
from src.bridge import ops_health as _ops_health
from src.bridge import runtime_backup as _runtime_backup
from src.bridge import storage_health as _storage_health
from src.bridge.discovery_audit_artifacts import (
    load_page_fetch_lifecycle_receipt as load_page_fetch_lifecycle_receipt,
)
from src.bridge.discovery_audit_artifacts import (
    load_probe_lifecycle_receipt as load_probe_lifecycle_receipt,
)
from src.bridge.fetch_report_summary import (
    compact_browser_fallback_demand,
    compact_browser_fallback_health,
    compact_source_health_summary,
    load_active_fetch_completed_summary,
    load_fetch_report_summary_artifact,
    load_fetch_task_identity_artifact,
    task_artifact_is_active,
    task_artifact_owns_summary,
)
from src.bridge.ops_api_core import OpsApiState, _latest_time_text, _row_active, _task_type
from src.bridge.performance_profile import time_operation
from src.build_info import read_build_info
from src.shared.json_shapes import as_json_object
from src.shared.utils import coerce_non_negative_int as _safe_int

# Active runs recompute the KPI payload on every call so stage transitions
# surface at once, but its expensive inputs only move when a fetch finishes or
# the registry is written: history projection measured p95 1555ms and registry
# summary p95 745ms on a Pi with a run active. The payload already declares
# itself stale during a run (fetchKpisStaleDuringActiveRun), so this TTL bounds
# that declared staleness; the active-run probe, alerts, and generatedAt stay
# per-call.
_OPS_FETCH_KPIS_ACTIVE_STABLE_TTL_S = 15.0
# The dashboard summary sits behind the gateway's 0.75s control cutoff. Storage
# health can take seconds on a busy Pi; wait only a slice of that budget, then
# answer from the last good/fallback reading while the worker finishes and caches.
_OPS_DASHBOARD_STORAGE_WAIT_S = 0.25
# One on-demand probe at a time: each probe launches its own Chromium, so a
# second concurrent request must not add a second browser to the measurement.
_BROWSER_PROBE_LOCK = threading.Lock()


@dataclass(frozen=True)
class OpsHealthDeps:
    get_history: Callable[[], list[dict[str, Any]]]
    get_fetch_report: Callable[[], dict[str, Any]]
    get_state: Callable[[], dict[str, Any]]
    get_registry_summary_payload: Callable[[], dict[str, Any]] | None
    get_tombstones: Callable[[], dict[str, Any]]
    get_sync_status_payload: Callable[[], dict[str, Any]]
    now_iso: Callable[[], str]
    desktop_mode: bool
    desktop_last_activity_at: str
    owner_state: dict[str, Any]
    load_alert_state_fn: Callable[[], dict[str, Any]]
    save_alert_state_fn: Callable[[dict[str, Any]], None]
    parse_schedule_metadata_fn: Callable[[], dict[str, Any]]
    parse_iso: Callable[[Any], Any]
    now_utc: Callable[[], Any]
    alert_state_lock: Any = None
    get_jobs_pipeline_schedule_ops_entry: Callable[[], dict[str, Any]] = field(
        default_factory=lambda: lambda: {}
    )
    get_source_policy_soak_report: Callable[[], dict[str, Any]] = field(
        default_factory=lambda: lambda: {}
    )
    get_probe_lifecycle_payload: Callable[[], dict[str, Any]] = field(
        default_factory=lambda: lambda: {}
    )
    get_page_fetch_lifecycle_payload: Callable[[], dict[str, Any]] = field(
        default_factory=lambda: lambda: {}
    )
    get_updater_status_payload: Callable[[], dict[str, Any]] = field(
        default_factory=lambda: lambda: {}
    )
    get_data_quality_latest: Callable[[], dict[str, Any]] = field(
        default_factory=lambda: lambda: {}
    )
    get_source_quality_payload: Callable[[], dict[str, Any]] = field(
        default_factory=lambda: lambda: {}
    )
    get_runtime_backup_age: Callable[[], dict[str, Any]] = field(default_factory=lambda: lambda: {})
    app_version: str = ""
    startup_ready: bool = False


@dataclass(frozen=True)
class _SummarySidecarInputs:
    """Fetch-report sidecar facts both summary polls project."""

    source_outcome: dict[str, Any]
    browser_health: dict[str, Any]
    browser_demand: dict[str, Any]
    queue_pages: int
    environment_blocked: bool
    environment_blocked_sources: int


class OpsApiHealthMixin(OpsApiState):
    # (expiresAt, (history, metrics, registry summary)); filled only while a run
    # is active, where the route recomputes on every call.
    _ops_fetch_kpis_stable_cache: (
        tuple[float, tuple[list[dict[str, Any]], dict[str, Any], dict[str, Any]]] | None
    ) = None

    def get_latest_data_quality_result(self) -> dict[str, Any]:
        from src.jobs.data_quality_check import DATA_QUALITY_LATEST_FILENAME

        path = self._paths.jobs_fetch_report.with_name(DATA_QUALITY_LATEST_FILENAME)
        try:
            payload = self._deps.load_json_object(path, {})
        except (OSError, TypeError, ValueError):
            return {}
        return payload if isinstance(payload, dict) else {}

    def get_latest_source_quality_payload(self) -> dict[str, Any]:
        from src.bridge.source_quality import load_source_quality_payload

        try:
            return load_source_quality_payload(self._paths.jobs_fetch_report.parent)
        except (OSError, TypeError, ValueError):
            return {}

    def get_latest_source_quality_summary(self) -> dict[str, Any]:
        from src.bridge.source_quality import build_source_quality_summary

        return build_source_quality_summary(self.get_latest_source_quality_payload())

    def _runtime_backup_age_status(self) -> dict[str, Any]:
        return _runtime_backup.runtime_backup_age_status(
            self._paths.jobs_fetch_report.parent, now=self._deps.now_utc()
        )

    def build_ops_health_deps(self) -> OpsHealthDeps:
        return OpsHealthDeps(
            get_history=lambda: self.get_projected_run_history().rows,
            get_fetch_report=self._load_fetch_report_with_dedup_review_state,
            get_source_policy_soak_report=lambda: self._deps.load_json_object(
                self._paths.jobs_fetch_report.parent.parent
                / "_out"
                / "source-policy-soak-report.json",
                {},
            ),
            get_state=self._deps.load_state,
            get_registry_summary_payload=self._deps.get_registry_summary_payload,
            # The receipt is published beside the discovery report (both live in the active data
            # dir), so the read is a small file's own stat-and-parse rather than the tens-of-MB
            # audit artifact it summarizes.
            get_probe_lifecycle_payload=lambda: load_probe_lifecycle_receipt(
                self._paths.discovery_report.parent
            ),
            get_page_fetch_lifecycle_payload=lambda: load_page_fetch_lifecycle_receipt(
                self._paths.discovery_report.parent
            ),
            get_tombstones=self._deps.load_tombstones,
            get_sync_status_payload=self._deps.get_sync_status_payload,
            now_iso=self._deps.now_iso,
            desktop_mode=bool(self._deps.desktop_mode),
            desktop_last_activity_at=str(self._deps.get_desktop_last_activity_at() or ""),
            owner_state=dict(self._deps.get_owner_state() or {}),
            load_alert_state_fn=self.load_alert_state,
            save_alert_state_fn=self.save_alert_state,
            parse_schedule_metadata_fn=self.parse_schedule_metadata,
            parse_iso=self._deps.parse_iso,
            now_utc=self._deps.now_utc,
            alert_state_lock=self._deps.ops_state_lock,
            get_jobs_pipeline_schedule_ops_entry=self._pipeline_schedule_ops_entry_cached,
            get_updater_status_payload=self._deps.get_updater_status_payload,
            get_data_quality_latest=self.get_latest_data_quality_result,
            get_source_quality_payload=self.get_latest_source_quality_payload,
            get_runtime_backup_age=self._runtime_backup_age_status,
            app_version=str(self._deps.app_version or ""),
            startup_ready=True
            if not bool(self._deps.desktop_mode)
            else bool(self._deps.get_owner_state().get("startedAt")),
        )

    def compute_ops_dashboard_health(self) -> dict[str, Any]:
        with time_operation("ops.dashboard_health.total"):
            return _ops_health.compute_ops_health(self.build_ops_health_deps())

    def _active_pipeline_status_payload(self) -> dict[str, Any]:
        try:
            payload = self._deps.get_jobs_pipeline_status_payload()
        except (OSError, TypeError, ValueError):
            return {}
        return as_json_object(payload)

    def _active_pipeline_or_fetch_summary(self) -> dict[str, Any]:
        payload = self._active_pipeline_status_payload()
        if not bool(payload.get("active")):
            # ponytail: standalone fetch/bootstrap runs never appear in pipeline
            # status; the fresh hot snapshot covers them with one small read.
            snapshot = self._fresh_active_task_snapshot()
            if snapshot is None or not _active_snapshot.snapshot_has_active_task(snapshot):
                return {}
            return {
                "active": True,
                "source": str(snapshot.get("source") or "hot-active-snapshot"),
                "runId": "",
                "stage": "",
                "activeChildTaskType": "",
                "activeChildRunId": "",
            }
        return {
            "active": True,
            "runId": str(payload.get("runId") or "").strip(),
            "stage": str(payload.get("stage") or "").strip(),
            "activeChildTaskType": str(payload.get("activeChildTaskType") or "").strip(),
            "activeChildRunId": str(payload.get("activeChildRunId") or "").strip(),
        }

    def _active_run_deferred_dashboard_summary(
        self, active_summary: dict[str, Any]
    ) -> dict[str, Any]:
        owner_state = dict(self._deps.get_owner_state() or {})
        startup_ready = (
            True if not bool(self._deps.desktop_mode) else bool(owner_state.get("startedAt"))
        )
        source_quality = self.get_latest_source_quality_summary()
        return {
            "service": "baluffo-bridge",
            "desktopMode": bool(self._deps.desktop_mode),
            "appVersion": str(self._deps.app_version or ""),
            "build": read_build_info(),
            "startupReady": startup_ready,
            "generatedAt": self._deps.now_iso(),
            "desktopLastActivityAt": str(self._deps.get_desktop_last_activity_at() or ""),
            "owner": {
                "mode": str(owner_state.get("ownerMode") or ""),
                "token": str(owner_state.get("ownerToken") or ""),
                "sessionId": str(owner_state.get("sessionId") or ""),
                "startedBy": str(owner_state.get("startedBy") or ""),
                "startedAt": str(owner_state.get("startedAt") or ""),
                "lastActivityAt": str(owner_state.get("lastActivityAt") or ""),
                "idleTimeoutSeconds": float(owner_state.get("idleTimeoutSeconds") or 0.0),
            },
            "status": "healthy",
            "summaryView": True,
            "detailLevel": "summary",
            "deferredDuringActiveRun": True,
            "activePipelineOrFetchRunning": True,
            "activePipeline": active_summary,
            "fetchKpisDelayedDuringActiveRun": True,
            "alertsEvaluated": False,
            "alertBasis": "active-run-deferred",
            "kpis": {"sourceQuality": source_quality},
            "schedule": {},
            "alerts": [],
            "suppressedAlertsCount": 0,
            "historyCount": 0,
            "dataQuality": self.get_latest_data_quality_result(),
            "sourceQuality": source_quality,
        }

    def _summary_sidecar_inputs(self) -> _SummarySidecarInputs:
        """Read the bounded fetch-report sidecar once for both summary polls.

        The dashboard summary used to evaluate history only, so it could not see
        the storage or browser alerts the fetch-KPI payload appends. Both routes
        now derive those alerts from this one read.
        """
        source_artifact = load_fetch_report_summary_artifact(self._paths.jobs_fetch_report)
        task_artifact = load_fetch_task_identity_artifact(self._paths.jobs_fetch_report)
        if task_artifact_owns_summary(task_artifact, source_artifact):
            if task_artifact_is_active(task_artifact):
                # Keep the last completed source-outcome and demand facts on the
                # poll while the new task runs; the active summary is source-free.
                # Browser health, blocked flags, and queue stay live-run only.
                completed_artifact = load_active_fetch_completed_summary(
                    self._paths.jobs_fetch_report, source_artifact
                )
                completed_runtime = as_json_object(completed_artifact.get("runtime"))
                return _SummarySidecarInputs(
                    source_outcome=compact_source_health_summary(
                        completed_artifact.get("sourceHealth")
                    ),
                    browser_health={},
                    browser_demand=compact_browser_fallback_demand(
                        completed_runtime.get("browserFallbackDemand")
                    ),
                    queue_pages=0,
                    environment_blocked=False,
                    environment_blocked_sources=0,
                )
            # A terminal sidecar from the previous run must not drive the live
            # KPI/source-health cards while a newer task artifact owns the view.
            source_artifact = {}
        source_outcome = compact_source_health_summary(source_artifact.get("sourceHealth"))
        source_runtime = as_json_object(source_artifact.get("runtime"))
        raw_browser_health = source_runtime.get("browserFallbackHealth")
        browser_health = compact_browser_fallback_health(raw_browser_health)
        if raw_browser_health is False:
            browser_health["ok"] = False
        environment_blocked_sources = max(
            _safe_int(source_outcome.get("browserFallbackEnvironmentBlockedSources"), 0),
            _safe_int(source_runtime.get("browserFallbackEnvironmentBlockedSources"), 0),
        )
        environment_blocked = (
            bool(source_runtime.get("browserFallbackEnvironmentBlocked"))
            or environment_blocked_sources > 0
        )
        return _SummarySidecarInputs(
            source_outcome=source_outcome,
            browser_health=browser_health,
            browser_demand=compact_browser_fallback_demand(
                source_runtime.get("browserFallbackDemand")
            ),
            queue_pages=max(0, _safe_int(source_runtime.get("browserFallbackQueueCount"), 0)),
            environment_blocked=environment_blocked,
            environment_blocked_sources=environment_blocked_sources,
        )

    def _summary_alerts(
        self,
        *,
        history: list[dict[str, Any]],
        pending_count: int,
        sidecar: _SummarySidecarInputs,
        op_prefix: str,
        storage_timeout_s: float | None = None,
    ) -> tuple[list[dict[str, Any]], int]:
        """Evaluate history alerts and append the shared storage/browser alerts.

        Both summary routes use this one path, so the Ops chip and Overview badge
        cannot disagree about storage or browser fallback. A stalled or
        unavailable storage read adds no alert rather than inventing a verdict.
        ``storage_timeout_s`` lets the dashboard wait less than the storage
        route's own bound; leaving it None keeps that bound.
        """
        alert_result = _ops_health.evaluate_alerts_summary(
            history=history,
            pending_count=pending_count,
            load_alert_state_fn=self.load_alert_state,
            save_alert_state_fn=self.save_alert_state,
            parse_iso=self._deps.parse_iso,
            now_iso=self._deps.now_iso,
            now_utc=self._deps.now_utc,
            state_lock=self._deps.ops_state_lock,
        )
        alerts = list(alert_result.get("alerts") or [])
        with time_operation(f"{op_prefix}.storage"):
            try:
                data_dir = self._paths.jobs_fetch_report.parent
                if storage_timeout_s is None:
                    storage_payload = _storage_health.get_storage_health_payload(data_dir)
                else:
                    storage_payload = _storage_health.get_storage_health_payload(
                        data_dir, timeout_s=storage_timeout_s
                    )
            except (OSError, TypeError, ValueError):
                storage_payload = {}
        storage_alert = _ops_health.storage_health_alert(storage_payload)
        if storage_alert:
            alerts.append(storage_alert)
        browser_alert = _ops_health.browser_fallback_health_alert(
            sidecar.browser_health,
            environment_blocked=sidecar.environment_blocked,
            environment_blocked_sources=sidecar.environment_blocked_sources,
            now_iso=self._deps.now_iso(),
        )
        if browser_alert:
            alerts.append(browser_alert)
        return alerts, int(alert_result.get("suppressedCount") or 0)

    def compute_ops_dashboard_health_summary(self) -> dict[str, Any]:
        with time_operation("ops.dashboard_health.summary.total"):
            active_summary = self._active_pipeline_or_fetch_summary()
            if active_summary:
                return self._active_run_deferred_dashboard_summary(active_summary)
            with time_operation("ops.dashboard_health.summary.history"):
                history = list(self.get_projected_run_history().rows or [])
            with time_operation("ops.dashboard_health.summary.registry"):
                try:
                    registry_summary = as_json_object(self._deps.get_registry_summary_payload())
                except (OSError, TypeError, ValueError):
                    registry_summary = {}
            if not _ops_health._has_registry_summary_counts(registry_summary):
                registry_summary = {}
            with time_operation("ops.dashboard_health.summary.sync"):
                try:
                    sync_status = {
                        "config": as_json_object(self._deps.sync_config_status()),
                        "runtime": as_json_object(self._deps.load_sync_runtime_state()),
                    }
                except (OSError, TypeError, ValueError):
                    sync_status = {}
            with time_operation("ops.dashboard_health.summary.schedule"):
                schedule = _ops_health.populate_schedule_next_run(
                    self.parse_schedule_metadata(),
                    [],
                    self._deps.parse_iso,
                )
                try:
                    pipeline_schedule = self._pipeline_schedule_ops_entry_cached()
                except (RuntimeError, OSError, TypeError, ValueError):
                    pipeline_schedule = {}
                if isinstance(pipeline_schedule, dict):
                    schedule["pipeline"] = dict(pipeline_schedule)
            owner_state = dict(self._deps.get_owner_state() or {})
            startup_ready = (
                True if not bool(self._deps.desktop_mode) else bool(owner_state.get("startedAt"))
            )
            registry_sync = _ops_health.derive_registry_sync_summary(
                state={},
                summary=registry_summary,
                tombstones={},
                sync_status=sync_status,
                history=history,
            )
            # The receipt is a few hundred bytes beside the report, so the summary -- the poll the
            # Admin page runs at its steady cadence -- carries it too, read from the same place
            # `build_ops_health_deps` reads it for the full payload. Omitting it here made this view
            # read as "no probe-wave receipt published" until a full payload happened to be fetched,
            # which is a different statement from a wave that left nothing behind.
            with time_operation("ops.dashboard_health.summary.probe_lifecycle"):
                try:
                    probe_lifecycle = as_json_object(
                        load_probe_lifecycle_receipt(self._paths.discovery_report.parent)
                    )
                except (OSError, TypeError, ValueError):
                    probe_lifecycle = {}
            # Same reasoning as the probe receipt above: the page-fetch envelope is read from the
            # published sidecar (a bounded stat-and-parse, never the artifact), so the summary view
            # does not need the full payload to report it.
            with time_operation("ops.dashboard_health.summary.page_fetch_lifecycle"):
                try:
                    page_fetch_lifecycle = as_json_object(
                        load_page_fetch_lifecycle_receipt(self._paths.discovery_report.parent)
                    )
                except (OSError, TypeError, ValueError):
                    page_fetch_lifecycle = {}
            pending_count = int(registry_summary.get("pendingCount") or 0)
            sync_ready = bool(as_json_object(sync_status.get("config")).get("ready", True))
            sidecar = self._summary_sidecar_inputs()
            alerts, suppressed_alerts_count = self._summary_alerts(
                history=history,
                pending_count=pending_count,
                sidecar=sidecar,
                op_prefix="ops.dashboard_health.summary",
                storage_timeout_s=_OPS_DASHBOARD_STORAGE_WAIT_S,
            )
            severity = _ops_health.derive_ops_severity(alerts)
            if not sync_ready and severity == "healthy":
                severity = "warning"
            with time_operation("ops.dashboard_health.summary.data_quality"):
                data_quality = self.get_latest_data_quality_result()
            source_quality = self.get_latest_source_quality_summary()
            return {
                "service": "baluffo-bridge",
                "desktopMode": bool(self._deps.desktop_mode),
                "appVersion": str(self._deps.app_version or ""),
                "build": read_build_info(),
                "startupReady": startup_ready,
                "generatedAt": self._deps.now_iso(),
                "desktopLastActivityAt": str(self._deps.get_desktop_last_activity_at() or ""),
                "owner": {
                    "mode": str(owner_state.get("ownerMode") or ""),
                    "token": str(owner_state.get("ownerToken") or ""),
                    "sessionId": str(owner_state.get("sessionId") or ""),
                    "startedBy": str(owner_state.get("startedBy") or ""),
                    "startedAt": str(owner_state.get("startedAt") or ""),
                    "lastActivityAt": str(owner_state.get("lastActivityAt") or ""),
                    "idleTimeoutSeconds": float(owner_state.get("idleTimeoutSeconds") or 0.0),
                },
                "status": severity,
                "summaryView": True,
                "detailLevel": "summary",
                "alertsEvaluated": True,
                "alertBasis": "history+storage+browser",
                "kpis": {
                    "pendingApprovalsCount": pending_count,
                    "sourcePolicyRecommendationExport": {},
                    "registrySync": registry_sync,
                    "sourceQuality": source_quality,
                    "probeLifecycle": probe_lifecycle,
                    "pageFetchLifecycle": page_fetch_lifecycle,
                },
                "schedule": schedule,
                "alerts": alerts,
                "suppressedAlertsCount": suppressed_alerts_count,
                "historyCount": len(history),
                "dataQuality": data_quality,
                "sourceQuality": source_quality,
                "updater": {
                    "currentVersion": str(self._deps.app_version or ""),
                    "latestVersion": "",
                    "availability": "unknown",
                    "downloadState": "idle",
                    "installState": "idle",
                    "lastCheckedAt": "",
                    "lastError": "",
                },
            }

    def _fetch_kpis_stable_parts(
        self, *, active: bool
    ) -> tuple[list[dict[str, Any]], dict[str, Any], dict[str, Any]]:
        """History rows, fetch metrics, and registry summary for the KPI payload.

        Idle calls compute them fresh; the route's own 15s cache already covers
        that case. While a run is active the route recomputes per call, so the
        parts are reused for one declared-staleness window instead of paying
        ~1.2s of history projection and registry scanning per navigation.
        """
        if not active:
            return self._compute_fetch_kpis_stable_parts()
        now = time.monotonic()
        cached = self._ops_fetch_kpis_stable_cache
        if cached is not None and cached[0] > now:
            return cached[1]
        parts = self._compute_fetch_kpis_stable_parts()
        self._ops_fetch_kpis_stable_cache = (now + _OPS_FETCH_KPIS_ACTIVE_STABLE_TTL_S, parts)
        return parts

    def _compute_fetch_kpis_stable_parts(
        self,
    ) -> tuple[list[dict[str, Any]], dict[str, Any], dict[str, Any]]:
        with time_operation("ops.fetch_kpis.summary.history"):
            history = list(self.get_projected_run_history().rows or [])
            metrics = _ops_health.collect_fetch_history_metrics(
                history,
                self._deps.parse_iso,
                self._deps.now_utc,
            )
        with time_operation("ops.fetch_kpis.summary.registry"):
            try:
                registry_summary = as_json_object(self._deps.get_registry_summary_payload())
            except (OSError, TypeError, ValueError):
                registry_summary = {}
        return history, metrics, registry_summary

    def compute_ops_fetch_kpis_summary(self) -> dict[str, Any]:
        with time_operation("ops.fetch_kpis.summary.total"):
            active_summary = self._active_pipeline_or_fetch_summary()
            history, metrics, registry_summary = self._fetch_kpis_stable_parts(
                active=bool(active_summary)
            )
            last_success = as_json_object(metrics.get("lastSuccessFetch"))
            latest_fetch = as_json_object(metrics.get("latestFetch"))
            latest_summary = as_json_object(latest_fetch.get("summary"))
            source_count = int(latest_summary.get("sourceCount") or 0)
            failed_sources = int(latest_summary.get("failedSources") or 0)
            kpis: dict[str, Any] = {
                "sevenDayFetchSuccessRate": round(float(metrics["successRate7d"]), 4),
                "fetchRunCount7d": int(metrics["fetchRunCount7d"]),
                "avgFetchDurationMs7d": int(metrics["avgDurationMs7d"]),
                "medianFetchDurationMs7d": int(metrics["medianDurationMs7d"]),
                "p90FetchDurationMs7d": int(metrics["p90DurationMs7d"]),
                "fetchDurationSampleCount7d": int(metrics["durationSampleCount7d"]),
            }
            if last_success:
                finished_at = str(last_success.get("finishedAt") or "")
                kpis["lastSuccessfulFetchAt"] = finished_at
                kpis["lastSuccessfulFetchAge"] = _ops_health.format_age(
                    finished_at,
                    self._deps.parse_iso,
                    self._deps.now_utc,
                )
            if source_count > 0:
                kpis["failedSourceRatioLatest"] = round(failed_sources / source_count, 4)
            # Read the bounded sidecar, never the full report: this runs on the
            # cached fetch-kpis poll. Omit the key when the sidecar is absent so a
            # bootstrap/first-run payload keeps its previous shape.
            sidecar = self._summary_sidecar_inputs()
            if sidecar.source_outcome:
                kpis["sourceOutcomeSummary"] = sidecar.source_outcome
            if sidecar.browser_health:
                kpis["browserFallbackHealth"] = sidecar.browser_health
            if sidecar.browser_demand:
                kpis["browserFallbackDemand"] = sidecar.browser_demand
            if sidecar.queue_pages:
                kpis["browserFallbackQueuePages"] = sidecar.queue_pages
            if sidecar.environment_blocked:
                kpis["browserFallbackEnvironmentBlocked"] = True
            if sidecar.environment_blocked or sidecar.environment_blocked_sources:
                kpis["browserFallbackEnvironmentBlockedSources"] = (
                    sidecar.environment_blocked_sources
                )
            pending_count = int(registry_summary.get("pendingCount") or 0)
            if "pendingCount" in registry_summary:
                kpis["pendingSourcesCount"] = pending_count
                kpis["pendingApprovalsCount"] = pending_count
            alerts, suppressed_alerts_count = self._summary_alerts(
                history=history,
                pending_count=pending_count,
                sidecar=sidecar,
                op_prefix="ops.fetch_kpis.summary",
            )
            return {
                "ok": True,
                "summaryView": True,
                "detailLevel": "summary",
                "generatedAt": self._deps.now_iso(),
                "status": _ops_health.derive_ops_severity(alerts),
                "alerts": alerts,
                "suppressedAlertsCount": suppressed_alerts_count,
                "alertsEvaluated": True,
                "alertBasis": (
                    "history-active-run+storage+browser"
                    if active_summary
                    else "history+storage+browser"
                ),
                **(
                    {
                        "activePipelineOrFetchRunning": True,
                        "activePipeline": active_summary,
                        "fetchKpisStaleDuringActiveRun": True,
                    }
                    if active_summary
                    else {}
                ),
                "kpis": kpis,
            }

    def probe_browser_fallback_health(self, *, timeout_s: int = 10) -> dict[str, Any]:
        """Run one bounded browser health probe for the admin diagnostic route.

        The probe gets a transient pool, so it never borrows or disturbs a fetch
        run's browser. The lock admits one probe at a time; a concurrent request
        returns ``busy`` instead of launching a second Chromium. The result is
        compacted with the same helper the fetch KPI uses, keeping stage, error,
        duration, and forensics bounded.
        """
        from src.jobs.browser_fallback_pool import BrowserFallbackPool

        if not _BROWSER_PROBE_LOCK.acquire(blocking=False):
            return {"ok": False, "busy": True, "error": "browser probe already running"}
        pool: Any = None
        result: dict[str, Any] = {}
        try:
            pool = BrowserFallbackPool()
            result = pool.health_probe(timeout_s=timeout_s)
        except Exception as exc:  # the route reports probe failures instead of raising
            return {
                "ok": False,
                "error": f"browser probe failed: {exc}",
                "errorType": type(exc).__name__,
            }
        finally:
            try:
                if pool is not None:
                    pool.close()
            except Exception:
                pass
            _BROWSER_PROBE_LOCK.release()
        return {
            "ok": True,
            "probedAt": self._deps.now_iso(),
            "browserFallbackHealth": compact_browser_fallback_health(result),
        }

    def compute_ops_health_ready(self) -> dict[str, Any]:
        with time_operation("ops.health.ready.total"):
            owner_state = dict(self._deps.get_owner_state() or {})
            startup_ready = (
                True if not bool(self._deps.desktop_mode) else bool(owner_state.get("startedAt"))
            )
            return {
                "service": "baluffo-bridge",
                "status": "healthy",
                "ok": True,
                "summaryView": True,
                "detailLevel": "ready",
                "timestamp": self._deps.now_iso(),
                "desktopMode": bool(self._deps.desktop_mode),
                "desktopLastActivityAt": str(self._deps.get_desktop_last_activity_at() or ""),
                "startupReady": startup_ready,
                "appVersion": str(self._deps.app_version or ""),
                "build": read_build_info(),
                "owner": {
                    "mode": str(owner_state.get("ownerMode") or ""),
                    "token": str(owner_state.get("ownerToken") or ""),
                    "sessionId": str(owner_state.get("sessionId") or ""),
                    "startedBy": str(owner_state.get("startedBy") or ""),
                    "startedAt": str(owner_state.get("startedAt") or ""),
                    "lastActivityAt": str(owner_state.get("lastActivityAt") or ""),
                    "idleTimeoutSeconds": float(owner_state.get("idleTimeoutSeconds") or 0.0),
                },
                "lifecycle": {
                    "currentCount": 0,
                    "recentCount": 0,
                    "latestHeartbeatAt": "",
                },
                "schedule": {},
                "backup": self._runtime_backup_age_status(),
            }

    def compute_ops_health(self) -> dict[str, Any]:
        with time_operation("ops.health.pipeline_status"):
            pipeline_status = self._deps.get_jobs_pipeline_status_payload()
        pipeline_active = bool(
            pipeline_status.get("active") if isinstance(pipeline_status, dict) else False
        )
        with time_operation("ops.health.current_runs"):
            current_rows = self._current_lifecycle_rows()
        active_run_present = pipeline_active or any(
            _row_active(row) and _task_type(row) in {"pipeline", "fetch", "discovery"}
            for row in current_rows
        )
        if active_run_present:
            recent_rows = []
        else:
            with time_operation("ops.health.recent_runs"):
                recent_rows = self._recent_lifecycle_rows()
        with time_operation("ops.health.owner_state"):
            owner_state = dict(self._deps.get_owner_state() or {})
        startup_ready = (
            True if not bool(self._deps.desktop_mode) else bool(owner_state.get("startedAt"))
        )
        heartbeats = [
            str(row.get("heartbeatAt") or "").strip()
            for row in current_rows
            if str(row.get("heartbeatAt") or "").strip()
        ]
        if isinstance(pipeline_status, dict) and pipeline_active:
            heartbeat_at = str(
                pipeline_status.get("heartbeatAt")
                or as_json_object(pipeline_status.get("runtime")).get("heartbeatAt")
                or ""
            ).strip()
            if heartbeat_at:
                heartbeats.append(heartbeat_at)
        with time_operation("ops.health.schedule"):
            schedule = _ops_health.populate_schedule_next_run(
                self.parse_schedule_metadata(),
                recent_rows,
                self._deps.parse_iso,
            )
        with time_operation("ops.health.pipeline_schedule"):
            try:
                # The recent rows above already cover the ledger; hand them over so
                # the schedule entry does not project the same ledger again.
                pipeline_schedule = self._pipeline_schedule_ops_entry_cached(
                    recent_rows=None if active_run_present else recent_rows
                )
            except (RuntimeError, OSError, TypeError, ValueError):
                pipeline_schedule = {}
        if isinstance(pipeline_schedule, dict):
            schedule["pipeline"] = dict(pipeline_schedule)
        data_quality = self.get_latest_data_quality_result()
        source_quality = self.get_latest_source_quality_summary()
        return {
            "service": "baluffo-bridge",
            "status": "healthy",
            "ok": True,
            "timestamp": self._deps.now_iso(),
            "desktopMode": bool(self._deps.desktop_mode),
            "desktopLastActivityAt": str(self._deps.get_desktop_last_activity_at() or ""),
            "startupReady": startup_ready,
            "appVersion": str(self._deps.app_version or ""),
            "build": read_build_info(),
            "owner": {
                "mode": str(owner_state.get("ownerMode") or ""),
                "token": str(owner_state.get("ownerToken") or ""),
                "sessionId": str(owner_state.get("sessionId") or ""),
                "startedBy": str(owner_state.get("startedBy") or ""),
                "startedAt": str(owner_state.get("startedAt") or ""),
                "lastActivityAt": str(owner_state.get("lastActivityAt") or ""),
                "idleTimeoutSeconds": float(owner_state.get("idleTimeoutSeconds") or 0.0),
            },
            "lifecycle": {
                "currentCount": len(current_rows),
                "recentCount": len(recent_rows),
                "latestHeartbeatAt": _latest_time_text(*heartbeats),
            },
            "schedule": schedule,
            "dataQuality": data_quality,
            "sourceQuality": source_quality,
            "backup": self._runtime_backup_age_status(),
            "pipeline": {
                "active": pipeline_active,
                "runId": str(
                    pipeline_status.get("runId") if isinstance(pipeline_status, dict) else ""
                ).strip(),
                "stage": str(
                    pipeline_status.get("stage") if isinstance(pipeline_status, dict) else ""
                ).strip(),
            },
        }
