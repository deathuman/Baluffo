"""Bounded fetch-report summary helpers.

AI boundary owns: compact fetch-report summary artifacts and payload shaping for hot routes.
AI boundary implement in: this file plus route/runtime writers that need bounded summaries.
AI boundary search before contracts: fetch report routes, active task snapshots, and Admin fetcher tests.
AI boundary verify: focused lightweight route and pipeline finalization tests.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

from src.shared.coerce import as_dict as _as_dict
from src.shared.coerce import as_list as _as_list
from src.shared.coerce import as_text as _clean_text
from src.shared.fetch_report_progress import FETCH_CANCELED_STATUSES, strip_final_output_aliases
from src.shared.partial_json import decode_json_span, read_json_prefix, top_level_json_field_spans
from src.shared.utils import int_or_default as _safe_int
from src.shared.utils import parse_iso
from src.source_registry_io import load_runtime_evidence, save_json_atomic

FETCH_REPORT_SUMMARY_FILE_NAME = "jobs-fetch-report-summary.json"
FETCH_REPORT_LAST_COMPLETED_SUMMARY_FILE_NAME = "jobs-fetch-report-last-completed-summary.json"
_FETCH_REPORT_PREFIX_SUMMARY_MAX_BYTES = 1024 * 1024
_TASK_STATE_FILE_NAME = "jobs-fetch-tasks.json"
_TASK_IDENTITY_SCAN_MAX_BYTES = 256 * 1024
_FETCH_ARTIFACT_TERMINAL_STATUSES = (
    frozenset({"ok", "completed", "complete", "error", "failed"}) | FETCH_CANCELED_STATUSES
)
DEFAULT_LIVE_SOURCE_LIMIT = 25
# A history slot is a full report (tens of MiB), so its timings view is capped by
# the source registry's order of magnitude, not the 25-row live-poll budget.
HISTORY_TIMINGS_SOURCE_LIMIT = 500
_HISTORY_TIMINGS_STAGE_LIMIT = 32

_SUMMARY_KEYS = (
    "status",
    "outputCount",
    "rawKeptCount",
    "sourceKeptCount",
    "canonicalKept",
    "seededCanonicalCount",
    "finalOutput",
    "finalOutputCount",
    "uniqueOutputCount",
    "dedupMerged",
    "rawFetched",
    "rawFetchedCount",
    "canonicalDropped",
    "nonJobRowsRemoved",
    "nonJobRowsRemovedByGroup",
    "outputBasis",
    "keptCount",
    "fetchedCount",
    "failedSources",
    "hardFailedSources",
    "retryableHardFailedSources",
    "zeroJobsKeptSources",
    "skippedOrExcludedSources",
    "successfulSources",
    "excludedSources",
    "skippedSources",
    "cacheSkippedCount",
    "revalidatedCount",
    "notModifiedCount",
    "preservedPreviousOutput",
    "preservedRunId",
    "preservedRunStartedAt",
    "preservedRunFinishedAt",
    "durationMs",
    "queued",
    "running",
    "ok",
    "error",
    "excluded",
    "candidateCount",
    "errorCode",
    "errorReason",
    "publishedOutputUnchanged",
    "coverageScope",
    "coverageActiveSourceCount",
    "coverageFetchedOk",
    "coverageFailed",
    "coverageSkippedByPolicy",
    "coveragePreFiltered",
    "coverageReconciled",
    "coverageSkipReasons",
    "coveragePreFilterReasons",
    "registryRetiredSourceCount",
    "registryRetiredSourceIds",
    "registryRetiredStartupCount",
    "registryRetiredFinalizeCount",
)

_SOURCE_ROW_KEYS = (
    "name",
    "status",
    "detailStatus",
    "adapter",
    "fetchStrategy",
    "studio",
    "fetchedCount",
    "keptCount",
    "lowConfidenceDropped",
    "error",
    "durationMs",
    "exclusionReason",
)

# The KPI/action-center path must not read the full report just to explain a failure
# ratio. These counts are already computed by the source-health normalizer; keep the
# projection to scalars so the sidecar remains cheap to parse on a poll.
_SOURCE_HEALTH_SUMMARY_KEYS = (
    "totalSources",
    "failedSources",
    "hardFailedSources",
    "retryableHardFailedSources",
    "zeroJobsKeptSources",
    "skippedOrExcludedSources",
    "excludedSources",
    "zeroKeptSources",
    "zeroKeptNeedsReviewSources",
    "zeroKeptNeedsReviewNonFailedSources",
    "browserFallbackRecommendedSources",
    "browserFallbackAttemptedSources",
    "browserFallbackFailedSources",
    "browserFallbackEnvironmentBlockedSources",
    "providerChildFailureCount",
)

# The run-level browser probe is only meaningful when it carries the normalized
# stage/error fields. Keep the Action Center's poll payload to the same bounded
# shape the runtime contract already enforces on the full report.
# S2.4: the run-level demand split. ``attempted == failed`` in a fetch report cannot
# separate a refused fallback (breaker in cooldown) from a crashed one; these counters
# are the only field that does, and the Action Center polls this sidecar.
_BROWSER_FALLBACK_DEMAND_KEYS = (
    "attempts",
    "refused",
    "pages",
    "servedWithHtml",
    "servedEmpty",
    "servedEmptyEnvironment",
    "servedEmptyPage",
)

_BROWSER_FALLBACK_HEALTH_TEXT_LIMITS = {
    "stage": 32,
    "error": 2000,
    "errorType": 160,
    "lastFailureStage": 32,
    "lastFailureAt": 64,
    "lastLaunchError": 2000,
    "lastLaunchErrorType": 160,
    "lastNavigationError": 2000,
    "lastNavigationErrorType": 160,
}
_BROWSER_FORENSICS_EVENT_KEYS = (
    "low",
    "high",
    "max",
    "oom",
    "oom_kill",
    "failcnt",
    "oom_kill_disable",
    "under_oom",
)
_BROWSER_STDERR_TAIL_LIMIT = 4096


def fetch_report_summary_path(report_path: Path | str) -> Path:
    return Path(report_path).with_name(FETCH_REPORT_SUMMARY_FILE_NAME)


def fetch_report_last_completed_summary_path(report_path: Path | str) -> Path:
    return Path(report_path).with_name(FETCH_REPORT_LAST_COMPLETED_SUMMARY_FILE_NAME)


def _source_row(row: dict[str, Any]) -> dict[str, Any]:
    return {key: row.get(key) for key in _SOURCE_ROW_KEYS if key in row}


def _timings_source_row(row: dict[str, Any]) -> dict[str, Any]:
    """The five per-source fields a slow-run investigation reads, nothing else."""
    timings = _as_dict(row.get("stageTimingsMs"))
    stages: dict[str, int] = {}
    for key in list(timings)[:_HISTORY_TIMINGS_STAGE_LIMIT]:
        value = timings.get(key)
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            continue
        stages[str(key)[:64]] = max(0, _safe_int(value, 0))
    return {
        "name": _clean_text(row.get("name"))[:200],
        "status": _clean_text(row.get("status"))[:64],
        "durationMs": max(0, _safe_int(row.get("durationMs"), 0)),
        "stageTimingsMs": stages,
        "keptCount": max(0, _safe_int(row.get("keptCount"), 0)),
    }


def compact_fetch_report_timings_payload(
    payload: dict[str, Any],
    *,
    source_limit: int = HISTORY_TIMINGS_SOURCE_LIMIT,
) -> dict[str, Any]:
    """Per-source timings only, for one run's history slot.

    The full slot can be tens of megabytes; this keeps the per-source name, status,
    duration, stage timings and kept count, drops every other row field, and cuts
    the list at ``source_limit`` with ``sourcesTruncated`` set. Non-numeric stage
    values are dropped rather than passed through.
    """
    report = _as_dict(payload)
    sources = [row for row in _as_list(report.get("sources")) if isinstance(row, dict)]
    limit = max(0, int(source_limit))
    return {
        "sourceCount": len(sources),
        "sourcesTruncated": len(sources) > limit,
        "sources": [_timings_source_row(row) for row in sources[:limit]],
    }


def compact_source_health_summary(source_health: Any) -> dict[str, int]:
    """The scalar source-health counts safe to carry on a polling payload."""
    src = _as_dict(source_health)
    if not src:
        return {}
    summary: dict[str, int] = {}
    for key in _SOURCE_HEALTH_SUMMARY_KEYS:
        if key in src:
            summary[key] = max(0, _safe_int(src.get(key), 0))
    return summary


def _compact_browser_forensics_events(value: Any) -> dict[str, int]:
    src = _as_dict(value)
    return {
        key: max(0, _safe_int(src.get(key), 0))
        for key in _BROWSER_FORENSICS_EVENT_KEYS
        if key in src
    }


def compact_browser_fallback_forensics(value: Any) -> dict[str, Any]:
    """Bounded S2.5 death facts for the polling path."""
    src = _as_dict(value)
    if not src:
        return {}
    cgroup_src = _as_dict(src.get("cgroup"))
    cgroup = {
        "available": bool(cgroup_src.get("available")),
        "version": _clean_text(cgroup_src.get("version"))[:8],
        "path": _clean_text(cgroup_src.get("path"))[:512],
        "memoryMax": _clean_text(cgroup_src.get("memoryMax"))[:32],
        "memoryMaxBytes": max(0, _safe_int(cgroup_src.get("memoryMaxBytes"), 0)),
        "memoryCurrentBytes": max(0, _safe_int(cgroup_src.get("memoryCurrentBytes"), 0)),
        "memoryPeakBytes": max(0, _safe_int(cgroup_src.get("memoryPeakBytes"), 0)),
        "events": _compact_browser_forensics_events(cgroup_src.get("events")),
        "eventsBefore": _compact_browser_forensics_events(cgroup_src.get("eventsBefore")),
        "eventsAfter": _compact_browser_forensics_events(cgroup_src.get("eventsAfter")),
        "eventsDelta": _compact_browser_forensics_events(cgroup_src.get("eventsDelta")),
        "oomKilledDuringProbe": bool(cgroup_src.get("oomKilledDuringProbe")),
        "oomKillObserved": bool(cgroup_src.get("oomKillObserved")),
        "reason": _clean_text(cgroup_src.get("reason"))[:200],
    }
    shm_src = _as_dict(src.get("shm"))
    shm = {
        "available": bool(shm_src.get("available")),
        "path": _clean_text(shm_src.get("path"))[:256],
        "sizeBytes": max(0, _safe_int(shm_src.get("sizeBytes"), 0)),
        "freeBytes": max(0, _safe_int(shm_src.get("freeBytes"), 0)),
        "usedBytes": max(0, _safe_int(shm_src.get("usedBytes"), 0)),
        "freePercent": max(0, min(100, _safe_int(shm_src.get("freePercent"), 0))),
        "reason": _clean_text(shm_src.get("reason"))[:200],
    }
    stderr_src = _as_dict(src.get("browserStderr"))
    driver_src = _as_dict(stderr_src.get("driver"))
    stderr = {
        "available": bool(stderr_src.get("available")),
        "source": _clean_text(stderr_src.get("source"))[:64],
        "reason": _clean_text(stderr_src.get("reason"))[:200],
        "bytes": max(0, _safe_int(stderr_src.get("bytes"), 0)),
        "truncated": bool(stderr_src.get("truncated")),
        "tail": _clean_text(stderr_src.get("tail"))[:_BROWSER_STDERR_TAIL_LIMIT],
        "driver": {
            "active": bool(driver_src.get("active")),
            "reason": _clean_text(driver_src.get("reason"))[:200],
            "module": _clean_text(driver_src.get("module"))[:128],
            "playwrightVersion": _clean_text(driver_src.get("playwrightVersion"))[:32],
        },
    }
    disconnect_src = _as_dict(src.get("disconnect"))
    disconnect = {
        "observed": bool(disconnect_src.get("observed")),
        "at": _clean_text(disconnect_src.get("at"))[:64],
        "duringProbe": bool(disconnect_src.get("duringProbe")),
        "intentional": bool(disconnect_src.get("intentional")),
        "count": max(0, _safe_int(disconnect_src.get("count"), 0)),
    }
    return {
        "available": bool(src.get("available")),
        "capturedAt": _clean_text(src.get("capturedAt"))[:64],
        "cgroup": cgroup,
        "shm": shm,
        "browserStderr": stderr,
        "disconnect": disconnect,
    }


def compact_browser_fallback_health(value: Any) -> dict[str, Any]:
    """The bounded run-level browser probe safe to carry on the poll path."""
    src = _as_dict(value)
    if not src:
        return {}
    health: dict[str, Any] = {
        "ok": bool(src.get("ok")),
        "durationMs": max(0, _safe_int(src.get("durationMs"), 0)),
    }
    for key, limit in _BROWSER_FALLBACK_HEALTH_TEXT_LIMITS.items():
        text = _clean_text(src.get(key))[:limit]
        if text:
            health[key] = text
    forensics = compact_browser_fallback_forensics(src.get("forensics"))
    if forensics:
        health["forensics"] = forensics
    return health


def compact_browser_fallback_demand(value: Any) -> dict[str, int]:
    """The per-run fallback demand split safe to carry on the poll path."""
    src = _as_dict(value)
    if not src:
        return {}
    demand = {key: max(0, _safe_int(src.get(key), 0)) for key in _BROWSER_FALLBACK_DEMAND_KEYS}
    if src.get("pages") is None:
        demand["pages"] = max(0, demand["attempts"] - demand["refused"])
    return demand


def _source_health_summary(payload: dict[str, Any]) -> dict[str, int]:
    return compact_source_health_summary(payload.get("sourceHealth"))


def fetch_artifact_is_terminal(payload: dict[str, Any]) -> bool:
    status = str(payload.get("status") or "").strip().lower()
    return bool(str(payload.get("finishedAt") or "").strip()) or (
        status in _FETCH_ARTIFACT_TERMINAL_STATUSES
    )


def task_artifact_is_active(task: dict[str, Any]) -> bool:
    if fetch_artifact_is_terminal(task):
        return False
    progress = _as_dict(task.get("taskProgress"))
    status = str(task.get("status") or "").strip().lower()
    return (
        bool(task.get("active"))
        or bool(progress.get("active"))
        or status
        in {
            "queued",
            "starting",
            "started",
            "running",
            "active",
        }
    )


def fetch_artifact_shares_run(task: dict[str, Any], summary: dict[str, Any]) -> bool:
    """Whether both artifacts describe the same run without relying on file mtimes."""
    task_run_id = str(task.get("runId") or "").strip()
    summary_run_id = str(summary.get("runId") or "").strip()
    if task_run_id or summary_run_id:
        return bool(task_run_id and summary_run_id and task_run_id == summary_run_id)
    task_started = parse_iso(task.get("startedAt"))
    summary_started = parse_iso(summary.get("startedAt"))
    if task_started and summary_started:
        return task_started == summary_started
    task_finished = parse_iso(task.get("finishedAt"))
    summary_finished = parse_iso(summary.get("finishedAt"))
    return bool(task_finished and summary_finished and task_finished == summary_finished)


def task_artifact_supersedes_summary(
    task: dict[str, Any],
    summary: dict[str, Any],
) -> bool:
    """Whether the task artifact belongs to a newer run than the summary artifact.

    Run identity is the primary key: the same run is never a supersession. For
    different runs, ``startedAt`` decides; ``finishedAt`` covers a missing start
    time. Active and terminal artifacts use the same comparison, so endpoint
    precedence never depends on branch order.
    """
    if not task:
        return False
    if not summary:
        return True
    task_run_id = str(task.get("runId") or "").strip()
    summary_run_id = str(summary.get("runId") or "").strip()
    if fetch_artifact_shares_run(task, summary):
        return False
    if summary_run_id and not task_run_id:
        return False
    task_started = parse_iso(task.get("startedAt"))
    summary_started = parse_iso(summary.get("startedAt"))
    if task_started and summary_started and task_started != summary_started:
        return task_started > summary_started
    task_finished = parse_iso(task.get("finishedAt"))
    summary_finished = parse_iso(summary.get("finishedAt"))
    if task_finished and summary_finished and task_finished != summary_finished:
        return task_finished > summary_finished
    if task_started and summary_finished:
        return task_started > summary_finished
    if task_finished and summary_started:
        return task_finished > summary_started
    return not summary_run_id and (task_started is not None or task_finished is not None)


def task_artifact_owns_summary(task: dict[str, Any], summary: dict[str, Any]) -> bool:
    """Whether the task artifact should drive the current view over a summary artifact.

    For the same run, a terminal summary is authoritative; otherwise the task
    artifact wins because a live summary is deliberately source-free. Across
    runs, only a newer task supersedes the summary.
    """
    if not task:
        return False
    if not summary:
        return True
    if fetch_artifact_shares_run(task, summary):
        return not fetch_artifact_is_terminal(summary)
    return task_artifact_supersedes_summary(task, summary)


def load_fetch_task_identity_artifact(report_path: Path | str) -> dict[str, Any]:
    """Read only the task artifact's run identity, never its work items."""
    text = read_json_prefix(
        Path(report_path).with_name(_TASK_STATE_FILE_NAME),
        max_bytes=_TASK_IDENTITY_SCAN_MAX_BYTES,
    )
    if not text:
        return {}
    spans = top_level_json_field_spans(text)
    if not spans:
        return {}
    return {
        "runId": decode_json_span(text, spans, "runId", ""),
        "status": decode_json_span(text, spans, "status", ""),
        "startedAt": decode_json_span(text, spans, "startedAt", ""),
        "finishedAt": decode_json_span(text, spans, "finishedAt", ""),
        "active": bool(decode_json_span(text, spans, "active", False)),
        "taskProgress": _as_dict(decode_json_span(text, spans, "taskProgress", {})),
    }


def compact_fetch_report_summary_payload(
    payload: dict[str, Any],
    *,
    detail_level: str = "summary",
    source: str = "",
    include_sources: bool = False,
    source_limit: int = DEFAULT_LIVE_SOURCE_LIMIT,
) -> dict[str, Any]:
    report = _as_dict(payload)
    progress_src = _as_dict(report.get("taskProgress"))
    counts = _as_dict(progress_src.get("counts"))
    active = bool(progress_src.get("active"))
    if active:
        counts = dict(counts)
    # The live task-state writer and terminal finalize both publish the source
    # count under taskProgress.counts. Summary, top-level and source-row copies
    # are projections; reading them back could let a stale shape win.
    source_count = max(0, _safe_int(counts.get("sourceCount")))
    summary_src = _as_dict(report.get("summary"))
    summary = {key: summary_src.get(key) for key in _SUMMARY_KEYS if key in summary_src}
    summary["sourceCount"] = source_count
    phase_key = _clean_text(progress_src.get("phaseKey") or progress_src.get("phase"))
    phase_label = _clean_text(progress_src.get("phaseLabel") or progress_src.get("label"))
    task_progress = {
        "active": active,
        "phaseKey": phase_key,
        "phaseLabel": phase_label,
        "phase": phase_key,
        "label": phase_label,
        "mode": _clean_text(progress_src.get("mode")),
        "ratio": progress_src.get("ratio", 0),
        "percent": progress_src.get("percent", 0),
        "counts": counts,
        "updatedAt": _clean_text(progress_src.get("updatedAt")),
    }
    if active:
        # A legacy active artifact may still carry the removed provisional
        # mirror; the compact projection must not forward it to labels.
        strip_final_output_aliases(summary)
        strip_final_output_aliases(counts)
    runtime = _as_dict(report.get("runtime"))
    runtime_payload: dict[str, Any] = {
        key: runtime.get(key)
        for key in ("setupTiming", "timingSummary", "finalizationTiming", "lifecycle")
        if key in runtime
    }
    browser_health = compact_browser_fallback_health(runtime.get("browserFallbackHealth"))
    if browser_health:
        runtime_payload["browserFallbackHealth"] = browser_health
    browser_demand = compact_browser_fallback_demand(runtime.get("browserFallbackDemand"))
    if browser_demand:
        runtime_payload["browserFallbackDemand"] = browser_demand
    environment_blocked = bool(runtime.get("browserFallbackEnvironmentBlocked"))
    environment_blocked_sources = max(
        0, _safe_int(runtime.get("browserFallbackEnvironmentBlockedSources"), 0)
    )
    if environment_blocked:
        runtime_payload["browserFallbackEnvironmentBlocked"] = True
    queue_count = max(0, _safe_int(runtime.get("browserFallbackQueueCount"), 0))
    if queue_count:
        runtime_payload["browserFallbackQueueCount"] = queue_count
    if environment_blocked or environment_blocked_sources:
        runtime_payload["browserFallbackEnvironmentBlockedSources"] = environment_blocked_sources
    result: dict[str, Any] = {
        "ok": bool(report.get("ok", True)),
        "summaryView": True,
        "detailLevel": str(detail_level or "summary"),
        "runId": _clean_text(report.get("runId")),
        "status": _clean_text(report.get("status")),
        "startedAt": _clean_text(report.get("startedAt")),
        "finishedAt": _clean_text(report.get("finishedAt")),
        "summary": summary,
        "taskProgress": task_progress,
        "runtime": runtime_payload,
        "timing": _as_dict(report.get("timing")),
        "sourceCount": source_count,
        "sourcesTruncated": False,
    }
    source_health_summary = _source_health_summary(report)
    if source_health_summary:
        result["sourceHealth"] = source_health_summary
    for key in (
        "lifecycleSummary",
        "lifecycleReconciliation",
        "availabilitySummary",
        "availabilityHealth",
        "sweepCoverage",
        "shadowClassifierCounts",
        "sourceCoverage",
        "registryRetirement",
    ):
        value = _as_dict(report.get(key))
        if value:
            result[key] = value
    source_direct_conflicts = [
        dict(row)
        for row in _as_list(report.get("sourceDirectConflicts"))[-100:]
        if isinstance(row, dict)
    ]
    if source_direct_conflicts:
        result["sourceDirectConflicts"] = source_direct_conflicts
    if source:
        result["source"] = source
    outputs = _as_dict(report.get("outputs"))
    if outputs:
        result["outputs"] = outputs
    if include_sources:
        raw_sources = [row for row in _as_list(report.get("sources")) if isinstance(row, dict)]
        bounded_limit = max(0, min(DEFAULT_LIVE_SOURCE_LIMIT, int(source_limit or 0)))
        result["sources"] = [_source_row(dict(row)) for row in raw_sources[:bounded_limit]]
        result["sourcesTruncated"] = len(raw_sources) > bounded_limit or (
            source_count > len(result["sources"])
        )
    return result


def load_fetch_report_summary_artifact(report_path: Path | str) -> dict[str, Any]:
    return _as_dict(load_runtime_evidence(fetch_report_summary_path(report_path), {}))


def persist_fetch_report_lifecycle_reconciliation(
    report_path: Path | str,
    *,
    fetch_run_id: str,
    result: Any,
) -> bool:
    """Add lifecycle/tombstone reconciliation counts to the existing fetch report."""
    path = Path(report_path)
    try:
        payload = load_runtime_evidence(path, {})
        if not isinstance(payload, dict) or not payload:
            return False
        run_id = _clean_text(payload.get("runId"))
        if fetch_run_id and run_id and run_id != fetch_run_id:
            return False
        publish_integrity = _as_dict(_as_dict(result).get("publishIntegrity"))
        raw = _as_dict(publish_integrity.get("lifecycleReconciliation"))
        if not raw:
            return False
        payload["lifecycleReconciliation"] = {
            "checked": bool(raw.get("checked")),
            "ok": bool(raw.get("ok")),
            "likelyRemovedWithoutTombstone": max(
                0, _safe_int(raw.get("likelyRemovedWithoutTombstone"), 0)
            ),
            "activeMissingFromDb": max(0, _safe_int(raw.get("activeMissingFromDb"), 0)),
            "archivedWithTombstone": max(0, _safe_int(raw.get("archivedWithTombstone"), 0)),
            "overdueOutsideDbWithTombstone": max(
                0, _safe_int(raw.get("overdueOutsideDbWithTombstone"), 0)
            ),
            "reason": _clean_text(raw.get("reason")),
        }
        save_json_atomic(path, payload)
        write_fetch_report_summary_artifact(path, payload, include_sources=True)
        return True
    except (OSError, TypeError, ValueError):
        return False


def load_fetch_report_prefix_summary(report_path: Path | str) -> dict[str, Any]:
    """Read run identity and summary from a bounded prefix of the full report."""
    text = read_json_prefix(Path(report_path), max_bytes=_FETCH_REPORT_PREFIX_SUMMARY_MAX_BYTES)
    if not text:
        return {}
    spans = top_level_json_field_spans(text)
    if not spans:
        return {}
    summary = _as_dict(decode_json_span(text, spans, "summary", {}))
    if not summary:
        return {}
    return {
        "runId": decode_json_span(text, spans, "runId", ""),
        "finishedAt": decode_json_span(text, spans, "finishedAt", ""),
        "summary": summary,
    }


def load_fetch_task_summary_artifact(report_path: Path | str) -> dict[str, Any]:
    return _as_dict(load_runtime_evidence(Path(report_path).with_name("jobs-fetch-tasks.json"), {}))


def compact_last_completed_summary_payload(payload: dict[str, Any]) -> dict[str, Any]:
    """Bounded last-completed projection for the Action Center card during a fetch.

    Keeps only run identity, compact source-health counts, and the browser
    fallback demand split. Source rows, arrays, browser health, forensics,
    environment-blocked flags, and queue counts stay out of this sidecar.
    """
    report = _as_dict(payload)
    source_health = compact_source_health_summary(report.get("sourceHealth"))
    runtime = _as_dict(report.get("runtime"))
    browser_demand = compact_browser_fallback_demand(runtime.get("browserFallbackDemand"))
    if not source_health and not browser_demand:
        return {}
    projection: dict[str, Any] = {
        "runId": _clean_text(report.get("runId")),
        "finishedAt": _clean_text(report.get("finishedAt")),
        "sourceHealth": source_health,
    }
    if browser_demand:
        projection["runtime"] = {"browserFallbackDemand": browser_demand}
    return projection


def load_last_completed_fetch_summary_artifact(report_path: Path | str) -> dict[str, Any]:
    payload = _as_dict(
        load_runtime_evidence(fetch_report_last_completed_summary_path(report_path), {})
    )
    return compact_last_completed_summary_payload(payload)


def _last_completed_summary_projection(payload: dict[str, Any]) -> dict[str, Any]:
    status = str(payload.get("status") or "").strip().lower()
    if status in {"error", "failed", "failure"} | FETCH_CANCELED_STATUSES:
        # A failed or canceled report must not erase a prior good snapshot.
        return {}
    return compact_last_completed_summary_payload(payload)


def load_active_fetch_completed_summary(
    report_path: Path | str, source_artifact: dict[str, Any]
) -> dict[str, Any]:
    """Pick the completed outcome for an active fetch poll.

    A terminal sidecar counts only when it is a completed run; failed or
    canceled sidecars fall back to the bounded last-completed snapshot.
    """
    if fetch_artifact_is_terminal(source_artifact):
        projection = _last_completed_summary_projection(source_artifact)
        if projection:
            return projection
    return load_last_completed_fetch_summary_artifact(report_path)


def _write_last_completed_summary_artifact(
    report_path: Path | str, payload: dict[str, Any]
) -> None:
    try:
        projection = _last_completed_summary_projection(payload)
        if not projection:
            return
        save_json_atomic(fetch_report_last_completed_summary_path(report_path), projection)
    except (OSError, TypeError, ValueError):
        return


def _backfill_last_completed_summary_artifact(report_path: Path | str) -> None:
    try:
        snapshot_path = fetch_report_last_completed_summary_path(report_path)
        if _as_dict(load_runtime_evidence(snapshot_path, {})):
            return
        existing = load_fetch_report_summary_artifact(report_path)
        if not fetch_artifact_is_terminal(existing):
            return
        projection = _last_completed_summary_projection(existing)
        if not projection:
            return
        save_json_atomic(snapshot_path, projection)
    except (OSError, TypeError, ValueError):
        return


def write_fetch_report_summary_artifact(
    report_path: Path | str,
    payload: dict[str, Any],
    *,
    write_text_if_changed: Callable[[Any, str], Any] | None = None,
    include_sources: bool = True,
) -> dict[str, Any]:
    summary_payload = compact_fetch_report_summary_payload(
        payload,
        detail_level="summary",
        source="fetch-report-summary-artifact",
        include_sources=include_sources,
    )
    terminal = fetch_artifact_is_terminal(payload)
    if not terminal:
        _backfill_last_completed_summary_artifact(report_path)
    path = fetch_report_summary_path(report_path)
    if callable(write_text_if_changed):
        write_text_if_changed(path, json.dumps(summary_payload, indent=2, ensure_ascii=False))
    else:
        save_json_atomic(path, summary_payload)
    if terminal:
        _write_last_completed_summary_artifact(report_path, payload)
    return summary_payload
