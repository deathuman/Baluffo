"""Fetch report normalization helpers for jobs pipeline outputs.

AI boundary owns: jobs fetch-report contract normalization for source rows, summaries, and task payloads.
AI boundary implement in: this file for jobs-side fetch-report shape; bridge compatibility normalization stays in bridge/shared normalizers.
AI boundary search before contracts: DATA_CONTRACT.md, bridge fetch-report routes, and fetch-report parity tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused fetch-report contract tests.
"""

from __future__ import annotations

from typing import Any

from src.app_version import get_app_version
from src.contracts import SCHEMA_VERSION
from src.jobs.common.numbers import _clamped_int
from src.jobs.text_utils import clean_text
from src.shared.availability_report import (
    normalize_availability_health,
    normalize_availability_summary,
    normalize_source_direct_conflicts,
    normalize_sweep_coverage,
)
from src.shared.fetch_report_normalization import normalize_fetch_report_social_summary
from src.shared.fetch_report_progress import derive_fetch_task_progress
from src.shared.json_shapes import (
    as_json_list,
    as_json_object,
    copy_json_object,
    json_object_rows,
)
from src.shared.live_task import (
    build_live_task_contract_fields,
    normalize_live_task_payload,
)

from .contracts_provider_coverage import normalize_provider_coverage_payload
from .contracts_provider_static_overlap import normalize_provider_static_overlap_payload
from .contracts_redundant_static_proposals import (
    normalize_redundant_static_proposals_payload,
)
from .contracts_runtime import normalize_runtime_payload
from .contracts_source_health import normalize_source_health_payload, source_outcome_split
from .contracts_source_reports import normalize_source_report_row
from .contracts_static_suppression_policy import normalize_static_suppression_policy_payload


def _normalize_count_map(payload: Any) -> dict[str, int]:
    src = as_json_object(payload)
    return {
        clean_text(key): _clamped_int(value, 0, 0) for key, value in src.items() if clean_text(key)
    }


def normalize_source_coverage_payload(payload: Any) -> dict[str, Any]:
    src = as_json_object(payload)
    if not src:
        return {}
    by_adapter: dict[str, dict[str, int]] = {}
    for key, value in as_json_object(src.get("byAdapter")).items():
        clean_key = clean_text(key)
        if not clean_key:
            continue
        item = as_json_object(value)
        by_adapter[clean_key] = {
            "active": _clamped_int(item.get("active"), 0, 0),
            "fetchedOk": _clamped_int(item.get("fetchedOk"), 0, 0),
            "failed": _clamped_int(item.get("failed"), 0, 0),
            "skippedByPolicy": _clamped_int(item.get("skippedByPolicy"), 0, 0),
            "preFiltered": _clamped_int(item.get("preFiltered"), 0, 0),
        }
    fetched_ok = _clamped_int(src.get("fetchedOk"), 0, 0)
    failed = _clamped_int(src.get("failed"), 0, 0)
    skipped = _clamped_int(src.get("skippedByPolicy"), 0, 0)
    pre_filtered = _clamped_int(src.get("preFiltered"), 0, 0)
    accounted = _clamped_int(
        src.get("accountedSourceCount"), fetched_ok + failed + skipped + pre_filtered, 0
    )
    normalized: dict[str, Any] = {
        "scope": clean_text(src.get("scope")) or "active_registry_read_view",
        "activeSourceCount": _clamped_int(src.get("activeSourceCount"), 0, 0),
        "fetchedOk": fetched_ok,
        "failed": failed,
        "skippedByPolicy": skipped,
        "preFiltered": pre_filtered,
        "accountedSourceCount": accounted,
        "reconciled": bool(src.get("reconciled")),
        "skipReasons": _normalize_count_map(src.get("skipReasons")),
        "preFilterReasons": _normalize_count_map(src.get("preFilterReasons")),
        "byAdapter": dict(sorted(by_adapter.items())),
    }
    unaccounted = [
        clean_text(item)
        for item in as_json_list(src.get("unaccountedSourceIds"))[:50]
        if clean_text(item)
    ]
    if unaccounted:
        normalized["unaccountedSourceIds"] = unaccounted
    error = clean_text(src.get("error"))
    if error:
        normalized["error"] = error
    return normalized


def _normalize_contamination_audit(payload: Any) -> dict[str, Any]:
    contamination_audit = as_json_object(payload)
    return {
        "totalRows": _clamped_int(contamination_audit.get("totalRows"), 0, 0),
        "contaminatedRows": _clamped_int(contamination_audit.get("contaminatedRows"), 0, 0),
        "fieldCounts": _normalize_count_map(contamination_audit.get("fieldCounts")),
        "examples": [
            {
                "company": clean_text(item.get("company")),
                "title": clean_text(item.get("title")),
                "source": clean_text(item.get("source")),
                "jobLink": clean_text(item.get("jobLink")),
                "fields": {
                    clean_text(key): clean_text(value)
                    for key, value in as_json_object(item.get("fields")).items()
                    if clean_text(key)
                },
            }
            for item in json_object_rows(contamination_audit.get("examples"))[:20]
        ],
    }


def _normalize_location_quality_audit(payload: Any) -> dict[str, Any]:
    location_quality_audit = as_json_object(payload)
    return {
        "totalRows": _clamped_int(location_quality_audit.get("totalRows"), 0, 0),
        "invalidLocationFieldCount": _clamped_int(
            location_quality_audit.get("invalidLocationFieldCount"), 0, 0
        ),
        "fieldCounts": _normalize_count_map(location_quality_audit.get("fieldCounts")),
        "reasonCounts": _normalize_count_map(location_quality_audit.get("reasonCounts")),
        "examples": [
            {
                "company": clean_text(item.get("company")),
                "title": clean_text(item.get("title")),
                "source": clean_text(item.get("source")),
                "jobLink": clean_text(item.get("jobLink")),
                "field": clean_text(item.get("field")),
                "reason": clean_text(item.get("reason")),
                "value": clean_text(item.get("value")),
            }
            for item in json_object_rows(location_quality_audit.get("examples"))[:20]
        ],
    }


def _normalize_city_garbage_audit(payload: Any) -> dict[str, Any]:
    city_garbage_audit = as_json_object(payload)
    return {
        "totalRows": _clamped_int(city_garbage_audit.get("totalRows"), 0, 0),
        "garbageRows": _clamped_int(city_garbage_audit.get("garbageRows"), 0, 0),
        "fieldCounts": _normalize_count_map(city_garbage_audit.get("fieldCounts")),
        "categoryCounts": _normalize_count_map(city_garbage_audit.get("categoryCounts")),
        "examples": [
            {
                "company": clean_text(item.get("company")),
                "title": clean_text(item.get("title")),
                "source": clean_text(item.get("source")),
                "jobLink": clean_text(item.get("jobLink")),
                "fields": as_json_object(item.get("fields")),
            }
            for item in json_object_rows(city_garbage_audit.get("examples"))[:20]
        ],
    }


def _normalize_sector_quality_audit(payload: Any) -> dict[str, Any]:
    sector_quality_audit = as_json_object(payload)
    return {
        "totalRows": _clamped_int(sector_quality_audit.get("totalRows"), 0, 0),
        "downgradedGameSectorCount": _clamped_int(
            sector_quality_audit.get("downgradedGameSectorCount"), 0, 0
        ),
        "examples": [
            {
                "company": clean_text(item.get("company")),
                "title": clean_text(item.get("title")),
                "source": clean_text(item.get("source")),
                "jobLink": clean_text(item.get("jobLink")),
                "rawSector": clean_text(item.get("rawSector")),
                "normalizedSector": clean_text(item.get("normalizedSector")),
            }
            for item in json_object_rows(sector_quality_audit.get("examples"))[:20]
        ],
    }


def _normalize_outputs(payload: Any) -> dict[str, Any]:
    outputs = as_json_object(payload)
    changed = as_json_object(outputs.get("changed"))
    return {
        "json": clean_text(outputs.get("json")),
        "lightJson": clean_text(outputs.get("lightJson")),
        "report": clean_text(outputs.get("report")),
        "lifecycleState": clean_text(outputs.get("lifecycleState")),
        "browserFallbackQueue": clean_text(outputs.get("browserFallbackQueue")),
        "parserRegressionQueue": clean_text(outputs.get("parserRegressionQueue")),
        "sourcePolicyRecommendations": clean_text(outputs.get("sourcePolicyRecommendations")),
        "sourcePolicyReviewState": clean_text(outputs.get("sourcePolicyReviewState")),
        "changed": {
            "json": bool(changed.get("json")),
            "lightJson": bool(changed.get("lightJson")),
        },
    }


def _normalize_source_policy_recommendation_export(payload: Any) -> dict[str, Any]:
    src = as_json_object(payload)
    return {
        "status": clean_text(src.get("status")),
        "artifactPath": clean_text(src.get("artifactPath")),
        "reviewStatePath": clean_text(src.get("reviewStatePath")),
        "updatedPairCount": _clamped_int(src.get("updatedPairCount"), 0, 0),
        "reviewStatePairCount": _clamped_int(src.get("reviewStatePairCount"), 0, 0),
        "manualForcePausedCount": _clamped_int(src.get("manualForcePausedCount"), 0, 0),
        "warning": clean_text(src.get("warning")),
        "reviewStateWarning": clean_text(src.get("reviewStateWarning")),
    }


def _normalize_lifecycle_reconciliation(payload: Any) -> dict[str, Any]:
    src = as_json_object(payload)
    if not src:
        return {}
    return {
        "checked": bool(src.get("checked")),
        "ok": bool(src.get("ok")),
        "likelyRemovedWithoutTombstone": _clamped_int(
            src.get("likelyRemovedWithoutTombstone"), 0, 0
        ),
        "activeMissingFromDb": _clamped_int(src.get("activeMissingFromDb"), 0, 0),
        "archivedWithTombstone": _clamped_int(src.get("archivedWithTombstone"), 0, 0),
        "overdueOutsideDbWithTombstone": _clamped_int(
            src.get("overdueOutsideDbWithTombstone"), 0, 0
        ),
        "reason": clean_text(src.get("reason")),
    }


def _normalize_lifecycle_summary(payload: Any, summary: dict[str, Any]) -> dict[str, int]:
    src = as_json_object(payload)
    return {
        "activeCount": _clamped_int(
            src.get("activeCount"), _clamped_int(summary.get("lifecycleActiveCount"), 0, 0), 0
        ),
        "newCount": _clamped_int(src.get("newCount"), 0, 0),
        "carriedInitializedCount": _clamped_int(src.get("carriedInitializedCount"), 0, 0),
        "reappearedCount": _clamped_int(src.get("reappearedCount"), 0, 0),
        "likelyRemovedCount": _clamped_int(
            src.get("likelyRemovedCount"),
            _clamped_int(summary.get("lifecycleLikelyRemovedCount"), 0, 0),
            0,
        ),
        "archivedCount": _clamped_int(
            src.get("archivedCount"),
            _clamped_int(summary.get("lifecycleArchivedCount"), 0, 0),
            0,
        ),
        "preservedBecauseSourceFailedCount": _clamped_int(
            src.get("preservedBecauseSourceFailedCount"), 0, 0
        ),
        "preservedBecauseSourceSkippedCount": _clamped_int(
            src.get("preservedBecauseSourceSkippedCount"), 0, 0
        ),
        "guestJunkDrainedCount": _clamped_int(src.get("guestJunkDrainedCount"), 0, 0),
        "activeJunkClassRowCount": _clamped_int(src.get("activeJunkClassRowCount"), 0, 0),
        "eligibleMissingSourceCount": _clamped_int(src.get("eligibleMissingSourceCount"), 0, 0),
        "ineligibleMissingSourceCount": _clamped_int(src.get("ineligibleMissingSourceCount"), 0, 0),
    }


def count_source_statuses(source_rows: Any) -> dict[str, int]:
    """Count report source rows by status for every report surface.

    The success summary, the failed-pipeline summary, the stored-report truth,
    the live Ops summary, and fetcher metrics all derive their four totals here,
    so the reports agree by construction instead of each re-implementing the
    status comparison. A row without a status is counted in ``sourceCount`` but
    in no bucket, and is never a crash.
    """
    rows = json_object_rows(source_rows)
    counts = {
        "sourceCount": len(rows),
        "successfulSources": 0,
        "failedSources": 0,
        "excludedSources": 0,
    }
    for row in rows:
        status = clean_text(row.get("status")).lower()
        if status == "ok":
            counts["successfulSources"] += 1
        elif status == "error":
            counts["failedSources"] += 1
        elif status == "excluded":
            counts["excludedSources"] += 1
    return counts


def count_skipped_sources(source_rows: Any) -> int:
    """Excluded source rows that name why they were skipped.

    The success summary, source health, and the terminal/sidecar funnel all use
    this rule so "skipped" cannot drift between surfaces.
    """
    return sum(
        1
        for row in json_object_rows(source_rows)
        if clean_text(row.get("status")).lower() == "excluded"
        and clean_text(row.get("exclusionReason"))
    )


def _apply_completed_fetch_report_truth(payload: dict[str, Any]) -> dict[str, Any]:
    if not clean_text(payload.get("finishedAt")):
        return payload
    summary = copy_json_object(payload.get("summary"))
    source_rows = json_object_rows(payload.get("sources"))
    if source_rows:
        summary.update(count_source_statuses(source_rows))
        summary.update(source_outcome_split(source_rows))
    payload["active"] = False
    payload["summary"] = summary
    payload["taskProgress"] = derive_fetch_task_progress(
        payload,
        summary,
        include_task_counts=True,
        max_completed_source_count_with_resolved=False,
        source_count_default=0,
    )
    return payload


def normalize_fetch_report_payload(payload: dict[str, Any]) -> dict[str, Any]:
    src = as_json_object(payload)
    live_task_payload = normalize_live_task_payload(
        src,
        task_type="fetch",
        run_id=clean_text(src.get("runId")),
        started_at=clean_text(src.get("startedAt")),
        finished_at=clean_text(src.get("finishedAt")),
    )
    live_task_fields = build_live_task_contract_fields(live_task_payload)
    summary = copy_json_object(src.get("summary"))
    source_rows = json_object_rows(src.get("sources"))
    source_family_rows = json_object_rows(src.get("sourceFamilies"))
    normalized_source_rows = [normalize_source_report_row(row) for row in source_rows]
    normalized_board_rows: list[dict[str, Any]] = []
    for row in json_object_rows(src.get("boardResults")):
        normalized_board = normalize_source_report_row(row)
        normalized_board["parentSource"] = clean_text(row.get("parentSource"))
        normalized_board["resultScope"] = "board"
        normalized_board["boardKey"] = clean_text(row.get("boardKey"))
        for key in ("lastError", "lastFailureBucket", "quarantinedUntilAt"):
            value = clean_text(row.get(key))
            if value:
                normalized_board[key] = value
        if int(row.get("lastHttpStatus") or 0) > 0:
            normalized_board["lastHttpStatus"] = int(row.get("lastHttpStatus") or 0)
        if clean_text(row.get("providerUrl")):
            normalized_board["providerUrl"] = clean_text(row.get("providerUrl"))
        if clean_text(row.get("slug")):
            normalized_board["slug"] = clean_text(row.get("slug"))
        if int(row.get("httpStatus") or 0) > 0:
            normalized_board["httpStatus"] = int(row.get("httpStatus") or 0)
        normalized_board_rows.append(normalized_board)
    runtime = as_json_object(src.get("runtime"))
    social_summary_raw = as_json_object(src.get("socialSummary"))

    normalized_payload = {
        "schemaVersion": SCHEMA_VERSION,
        "taskType": clean_text(src.get("taskType")) or "fetch",
        "status": clean_text(src.get("status") or live_task_payload.get("status")),
        "active": bool(live_task_payload.get("active")),
        "runId": clean_text(src.get("runId")),
        "startedAt": clean_text(src.get("startedAt")),
        "finishedAt": clean_text(src.get("finishedAt")),
        # Build identity: an artifact must name the app that wrote it, so a
        # ledger entry (for example a run whose detail timing is zero) can be
        # tied to a build. Bounded scalar; an incoming value wins, so
        # re-normalizing a stored artifact never rewrites its recorded build.
        "appVersion": (clean_text(src.get("appVersion")) or clean_text(get_app_version()))[:64],
        **live_task_fields,
        "runtime": normalize_runtime_payload(runtime, selected_source_count=len(source_rows)),
        "summary": summary,
        "socialSummary": normalize_fetch_report_social_summary(social_summary_raw),
        "contaminationAudit": _normalize_contamination_audit(src.get("contaminationAudit")),
        "locationQualityAudit": _normalize_location_quality_audit(src.get("locationQualityAudit")),
        "cityGarbageAudit": _normalize_city_garbage_audit(src.get("cityGarbageAudit")),
        "sectorQualityAudit": _normalize_sector_quality_audit(src.get("sectorQualityAudit")),
        "sources": normalized_source_rows,
        "sourceFamilies": [normalize_source_report_row(row) for row in source_family_rows],
        "boardResults": normalized_board_rows,
        "sourceHealth": normalize_source_health_payload(
            src.get("sourceHealth"), normalized_source_rows
        ),
        "boardHealth": normalize_source_health_payload(
            src.get("boardHealth"), normalized_board_rows
        ),
        "providerCoverage": normalize_provider_coverage_payload(src.get("providerCoverage")),
        "sourceCoverage": normalize_source_coverage_payload(src.get("sourceCoverage")),
        "registryRetirement": copy_json_object(src.get("registryRetirement")),
        "dedupEvidence": copy_json_object(src.get("dedupEvidence")),
        "providerStaticOverlap": normalize_provider_static_overlap_payload(
            src.get("providerStaticOverlap"), source_rows=normalized_source_rows
        ),
        "staticSuppressionPolicy": normalize_static_suppression_policy_payload(
            src.get("staticSuppressionPolicy")
        ),
        "redundantStaticProposals": normalize_redundant_static_proposals_payload(
            src.get("redundantStaticProposals")
        ),
        "sourcePolicyRecommendationExport": _normalize_source_policy_recommendation_export(
            src.get("sourcePolicyRecommendationExport")
        ),
        "lifecycleSummary": _normalize_lifecycle_summary(src.get("lifecycleSummary"), summary),
        "availabilitySummary": normalize_availability_summary(src.get("availabilitySummary")),
        # Absent input normalizes to None: progress/failed payloads emit no
        # health field instead of a fabricated overdueCount=0 default that
        # could read as a real baseline downstream.
        "availabilityHealth": normalize_availability_health(src.get("availabilityHealth")),
        "sourceDirectConflicts": normalize_source_direct_conflicts(
            src.get("sourceDirectConflicts")
        ),
        "sweepCoverage": normalize_sweep_coverage(src.get("sweepCoverage")),
        "shadowClassifierCounts": _normalize_count_map(src.get("shadowClassifierCounts")),
        "healthSummary": copy_json_object(src.get("healthSummary")),
        "outputs": _normalize_outputs(src.get("outputs")),
    }
    lifecycle_reconciliation = _normalize_lifecycle_reconciliation(
        src.get("lifecycleReconciliation")
    )
    if lifecycle_reconciliation:
        normalized_payload["lifecycleReconciliation"] = lifecycle_reconciliation
    leftover = copy_json_object(src.get("leftover"))
    if leftover:
        normalized_payload["leftover"] = leftover
    return _apply_completed_fetch_report_truth(normalized_payload)
