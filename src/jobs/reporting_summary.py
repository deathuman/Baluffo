"""Summary helpers for jobs pipeline reporting output.

AI boundary owns: jobs pipeline summary rows, totals, and report-level summary shaping.
AI boundary implement in: this file for reporting summaries; source row contracts and final writes stay in sibling leaves.
AI boundary search before contracts: pipeline finalization, fetch-report contracts, and reporting summary tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused reporting summary tests.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from src.jobs.common.contracts_fetch_report import count_skipped_sources, count_source_statuses
from src.jobs.models import CanonicalJob
from src.jobs.row_payload import row_payload
from src.jobs.text_utils import clean_text, norm_text
from src.shared.fetch_report_progress import split_source_kept_counts
from src.shared.json_shapes import as_json_list, json_object_rows
from src.shared.zero_extraction import is_zero_extraction_row, zero_extraction_reason

from .common import config as common_config
from .reporting_breakdowns import (
    build_blank_residue_breakdown,
    build_needs_review_breakdown,
    build_unknown_static_breakdown,
)

TARGET_PROFESSIONS = common_config.TARGET_PROFESSIONS
OUTPUT_SIZE_GUARDRAIL_LIMITS = common_config.OUTPUT_SIZE_GUARDRAIL_LIMITS


def _size_guardrail_row(bytes_value: int, limit_bytes: int) -> dict[str, Any]:
    size_bytes = int(bytes_value)
    limit = int(limit_bytes)
    return {
        "bytes": size_bytes,
        "limitBytes": limit,
        "exceeded": bool(size_bytes > limit),
    }


def format_source_error(source_name: str, error: Any) -> str:
    message = str(clean_text(str(error)))
    prefix = f"{str(clean_text(source_name))}:"
    if not message:
        return "unknown error"
    if message.lower().startswith(prefix.lower()):
        return message
    return f"{source_name}: {message}"


def _cache_rows(source_reports: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for row in json_object_rows(list(source_reports)):
        rows.append(row)
        rows.extend(json_object_rows(row.get("details")))
    return rows


def _has_ok_warning(row: dict[str, Any]) -> bool:
    if norm_text(row.get("status")) != "ok":
        return False
    for key in ("warning", "error", "diagnostic", "message"):
        if clean_text(row.get(key)):
            return True
    for key in ("warnings", "errors", "partialErrors"):
        values = as_json_list(row.get(key))
        if any(clean_text(item) for item in values):
            return True
    return False


def build_pipeline_summary(
    dedup_stats: dict[str, int],
    deduped_rows: Sequence[CanonicalJob],
    source_reports: Sequence[dict[str, Any]],
    canonical_count: int,
    preserved_previous: bool,
    active_source_count: int,
    pending_source_count: int,
    newly_approved_since_last_run: int,
    *,
    json_bytes: int,
    light_json_bytes: int,
    lifecycle_counts_map: dict[str, int] | None = None,
    summary_source_rows: Sequence[dict[str, Any]] | None = None,
    preserved_run_identity: dict[str, str] | None = None,
) -> dict[str, Any]:
    deduped_payload = [row_payload(row) for row in deduped_rows]
    lifecycle = lifecycle_counts_map or {}
    cache_rows = _cache_rows(source_reports)
    cache_decision_counts: dict[str, int] = {}
    for row in cache_rows:
        decision = clean_text(row.get("cacheDecision"))
        if decision:
            cache_decision_counts[decision] = int(cache_decision_counts.get(decision, 0)) + 1
    source_count_rows = json_object_rows(list(summary_source_rows or source_reports))
    status_counts = count_source_statuses(source_count_rows)
    zero_extraction_rows = [row for row in source_count_rows if is_zero_extraction_row(row)]
    zero_extraction_reasons: dict[str, int] = {}
    for row in zero_extraction_rows:
        reason = zero_extraction_reason(row)
        zero_extraction_reasons[reason] = zero_extraction_reasons.get(reason, 0) + 1
    zero_extraction_failed_count = sum(
        1 for row in zero_extraction_rows if norm_text(row.get("status")) == "error"
    )
    raw_fetched = int(
        sum(
            int(row.get("fetchedCount") or 0)
            for row in source_count_rows
            if norm_text(row.get("status")) == "ok"
        )
    )
    canonical_kept = int(canonical_count)
    raw_kept, seeded_canonical = split_source_kept_counts(source_count_rows, canonical_kept)
    # Seeded rows are carried output, not rows this run fetched; subtracting
    # them would hide the rows the run's own sources dropped.
    canonical_dropped = max(0, raw_fetched - raw_kept)
    dedup_merged = int(dedup_stats.get("mergedCount") or 0)
    skipped_sources = count_skipped_sources(source_count_rows)
    preserved_identity = preserved_run_identity or {}
    final_output = len(deduped_payload)
    ok_source_count = status_counts["successfulSources"]
    ok_with_warning_count = sum(1 for row in source_count_rows if _has_ok_warning(row))
    size_guardrails = {
        "json": _size_guardrail_row(json_bytes, OUTPUT_SIZE_GUARDRAIL_LIMITS["json"]),
        "lightJson": _size_guardrail_row(
            light_json_bytes, OUTPUT_SIZE_GUARDRAIL_LIMITS["lightJson"]
        ),
    }
    return {
        **dedup_stats,
        "rawFetched": raw_fetched,
        "canonicalDropped": canonical_dropped,
        "canonicalKept": canonical_kept,
        "rawKeptCount": raw_kept,
        "sourceKeptCount": raw_kept,
        "seededCanonicalCount": seeded_canonical,
        "dedupMerged": dedup_merged,
        "finalOutput": final_output,
        "outputBasis": "deduplicated",
        "rawFetchedCount": raw_fetched,
        "uniqueOutputCount": len(deduped_payload),
        "sourceBundleCollisions": sum(
            1 for row in deduped_payload if int(row.get("sourceBundleCount") or 0) > 1
        ),
        "targetRoleCount": sum(
            1 for row in deduped_payload if norm_text(row.get("profession")) in TARGET_PROFESSIONS
        ),
        "netherlandsCount": sum(
            1 for row in deduped_payload if clean_text(row.get("country")).upper() == "NL"
        ),
        "remoteCount": sum(
            1 for row in deduped_payload if norm_text(row.get("workType")) == "remote"
        ),
        "targetRoleNetherlandsCount": sum(
            1
            for row in deduped_payload
            if norm_text(row.get("profession")) in TARGET_PROFESSIONS
            and clean_text(row.get("country")).upper() == "NL"
        ),
        "targetRoleRemoteCount": sum(
            1
            for row in deduped_payload
            if norm_text(row.get("profession")) in TARGET_PROFESSIONS
            and norm_text(row.get("workType")) == "remote"
        ),
        "preservedPreviousOutput": preserved_previous,
        "preservedRunId": clean_text(preserved_identity.get("runId")),
        "preservedRunStartedAt": clean_text(preserved_identity.get("startedAt")),
        "preservedRunFinishedAt": clean_text(preserved_identity.get("finishedAt")),
        "sourceCount": status_counts["sourceCount"],
        "successfulSources": ok_source_count,
        "okCleanSources": max(0, ok_source_count - ok_with_warning_count),
        "okWithWarningSources": ok_with_warning_count,
        "failedSources": status_counts["failedSources"],
        "fetchFailedSources": max(0, status_counts["failedSources"] - zero_extraction_failed_count),
        "zeroExtractionSources": len(zero_extraction_rows),
        "zeroExtractionByReason": dict(sorted(zero_extraction_reasons.items())),
        "excludedSources": status_counts["excludedSources"],
        "skippedSources": skipped_sources,
        "cacheSkippedCount": sum(
            1
            for row in cache_rows
            if norm_text(row.get("status")) == "excluded"
            and clean_text(row.get("cacheDecision")) in {"skip_fresh", "cooldown_skip"}
        ),
        "revalidatedCount": sum(
            1 for row in cache_rows if clean_text(row.get("cacheDecision")) == "revalidate_only"
        ),
        "notModifiedCount": sum(
            1
            for row in cache_rows
            if clean_text(row.get("cacheDecisionReason")) == "not_modified_304"
        ),
        "listingOnlyCount": sum(
            1 for row in cache_rows if clean_text(row.get("cacheDecision")) == "listing_only"
        ),
        "detailSkippedByListingFingerprintCount": sum(
            1 for row in cache_rows if bool(row.get("detailSkippedByListingFingerprint"))
        ),
        "cacheDecisionCounts": cache_decision_counts,
        "activeSourceCount": active_source_count,
        "pendingSourceCount": pending_source_count,
        "newlyApprovedSinceLastRun": newly_approved_since_last_run,
        "jsonBytes": int(json_bytes),
        "lightJsonBytes": int(light_json_bytes),
        "sizeGuardrails": size_guardrails,
        "sizeGuardrailExceeded": any(bool(row.get("exceeded")) for row in size_guardrails.values()),
        "recordGuardrailExceeded": bool(len(deduped_payload) > 100_000),
        "lifecycleActiveCount": int(lifecycle.get("active") or 0),
        "lifecycleLikelyRemovedCount": int(lifecycle.get("likelyRemoved") or 0),
        "lifecycleArchivedCount": int(lifecycle.get("archived") or 0),
        "lifecycleTrackedCount": int(lifecycle.get("totalTracked") or 0),
        "blankResidueBreakdown": build_blank_residue_breakdown(source_reports),
        "needsReviewBreakdown": build_needs_review_breakdown(source_reports),
        "unknownStaticBreakdown": build_unknown_static_breakdown(source_reports),
    }
