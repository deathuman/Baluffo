"""Summary helpers for jobs pipeline reporting output.

AI boundary owns: jobs pipeline summary rows, totals, and report-level summary shaping.
AI boundary implement in: this file for reporting summaries; source row contracts and final writes stay in sibling leaves.
AI boundary search before contracts: pipeline finalization, fetch-report contracts, and reporting summary tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused reporting summary tests.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from typing import Any

from src.jobs.common.contracts_fetch_report import count_skipped_sources, count_source_statuses
from src.jobs.common.contracts_source_health import source_outcome_split
from src.jobs.common.registry import registry_entries
from src.jobs.common.registry_defaults import REDUNDANT_STATIC_IF_PROVIDER
from src.jobs.models import CanonicalJob
from src.jobs.row_payload import row_payload
from src.jobs.text_utils import clean_text, norm_text
from src.shared.fetch_report_progress import split_source_kept_counts
from src.shared.json_shapes import as_json_list, as_json_object, json_object_rows
from src.shared.zero_extraction import is_zero_extraction_row, zero_extraction_reason
from src.source_registry_identity import source_identity, source_url_fingerprint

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
    return bool(clean_text(as_json_object(row.get("partialFailure")).get("summary")))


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
    non_job_rows_removed: int = 0,
    non_job_rows_removed_by_group: Mapping[str, Any] | None = None,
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
    outcome_split = source_outcome_split(source_count_rows)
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
        "nonJobRowsRemoved": int(non_job_rows_removed),
        "nonJobRowsRemovedByGroup": {
            str(key): int(value)
            for key, value in (non_job_rows_removed_by_group or {}).items()
            if int(value or 0)
        },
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
        **outcome_split,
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


def build_fetch_leftover_summary(source_rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Aggregate per-source fetch leftovers for the report-level leftover section."""
    remaining = 0
    cleared = 0
    detail_remaining = 0
    provider_remaining = 0
    pages_not_fetched = 0
    detail_capped = 0
    external_capped = 0
    sources_with_remaining = 0
    ages: list[float] = []
    for row in source_rows:
        if not isinstance(row, Mapping):
            continue
        leftover = as_json_object(row.get("leftover"))
        if not leftover:
            continue
        row_remaining = max(0, int(leftover.get("remainingCount") or 0))
        if row_remaining > 0:
            sources_with_remaining += 1
            age = leftover.get("oldestAgeSeconds")
            if age is not None:
                try:
                    ages.append(max(0.0, float(age)))
                except (TypeError, ValueError, OverflowError):
                    pass
        remaining += row_remaining
        cleared += max(0, int(leftover.get("clearedThisRun") or 0))
        detail_remaining += max(0, int(leftover.get("detailTailRemaining") or 0))
        provider_remaining += max(0, int(leftover.get("providerRemainingCount") or 0))
        pages_not_fetched += max(0, int(leftover.get("paginationPagesNotFetched") or 0))
        detail_capped += max(0, int(leftover.get("detailCandidatesCapped") or 0))
        external_capped += max(0, int(leftover.get("externalDetailLinksCapped") or 0))
    if remaining <= 0:
        runs: int | None = 0
    elif cleared > 0:
        runs = max(1, (remaining + cleared - 1) // cleared)
    else:
        runs = None
    return {
        "remainingCount": remaining,
        "clearedThisRun": cleared,
        "estimatedRunsToClear": runs,
        "oldestAgeSeconds": round(max(ages), 1) if ages else None,
        "sourcesWithRemainingCount": sources_with_remaining,
        "detailTailRemaining": detail_remaining,
        "providerRemainingCount": provider_remaining,
        "paginationPagesNotFetched": pages_not_fetched,
        "detailCandidatesCapped": detail_capped,
        "externalDetailLinksCapped": external_capped,
    }


def _coverage_skip_group(reason: Any) -> str:
    token = clean_text(reason).lower().replace(" ", "_")
    if not token:
        return "unspecified"
    if "circuit_breaker" in token:
        return "circuit_breaker"
    if "static_empty_fresh" in token:
        return "static_empty_fresh"
    if "dynamic_redundant_provider" in token:
        return "dynamic_redundant_provider"
    if (
        "within_freshness_window" in token
        or "freshness" in token
        or "no_jobs_recheck_due_later" in token
        or "skip_fresh" in token
    ):
        return "provider_freshness"
    return token[:80]


def _row_exclusion_reason(row: Mapping[str, Any]) -> str:
    return (
        clean_text(row.get("exclusionReason"))
        or clean_text(row.get("cacheDecisionReason"))
        or clean_text(row.get("error"))
    )


def _coverage_outcome_for_status(status: Any, reason: Any = "") -> tuple[str, str] | None:
    token = clean_text(status).lower()
    if token == "ok":
        return "fetchedOk", ""
    if token == "error":
        return "failed", ""
    if token in {"excluded", "skipped"}:
        return "skippedByPolicy", _coverage_skip_group(reason)
    return None


def _coverage_prefilter_reason(
    row: Mapping[str, Any],
    *,
    static_ids_without_rules: set[str],
    static_ids_with_rules: set[str],
    adapter_entry_ids: dict[str, set[str]],
    fingerprint_counts: Counter[tuple[str, str]],
    identity_counts: Counter[tuple[str, str]],
    using_default_loaders: bool,
) -> str:
    from src.jobs.common.sources import _looks_like_placeholder_registry_row

    if _looks_like_placeholder_registry_row(dict(row)):
        return "placeholder"
    if not bool(row.get("enabledByDefault", True)):
        return "disabled"
    adapter = clean_text(row.get("adapter")).lower() or "static"
    source_id = clean_text(row.get("id"))
    fingerprint = clean_text(source_url_fingerprint(dict(row)))
    identity = clean_text(source_identity(dict(row)))
    if adapter == "static":
        if source_id in static_ids_without_rules:
            if source_id not in static_ids_with_rules:
                return "redundant_static_if_provider"
            return "not_selected_in_run" if not using_default_loaders else "unmapped"
    else:
        entry_ids = adapter_entry_ids.get(adapter, set())
        if source_id in entry_ids:
            return "not_selected_in_run" if not using_default_loaders else "unmapped"
    if fingerprint and fingerprint_counts[(adapter, fingerprint)] > 1:
        return "duplicate_url"
    if identity and identity_counts[(adapter, identity)] > 1:
        return "duplicate_identity"
    return "not_selected_in_run" if not using_default_loaders else "unmapped"


def _coverage_active_rows(active_rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    return [dict(row) for row in active_rows if isinstance(row, Mapping)]


def _coverage_active_by_id(
    active: list[dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    active_by_id: dict[str, dict[str, Any]] = {}
    for row in active:
        source_id = clean_text(row.get("id"))
        if source_id:
            active_by_id[source_id] = dict(row)
    return active_by_id


def _coverage_name_to_id(active: list[dict[str, Any]]) -> dict[str, str]:
    name_ids: dict[str, list[str]] = {}
    for row in active:
        name = clean_text(row.get("name"))
        source_id = clean_text(row.get("id"))
        if name and source_id:
            name_ids.setdefault(name, []).append(source_id)
    return {name: ids[0] for name, ids in name_ids.items() if len(ids) == 1}


def _coverage_report_rows(
    source_rows: Sequence[Mapping[str, Any]] | None,
) -> list[Mapping[str, Any]]:
    return [row for row in source_rows or [] if isinstance(row, Mapping)]


def _is_static_coverage_row(report_row: Mapping[str, Any]) -> bool:
    name = clean_text(report_row.get("name"))
    adapter = clean_text(report_row.get("adapter")).lower()
    return name.startswith("static_source::") or adapter == "static"


def _record_coverage_outcome(
    outcomes: dict[str, tuple[str, str]],
    active_by_id: Mapping[str, Any],
    source_id: str,
    status: Any,
    reason: Any = "",
) -> None:
    if not source_id:
        return
    if source_id not in active_by_id:
        return
    if source_id in outcomes:
        return
    outcome = _coverage_outcome_for_status(status, reason)
    if outcome is not None:
        outcomes[source_id] = outcome


def _record_static_coverage_row(
    report_row: Mapping[str, Any],
    outcomes: dict[str, tuple[str, str]],
    active_by_id: Mapping[str, Any],
) -> None:
    name = clean_text(report_row.get("name"))
    details = [item for item in report_row.get("details") or [] if isinstance(item, Mapping)]
    source_id = clean_text(report_row.get("sourceId")) or name.removeprefix("static_source::")
    if not source_id and details:
        source_id = clean_text(details[0].get("sourceId"))
    _record_coverage_outcome(
        outcomes,
        active_by_id,
        source_id,
        report_row.get("status"),
        _row_exclusion_reason(report_row),
    )


def _record_detail_outcomes(
    details: Sequence[Mapping[str, Any]],
    name: str,
    outcomes: dict[str, tuple[str, str]],
    active_by_id: Mapping[str, Any],
    name_to_id: Mapping[str, str],
) -> None:
    for detail in details:
        detail_id = clean_text(detail.get("sourceId")) or name_to_id.get(
            clean_text(detail.get("name")), ""
        )
        _record_coverage_outcome(
            outcomes,
            active_by_id,
            detail_id,
            detail.get("status"),
            _row_exclusion_reason(detail),
        )


def _record_provider_coverage_row(
    report_row: Mapping[str, Any],
    outcomes: dict[str, tuple[str, str]],
    active_by_id: Mapping[str, Any],
    name_to_id: Mapping[str, str],
) -> None:
    name = clean_text(report_row.get("name"))
    details = [item for item in report_row.get("details") or [] if isinstance(item, Mapping)]
    if details:
        _record_detail_outcomes(details, name, outcomes, active_by_id, name_to_id)
        return
    own_id = clean_text(report_row.get("sourceId"))
    _record_coverage_outcome(
        outcomes,
        active_by_id,
        own_id,
        report_row.get("status"),
        _row_exclusion_reason(report_row),
    )


def _coverage_report_outcomes(
    report_rows: Sequence[Mapping[str, Any]],
    active_by_id: Mapping[str, Any],
    name_to_id: Mapping[str, str],
) -> dict[str, tuple[str, str]]:
    outcomes: dict[str, tuple[str, str]] = {}
    static_rows: list[Mapping[str, Any]] = []
    other_rows: list[Mapping[str, Any]] = []
    for row in report_rows:
        if _is_static_coverage_row(row):
            static_rows.append(row)
        else:
            other_rows.append(row)
    # Top-level static rows are the active static source's own outcome. A fallback
    # lane (for example scrapy_static) can also report on the same source id; it
    # counts only when no static top-level row exists, such as a provider-migrated
    # static row fetched inside a provider family.
    for report_row in static_rows:
        _record_static_coverage_row(report_row, outcomes, active_by_id)
    for report_row in other_rows:
        _record_provider_coverage_row(report_row, outcomes, active_by_id, name_to_id)
    return outcomes


def _coverage_errored_family_adapters(
    report_rows: Sequence[Mapping[str, Any]],
) -> set[str]:
    """Adapters whose family report row failed without naming every board.

    When a provider family row errors, active boards that never got a detail row
    were attempted under that failed family; they must count as failed, not fall
    into the pre-filtered/unmapped bucket just because no detail survived.
    """
    adapters: set[str] = set()
    for row in report_rows:
        if _is_static_coverage_row(row):
            continue
        if clean_text(row.get("sourceId")):
            continue
        outcome = _coverage_outcome_for_status(row.get("status"), _row_exclusion_reason(row))
        if outcome is None or outcome[0] != "failed":
            continue
        adapter = clean_text(row.get("adapter")).lower()
        if adapter:
            adapters.add(adapter)
    return adapters


def _mark_missing_errored_family_rows_failed(
    active: list[dict[str, Any]],
    outcomes: dict[str, tuple[str, str]],
    errored_adapters: set[str],
) -> None:
    if not errored_adapters:
        return
    for row in active:
        source_id = clean_text(row.get("id"))
        if not source_id or source_id in outcomes:
            continue
        adapter = clean_text(row.get("adapter")).lower() or "static"
        if adapter in errored_adapters:
            outcomes[source_id] = ("failed", "")


def _coverage_missing_rows(
    active: list[dict[str, Any]],
    outcomes: Mapping[str, tuple[str, str]],
) -> list[Mapping[str, Any]]:
    missing: list[Mapping[str, Any]] = []
    for row in active:
        source_id = clean_text(row.get("id"))
        if source_id and source_id not in outcomes:
            missing.append(row)
    return missing


def _coverage_adapter_entry_ids(
    missing_rows: Sequence[Mapping[str, Any]],
    active: list[dict[str, Any]],
) -> tuple[dict[str, set[str]], set[str]]:
    missing_adapters = {clean_text(row.get("adapter")).lower() or "static" for row in missing_rows}
    entry_ids: dict[str, set[str]] = {}
    for adapter in missing_adapters:
        if adapter == "static":
            continue
        entries = registry_entries(
            adapter,
            enabled_only=True,
            studio_source_registry=active,
            redundant_static_rules=[],
        )
        entry_ids[adapter] = {
            clean_text(entry.get("id")) or clean_text(source_identity(dict(entry)))
            for entry in entries
        }
    return entry_ids, missing_adapters


def _static_coverage_ids(
    active: list[dict[str, Any]], redundant_static_rules: list[Any]
) -> set[str]:
    entries = registry_entries(
        "static",
        enabled_only=True,
        studio_source_registry=active,
        redundant_static_rules=redundant_static_rules,
    )
    return {
        clean_text(entry.get("id")) or clean_text(source_identity(dict(entry))) for entry in entries
    }


def _coverage_static_id_sets(
    active: list[dict[str, Any]], missing_adapters: set[str]
) -> tuple[set[str], set[str]]:
    if "static" not in missing_adapters:
        return set(), set()
    return (
        _static_coverage_ids(active, []),
        _static_coverage_ids(active, REDUNDANT_STATIC_IF_PROVIDER),
    )


def _coverage_identity_counts(
    active: list[dict[str, Any]],
) -> tuple[Counter[tuple[str, str]], Counter[tuple[str, str]]]:
    fingerprint_counts: Counter[tuple[str, str]] = Counter()
    identity_counts: Counter[tuple[str, str]] = Counter()
    for row in active:
        adapter = clean_text(row.get("adapter")).lower() or "static"
        fingerprint = clean_text(source_url_fingerprint(dict(row)))
        identity = clean_text(source_identity(dict(row)))
        if fingerprint:
            fingerprint_counts[(adapter, fingerprint)] += 1
        if identity:
            identity_counts[(adapter, identity)] += 1
    return fingerprint_counts, identity_counts


def _coverage_prefiltered_ids(
    missing_rows: Sequence[Mapping[str, Any]],
    active: list[dict[str, Any]],
    *,
    using_default_loaders: bool,
) -> tuple[set[str], dict[str, int]]:
    prefiltered_ids: set[str] = set()
    prefilter_reasons: dict[str, int] = {}
    if not missing_rows:
        return prefiltered_ids, prefilter_reasons
    adapter_entry_ids, missing_adapters = _coverage_adapter_entry_ids(missing_rows, active)
    static_ids_without_rules, static_ids_with_rules = _coverage_static_id_sets(
        active, missing_adapters
    )
    fingerprint_counts, identity_counts = _coverage_identity_counts(active)
    for row in missing_rows:
        source_id = clean_text(row.get("id"))
        reason = _coverage_prefilter_reason(
            row,
            static_ids_without_rules=static_ids_without_rules,
            static_ids_with_rules=static_ids_with_rules,
            adapter_entry_ids=adapter_entry_ids,
            fingerprint_counts=fingerprint_counts,
            identity_counts=identity_counts,
            using_default_loaders=using_default_loaders,
        )
        prefiltered_ids.add(source_id)
        prefilter_reasons[reason] = prefilter_reasons.get(reason, 0) + 1
    return prefiltered_ids, prefilter_reasons


def _coverage_by_adapter(
    active: list[dict[str, Any]],
    outcomes: Mapping[str, tuple[str, str]],
    prefiltered_ids: set[str],
) -> dict[str, dict[str, int]]:
    by_adapter: dict[str, dict[str, int]] = {}
    for row in active:
        adapter = clean_text(row.get("adapter")).lower() or "static"
        bucket = by_adapter.setdefault(
            adapter,
            {
                "active": 0,
                "fetchedOk": 0,
                "failed": 0,
                "skippedByPolicy": 0,
                "preFiltered": 0,
            },
        )
        bucket["active"] += 1
        source_id = clean_text(row.get("id"))
        outcome = outcomes.get(source_id)
        if outcome is not None:
            bucket[outcome[0]] += 1
        elif source_id in prefiltered_ids:
            bucket["preFiltered"] += 1
    return dict(sorted(by_adapter.items()))


def _coverage_bucket_counts(
    outcomes: Mapping[str, tuple[str, str]],
    active_by_id: Mapping[str, Any],
) -> tuple[dict[str, int], dict[str, int]]:
    counts = {"fetchedOk": 0, "failed": 0, "skippedByPolicy": 0}
    skip_reasons: dict[str, int] = {}
    for source_id, (bucket, group) in outcomes.items():
        if source_id not in active_by_id:
            continue
        counts[bucket] += 1
        if bucket == "skippedByPolicy":
            skip_reasons[group] = skip_reasons.get(group, 0) + 1
    return counts, skip_reasons


def _coverage_unaccounted_ids(
    active_by_id: Mapping[str, Any],
    outcomes: Mapping[str, tuple[str, str]],
    prefiltered_ids: set[str],
) -> list[str]:
    unaccounted: list[str] = []
    for source_id in active_by_id:
        if source_id not in outcomes and source_id not in prefiltered_ids:
            unaccounted.append(source_id)
    return sorted(unaccounted)


def build_source_coverage(
    active_rows: Sequence[Mapping[str, Any]],
    source_rows: Sequence[Mapping[str, Any]] | None,
    *,
    using_default_loaders: bool = True,
) -> dict[str, Any]:
    """Reconcile the active registry read view with one run's source report.

    Each active row lands in exactly one bucket: fetched ok, failed, skipped by
    policy (grouped by reason), or pre-filtered before a loader ran. Report rows
    that are not active registry rows are ignored in the reconciliation; existing
    top-level report counts stay untouched.
    """
    active = _coverage_active_rows(active_rows)
    active_by_id = _coverage_active_by_id(active)
    name_to_id = _coverage_name_to_id(active)
    report_rows = _coverage_report_rows(source_rows)
    outcomes = _coverage_report_outcomes(report_rows, active_by_id, name_to_id)
    _mark_missing_errored_family_rows_failed(
        active, outcomes, _coverage_errored_family_adapters(report_rows)
    )
    missing_rows = _coverage_missing_rows(active, outcomes)
    prefiltered_ids, prefilter_reasons = _coverage_prefiltered_ids(
        missing_rows, active, using_default_loaders=using_default_loaders
    )
    by_adapter = _coverage_by_adapter(active, outcomes, prefiltered_ids)
    counts, skip_reasons = _coverage_bucket_counts(outcomes, active_by_id)
    active_count = len(active_by_id)
    accounted = (
        counts["fetchedOk"] + counts["failed"] + counts["skippedByPolicy"] + len(prefiltered_ids)
    )
    unaccounted = _coverage_unaccounted_ids(active_by_id, outcomes, prefiltered_ids)
    return {
        "scope": "active_registry_read_view",
        "activeSourceCount": active_count,
        "fetchedOk": counts["fetchedOk"],
        "failed": counts["failed"],
        "skippedByPolicy": counts["skippedByPolicy"],
        "preFiltered": len(prefiltered_ids),
        "accountedSourceCount": accounted,
        "reconciled": accounted == active_count and not unaccounted,
        "skipReasons": dict(sorted(skip_reasons.items())),
        "preFilterReasons": dict(sorted(prefilter_reasons.items())),
        "byAdapter": dict(sorted(by_adapter.items())),
        **({"unaccountedSourceIds": unaccounted[:50]} if unaccounted else {}),
    }


def coverage_summary_fields(coverage: Mapping[str, Any]) -> dict[str, Any]:
    """Flat summary mirrors for readers that only load the summary projection."""
    return {
        "coverageScope": clean_text(coverage.get("scope")),
        "coverageActiveSourceCount": int(coverage.get("activeSourceCount") or 0),
        "coverageFetchedOk": int(coverage.get("fetchedOk") or 0),
        "coverageFailed": int(coverage.get("failed") or 0),
        "coverageSkippedByPolicy": int(coverage.get("skippedByPolicy") or 0),
        "coveragePreFiltered": int(coverage.get("preFiltered") or 0),
        "coverageReconciled": bool(coverage.get("reconciled")),
        "coverageSkipReasons": dict(coverage.get("skipReasons") or {}),
        "coveragePreFilterReasons": dict(coverage.get("preFilterReasons") or {}),
    }


def registry_retirement_summary_fields(retirement: Mapping[str, Any]) -> dict[str, Any]:
    """Flat summary mirrors for start-of-run and fetch-time retirements."""
    startup = retirement.get("startup")
    finalize = retirement.get("finalize")
    startup_counts = startup if isinstance(startup, Mapping) else {}
    finalize_counts = finalize if isinstance(finalize, Mapping) else retirement
    retired_ids = [
        clean_text(source_id)
        for source_id in retirement.get("retiredSourceIds") or []
        if clean_text(source_id)
    ]
    return {
        "registryRetiredSourceCount": int(retirement.get("retired") or 0),
        "registryRetiredSourceIds": retired_ids,
        "registryRetiredStartupCount": int(startup_counts.get("retired") or 0),
        "registryRetiredFinalizeCount": int(finalize_counts.get("retired") or 0),
    }
