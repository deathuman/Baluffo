"""Derived source-health triage contract for jobs fetch reports.

AI boundary owns: source-health contract rows, warning buckets, and triage normalization.
AI boundary implement in: this file for source-health contract output; source-state persistence stays in state_source_* leaves.
AI boundary search before contracts: bridge source health callers, fetch-report normalization, and source-health tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused source-health contract tests.
"""

from __future__ import annotations

from collections import Counter
from typing import Any

from src.jobs.common.numbers import _clamped_int
from src.jobs.text_utils import clean_text, norm_text
from src.shared.dead_listing import (
    DEAD_LISTING_HEALTH_REASON,
    dead_listing_health_fields,
    dead_listing_kept_count,
    is_dead_listing_page,
)
from src.shared.failure_class import is_retryable_source_row
from src.shared.json_shapes import as_json_object, json_object_rows
from src.shared.zero_extraction import is_zero_extraction_row, zero_extraction_reason

_LEGIT_EMPTY_ZERO_CLASSIFICATIONS = {"legit_empty", "no_openings"}
_LEGIT_EMPTY_FAILURE_BUCKETS = {"no_openings"}
_LEGIT_EMPTY_CLASSIFICATIONS = {
    "empty_confirmed",
    "no_openings",
    "ok_no_jobs",
    "gameprog_no_current_openings",
}
_TRIAGE_ROW_LIMIT = 10
# Adapters whose fetch fans out over many boards behind one report row, so a dead
# board is hidden behind a family that still reports success.
_MULTI_BOARD_PROVIDER_ADAPTERS = frozenset(
    {
        "ashby",
        "bamboohr",
        "breezy",
        "greenhouse",
        "jazzhr",
        "lever",
        "oracle_hcm",
        "personio",
        "phenom",
        "pinpoint",
        "recruitee",
        "smartrecruiters",
        "teamtailor",
        "workable",
        "workday",
    }
)


def _detail_status(row: dict[str, Any]) -> str:
    explicit = norm_text(row.get("detailStatus"))
    if explicit:
        return explicit
    for detail in json_object_rows(row.get("details")):
        status = norm_text(detail.get("status"))
        if status:
            return status
    return ""


def source_outcome_split(source_rows: Any) -> dict[str, int]:
    """Disjoint report buckets: hard errors, zero-kept sources, skipped/excluded."""
    hard = 0
    retryable_hard = 0
    zero_jobs_kept = 0
    skipped_or_excluded = 0
    for row in json_object_rows(source_rows):
        status = norm_text(row.get("status"))
        detail_status = _detail_status(row)
        kept_count = _clamped_int(row.get("keptCount"), 0, 0)
        if status == "excluded" or detail_status == "excluded":
            skipped_or_excluded += 1
            continue
        if detail_status == "error":
            hard += 1
            if is_retryable_source_row(row):
                retryable_hard += 1
            continue
        if status == "error" and detail_status == "ok" and kept_count == 0:
            # Honest detail-ok rows are zero-kept review rows, not hard errors.
            zero_jobs_kept += 1
            continue
        if status == "error":
            if not detail_status and kept_count == 0:
                zero_jobs_kept += 1
                continue
            hard += 1
            if is_retryable_source_row(row):
                retryable_hard += 1
            continue
        if kept_count == 0:
            zero_jobs_kept += 1
    return {
        "hardFailedSources": hard,
        "retryableHardFailedSources": retryable_hard,
        "zeroJobsKeptSources": zero_jobs_kept,
        "skippedOrExcludedSources": skipped_or_excluded,
    }


def _source_health_row(row: dict[str, Any]) -> dict[str, Any]:
    status = norm_text(row.get("status")) or "error"
    kept_count = _clamped_int(row.get("keptCount"), 0, 0)
    dead_listing = is_dead_listing_page(row)
    dead_listing_empty = dead_listing and dead_listing_kept_count(row) == 0
    if dead_listing_empty:
        status = "error"
    # Canonical counters only (alias collapse Phase 5): persisted state is
    # canonical-only (Phase 4), and the wire contract no longer carries the
    # legacy alias spellings (docs/DATA_CONTRACT.md §2.5).
    failure_count = _clamped_int(row.get("consecutiveFailures"), 0, 0)
    zero_job_streak = _clamped_int(row.get("consecutiveZeroKept"), 0, 0)
    last_success = clean_text(row.get("lastSuccessfulFetchAt")) or clean_text(
        row.get("lastSuccessAt")
    )
    last_seen = (
        clean_text(row.get("lastSeenInFetchAt"))
        or clean_text(row.get("lastCheckedAt"))
        or clean_text(row.get("lastRunAt"))
    )
    last_jobs_kept = _clamped_int(row.get("lastKeptCount"), 0, 0)
    health_score = _clamped_int(row.get("healthScore"), 100, 0)
    if status == "excluded":
        health = "unknown"
        reason = "excluded"
    elif dead_listing_empty:
        health = "broken"
        reason = DEAD_LISTING_HEALTH_REASON
    elif status == "error" or failure_count > 0:
        health = "broken"
        reason = "latest fetch failed"
    elif zero_job_streak >= 3:
        health = "broken"
        reason = "repeated zero-job fetches"
    elif kept_count > 0 or last_jobs_kept > 0:
        health = "healthy"
        reason = "last fetch kept jobs"
    elif status == "ok" or zero_job_streak > 0 or last_success or last_seen:
        health = "warning"
        reason = "latest fetch kept no jobs"
    else:
        health = "unknown"
        reason = "no fetch history"
    source_health = {
        "name": clean_text(row.get("name")),
        "adapter": clean_text(row.get("adapter")),
        "status": status,
        "keptCount": kept_count,
        "fetchedCount": _clamped_int(row.get("fetchedCount"), 0, 0),
        "durationMs": _clamped_int(row.get("durationMs"), 0, 0),
        "lastStatus": clean_text(row.get("lastStatus")),
        "lastRunAt": clean_text(row.get("lastRunAt")),
        "lastCheckedAt": clean_text(row.get("lastCheckedAt")),
        "lastSuccessAt": last_success,
        "lastSuccessfulFetchAt": last_success,
        "lastSeenInFetchAt": last_seen,
        "lastKeptCount": _clamped_int(
            row.get("lastKeptCount"), _clamped_int(row.get("keptCount"), 0, 0), 0
        ),
        "consecutiveFailures": failure_count,
        "consecutiveZeroKept": zero_job_streak,
        "healthScore": health_score,
        "health": norm_text(row.get("health")) or health,
        "healthReason": clean_text(row.get("healthReason")) or reason,
        "failureBucket": clean_text(row.get("failureBucket")),
        "failureClass": clean_text(row.get("failureClass")),
        "detailStatus": _detail_status(row),
        "classification": clean_text(row.get("classification")),
        "lastZeroExtractionAt": clean_text(row.get("lastZeroExtractionAt")),
        "lastZeroExtractionReason": clean_text(row.get("lastZeroExtractionReason")),
        "zeroExtractionCount": _clamped_int(row.get("zeroExtractionCount"), 0, 0),
        "zeroKeptClassification": clean_text(row.get("zeroKeptClassification")),
        "browserFallbackRecommended": bool(row.get("browserFallbackRecommended")),
        "browserFallbackAttempted": bool(row.get("browserFallbackAttempted")),
        "browserFallbackUsed": bool(row.get("browserFallbackUsed")),
        "browserFallbackAttemptError": clean_text(row.get("browserFallbackAttemptError")),
        # The lane cause recorded for this row's own attempt, so a triage row explains its
        # refusal instead of quoting "cooldown active" with no reason beside it.
        "browserFallbackLastError": clean_text(row.get("browserFallbackLastError")),
        "browserFallbackSkippedReason": clean_text(row.get("browserFallbackSkippedReason")),
        "error": clean_text(row.get("error")),
        "exclusionReason": clean_text(row.get("exclusionReason")),
        "coveredByProviderSourceId": clean_text(row.get("coveredByProviderSourceId")),
        "coveredByProviderAdapter": clean_text(row.get("coveredByProviderAdapter")),
        "providerCoverageStatus": clean_text(row.get("providerCoverageStatus")),
        "providerCoverageConsecutiveSuccesses": _clamped_int(
            row.get("providerCoverageConsecutiveSuccesses"), 0, 0
        ),
        "providerCoverageLatestKeptCount": _clamped_int(
            row.get("providerCoverageLatestKeptCount"), 0, 0
        ),
        "migrationSourceIdentity": clean_text(row.get("migrationSourceIdentity")),
    }
    source_health.update(dead_listing_health_fields(source_health))
    return source_health


def _breakdown_rows(counter: Counter[str], examples: dict[str, list[str]]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for key, count in counter.most_common(_TRIAGE_ROW_LIMIT):
        rows.append({"key": key, "count": int(count), "examples": list(examples.get(key) or [])})
    return rows


def _push_example(examples: dict[str, list[str]], key: str, name: str) -> None:
    if not key or not name:
        return
    bucket_examples = examples.setdefault(key, [])
    if name not in bucket_examples and len(bucket_examples) < 4:
        bucket_examples.append(name)


def _zero_kept_needs_review(row: dict[str, Any]) -> bool:
    if _clamped_int(row.get("keptCount"), 0, 0) != 0:
        return False
    if norm_text(row.get("status")) == "excluded":
        return False
    if norm_text(row.get("zeroKeptClassification")) in _LEGIT_EMPTY_ZERO_CLASSIFICATIONS:
        return False
    if norm_text(row.get("failureBucket")) in _LEGIT_EMPTY_FAILURE_BUCKETS:
        return False
    if norm_text(row.get("classification")) in _LEGIT_EMPTY_CLASSIFICATIONS:
        return False
    return True


def _browser_fallback_environment_blocked(row: dict[str, Any]) -> bool:
    return "environment blocked" in norm_text(row.get("browserFallbackAttemptError"))


def _provider_child_rows(source_rows: Any) -> list[dict[str, Any]]:
    """Provider boards inside multi-board families, as health rows.

    A family such as ``lever_sources`` fetches many boards behind one row, and
    its per-board results live in ``details``. Those children were never walked,
    so a board that had been deleted stayed invisible: the family reported
    ``status: ok`` and ``health: healthy`` because its other boards still
    returned jobs, and the dead board appeared only inside a prose ``error``
    string. Twelve boards were in that state, including ``Voodoo (Lever)`` after
    the studio moved to Ashby.

    Emitted under its own additive key rather than folded into
    ``sourcesNeedingAttention``, which would change the family counts that Admin
    and the ops surfaces already present.
    """
    children: list[dict[str, Any]] = []
    for raw in json_object_rows(source_rows):
        row = _source_health_row(raw)
        # Only multi-board provider families fan out this way; a `static_source`
        # row's `details` is one payload, not a board list, and counting it would
        # restate the parent's own failure as a child.
        if row["adapter"] not in _MULTI_BOARD_PROVIDER_ADAPTERS:
            continue
        for child in json_object_rows(raw.get("details")):
            child_row = _source_health_row(child)
            child_row["family"] = row["name"]
            children.append(child_row)
    return children


def derive_source_health(source_rows: Any) -> dict[str, Any]:
    # contracts_fetch_report imports this module for report normalization, so
    # resolve the shared counter lazily; summary and sourceHealth then bucket
    # the same statuses with one implementation.
    from src.jobs.common.contracts_fetch_report import (
        count_skipped_sources,
        count_source_statuses,
    )

    raw_rows = json_object_rows(source_rows)
    rows = [_source_health_row(row) for row in raw_rows]
    status_counts = count_source_statuses(rows)
    # Read `details` off the raw payload: _source_health_row keeps only the
    # contract fields, so a derived row no longer carries its children.
    child_rows = _provider_child_rows(source_rows)
    excluded_rows = [row for row in rows if row["status"] == "excluded"]
    dynamic_redundant_rows = [
        row for row in excluded_rows if row["exclusionReason"] == "dynamic_redundant_provider"
    ]
    zero_kept_rows = [row for row in rows if row["keptCount"] == 0 and row["status"] != "excluded"]
    # Classify against the raw rows: _source_health_row drops httpStatus and
    # details, which are exactly what prove a fetch failed rather than returned empty.
    zero_extraction_pairs = [
        (raw, row) for raw, row in zip(raw_rows, rows, strict=True) if is_zero_extraction_row(raw)
    ]
    zero_extraction_rows = [row for _, row in zero_extraction_pairs]
    zero_extraction_reasons = Counter(
        zero_extraction_reason(raw) for raw, _ in zero_extraction_pairs
    )
    zero_extraction_failed_rows = [row for row in zero_extraction_rows if row["status"] == "error"]
    zero_review_rows = [row for row in zero_kept_rows if _zero_kept_needs_review(row)]
    zero_review_nonfailed_rows = [row for row in zero_review_rows if row["status"] != "error"]
    browser_rows = [row for row in rows if row["browserFallbackRecommended"]]
    browser_attempted_rows = [row for row in rows if row["browserFallbackAttempted"]]
    browser_failed_rows = [
        row
        for row in browser_attempted_rows
        if row["status"] == "error"
        and not row["browserFallbackUsed"]
        and row["detailStatus"] != "ok"
    ]
    browser_environment_blocked_rows = [
        row for row in browser_attempted_rows if _browser_fallback_environment_blocked(row)
    ]

    failure_counts: Counter[str] = Counter()
    failure_examples: dict[str, list[str]] = {}
    classification_counts: Counter[str] = Counter()
    classification_examples: dict[str, list[str]] = {}
    attention_rows: list[dict[str, Any]] = []

    child_attention_rows = [
        row for row in child_rows if row["status"] == "error" or _zero_kept_needs_review(row)
    ]
    child_attention_rows.sort(
        key=lambda row: (
            row["status"] != "error",
            not _zero_kept_needs_review(row),
            -int(row["durationMs"]),
            clean_text(row.get("name")),
        )
    )

    # Buckets span children as well as top-level rows, so a dead board's bucket
    # shows up in the breakdown. sourcesNeedingAttention deliberately does NOT:
    # it is the family-level triage list Admin presents, and a child there would
    # misreport a healthy family as failing. Children get their own key.
    for row in [*rows, *child_rows]:
        name = clean_text(row.get("name"))
        failure_bucket = clean_text(row.get("failureBucket"))
        classification = clean_text(row.get("classification"))
        if failure_bucket:
            failure_counts[failure_bucket] += 1
            _push_example(failure_examples, failure_bucket, name)
        if classification:
            classification_counts[classification] += 1
            _push_example(classification_examples, classification, name)

    for row in rows:
        if (
            row["status"] == "error"
            or row["browserFallbackRecommended"]
            or _zero_kept_needs_review(row)
        ):
            attention_rows.append(row)

    attention_rows.sort(
        key=lambda row: (
            row["status"] != "error",
            not bool(row["browserFallbackRecommended"]),
            not _zero_kept_needs_review(row),
            -int(row["durationMs"]),
            clean_text(row.get("name")),
        )
    )

    outcome_split = source_outcome_split(raw_rows)
    return {
        "totalSources": status_counts["sourceCount"],
        "okSources": status_counts["successfulSources"],
        "failedSources": status_counts["failedSources"],
        **outcome_split,
        "fetchFailedSources": max(
            0, status_counts["failedSources"] - len(zero_extraction_failed_rows)
        ),
        "zeroExtractionSources": len(zero_extraction_rows),
        "zeroExtractionByReason": dict(sorted(zero_extraction_reasons.items())),
        "excludedSources": status_counts["excludedSources"],
        "skippedSources": count_skipped_sources(excluded_rows),
        "dynamicRedundantStaticSources": len(dynamic_redundant_rows),
        "zeroKeptSources": len(zero_kept_rows),
        "zeroKeptNeedsReviewSources": len(zero_review_rows),
        "zeroKeptNeedsReviewNonFailedSources": len(zero_review_nonfailed_rows),
        "browserFallbackRecommendedSources": len(browser_rows),
        "browserFallbackAttemptedSources": len(browser_attempted_rows),
        "browserFallbackFailedSources": len(browser_failed_rows),
        "browserFallbackEnvironmentBlockedSources": len(browser_environment_blocked_rows),
        "sourcesNeedingAttention": attention_rows[:_TRIAGE_ROW_LIMIT],
        "zeroKeptNeedsReview": sorted(
            zero_review_rows,
            key=lambda row: (-int(row["durationMs"]), clean_text(row.get("name"))),
        )[:_TRIAGE_ROW_LIMIT],
        "browserFallbackRecommended": sorted(
            browser_rows,
            key=lambda row: (-int(row["durationMs"]), clean_text(row.get("name"))),
        )[:_TRIAGE_ROW_LIMIT],
        "dynamicRedundantStatic": sorted(
            dynamic_redundant_rows,
            key=lambda row: clean_text(row.get("name")),
        )[:_TRIAGE_ROW_LIMIT],
        "slowestSources": sorted(
            [row for row in rows if int(row["durationMs"]) > 0],
            key=lambda row: (-int(row["durationMs"]), clean_text(row.get("name"))),
        )[:_TRIAGE_ROW_LIMIT],
        "topProductiveSources": sorted(
            [row for row in rows if int(row["keptCount"]) > 0],
            key=lambda row: (
                -int(row["keptCount"]),
                -int(row["durationMs"]),
                clean_text(row.get("name")),
            ),
        )[:_TRIAGE_ROW_LIMIT],
        "topFailureBuckets": _breakdown_rows(failure_counts, failure_examples),
        "topClassifications": _breakdown_rows(classification_counts, classification_examples),
        "providerChildFailures": child_attention_rows[:_TRIAGE_ROW_LIMIT],
        "providerChildFailureCount": len(child_attention_rows),
    }


def normalize_source_health_payload(payload: Any, source_rows: Any) -> dict[str, Any]:
    derived = derive_source_health(source_rows)
    src = as_json_object(payload)
    if not src:
        return derived
    normalized = dict(derived)
    for key in (
        "totalSources",
        "okSources",
        "failedSources",
        "hardFailedSources",
        "retryableHardFailedSources",
        "zeroJobsKeptSources",
        "skippedOrExcludedSources",
        "excludedSources",
        "skippedSources",
        "dynamicRedundantStaticSources",
        "zeroExtractionSources",
        "fetchFailedSources",
        "zeroKeptSources",
        "zeroKeptNeedsReviewSources",
        "zeroKeptNeedsReviewNonFailedSources",
        "browserFallbackRecommendedSources",
        "browserFallbackAttemptedSources",
        "browserFallbackFailedSources",
        "browserFallbackEnvironmentBlockedSources",
        "providerChildFailureCount",
    ):
        normalized[key] = _clamped_int(src.get(key), normalized[key], 0)
    for key in (
        "sourcesNeedingAttention",
        "zeroKeptNeedsReview",
        "browserFallbackRecommended",
        "dynamicRedundantStatic",
        "slowestSources",
        "topProductiveSources",
        "providerChildFailures",
    ):
        if key not in src:
            continue
        payload_rows = json_object_rows(src.get(key))
        normalized[key] = [_source_health_row(row) for row in payload_rows[:_TRIAGE_ROW_LIMIT]]
    reasons_raw = src.get("zeroExtractionByReason")
    if isinstance(reasons_raw, dict):
        normalized["zeroExtractionByReason"] = {
            clean_text(key): _clamped_int(value, 0, 0)
            for key, value in reasons_raw.items()
            if clean_text(key)
        }
    for key in ("topFailureBuckets", "topClassifications"):
        if key not in src:
            continue
        payload_rows = json_object_rows(src.get(key))
        normalized[key] = [
            {
                "key": clean_text(row.get("key")),
                "count": _clamped_int(row.get("count"), 0, 0),
                "examples": [
                    clean_text(item) for item in (row.get("examples") or []) if clean_text(item)
                ]
                if isinstance(row.get("examples"), list)
                else [],
            }
            for row in payload_rows[:_TRIAGE_ROW_LIMIT]
            if clean_text(row.get("key"))
        ]
    return normalized
