"""Source-state record persistence helpers.

AI boundary owns: source-state record loading, normalization, archival, and source runtime rows.
AI boundary implement in: this file for persisted source-state records; health/report contract derivation stays in contracts/reporting leaves.
AI boundary search before contracts: pipeline source results, source-state contracts, and source evidence tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused source-state record tests.
"""

from __future__ import annotations

import hashlib
import json
from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from src.contracts import SCHEMA_VERSION
from src.jobs.browser_fallback import (
    BROWSER_FALLBACK_STATE_KEY,
    BrowserFallbackCircuitBreaker,
)
from src.jobs.common.datetime_utils import parse_datetime
from src.jobs.common.numbers import _clamped_int
from src.jobs.common.registry import _migration_adapter_for_host
from src.jobs.interfaces import SourceLoader
from src.jobs.text_utils import clean_text, norm_text, normalize_url
from src.jobs_fetcher_registry import EXCLUDED_DEFAULT_SOURCES, SOURCE_REPORT_META
from src.pipeline_io import write_atomic_if_changed, write_text_if_changed
from src.shared.json_io import read_json_object
from src.shared.json_shapes import as_json_list, as_json_object, json_object_rows
from src.shared.provider_board_adapters import is_board_level_provider_adapter
from src.shared.source_counter_aliases import fill_canonical_counters, read_counter
from src.shared.utils import now_iso
from src.shared.zero_extraction import ZERO_EXTRACTION

from . import state_incremental as _state_incremental
from .common import url as common_url

PROVIDER_COVERAGE_ADAPTERS = frozenset(
    {
        "greenhouse",
        "lever",
        "ashby",
        "smartrecruiters",
        "workable",
        "recruitee",
        "pinpoint",
        "teamtailor",
        "bamboohr",
        "workday",
        "personio",
        "breezy",
        "jazzhr",
        "dover",
    }
)


def structured_duplicate_rate(value: Any) -> float:
    try:
        return max(0.0, min(1.0, float(value)))
    except (TypeError, ValueError):
        return 0.0


def normalized_google_sheets_redirect_cache(value: Any) -> dict[str, str]:
    if not isinstance(value, dict) or not value:
        return {}
    out: dict[str, str] = {}
    for raw_key, raw_value in value.items():
        key = clean_text(raw_key)
        resolved = normalize_url(raw_value)
        if not key or not resolved or not common_url.is_supported_redirect_url(key):
            continue
        out[key] = resolved
    return out


# S6 (Big Moxi 2026-09-12): rendered-empty confirmations from the
# browser-fallback lane persist as a bounded timestamp list; two distinct
# stamps with no successful extraction in between are guard emptiness
# evidence (two_rendered_empty_confirmations).
_MAX_RENDERED_EMPTY_CONFIRMATIONS = 8


def normalized_rendered_empty_confirmations(value: Any) -> list[str]:
    if not isinstance(value, list):
        return []
    out = [clean_text(item) for item in value]
    return [text for text in out if text][-_MAX_RENDERED_EMPTY_CONFIRMATIONS:]


# Conditional GET for multi-page static boards keeps one validator per configured
# listing page: page 1's 304 says nothing about the pages behind it. The map is
# bounded so a registry row with an outsized pages list cannot bloat state.
_MAX_HTTP_PAGE_VALIDATORS = 24


def normalized_http_page_validators(value: Any) -> dict[str, dict[str, str]]:
    """Keep only listing pages that still publish a validator."""
    if not isinstance(value, dict):
        return {}
    out: dict[str, dict[str, str]] = {}
    for raw_url, raw_tags in list(value.items())[:_MAX_HTTP_PAGE_VALIDATORS]:
        url = clean_text(raw_url)
        if not url or not isinstance(raw_tags, dict):
            continue
        etag = clean_text(raw_tags.get("etag"))
        last_modified = clean_text(raw_tags.get("lastModified"))
        if etag or last_modified:
            out[url] = {"etag": etag, "lastModified": last_modified}
    return out


def structured_source_host(source_row: dict[str, Any]) -> str:
    pages = source_row.get("pages") if isinstance(source_row.get("pages"), list) else []
    url = clean_text(source_row.get("listing_url")) or (clean_text(pages[0]) if pages else "")
    if not url:
        return ""
    try:
        host = (urlparse(url).netloc or "").strip().lower()
    except ValueError:
        return ""
    return host[4:] if host.startswith("www.") else host


def structured_migration_target(source_row: dict[str, Any]) -> str:
    return _migration_adapter_for_host(structured_source_host(source_row))


def should_skip_static_source_for_structured_migration(
    source_name: str,
    source_row: dict[str, Any],
    source_state_rows: dict[str, dict[str, Any]] | None,
) -> bool:
    target = structured_migration_target(source_row)
    if target not in {"bamboohr", "workday"}:
        return False
    entry = (
        (source_state_rows or {}).get(clean_text(source_name))
        if isinstance(source_state_rows, dict)
        else {}
    )
    if not isinstance(entry, dict):
        return False
    if clean_text(entry.get("structuredMigrationPromotedAt")):
        return True
    return int(entry.get("structuredMigrationHealthyRunCount") or 0) >= 3


def apply_structured_migration_state(
    entry: dict[str, Any],
    *,
    report: dict[str, Any],
    finished_at: str,
    prior_state: dict[str, Any],
) -> None:
    adapter = clean_text(report.get("adapter"))
    if adapter not in {"bamboohr", "workday"} or entry["lastStatus"] == "excluded":
        return
    entry["structuredMigrationTargetAdapter"] = adapter
    if not clean_text(entry.get("structuredMigrationBaselineCapturedAt")):
        entry["structuredMigrationBaselineCapturedAt"] = finished_at
        entry["structuredMigrationBaselineDurationMs"] = prior_state["lastDurationMs"]
        entry["structuredMigrationBaselineStatus"] = prior_state["lastStatus"]
        entry["structuredMigrationBaselineError"] = prior_state["lastError"]
        entry["structuredMigrationBaselineFailureBucket"] = prior_state["lastFailureBucket"]
        entry["structuredMigrationBaselineKeptCount"] = prior_state["lastKeptCount"]
    entry["structuredMigrationShadowRunCount"] = (
        int(entry.get("structuredMigrationShadowRunCount") or 0) + 1
    )
    current_duplicate_rate = structured_duplicate_rate(report.get("duplicateRate"))
    previous_duplicate_rate = structured_duplicate_rate(
        entry.get("structuredMigrationLastDuplicateRate")
    )
    entry["structuredMigrationLastDuplicateRate"] = current_duplicate_rate
    entry["structuredMigrationLastKeptCount"] = entry["lastKeptCount"]
    healthy_run = (
        entry["lastStatus"] == "ok"
        and entry["lastKeptCount"] > 0
        and current_duplicate_rate <= (previous_duplicate_rate + 0.01)
    )
    if healthy_run:
        healthy_count = int(entry.get("structuredMigrationHealthyRunCount") or 0) + 1
        entry["structuredMigrationHealthyRunCount"] = healthy_count
        entry.pop("structuredMigrationDemotedAt", None)
        if healthy_count >= 3 and not clean_text(entry.get("structuredMigrationPromotedAt")):
            entry["structuredMigrationPromotedAt"] = finished_at
        return
    if clean_text(entry.get("structuredMigrationPromotedAt")):
        entry["structuredMigrationDemotedAt"] = finished_at
    entry["structuredMigrationHealthyRunCount"] = 0
    entry.pop("structuredMigrationPromotedAt", None)


def apply_browser_escalation_state(
    entry: dict[str, Any],
    *,
    report: dict[str, Any],
    finished_at: str,
    circuit_breaker_cooldown_minutes: int,
) -> None:
    browser_eligible = bool(report.get("browserEscalationEligible"))
    browser_enabled = bool(report.get("browserEscalationEnabled"))
    browser_reason = clean_text(report.get("browserEscalationEligibilityReason"))
    if browser_eligible:
        entry["browserEscalationEligible"] = True
        entry["browserEscalationEligibleAt"] = finished_at
        if browser_reason:
            entry["browserEscalationEligibilityReason"] = browser_reason
    elif entry.get("browserEscalationEligible"):
        entry.pop("browserEscalationEligible", None)
        entry.pop("browserEscalationEligibleAt", None)
        entry.pop("browserEscalationEligibilityReason", None)

    if not browser_enabled:
        return
    attempt_fingerprint = clean_text(report.get("sourceFingerprint")) or clean_text(
        entry.get("lastFingerprint")
    )
    attempt_listing_fingerprint = clean_text(report.get("listingFingerprint")) or clean_text(
        entry.get("lastListingFingerprint")
    )
    entry["browserEscalationLastAttemptAt"] = finished_at
    if attempt_fingerprint:
        entry["browserEscalationLastAttemptFingerprint"] = attempt_fingerprint
    if attempt_listing_fingerprint:
        entry["browserEscalationLastAttemptListingFingerprint"] = attempt_listing_fingerprint
    if entry["lastStatus"] == "ok" and entry["lastKeptCount"] > 0:
        entry["browserEscalationLastSuccessAt"] = finished_at
        entry["browserEscalationFailureCount"] = 0
        for key in (
            "browserEscalationLastFailureAt",
            "browserEscalationLastError",
            "browserEscalationQuarantinedUntilAt",
            "browserEscalationEligible",
            "browserEscalationEligibleAt",
            "browserEscalationEligibilityReason",
        ):
            entry.pop(key, None)
        return
    entry["browserEscalationFailureCount"] = (
        int(entry.get("browserEscalationFailureCount") or 0) + 1
    )
    entry["browserEscalationLastFailureAt"] = finished_at
    entry["browserEscalationLastError"] = clean_text(report.get("error"))
    if circuit_breaker_cooldown_minutes > 0:
        entry["browserEscalationQuarantinedUntilAt"] = (
            datetime.now(UTC) + timedelta(minutes=circuit_breaker_cooldown_minutes)
        ).isoformat()


def browser_fallback_state_row(
    source_state_rows: dict[str, dict[str, Any]] | None,
) -> dict[str, Any]:
    if not isinstance(source_state_rows, dict):
        return {}
    entry = source_state_rows.get(BROWSER_FALLBACK_STATE_KEY)
    return dict(entry) if isinstance(entry, dict) else {}


def build_browser_fallback_circuit_breaker(
    source_state_rows: dict[str, dict[str, Any]] | None,
    *,
    cooldown_minutes: int,
) -> BrowserFallbackCircuitBreaker:
    return BrowserFallbackCircuitBreaker.from_state(
        source_state_rows, cooldown_minutes=cooldown_minutes
    )


def set_browser_fallback_state(
    source_state_rows: dict[str, dict[str, Any]],
    browser_state: dict[str, Any],
) -> None:
    if not isinstance(source_state_rows, dict):
        return
    row = dict(browser_state or {})
    if row:
        source_state_rows[BROWSER_FALLBACK_STATE_KEY] = row
    else:
        source_state_rows.pop(BROWSER_FALLBACK_STATE_KEY, None)


def _source_health_text(*values: Any) -> str:
    for value in values:
        text = clean_text(value)
        if text:
            return text
    return ""


def _source_health_int(*values: Any) -> int:
    for value in values:
        if value is None:
            continue
        if isinstance(value, str) and not value.strip():
            continue
        return _clamped_int(value, 0, 0)
    return 0


def derive_source_health_fields(row: dict[str, Any]) -> dict[str, Any]:
    src = as_json_object(row)
    last_status = norm_text(src.get("lastStatus")) or norm_text(src.get("status")) or ""
    if last_status == "active":
        last_status = "ok"
    last_success = _source_health_text(src.get("lastSuccessfulFetchAt"), src.get("lastSuccessAt"))
    last_seen = _source_health_text(
        src.get("lastSeenInFetchAt"), src.get("lastCheckedAt"), src.get("lastRunAt")
    )
    last_run_at = _source_health_text(
        src.get("lastRunAt"), src.get("lastCheckedAt"), src.get("lastSeenInFetchAt")
    )
    last_zero_extraction = _source_health_text(src.get("lastZeroExtractionAt"))
    # Canonical-first via the shared policy leaf (Phase 1 of the counter
    # collapse, docs/DATA_CONTRACT.md §2.5): the
    # maintained fields (lastKeptCount, consecutiveZeroKept,
    # consecutiveFailures) are updated fresh each run by the
    # apply_*_source_state appliers, while the legacy aliases (lastJobsKept,
    # zeroJobStreak, failureCount) only exist because this derive wrote them
    # back. Reading aliases first let a stale alias override the fresh counter
    # forever (self-perpetuating split brain: healthy rows labeled
    # warning/broken).
    last_jobs_kept = _source_health_int(
        read_counter(src, "lastKeptCount"),
    )
    failure_count = _source_health_int(
        read_counter(src, "consecutiveFailures"),
    )
    zero_job_streak = _source_health_int(
        read_counter(src, "consecutiveZeroKept"),
    )
    health_score = _clamped_int(src.get("healthScore"), 0, 100)
    if last_status == "excluded":
        health = "unknown"
        reason = "excluded"
    elif last_status == "error" or failure_count > 0:
        health = "broken"
        reason = "latest fetch failed"
    elif zero_job_streak >= 3:
        health = "broken"
        reason = "repeated zero-job fetches"
    elif last_jobs_kept > 0:
        health = "healthy"
        reason = "last fetch kept jobs"
    elif last_zero_extraction and last_zero_extraction == last_run_at:
        health = "warning"
        reason = "latest fetch extracted zero jobs"
    elif last_success or last_seen or last_status == "ok" or zero_job_streak > 0:
        health = "warning"
        reason = "latest fetch kept no jobs"
    else:
        health = "unknown"
        reason = "no fetch history"
    # Phase 4 of the counter collapse (single-writer at the derive): the
    # returned payload carries ONLY canonical counter keys — aliases are no
    # longer written back into persisted state. The state normalizer heals
    # legacy alias-only rows on load via fill_canonical_counters, and the
    # bridge wire contract is canonical-only since Phase 5.
    return {
        "healthScore": health_score,
        "lastStatus": last_status,
        "lastRunAt": last_run_at,
        "lastCheckedAt": last_seen,
        "lastSuccessAt": last_success,
        "lastSuccessfulFetchAt": last_success,
        "lastSeenInFetchAt": last_seen,
        "lastKeptCount": last_jobs_kept,
        "consecutiveFailures": failure_count,
        "consecutiveZeroKept": zero_job_streak,
        "lastZeroExtractionAt": last_zero_extraction,
        "lastZeroExtractionReason": _source_health_text(src.get("lastZeroExtractionReason")),
        "zeroExtractionCount": _source_health_int(read_counter(src, "zeroExtractionCount")),
        "health": health,
        "healthReason": reason,
    }


def source_rows_fingerprint(rows: Sequence[Mapping[str, Any]]) -> str:
    keys = []
    for row in rows:
        link = normalize_url(row.get("jobLink"))
        source_job_id = clean_text(row.get("sourceJobId"))
        title = norm_text(row.get("title"))
        keys.append(f"{source_job_id}|{link}|{title}")
    keys.sort()
    return hashlib.sha1("\n".join(keys).encode("utf-8")).hexdigest()


def normalize_source_state_payload(
    payload: dict[str, Any], *, updated_at: str = ""
) -> dict[str, Any]:
    src = as_json_object(payload)
    rows = as_json_object(src.get("sources"))
    out_rows: dict[str, dict[str, Any]] = {}
    for raw_name, raw_entry in rows.items():
        name = clean_text(raw_name)
        entry_src = as_json_object(raw_entry)
        if not name or not entry_src:
            continue
        # Phase 2/4 heal (counter collapse): legacy rows that store counters
        # only under alias names gain the canonical counters here — BEFORE the
        # whitelist below coerces them. An absent canonical coerces to 0, so a
        # post-whitelist heal would arrive too late and silently zero legacy
        # rows (the vacuous Phase-2 defect caught in the Phase-4 live
        # acceptance audit, 2026-09-09). Copy first: never mutate the caller's
        # payload. Persistence must never re-add alias keys.
        entry_src = dict(entry_src)
        fill_canonical_counters(entry_src)
        entry = {
            "lastRunAt": clean_text(entry_src.get("lastRunAt")),
            "lastCheckedAt": clean_text(entry_src.get("lastCheckedAt")),
            "lastStatus": clean_text(entry_src.get("lastStatus")),
            "lastDurationMs": _clamped_int(entry_src.get("lastDurationMs"), 0, 0),
            "lastFetchedCount": _clamped_int(entry_src.get("lastFetchedCount"), 0, 0),
            "lastKeptCount": _clamped_int(entry_src.get("lastKeptCount"), 0, 0),
            "lastJobsFound": _clamped_int(entry_src.get("lastJobsFound"), 0, 0),
            "lastCandidateLinksFound": _clamped_int(entry_src.get("lastCandidateLinksFound"), 0, 0),
            "lastDetailPagesVisited": _clamped_int(entry_src.get("lastDetailPagesVisited"), 0, 0),
            "lastDetailYieldPct": _clamped_int(entry_src.get("lastDetailYieldPct"), 0, 0),
            "lastRedirectCandidates": _clamped_int(entry_src.get("lastRedirectCandidates"), 0, 0),
            "lastRedirectResolved": _clamped_int(entry_src.get("lastRedirectResolved"), 0, 0),
            "lastRedirectCacheHits": _clamped_int(entry_src.get("lastRedirectCacheHits"), 0, 0),
            "googleSheetsRedirectCache": normalized_google_sheets_redirect_cache(
                entry_src.get("googleSheetsRedirectCache")
            ),
            "lastAdapter": clean_text(entry_src.get("lastAdapter")),
            "sourceId": clean_text(entry_src.get("sourceId")),
            "sourceIdentity": clean_text(entry_src.get("sourceIdentity")),
            "listingUrl": clean_text(entry_src.get("listingUrl")),
            "sourceUrl": clean_text(entry_src.get("sourceUrl")),
            "lastSuccessAt": clean_text(entry_src.get("lastSuccessAt")),
            "lastNonEmptyAt": clean_text(entry_src.get("lastNonEmptyAt")),
            "renderedEmptyConfirmationsAt": normalized_rendered_empty_confirmations(
                entry_src.get("renderedEmptyConfirmationsAt")
            ),
            "lastFingerprint": clean_text(entry_src.get("lastFingerprint")),
            "lastListingFingerprint": clean_text(entry_src.get("lastListingFingerprint")),
            "lastListingCheckedAt": clean_text(entry_src.get("lastListingCheckedAt")),
            "lastHttpEtag": clean_text(entry_src.get("lastHttpEtag")),
            "lastHttpLastModified": clean_text(entry_src.get("lastHttpLastModified")),
            # The endpoint those validators belong to. Kept beside them so a board
            # whose api_url moves (US -> EU Greenhouse host) cannot be asked with
            # the previous endpoint's tag.
            "lastFetchUrl": normalize_url(entry_src.get("lastFetchUrl")),
            "lastHttpPageValidators": normalized_http_page_validators(
                entry_src.get("lastHttpPageValidators")
            ),
            "lastHttpPageSeedAt": clean_text(entry_src.get("lastHttpPageSeedAt")),
            "lastHttpProbeEchoAt": clean_text(entry_src.get("lastHttpProbeEchoAt")),
            "lastHttpProbeIgnoredAt": clean_text(entry_src.get("lastHttpProbeIgnoredAt")),
            "lastHttpProbeUnstableAt": clean_text(entry_src.get("lastHttpProbeUnstableAt")),
            "lastHttpStatus": _clamped_int(entry_src.get("lastHttpStatus"), 0, 0),
            "nextEligibleCheckAt": clean_text(entry_src.get("nextEligibleCheckAt")),
            "cacheDecision": clean_text(entry_src.get("cacheDecision")),
            "cacheDecisionReason": clean_text(entry_src.get("cacheDecisionReason")),
            "browserEscalationEligible": bool(entry_src.get("browserEscalationEligible")),
            "browserEscalationEligibleAt": clean_text(entry_src.get("browserEscalationEligibleAt")),
            "browserEscalationEligibilityReason": clean_text(
                entry_src.get("browserEscalationEligibilityReason")
            ),
            "browserEscalationLastAttemptAt": clean_text(
                entry_src.get("browserEscalationLastAttemptAt")
            ),
            "browserEscalationLastAttemptFingerprint": clean_text(
                entry_src.get("browserEscalationLastAttemptFingerprint")
            ),
            "browserEscalationLastAttemptListingFingerprint": clean_text(
                entry_src.get("browserEscalationLastAttemptListingFingerprint")
            ),
            "browserEscalationLastSuccessAt": clean_text(
                entry_src.get("browserEscalationLastSuccessAt")
            ),
            "browserEscalationLastFailureAt": clean_text(
                entry_src.get("browserEscalationLastFailureAt")
            ),
            "browserEscalationLastError": clean_text(entry_src.get("browserEscalationLastError")),
            "browserEscalationFailureCount": _clamped_int(
                entry_src.get("browserEscalationFailureCount"), 0, 0
            ),
            "browserEscalationQuarantinedUntilAt": clean_text(
                entry_src.get("browserEscalationQuarantinedUntilAt")
            ),
            "consecutiveFailures": _clamped_int(entry_src.get("consecutiveFailures"), 0, 0),
            "consecutiveZeroKept": _clamped_int(entry_src.get("consecutiveZeroKept"), 0, 0),
            "quarantinedUntilAt": clean_text(entry_src.get("quarantinedUntilAt")),
            "lastFailureAt": clean_text(entry_src.get("lastFailureAt")),
            "lastError": clean_text(entry_src.get("lastError")),
            "lastZeroExtractionAt": clean_text(entry_src.get("lastZeroExtractionAt")),
            "lastZeroExtractionReason": clean_text(entry_src.get("lastZeroExtractionReason")),
            "zeroExtractionCount": _clamped_int(entry_src.get("zeroExtractionCount"), 0, 0),
            "healthScore": _clamped_int(entry_src.get("healthScore"), 0, 100),
            "lastFailureBucket": clean_text(entry_src.get("lastFailureBucket")),
            "structuredMigrationTargetAdapter": clean_text(
                entry_src.get("structuredMigrationTargetAdapter")
            ),
            "structuredMigrationBaselineCapturedAt": clean_text(
                entry_src.get("structuredMigrationBaselineCapturedAt")
            ),
            "structuredMigrationBaselineDurationMs": _clamped_int(
                entry_src.get("structuredMigrationBaselineDurationMs"), 0, 0
            ),
            "structuredMigrationBaselineStatus": clean_text(
                entry_src.get("structuredMigrationBaselineStatus")
            ),
            "structuredMigrationBaselineError": clean_text(
                entry_src.get("structuredMigrationBaselineError")
            ),
            "structuredMigrationBaselineFailureBucket": clean_text(
                entry_src.get("structuredMigrationBaselineFailureBucket")
            ),
            "structuredMigrationBaselineKeptCount": _clamped_int(
                entry_src.get("structuredMigrationBaselineKeptCount"), 0, 0
            ),
            "structuredMigrationShadowRunCount": _clamped_int(
                entry_src.get("structuredMigrationShadowRunCount"), 0, 0
            ),
            "structuredMigrationHealthyRunCount": _clamped_int(
                entry_src.get("structuredMigrationHealthyRunCount"), 0, 0
            ),
            "structuredMigrationPromotedAt": clean_text(
                entry_src.get("structuredMigrationPromotedAt")
            ),
            "structuredMigrationDemotedAt": clean_text(
                entry_src.get("structuredMigrationDemotedAt")
            ),
            "structuredMigrationLastDuplicateRate": float(
                entry_src.get("structuredMigrationLastDuplicateRate") or 0.0
            ),
            "structuredMigrationLastKeptCount": _clamped_int(
                entry_src.get("structuredMigrationLastKeptCount"), 0, 0
            ),
            "providerCoverageStatus": clean_text(entry_src.get("providerCoverageStatus")),
            "providerReplacementReadiness": clean_text(
                entry_src.get("providerReplacementReadiness")
            ),
            "providerCoverageFirstSuccessAt": clean_text(
                entry_src.get("providerCoverageFirstSuccessAt")
            ),
            "providerCoverageLastSuccessAt": clean_text(
                entry_src.get("providerCoverageLastSuccessAt")
            ),
            "providerCoverageSuccessCount": _clamped_int(
                entry_src.get("providerCoverageSuccessCount"), 0, 0
            ),
            "providerCoverageConsecutiveSuccesses": _clamped_int(
                entry_src.get("providerCoverageConsecutiveSuccesses"), 0, 0
            ),
            "providerCoverageConsecutiveFailures": _clamped_int(
                entry_src.get("providerCoverageConsecutiveFailures"), 0, 0
            ),
            "providerCoverageLatestKeptCount": _clamped_int(
                entry_src.get("providerCoverageLatestKeptCount"), 0, 0
            ),
            "providerCoverageLatestError": clean_text(entry_src.get("providerCoverageLatestError")),
            "providerCoverageSourceBundleOverlapCount": _clamped_int(
                entry_src.get("providerCoverageSourceBundleOverlapCount"), 0, 0
            ),
            "migrationSourceIdentity": clean_text(entry_src.get("migrationSourceIdentity")),
            "detectedProviderFamily": clean_text(entry_src.get("detectedProviderFamily")),
            "detectedProviderUrl": clean_text(entry_src.get("detectedProviderUrl")),
            "detectedProviderId": clean_text(entry_src.get("detectedProviderId")),
        }
        entry.update(derive_source_health_fields(entry))
        raw_latencies = as_json_list(entry_src.get("recentLatencies"))
        clean_latencies = [
            _clamped_int(x, 0, 2**31 - 1) for x in raw_latencies if isinstance(x, (int, float))
        ]
        if clean_latencies:
            entry["recentLatencies"] = clean_latencies
        raw_stage_timings = as_json_object(entry_src.get("lastStageTimingsMs"))
        clean_stage_timings = {
            "listingFetch": _clamped_int(raw_stage_timings.get("listingFetch"), 0, 0),
            "parseCsv": _clamped_int(raw_stage_timings.get("parseCsv"), 0, 0),
            "candidateExtraction": _clamped_int(raw_stage_timings.get("candidateExtraction"), 0, 0),
            "detailFetch": _clamped_int(raw_stage_timings.get("detailFetch"), 0, 0),
            "redirectResolve": _clamped_int(raw_stage_timings.get("redirectResolve"), 0, 0),
            "canonicalization": _clamped_int(raw_stage_timings.get("canonicalization"), 0, 0),
        }
        if any(clean_stage_timings.values()):
            entry["lastStageTimingsMs"] = clean_stage_timings
        out_rows[name] = {
            key: value for key, value in entry.items() if value != "" and value is not None
        }
    return {
        "schemaVersion": SCHEMA_VERSION,
        "updatedAt": clean_text(src.get("updatedAt")) or clean_text(updated_at) or now_iso(),
        "sources": out_rows,
    }


def read_source_state(state_path: Path) -> dict[str, dict[str, Any]]:
    payload = read_json_object(state_path, {})
    normalized = normalize_source_state_payload(payload)
    rows = normalized.get("sources")
    return rows if isinstance(rows, dict) else {}


def write_source_state(state_path: Path, rows: dict[str, dict[str, Any]]) -> None:
    payload = normalize_source_state_payload({"sources": rows}, updated_at=now_iso())
    write_atomic_if_changed(state_path, json.dumps(payload, indent=2, ensure_ascii=False))


def circuit_breaker_until(
    source_name: str, state_rows: dict[str, dict[str, Any]], failure_threshold: int
) -> datetime | None:
    if failure_threshold <= 0:
        return None
    entry = state_rows.get(source_name)
    if not isinstance(entry, dict):
        return None
    if int(entry.get("consecutiveFailures") or 0) < failure_threshold:
        return None
    return parse_datetime(entry.get("quarantinedUntilAt"))


_STATIC_SOURCE_PREFIX = "static_source::"

# Static rows park longer than provider loaders: a 404 or an off-site redirect is
# not fixed by the next fetch 11 hours later. Rationale and measurements live in
# docs/scraping-pipeline.md ("A dead static row parks"). The configured global
# values stay a floor; 0 still disables the gate.
STATIC_CIRCUIT_BREAKER_MIN_FAILURES = 6
STATIC_CIRCUIT_BREAKER_MIN_COOLDOWN_MINUTES = 7 * 24 * 60
# A source retires only after a long quarantine (at least a day) has been served and
# the source fails again. The default provider policy is 3 failures / 3 hours, so it
# does not qualify; the static policy is 6 failures / 7 days, so it retires at 7.
FETCH_FAILURE_RETIREMENT_MIN_QUARANTINE_MINUTES = 24 * 60


def static_circuit_breaker_policy(
    source_name: str, *, failures: int, cooldown_minutes: int
) -> tuple[int, int]:
    """The (failure threshold, quarantine minutes) that apply to one source."""
    threshold = int(failures or 0)
    cooldown = int(cooldown_minutes or 0)
    if not str(source_name or "").startswith(_STATIC_SOURCE_PREFIX):
        return threshold, cooldown
    if threshold <= 0 or cooldown <= 0:
        return threshold, cooldown
    return (
        max(threshold, STATIC_CIRCUIT_BREAKER_MIN_FAILURES),
        max(cooldown, STATIC_CIRCUIT_BREAKER_MIN_COOLDOWN_MINUTES),
    )


def fetch_failure_retirement_policy(
    source_name: str, *, failures: int, cooldown_minutes: int
) -> dict[str, int]:
    """Effective circuit policy plus the retirement threshold it implies (0 = never)."""
    threshold, cooldown = static_circuit_breaker_policy(
        source_name, failures=failures, cooldown_minutes=cooldown_minutes
    )
    eligible = threshold > 0 and cooldown >= FETCH_FAILURE_RETIREMENT_MIN_QUARANTINE_MINUTES
    return {
        "circuitBreakerThreshold": threshold,
        "circuitBreakerCooldownMinutes": cooldown,
        "retirementThreshold": threshold + 1 if eligible else 0,
    }


def source_state_key_for_registry_row(row: Mapping[str, Any]) -> str:
    source_id = clean_text(row.get("id"))
    adapter = clean_text(row.get("adapter")).lower()
    if adapter == "static" or source_id.startswith("static:"):
        return f"{_STATIC_SOURCE_PREFIX}{source_id}"
    return clean_text(row.get("name")) or source_id


def _state_entry_rank(item: tuple[str, Mapping[str, Any]]) -> tuple[float, int, str]:
    key, entry = item
    timestamps = [
        parsed
        for field in ("lastFailureAt", "lastRunAt", "lastCheckedAt")
        if (parsed := parse_datetime(entry.get(field))) is not None
    ]
    return (
        max(timestamps).timestamp() if timestamps else float("-inf"),
        int(entry.get("consecutiveFailures") or 0),
        key,
    )


def _failed_retirement_filter(failed_source_ids: set[str] | None) -> set[str] | None:
    if failed_source_ids is None:
        return None
    return {clean_text(value) for value in failed_source_ids if clean_text(value)}


def _source_id_state_entries(
    state_rows: Mapping[str, Mapping[str, Any]],
) -> dict[str, list[tuple[str, Mapping[str, Any]]]]:
    entries: dict[str, list[tuple[str, Mapping[str, Any]]]] = {}
    for key, value in state_rows.items():
        if not isinstance(value, Mapping):
            continue
        entry_source_id = clean_text(value.get("sourceId"))
        if entry_source_id:
            entries.setdefault(entry_source_id, []).append((key, value))
    return entries


def _resolve_retirement_state_entry(
    row: Mapping[str, Any],
    state_rows: Mapping[str, Mapping[str, Any]],
    source_id_entries: Mapping[str, list[tuple[str, Mapping[str, Any]]]],
    active_name_counts: Counter[str],
    *,
    source_id: str,
    primary_key: str,
) -> tuple[str, Mapping[str, Any] | None, str]:
    primary_entry = state_rows.get(primary_key)
    if isinstance(primary_entry, Mapping):
        primary_source_id = clean_text(primary_entry.get("sourceId"))
        if not primary_source_id or primary_source_id == source_id:
            return primary_key, primary_entry, "primary"
    source_id_matches = source_id_entries.get(source_id) or []
    if source_id_matches:
        state_key, entry = max(source_id_matches, key=_state_entry_rank)
        return state_key, entry, "source_id"
    name = clean_text(row.get("name"))
    if name and active_name_counts[name] == 1:
        name_entry = state_rows.get(name)
        if isinstance(name_entry, Mapping):
            return name, name_entry, "unique_name"
    id_entry = state_rows.get(source_id)
    if isinstance(id_entry, Mapping):
        return source_id, id_entry, "source_id_key"
    return primary_key, None, "primary"


def _retirement_policy_source_name(
    adapter: str, source_id: str, primary_key: str, state_key: str
) -> str:
    if primary_key.startswith(_STATIC_SOURCE_PREFIX):
        return primary_key
    if adapter == "static" or source_id.startswith("static:"):
        return f"{_STATIC_SOURCE_PREFIX}{source_id}"
    return state_key


def _quarantine_not_served(prior_entry: Any, now_dt: datetime) -> bool:
    if not isinstance(prior_entry, Mapping):
        return False
    prior_quarantine = parse_datetime(prior_entry.get("quarantinedUntilAt"))
    return prior_quarantine is not None and prior_quarantine > now_dt


def _retirement_skip_reason(
    *,
    policy: Mapping[str, int],
    failure_count: int,
    source_id: str,
    failed_filter: set[str] | None,
    require_quarantine_served: bool,
    prior_state_rows: Mapping[str, Mapping[str, Any]] | None,
    state_key: str,
    now_dt: datetime,
) -> str:
    if policy["retirementThreshold"] <= 0:
        return "quarantine_below_retirement_policy"
    if failure_count < policy["retirementThreshold"]:
        return "below_retirement_threshold"
    if failed_filter is not None and source_id not in failed_filter:
        return "not_failed_this_run"
    if require_quarantine_served and prior_state_rows is not None:
        if _quarantine_not_served(prior_state_rows.get(state_key), now_dt):
            return "quarantine_not_served"
    return ""


def _retirement_candidate(
    row: Mapping[str, Any],
    *,
    source_id: str,
    adapter: str,
    state_key: str,
    state_key_source: str,
    entry: Mapping[str, Any],
    failure_count: int,
    policy: Mapping[str, int],
) -> dict[str, Any]:
    name = clean_text(row.get("name"))
    return {
        "row": dict(row),
        "sourceId": source_id,
        "sourceName": name,
        "adapter": adapter,
        "stateKey": state_key,
        "stateKeySource": state_key_source,
        "evidence": {
            "sourceId": source_id,
            "sourceName": name,
            "adapter": adapter,
            "sourceStateKey": state_key,
            "sourceStateKeySource": state_key_source,
            "consecutiveFailures": failure_count,
            "retirementThreshold": policy["retirementThreshold"],
            "circuitBreakerThreshold": policy["circuitBreakerThreshold"],
            "circuitBreakerCooldownMinutes": policy["circuitBreakerCooldownMinutes"],
            "minimumQuarantineMinutes": FETCH_FAILURE_RETIREMENT_MIN_QUARANTINE_MINUTES,
            "lastStatus": clean_text(entry.get("lastStatus")),
            "lastFailureAt": clean_text(entry.get("lastFailureAt")),
            "quarantinedUntilAt": clean_text(entry.get("quarantinedUntilAt")),
            "lastError": clean_text(entry.get("lastError"))[:500],
        },
    }


def _active_name_counts(active_rows: Sequence[Mapping[str, Any]]) -> Counter[str]:
    return Counter(
        clean_text(row.get("name"))
        for row in active_rows
        if isinstance(row, Mapping) and clean_text(row.get("name"))
    )


def select_fetch_failure_retirement_candidates(
    active_rows: Sequence[Mapping[str, Any]],
    state_rows: Mapping[str, Mapping[str, Any]],
    *,
    failures: int,
    cooldown_minutes: int,
    failed_source_ids: set[str] | None = None,
    require_quarantine_served: bool = False,
    prior_state_rows: Mapping[str, Mapping[str, Any]] | None = None,
    now_iso: str = "",
) -> tuple[list[dict[str, Any]], dict[str, str]]:
    """Active rows past a long quarantine, with their evidence and skip reasons.

    ``state_rows`` holds the source-state entries after the run. A static row's
    failure count normally lives under ``static_source::<id>``, but a row fetched
    inside a provider family can live under its display name or an entry carrying
    its ``sourceId``. Resolve those keys without guessing across duplicate names.
    """
    candidates: list[dict[str, Any]] = []
    skipped: dict[str, str] = {}
    failed_filter = _failed_retirement_filter(failed_source_ids)
    active_name_counts = _active_name_counts(active_rows)
    source_id_entries = _source_id_state_entries(state_rows)
    now_dt = parse_datetime(now_iso) or datetime.now(UTC)
    for row in active_rows:
        if not isinstance(row, Mapping):
            continue
        source_id = clean_text(row.get("id"))
        if not source_id:
            continue
        adapter = clean_text(row.get("adapter")).lower() or "static"
        primary_key = source_state_key_for_registry_row(row)
        state_key, entry, state_key_source = _resolve_retirement_state_entry(
            row,
            state_rows,
            source_id_entries,
            active_name_counts,
            source_id=source_id,
            primary_key=primary_key,
        )
        if not isinstance(entry, Mapping):
            skipped[source_id] = "no_state_row"
            continue
        failure_count = int(entry.get("consecutiveFailures") or 0)
        policy_source_name = _retirement_policy_source_name(
            adapter, source_id, primary_key, state_key
        )
        policy = fetch_failure_retirement_policy(
            policy_source_name, failures=failures, cooldown_minutes=cooldown_minutes
        )
        skip_reason = _retirement_skip_reason(
            policy=policy,
            failure_count=failure_count,
            source_id=source_id,
            failed_filter=failed_filter,
            require_quarantine_served=require_quarantine_served,
            prior_state_rows=prior_state_rows,
            state_key=state_key,
            now_dt=now_dt,
        )
        if skip_reason:
            skipped[source_id] = skip_reason
            continue
        candidates.append(
            _retirement_candidate(
                row,
                source_id=source_id,
                adapter=adapter,
                state_key=state_key,
                state_key_source=state_key_source,
                entry=entry,
                failure_count=failure_count,
                policy=policy,
            )
        )
    return candidates, skipped


def build_excluded_source_report(
    source_name: str,
    reason: str,
    *,
    source_report_meta: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Build a standardized "excluded" source report row.

    Canonical home for the report builder; ``pipeline_loader_selection`` re-exports
    it. ``source_report_meta`` defaults to the registry ``SOURCE_REPORT_META`` so
    simple two-argument callers (circuit breaker, default-source exclusions) and
    meta-injecting callers (loader-selection lambdas) share one implementation.
    """
    meta = SOURCE_REPORT_META if source_report_meta is None else source_report_meta
    adapter = clean_text(meta.get(source_name, {}).get("adapter"))
    if not adapter and clean_text(source_name).startswith(_STATIC_SOURCE_PREFIX):
        adapter = "static"
    return {
        "name": source_name,
        "status": "excluded",
        "adapter": adapter or "custom",
        "fetchStrategy": clean_text(meta.get(source_name, {}).get("fetchStrategy")) or "auto",
        "studio": clean_text(meta.get(source_name, {}).get("studio")) or "",
        "fetchedCount": 0,
        "keptCount": 0,
        "error": clean_text(reason),
        "exclusionReason": clean_text(reason),
        "durationMs": 0,
    }


def apply_circuit_breaker_exclusions(
    selected_loaders: list[tuple[str, SourceLoader]],
    *,
    source_state_rows: dict[str, dict[str, Any]],
    circuit_breaker_failures: int,
    circuit_breaker_cooldown_minutes: int,
    ignore_circuit_breaker: bool,
    source_report_meta: dict[str, dict[str, Any]] | None = None,
) -> tuple[list[tuple[str, SourceLoader]], list[dict[str, Any]]]:
    if (
        ignore_circuit_breaker
        or circuit_breaker_failures <= 0
        or circuit_breaker_cooldown_minutes <= 0
    ):
        return list(selected_loaders), []
    filtered: list[tuple[str, SourceLoader]] = []
    excluded_rows: list[dict[str, Any]] = []
    now_dt = datetime.now(UTC)
    for name, loader in selected_loaders:
        adapter = clean_text((source_report_meta or {}).get(name, {}).get("adapter"))
        if is_board_level_provider_adapter(adapter):
            # A provider family loader fetches many boards.  Its family state is an
            # aggregate; each board's own state row owns the failure count and the
            # quarantine, and the runner skips a quarantined board before its request.
            # Excluding the family here would hide every healthy board in it.
            filtered.append((name, loader))
            continue
        threshold, _cooldown = static_circuit_breaker_policy(
            name,
            failures=circuit_breaker_failures,
            cooldown_minutes=circuit_breaker_cooldown_minutes,
        )
        blocked_until = circuit_breaker_until(name, source_state_rows, threshold)
        if blocked_until and blocked_until > now_dt:
            excluded_rows.append(
                build_excluded_source_report(
                    name, f"circuit_breaker_active_until:{blocked_until.isoformat()}"
                )
            )
            continue
        filtered.append((name, loader))
    return filtered, excluded_rows


def append_excluded_default_sources(source_reports: list[dict[str, Any]]) -> None:
    for source_name, reason in EXCLUDED_DEFAULT_SOURCES.items():
        source_reports.append(build_excluded_source_report(source_name, reason))


def snapshot_prior_source_state(entry: dict[str, Any]) -> dict[str, Any]:
    return {
        "lastDurationMs": int(entry.get("lastDurationMs") or 0),
        "lastStatus": clean_text(entry.get("lastStatus")),
        "lastError": clean_text(entry.get("lastError")),
        "lastFailureBucket": clean_text(entry.get("lastFailureBucket")),
        "lastKeptCount": int(entry.get("lastKeptCount") or 0),
    }


def apply_static_detail_stats(
    entry: dict[str, Any], report: dict[str, Any]
) -> list[dict[str, Any]]:
    details = json_object_rows(report.get("details"))
    static_detail = details[0] if len(details) == 1 else {}
    static_stats = as_json_object(static_detail.get("stats"))
    entry["lastCandidateLinksFound"] = int(static_stats.get("candidate_links_found") or 0)
    entry["lastDetailPagesVisited"] = int(static_stats.get("detail_pages_visited") or 0)
    entry["lastDetailYieldPct"] = int(static_stats.get("detail_yield_percent") or 0)
    entry["lastRedirectCandidates"] = int(static_stats.get("redirect_candidates") or 0)
    entry["lastRedirectResolved"] = int(static_stats.get("redirect_resolved") or 0)
    entry["lastRedirectCacheHits"] = int(static_stats.get("redirect_cache_hits") or 0)
    return details


def _provider_coverage_eligible(report: dict[str, Any]) -> bool:
    adapter = norm_text(report.get("adapter"))
    return adapter in PROVIDER_COVERAGE_ADAPTERS and bool(
        clean_text(report.get("migrationSourceIdentity"))
    )


def _provider_replacement_readiness(entry: dict[str, Any]) -> str:
    if clean_text(entry.get("providerCoverageStatus")) != "validated_provider":
        return "none"
    successes = int(entry.get("providerCoverageConsecutiveSuccesses") or 0)
    return "ready_later" if successes >= 2 else "candidate"


def _source_bundle_overlap_count(source_name: str, canonical_rows: list[dict[str, Any]]) -> int:
    total = 0
    for row in canonical_rows:
        if clean_text(row.get("source")) != source_name:
            continue
        if int(row.get("sourceBundleCount") or 0) > 1:
            total += 1
    return total


def apply_rendered_empty_state(
    entry: dict[str, Any],
    *,
    report: dict[str, Any],
    finished_at: str,
) -> None:
    """S6: persist rendered-empty confirmations across runs (bounded list).

    The browser-fallback lane stamps one confirmation per run (the report's
    ``stats.renderedEmptyConfirmedAt``) when a Playwright render provably
    mounted the app on a near-textless page without a challenge interstitial.
    Any successful extraction (kept > 0) invalidates the evidence and clears
    the list — the guard requires two distinct stamps with no success in
    between.
    """
    if int(report.get("keptCount") or 0) > 0:
        entry.pop("renderedEmptyConfirmationsAt", None)
        return
    stats_raw = report.get("stats")
    stats = stats_raw if isinstance(stats_raw, dict) else {}
    stamped_at = clean_text(stats.get("renderedEmptyConfirmedAt"))
    if not stamped_at:
        return
    prior = normalized_rendered_empty_confirmations(entry.get("renderedEmptyConfirmationsAt"))
    if not prior or prior[-1] != stamped_at:
        prior.append(stamped_at)
    entry["renderedEmptyConfirmationsAt"] = prior[-_MAX_RENDERED_EMPTY_CONFIRMATIONS:]


def apply_provider_coverage_state(
    entry: dict[str, Any],
    *,
    report: dict[str, Any],
    source_name: str,
    canonical_rows: list[dict[str, Any]],
    finished_at: str,
) -> None:
    if not _provider_coverage_eligible(report):
        return
    prior_status = clean_text(entry.get("providerCoverageStatus"))
    status = norm_text(report.get("status"))
    error = clean_text(report.get("error"))
    for key in (
        "migrationSourceIdentity",
        "detectedProviderFamily",
        "detectedProviderUrl",
        "detectedProviderId",
    ):
        value = clean_text(report.get(key))
        if value:
            entry[key] = value
    if status == "excluded":
        if not prior_status:
            entry["providerCoverageStatus"] = "probing"
        entry["providerReplacementReadiness"] = _provider_replacement_readiness(entry)
        return

    kept_count = int(report.get("keptCount") or 0)
    entry["providerCoverageLatestKeptCount"] = kept_count
    entry["providerCoverageSourceBundleOverlapCount"] = _source_bundle_overlap_count(
        source_name, canonical_rows
    )
    if status == "ok" and kept_count > 0:
        entry["providerCoverageStatus"] = "validated_provider"
        entry["providerCoverageFirstSuccessAt"] = (
            clean_text(entry.get("providerCoverageFirstSuccessAt")) or finished_at
        )
        entry["providerCoverageLastSuccessAt"] = finished_at
        entry["providerCoverageSuccessCount"] = (
            int(entry.get("providerCoverageSuccessCount") or 0) + 1
        )
        entry["providerCoverageConsecutiveSuccesses"] = (
            int(entry.get("providerCoverageConsecutiveSuccesses") or 0) + 1
        )
        entry["providerCoverageConsecutiveFailures"] = 0
        entry["providerCoverageLatestError"] = ""
    elif status == "ok":
        entry["providerCoverageStatus"] = "needs_review"
        entry["providerCoverageLatestError"] = ""
    elif status == "error":
        entry["providerCoverageStatus"] = (
            "unstable_provider"
            if clean_text(entry.get("providerCoverageLastSuccessAt"))
            else "failed_provider"
        )
        entry["providerCoverageConsecutiveSuccesses"] = 0
        entry["providerCoverageConsecutiveFailures"] = (
            int(entry.get("providerCoverageConsecutiveFailures") or 0) + 1
        )
        entry["providerCoverageLatestError"] = error
    entry["providerReplacementReadiness"] = _provider_replacement_readiness(entry)


def apply_stage_timings(entry: dict[str, Any], report: dict[str, Any]) -> None:
    stage_timings = as_json_object(report.get("stageTimingsMs"))
    clean_stage_timings = {
        "listingFetch": int(stage_timings.get("listingFetch") or 0),
        "parseCsv": int(stage_timings.get("parseCsv") or 0),
        "candidateExtraction": int(stage_timings.get("candidateExtraction") or 0),
        "detailFetch": int(stage_timings.get("detailFetch") or 0),
        "redirectResolve": int(stage_timings.get("redirectResolve") or 0),
        "canonicalization": int(stage_timings.get("canonicalization") or 0),
    }
    if any(clean_stage_timings.values()):
        entry["lastStageTimingsMs"] = clean_stage_timings
    else:
        entry.pop("lastStageTimingsMs", None)


def _record_kept_outcome(
    entry: dict[str, Any],
    *,
    finished_at: str,
    circuit_breaker_cooldown_minutes: int,
    circuit_breaker_zero_kept: int,
) -> None:
    if entry["lastKeptCount"] > 0:
        # The latest outcome delivered jobs; stale zero-yield labels must not survive.
        entry.pop("lastZeroExtractionAt", None)
        entry.pop("lastZeroExtractionReason", None)
        entry["lastNonEmptyAt"] = finished_at
        entry["consecutiveZeroKept"] = 0
        return
    zero_kept_count = int(entry.get("consecutiveZeroKept") or 0) + 1
    entry["consecutiveZeroKept"] = zero_kept_count
    if (
        circuit_breaker_zero_kept > 0
        and zero_kept_count >= circuit_breaker_zero_kept
        and circuit_breaker_cooldown_minutes > 0
    ):
        entry["quarantinedUntilAt"] = (
            datetime.now(UTC) + timedelta(minutes=circuit_breaker_cooldown_minutes)
        ).isoformat()


def _record_next_check(entry: dict[str, Any], finished_at: str) -> None:
    if entry["lastKeptCount"] > 0:
        # A board that kept jobs must not stay on the no-jobs recheck clock after it
        # starts delivering again.
        entry.pop("nextCheckAt", None)
        return
    next_check = _state_incremental.compute_no_jobs_next_check_at(finished_at)
    if next_check:
        entry["nextCheckAt"] = next_check


def _record_success_fingerprint(
    entry: dict[str, Any],
    *,
    report: dict[str, Any],
    source_name: str,
    canonical_rows: list[dict[str, Any]],
    finished_at: str,
) -> None:
    reported_fingerprint = clean_text(report.get("sourceFingerprint"))
    if not reported_fingerprint and entry["lastKeptCount"] > 0:
        reported_fingerprint = source_rows_fingerprint(
            [row for row in canonical_rows if clean_text(row.get("source")) == source_name]
        )
    previous_fingerprint = clean_text(entry.get("lastFingerprint"))
    if reported_fingerprint:
        entry["lastFingerprint"] = reported_fingerprint
        if reported_fingerprint != previous_fingerprint:
            entry["lastChangedAt"] = finished_at


def apply_successful_source_state(
    entry: dict[str, Any],
    *,
    report: dict[str, Any],
    source_name: str,
    canonical_rows: list[dict[str, Any]],
    finished_at: str,
    circuit_breaker_cooldown_minutes: int,
    circuit_breaker_zero_kept: int,
    zero_extraction_reason: str = "",
) -> None:
    entry["lastSuccessAt"] = finished_at
    _record_kept_outcome(
        entry,
        finished_at=finished_at,
        circuit_breaker_cooldown_minutes=circuit_breaker_cooldown_minutes,
        circuit_breaker_zero_kept=circuit_breaker_zero_kept,
    )
    _record_next_check(entry, finished_at)
    _record_success_fingerprint(
        entry,
        report=report,
        source_name=source_name,
        canonical_rows=canonical_rows,
        finished_at=finished_at,
    )
    entry["consecutiveFailures"] = 0
    for key in ("quarantinedUntilAt", "lastFailureAt", "lastError"):
        entry.pop(key, None)
    failure_bucket = report.get("failureBucket")
    if failure_bucket:
        entry["lastFailureBucket"] = clean_text(failure_bucket)
    if zero_extraction_reason:
        previous_zero_at = entry.get("lastZeroExtractionAt")
        entry["lastZeroExtractionAt"] = finished_at
        entry["lastZeroExtractionReason"] = clean_text(zero_extraction_reason) or ZERO_EXTRACTION
        # One run can apply the aggregate row and its single detail row; count the
        # attempt once per finished_at rather than once per application.
        if previous_zero_at != finished_at:
            entry["zeroExtractionCount"] = int(entry.get("zeroExtractionCount") or 0) + 1


def apply_zero_extraction_source_state(
    entry: dict[str, Any],
    *,
    report: dict[str, Any],
    source_name: str,
    canonical_rows: list[dict[str, Any]],
    finished_at: str,
    circuit_breaker_cooldown_minutes: int,
    circuit_breaker_zero_kept: int,
    reason: str,
) -> None:
    """Record a completed read that yielded no postings as a non-failure outcome."""
    entry["lastStatus"] = "ok"
    apply_successful_source_state(
        entry,
        report=report,
        source_name=source_name,
        canonical_rows=canonical_rows,
        finished_at=finished_at,
        circuit_breaker_cooldown_minutes=circuit_breaker_cooldown_minutes,
        circuit_breaker_zero_kept=circuit_breaker_zero_kept,
        zero_extraction_reason=reason,
    )


def apply_errored_source_state(
    entry: dict[str, Any],
    *,
    report: dict[str, Any],
    finished_at: str,
    circuit_breaker_failures: int,
    circuit_breaker_cooldown_minutes: int,
    source_name: str = "",
) -> None:
    circuit_breaker_failures, circuit_breaker_cooldown_minutes = static_circuit_breaker_policy(
        source_name or clean_text(report.get("name")),
        failures=circuit_breaker_failures,
        cooldown_minutes=circuit_breaker_cooldown_minutes,
    )
    failure_count = int(entry.get("consecutiveFailures") or 0) + 1
    entry["consecutiveFailures"] = failure_count
    entry["lastFailureAt"] = finished_at
    entry["lastError"] = clean_text(report.get("error"))
    # The latest outcome failed; a prior zero-yield label is no longer current.
    entry.pop("lastZeroExtractionAt", None)
    entry.pop("lastZeroExtractionReason", None)
    # A failed row is retried on the failure path, not the no-jobs clock.
    entry.pop("nextCheckAt", None)
    failure_bucket = report.get("failureBucket")
    if failure_bucket:
        entry["lastFailureBucket"] = clean_text(failure_bucket)
    if (
        circuit_breaker_failures > 0
        and failure_count >= circuit_breaker_failures
        and circuit_breaker_cooldown_minutes > 0
    ):
        entry["quarantinedUntilAt"] = (
            datetime.now(UTC) + timedelta(minutes=circuit_breaker_cooldown_minutes)
        ).isoformat()


def excluded_source_skip_reason(report: dict[str, Any]) -> str:
    """The reason an excluded source was skipped, preferring the explicit field."""
    return clean_text(report.get("exclusionReason")) or clean_text(
        report.get("cacheDecisionReason")
    )


_NOT_MODIFIED_304_REASONS = frozenset({"not_modified_304", "cache_not_modified_304"})


def is_not_modified_304_report(report: dict[str, Any]) -> bool:
    """Whether this exclusion report is a 304 revalidation, in either spelling.

    ``excluded_source_skip_reason`` prefers ``exclusionReason``, and both the static and
    provider flows write ``cache_not_modified_304`` there while putting the bare
    ``not_modified_304`` token on ``cacheDecisionReason``. Matching the bare token only
    meant this never fired, so a 304 refreshed nothing.

    Both fields are read rather than one, because either can arrive alone: a live state
    row keeps only ``cacheDecisionReason``, whereas the report builder writes both.
    """
    return any(
        norm_text(report.get(key)) in _NOT_MODIFIED_304_REASONS
        for key in ("exclusionReason", "cacheDecisionReason")
    )


def apply_excluded_source_state(
    entry: dict[str, Any], *, report: dict[str, Any], finished_at: str
) -> None:
    if is_not_modified_304_report(report):
        entry["lastSuccessAt"] = finished_at
        # The health derive reads ``lastSuccessfulFetchAt``/``lastSeenInFetchAt`` first,
        # so a row that only refreshed their fallbacks kept the *previous* run's clocks --
        # and the 304's own window never started. A 304 is a fresh, successful answer.
        entry["lastSuccessfulFetchAt"] = finished_at
        entry["lastSeenInFetchAt"] = finished_at
        entry["consecutiveFailures"] = 0
        for key in ("quarantinedUntilAt", "lastFailureAt", "lastError"):
            entry.pop(key, None)


def refresh_next_eligible_check_at(
    entry: dict[str, Any], *, source_name: str, finished_at: str, skip_reason: str = ""
) -> None:
    """Advance a source's next-eligible time, unless it was never actually fetched.

    A skip teaches the pipeline nothing new about the board, so it must not move the
    deadline. Advancing it anyway lets the run cadence, rather than the configured
    freshness window, decide whether a source is ever fetched again.

    The reason is passed in explicitly rather than read from the entry so a stale reason
    can never suppress the advance after a later successful fetch.
    """
    if _state_incremental.is_non_fetch_skip_reason(skip_reason):
        return
    entry["nextEligibleCheckAt"] = _state_incremental.compute_next_eligible_check_at(
        entry,
        adapter=_state_incremental.adapter_for_cache(source_name, entry),
        checked_at=finished_at,
    )


def read_previously_successful_sources(report_path: Path) -> set[str]:
    try:
        payload = json.loads(report_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return set()
    if not isinstance(payload, dict):
        return set()
    rows = payload.get("sources")
    if not isinstance(rows, list):
        return set()
    successful: set[str] = set()
    for row in rows:
        if not isinstance(row, dict):
            continue
        name = clean_text(row.get("name"))
        if name and norm_text(row.get("status")) == "ok" and int(row.get("keptCount") or 0) > 0:
            successful.add(name)
    return successful


def read_success_cache(cache_path: Path) -> set[str]:
    try:
        payload = json.loads(cache_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return set()
    if not isinstance(payload, dict):
        return set()
    rows = payload.get("successfulSources")
    if not isinstance(rows, list):
        return set()
    return {clean_text(item) for item in rows if clean_text(item)}


def write_success_cache(cache_path: Path, source_reports: Sequence[dict[str, Any]]) -> None:
    successful = {
        clean_text(row.get("name"))
        for row in source_reports
        if norm_text(row.get("status")) == "ok"
        and int(row.get("keptCount") or 0) > 0
        and clean_text(row.get("name"))
    }
    if not successful:
        return
    previous = read_success_cache(cache_path)
    payload = {"updatedAt": now_iso(), "successfulSources": sorted(previous | successful)}
    write_text_if_changed(cache_path, json.dumps(payload, indent=2, ensure_ascii=False))
