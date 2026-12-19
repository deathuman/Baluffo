from src.jobs.common.contracts_source_health import (
    derive_source_health,
    normalize_source_health_payload,
)
from src.jobs.state_source_records import derive_source_health_fields


def test_derive_source_health_ranks_mixed_source_rows() -> None:
    source_rows = [
        {
            "name": "provider_good",
            "adapter": "greenhouse",
            "status": "ok",
            "fetchedCount": 12,
            "keptCount": 10,
            "durationMs": 900,
            "lastStatus": "ok",
            "lastRunAt": "2026-05-04T10:00:00+00:00",
            "lastCheckedAt": "2026-05-04T10:00:00+00:00",
            "lastSuccessAt": "2026-05-04T10:00:00+00:00",
            "lastSuccessfulFetchAt": "2026-05-04T10:00:00+00:00",
            "lastSeenInFetchAt": "2026-05-04T10:00:00+00:00",
            "lastKeptCount": 10,
            "lastJobsKept": 10,
            "failureCount": 0,
            "consecutiveFailures": 0,
            "zeroJobStreak": 0,
            "consecutiveZeroKept": 0,
            "healthScore": 100,
            "health": "healthy",
            "healthReason": "last fetch kept jobs",
        },
        {
            "name": "static_zero_review",
            "adapter": "static",
            "status": "ok",
            "fetchedCount": 4,
            "keptCount": 0,
            "durationMs": 45000,
            "failureBucket": "needs_review",
            "classification": "needs_review",
            "browserFallbackRecommended": True,
            "lastStatus": "ok",
            "lastRunAt": "2026-05-04T10:05:00+00:00",
            "lastCheckedAt": "2026-05-04T10:05:00+00:00",
            "lastSuccessAt": "2026-05-04T10:05:00+00:00",
            "lastSuccessfulFetchAt": "2026-05-04T10:05:00+00:00",
            "lastSeenInFetchAt": "2026-05-04T10:05:00+00:00",
            "lastKeptCount": 0,
            "lastJobsKept": 0,
            "failureCount": 0,
            "consecutiveFailures": 0,
            "zeroJobStreak": 1,
            "consecutiveZeroKept": 1,
            "healthScore": 88,
            "health": "warning",
            "healthReason": "latest fetch kept no jobs",
        },
        {
            "name": "static_empty",
            "adapter": "static",
            "status": "ok",
            "fetchedCount": 0,
            "keptCount": 0,
            "durationMs": 200,
            "failureBucket": "no_openings",
            "zeroKeptClassification": "legit_empty",
            "lastStatus": "ok",
            "lastRunAt": "2026-05-04T10:10:00+00:00",
            "lastCheckedAt": "2026-05-04T10:10:00+00:00",
            "lastSuccessAt": "2026-05-04T10:10:00+00:00",
            "lastSuccessfulFetchAt": "2026-05-04T10:10:00+00:00",
            "lastSeenInFetchAt": "2026-05-04T10:10:00+00:00",
            "lastKeptCount": 0,
            "lastJobsKept": 0,
            "failureCount": 0,
            "consecutiveFailures": 0,
            "zeroJobStreak": 0,
            "consecutiveZeroKept": 0,
            "healthScore": 100,
            "health": "warning",
            "healthReason": "latest fetch kept no jobs",
        },
        {
            "name": "blocked_source",
            "adapter": "static",
            "status": "error",
            "fetchedCount": 0,
            "keptCount": 0,
            "durationMs": 12000,
            "failureBucket": "blocked_or_challenge",
            "classification": "blocked_or_challenge",
            "error": "HTTP 403",
            "lastStatus": "error",
            "lastRunAt": "2026-05-04T10:15:00+00:00",
            "lastCheckedAt": "2026-05-04T10:15:00+00:00",
            "lastSuccessAt": "2026-05-04T09:59:00+00:00",
            "lastSuccessfulFetchAt": "2026-05-04T09:59:00+00:00",
            "lastSeenInFetchAt": "2026-05-04T10:15:00+00:00",
            "lastKeptCount": 0,
            "lastJobsKept": 0,
            "failureCount": 2,
            "consecutiveFailures": 2,
            "zeroJobStreak": 0,
            "consecutiveZeroKept": 0,
            "healthScore": 42,
            "health": "broken",
            "healthReason": "latest fetch failed",
        },
        {
            "name": "cache_skipped",
            "adapter": "static",
            "status": "excluded",
            "keptCount": 0,
            "exclusionReason": "cache_skip",
            "lastStatus": "excluded",
            "lastRunAt": "2026-05-04T10:20:00+00:00",
            "lastCheckedAt": "2026-05-04T10:20:00+00:00",
            "lastSuccessAt": "2026-05-04T10:20:00+00:00",
            "lastSuccessfulFetchAt": "2026-05-04T10:20:00+00:00",
            "lastSeenInFetchAt": "2026-05-04T10:20:00+00:00",
            "lastKeptCount": 0,
            "lastJobsKept": 0,
            "failureCount": 0,
            "consecutiveFailures": 0,
            "zeroJobStreak": 0,
            "consecutiveZeroKept": 0,
            "healthScore": 100,
            "health": "unknown",
            "healthReason": "excluded",
        },
        {
            "name": "static_source::covered",
            "adapter": "static",
            "status": "excluded",
            "keptCount": 0,
            "exclusionReason": "dynamic_redundant_provider",
            "coveredByProviderSourceId": "Studio Greenhouse",
            "coveredByProviderAdapter": "greenhouse",
            "providerCoverageStatus": "validated_provider",
            "providerCoverageConsecutiveSuccesses": 2,
            "lastStatus": "excluded",
            "lastRunAt": "2026-05-04T10:25:00+00:00",
            "lastCheckedAt": "2026-05-04T10:25:00+00:00",
            "lastSuccessAt": "2026-05-04T10:25:00+00:00",
            "lastSuccessfulFetchAt": "2026-05-04T10:25:00+00:00",
            "lastSeenInFetchAt": "2026-05-04T10:25:00+00:00",
            "lastKeptCount": 0,
            "lastJobsKept": 0,
            "failureCount": 0,
            "consecutiveFailures": 0,
            "zeroJobStreak": 0,
            "consecutiveZeroKept": 0,
            "healthScore": 100,
            "health": "unknown",
            "healthReason": "excluded",
        },
    ]

    health = derive_source_health(source_rows)
    normalized = normalize_source_health_payload(health, source_rows)

    assert health["totalSources"] == 6
    assert health["okSources"] == 3
    assert health["failedSources"] == 1
    assert health["excludedSources"] == 2
    assert health["skippedSources"] == 2
    assert health["dynamicRedundantStaticSources"] == 1
    assert health["dynamicRedundantStatic"][0]["coveredByProviderSourceId"] == "Studio Greenhouse"
    assert health["zeroKeptSources"] == 3
    assert health["zeroKeptNeedsReviewSources"] == 2
    assert health["zeroKeptNeedsReviewNonFailedSources"] == 1
    assert health["browserFallbackRecommendedSources"] == 1
    assert health["slowestSources"][0]["name"] == "static_zero_review"
    assert health["topProductiveSources"][0]["name"] == "provider_good"
    assert health["topProductiveSources"][0]["lastSuccessfulFetchAt"] == "2026-05-04T10:00:00+00:00"
    assert health["topProductiveSources"][0]["health"] == "healthy"
    assert [row["name"] for row in health["zeroKeptNeedsReview"]] == [
        "static_zero_review",
        "blocked_source",
    ]
    assert health["zeroKeptNeedsReview"][0]["health"] == "warning"
    assert health["zeroKeptNeedsReview"][0]["healthReason"] == "latest fetch kept no jobs"
    assert health["sourcesNeedingAttention"][0]["name"] == "blocked_source"
    assert health["sourcesNeedingAttention"][0]["health"] == "broken"
    assert health["sourcesNeedingAttention"][0]["healthReason"] == "latest fetch failed"
    assert health["topFailureBuckets"][0]["key"] == "needs_review"
    assert any(row["key"] == "blocked_or_challenge" for row in health["topClassifications"])
    assert (
        normalized["sourcesNeedingAttention"][0]["lastSuccessfulFetchAt"]
        == "2026-05-04T09:59:00+00:00"
    )
    assert (
        normalized["sourcesNeedingAttention"][0]["lastSeenInFetchAt"] == "2026-05-04T10:15:00+00:00"
    )
    assert normalized["sourcesNeedingAttention"][0]["consecutiveFailures"] == 2
    assert normalized["sourcesNeedingAttention"][0]["consecutiveZeroKept"] == 0


def test_split_brain_stale_aliases_do_not_override_fresh_counters() -> None:
    """phApp-family regression: fresh run counters beat stale legacy aliases.

    A row that just kept 70 jobs (keptCount/lastKeptCount) but still carries the
    stale legacy aliases (lastJobsKept: 0, zeroJobStreak: 45) must classify as
    healthy. Since Phase 5 the wire row carries the canonical counters only.
    """

    row = {
        "name": "activision_phapp",
        "adapter": "static",
        "status": "ok",
        "fetchedCount": 79,
        "keptCount": 70,
        "durationMs": 15000,
        "lastKeptCount": 70,
        "lastJobsKept": 0,
        "failureCount": 0,
        "consecutiveFailures": 0,
        "zeroJobStreak": 45,
        "consecutiveZeroKept": 0,
        "healthScore": 100,
        "lastStatus": "ok",
        "lastRunAt": "2026-09-08T23:30:00+00:00",
        "lastSuccessAt": "2026-09-08T23:30:00+00:00",
    }

    health = derive_source_health([row])
    normalized = normalize_source_health_payload(health, [row])
    merged = normalized["topProductiveSources"][0]

    assert merged["health"] == "healthy"
    assert merged["healthReason"] == "last fetch kept jobs"
    assert merged["lastKeptCount"] == 70
    assert merged["consecutiveZeroKept"] == 0
    assert "lastJobsKept" not in merged
    assert "zeroJobStreak" not in merged


def test_browser_fallback_failed_counts_only_error_rows_not_ok_details() -> None:
    rows = [
        {
            "name": "error_with_ok_detail",
            "adapter": "static",
            "status": "error",
            "detailStatus": "ok",
            "keptCount": 0,
            "browserFallbackRecommended": True,
            "browserFallbackAttempted": True,
            "browserFallbackUsed": False,
        },
        {
            "name": "ok_row",
            "adapter": "static",
            "status": "ok",
            "details": [{"status": "ok"}],
            "keptCount": 0,
            "browserFallbackRecommended": True,
            "browserFallbackAttempted": True,
            "browserFallbackUsed": False,
        },
        {
            "name": "error_row",
            "adapter": "static",
            "status": "error",
            "detailStatus": "error",
            "keptCount": 0,
            "browserFallbackRecommended": True,
            "browserFallbackAttempted": True,
            "browserFallbackUsed": False,
        },
    ]

    health = derive_source_health(rows)

    assert health["browserFallbackAttemptedSources"] == 3
    assert health["browserFallbackFailedSources"] == 1


def test_derive_source_health_counts_environment_blocked_browser_sources() -> None:
    rows = [
        {
            "name": "blocked_a",
            "adapter": "static",
            "status": "error",
            "keptCount": 0,
            "browserFallbackRecommended": True,
            "browserFallbackAttempted": True,
            "browserFallbackUsed": False,
            "browserFallbackAttemptError": "browser fallback unavailable (environment blocked)",
        },
        {
            "name": "blocked_b",
            "adapter": "static",
            "status": "error",
            "keptCount": 0,
            "browserFallbackRecommended": True,
            "browserFallbackAttempted": True,
            "browserFallbackUsed": False,
            "browserFallbackAttemptError": "browser fallback unavailable (environment blocked)",
        },
        {
            "name": "ordinary_empty",
            "adapter": "static",
            "status": "ok",
            "keptCount": 0,
            "browserFallbackRecommended": True,
            "browserFallbackAttempted": True,
            "browserFallbackUsed": False,
            "browserFallbackAttemptError": "browser fallback returned empty content",
        },
    ]

    health = derive_source_health(rows)

    assert health["browserFallbackAttemptedSources"] == 3
    assert health["browserFallbackEnvironmentBlockedSources"] == 2


def test_state_derive_emits_canonical_counters_only() -> None:
    """Phase 4 of the counter collapse: the derive no longer dual-writes the
    legacy alias keys into persisted state — canonical counters only. A stale
    alias must not perpetuate itself, and the state normalizer's heal owns
    legacy-alias convergence on load."""

    entry = {
        "lastStatus": "ok",
        "lastKeptCount": 36,
        "lastJobsKept": 0,
        "consecutiveFailures": 0,
        "failureCount": 3,
        "consecutiveZeroKept": 0,
        "zeroJobStreak": 10,
    }

    derived = derive_source_health_fields(entry)

    assert derived["health"] == "healthy"
    assert derived["healthReason"] == "last fetch kept jobs"
    assert derived["lastKeptCount"] == 36
    assert derived["consecutiveFailures"] == 0
    assert derived["consecutiveZeroKept"] == 0
    for alias in ("lastJobsKept", "failureCount", "zeroJobStreak"):
        assert alias not in derived, alias


def test_stale_healthy_alias_cannot_mask_real_zero_streak() -> None:
    """Reverse guard: canonical-first must not hide genuine staleness either."""

    masked = {
        "name": "genuinely_stale",
        "adapter": "static",
        "status": "ok",
        "keptCount": 0,
        "fetchedCount": 0,
        "lastKeptCount": 0,
        "lastJobsKept": 99,
        "consecutiveFailures": 0,
        "failureCount": 0,
        "consecutiveZeroKept": 3,
        "zeroJobStreak": 0,
        "lastStatus": "ok",
        "lastRunAt": "2026-09-08T23:30:00+00:00",
        "lastSuccessAt": "2026-09-08T23:30:00+00:00",
    }

    health = derive_source_health([masked])
    normalized = normalize_source_health_payload(health, [masked])
    merged = normalized["zeroKeptNeedsReview"][0]

    assert merged["health"] == "broken"
    assert merged["healthReason"] == "repeated zero-job fetches"
    assert merged["consecutiveZeroKept"] == 3
    assert merged["lastKeptCount"] == 0
