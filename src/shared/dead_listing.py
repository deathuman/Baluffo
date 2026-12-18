"""Shared dead-listing status contract for reports, registry rows, and health."""

from __future__ import annotations

from typing import Any

DEAD_LISTING_CLASSIFICATION = "dead_listing_page"
DEAD_LISTING_ERROR = "dead listing page"
DEAD_LISTING_HEALTH_REASON = "dead listing page"


def is_dead_listing_page(row: dict[str, Any]) -> bool:
    if not isinstance(row, dict):
        return False
    classification = str(row.get("classification") or "").strip().lower()
    if classification == DEAD_LISTING_CLASSIFICATION:
        return True
    for key in ("error", "lastError"):
        if str(row.get(key) or "").strip().lower() == DEAD_LISTING_ERROR:
            return True
    try:
        return int(row.get("deadListingPageCount") or 0) > 0
    except (TypeError, ValueError, OverflowError):
        return False


def mark_dead_listing_failure(row: dict[str, Any]) -> dict[str, Any]:
    row["classification"] = DEAD_LISTING_CLASSIFICATION
    row["status"] = "error"
    row["error"] = DEAD_LISTING_ERROR
    row["browserFallbackRecommended"] = False
    row["browserEscalationEligible"] = False
    row.pop("browserEscalationEligibilityReason", None)
    return row
