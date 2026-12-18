"""Shared dead-listing status contract for reports, registry rows, and health."""

from __future__ import annotations

from typing import Any

DEAD_LISTING_CLASSIFICATION = "dead_listing_page"
DEAD_LISTING_ERROR = "dead listing page"
DEAD_LISTING_HEALTH_REASON = "dead listing page"
DEAD_LISTING_HEALTH = "broken"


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


def dead_listing_kept_count(row: dict[str, Any]) -> int:
    """Resolve the kept-job count used to decide whether a dead page is empty.

    An explicit ``keptCount`` wins even when it is zero; a stale ``lastKeptCount``
    must not make an empty dead-listing row look like it still keeps jobs.
    """
    if not isinstance(row, dict):
        return 0
    for key in ("keptCount", "lastKeptCount"):
        if key in row and row.get(key) not in (None, ""):
            try:
                return max(0, int(row.get(key) or 0))
            except (TypeError, ValueError, OverflowError):
                continue
    return 0


def dead_listing_health_fields(row: dict[str, Any]) -> dict[str, Any]:
    """Canonical status and health fields for a dead-listing row with no jobs.

    Health, registry, and state views call this after shaping their row so a stale
    ``lastStatus``, ``health`` or ``healthReason`` can never disagree between them.
    """
    if not is_dead_listing_page(row) or dead_listing_kept_count(row) > 0:
        return {}
    return {
        "status": "error",
        "lastStatus": "error",
        "health": DEAD_LISTING_HEALTH,
        "healthReason": DEAD_LISTING_HEALTH_REASON,
        "lastKeptCount": 0,
    }


def mark_dead_listing_failure(row: dict[str, Any]) -> dict[str, Any]:
    row["classification"] = DEAD_LISTING_CLASSIFICATION
    row["status"] = "error"
    row["error"] = DEAD_LISTING_ERROR
    row["browserFallbackRecommended"] = False
    row["browserEscalationEligible"] = False
    row.pop("browserEscalationEligibilityReason", None)
    return row
