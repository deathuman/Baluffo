"""Split the pending registry pool into parked/dead rows and review backlog.

The pending bucket holds two different jobs. Some rows are parked there by time
boxed automation (retirement, conflict demotion, repeated zero-job hides) or are
duplicates of another board; no person needs to look at them. The rest wait on a
person or another discovery lane. Reports must not add those two groups together.

This leaf owns the reason classification and the count shape every summary and
discovery report uses, so the split cannot drift between readers.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping
from typing import Any

PARKED_PENDING_REASONS = frozenset(
    {
        "fetch_failure_retire",
        "fetch_failure_demote",
        "fetch_empty_demote",
        "repeated_zero_jobs",
        "evidence_gated_retire",
        "registry_conflict_safe_auto_demote",
        "registry_conflict_adjudication_auto_demote",
        "duplicate_family_weaker_variant",
    }
)


def _pending_reason(row: Mapping[str, Any]) -> str:
    return str(row.get("pendingReason") or "").strip().lower()


def is_parked_pending_row(row: Mapping[str, Any]) -> bool:
    """True when the pending row is parked/dead, not waiting on a person."""
    reason = _pending_reason(row)
    if not reason:
        return False
    if reason in PARKED_PENDING_REASONS:
        return True
    return reason.startswith(("duplicate of ", "duplicate_", "duplicate:"))


def pending_pool_reason_bucket(row: Mapping[str, Any]) -> str:
    """Stable breakdown key for one pending row's stored reason."""
    reason = _pending_reason(row)
    if not reason:
        return "unspecified"
    if reason.startswith("duplicate of "):
        return "duplicate_of_existing"
    return reason


def pending_pool_counts(rows: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    """Return the additive split fields for a pending bucket."""
    pending_rows = [row for row in rows if isinstance(row, Mapping)]
    parked: Counter[str] = Counter()
    review: Counter[str] = Counter()
    for row in pending_rows:
        bucket = pending_pool_reason_bucket(row)
        if is_parked_pending_row(row):
            parked[bucket] += 1
        else:
            review[bucket] += 1
    parked_count = sum(parked.values())
    review_count = sum(review.values())
    return {
        "pendingCount": len(pending_rows),
        "pendingParkedCount": parked_count,
        "pendingReviewBacklogCount": review_count,
        "pendingParkedByReason": dict(sorted(parked.items())),
        "pendingReviewBacklogByReason": dict(sorted(review.items())),
    }


__all__ = [
    "PARKED_PENDING_REASONS",
    "is_parked_pending_row",
    "pending_pool_counts",
    "pending_pool_reason_bucket",
]
