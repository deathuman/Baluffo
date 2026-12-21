"""Bounded availability rotation planning and health projections."""

from __future__ import annotations

import os
from collections import Counter
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urlparse

from src.jobs.common.datetime_utils import parse_datetime
from src.jobs.text_utils import clean_text

_DIRECT_ENFORCE_TRUTHY = frozenset({"1", "true", "yes", "on"})

# Hysteresis band for run-over-run overdue growth: small churn around the
# steady state (a source flipping between fail/preserve) is not an alarm; a
# material rise means newly stranded rows and degrades the verdict.
OVERDUE_RISE_ABSOLUTE = 10

# Per-source overdue attribution is bounded: the health payload carries the
# top-N sources by overdue count (plus their run-over-run delta) — enough to
# point at the failing board without inlining a 100+ source breakdown.
OVERDUE_BY_SOURCE_LIMIT = 20


def _overdue_by_source_counts(
    overdue_rows: Iterable[Mapping[str, Any]],
) -> dict[str, int]:
    """Count overdue lifecycle rows per task source key (unbounded input)."""

    counts: Counter[str] = Counter()
    for entry in overdue_rows:
        if not isinstance(entry, Mapping):
            continue
        source = clean_text(entry.get("source"))
        if source:
            counts[source] += 1
    return dict(counts)


def evaluate_availability_health(
    *,
    verified_within_seven_days_coverage: float,
    overdue_count: int,
    previous_overdue_count: int | None = None,
    overdue_rows: Iterable[Mapping[str, Any]] | None = None,
    previous_availability_health: Mapping[str, Any] | None = None,
    coverage_target: float = 0.95,
    identity_summary: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Pure availability-health verdict with per-source overdue attribution.

    ``degraded`` means something actionable: the verified-within-7-days
    coverage target was missed, identity invariants are unresolved, or the
    overdue count rose materially versus the previous terminal run. A large
    but stable (or falling) overdue population with healthy coverage is
    ``healthy`` — the deferral counter alone (``degradedCoverage``) is a
    capacity diagnostic, not a health verdict, because the 1,000-check sweep
    budget defers most of a ~46k-row registry on every pass by construction.

    Attribution: ``overdueBySource`` carries the top ``OVERDUE_BY_SOURCE_LIMIT``
    sources by overdue count (``overdueSourceCount`` reports the full source
    population), and ``overdueBySourceDelta`` their run-over-run change derived
    from ``previous_availability_health.overdueBySource``. The returned payload
    is self-contained (it includes ``overdueCount``), so a verdict can be fed
    back in as ``previous_availability_health`` on the next run.
    """

    coverage = max(0.0, min(1.0, float(verified_within_seven_days_coverage or 0.0)))
    target = float(coverage_target if coverage_target > 0 else 0.95)
    coverage_target_missed = coverage < target
    overdue = max(0, int(overdue_count or 0))
    source_counts = _overdue_by_source_counts(overdue_rows or [])
    previous_health: Mapping[str, Any] = (
        previous_availability_health if isinstance(previous_availability_health, Mapping) else {}
    )
    if previous_overdue_count is None and previous_health:
        previous_overdue_count = previous_health.get("overdueCount")
    if previous_overdue_count is None:
        overdue_rising = False
        overdue_delta: int | None = None
    else:
        previous = max(0, int(previous_overdue_count or 0))
        overdue_delta = overdue - previous
        overdue_rising = overdue_delta > OVERDUE_RISE_ABSOLUTE
    previous_source_counts = previous_health.get("overdueBySource")
    per_source_delta: dict[str, int] = {}
    if isinstance(previous_source_counts, Mapping):
        # Sources absent from the previous top-N baseline count as new: their
        # arrival (the degradation signal) shows up in the delta, not just in
        # the current counts. Long-tail churn below the previous cutoff is
        # therefore approximate by construction — the baseline map is capped.
        per_source_delta = {
            source: count - int(previous_source_counts.get(source) or 0)
            for source, count in source_counts.items()
        }
    identity = dict(identity_summary or {})
    identity_clean = not (
        int(identity.get("rejectedRowCount") or 0)
        or int(identity.get("unresolvedMissingIdentityCount") or 0)
        or int(identity.get("unresolvedIdentityConflictCount") or 0)
    )
    reasons: list[str] = []
    if coverage_target_missed:
        reasons.append("coverage_target_missed")
    if overdue_rising:
        reasons.append("overdue_rising")
    if not identity_clean:
        reasons.append("identity_unresolved")
    return {
        "status": "degraded" if reasons else "healthy",
        "overdueCount": overdue,
        "coverageTargetMissed": coverage_target_missed,
        "overdueRising": overdue_rising,
        "overdueDelta": overdue_delta,
        "overdueBySource": dict(
            sorted(source_counts.items(), key=lambda item: (-item[1], item[0]))[
                :OVERDUE_BY_SOURCE_LIMIT
            ]
        ),
        "overdueSourceCount": len(source_counts),
        "overdueBySourceDelta": dict(
            sorted(per_source_delta.items(), key=lambda item: (-abs(item[1]), item[0]))[
                :OVERDUE_BY_SOURCE_LIMIT
            ]
        ),
        "healthReasons": reasons,
    }


def direct_enforcement_enabled() -> bool:
    """Whether ``BALUFFO_AVAILABILITY_DIRECT_ENFORCE`` enables direct-check enforcement.

    Mirrors the bridge-side flag parsing (``src/bridge/api.py`` and
    ``src/bridge/admin_entrypoint_services.py``) so pipeline observation fields
    (``sweepCoverage.mode``, ``availabilityHealth.shadowClassifier``) reflect the
    same rollout state instead of a hardcoded shadow value.
    """
    return (
        str(os.environ.get("BALUFFO_AVAILABILITY_DIRECT_ENFORCE") or "").strip().lower()
        in _DIRECT_ENFORCE_TRUTHY
    )


def _priority_by_availability_id(
    priority_manifest: dict[str, Any] | None,
) -> dict[str, str]:
    priorities: dict[str, str] = {}
    for row in (priority_manifest or {}).get("rows") or []:
        if not isinstance(row, dict):
            continue
        availability_id = clean_text(row.get("availabilityId"))
        priority = clean_text(row.get("priority"))
        if not availability_id:
            continue
        if priority == "saved_daily" or availability_id not in priorities:
            priorities[availability_id] = priority
    return priorities


def _direct_checkpoints_by_availability_id(
    direct_checkpoints: dict[str, Any] | None,
) -> dict[str, dict[str, str]]:
    checkpoints: dict[str, dict[str, str]] = {}
    for row in (direct_checkpoints or {}).get("rows") or []:
        if not isinstance(row, dict):
            continue
        availability_id = clean_text(row.get("availabilityId"))
        checked_at = clean_text(row.get("checkedAt"))
        if not availability_id or not checked_at:
            continue
        previous = checkpoints.get(availability_id)
        if previous is not None and checked_at <= previous.get("checkedAt", ""):
            continue
        checkpoints[availability_id] = {
            "checkedAt": checked_at,
            "kind": clean_text(row.get("kind")),
            "confidence": clean_text(row.get("confidence")),
        }
    return checkpoints


def _custom_manifest_candidates(
    priority_manifest: dict[str, Any] | None,
    canonical_ids: set[str],
    direct_checkpoints: dict[str, dict[str, str]],
) -> list[tuple[int, str, dict[str, Any]]]:
    candidates: list[tuple[int, str, dict[str, Any]]] = []
    for row in (priority_manifest or {}).get("rows") or []:
        if not isinstance(row, dict):
            continue
        availability_id = clean_text(row.get("availabilityId"))
        job_link = clean_text(row.get("jobLink"))
        if (
            clean_text(row.get("scope")) != "custom_saved"
            or not availability_id
            or availability_id in canonical_ids
            or not job_link
        ):
            continue
        priority = clean_text(row.get("priority"))
        checkpoint = direct_checkpoints.get(availability_id) or {}
        definitive_closed = (
            checkpoint.get("kind") == "direct_closed"
            and checkpoint.get("confidence") == "definitive"
        )
        candidates.append(
            (
                0 if definitive_closed else 1 if priority == "saved_daily" else 3,
                checkpoint.get("checkedAt", ""),
                {
                    "availabilityId": availability_id,
                    "availabilityStatus": "available",
                    "jobLink": job_link,
                    "scope": "custom_saved",
                },
            )
        )
    return candidates


def build_availability_sweep_plan(
    lifecycle_rows: dict[str, dict[str, Any]],
    priority_manifest: dict[str, Any] | None,
    *,
    finished_at: str,
    direct_checkpoints: dict[str, Any] | None = None,
    max_checks: int = 1000,
    per_domain_limit: int = 25,
) -> dict[str, Any]:
    now_dt = parse_datetime(finished_at) or datetime.now(UTC)
    priorities = _priority_by_availability_id(priority_manifest)
    direct_checked_by_id = _direct_checkpoints_by_availability_id(direct_checkpoints)
    candidates: list[tuple[int, str, dict[str, Any]]] = []
    active_rows: list[dict[str, Any]] = []
    verified_recent = 0
    direct_checked_recent = 0
    canonical_ids: set[str] = set()
    for entry in lifecycle_rows.values():
        if not isinstance(entry, dict) or not clean_text(entry.get("jobLink")):
            continue
        status = clean_text(entry.get("availabilityStatus") or "available").lower()
        availability_id = clean_text(entry.get("availabilityId"))
        canonical_ids.add(availability_id)
        priority = priorities.get(availability_id, "")
        if status == "unavailable" and priority not in {"saved_daily", "saved_rotation"}:
            continue
        if status != "unavailable":
            active_rows.append(entry)
        verified_at = parse_datetime(entry.get("availabilityVerifiedAt") or entry.get("lastSeenAt"))
        age_seconds = (now_dt - verified_at).total_seconds() if verified_at else float("inf")
        if status != "unavailable" and age_seconds <= 7 * 86400:
            verified_recent += 1
        direct_checkpoint = direct_checked_by_id.get(availability_id) or {}
        direct_checked_at_text = direct_checkpoint.get("checkedAt", "")
        direct_checked_at = parse_datetime(direct_checked_at_text)
        direct_age_seconds = (
            (now_dt - direct_checked_at).total_seconds() if direct_checked_at else float("inf")
        )
        if status != "unavailable" and direct_age_seconds <= 7 * 86400:
            direct_checked_recent += 1
        definitive_closed = (
            direct_checkpoint.get("kind") == "direct_closed"
            and direct_checkpoint.get("confidence") == "definitive"
        )
        rank = (
            0
            if definitive_closed
            else 1
            if priority == "saved_daily"
            else 2
            if status == "verification_overdue"
            else 3
            if priority == "saved_rotation"
            else 4
        )
        candidates.append((rank, direct_checked_at_text, entry))
    candidates.extend(
        _custom_manifest_candidates(priority_manifest, canonical_ids, direct_checked_by_id)
    )
    candidates.sort(key=lambda item: (item[0], item[1]))
    selected: list[dict[str, Any]] = []
    deferred = 0
    domains: Counter[str] = Counter()
    for _rank, _verified, entry in candidates:
        domain = (urlparse(clean_text(entry.get("jobLink"))).hostname or "").casefold()
        if len(selected) >= max(0, int(max_checks)) or domains[domain] >= max(1, per_domain_limit):
            deferred += 1
            continue
        domains[domain] += 1
        availability_id = clean_text(entry.get("availabilityId"))
        checkpoint = direct_checked_by_id.get(availability_id) or {}
        selected.append(
            {
                "availabilityId": availability_id,
                "jobLink": clean_text(entry.get("jobLink")),
                "scope": clean_text(entry.get("scope")) or "canonical",
                "priority": priorities.get(availability_id)
                or (
                    "overdue"
                    if clean_text(entry.get("availabilityStatus")) == "verification_overdue"
                    else "oldest"
                ),
                "lastVerifiedAt": clean_text(
                    entry.get("availabilityVerifiedAt") or entry.get("lastSeenAt")
                ),
                "lastDirectCheckedAt": checkpoint.get("checkedAt", ""),
            }
        )
    active_count = len(active_rows)
    coverage = verified_recent / active_count if active_count else 1.0
    direct_coverage = direct_checked_recent / active_count if active_count else 1.0
    return {
        "schemaVersion": 1,
        "createdAt": finished_at,
        "mode": "enforced" if direct_enforcement_enabled() else "shadow",
        "selectedCount": len(selected),
        "deferredCount": deferred,
        "degradedCoverage": deferred > 0,
        "perDomainLimit": max(1, int(per_domain_limit)),
        "maxChecks": max(0, int(max_checks)),
        "verifiedWithinSevenDaysCount": verified_recent,
        "activeCount": active_count,
        "verifiedWithinSevenDaysCoverage": round(coverage, 6),
        "healthTargetMet": coverage >= 0.95,
        "directCheckedWithinSevenDaysCount": direct_checked_recent,
        "directCheckedWithinSevenDaysCoverage": round(direct_coverage, 6),
        "directHealthTargetMet": direct_coverage >= 0.95,
        "rows": selected,
    }
