"""Discovery auto-approval policy for source registry candidates.

AI boundary owns: source discovery auto-approval decisions, candidate merging, link hints, and approval evidence.
AI boundary implement in: this file for auto-approval policy; registry persistence and discovery crawling stay in sibling modules.
AI boundary search before contracts: source registry policy, discovery reports, source policy routes, and auto-approval tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused source registry auto-approval tests.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any, cast

from src.shared.json_shapes import as_json_list, as_json_object, json_object_rows
from src.shared.utils import now_iso
from src.source_registry_board_identity import find_active_host_duplicate, find_board_duplicate
from src.source_registry_identity import (
    source_family_key,
    source_identity,
    static_listing_url_aliases,
    unique_sources,
)
from src.source_registry_io import load_json_object, save_json_atomic
from src.source_registry_state import (
    REGISTRY_EVIDENCE_SOURCE_PENDING_REPROBE,
    REGISTRY_FRESH_EVIDENCE_SOURCES,
    REGISTRY_REASON_DISCOVERY_AUTO_APPROVE,
    transition_registry_to_active,
)

AUTO_APPROVAL_STRONG_ADAPTERS = frozenset({"greenhouse", "lever", "ashby"})
AUTO_APPROVAL_SECONDARY_ADAPTERS = frozenset({"bamboohr", "workday"})
AUTO_APPROVAL_CAP_DEFER_REASONS = frozenset({"adapter_cap", "domain_cap", "top_n_cap"})
AUTO_APPROVAL_EXISTING_MATCH_REASONS = frozenset(
    {"existing_registry_match", "existing_family_match"}
)
AUTO_APPROVAL_BLOCKED_PENDING_REASONS = frozenset(
    {
        "registry_conflict_safe_auto_demote",
        "registry_conflict_adjudication_auto_demote",
        "fetch_failure_retire",
    }
)
# Stamped by the discovery finalize re-probe pass on a pending row whose evidence it
# just measured, or by the pending merge when the main discovery probe refreshed
# the row in this run. A stored conflict-demote reason on such a row only loses a tie.
AUTO_APPROVAL_REPROBE_EVIDENCE_SOURCE = REGISTRY_EVIDENCE_SOURCE_PENDING_REPROBE


def _normalize_discovery_health_status(value: Any) -> str:
    token = str(value or "").strip().lower()
    if token in {"healthy", "success"}:
        return "ok"
    if token in {"failed", "failure"}:
        return "error"
    return token


def _curated_seed_audit_evidence(row: dict[str, Any]) -> int:
    """Recorded openings for a curated seed row, when one was measured.

    Some boards serve openings that no HTTP probe can see. Measured across the
    curated static boards: the runtime's own static fetcher keeps 80 jobs from
    `careers.wbd.com/jobs`, while `static_probe_evidence` reads that same page as
    zero -- and rendering it in a browser does not help either, because the content
    arrives via a further request the landing page never issues.

    A curated seed row carries `coverageAuditOpenings`, recorded when the board was
    found serving those specific openings, so it is an independent positive
    observation rather than an inference from a zero. Returning it here keeps the
    repo's rule intact -- a probe zero is still never read as "this board is empty" --
    it just is not the *only* evidence consulted.

    Deliberately narrow: curated-seed rows only. A scraped candidate has no such
    record, so this cannot quietly approve anything discovered at scale.
    """
    if str(row.get("discoveryStage") or "") != "curated_seed":
        return 0
    try:
        return max(0, int(row.get("coverageAuditOpenings") or 0))
    except (TypeError, ValueError):
        return 0


def _discovery_jobs_count(row: dict[str, Any], report: dict[str, Any] | None = None) -> int:
    report_row = as_json_object(report)
    for value in (
        row.get("jobsFound"),
        row.get("sampleCount"),
        report_row.get("jobsFound"),
        report_row.get("sampleCount"),
    ):
        try:
            numeric = int(value or 0)
        except (TypeError, ValueError):
            numeric = 0
        if numeric > 0:
            return numeric
    return _curated_seed_audit_evidence(row)


def _discovery_row_has_blocking_error(
    row: dict[str, Any], report: dict[str, Any] | None = None
) -> bool:
    report_row = as_json_object(report)
    last_probe_error = str(
        report_row.get("lastProbeError") or row.get("lastProbeError") or ""
    ).strip()
    if last_probe_error:
        return True
    status = _normalize_discovery_health_status(
        report_row.get("_lastStatus")
        or report_row.get("status")
        or row.get("_lastStatus")
        or row.get("status")
    )
    return status == "error"


def _discovery_row_has_blocking_state(
    row: dict[str, Any], report: dict[str, Any] | None = None
) -> bool:
    report_row = as_json_object(report)
    candidate_state = str(row.get("candidateState") or "").strip().lower()
    report_candidate_state = str(report_row.get("candidateState") or "").strip().lower()
    return candidate_state in {"quarantined", "rejected"} or report_candidate_state in {
        "quarantined",
        "rejected",
    }


def _rank_reason_tokens(row: dict[str, Any]) -> set[str]:
    return {
        str(item or "").strip()
        for item in as_json_list(row.get("rankReasons") or row.get("reasons"))
        if str(item or "").strip()
    }


def _row_has_blocked_auto_approval_reason(row: dict[str, Any]) -> bool:
    reason_tokens = {
        str(row.get("pendingReason") or "").strip().lower(),
        str(row.get("stateChangedBy") or "").strip().lower(),
        str(row.get("approvedBy") or "").strip().lower(),
    }
    return bool(reason_tokens & AUTO_APPROVAL_BLOCKED_PENDING_REASONS)


def _has_fresh_reprobe_evidence(
    row: dict[str, Any], report_row: dict[str, Any] | None = None
) -> bool:
    evidence_source = str(
        row.get("probeEvidenceSource")
        or as_json_object(report_row).get("probeEvidenceSource")
        or ""
    ).strip()
    return evidence_source in REGISTRY_FRESH_EVIDENCE_SOURCES


def _conflict_veto_applies(row: dict[str, Any], report_row: dict[str, Any] | None = None) -> bool:
    """True when a stored conflict-demote reason still vetoes this row.

    The reason was recorded against the evidence the board carried then, so on its
    own it kept a good row out for good. Once the discovery finalize pass has
    re-probed the row, the reason only loses a tie: the job-count, weak-signal and
    board-duplicate checks below still decide, and a real duplicate of an active
    row still does not approve.
    """
    return _row_has_blocked_auto_approval_reason(row) and not _has_fresh_reprobe_evidence(
        row, report_row
    )


def _static_alias_keys(row: dict[str, Any]) -> set[str]:
    family_key = source_family_key(row)
    if not family_key:
        return set()
    return {f"{family_key}\t{alias}" for alias in static_listing_url_aliases(row)}


def _has_active_static_alias(
    row: dict[str, Any],
    *,
    active_aliases: set[str],
    moved_aliases: set[str],
) -> bool:
    aliases = _static_alias_keys(row)
    return bool(aliases and (aliases & active_aliases or aliases & moved_aliases))


def _static_alias_blocks_auto_approval(
    row: dict[str, Any],
    row_id: str,
    *,
    active_aliases: set[str],
    moved_aliases: set[str],
    blocked_ids: set[str],
) -> bool:
    if not _has_active_static_alias(
        row,
        active_aliases=active_aliases,
        moved_aliases=moved_aliases,
    ):
        return False
    if row_id:
        blocked_ids.add(row_id)
    return True


def _append_auto_approved_row(
    moved: list[dict[str, Any]],
    moved_ids: set[str],
    moved_static_aliases: set[str],
    row: dict[str, Any],
    *,
    row_id: str,
    approved_at: str,
    promotion_reason: str,
) -> None:
    moved_ids.add(row_id)
    approved_row = _stamp_live_transition(
        row,
        approved_by="discovery_auto_approve",
        approved_at=approved_at,
        promotion_reason=promotion_reason,
    )
    moved.append(approved_row)
    moved_static_aliases.update(_static_alias_keys(approved_row))


def is_gamedevmap_row(row: dict[str, Any]) -> bool:
    """True when a row came from the gamedevmap directory scrape."""
    for value in (
        row.get("discoveryMethod"),
        row.get("sourceDirectory"),
        row.get("evidenceSource"),
        row.get("pendingReason"),
    ):
        if "gamedevmap" in str(value or "").strip().lower():
            return True
    probe = as_json_object(row.get("probeEvidence"))
    return "gamedevmap" in str(probe.get("sourceDetail") or "").strip().lower()


def row_has_weak_signal(row: dict[str, Any], report_row: dict[str, Any] | None = None) -> bool:
    """Weak-signal check shared by auto-approval and the pending re-probe rule."""
    report = as_json_object(report_row)
    if any(
        bool(source.get(key))
        for source in (row, report)
        for key in ("weakSignal", "lastProbeWeakSignal")
    ):
        return True
    confidence = (
        str(row.get("lastProbeCountConfidence") or report.get("lastProbeCountConfidence") or "")
        .strip()
        .lower()
    )
    return bool(confidence and confidence != "high")


def _pending_row_is_auto_approvable(
    row: dict[str, Any], *, report_row: dict[str, Any] | None = None
) -> bool:
    """Return True when a pending discovery row has concrete approval evidence.

    weakSignal and gamedevmap weak rows remain review-only even when they have
    job evidence. Report-side queue throttles such as domain_cap do not override
    a clean pending row.
    """
    report = as_json_object(report_row)
    if _conflict_veto_applies(row, report_row):
        return False
    if bool(row.get("deferred")):
        return False
    if row_has_weak_signal(row, report):
        return False
    if _discovery_row_has_blocking_state(row, report):
        return False
    if _discovery_jobs_count(row, report) <= 0:
        return False
    if _discovery_row_has_blocking_error(row, report):
        return False
    return True


def _cap_deferred_candidate_is_auto_approvable(row: dict[str, Any]) -> bool:
    if not bool(row.get("deferred")):
        return False
    defer_reason = str(row.get("deferReason") or row.get("dropReason") or "").strip()
    if defer_reason not in AUTO_APPROVAL_CAP_DEFER_REASONS:
        return False
    if row_has_weak_signal(row):
        return False
    if _discovery_row_has_blocking_state(row):
        return False
    if _discovery_jobs_count(row) <= 0:
        return False
    if _discovery_row_has_blocking_error(row):
        return False
    if _rank_reason_tokens(row) & AUTO_APPROVAL_EXISTING_MATCH_REASONS:
        return False
    return True


def _stamp_live_transition(
    row: dict[str, Any], *, approved_by: str, approved_at: str, promotion_reason: str = ""
) -> dict[str, Any]:
    updated = cast(
        dict[str, Any],
        transition_registry_to_active(
            row,
            reason=promotion_reason or REGISTRY_REASON_DISCOVERY_AUTO_APPROVE,
            actor=approved_by,
            at=approved_at,
        ),
    )
    if promotion_reason:
        updated["promotionReason"] = str(promotion_reason)
    return updated


def _report_candidate_is_live(row: dict[str, Any]) -> bool:
    if str(row.get("candidateState") or "").strip().lower() == "live":
        return True
    registry_state = str(row.get("registryState") or "").strip().lower()
    changed_by = str(row.get("stateChangedBy") or row.get("approvedBy") or "").strip()
    return registry_state == "active" and changed_by == "discovery_auto_approve"


def sync_report_approval_counts(report: dict[str, Any], approved_count: int) -> None:
    """Write the real approval count and the matching live candidate count."""
    summary = as_json_object(report.get("summary"))
    runtime = as_json_object(report.get("runtime"))
    normalized_approved = max(0, int(approved_count or 0))
    live_count = sum(
        1 for row in json_object_rows(report.get("candidates")) if _report_candidate_is_live(row)
    )
    summary["approvedCandidateCount"] = normalized_approved
    summary["liveCandidateCount"] = live_count
    report["summary"] = summary
    runtime_auto = dict(as_json_object(runtime.get("autoApproval")))
    runtime_auto["approvedCount"] = normalized_approved
    report["runtime"] = {**runtime, "autoApproval": runtime_auto}


def _promotion_reason_for_candidate(row: dict[str, Any]) -> str:
    adapter = str(row.get("adapter") or "").strip().lower()
    confidence = str(row.get("confidence") or "").strip().lower()
    promotion_lane = str(row.get("promotionLane") or "").strip().lower()
    evidence_score = max(0, int(row.get("evidenceScore") or 0))
    jobs_found = max(0, int(row.get("jobsFound") or row.get("sampleCount") or 0))
    rank_reasons = {
        str(item or "").strip()
        for item in as_json_list(row.get("rankReasons") or row.get("reasons"))
        if str(item or "").strip()
    }

    if bool(row.get("deferred")):
        defer_reason = str(row.get("deferReason") or row.get("dropReason") or "").strip()
        if defer_reason in AUTO_APPROVAL_CAP_DEFER_REASONS:
            if rank_reasons & AUTO_APPROVAL_EXISTING_MATCH_REASONS:
                return "skipped_existing_family_match"
            if jobs_found > 0:
                return "cap_deferred_jobs_found"
        return "deferred_candidate"
    if row_has_weak_signal(row):
        return "weak_candidate"

    if adapter in AUTO_APPROVAL_STRONG_ADAPTERS:
        if (
            promotion_lane == "structured_batch"
            and confidence in {"high", "medium"}
            and jobs_found > 0
            and "structured_batch_family" in rank_reasons
        ):
            return "structured_batch_family"
        return "structured_batch_gate"

    if adapter in AUTO_APPROVAL_SECONDARY_ADAPTERS:
        if (
            jobs_found > 0
            and "structured_family" in rank_reasons
            and (confidence == "high" or evidence_score >= 26)
        ):
            return "structured_family_high_confidence"
        return "structured_family_gate"

    return "manual_review_only"


def _active_static_alias_keys(rows: list[dict[str, Any]]) -> set[str]:
    return {alias for row in rows if isinstance(row, dict) for alias in _static_alias_keys(row)}


def _board_duplicate_blocks_approval(
    row: dict[str, Any],
    *,
    active_rows: list[dict[str, Any]],
    pending_rows: list[dict[str, Any]],
    moved_rows: list[dict[str, Any]],
    blocked_ids: set[str],
    duplicates: list[dict[str, Any]],
) -> bool:
    """Block an auto-approval whose board already exists, and record the match."""
    matched, matched_state = find_board_duplicate(
        row,
        active_rows=[*active_rows, *moved_rows],
        pending_rows=pending_rows,
        exclude_ids=[source_identity(row)],
    )
    if matched is None:
        matched = find_active_host_duplicate(row, active_rows=[*active_rows, *moved_rows])
        matched_state = "active" if matched is not None else ""
    if matched is None:
        return False
    row_id = source_identity(row)
    if row_id:
        blocked_ids.add(row_id)
    duplicates.append(
        {
            "sourceId": row_id,
            "matchedSourceId": source_identity(matched),
            "matchedState": matched_state or "active",
            "reason": "duplicate_of_existing",
        }
    )
    return True


PENDING_WAIT_REASON_AUTO_APPROVAL_DISABLED = "auto_approval_disabled"


def _pending_wait_reason(
    row: dict[str, Any],
    report_row: dict[str, Any] | None = None,
    *,
    blocked_reason: str = "",
) -> str:
    """Explain why a pending row was not approved, in one stored token."""
    if blocked_reason:
        return blocked_reason
    report = as_json_object(report_row)
    if _conflict_veto_applies(row, report_row):
        for value in (row.get("pendingReason"), row.get("stateChangedBy"), row.get("approvedBy")):
            token = str(value or "").strip().lower()
            if token in AUTO_APPROVAL_BLOCKED_PENDING_REASONS:
                return token
        return "conflict_veto"
    if bool(row.get("deferred")):
        return "deferred_candidate"
    if row_has_weak_signal(row, report):
        return "weak_signal"
    if _discovery_row_has_blocking_state(row, report):
        return "blocking_state"
    if _discovery_jobs_count(row, report) <= 0:
        return "no_jobs"
    if _discovery_row_has_blocking_error(row, report):
        return "probe_error"
    return "manual_review"


def _with_pending_wait_reason(row: dict[str, Any], reason: str) -> dict[str, Any]:
    """Keep a stored reason; fill a blank one so no pending row waits silently."""
    updated = dict(row)
    if not str(updated.get("pendingReason") or "").strip():
        updated["pendingReason"] = reason
    return updated


def _auto_approve_pending_rows(
    pending_rows: list[dict[str, Any]],
    *,
    report_candidates_by_id: dict[str, dict[str, Any]],
    approved_at: str,
    active_static_aliases: set[str],
    active_rows: list[dict[str, Any]] | None = None,
    blocked_ids: set[str] | None = None,
    duplicates: list[dict[str, Any]] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], set[str], set[str], set[str]]:
    moved: list[dict[str, Any]] = []
    remaining: list[dict[str, Any]] = []
    moved_ids: set[str] = set()
    moved_static_aliases: set[str] = set()
    blocked_ids = set(blocked_ids or ())
    active_rows = list(active_rows or [])
    duplicates = duplicates if duplicates is not None else []
    for row in pending_rows:
        row_id = source_identity(row)
        if row_id and row_id in blocked_ids:
            remaining.append(_with_pending_wait_reason(row, "routing_conflict"))
            continue
        report_row = report_candidates_by_id.get(row_id)
        merged_row = dict(report_row or row)
        promotion_reason = _promotion_reason_for_candidate(merged_row)
        if row_id and _conflict_veto_applies(row, report_row):
            blocked_ids.add(row_id)
        if _pending_row_is_auto_approvable(row, report_row=report_row) and (
            _board_duplicate_blocks_approval(
                row,
                active_rows=active_rows,
                pending_rows=pending_rows,
                moved_rows=moved,
                blocked_ids=blocked_ids,
                duplicates=duplicates,
            )
        ):
            remaining.append(_with_pending_wait_reason(row, "duplicate_of_existing"))
            continue
        if _static_alias_blocks_auto_approval(
            row,
            row_id,
            active_aliases=active_static_aliases,
            moved_aliases=moved_static_aliases,
            blocked_ids=blocked_ids,
        ):
            remaining.append(_with_pending_wait_reason(row, "static_alias_duplicate"))
            continue
        if _pending_row_is_auto_approvable(row, report_row=report_row):
            _append_auto_approved_row(
                moved,
                moved_ids,
                moved_static_aliases,
                row,
                row_id=row_id,
                approved_at=approved_at,
                promotion_reason=promotion_reason,
            )
        else:
            remaining.append(_with_pending_wait_reason(row, _pending_wait_reason(row, report_row)))
    return moved, remaining, moved_ids, moved_static_aliases, blocked_ids


def _auto_approve_report_candidates(
    report_candidate_rows: list[dict[str, Any]],
    *,
    active_ids: set[str],
    moved_ids: set[str],
    moved: list[dict[str, Any]],
    moved_static_aliases: set[str],
    blocked_ids: set[str],
    approved_at: str,
    active_static_aliases: set[str],
    active_rows: list[dict[str, Any]] | None = None,
    pending_rows: list[dict[str, Any]] | None = None,
    duplicates: list[dict[str, Any]] | None = None,
) -> None:
    active_rows = list(active_rows or [])
    pending_rows = list(pending_rows or [])
    duplicates = duplicates if duplicates is not None else []
    for row in report_candidate_rows:
        row_id = source_identity(row)
        if not row_id or row_id in active_ids or row_id in moved_ids:
            continue
        if row_id in blocked_ids:
            continue
        if not _cap_deferred_candidate_is_auto_approvable(row):
            continue
        if _board_duplicate_blocks_approval(
            row,
            active_rows=active_rows,
            pending_rows=pending_rows,
            moved_rows=moved,
            blocked_ids=blocked_ids,
            duplicates=duplicates,
        ):
            continue
        if _static_alias_blocks_auto_approval(
            row,
            row_id,
            active_aliases=active_static_aliases,
            moved_aliases=moved_static_aliases,
            blocked_ids=blocked_ids,
        ):
            continue
        _append_auto_approved_row(
            moved,
            moved_ids,
            moved_static_aliases,
            row,
            row_id=row_id,
            approved_at=approved_at,
            promotion_reason=_promotion_reason_for_candidate(row),
        )


def apply_discovery_auto_approval(
    state: dict[str, list[dict[str, Any]]],
    report: dict[str, Any],
    *,
    auto_approve_enabled: bool,
    approval_state_path: Path,
    record_approval_state: bool = True,
    blocked_ids: set[str] | None = None,
    now_iso_fn: Callable[[], str] | None = now_iso,
) -> tuple[dict[str, list[dict[str, Any]]], int]:
    auto_approval_blocked_ids = {
        str(value).strip() for value in (blocked_ids or set()) if str(value).strip()
    }
    normalized_state = {
        bucket: unique_sources(dict(row) for row in json_object_rows(state.get(bucket)))
        for bucket in ("active", "pending", "rejected")
    }
    summary = as_json_object(report.get("summary"))
    runtime = as_json_object(report.get("runtime"))
    runtime_auto = as_json_object(runtime.get("autoApproval"))
    report_candidates = as_json_list(report.get("candidates"))
    report_candidate_rows = json_object_rows(report_candidates)
    report_candidates_by_id = {
        source_identity(row): row for row in report_candidate_rows if source_identity(row)
    }
    approved_at = str(now_iso_fn() if callable(now_iso_fn) else now_iso())
    moved: list[dict[str, Any]] = []
    remaining: list[dict[str, Any]] = []
    moved_ids: set[str] = set()
    blocked_auto_approval_ids: set[str] = set(auto_approval_blocked_ids)
    active_ids = {
        source_identity(row) for row in normalized_state["active"] if source_identity(row)
    }
    active_static_aliases = _active_static_alias_keys(normalized_state["active"])
    approval_duplicates: list[dict[str, Any]] = []

    if auto_approve_enabled:
        (
            moved,
            remaining,
            moved_ids,
            moved_static_aliases,
            blocked_auto_approval_ids,
        ) = _auto_approve_pending_rows(
            normalized_state["pending"],
            report_candidates_by_id=report_candidates_by_id,
            approved_at=approved_at,
            active_static_aliases=active_static_aliases,
            active_rows=normalized_state["active"],
            blocked_ids=auto_approval_blocked_ids,
            duplicates=approval_duplicates,
        )
        _auto_approve_report_candidates(
            report_candidate_rows,
            active_ids=active_ids,
            moved_ids=moved_ids,
            moved=moved,
            moved_static_aliases=moved_static_aliases,
            blocked_ids=blocked_auto_approval_ids,
            approved_at=approved_at,
            active_static_aliases=active_static_aliases,
            active_rows=normalized_state["active"],
            pending_rows=remaining,
            duplicates=approval_duplicates,
        )
        remaining = [row for row in remaining if source_identity(row) not in moved_ids]
        # A discovery write-dedupe duplicate is not pending, so the pending
        # loop never saw it. Block its report stamp here and report the match.
        existing_approval_duplicate_ids = {
            str(item.get("sourceId") or "") for item in approval_duplicates
        }
        for row in report_candidate_rows:
            row_id = source_identity(row)
            if (
                not row_id
                or not bool(row.get("registryWriteDuplicate"))
                or row_id in existing_approval_duplicate_ids
            ):
                continue
            blocked_auto_approval_ids.add(row_id)
            approval_duplicates.append(
                {
                    "sourceId": row_id,
                    "matchedSourceId": str(row.get("duplicateOfExistingSourceId") or ""),
                    "matchedState": str(row.get("duplicateOfExistingState") or ""),
                    "reason": "duplicate_of_existing",
                }
            )
        next_state = {
            "active": unique_sources([*normalized_state["active"], *moved]),
            "pending": unique_sources(remaining),
            "rejected": unique_sources(normalized_state["rejected"]),
        }
    else:
        next_state = {
            "active": normalized_state["active"],
            "pending": [
                _with_pending_wait_reason(row, PENDING_WAIT_REASON_AUTO_APPROVAL_DISABLED)
                for row in normalized_state["pending"]
            ],
            "rejected": normalized_state["rejected"],
        }

    # One source of truth: approvals are the rows moved from pending to active now.
    approved_count = len(moved)
    runtime_auto = dict(runtime_auto)
    runtime_auto["enabled"] = bool(auto_approve_enabled)
    runtime = dict(runtime)
    runtime["autoApproval"] = runtime_auto
    report["runtime"] = runtime
    approval_duplicate_by_id = {
        str(item.get("sourceId") or ""): item
        for item in approval_duplicates
        if str(item.get("sourceId") or "")
    }
    if approval_duplicates:
        summary["approvalDedupeCount"] = len(approval_duplicates)
        report["approvalDedupe"] = {
            "duplicateCount": len(approval_duplicates),
            "examples": approval_duplicates[:10],
        }

    if report_candidates:
        next_candidates: list[Any] = []
        for row in report_candidates:
            if not isinstance(row, dict):
                next_candidates.append(row)
                continue
            row_id = source_identity(row)
            promotion_reason = _promotion_reason_for_candidate(row)
            updated_row = dict(row)
            if promotion_reason:
                updated_row["promotionReason"] = promotion_reason
            approval_duplicate = approval_duplicate_by_id.get(row_id)
            if approval_duplicate is not None:
                updated_row.update(
                    {
                        "approvalDedupeReason": "duplicate_of_existing",
                        "approvalDedupeMatchedSourceId": str(
                            approval_duplicate.get("matchedSourceId") or ""
                        ),
                        "approvalDedupeMatchedState": str(
                            approval_duplicate.get("matchedState") or ""
                        ),
                    }
                )
            if row_id in moved_ids or (
                approval_duplicate is None
                and row_id not in blocked_auto_approval_ids
                and _pending_row_is_auto_approvable(updated_row)
            ):
                updated_row = _stamp_live_transition(
                    updated_row,
                    approved_by="discovery_auto_approve",
                    approved_at=approved_at,
                    promotion_reason=promotion_reason,
                )
            next_candidates.append(updated_row)
        report["candidates"] = next_candidates

    sync_report_approval_counts(report, approved_count)

    if auto_approve_enabled and moved and record_approval_state:
        approval_state = load_json_object(approval_state_path, {"approvedSinceLastRun": 0})
        approval_state["approvedSinceLastRun"] = (
            int(approval_state.get("approvedSinceLastRun") or 0) + approved_count
        )
        save_json_atomic(approval_state_path, approval_state)

    return next_state, approved_count
