"""Registry state constants and transition helpers."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from src.shared.utils import int_or_default as _coerce_int
from src.shared.utils import now_iso
from src.source_registry_identity import ensure_source_id

REGISTRY_STATE_ACTIVE = "active"
REGISTRY_STATE_PENDING = "pending"
REGISTRY_STATE_REJECTED = "rejected"
REGISTRY_STATES = frozenset(
    {REGISTRY_STATE_ACTIVE, REGISTRY_STATE_PENDING, REGISTRY_STATE_REJECTED}
)
REGISTRY_REASON_MANUAL_SOURCE = "manual_source"
REGISTRY_REASON_MANUAL_SOURCE_VARIANT = "manual_source_variant_added"
REGISTRY_REASON_DISCOVERY_AUTO_APPROVE = "discovery_auto_approve"
REGISTRY_REASON_ROLLBACK = "registry_rollback"
REGISTRY_REASON_RESTORE_REJECTED = "registry_restore_rejected"
REGISTRY_REASON_REJECT = "registry_reject"
REGISTRY_REASON_APPROVE = "registry_approve"
REGISTRY_REASON_DELETE = "registry_delete"
REGISTRY_REASON_FETCH_EMPTY_DEMOTE = "fetch_empty_demote"
REGISTRY_REASON_FETCH_FAILURE_DEMOTE = "fetch_failure_demote"
REGISTRY_REASON_FETCH_FAILURE_RETIRE = "fetch_failure_retire"
REGISTRY_ACTOR_FETCH_FAILURE_RETIREMENT = "fetch_failure_retirement"
REGISTRY_REASON_DUPLICATE_FAMILY = "duplicate_family_weaker_variant"
REGISTRY_REASON_REPEATED_ZERO_JOBS = "repeated_zero_jobs"
REGISTRY_REASON_EVIDENCE_GATED_RETIRE = "evidence_gated_retire"
# The one redirect classification that is terminal. Duplicated as a literal because this
# module must not import source_discovery (source_discovery imports source_registry, so the
# reverse import is a cycle); `tests/test_source_registry_retirement_gate.py` pins the two
# strings equal, which is what keeps the duplication honest.
RETIRE_TERMINAL_CLASSIFICATION = "site_gone_or_moved"
# The second terminal evidence shape: the board answered 404/410 at *both* endpoints --
# the page the fetcher reads and the board root -- with the host itself still answering.
# Nothing was observed to move, so it gets its own name rather than borrowing the redirect
# classification; the gate below checks the endpoints rather than trusting the label.
RETIRE_PROBE_TERMINAL_CLASSIFICATION = "board_not_found"
RETIRE_TERMINAL_HTTP_STATUSES = frozenset({404, 410})
REGISTRY_MIGRATION_V2 = "registry_migration_v2"
# Evidence sources that mark a pending row's probe result as freshly measured in
# this discovery run. The pending re-probe pass stamps its own source; the main
# discovery probe stamps a row it refreshed while merging the run into pending.
REGISTRY_EVIDENCE_SOURCE_PENDING_REPROBE = "pending_reprobe"
REGISTRY_EVIDENCE_SOURCE_DISCOVERY_PROBE = "discovery_run_probe"
REGISTRY_FRESH_EVIDENCE_SOURCES = frozenset(
    {REGISTRY_EVIDENCE_SOURCE_PENDING_REPROBE, REGISTRY_EVIDENCE_SOURCE_DISCOVERY_PROBE}
)
ZERO_JOB_HIDDEN_DEFER_THRESHOLD = 3


def _first_text(*values: Any) -> str:
    for value in values:
        text = str(value or "").strip()
        if text:
            return text
    return ""


def _coerce_state(value: Any, default: str = REGISTRY_STATE_PENDING) -> str:
    token = str(value or "").strip().lower()
    if token in REGISTRY_STATES:
        return token
    return default


def _infer_registry_state(row: dict[str, Any], *, bucket: str = "") -> str:
    bucket_token = str(bucket or "").strip().lower()
    if bucket_token in REGISTRY_STATES:
        return bucket_token
    registry_state = _coerce_state(row.get("registryState"), "")
    if registry_state:
        return registry_state
    candidate_state = str(row.get("candidateState") or "").strip().lower()
    if candidate_state == "live" or bool(row.get("enabledByDefault")):
        return REGISTRY_STATE_ACTIVE
    if candidate_state == "quarantined":
        return REGISTRY_STATE_REJECTED
    if candidate_state == "validated":
        return REGISTRY_STATE_PENDING
    pending_reason = str(row.get("pendingReason") or "").strip().lower()
    if pending_reason:
        return REGISTRY_STATE_PENDING
    quarantine_reason = str(row.get("quarantineReason") or "").strip().lower()
    if quarantine_reason:
        return REGISTRY_STATE_REJECTED
    return REGISTRY_STATE_PENDING


def _infer_pending_reason(row: dict[str, Any], *, registry_state: str, bucket: str = "") -> str:
    current = str(row.get("pendingReason") or "").strip()
    if current:
        return current
    if registry_state == REGISTRY_STATE_ACTIVE:
        return ""
    if registry_state == REGISTRY_STATE_REJECTED:
        return _first_text(
            row.get("quarantineReason"),
            row.get("pendingReason"),
            row.get("reason"),
            REGISTRY_REASON_REJECT,
        )
    bucket_token = str(bucket or "").strip().lower()
    if bucket_token == REGISTRY_STATE_PENDING:
        return _first_text(
            row.get("pendingReason"),
            row.get("discoveryMethod"),
            row.get("manualFallback"),
            REGISTRY_REASON_PENDING_DEFAULT,
        )
    return ""


def _infer_state_changed_at(row: dict[str, Any], *, registry_state: str) -> str:
    return _first_text(
        row.get("stateChangedAt"),
        row.get("approvedAt") if registry_state == REGISTRY_STATE_ACTIVE else "",
        row.get("quarantinedAt") if registry_state == REGISTRY_STATE_REJECTED else "",
        row.get("lastPromotedAt") if registry_state == REGISTRY_STATE_ACTIVE else "",
        row.get("lastDemotedAt") if registry_state != REGISTRY_STATE_ACTIVE else "",
        row.get("manualAddedAt"),
        row.get("discoveredAt"),
        row.get("firstDeferredAt"),
        row.get("lastProbedAt"),
        row.get("updatedAt"),
        row.get("createdAt"),
    )


def _infer_state_changed_by(row: dict[str, Any]) -> str:
    return _first_text(
        row.get("stateChangedBy"),
        row.get("approvedBy"),
        row.get("quarantinedBy"),
        row.get("manualAddedBy"),
        row.get("discoveredBy"),
    )


def _apply_registry_legacy_fields(
    updated: dict[str, Any],
    *,
    registry_state: str,
    state_changed_at: str,
    state_changed_by: str,
    reason: str,
) -> dict[str, Any]:
    updated["registryState"] = registry_state
    updated["pendingReason"] = reason if registry_state != REGISTRY_STATE_ACTIVE else ""
    updated["stateChangedAt"] = state_changed_at
    updated["stateChangedBy"] = state_changed_by
    updated["lastPromotedAt"] = str(updated.get("lastPromotedAt") or "")
    updated["lastDemotedAt"] = str(updated.get("lastDemotedAt") or "")
    if registry_state == REGISTRY_STATE_ACTIVE:
        updated["candidateState"] = "live"
        updated["enabledByDefault"] = True
        updated["approvedAt"] = str(updated.get("approvedAt") or state_changed_at)
        updated["approvedBy"] = str(updated.get("approvedBy") or state_changed_by or "")
        updated["liveAt"] = str(updated.get("liveAt") or state_changed_at)
        updated["quarantinedAt"] = ""
        updated["quarantineReason"] = ""
        updated["lastPromotedAt"] = str(updated.get("lastPromotedAt") or state_changed_at)
    elif registry_state == REGISTRY_STATE_PENDING:
        prior_candidate_state = str(updated.get("candidateState") or "").strip().lower()
        updated["candidateState"] = (
            "hidden"
            if prior_candidate_state == "hidden" or bool(updated.get("hiddenFromDefault"))
            else "validated"
        )
        updated["enabledByDefault"] = False
        updated["approvedAt"] = ""
        updated["approvedBy"] = ""
        updated["liveAt"] = ""
        updated["quarantinedAt"] = ""
        updated["quarantineReason"] = ""
        updated["lastDemotedAt"] = str(updated.get("lastDemotedAt") or state_changed_at)
    else:
        updated["candidateState"] = "quarantined"
        updated["enabledByDefault"] = False
        updated["approvedAt"] = ""
        updated["approvedBy"] = ""
        updated["liveAt"] = ""
        updated["quarantinedAt"] = str(updated.get("quarantinedAt") or state_changed_at)
        updated["quarantineReason"] = str(
            updated.get("quarantineReason") or reason or REGISTRY_REASON_REJECT
        )
        updated["lastDemotedAt"] = str(updated.get("lastDemotedAt") or state_changed_at)
    return updated


def _transition_state_metadata(
    row: dict[str, Any],
    *,
    registry_state: str,
    reason: str,
    actor: str,
    at: str,
) -> dict[str, Any]:
    from src.source_registry_canonicalize import canonicalize_registry_row

    updated = canonicalize_registry_row(row, bucket=registry_state)
    updated["registryState"] = registry_state
    updated["pendingReason"] = reason if registry_state != REGISTRY_STATE_ACTIVE else ""
    updated["stateChangedAt"] = at
    updated["stateChangedBy"] = str(actor or "").strip()
    if registry_state == REGISTRY_STATE_ACTIVE:
        updated["lastPromotedAt"] = at
        updated["lastDemotedAt"] = str(updated.get("lastDemotedAt") or "")
        updated["candidateState"] = "live"
        updated["enabledByDefault"] = True
        updated["approvedAt"] = str(updated.get("approvedAt") or at)
        updated["approvedBy"] = str(updated.get("approvedBy") or actor or "")
        updated["liveAt"] = str(updated.get("liveAt") or at)
        updated["quarantinedAt"] = ""
        updated["quarantineReason"] = ""
        # An active, enabled row cannot also be hidden from the default set: `is_hidden_from_default`
        # reads this flag, and the admin pending listings and the pending provider-migration fetch
        # lane both drop on it, so leaving it set makes a promoted row inert. Promotion out of a
        # duplicate-family demotion inherits the flag, which is how 37 repaired rows ended up with
        # `enabledByDefault: True` and `hiddenFromDefault: True` at once.
        updated["hiddenFromDefault"] = False
    elif registry_state == REGISTRY_STATE_PENDING:
        updated["lastDemotedAt"] = at
        prior_candidate_state = str(updated.get("candidateState") or "").strip().lower()
        updated["candidateState"] = (
            "hidden"
            if prior_candidate_state == "hidden" or bool(updated.get("hiddenFromDefault"))
            else "validated"
        )
        updated["enabledByDefault"] = False
        updated["approvedAt"] = ""
        updated["approvedBy"] = ""
        updated["liveAt"] = ""
        updated["quarantinedAt"] = ""
        updated["quarantineReason"] = ""
    else:
        updated["lastDemotedAt"] = at
        updated["candidateState"] = "quarantined"
        updated["enabledByDefault"] = False
        updated["approvedAt"] = ""
        updated["approvedBy"] = ""
        updated["liveAt"] = ""
        updated["quarantinedAt"] = at
        updated["quarantineReason"] = reason or REGISTRY_REASON_REJECT
    return ensure_source_id(updated)


def _transition_registry_state(
    row: dict[str, Any], *, registry_state: str, reason: str, actor: str, at: str | None
) -> dict[str, Any]:
    fixed_at = str(
        at or row.get("stateChangedAt") or row.get("lastDemotedAt") or row.get("updatedAt") or ""
    )
    return _transition_state_metadata(
        row,
        registry_state=registry_state,
        reason=reason,
        actor=actor,
        at=fixed_at,
    )


def transition_registry_to_active(
    row: dict[str, Any], *, reason: str, actor: str, at: str | None = None
) -> dict[str, Any]:
    return _transition_registry_state(
        row, registry_state=REGISTRY_STATE_ACTIVE, reason=reason, actor=actor, at=at
    )


def transition_registry_to_pending(
    row: dict[str, Any], *, reason: str, actor: str, at: str | None = None
) -> dict[str, Any]:
    return _transition_registry_state(
        row, registry_state=REGISTRY_STATE_PENDING, reason=reason, actor=actor, at=at
    )


def transition_registry_to_rejected(
    row: dict[str, Any], *, reason: str, actor: str, at: str | None = None
) -> dict[str, Any]:
    return _transition_registry_state(
        row, registry_state=REGISTRY_STATE_REJECTED, reason=reason, actor=actor, at=at
    )


def transition_fetch_failure_retire(
    row: dict[str, Any],
    *,
    retired_by: str = REGISTRY_ACTOR_FETCH_FAILURE_RETIREMENT,
    at: str | None = None,
    evidence: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Move a failure-exhausted source to hidden pending with its audit trail.

    The row stays in the pending bucket rather than being deleted so the review path
    can find and approve it again. Hidden flags keep it out of the default tables and
    the auto-approval block reason keeps discovery from silently promoting it back.
    """
    timestamp = str(at or now_iso())
    updated = transition_registry_to_pending(
        row,
        reason=REGISTRY_REASON_FETCH_FAILURE_RETIRE,
        actor=REGISTRY_ACTOR_FETCH_FAILURE_RETIREMENT,
        at=timestamp,
    )
    updated["candidateState"] = "hidden"
    updated["hiddenFromDefault"] = True
    updated["pendingReason"] = REGISTRY_REASON_FETCH_FAILURE_RETIRE
    updated["retiredAt"] = timestamp
    updated["retiredReason"] = REGISTRY_REASON_FETCH_FAILURE_RETIRE
    updated["retiredBy"] = str(retired_by or REGISTRY_ACTOR_FETCH_FAILURE_RETIREMENT)
    if isinstance(evidence, Mapping):
        updated["retirementEvidence"] = dict(evidence)
    return updated


def transition_registry_to_retired(
    row: dict[str, Any],
    *,
    classification: str,
    probe: Mapping[str, Any],
    actor: str,
    at: str | None = None,
) -> dict[str, Any]:
    """Retire a row, but only with terminal evidence.

    The gate lives here rather than in the caller, so no code path can retire a board
    without the evidence the plan requires, in one of two shapes:

    - a ``site_gone_or_moved`` redirect classification (closure or acquisition -- the
      rebrand, migration and downgrade kinds are explicitly *not* terminal), with a
      board-root probe that came back terminal;
    - a ``board_not_found`` probe: the page the fetcher reads *and* the board root both
      answered 404/410, so neither a lone endpoint nor a challenge can carry a retirement.

    Both need a known-good control passing through the same probe. Anything else raises
    rather than retiring: the costliest direction for this decision to err in is retiring
    a live board, and the Bungie rebrand is what that looked like the last time it was
    guessed.
    """
    kind = str(classification or "").strip().lower()
    if kind == RETIRE_TERMINAL_CLASSIFICATION:
        if not bool(probe.get("terminal")):
            raise ValueError("refusing to retire: the board-root probe did not come back terminal")
    elif kind == RETIRE_PROBE_TERMINAL_CLASSIFICATION:
        endpoints = [item for item in probe.get("endpoints") or [] if isinstance(item, Mapping)]
        if (
            not bool(probe.get("terminal"))
            or len({str(item.get("url") or "") for item in endpoints}) < 2
        ):
            raise ValueError(
                "refusing to retire: a board-gone verdict needs both the board root and the "
                "endpoint the fetcher reads"
            )
        if any(item.get("status") not in RETIRE_TERMINAL_HTTP_STATUSES for item in endpoints):
            raise ValueError("refusing to retire: an endpoint did not answer 404/410")
    else:
        raise ValueError(
            f"refusing to retire: classification {classification!r} is not "
            f"{RETIRE_TERMINAL_CLASSIFICATION!r} (a rebrand, migration or downgrade is not terminal)"
        )
    if not bool(probe.get("control_ok")):
        raise ValueError(
            "refusing to retire: the known-good control failed through the same probe, so the "
            "probe proves nothing"
        )
    return transition_registry_to_rejected(
        row,
        reason=REGISTRY_REASON_EVIDENCE_GATED_RETIRE,
        actor=actor,
        at=at,
    )


REGISTRY_REASON_PENDING_DEFAULT = REGISTRY_REASON_MANUAL_SOURCE


def is_hidden_from_default(row: Mapping[str, Any]) -> bool:
    return (
        bool(row.get("hiddenFromDefault"))
        or str(row.get("candidateState") or "").strip().lower() == "hidden"
    )


def is_deferred_pending(row: Mapping[str, Any]) -> bool:
    return (
        bool(row.get("deferred"))
        or bool(_first_text(row.get("deferReason")))
        or bool(_first_text(row.get("firstDeferredAt")))
        or bool(_first_text(row.get("lastDeferredAt")))
        or _coerce_int(row.get("deferCount"), 0) > 0
    )


def _is_hidden_fetch_failure_retired_pending(row: dict[str, Any]) -> bool:
    retired_at = str(row.get("retiredAt") or "").strip()
    return (
        is_hidden_from_default(row)
        and str(row.get("retiredReason") or "").strip() == REGISTRY_REASON_FETCH_FAILURE_RETIRE
        and bool(retired_at)
        and retired_at == str(row.get("stateChangedAt") or "").strip()
    )


def _preserve_hidden_fetch_failure_retirement_reason(
    row: dict[str, Any],
) -> dict[str, Any] | None:
    if not _is_hidden_fetch_failure_retired_pending(row):
        return None
    if str(row.get("pendingReason") or "").strip() != REGISTRY_REASON_FETCH_FAILURE_RETIRE:
        row["pendingReason"] = REGISTRY_REASON_FETCH_FAILURE_RETIRE
    return row


def apply_repeated_zero_job_hide(
    row: dict[str, Any],
    *,
    actor: str = "discovery_zero_job_policy",
    at: str | None = None,
) -> dict[str, Any]:
    """Apply the hide fields after the repeated-zero-job predicate has passed.

    ``hide_repeated_zero_job_pending`` owns the predicate. Callers that already
    have proof the row qualifies, such as a run row the policy hid, use this
    helper so the lifecycle field list has one definition.
    """
    updated = ensure_source_id(dict(row))
    retired = _preserve_hidden_fetch_failure_retirement_reason(updated)
    if retired is not None:
        return retired
    if _infer_registry_state(updated, bucket=REGISTRY_STATE_PENDING) == REGISTRY_STATE_ACTIVE:
        return updated
    timestamp = str(at or now_iso())
    updated["registryState"] = REGISTRY_STATE_PENDING
    updated["candidateState"] = "hidden"
    updated["hiddenFromDefault"] = True
    updated["pendingReason"] = REGISTRY_REASON_REPEATED_ZERO_JOBS
    updated["stateChangedAt"] = str(updated.get("stateChangedAt") or timestamp)
    updated["stateChangedBy"] = str(updated.get("stateChangedBy") or actor)
    updated["lastDemotedAt"] = str(updated.get("lastDemotedAt") or timestamp)
    return updated


def hide_repeated_zero_job_pending(
    row: dict[str, Any],
    *,
    threshold: int = ZERO_JOB_HIDDEN_DEFER_THRESHOLD,
    actor: str = "discovery_zero_job_policy",
    at: str | None = None,
) -> dict[str, Any]:
    updated = ensure_source_id(dict(row))
    retired = _preserve_hidden_fetch_failure_retirement_reason(updated)
    if retired is not None:
        return retired
    jobs_found = max(
        0,
        _coerce_int(updated.get("jobsFound"), 0),
        _coerce_int(updated.get("sampleCount"), 0),
    )
    if jobs_found > 0 or _coerce_int(updated.get("deferCount"), 0) < int(threshold):
        return updated
    return apply_repeated_zero_job_hide(updated, actor=actor, at=at)
