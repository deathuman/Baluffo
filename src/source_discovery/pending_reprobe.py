"""Fresh-evidence re-probe for stale pending registry rows.

Auto-approval reads the probe evidence stored on a pending row, and that evidence
was measured once, when the board was found. A board that was empty or
unreachable on that day stays pending for good, even when it serves openings now.
This leaf owns the bounded re-probe pass: which pending rows are stale, which sit
inside a block cooldown, how a fresh result is written back, and the approval
plan the run reports.

It reuses the registry's existing board identity (``find_board_duplicate``) and
probe evidence projection (``probe_evidence``) instead of restating either.

AI boundary owns: stale-pending selection, the block cooldown, the fresh-evidence
write-back, and the re-probe approval plan.
AI boundary implement in: this leaf; probing stays in probe/probe_runtime and the
finalize stage stays in orchestrator_finalize.py.
AI boundary search before contracts: auto-approval policy, source registry identity,
source registry review evidence, and the discovery finalize stage.
AI boundary verify: ``python -m pytest tests/source_discovery/test_pending_reprobe.py``.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

from src.shared.utils import parse_iso
from src.source_registry_auto_approval import (
    AUTO_APPROVAL_BLOCKED_PENDING_REASONS,
    AUTO_APPROVAL_REPROBE_EVIDENCE_SOURCE,
    is_gamedevmap_row,
    row_has_weak_signal,
)
from src.source_registry_board_identity import find_active_host_duplicate, find_board_duplicate
from src.source_registry_identity import source_identity
from src.source_registry_probe_endpoint import with_probe_endpoint
from src.source_registry_review import probe_evidence

from .config import PENDING_REPROBE_PER_RUN, PENDING_REPROBE_TIME_SLICE_S

# The measured probe cost is 287 ms/probe (136 s probe stage / 473 probes, run
# discovery_36fe4b918e). The default is a 30 s slice (~104 probes/run), which
# clears the measured 2,283-row pending table in ~22 runs instead of 57 at 40/run.
# DEFAULT_REPROBE_PER_RUN is a legacy explicit count cap only; 0 means time slices.
DEFAULT_REPROBE_PER_RUN = PENDING_REPROBE_PER_RUN
DEFAULT_REPROBE_TIME_SLICE_S = PENDING_REPROBE_TIME_SLICE_S
# Stored evidence younger than this is an answer, not a question.
STALE_EVIDENCE_HOURS = 24
# A moment-limited server must not be retried on every run.
BLOCK_STATUSES = frozenset({403, 429, 451})
# A row that fails for an HTTP reason waits longer than the normal freshness
# window before the next try, then settles after the same failure repeats.
REPEAT_FAILURE_BACKOFF_HOURS = 48
REPEAT_FAILURE_BACKOFF_CAP_HOURS = 168
REPEAT_FAILURE_SETTLE_COUNT = 2
_SETTLE_ON_REPEAT_STATUSES = frozenset({404, 410, 500, 502, 503, 504})
# Errors that name the row itself, not the board: no request can be built, so no
# amount of waiting will produce a different answer.
_UNUSABLE_ERROR_PREFIXES = ("missing adapter or url", "invalid ")

DECISION_APPROVE = "approve"
DECISION_KEEP_PENDING = "keep_pending"

_TRANSPORT_ERROR_TOKENS = (
    "timed out",
    "timeout",
    "connection reset",
    "connection refused",
    "connection aborted",
    "connection closed",
    "remote end closed",
    "network is unreachable",
    "name or service not known",
    "no address associated",
    "temporary failure",
    "certificate verify failed",
    "sslv3",
)

# Fields the probe writes on the candidate it was given; they are the fresh result's
# own detail and are copied back onto the pending row.
_PROBE_COPY_BACK_FIELDS = (
    "lastProbeCountReason",
    "lastProbeCountConfidence",
    "lastReliableJobsFound",
    "lastProbeSampleUrls",
    "lastProbeWeakSignal",
)

# Stored evidence that must not decide the new answer.
_STALE_EVIDENCE_FIELDS = (
    "lastProbeError",
    "lastProbeStatus",
    "lastProbeWeakSignal",
    "lastProbeHttpStatus",
    "weakSignal",
    "deferred",
    "deferReason",
)


@dataclass(frozen=True)
class PendingReprobePolicy:
    """Measured time slice plus optional explicit count cap for the re-probe pass."""

    per_run: int = DEFAULT_REPROBE_PER_RUN
    time_budget_s: float = DEFAULT_REPROBE_TIME_SLICE_S

    @property
    def enabled(self) -> bool:
        return self.per_run > 0 or self.time_budget_s > 0


def resolve_pending_reprobe_policy(config: Mapping[str, Any] | None) -> PendingReprobePolicy:
    """Read the time slice and optional count cap; both 0 turns the pass off."""
    source = config if isinstance(config, Mapping) else {}
    try:
        per_run = max(0, int(source.get("pendingReprobePerRun", DEFAULT_REPROBE_PER_RUN)))
    except (TypeError, ValueError, OverflowError):
        per_run = DEFAULT_REPROBE_PER_RUN
    try:
        time_budget_s = max(
            0.0,
            float(source.get("pendingReprobeTimeBudgetSeconds", DEFAULT_REPROBE_TIME_SLICE_S)),
        )
    except (TypeError, ValueError, OverflowError):
        time_budget_s = DEFAULT_REPROBE_TIME_SLICE_S
    return PendingReprobePolicy(per_run=per_run, time_budget_s=time_budget_s)


def estimate_runs_to_clear(waiting: int, done_this_run: int) -> int | None:
    """Estimated runs left at this run's throughput; None when nothing was done."""
    waiting_count = max(0, int(waiting))
    done_count = max(0, int(done_this_run))
    if waiting_count <= 0:
        return 0
    if done_count <= 0:
        return None
    return max(1, (waiting_count + done_count - 1) // done_count)


@dataclass(frozen=True)
class PendingReprobeSelection:
    """Rows inside the slice, rows settled, and the full stale backlog count."""

    rows: list[dict[str, Any]] = field(default_factory=list)
    settled_count: int = 0
    settled_by_reason: dict[str, int] = field(default_factory=dict)
    stale_count: int = 0
    oldest_evidence_at: str = ""
    oldest_age_seconds: float | None = None
    oldest_unselected_at: str = ""
    oldest_unselected_age_seconds: float | None = None


def _attempt_stamps(row: Mapping[str, Any]) -> tuple[str, str]:
    """``(last probe stamp, last attempt stamp)`` for a pending row.

    A row with no probe stamp falls back to the review projection's last attempt,
    so a row whose only evidence is a fetch is still measured.
    """
    evidence = probe_evidence(dict(row))
    attempt_stamp = str(evidence.get("lastAttemptAt") or "").strip()
    probe_stamp = str(row.get("lastProbedAt") or attempt_stamp).strip()
    return probe_stamp, attempt_stamp or probe_stamp


def _age_hours(stamp: str, *, at: str) -> float | None:
    then = parse_iso(stamp)
    now = parse_iso(at)
    if then is None or now is None:
        return None
    return (now - then).total_seconds() / 3600.0


def evidence_stamp(row: Mapping[str, Any]) -> str:
    """The row's stored probe-evidence timestamp (oldest age source)."""
    return _attempt_stamps(row)[0]


def waiting_age_seconds(row: Mapping[str, Any], *, at: str) -> float | None:
    """Age in seconds of a waiting row's stored evidence, or None when unknown."""
    stamp = evidence_stamp(row)
    hours = _age_hours(stamp, at=at) if stamp else None
    return None if hours is None else round(hours * 3600.0, 1)


def _probe_status_code(row: Mapping[str, Any]) -> int | None:
    from .probe import parse_probe_status

    evidence = probe_evidence(dict(row))
    for value in (
        row.get("lastProbeStatus"),
        row.get("lastProbeHttpStatus"),
        evidence.get("status"),
    ):
        text = str(value or "").strip()
        if not text:
            continue
        code = parse_probe_status(text)
        if code is None and text.isdigit():
            code = int(text)
        if code is not None:
            return code
    # Older rows stored the status only inside the error text.
    return _status_from_error(str(row.get("lastProbeError") or evidence.get("error") or ""))


def _is_transport_error(text: str) -> bool:
    lowered = str(text or "").lower()
    return bool(lowered) and any(token in lowered for token in _TRANSPORT_ERROR_TOKENS)


def is_unusable_probe_error(error: str) -> bool:
    """True when the stored row itself stops the probe from building a request."""
    text = str(error or "").strip().lower()
    return bool(text) and text.startswith(_UNUSABLE_ERROR_PREFIXES)


def _status_from_error(error: str) -> int | None:
    """The HTTP status the failure names, including a bare code after a URL."""
    from .probe import parse_probe_status

    text = str(error or "")
    status = parse_probe_status(text)
    if status is not None:
        return status
    # A bare code after a URL, but not a port (`:443`) or part of a longer number.
    match = re.search(r"(?<![:/\d])([45]\d{2})(?!\d)", text)
    return int(match.group(1)) if match else None


def _failure_signature(error: str, status: int | None) -> str:
    """A stable name for one failure, so a repeat is recognisable."""
    if status is not None:
        return f"http:{status}"
    lowered = " ".join(str(error or "").lower().split())
    return f"error:{lowered[:80]}"


def _next_backoff_stamp(at: str, repeat: int) -> str:
    then = parse_iso(at)
    if then is None:
        return ""
    hours = min(
        REPEAT_FAILURE_BACKOFF_CAP_HOURS,
        REPEAT_FAILURE_BACKOFF_HOURS * (2 ** max(0, repeat - 1)),
    )
    return (then + timedelta(hours=hours)).isoformat()


def probe_ended_in_block(row: Mapping[str, Any]) -> bool:
    """True when the last probe ended in a block or a transport error.

    A block is a moment-limited server saying "not now": 403/429/451. A transport
    error is the request never arriving. Neither is evidence about the board, so
    the row is retried once the cooldown expires rather than every run.
    """
    if _probe_status_code(row) in BLOCK_STATUSES:
        return True
    evidence = probe_evidence(dict(row))
    error = str(row.get("lastProbeError") or evidence.get("error") or "")
    return _is_transport_error(error)


def settled_reason(row: Mapping[str, Any], *, at: str) -> str:
    """Why this row is not re-probed, or ``""`` when it is stale enough.

    A settled row and a failure backoff are read first: both are answers about
    this row, and neither may be reset by the normal 24-hour window.
    """
    settled = str(row.get("probeSettledReason") or "").strip()
    if settled:
        return settled
    # A row the registry already marked as another source's duplicate cannot be
    # approved by a probe; the approval rule keeps it pending for review anyway.
    if str(row.get("duplicateOfSourceId") or "").strip():
        return "duplicate_of_existing"
    if "duplicate" in str(row.get("pendingReason") or "").strip().lower():
        return "duplicate_of_existing"
    next_at = str(row.get("nextReprobeAt") or "").strip()
    if next_at:
        remaining = _age_hours(next_at, at=at)
        if remaining is not None and remaining < 0:
            return "probe_backoff"
    probe_stamp, attempt_stamp = _attempt_stamps(row)
    attempt_age = _age_hours(attempt_stamp, at=at)
    if probe_ended_in_block(row) and attempt_age is not None and attempt_age < STALE_EVIDENCE_HOURS:
        return "block_cooldown"
    probe_age = _age_hours(probe_stamp, at=at)
    if probe_age is not None and probe_age < STALE_EVIDENCE_HOURS:
        return "fresh_evidence"
    return ""


def _evidence_sort_key(row: Mapping[str, Any]) -> tuple[int, float]:
    then = parse_iso(_attempt_stamps(row)[0])
    return (0, 0.0) if then is None else (1, then.timestamp())


def select_stale_rows(
    rows: Sequence[Mapping[str, Any]],
    *,
    limit: int,
    at: str,
) -> PendingReprobeSelection:
    """Pick up to ``limit`` stale pending rows, oldest evidence first.

    The whole pending table is scanned even when ``limit`` stops selection, so the
    report can show the real stale backlog and estimated runs to clear. Rows past
    the limit stay untouched for the next run; they are never silently dropped.
    """
    ordered = sorted(
        (dict(row) for row in rows if isinstance(row, Mapping)),
        key=_evidence_sort_key,
    )
    selected: list[dict[str, Any]] = []
    settled: dict[str, int] = {}
    stale_count = 0
    max_selected = max(0, int(limit))
    oldest_evidence_at = ""
    oldest_age_seconds: float | None = None
    oldest_unselected_at = ""
    oldest_unselected_age_seconds: float | None = None
    for row in ordered:
        reason = settled_reason(row, at=at)
        if reason:
            settled[reason] = settled.get(reason, 0) + 1
            continue
        stale_count += 1
        stamp = evidence_stamp(row)
        age_hours = _age_hours(stamp, at=at) if stamp else None
        age_seconds = None if age_hours is None else round(age_hours * 3600.0, 1)
        if stale_count == 1:
            oldest_evidence_at = stamp
            oldest_age_seconds = age_seconds
        if len(selected) < max_selected:
            selected.append(row)
        elif not oldest_unselected_at:
            oldest_unselected_at = stamp
            oldest_unselected_age_seconds = age_seconds
    return PendingReprobeSelection(
        rows=selected,
        settled_count=sum(settled.values()),
        settled_by_reason=settled,
        stale_count=stale_count,
        oldest_evidence_at=oldest_evidence_at,
        oldest_age_seconds=oldest_age_seconds,
        oldest_unselected_at=oldest_unselected_at,
        oldest_unselected_age_seconds=oldest_unselected_age_seconds,
    )


# Fields a registry id of the shape ``adapter:field:value`` records, and which an
# older row may have lost in a schema change. Restoring them from the row's own id
# is reading that row's declared locator, not inventing a new one.
_ID_LOCATOR_FIELDS = frozenset(
    {
        "account",
        "api_url",
        "board_url",
        "company_id",
        "feed_url",
        "listing_url",
        "site_path",
        "slug",
        "subdomain",
        "tenant",
    }
)


def _url_from_row_id(row: Mapping[str, Any]) -> str:
    parts = str(row.get("id") or row.get("sourceId") or "").strip().split(":", 2)
    if len(parts) != 3:
        return ""
    tail = parts[2].strip()
    return tail if tail.startswith(("http://", "https://")) else ""


def _restore_locator_from_id(candidate: dict[str, Any]) -> None:
    parts = str(candidate.get("id") or "").strip().split(":", 2)
    if len(parts) != 3:
        return
    field_name, value = parts[1].strip(), parts[2].strip()
    if (
        field_name in _ID_LOCATOR_FIELDS
        and value
        and not str(candidate.get(field_name) or "").strip()
    ):
        candidate[field_name] = value


def _first_page(row: Mapping[str, Any]) -> str:
    pages = row.get("pages")
    if not isinstance(pages, list):
        return ""
    return next((str(page).strip() for page in pages if str(page or "").strip()), "")


def probe_input(row: Mapping[str, Any]) -> dict[str, Any]:
    """A copy of a pending row shaped for the existing probe.

    Stored evidence is stripped first: a previous weak flag or a queue deferral
    from the run that found the board must not decide the new answer.
    """
    candidate = with_probe_endpoint(dict(row))
    _restore_locator_from_id(candidate)
    if not str(candidate.get("listing_url") or "").strip():
        url = (
            _url_from_row_id(candidate)
            or _first_page(candidate)
            or str(candidate.get("careersUrl") or candidate.get("url") or "").strip()
        )
        if url:
            candidate["listing_url"] = url
    for key in _STALE_EVIDENCE_FIELDS:
        candidate.pop(key, None)
    return candidate


def _row_key(row: Mapping[str, Any]) -> str:
    return str(row.get("id") or row.get("sourceId") or source_identity(dict(row)) or "").strip()


def _apply_positive_result(row: dict[str, Any], *, jobs_found: int) -> None:
    jobs = max(0, int(jobs_found))
    row["jobsFound"] = jobs
    row["sampleCount"] = jobs
    row["lastProbeStatus"] = "ok"
    row["lastProbeError"] = ""
    # A fresh answer clears the failure bookkeeping and any earlier settlement.
    for key in (
        "probeSettledReason",
        "probeSettledAt",
        "probeRepeatFailureCount",
        "probeFailureSignature",
        "probeLastFailureAt",
        "nextReprobeAt",
    ):
        row.pop(key, None)
    # A queue deferral belonged to the run that found the board, not to the board.
    row.pop("deferred", None)
    row.pop("deferReason", None)
    if not bool(row.get("lastProbeWeakSignal")):
        row.pop("weakSignal", None)


def _apply_failed_result(row: dict[str, Any], *, error: str, at: str) -> None:
    text = str(error or "probe failed")[:300]
    status = _status_from_error(text)
    previous_status = _probe_status_code(row)
    previous_signature = str(row.get("probeFailureSignature") or "").strip()
    row["lastProbeStatus"] = str(status) if status is not None else "error"
    row["lastProbeError"] = text
    if status is not None:
        row["lastProbeHttpStatus"] = status
    if is_unusable_probe_error(text):
        # The row cannot build a request. Waiting cannot change that answer.
        row["jobsFound"] = 0
        row["sampleCount"] = 0
        row["probeSettledReason"] = "unusable_source"
        row["probeSettledAt"] = at
        row["lastProbeCountReason"] = "probe_unusable_source"
        row.pop("nextReprobeAt", None)
        return
    signature = _failure_signature(text, status)
    previous_count = int(row.get("probeRepeatFailureCount") or 0)
    if previous_signature and previous_signature == signature:
        repeat = max(2, previous_count + 1)
    elif not previous_signature and status is not None and previous_status == status:
        # The stored failure is the first sighting; this result is the second.
        repeat = 2
    else:
        repeat = 1
    row["probeRepeatFailureCount"] = repeat
    row["probeFailureSignature"] = signature
    row["probeLastFailureAt"] = at
    if status in BLOCK_STATUSES:
        # A moment-limited server keeps its short cooldown, not a settlement.
        row.pop("probeSettledReason", None)
        row.pop("nextReprobeAt", None)
        return
    if status in _SETTLE_ON_REPEAT_STATUSES and repeat >= REPEAT_FAILURE_SETTLE_COUNT:
        row["jobsFound"] = 0
        row["sampleCount"] = 0
        row["probeSettledReason"] = f"repeated_failure:{status}"
        row["probeSettledAt"] = at
        row["lastProbeCountReason"] = "probe_repeated_failure"
        row.pop("nextReprobeAt", None)
        return
    # Back off before the next try: 48h after the first failure, then doubling.
    row["nextReprobeAt"] = _next_backoff_stamp(at, repeat)


def apply_probe_result(
    row: Mapping[str, Any],
    result: tuple[dict[str, Any], bool, int, str, int],
    *,
    at: str,
) -> dict[str, Any]:
    """Write one fresh probe result onto a pending row.

    The row keeps its identity and lifecycle. Only the evidence fields change, and
    the row is stamped with the evidence source so auto-approval can tell a
    freshly measured row from one carrying a stored conflict-demote reason.
    """
    probe_row, ok, jobs_found, error, _duration_ms = result
    updated = dict(row)
    keep_gamedevmap_weak = is_gamedevmap_row(updated) and row_has_weak_signal(updated)
    for field_name in _PROBE_COPY_BACK_FIELDS:
        if field_name in probe_row:
            updated[field_name] = probe_row[field_name]
        else:
            updated.pop(field_name, None)
    updated["probeEvidenceSource"] = AUTO_APPROVAL_REPROBE_EVIDENCE_SOURCE
    updated["reprobeEvidenceAt"] = at
    updated["lastProbedAt"] = at
    if ok:
        _apply_positive_result(updated, jobs_found=jobs_found)
        if keep_gamedevmap_weak:
            # A gamedevmap row that entered as weak is not promoted by a probe
            # result that loses the stored weak evidence; it stays review-only.
            updated["weakSignal"] = True
            updated["lastProbeWeakSignal"] = True
    else:
        _apply_failed_result(updated, error=error, at=at)
    return updated


def merge_results(
    rows: Sequence[Mapping[str, Any]],
    results: Sequence[tuple[dict[str, Any], bool, int, str, int]],
    *,
    at: str,
) -> list[dict[str, Any]]:
    """Return ``rows`` with every available fresh result written onto its own row."""
    by_key = {
        _row_key(probe_row): result
        for result in results
        for probe_row in (result[0],)
        if _row_key(probe_row)
    }
    merged: list[dict[str, Any]] = []
    for row in rows:
        result = by_key.get(_row_key(row))
        merged.append(apply_probe_result(row, result, at=at) if result else dict(row))
    return merged


@dataclass(frozen=True)
class PendingReprobeDecision:
    """What the rule does with one re-probed row, and why."""

    source_id: str
    action: str
    reason: str
    jobs: int
    conflict_demote_reason: str = ""


def _jobs_found(row: Mapping[str, Any]) -> int:
    for key in ("jobsFound", "sampleCount", "lastJobsFound"):
        try:
            value = int(row.get(key) or 0)
        except (TypeError, ValueError):
            value = 0
        if value > 0:
            return value
    return 0


def conflict_demote_reason(row: Mapping[str, Any]) -> str:
    """The stored conflict-demote token on this row, or ``""``."""
    for value in (row.get("pendingReason"), row.get("stateChangedBy"), row.get("approvedBy")):
        token = str(value or "").strip().lower()
        if token in AUTO_APPROVAL_BLOCKED_PENDING_REASONS:
            return token
    return ""


def decide(
    row: Mapping[str, Any],
    *,
    active_rows: Sequence[Mapping[str, Any]] = (),
    pending_rows: Sequence[Mapping[str, Any]] = (),
) -> PendingReprobeDecision:
    """Approve only on fresh jobs with no active and no other pending twin.

    A conflict-demote reason is not consulted as a veto. It can only lose the tie:
    when a duplicate or a weak signal is also present the row stays pending for
    review, and when nothing else objects the fresh measurement decides.
    """
    identity = source_identity(dict(row))
    jobs = _jobs_found(row)
    conflict = conflict_demote_reason(row)
    if jobs <= 0:
        return PendingReprobeDecision(identity, DECISION_KEEP_PENDING, "no_jobs", 0, conflict)
    if row_has_weak_signal(dict(row)):
        return PendingReprobeDecision(
            identity, DECISION_KEEP_PENDING, "weak_signal", jobs, conflict
        )
    matched, bucket = find_board_duplicate(
        row,
        active_rows=active_rows,
        pending_rows=pending_rows,
        exclude_ids=[identity] if identity else [],
    )
    if matched is None:
        host_match = find_active_host_duplicate(row, active_rows=active_rows)
        if host_match is not None:
            matched, bucket = host_match, "active"
    if matched is not None:
        reason = f"duplicate_of_{bucket or 'existing'}"
        return PendingReprobeDecision(identity, DECISION_KEEP_PENDING, reason, jobs, conflict)
    return PendingReprobeDecision(identity, DECISION_APPROVE, "fresh_jobs", jobs, conflict)


def approval_plan(
    rows: Sequence[Mapping[str, Any]],
    *,
    active_rows: Sequence[Mapping[str, Any]] = (),
    pending_rows: Sequence[Mapping[str, Any]] = (),
) -> list[PendingReprobeDecision]:
    """The rule's decision for every re-probed row, in input order."""
    return [
        decide(row, active_rows=active_rows, pending_rows=pending_rows)
        for row in rows
        if isinstance(row, Mapping)
    ]


__all__ = [
    "DECISION_APPROVE",
    "DECISION_KEEP_PENDING",
    "DEFAULT_REPROBE_PER_RUN",
    "DEFAULT_REPROBE_TIME_SLICE_S",
    "STALE_EVIDENCE_HOURS",
    "PendingReprobeDecision",
    "PendingReprobePolicy",
    "PendingReprobeSelection",
    "apply_probe_result",
    "approval_plan",
    "conflict_demote_reason",
    "decide",
    "estimate_runs_to_clear",
    "merge_results",
    "probe_ended_in_block",
    "probe_input",
    "resolve_pending_reprobe_policy",
    "select_stale_rows",
    "settled_reason",
]
