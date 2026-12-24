"""Pending-approval review projection: duplicate chains and probe evidence.

The registry stays flat.  This leaf only derives review annotations for the
Admin pending table: a chain of rows that share a family signal, an exact-board
duplicate marker, and the last probe/fetch evidence.  Nothing here mutates the
registry or deletes a row.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from src.source_registry_board_identity import board_identity, chain_identity
from src.source_registry_identity import source_identity
from src.source_registry_pending_pool import pending_pool_counts
from src.source_registry_state import is_deferred_pending, is_hidden_from_default

_ATTEMPT_FIELDS = (
    ("probe", "lastProbedAt"),
    ("fetch", "lastFetchedAt"),
    ("fetch", "lastRunAt"),
    ("check", "lastCheckedAt"),
    ("fetch", "lastSeenInFetchAt"),
    ("fetch", "lastSuccessfulFetchAt"),
)
_STATUS_FIELDS = ("_lastStatus", "lastStatus", "lastProbeStatus", "status")
_ERROR_FIELDS = ("_lastError", "lastProbeError", "lastError", "error")
_COUNT_FIELDS = (
    "_lastKeptCount",
    "lastKeptCount",
    "_lastFetchedCount",
    "lastFetchedCount",
    "lastJobsFound",
    "jobsFound",
    "sampleCount",
)


def _text(value: Any, limit: int = 400) -> str:
    return str(value or "").strip()[:limit]


def _first_text(row: Mapping[str, Any], keys: Sequence[str], limit: int = 400) -> str:
    for key in keys:
        value = _text(row.get(key), limit)
        if value:
            return value
    return ""


def _first_count(row: Mapping[str, Any]) -> int | None:
    for key in _COUNT_FIELDS:
        if key not in row:
            continue
        value = row.get(key)
        if value is None or isinstance(value, bool):
            continue
        try:
            return max(0, int(value))
        except (TypeError, ValueError, OverflowError):
            continue
    return None


def _attempt_sort_key(value: str) -> tuple[int, float, str]:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return (0, 0.0, value)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return (1, parsed.timestamp(), value)


def _last_attempt(row: Mapping[str, Any]) -> tuple[str, str]:
    best = ("", "")
    best_key: tuple[int, float, str] | None = None
    for kind, key in _ATTEMPT_FIELDS:
        value = _text(row.get(key))
        if not value:
            continue
        sort_key = _attempt_sort_key(value)
        if best_key is None or sort_key > best_key:
            best = (value, kind)
            best_key = sort_key
    return best


def _provenance(row: Mapping[str, Any]) -> tuple[str, str]:
    # `detectedProviderFamily` is adapter inference, not migration provenance.
    # Only the migration link fields or the advisory flag classify a row as
    # migrated.
    migration_detail = (
        _text(row.get("migrationSourceName"))
        or _text(row.get("migrationSourceIdentity"))
        or _text(row.get("providerStagingCandidateId"))
    )
    if migration_detail or bool(row.get("createdFromAdvisory")):
        return "migration", migration_detail

    method = _text(row.get("discoveryMethod")).lower()
    manual_by = _text(row.get("manualAddedBy"))
    changed_by = _text(row.get("stateChangedBy")).lower()
    if (
        method in {"manual", "admin"}
        or manual_by
        or _text(row.get("manualAddedAt"))
        or bool(row.get("manualFallback"))
        or changed_by.startswith(("registry_manual", "admin_"))
    ):
        return "admin", manual_by or method or changed_by

    discovery_detail = " / ".join(
        value
        for value in (
            _text(row.get("discoveryMethod")),
            _text(row.get("discoveryStage")),
        )
        if value
    )
    if discovery_detail or _text(row.get("discoveredAt")) or "discovery" in changed_by:
        return "discovery", discovery_detail or changed_by
    return "unknown", changed_by


def probe_evidence(row: Mapping[str, Any]) -> dict[str, Any]:
    """Describe what the last probe or fetch actually established.

    ``neverFetched`` is true only when no attempt time, status, error or posting
    count exists.  The caller can then say "Never fetched" instead of showing a
    row of empty fields.
    """
    last_attempt_at, attempt_kind = _last_attempt(row)
    status = _first_text(row, _STATUS_FIELDS)
    error = _first_text(row, _ERROR_FIELDS, limit=240)
    jobs_found = _first_count(row)
    source, source_detail = _provenance(row)
    has_evidence = bool(last_attempt_at or status or error or jobs_found is not None)
    return {
        "hasEvidence": has_evidence,
        "neverFetched": not has_evidence,
        "lastAttemptAt": last_attempt_at,
        "attemptKind": attempt_kind,
        "status": status,
        "error": error,
        "jobsFound": jobs_found,
        "source": source,
        "sourceDetail": source_detail,
    }


def _chain_id(key: str) -> str:
    return "chain-" + hashlib.sha1(key.encode("utf-8")).hexdigest()[:16]


@dataclass(frozen=True)
class PendingReviewIndex:
    annotations: dict[str, dict[str, Any]]
    chains: dict[str, dict[str, Any]]
    pending_count: int
    chain_count: int
    chain_row_count: int
    exact_duplicate_count: int
    without_evidence_count: int
    hidden_count: int
    deferred_count: int
    parked_count: int
    review_backlog_count: int
    parked_by_reason: dict[str, int]
    review_backlog_by_reason: dict[str, int]

    def summary_counts(self) -> dict[str, Any]:
        return {
            "pendingCount": self.pending_count,
            "pendingChainCount": self.chain_count,
            "pendingChainRowCount": self.chain_row_count,
            "pendingExactDuplicateCount": self.exact_duplicate_count,
            "pendingWithoutFetchEvidenceCount": self.without_evidence_count,
            "hiddenPendingCount": self.hidden_count,
            "deferredPendingCount": self.deferred_count,
            "pendingParkedCount": self.parked_count,
            "pendingReviewBacklogCount": self.review_backlog_count,
            "pendingParkedByReason": dict(self.parked_by_reason),
            "pendingReviewBacklogByReason": dict(self.review_backlog_by_reason),
        }


def _exact_duplicate_matches(
    active_rows: Sequence[dict[str, Any]],
    pending_rows: Sequence[dict[str, Any]],
) -> dict[str, tuple[str, str]]:
    """Map each pending row that repeats a board to its canonical row and state."""
    exact_matches: dict[str, tuple[str, str]] = {}
    active_by_identity: dict[str, tuple[str, str]] = {}
    for row in active_rows:
        key = board_identity(row)
        if key:
            active_by_identity.setdefault(key, (source_identity(row), "active"))
    pending_by_identity: dict[str, tuple[str, str]] = {}
    for row in pending_rows:
        identity = source_identity(row)
        key = board_identity(row)
        matched = active_by_identity.get(key) or pending_by_identity.get(key)
        if matched is not None:
            exact_matches[identity] = matched
        elif key:
            pending_by_identity[key] = (identity, "pending")
    return exact_matches


def _chain_groups(
    pending_rows: Sequence[dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    groups: dict[str, dict[str, Any]] = {}
    for row in pending_rows:
        signal, key, label = chain_identity(row)
        if not signal or not key:
            continue
        group = groups.setdefault(
            key,
            {"key": key, "signal": signal, "label": label, "rows": []},
        )
        group["rows"].append(row)
    return groups


def _chains_from_groups(
    groups: Mapping[str, Mapping[str, Any]],
) -> tuple[dict[str, dict[str, Any]], dict[str, str]]:
    chains: dict[str, dict[str, Any]] = {}
    chains_by_row: dict[str, str] = {}
    for group in groups.values():
        rows = group["rows"]
        if len(rows) < 2:
            continue
        cid = _chain_id(group["key"])
        chains[cid] = {
            "signal": group["signal"],
            "label": group["label"],
            "rows": rows,
        }
        for row in rows:
            chains_by_row[source_identity(row)] = cid
    return chains, chains_by_row


def _review_annotation(
    identity: str,
    evidence: Mapping[str, Any],
    exact_matches: Mapping[str, tuple[str, str]],
    chains_by_row: Mapping[str, str],
    chains: Mapping[str, Mapping[str, Any]],
) -> dict[str, Any]:
    annotation: dict[str, Any] = {
        "probeEvidence": dict(evidence),
        "approvalBlocked": identity in exact_matches,
    }
    exact = exact_matches.get(identity)
    if exact is not None:
        annotation["approvalBlockReason"] = "exact_duplicate"
        annotation["exactDuplicateOfSourceId"] = exact[0]
        annotation["exactDuplicateOfState"] = exact[1]

    row_chain_id = chains_by_row.get(identity)
    if not row_chain_id:
        return annotation
    chain = chains[row_chain_id]
    members = [
        {
            "id": source_identity(member),
            "name": _text(member.get("name") or member.get("studio"), 160),
            "adapter": _text(member.get("adapter"), 40),
            "exactDuplicate": source_identity(member) in exact_matches,
        }
        for member in chain["rows"]
    ]
    approvable_members = [member for member in members if not member["exactDuplicate"]]
    annotation["duplicateChain"] = {
        "chainId": row_chain_id,
        "signal": chain["signal"],
        "label": chain["label"],
        "memberCount": len(members),
        "approvableMemberCount": len(approvable_members),
        "exactDuplicateCount": len(members) - len(approvable_members),
        "members": members,
    }
    return annotation


def build_pending_review_index(
    state: Mapping[str, Sequence[Mapping[str, Any]]],
) -> PendingReviewIndex:
    """Derive chain, duplicate and evidence annotations for every pending row."""
    pending_rows = [dict(row) for row in state.get("pending", []) if isinstance(row, Mapping)]
    active_rows = [dict(row) for row in state.get("active", []) if isinstance(row, Mapping)]
    exact_matches = _exact_duplicate_matches(active_rows, pending_rows)
    groups = _chain_groups(pending_rows)
    chains, chains_by_row = _chains_from_groups(groups)

    annotations: dict[str, dict[str, Any]] = {}
    without_evidence = 0
    for row in pending_rows:
        identity = source_identity(row)
        evidence = probe_evidence(row)
        if evidence["neverFetched"]:
            without_evidence += 1
        annotations[identity] = _review_annotation(
            identity, evidence, exact_matches, chains_by_row, chains
        )

    pending_pool = pending_pool_counts(pending_rows)
    return PendingReviewIndex(
        annotations=annotations,
        chains=chains,
        pending_count=len(pending_rows),
        chain_count=len(chains),
        chain_row_count=sum(len(chain["rows"]) for chain in chains.values()),
        exact_duplicate_count=len(exact_matches),
        without_evidence_count=without_evidence,
        hidden_count=sum(1 for row in pending_rows if is_hidden_from_default(row)),
        deferred_count=sum(1 for row in pending_rows if is_deferred_pending(row)),
        parked_count=int(pending_pool["pendingParkedCount"]),
        review_backlog_count=int(pending_pool["pendingReviewBacklogCount"]),
        parked_by_reason=dict(pending_pool["pendingParkedByReason"]),
        review_backlog_by_reason=dict(pending_pool["pendingReviewBacklogByReason"]),
    )


def apply_pending_review_annotations(
    rows: Sequence[Mapping[str, Any]],
    index: PendingReviewIndex,
) -> list[dict[str, Any]]:
    """Copy table rows and add review fields without dropping existing ones."""
    annotated: list[dict[str, Any]] = []
    for row in rows:
        item = dict(row)
        identity = source_identity(item)
        review = index.annotations.get(identity)
        if review is None:
            item["probeEvidence"] = probe_evidence(item)
            item["approvalBlocked"] = False
        else:
            item.update(review)
        annotated.append(item)
    return annotated


def pending_chain_rows(
    state: Mapping[str, Sequence[Mapping[str, Any]]],
    chain_id: str,
    *,
    review: PendingReviewIndex | None = None,
) -> tuple[list[dict[str, Any]], str, set[str]]:
    """Return the current members of one chain and its exact-duplicate ids."""
    index = review or build_pending_review_index(state)
    chain = index.chains.get(_text(chain_id, 80))
    if chain is None:
        return [], "", set()
    rows = [dict(row) for row in chain["rows"]]
    exact_ids = {
        source_identity(row)
        for row in rows
        if index.annotations.get(source_identity(row), {}).get("approvalBlocked")
    }
    return rows, str(chain["signal"]), exact_ids


__all__ = [
    "PendingReviewIndex",
    "apply_pending_review_annotations",
    "build_pending_review_index",
    "pending_chain_rows",
    "probe_evidence",
]
