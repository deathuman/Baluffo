"""Exact availability identity preparation and private conflict quarantine."""

from __future__ import annotations

import hashlib
import json
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import cache, partial
from pathlib import Path
from typing import Any

from src.jobs.common.url import (
    fingerprint_normalized_url,
    is_public_normalized_url,
)
from src.jobs.models import CanonicalJob
from src.jobs.row_payload import row_payload
from src.jobs.text_utils import clean_text, normalize_url
from src.pipeline_io import write_atomic_if_changed
from src.shared.json_io import read_json

IDENTITY_QUARANTINE_ARTIFACT_NAME = "jobs-availability-identity-quarantine.json"
IDENTITY_QUARANTINE_SCHEMA_VERSION = 2
IDENTITY_QUARANTINE_LIMIT = 2_000
IDENTITY_QUARANTINE_DAYS = 30

_LIFECYCLE_FIELDS = (
    "availabilityStatus",
    "availabilityCheckedAt",
    "availabilityVerifiedAt",
    "availabilityUnavailableAt",
    "availabilityEvidence",
    "availabilityClosureOrigin",
    "availabilityTransitionId",
    "status",
    "firstSeenAt",
    "lastSeenAt",
    "removedAt",
)


@dataclass(frozen=True)
class AvailabilityIdentityPreparation:
    rows: list[CanonicalJob]
    observed_rows: list[CanonicalJob]
    lifecycle_rows: dict[str, dict[str, Any]]
    quarantine_additions: dict[str, dict[str, Any]]
    summary: dict[str, Any]


class AvailabilityIdentityPreflightError(ValueError):
    """Bounded identity-integrity failure safe to project into runtime reports."""

    error_code = "availability_identity_preflight_failed"

    def __init__(self, *, reason: str, summary: Mapping[str, Any] | None = None) -> None:
        super().__init__(self.error_code)
        self.reason = clean_text(reason) or "identity_invariant_failed"
        self.summary = dict(summary or {})


def _source_alias(row: Mapping[str, Any]) -> str:
    source = clean_text(row.get("source"))
    source_job_id = clean_text(row.get("sourceJobId"))
    if not source or not source_job_id:
        return ""
    return f"source:{source.casefold()}:{source_job_id.casefold()}"


def _url_alias_uncached(job_link: Any) -> str:
    # One normalisation per link, shared by both answers about it: `is_public_job_url`
    # and `fingerprint_url` each normalise the raw URL before they do anything else.
    normalized = normalize_url(job_link)
    if not normalized or not is_public_normalized_url(normalized):
        return ""
    value = fingerprint_normalized_url(normalized)
    return f"url:{value}" if value else ""


# A preflight asks for each row's URL alias about a dozen times across its passes,
# and the URL caches underneath hold 4,096 entries -- a fraction of a live run's
# ~80k distinct links -- so every pass re-parsed the same URLs as cache misses.
# One alias per distinct link per run caps that work at the distinct-link count.
# The cache is cleared when the run ends, so its peak is the run's own working set
# and nothing survives into the next refresh.
@cache
def _url_alias_for_link(job_link: str) -> str:
    return _url_alias_uncached(job_link)


def _url_alias(row: Mapping[str, Any]) -> str:
    job_link = row.get("jobLink")
    if isinstance(job_link, str):
        return _url_alias_for_link(job_link)
    return _url_alias_uncached(job_link)


def _availability_id(alias: str) -> str:
    if not alias:
        return ""
    digest = hashlib.sha256(alias.encode("utf-8")).hexdigest()[:32]
    return f"availability_{digest}"


def _row_identity_token(row: Mapping[str, Any]) -> str:
    return _url_alias(row) or _source_alias(row)


def _lifecycle_alias_ids(
    lifecycle_rows: Mapping[str, Mapping[str, Any]],
) -> dict[str, set[str]]:
    aliases: dict[str, set[str]] = defaultdict(set)
    for key, entry in lifecycle_rows.items():
        availability_id = clean_text(entry.get("availabilityId"))
        if not availability_id:
            continue
        candidates = [clean_text(key), _source_alias(entry), _url_alias(entry)]
        stored = entry.get("availabilityAliases")
        if isinstance(stored, list):
            candidates.extend(clean_text(item) for item in stored)
        candidates.append(f"availability:{availability_id}")
        for alias in candidates:
            if alias:
                aliases[alias].add(availability_id)
    return aliases


def _candidate_existing_id(row: Mapping[str, Any], alias_ids: Mapping[str, set[str]]) -> str:
    existing = clean_text(row.get("availabilityId"))
    if existing:
        return existing
    candidates: set[str] = set()
    for alias in (_source_alias(row), _url_alias(row)):
        ids = alias_ids.get(alias, set())
        if len(ids) == 1:
            candidates.update(ids)
    return next(iter(candidates)) if len(candidates) == 1 else ""


def _compact_lifecycle(entry: Mapping[str, Any]) -> dict[str, Any]:
    return {
        field: entry.get(field)
        for field in _LIFECYCLE_FIELDS
        if entry.get(field) not in (None, "", {}, [])
    }


def _find_identity_conflicts(
    payload_rows: Sequence[Mapping[str, Any]], alias_ids: Mapping[str, set[str]]
) -> tuple[set[str], set[str]]:
    source_tokens: dict[str, set[str]] = defaultdict(set)
    candidates_by_id: dict[str, set[str]] = defaultdict(set)
    candidates_by_token: dict[str, set[str]] = defaultdict(set)
    for row in payload_rows:
        source_alias = _source_alias(row)
        token = _row_identity_token(row)
        if source_alias and token:
            source_tokens[source_alias].add(token)
        candidate = _candidate_existing_id(row, alias_ids)
        if candidate and token:
            candidates_by_id[candidate].add(token)
            candidates_by_token[token].add(candidate)
    conflicting_sources = {alias for alias, tokens in source_tokens.items() if len(tokens) > 1}
    contaminated = {
        availability_id for availability_id, tokens in candidates_by_id.items() if len(tokens) > 1
    }
    contaminated.update(
        candidate
        for candidates in candidates_by_token.values()
        if len(candidates) > 1
        for candidate in candidates
    )
    return conflicting_sources, contaminated


def _chosen_identity(
    row: Mapping[str, Any],
    *,
    candidate: str,
    contaminated_ids: set[str],
    conflicting_source_aliases: set[str],
) -> str:
    if candidate and candidate not in contaminated_ids:
        return candidate
    source_alias = _source_alias(row)
    if source_alias and source_alias not in conflicting_source_aliases:
        return _availability_id(source_alias)
    url_alias = _url_alias(row)
    if url_alias:
        return _availability_id(url_alias)
    return ""


def _build_identity_assignments(
    payload_rows: Sequence[Mapping[str, Any]],
    *,
    alias_ids: Mapping[str, set[str]],
    contaminated_ids: set[str],
    conflicting_source_aliases: set[str],
) -> tuple[dict[str, str], dict[str, set[str]], dict[str, dict[str, set[str]]], int]:
    identity_by_token: dict[str, str] = {}
    replacement_ids: dict[str, set[str]] = defaultdict(set)
    replacement_urls: dict[str, dict[str, set[str]]] = defaultdict(lambda: defaultdict(set))
    repaired_count = 0
    for row in payload_rows:
        candidate = _candidate_existing_id(row, alias_ids)
        chosen = _chosen_identity(
            row,
            candidate=candidate,
            contaminated_ids=contaminated_ids,
            conflicting_source_aliases=conflicting_source_aliases,
        )
        token = _row_identity_token(row)
        if token and chosen:
            identity_by_token[token] = chosen
        if candidate not in contaminated_ids or not chosen:
            continue
        replacement_ids[candidate].add(chosen)
        url_alias = _url_alias(row)
        if url_alias:
            replacement_urls[candidate][chosen].add(url_alias.removeprefix("url:"))
        repaired_count += 1
    return identity_by_token, replacement_ids, replacement_urls, repaired_count


def _apply_prepared_identity(
    row: CanonicalJob,
    *,
    identity_by_token: Mapping[str, str],
    conflicting_source_aliases: set[str],
) -> CanonicalJob:
    payload = row.to_dict()
    availability_id = identity_by_token.get(_row_identity_token(payload), "")
    source_alias = _source_alias(payload)
    if not availability_id and source_alias and source_alias not in conflicting_source_aliases:
        availability_id = _availability_id(source_alias)
    payload["availabilityId"] = availability_id
    return CanonicalJob.from_mapping(payload)


def _post_assignment_repair_plan(
    rows: Sequence[CanonicalJob],
) -> tuple[set[str], dict[str, str], dict[str, str]]:
    # ponytail: materialize only (availability_id, token, url_alias) per row —
    # the full row.to_dict() per pass was keeping 40k+ dicts alive across the
    # repair phase. Two small dicts + a set fit comfortably in memory at peak.
    ids_to_tokens: dict[str, set[str]] = defaultdict(set)
    url_alias_by_token: dict[str, str] = {}
    token_by_row: dict[int, str] = {}
    for idx, canonical_row in enumerate(rows):
        payload_availability_id = clean_text(getattr(canonical_row, "availabilityId", ""))
        if not payload_availability_id:
            continue
        row = row_payload(canonical_row)
        token = _row_identity_token(row)
        if token:
            ids_to_tokens[payload_availability_id].add(token)
            url_alias = _url_alias(row)
            if token and url_alias:
                url_alias_by_token[token] = url_alias
        token_by_row[idx] = token
    contaminated_ids = {
        availability_id for availability_id, tokens in ids_to_tokens.items() if len(tokens) > 1
    }
    replacements: dict[str, str] = {}
    rejected_tokens: dict[str, str] = {}
    for idx, canonical_row in enumerate(rows):
        payload_availability_id = clean_text(getattr(canonical_row, "availabilityId", ""))
        if payload_availability_id not in contaminated_ids:
            continue
        token = token_by_row.get(idx, "")
        url_alias = url_alias_by_token.get(token, "")
        if url_alias:
            replacements[token] = _availability_id(url_alias)
        elif token:
            rejected_tokens[token] = "post_assignment_identity_conflict_without_public_url"
    return contaminated_ids, replacements, rejected_tokens


def _apply_post_assignment_repair(
    row: CanonicalJob,
    *,
    contaminated_ids: set[str],
    replacements: Mapping[str, str],
) -> CanonicalJob:
    payload = row.to_dict()
    if clean_text(payload.get("availabilityId")) not in contaminated_ids:
        return row
    payload["availabilityId"] = replacements.get(_row_identity_token(payload), "")
    return CanonicalJob.from_mapping(payload)


def _build_quarantine_additions(
    *,
    contaminated_ids: set[str],
    lifecycle_rows: Mapping[str, Mapping[str, Any]],
    replacement_ids: Mapping[str, set[str]],
    replacement_urls: Mapping[str, Mapping[str, set[str]]],
    detected_at: str,
) -> dict[str, dict[str, Any]]:
    additions: dict[str, dict[str, Any]] = {}
    for availability_id in sorted(contaminated_ids):
        entries = [
            _compact_lifecycle(entry)
            for entry in lifecycle_rows.values()
            if clean_text(entry.get("availabilityId")) == availability_id
        ]
        additions[availability_id] = {
            "kind": "contaminated_identity",
            "detectedAt": clean_text(detected_at),
            "reason": "cross_url_identity_collision",
            "replacementAvailabilityIds": sorted(replacement_ids.get(availability_id, set())),
            "replacementIdentities": [
                {"availabilityId": replacement_id, "urlFingerprints": sorted(url_fingerprints)}
                for replacement_id, url_fingerprints in sorted(
                    replacement_urls.get(availability_id, {}).items()
                )
            ],
            "lifecycle": entries[:4],
        }
    return additions


def _private_fingerprint(value: str) -> str:
    clean_value = clean_text(value)
    if not clean_value:
        return ""
    return hashlib.sha256(clean_value.encode("utf-8")).hexdigest()[:24]


def _rejection_reason(row: Mapping[str, Any], *, conflicting_source_aliases: set[str]) -> str:
    source_alias = _source_alias(row)
    if source_alias and source_alias in conflicting_source_aliases and not _url_alias(row):
        return "conflicting_source_alias_without_public_url"
    return "unresolved_exact_identity"


def _partition_prepared_rows(
    rows: Sequence[CanonicalJob],
    *,
    conflicting_source_aliases: set[str],
    forced_rejection_reasons: Mapping[str, str] | None = None,
) -> tuple[list[CanonicalJob], list[tuple[CanonicalJob, str]]]:
    accepted: list[CanonicalJob] = []
    rejected: list[tuple[CanonicalJob, str]] = []
    for row in rows:
        payload = row_payload(row)
        if _row_identity_token(payload) and not clean_text(payload.get("availabilityId")):
            token = _row_identity_token(payload)
            rejected.append(
                (
                    row,
                    clean_text((forced_rejection_reasons or {}).get(token))
                    or _rejection_reason(
                        payload,
                        conflicting_source_aliases=conflicting_source_aliases,
                    ),
                )
            )
            continue
        accepted.append(row)
    return accepted, rejected


def _rejection_key(row: CanonicalJob, reason: str) -> tuple[str, ...]:
    payload = row_payload(row)
    identity = _source_alias(payload) or _row_identity_token(payload)
    if identity:
        return (reason, identity)
    return (
        reason,
        clean_text(payload.get("jobLink")),
        clean_text(payload.get("title")),
        clean_text(payload.get("company")),
    )


def _build_rejected_quarantine_additions(
    *,
    prepared_rows: Sequence[CanonicalJob],
    rejected_rows: Sequence[tuple[CanonicalJob, str]],
    detected_at: str,
) -> dict[str, dict[str, Any]]:
    related_by_source: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in prepared_rows:
        payload = row.to_dict()
        source_alias = _source_alias(payload)
        if source_alias:
            related_by_source[source_alias].append(payload)

    grouped: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for row, reason in rejected_rows:
        payload = row.to_dict()
        exact_alias = _source_alias(payload) or _row_identity_token(payload)
        grouped[(reason, exact_alias)].append(payload)

    additions: dict[str, dict[str, Any]] = {}
    for (reason, exact_alias), rejected in sorted(grouped.items()):
        related = related_by_source.get(exact_alias, rejected)
        replacement_ids = sorted(
            {
                clean_text(row.get("availabilityId"))
                for row in related
                if clean_text(row.get("availabilityId"))
            }
        )
        url_fingerprints = sorted(
            {_url_alias(row).removeprefix("url:") for row in related if _url_alias(row)}
        )
        quarantine_id = f"unresolved_{_private_fingerprint(f'{reason}|{exact_alias}')}"
        additions[quarantine_id] = {
            "kind": "unresolved_candidate_group",
            "detectedAt": clean_text(detected_at),
            "reason": reason,
            "sourceAliasFingerprint": _private_fingerprint(exact_alias),
            "candidateCount": len(rejected),
            "relatedCandidateCount": len(related),
            "replacementAvailabilityIds": replacement_ids[:16],
            "urlFingerprints": url_fingerprints[:16],
        }
    return additions


def _dump_preflight_diagnostics(rows: Sequence[CanonicalJob], missing: int, conflicts: int) -> None:
    """Best-effort dump of the offending rows when the post-filter invariant fails.

    Without this the raise hides which rows are missing identities or which
    availabilityIds map to multiple identity tokens, making the failure
    undiagnosable from the log alone.
    """
    try:
        out_path = Path("tmp") / "availability-preflight-diagnostics.json"
        out_path.parent.mkdir(parents=True, exist_ok=True)
        ids_to_tokens: dict[str, set[str]] = defaultdict(set)
        missing_rows: list[dict[str, Any]] = []
        for canonical_row in rows:
            row = row_payload(canonical_row)
            token = _row_identity_token(row)
            if not token:
                continue
            availability_id = clean_text(row.get("availabilityId"))
            if availability_id:
                ids_to_tokens[availability_id].add(token)
            elif len(missing_rows) < 50:
                missing_rows.append(
                    {
                        "sourceId": row.get("sourceId") or row.get("source"),
                        "url": row.get("url") or row.get("jobUrl"),
                        "title": row.get("title"),
                        "identityTokenEmpty": True,
                    }
                )
        conflict_ids = {aid for aid, tokens in ids_to_tokens.items() if len(tokens) > 1}
        rows_by_id: dict[str, list[dict[str, Any]]] = defaultdict(list)
        if conflict_ids:
            for canonical_row in rows:
                row = row_payload(canonical_row)
                availability_id = clean_text(row.get("availabilityId"))
                if availability_id not in conflict_ids:
                    continue
                rows_by_id[availability_id].append(
                    {
                        "source": row.get("source"),
                        "sourceJobId": row.get("sourceJobId"),
                        "jobLink": row.get("jobLink"),
                        "title": row.get("title"),
                        "company": row.get("company"),
                        "token": _row_identity_token(row),
                    }
                )
        conflict_rows = [
            {
                "availabilityId": aid,
                "tokens": sorted(tokens),
                "rows": rows_by_id.get(aid, [])[:10],
            }
            for aid, tokens in ids_to_tokens.items()
            if len(tokens) > 1
        ][:50]
        out_path.write_text(
            json.dumps(
                {
                    "missingCount": missing,
                    "conflictCount": conflicts,
                    "missingSample": missing_rows,
                    "conflicts": conflict_rows,
                },
                indent=1,
            )
            + "\n",
            encoding="utf-8",
        )
        print(
            f"[availability_identity] preflight diagnostics written to {out_path} "
            f"(missing={missing}, conflicts={conflicts})",
            flush=True,
        )
    except OSError as exc:
        # Diagnostics must never mask the real preflight error.
        print(f"[availability_identity] preflight diagnostics dump failed: {exc}", flush=True)


def _identity_audit(rows: Sequence[CanonicalJob]) -> tuple[int, int, int]:
    monitorable = 0
    missing = 0
    ids_to_tokens: dict[str, set[str]] = defaultdict(set)
    for canonical_row in rows:
        row = row_payload(canonical_row)
        token = _row_identity_token(row)
        if not token:
            continue
        monitorable += 1
        availability_id = clean_text(row.get("availabilityId"))
        if availability_id:
            ids_to_tokens[availability_id].add(token)
        else:
            missing += 1
    conflicts = sum(1 for tokens in ids_to_tokens.values() if len(tokens) > 1)
    return monitorable, missing, conflicts


def _resolve_residual_identity_conflicts(
    rows: Sequence[CanonicalJob],
) -> tuple[list[CanonicalJob], dict[str, dict[str, set[str]]], list[tuple[CanonicalJob, str]]]:
    """Deterministic terminal disambiguation of id -> multi-token conflicts.

    Called after the regular repair nets so their output is never tripped by a
    Google-Sheets positional reindex residue: two distinct sheet rows can inherit
    the same lifecycle availabilityId (one via its source alias, one via its URL
    alias) and the assignment/repair stages can leave both carrying it. Here the
    row whose token *derives* the id (``_availability_id(token) == id``) keeps it;
    every other row with that id moves to its own URL-derived id. Rows that carry
    a conflicted id but have no public URL are returned in the rejected channel
    (no distinct replacement id can be minted), mirroring the existing quarantine
    reasoning.

    Returns (resolved_rows, tracked, rejected) where tracked maps each superseded
    availability_id -> {replacement_id -> {url_fingerprints}}, for stable
    quarantine/reporting continuity.
    """
    ids_to_tokens: dict[str, set[str]] = defaultdict(set)
    for canonical_row in rows:
        row = row_payload(canonical_row)
        token = _row_identity_token(row)
        availability_id = clean_text(row.get("availabilityId"))
        if token and availability_id:
            ids_to_tokens[availability_id].add(token)
    conflicted_ids = {aid for aid, tokens in ids_to_tokens.items() if len(tokens) > 1}
    if not conflicted_ids:
        return list(rows), {}, []

    tracked: dict[str, dict[str, set[str]]] = defaultdict(lambda: defaultdict(set))
    resolved: list[CanonicalJob] = []
    rejected: list[tuple[CanonicalJob, str]] = []
    for canonical_row in rows:
        payload = canonical_row.to_dict()
        availability_id = clean_text(payload.get("availabilityId"))
        token = _row_identity_token(payload)
        url_alias = _url_alias(payload)
        if availability_id not in conflicted_ids:
            resolved.append(canonical_row)
            continue
        if token and url_alias and _availability_id(token) == availability_id:
            # The URL-owner keeps its id; it is the canonical identity owner.
            resolved.append(canonical_row)
            continue
        if token and url_alias:
            replacement_id = _availability_id(token)
            tracked[availability_id][replacement_id].add(url_alias.removeprefix("url:"))
            payload["availabilityId"] = replacement_id
            resolved.append(CanonicalJob.from_mapping(payload))
            continue
        # No public URL -> cannot mint a distinct replacement id; reject it.
        rejected.append((canonical_row, "post_assignment_identity_conflict_without_public_url"))
    return resolved, dict(tracked), rejected


def prepare_availability_identities(
    *,
    rows: Sequence[CanonicalJob],
    observed_rows: Sequence[CanonicalJob],
    lifecycle_rows: Mapping[str, Mapping[str, Any]],
    detected_at: str,
) -> AvailabilityIdentityPreparation:
    """Repair ambiguous legacy identities using exact current URL/source evidence only."""
    try:
        return _prepare_availability_identities(
            rows=rows,
            observed_rows=observed_rows,
            lifecycle_rows=lifecycle_rows,
            detected_at=detected_at,
        )
    finally:
        _url_alias_for_link.cache_clear()


def _apply_post_assignment_repairs(
    all_prepared_rows: list[CanonicalJob],
    all_prepared_observed: list[CanonicalJob],
    *,
    contaminated_ids: set[str],
    post_contaminated_ids: set[str],
    post_replacements: Mapping[str, str],
    replacement_ids: dict[str, set[str]],
    replacement_urls: dict[str, dict[str, set[str]]],
    repaired_count: int,
) -> tuple[list[CanonicalJob], list[CanonicalJob], int]:
    """Apply the post-assignment plan to both segments and record what it superseded.

    Every re-identified row is added to ``replacement_ids``/``replacement_urls`` -- and its
    prior id to ``contaminated_ids`` -- so the summary and the quarantine additions describe
    the same repair the rows carry. The loop is kept in its own function so the four guards
    it needs do not push the preparation body over the repo's C901 complexity ceiling; it
    mutates the passed-in collections exactly as the inlined version did, and it never
    touches the rows when the plan found nothing to repair.
    """
    if not post_contaminated_ids:
        return all_prepared_rows, all_prepared_observed, repaired_count
    apply_post_repair = partial(
        _apply_post_assignment_repair,
        contaminated_ids=post_contaminated_ids,
        replacements=post_replacements,
    )
    for canonical_row in all_prepared_rows:
        payload = row_payload(canonical_row)
        prior_id = clean_text(payload.get("availabilityId"))
        if prior_id not in post_contaminated_ids:
            continue
        replacement_id = post_replacements.get(_row_identity_token(payload), "")
        if not replacement_id:
            continue
        replacement_ids[prior_id].add(replacement_id)
        url_alias = _url_alias(payload)
        if url_alias:
            replacement_urls[prior_id][replacement_id].add(url_alias.removeprefix("url:"))
        repaired_count += 1
    contaminated_ids.update(post_contaminated_ids)
    return (
        list(map(apply_post_repair, all_prepared_rows)),
        list(map(apply_post_repair, all_prepared_observed)),
        repaired_count,
    )


def _prepare_availability_identities(
    *,
    rows: Sequence[CanonicalJob],
    observed_rows: Sequence[CanonicalJob],
    lifecycle_rows: Mapping[str, Mapping[str, Any]],
    detected_at: str,
) -> AvailabilityIdentityPreparation:
    payload_rows = [row_payload(row) for row in rows]
    # With no rows to resolve there is nothing to match against the lifecycle
    # aliases; building the full alias map only to throw it away was a large
    # transient on a 100k+ row lifecycle state.
    alias_ids = _lifecycle_alias_ids(lifecycle_rows) if payload_rows else {}
    conflicting_source_aliases, contaminated_ids = _find_identity_conflicts(payload_rows, alias_ids)
    identity_by_token, replacement_ids, replacement_urls, repaired_count = (
        _build_identity_assignments(
            payload_rows,
            alias_ids=alias_ids,
            contaminated_ids=contaminated_ids,
            conflicting_source_aliases=conflicting_source_aliases,
        )
    )
    apply_identity = partial(
        _apply_prepared_identity,
        identity_by_token=identity_by_token,
        conflicting_source_aliases=conflicting_source_aliases,
    )
    all_prepared_rows = list(map(apply_identity, rows))
    all_prepared_observed = list(map(apply_identity, observed_rows))
    post_contaminated_ids, post_replacements, post_rejected_tokens = _post_assignment_repair_plan(
        all_prepared_rows
    )
    all_prepared_rows, all_prepared_observed, repaired_count = _apply_post_assignment_repairs(
        all_prepared_rows,
        all_prepared_observed,
        contaminated_ids=contaminated_ids,
        post_contaminated_ids=post_contaminated_ids,
        post_replacements=post_replacements,
        replacement_ids=replacement_ids,
        replacement_urls=replacement_urls,
        repaired_count=repaired_count,
    )
    prepared_rows, rejected_rows = _partition_prepared_rows(
        all_prepared_rows,
        conflicting_source_aliases=conflicting_source_aliases,
        forced_rejection_reasons=post_rejected_tokens,
    )
    prepared_observed, observed_rejected = _partition_prepared_rows(
        all_prepared_observed,
        conflicting_source_aliases=conflicting_source_aliases,
        forced_rejection_reasons=post_rejected_tokens,
    )
    prepared_rows, residual_tracked, residual_rejected = _resolve_residual_identity_conflicts(
        prepared_rows
    )
    prepared_observed, observed_residual_tracked, observed_residual_rejected = (
        _resolve_residual_identity_conflicts(prepared_observed)
    )
    for tracked in (residual_tracked, observed_residual_tracked):
        for superseded_id, merged in tracked.items():
            for replacement_id, url_fingerprints in merged.items():
                replacement_ids[superseded_id].add(replacement_id)
                replacement_urls[superseded_id][replacement_id].update(url_fingerprints)
            contaminated_ids.add(superseded_id)

    # The fetched-only observed segment can contain rows removed by deduplication,
    # so retain residual-only rejections for quarantine/lifecycle reporting too.
    # Deduplicate against the primary rejection list because the same canonical
    # candidate is commonly present in both segments.
    rejected_rows = list(rejected_rows) + list(observed_rejected)
    rejected_rows.extend(residual_rejected)
    rejected_rows.extend(observed_residual_rejected)
    deduplicated_rejected_rows: list[tuple[CanonicalJob, str]] = []
    rejected_keys: set[tuple[str, ...]] = set()
    for row, reason in rejected_rows:
        key = _rejection_key(row, reason)
        if key in rejected_keys:
            continue
        deduplicated_rejected_rows.append((row, reason))
        rejected_keys.add(key)
    rejected_rows = deduplicated_rejected_rows
    # Keep untouched entries shared. Downstream lifecycle application is
    # copy-on-write, so a shallow copy of every entry here was pure retained
    # overhead (and the largest transient before applying lifecycle state).
    sanitized_lifecycle: dict[str, dict[str, Any]] = {
        clean_text(key): entry if isinstance(entry, dict) else dict(entry)
        for key, entry in lifecycle_rows.items()
        if clean_text(key) and clean_text(entry.get("availabilityId")) not in contaminated_ids
    }
    resolved_id_by_token = {
        _row_identity_token(row_payload(row)): clean_text(row.availabilityId)
        for row in [*prepared_rows, *prepared_observed]
        if _row_identity_token(row_payload(row)) and clean_text(row.availabilityId)
    }
    quarantine_context_by_identity: dict[tuple[str, str], CanonicalJob] = {}
    for row in [*all_prepared_rows, *all_prepared_observed]:
        payload = row.to_dict()
        replacement_id = resolved_id_by_token.get(_row_identity_token(payload), "")
        if replacement_id and replacement_id != clean_text(payload.get("availabilityId")):
            payload["availabilityId"] = replacement_id
            row = CanonicalJob.from_mapping(payload)
        context_key = (_source_alias(payload), _row_identity_token(payload))
        quarantine_context_by_identity.setdefault(context_key, row)
    quarantine_context_rows = list(quarantine_context_by_identity.values())
    quarantine = _build_quarantine_additions(
        contaminated_ids=contaminated_ids,
        lifecycle_rows=lifecycle_rows,
        replacement_ids=replacement_ids,
        replacement_urls=replacement_urls,
        detected_at=detected_at,
    )
    quarantine.update(
        _build_rejected_quarantine_additions(
            prepared_rows=quarantine_context_rows,
            rejected_rows=rejected_rows,
            detected_at=detected_at,
        )
    )
    rejection_reason_counts = dict(Counter(reason for _row, reason in rejected_rows))
    candidate_monitorable, _candidate_missing, _candidate_conflicts = _identity_audit(
        all_prepared_rows
    )
    monitorable, missing, conflicts = _identity_audit(prepared_rows)
    if missing or conflicts:
        _dump_preflight_diagnostics(prepared_rows, missing, conflicts)
        raise AvailabilityIdentityPreflightError(
            reason="post_filter_identity_invariant_failed",
            summary={
                "candidateMonitorableRowCount": candidate_monitorable,
                "acceptedMonitorableRowCount": monitorable,
                "rejectedRowCount": len(rejected_rows),
                "rejectionReasonCounts": rejection_reason_counts,
                "postFilterUnresolvedMissingIdentityCount": missing,
                "postFilterUnresolvedIdentityConflictCount": conflicts,
            },
        )
    return AvailabilityIdentityPreparation(
        rows=prepared_rows,
        observed_rows=prepared_observed,
        lifecycle_rows=sanitized_lifecycle,
        quarantine_additions=quarantine,
        summary={
            "monitorableRowCount": monitorable,
            "candidateMonitorableRowCount": candidate_monitorable,
            "acceptedMonitorableRowCount": monitorable,
            "repairedIdentityCount": repaired_count,
            "contaminatedIdentityCount": len(contaminated_ids),
            "quarantinedIdentityCount": len(contaminated_ids),
            "quarantineAdditionCount": len(quarantine),
            "rejectedRowCount": len(rejected_rows),
            "rejectionReasonCounts": rejection_reason_counts,
            "unresolvedMissingIdentityCount": missing,
            "unresolvedIdentityConflictCount": conflicts,
            "postFilterUnresolvedMissingIdentityCount": missing,
            "postFilterUnresolvedIdentityConflictCount": conflicts,
        },
    )


def validate_published_availability_rows(rows: Sequence[Mapping[str, Any]]) -> None:
    """Reject monitorable public rows with incomplete or cross-URL availability state."""

    ids_to_urls: dict[str, set[str]] = defaultdict(set)
    for row in rows:
        token = _row_identity_token(row)
        if not token:
            continue
        availability_id = clean_text(row.get("availabilityId"))
        status = clean_text(row.get("availabilityStatus"))
        evidence = row.get("availabilityEvidence")
        if (
            not availability_id
            or status != "available"
            or not isinstance(evidence, dict)
            or not clean_text(evidence.get("kind"))
            or not clean_text(evidence.get("confidence"))
            or not clean_text(evidence.get("checkedAt"))
        ):
            raise AvailabilityIdentityPreflightError(
                reason="availability_publication_invariant_failed",
                summary={"postFilterUnresolvedMissingIdentityCount": 1},
            )
        url_alias = _url_alias(row)
        if url_alias:
            ids_to_urls[availability_id].add(url_alias)
    if any(len(urls) > 1 for urls in ids_to_urls.values()):
        raise AvailabilityIdentityPreflightError(
            reason="availability_publication_identity_collision",
            summary={"postFilterUnresolvedIdentityConflictCount": 1},
        )


def _identity_quarantine_schema_supported(payload: Any) -> bool:
    return (
        isinstance(payload, dict)
        and payload.get("schemaVersion") == IDENTITY_QUARANTINE_SCHEMA_VERSION
    )


def read_identity_quarantine(path: Path) -> dict[str, dict[str, Any]]:
    payload = read_json(path, {})
    if not _identity_quarantine_schema_supported(payload):
        return {}
    raw_rows = payload.get("rows")
    if not isinstance(raw_rows, dict):
        return {}
    return {
        clean_text(key): dict(value)
        for key, value in raw_rows.items()
        if clean_text(key) and isinstance(value, dict)
    }


def reconcile_identity_quarantine(
    existing: Mapping[str, Mapping[str, Any]],
    additions: Mapping[str, Mapping[str, Any]],
    *,
    now: datetime | None = None,
    stats: dict[str, int] | None = None,
) -> dict[str, dict[str, Any]]:
    cutoff = (now or datetime.now(UTC)) - timedelta(days=IDENTITY_QUARANTINE_DAYS)
    merged = {clean_text(key): dict(value) for key, value in existing.items() if clean_text(key)}
    merged.update(
        {clean_text(key): dict(value) for key, value in additions.items() if clean_text(key)}
    )
    retained: list[tuple[str, dict[str, Any]]] = []
    for key, entry in merged.items():
        try:
            detected = datetime.fromisoformat(
                clean_text(entry.get("detectedAt")).replace("Z", "+00:00")
            )
        except ValueError:
            continue
        if detected.tzinfo is None:
            detected = detected.replace(tzinfo=UTC)
        if detected >= cutoff:
            retained.append((key, entry))
    retained.sort(
        key=lambda item: (clean_text(item[1].get("detectedAt")), item[0]),
        reverse=True,
    )
    if stats is not None:
        stats["quarantineTruncatedCount"] = max(0, len(retained) - IDENTITY_QUARANTINE_LIMIT)
    return dict(retained[:IDENTITY_QUARANTINE_LIMIT])


def write_identity_quarantine(
    path: Path,
    rows: Mapping[str, Mapping[str, Any]],
    *,
    updated_at: str,
    truncated_count: int = 0,
) -> None:
    # Preserve files with an older or unknown schema instead of overwriting them.
    if path.exists() and not _identity_quarantine_schema_supported(read_json(path, {})):
        return
    payload = {
        "schemaVersion": IDENTITY_QUARANTINE_SCHEMA_VERSION,
        "updatedAt": clean_text(updated_at),
        "retentionDays": IDENTITY_QUARANTINE_DAYS,
        "rowCount": len(rows),
        "truncatedCount": max(0, int(truncated_count or 0)),
        "rows": dict(rows),
    }
    write_atomic_if_changed(path, json.dumps(payload, indent=2, ensure_ascii=False))


__all__ = [
    "IDENTITY_QUARANTINE_ARTIFACT_NAME",
    "AvailabilityIdentityPreflightError",
    "AvailabilityIdentityPreparation",
    "prepare_availability_identities",
    "validate_published_availability_rows",
    "read_identity_quarantine",
    "reconcile_identity_quarantine",
    "write_identity_quarantine",
]
