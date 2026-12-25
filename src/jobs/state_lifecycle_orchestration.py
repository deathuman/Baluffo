"""Lifecycle orchestration helpers.

Extracted from state_lifecycle.py as part of the lifecycle split.

AI boundary owns: lifecycle orchestration and missing/archived row handling.
AI boundary implement in: this file for orchestration; persistence stays in normalization leaf.
AI boundary search before contracts: lifecycle orchestration tests and apply state.
AI boundary verify: `npm run lint:repo-guardrails` plus focused lifecycle tests.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

from src.jobs.common.config import (
    LIFECYCLE_ARCHIVE_RETENTION_DAYS,
    LIFECYCLE_REMOVE_TO_ARCHIVE_DAYS,
)
from src.jobs.common.datetime_utils import parse_datetime, to_iso
from src.jobs.common.non_job_rows import is_non_job_provider_row
from src.jobs.common.origin_junk import count_active_junk_class_rows, is_junk_provenance_row
from src.jobs.models import CanonicalJob
from src.jobs.row_payload import (
    LEGACY_ROW_COPY_ON_WRITE,
    mutable_payload,
    row_payload,
)
from src.jobs.state_lifecycle_availability import (
    _empty_lifecycle_summary,
    _normalize_availability_aliases,
    _normalize_availability_evidence,
    _normalize_availability_status,
)
from src.jobs.state_lifecycle_identity import (
    _index_lifecycle_entry_aliases,
    _lifecycle_alias_index,
    _resolve_lifecycle_key,
    job_identity_aliases,
)
from src.jobs.state_lifecycle_normalization import lifecycle_counts
from src.jobs.state_lifecycle_transitions import (
    _apply_guest_junk_lifecycle_entry,
    _apply_missing_lifecycle_entry,
    _apply_non_job_lifecycle_entry,
    _apply_unverified_availability_entry,
    _lifecycle_entry_from_active_job,
)
from src.jobs.text_utils import clean_text, norm_text, normalize_url


def _apply_active_lifecycle_rows(
    payload_rows: Sequence[Mapping[str, Any]],
    next_rows: dict[str, dict[str, Any]],
    finished_at: str,
    summary: dict[str, int],
    observed_entry_ids_out: set[str] | None = None,
) -> set[str]:
    seen_keys: set[str] = set()
    if not payload_rows:
        return seen_keys
    alias_index = _lifecycle_alias_index(next_rows)
    for row in payload_rows:
        key = _resolve_lifecycle_key(row, next_rows, alias_index)
        if not key:
            continue
        seen_keys.add(key)
        previous = dict(next_rows.get(key) or {})
        previous_status = norm_text(previous.get("status"))
        if not previous:
            summary["new"] += 1
        elif previous_status in {"likely_removed", "archived"}:
            summary["reappeared"] += 1
        next_rows[key] = _lifecycle_entry_from_active_job(row, previous, finished_at)
        if observed_entry_ids_out is not None:
            entry_id = clean_text(next_rows[key].get("availabilityId"))
            if entry_id:
                observed_entry_ids_out.add(entry_id)
        for alias in _normalize_availability_aliases(next_rows[key].get("availabilityAliases")):
            alias_index.setdefault(alias, key)
    return seen_keys


def _initialize_carried_lifecycle_rows(
    rows: Sequence[CanonicalJob | Mapping[str, Any]],
    next_rows: dict[str, dict[str, Any]],
    *,
    seen_keys: set[str],
    finished_at: str,
) -> int:
    """Give exact-identity seed rows lifecycle state without observing them.

    Reads only, so a row is read through the payload view and no payload is built.
    """

    initialized = 0
    if not rows:
        return initialized
    alias_index = _lifecycle_alias_index(next_rows)
    for canonical_row in rows:
        # An input that is already a mapping is read as-is: copying a caller's payload here would
        # be the very work the view exists to avoid.
        row = canonical_row if isinstance(canonical_row, Mapping) else row_payload(canonical_row)
        availability_id = clean_text(row.get("availabilityId"))
        if not availability_id:
            continue
        key = _resolve_lifecycle_key(row, next_rows, alias_index)
        if not key or key in seen_keys or key in next_rows:
            continue
        aliases = list(
            dict.fromkeys(
                [
                    *job_identity_aliases(row),
                    f"availability:{availability_id}",
                ]
            )
        )[:24]
        first_seen_at = clean_text(row.get("firstSeenAt"))
        last_seen_at = clean_text(row.get("lastSeenAt"))
        next_rows[key] = {
            "status": "active",
            "firstSeenAt": first_seen_at,
            "lastSeenAt": last_seen_at,
            "title": clean_text(row.get("title")),
            "company": clean_text(row.get("company")),
            "city": clean_text(row.get("city")),
            "country": clean_text(row.get("country")),
            "jobLink": normalize_url(row.get("jobLink")),
            "source": clean_text(row.get("source")),
            "sourceJobId": clean_text(row.get("sourceJobId")),
            "postedAt": to_iso(row.get("postedAt")),
            "availabilityId": availability_id,
            "availabilityStatus": "available",
            "availabilityCheckedAt": finished_at,
            "availabilityEvidence": {
                "kind": "carried_seed",
                "confidence": "unknown",
                "checkedAt": finished_at,
                "source": clean_text(row.get("source")),
            },
            "availabilityAliases": aliases,
            "consecutiveAvailabilityFailures": 0,
        }
        # ponytail: incremental index update — a full rebuild per row was
        # O(N·K) (~2 s each over the 71k-entry lifecycle) and stalled finalize
        # for ~36 min on ~1000 fresh-identity rows.
        _index_lifecycle_entry_aliases(alias_index, key, next_rows[key])
        initialized += 1
    return initialized


def _apply_non_job_missing_entry(
    next_rows: dict[str, dict[str, Any]],
    key: str,
    entry: dict[str, Any],
    *,
    finished_at: str,
    lifecycle_rows_owned: bool,
) -> bool:
    if is_junk_provenance_row(entry, source={"id": clean_text(entry.get("source"))}):
        return False
    if not is_non_job_provider_row(entry):
        return False
    if _normalize_availability_status(entry) == "unavailable":
        return True
    if not lifecycle_rows_owned:
        entry = dict(entry)
        next_rows[key] = entry
    _apply_non_job_lifecycle_entry(entry, finished_at=finished_at)
    return True


def _apply_missing_lifecycle_rows(
    next_rows: dict[str, dict[str, Any]],
    *,
    seen_keys: set[str],
    finished_at: str,
    allow_mark_missing: bool,
    eligible_sources: set[str],
    failed_sources: set[str],
    skipped_sources: set[str],
    summary: dict[str, int],
    remove_to_archive_days: int,
    known_missing_evidence_sources: set[str] | None = None,
    lifecycle_rows_owned: bool = False,
) -> datetime | None:
    now_dt = parse_datetime(finished_at) or datetime.now(UTC)
    applied_missing = False
    # This pass only assigns existing keys (it never adds or removes one), so
    # iterating the mapping directly avoids a full tuple list on 100k+ rows.
    for key, entry in next_rows.items():
        if key in seen_keys:
            continue
        if _apply_non_job_missing_entry(
            next_rows,
            key,
            entry,
            finished_at=finished_at,
            lifecycle_rows_owned=lifecycle_rows_owned,
        ):
            continue
        source_name = clean_text(entry.get("source"))
        source_is_eligible = source_name in eligible_sources
        if not source_is_eligible and not (allow_mark_missing and not eligible_sources):
            if norm_text(entry.get("status")) in {"active", "likely_removed"}:
                # ponytail: copy-on-write — materialize a private copy exactly
                # when this entry mutates; untouched entries stay shared. The
                # pipeline's own read can opt into in-place edits because no
                # caller retains those row dicts.
                if not lifecycle_rows_owned:
                    entry = dict(entry)
                    next_rows[key] = entry
                if source_name in failed_sources:
                    # Origin-aware guest-junk rows (Fusebox's 41 LinkedIn
                    # guest-view URLs, 2026-09-13) cannot re-verify while the
                    # source keeps failing — draining them here stops them
                    # stranding as verification_overdue floor rows forever.
                    # Fail-open: non-matching entries keep the preserve path.
                    drained_junk = _apply_guest_junk_lifecycle_entry(entry, finished_at=finished_at)
                    if drained_junk is not None:
                        summary["guestJunkDrained"] += 1
                    else:
                        summary["preservedBecauseSourceFailed"] += 1
                        entry["lifecycleEvent"] = "preserved"
                        entry["lifecycleReason"] = "source_failed"
                        _apply_unverified_availability_entry(
                            entry,
                            finished_at=finished_at,
                            reason="source_failed",
                            now_dt=now_dt,
                        )
                elif (
                    known_missing_evidence_sources is not None
                    and source_name not in skipped_sources
                ):
                    # The evidence payload is authoritative (built from the
                    # full registered-run universe) and the source is absent
                    # from eligible/failed/skipped, so it belongs to a
                    # retired, tombstoned, repointed, or pending registry row
                    # that no loader can ever re-observe. Drain it through
                    # the missing path (unavailable, then archived after the
                    # remove-to-archive window) instead of preserving it
                    # forever — preservation stranded these rows as
                    # verification_overdue and hid them from the feed even
                    # when the underlying job was still live elsewhere.
                    next_rows[key] = _apply_missing_lifecycle_entry(
                        entry if lifecycle_rows_owned else dict(entry),
                        now_dt=now_dt,
                        finished_at=finished_at,
                        remove_to_archive_days=remove_to_archive_days,
                    )
                    summary["retiredSourceDrained"] += 1
                    applied_missing = True
                else:
                    summary["preservedBecauseSourceSkipped"] += 1
                    entry["lifecycleEvent"] = "preserved"
                    entry["lifecycleReason"] = "source_skipped"
                    # ponytail: a skipped source provides NO availability
                    # evidence — it was simply not run this cycle (cadence,
                    # subset, or exclusion). Do not treat that as a failure:
                    # the old call to _apply_unverified_availability_entry
                    # incremented the failure count and eventually marked the
                    # job verification_overdue, hiding live jobs whose sources
                    # just weren't selected. Failed sources still decay via
                    # the branch above; skipped entries keep their status.
                    # With an authoritative universe (known_missing_evidence_sources)
                    # this branch also covers known skipped sources and the
                    # legacy no-universe path; only universe-absent sources drain.
            continue
        next_rows[key] = _apply_missing_lifecycle_entry(
            entry if lifecycle_rows_owned else dict(entry),
            now_dt=now_dt,
            finished_at=finished_at,
            remove_to_archive_days=remove_to_archive_days,
        )
        applied_missing = True
    return now_dt if applied_missing else None


def _prune_archived_lifecycle_rows(
    next_rows: dict[str, dict[str, Any]],
    *,
    now_dt: datetime,
    archive_retention_days: int,
    archive_rows_by_year: dict[int, dict[str, dict[str, Any]]],
    lifecycle_rows_owned: bool = False,
) -> None:
    retention_days = max(1, int(archive_retention_days or 1))
    for key, entry in list(next_rows.items()):
        if norm_text(entry.get("status")) != "archived":
            continue
        archived_dt = parse_datetime(entry.get("archivedAt") or entry.get("removedAt"))
        if not archived_dt:
            continue
        age_days = int((now_dt - archived_dt).total_seconds() // (24 * 60 * 60))
        if age_days > retention_days:
            archive_rows_by_year.setdefault(archived_dt.year, {})[key] = (
                entry if lifecycle_rows_owned else dict(entry)
            )
            next_rows.pop(key, None)


def _project_available_payload_rows(
    rows: Sequence[CanonicalJob | Mapping[str, Any]], next_rows: dict[str, dict[str, Any]]
) -> list[Mapping[str, Any]]:
    """The rows that survive projection, copying a payload only where one is actually written.

    Every row is read through the payload view. A row with no lifecycle entry is carried on as
    the view itself (the caller only reads it into ``from_mapping``), and a row whose availability
    status is not ``available`` is dropped *without* being copied -- the two cases that used to be
    paid for with a whole-row payload built up front and then thrown away. Only a row that is both
    kept and projected gets the one shallow copy it needs before the twelve fields are written.
    """

    if not rows:
        return []
    alias_index = _lifecycle_alias_index(next_rows)
    projected: list[Mapping[str, Any]] = []
    for canonical_row in rows:
        # As-is when it is already a mapping, so a row that is carried through unprojected is the
        # object the caller handed in rather than a copy of it. The control arm builds a payload
        # for every row here, before the decision that needs one.
        if LEGACY_ROW_COPY_ON_WRITE and isinstance(canonical_row, CanonicalJob):
            row: Mapping[str, Any] = canonical_row.to_dict()
        else:
            row = (
                canonical_row if isinstance(canonical_row, Mapping) else row_payload(canonical_row)
            )
        key = _resolve_lifecycle_key(row, next_rows, alias_index)
        entry = next_rows.get(key) if key else None
        if not isinstance(entry, dict):
            projected.append(row)
            continue
        availability_status = _normalize_availability_status(entry)
        if availability_status != "available":
            continue
        # The one shallow copy: no-op when the row is already a payload dict the caller owns.
        row = mutable_payload(row)
        row["availabilityId"] = clean_text(entry.get("availabilityId"))
        row["availabilityStatus"] = availability_status
        row["availabilityCheckedAt"] = clean_text(entry.get("availabilityCheckedAt"))
        row["availabilityVerifiedAt"] = clean_text(entry.get("availabilityVerifiedAt"))
        row["availabilityUnavailableAt"] = clean_text(entry.get("availabilityUnavailableAt"))
        row["availabilityEvidence"] = _normalize_availability_evidence(
            entry.get("availabilityEvidence")
        )
        row["status"] = clean_text(entry.get("status")) or "active"
        row["firstSeenAt"] = clean_text(entry.get("firstSeenAt"))
        row["lastSeenAt"] = clean_text(entry.get("lastSeenAt"))
        row["removedAt"] = clean_text(entry.get("removedAt"))
        row["lifecycleEvent"] = clean_text(entry.get("lifecycleEvent"))
        row["lifecycleReason"] = clean_text(entry.get("lifecycleReason"))
        projected.append(row)
    return projected


def apply_job_lifecycle_state(
    *,
    deduped_rows: list[CanonicalJob],
    lifecycle_rows: dict[str, dict[str, Any]],
    finished_at: str,
    allow_mark_missing: bool,
    eligible_missing_sources: set[str] | None = None,
    source_evidence: dict[str, Any] | None = None,
    known_missing_evidence_sources: set[str] | None = None,
    remove_to_archive_days: int = LIFECYCLE_REMOVE_TO_ARCHIVE_DAYS,
    archive_retention_days: int = LIFECYCLE_ARCHIVE_RETENTION_DAYS,
    observed_rows: list[CanonicalJob] | None = None,
    lifecycle_rows_owned: bool = False,
    observed_entry_ids_out: set[str] | None = None,
) -> tuple[
    list[CanonicalJob],
    dict[str, dict[str, Any]],
    dict[int, dict[str, dict[str, Any]]],
    dict[str, int],
]:
    # ponytail: share untouched entry dicts with the caller instead of copying
    # all ~55k rows up front. A mutation site materializes a private copy first
    # (copy-on-write) unless lifecycle_rows_owned says the caller parsed these
    # rows itself and will not retain them. The normalized fast-path reader
    # returns the parse tree directly, so these shared dicts are the only copy
    # that exists.
    next_rows: dict[str, dict[str, Any]] = {
        clean_text(key): value for key, value in (lifecycle_rows or {}).items() if clean_text(key)
    }
    archive_rows_by_year: dict[int, dict[str, dict[str, Any]]] = {}
    summary = _empty_lifecycle_summary()
    # Read, not copied: ``_lifecycle_entry_from_active_job`` builds its entry from ``previous``
    # and the row's own fields and no longer writes into the row it is given, so these rows can be
    # payload views. They were the whole-row payloads of the observed list (~30k conversions);
    # ``BALUFFO_ROW_COPY_ON_WRITE=legacy`` restores that up-front build for the control arm.
    observed_source_rows = observed_rows if observed_rows is not None else deduped_rows
    observed_payload_rows = (
        [row.to_dict() for row in observed_source_rows]
        if LEGACY_ROW_COPY_ON_WRITE
        else [row_payload(row) for row in observed_source_rows]
    )
    seen_keys = _apply_active_lifecycle_rows(
        observed_payload_rows,
        next_rows,
        finished_at,
        summary,
        observed_entry_ids_out=observed_entry_ids_out,
    )
    summary["carriedInitialized"] = _initialize_carried_lifecycle_rows(
        deduped_rows,
        next_rows,
        seen_keys=seen_keys,
        finished_at=finished_at,
    )
    eligible_sources = {
        clean_text(source_name)
        for source_name in (
            eligible_missing_sources
            or (source_evidence or {}).get("eligibleMissingSources")
            or set()
        )
        if clean_text(source_name)
    }
    failed_sources = {
        clean_text(source_name)
        for source_name in (source_evidence or {}).get("failedMissingSources", set())
        if clean_text(source_name)
    }
    skipped_sources = {
        clean_text(source_name)
        for source_name in (source_evidence or {}).get("skippedMissingSources", set())
        if clean_text(source_name)
    }
    summary["eligibleMissingSourceCount"] = len(eligible_sources)
    summary["ineligibleMissingSourceCount"] = len(failed_sources | skipped_sources)
    prune_now_dt = parse_datetime(finished_at) or datetime.now(UTC)
    now_dt = _apply_missing_lifecycle_rows(
        next_rows,
        seen_keys=seen_keys,
        finished_at=finished_at,
        allow_mark_missing=allow_mark_missing,
        eligible_sources=eligible_sources,
        failed_sources=failed_sources,
        skipped_sources=skipped_sources,
        summary=summary,
        remove_to_archive_days=remove_to_archive_days,
        known_missing_evidence_sources=known_missing_evidence_sources,
        lifecycle_rows_owned=lifecycle_rows_owned,
    )
    if now_dt or prune_now_dt:
        _prune_archived_lifecycle_rows(
            next_rows,
            now_dt=now_dt or prune_now_dt,
            archive_retention_days=archive_retention_days,
            archive_rows_by_year=archive_rows_by_year,
            lifecycle_rows_owned=lifecycle_rows_owned,
        )
    projected_rows = _project_available_payload_rows(deduped_rows, next_rows)
    availability_counts = {"available": 0, "verification_overdue": 0, "unavailable": 0}
    for entry in next_rows.values():
        availability_counts[_normalize_availability_status(entry)] += 1
    summary["availabilityAvailable"] = availability_counts["available"]
    summary["availabilityOverdue"] = availability_counts["verification_overdue"]
    summary["availabilityUnavailable"] = availability_counts["unavailable"]
    # Post-pass invariant (2026-09-14 widget survey): a healthy pipeline holds
    # ZERO active junk-class rows — guard regressions announce themselves as
    # active stock, while drained history stays terminal. Nonzero is the flag;
    # kill-switch-independent so a disabled guard cannot blind the monitor.
    summary["activeJunkClass"] = count_active_junk_class_rows(next_rows.values())
    counts = {**lifecycle_counts(next_rows), **summary}
    return (
        [CanonicalJob.from_mapping(row) for row in projected_rows],
        next_rows,
        archive_rows_by_year,
        counts,
    )
