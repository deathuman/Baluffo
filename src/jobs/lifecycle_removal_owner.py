"""Single owner for lifecycle removal rows and availability tombstones.

Every path that removes or closes a lifecycle row must write the lifecycle
entry and its availability tombstone together.  This module owns the matching
rule, the tombstone synchronization rule, and the paired file commit.  Low
level storage helpers in ``availability_tombstones`` and
``state_lifecycle_normalization`` stay primitive; callers do not persist a
lifecycle removal or a tombstone on their own.
"""

from __future__ import annotations

import shutil
import sqlite3
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from src.jobs.availability_tombstones import (
    capture_availability_tombstone,
    read_availability_tombstones,
    write_availability_tombstones,
)
from src.jobs.common.config import LIFECYCLE_REMOVE_TO_ARCHIVE_DAYS, OUTPUT_FIELDS
from src.jobs.common.datetime_utils import parse_datetime
from src.jobs.feed_reconciliation_lock import jobs_feed_reconciliation_lock
from src.jobs.state_lifecycle_transitions import (
    _apply_missing_lifecycle_entry,
    apply_direct_availability_evidence,
)
from src.jobs.text_utils import clean_text, norm_text

_LifecycleRow = dict[str, Any]
_TombstoneRows = dict[str, dict[str, Any]]
_CanonicalLookup = Mapping[str, Any]


@dataclass(frozen=True)
class LifecycleTombstoneCounts:
    """Reconciliation counts for lifecycle/tombstone/DB agreement.

    The first three counts are disagreement failures;
    ``overdue_outside_db_with_tombstone`` records restorable active
    verification_overdue rows intentionally outside the published DB.
    """

    likely_removed_without_tombstone: int = 0
    active_missing_from_db: int = 0
    archived_with_tombstone: int = 0
    overdue_outside_db_with_tombstone: int = 0

    @property
    def ok(self) -> bool:
        return not (
            self.likely_removed_without_tombstone
            or self.active_missing_from_db
            or self.archived_with_tombstone
        )

    def as_dict(self) -> dict[str, int]:
        return {
            "likelyRemovedWithoutTombstone": self.likely_removed_without_tombstone,
            "activeMissingFromDb": self.active_missing_from_db,
            "archivedWithTombstone": self.archived_with_tombstone,
            "overdueOutsideDbWithTombstone": self.overdue_outside_db_with_tombstone,
        }


def _availability_id(entry: Mapping[str, Any]) -> str:
    return clean_text(entry.get("availabilityId"))


def _lifecycle_status(entry: Mapping[str, Any]) -> str:
    return norm_text(entry.get("status")) or "active"


def _availability_status(entry: Mapping[str, Any]) -> str:
    return norm_text(entry.get("availabilityStatus")) or "available"


def _row_payload(row: Any) -> Mapping[str, Any]:
    if isinstance(row, Mapping):
        return row
    to_dict = getattr(row, "to_dict", None)
    return to_dict() if callable(to_dict) else {}


def _lifecycle_by_availability_id(
    lifecycle_rows: Mapping[str, Mapping[str, Any]],
) -> dict[str, Mapping[str, Any]]:
    found: dict[str, Mapping[str, Any]] = {}
    for entry in lifecycle_rows.values():
        if not isinstance(entry, Mapping):
            continue
        availability_id = _availability_id(entry)
        if availability_id:
            found[availability_id] = entry
    return found


def _canonical_from_lifecycle_entry(entry: Mapping[str, Any]) -> dict[str, Any]:
    """Build a complete canonical tombstone row from lifecycle metadata.

    The live 0.3.111 lifecycle rows were persisted with partial metadata (no
    workType, contractType, sector, profession or description).  Tombstones
    still need a complete canonical row, so missing fields take schema
    defaults instead of dropping the history.
    """
    availability_id = _availability_id(entry)
    row: dict[str, Any] = {field: "" for field in OUTPUT_FIELDS}
    row.update(
        {
            "id": clean_text(entry.get("id")) or f"job-{availability_id}",
            "title": clean_text(entry.get("title")),
            "company": clean_text(entry.get("company")),
            "city": clean_text(entry.get("city")),
            "country": clean_text(entry.get("country")),
            "workType": clean_text(entry.get("workType")),
            "contractType": clean_text(entry.get("contractType")),
            "jobLink": clean_text(entry.get("jobLink")),
            "sector": clean_text(entry.get("sector")),
            "profession": clean_text(entry.get("profession")),
            "companyType": clean_text(entry.get("companyType")),
            "description": clean_text(entry.get("description")),
            "source": clean_text(entry.get("source")),
            "sourceJobId": clean_text(entry.get("sourceJobId")),
            "fetchedAt": clean_text(
                entry.get("fetchedAt")
                or entry.get("lastSeenAt")
                or entry.get("firstSeenAt")
                or entry.get("availabilityCheckedAt")
            ),
            "postedAt": clean_text(entry.get("postedAt")),
            "status": clean_text(entry.get("status")),
            "firstSeenAt": clean_text(entry.get("firstSeenAt")),
            "lastSeenAt": clean_text(entry.get("lastSeenAt")),
            "removedAt": clean_text(entry.get("removedAt")),
            "lifecycleEvent": clean_text(entry.get("lifecycleEvent")),
            "lifecycleReason": clean_text(entry.get("lifecycleReason")),
            "availabilityId": availability_id,
            "availabilityStatus": clean_text(entry.get("availabilityStatus")),
            "availabilityCheckedAt": clean_text(entry.get("availabilityCheckedAt")),
            "availabilityVerifiedAt": clean_text(entry.get("availabilityVerifiedAt")),
            "availabilityUnavailableAt": clean_text(entry.get("availabilityUnavailableAt")),
            "availabilityEvidence": dict(entry.get("availabilityEvidence") or {}),
            "dedupKey": clean_text(entry.get("dedupKey")),
            "qualityScore": 0,
            "focusScore": 0,
            "sourceBundleCount": 0,
            "sourceBundle": list(entry.get("sourceBundle") or []),
            "locations": list(entry.get("locations") or []),
            "locationSummary": clean_text(entry.get("locationSummary")),
        }
    )
    return row


def _canonical_for_entry(
    entry: Mapping[str, Any],
    *,
    availability_id: str,
    canonical_row: Any | None = None,
) -> dict[str, Any]:
    if canonical_row is not None:
        payload = dict(_row_payload(canonical_row))
        if clean_text(payload.get("availabilityId")) != availability_id:
            payload["availabilityId"] = availability_id
        return payload
    if clean_text(entry.get("availabilityId")) == availability_id:
        return _canonical_from_lifecycle_entry(entry)
    return _canonical_from_lifecycle_entry({**entry, "availabilityId": availability_id})


def _capture_tombstone_for_entry(
    tombstones: _TombstoneRows,
    entry: Mapping[str, Any],
    *,
    availability_id: str | None = None,
    canonical_row: Any | None = None,
) -> None:
    resolved_id = availability_id or _availability_id(entry)
    if not resolved_id:
        raise ValueError("availability tombstone requires an identity")
    if _lifecycle_status(entry) == "archived":
        tombstones.pop(resolved_id, None)
        return
    row = _canonical_for_entry(entry, availability_id=resolved_id, canonical_row=canonical_row)
    capture_availability_tombstone(tombstones, row, entry)


def _capture_removed_feed_rows(
    rows: _TombstoneRows,
    *,
    before_rows: Sequence[Any],
    after_rows: Sequence[Any],
    lifecycle_by_id: Mapping[str, Mapping[str, Any]],
) -> None:
    before_by_id: dict[str, Any] = {}
    for row in before_rows:
        availability_id = clean_text(_row_payload(row).get("availabilityId"))
        if availability_id:
            before_by_id[availability_id] = row
    after_ids = {
        availability_id
        for availability_id in (
            clean_text(_row_payload(row).get("availabilityId")) for row in after_rows
        )
        if availability_id
    }
    for availability_id, canonical_row in before_by_id.items():
        if availability_id in after_ids:
            continue
        entry = lifecycle_by_id.get(availability_id)
        if entry is None:
            continue
        if _availability_status(entry) not in {"unavailable", "verification_overdue"}:
            continue
        _capture_tombstone_for_entry(
            rows, entry, availability_id=availability_id, canonical_row=canonical_row
        )


def _normalized_existing_tombstones(
    existing: Mapping[str, Mapping[str, Any]],
) -> _TombstoneRows:
    rows: _TombstoneRows = {}
    for raw_id, raw_entry in existing.items():
        availability_id = clean_text(raw_id)
        if not availability_id or not isinstance(raw_entry, Mapping):
            continue
        canonical = raw_entry.get("canonicalRow")
        if not isinstance(canonical, Mapping) or not canonical:
            continue
        rows[availability_id] = {
            "canonicalRow": dict(canonical),
            "retiredAt": clean_text(raw_entry.get("retiredAt")),
            "reason": clean_text(raw_entry.get("reason")),
        }
    return rows


def sync_tombstones_with_lifecycle(
    existing: Mapping[str, Mapping[str, Any]],
    *,
    lifecycle_rows: Mapping[str, Mapping[str, Any]],
    before_rows: Sequence[Any] = (),
    after_rows: Sequence[Any] = (),
    canonical_rows_by_id: _CanonicalLookup | None = None,
    availability_ids: set[str] | frozenset[str] | None = None,
) -> _TombstoneRows:
    """Return the exact tombstone set for ``lifecycle_rows``.

    * removed feed rows become tombstones with their complete canonical row;
    * every closed/unavailable lifecycle row without a tombstone is backfilled
      (synthesizing schema-complete canonical data when no feed row remains);
    * tombstones never point at archived audit rows or orphaned entries;
    * available and archived lifecycle rows never keep a tombstone.
    """
    rows = _normalized_existing_tombstones(existing)
    lifecycle_by_id = _lifecycle_by_availability_id(lifecycle_rows)
    _capture_removed_feed_rows(
        rows,
        before_rows=before_rows,
        after_rows=after_rows,
        lifecycle_by_id=lifecycle_by_id,
    )
    for availability_id in list(rows):
        entry = lifecycle_by_id.get(availability_id)
        if entry is None:
            rows.pop(availability_id, None)
            continue
        if _lifecycle_status(entry) == "archived":
            rows.pop(availability_id, None)
            continue
        if _availability_status(entry) == "available":
            rows.pop(availability_id, None)
    canonical_lookup = canonical_rows_by_id or {}
    target_ids = set(availability_ids) if availability_ids is not None else None
    for availability_id, entry in lifecycle_by_id.items():
        if target_ids is not None and availability_id not in target_ids:
            continue
        if availability_id in rows:
            continue
        if _lifecycle_status(entry) == "archived":
            continue
        if _lifecycle_status(entry) != "likely_removed" and _availability_status(entry) not in {
            "unavailable",
            "verification_overdue",
        }:
            continue
        _capture_tombstone_for_entry(
            rows,
            entry,
            availability_id=availability_id,
            canonical_row=canonical_lookup.get(availability_id),
        )
    return rows


def apply_direct_transition(entry: Mapping[str, Any], evidence: Mapping[str, Any]) -> _LifecycleRow:
    """Apply one direct availability transition without touching storage."""
    return apply_direct_availability_evidence(dict(entry), dict(evidence))


def apply_direct_removal(
    lifecycle_rows: dict[str, _LifecycleRow],
    tombstones: _TombstoneRows,
    *,
    lifecycle_key: str,
    availability_id: str,
    canonical_row: Any,
    evidence: Mapping[str, Any],
    checked_at: str,
) -> _LifecycleRow:
    """Apply one direct closure transition and capture its tombstone together."""
    base_entry = dict(lifecycle_rows.get(lifecycle_key) or {})
    if not base_entry:
        payload = _row_payload(canonical_row)
        base_entry = {
            "availabilityId": availability_id,
            "title": clean_text(payload.get("title")),
            "company": clean_text(payload.get("company")),
            "jobLink": clean_text(payload.get("jobLink")),
            "source": clean_text(payload.get("source")),
            "sourceJobId": clean_text(payload.get("sourceJobId")),
            "firstSeenAt": clean_text(payload.get("firstSeenAt")) or checked_at,
            "lastSeenAt": clean_text(payload.get("lastSeenAt")) or checked_at,
            "dedupKey": clean_text(payload.get("dedupKey")),
        }
    next_entry = apply_direct_transition(base_entry, evidence)
    next_entry["availabilityId"] = clean_text(next_entry.get("availabilityId")) or availability_id
    _capture_tombstone_for_entry(
        tombstones, next_entry, availability_id=availability_id, canonical_row=canonical_row
    )
    lifecycle_rows[lifecycle_key] = next_entry
    return next_entry


def record_closed_lifecycle_entry(
    lifecycle_rows: dict[str, _LifecycleRow],
    tombstones: _TombstoneRows | None,
    *,
    lifecycle_key: str,
    next_entry: _LifecycleRow,
    canonical_row: Any | None = None,
) -> _LifecycleRow:
    """Store a lifecycle closure and its matching tombstone."""
    lifecycle_rows[lifecycle_key] = next_entry
    if tombstones is not None:
        _capture_tombstone_for_entry(
            tombstones,
            next_entry,
            availability_id=_availability_id(next_entry),
            canonical_row=canonical_row,
        )
    return next_entry


def apply_missing_lifecycle_transition(
    entry: Mapping[str, Any],
    *,
    finished_at: str,
    now_dt: Any,
    remove_to_archive_days: int,
) -> _LifecycleRow:
    """Apply the shared source-absent closure transition for an entry."""
    return _apply_missing_lifecycle_entry(
        dict(entry),
        now_dt=now_dt,
        finished_at=finished_at,
        remove_to_archive_days=remove_to_archive_days,
    )


def _default_lifecycle_writer(lifecycle_path: Path, rows: dict[str, dict[str, Any]]) -> None:
    from src.jobs.state_lifecycle_normalization import write_job_lifecycle_state

    write_job_lifecycle_state(lifecycle_path, rows)


def commit_lifecycle_and_tombstones(
    *,
    lifecycle_path: Path,
    lifecycle_rows: Mapping[str, Mapping[str, Any]],
    tombstones: Mapping[str, Mapping[str, Any]] | None = None,
    tombstone_path: Path | None = None,
    previous_tombstones: Mapping[str, Mapping[str, Any]] | None = None,
    updated_at: str = "",
    lifecycle_writer: Callable[[Path, dict[str, dict[str, Any]]], None] | None = None,
    tombstone_writer: Callable[..., None] = write_availability_tombstones,
    archive_rows_by_year: Mapping[int, Mapping[str, Mapping[str, Any]]] | None = None,
    archive_writer: Callable[..., None] | None = None,
) -> None:
    """Persist archive rows, tombstones, and lifecycle state as one paired step.

    Archive rows are written before the lifecycle prunes them, tombstones are
    written before lifecycle removes the closed row, and a lifecycle failure
    restores the previous tombstones so the two files cannot disagree.
    """
    if archive_writer is not None and archive_rows_by_year:
        archive_writer(
            lifecycle_state_path=lifecycle_path, archive_rows_by_year=archive_rows_by_year
        )
    writer = lifecycle_writer or _default_lifecycle_writer
    tombstones_changed = tombstone_path is not None and tombstones is not None
    if tombstones_changed and previous_tombstones is None and tombstone_path is not None:
        try:
            previous_tombstones = read_availability_tombstones(tombstone_path)
        except (OSError, RuntimeError, TypeError, ValueError):
            previous_tombstones = {}
    if tombstones_changed:
        tombstone_writer(tombstone_path, tombstones, updated_at=updated_at)
    try:
        writer(lifecycle_path, {str(key): dict(row) for key, row in lifecycle_rows.items()})
    except Exception:
        if tombstones_changed and previous_tombstones is not None:
            try:
                tombstone_writer(tombstone_path, previous_tombstones, updated_at=updated_at)
            except Exception:
                pass
        raise


def lifecycle_rows_with_archive_history(
    data_dir: Path,
    lifecycle_rows: Mapping[str, Mapping[str, Any]],
) -> dict[str, Mapping[str, Any]]:
    """Add archived audit-file rows to the current lifecycle rows for checks."""
    from src.jobs.state_lifecycle_normalization import read_job_lifecycle_state

    merged: dict[str, Mapping[str, Any]] = dict(lifecycle_rows)
    seen_ids = {
        _availability_id(entry)
        for entry in merged.values()
        if isinstance(entry, Mapping) and _availability_id(entry)
    }
    archive_paths = sorted(
        set(data_dir.glob("jobs-lifecycle-archive-*.json"))
        | set(data_dir.glob("jobs-lifecycle-archive-*.json.gz"))
    )
    for archive_path in archive_paths:
        if not archive_path.is_file():
            continue
        try:
            archived_rows = read_job_lifecycle_state(archive_path)
        except (OSError, RuntimeError, TypeError, ValueError):
            continue
        for key, entry in archived_rows.items():
            if not isinstance(entry, Mapping):
                continue
            availability_id = _availability_id(entry)
            if not availability_id or availability_id in seen_ids:
                continue
            merged[f"__archive__:{key}:{availability_id}"] = entry
            seen_ids.add(availability_id)
    return merged


def _backup_lifecycle_tombstone_files(data_dir: Path, *, now_iso: str) -> tuple[Path, int]:
    stamp = "".join(ch for ch in clean_text(now_iso) if ch.isalnum())[:24] or datetime.now(
        UTC
    ).strftime("%Y%m%dT%H%M%SZ")
    base = data_dir / f"lifecycle-tombstone-repair-backup-{stamp}"
    backup_dir = base
    suffix = 2
    while backup_dir.exists():
        backup_dir = base.with_name(f"{base.name}-{suffix}")
        suffix += 1
    backup_dir.mkdir(parents=True, exist_ok=False)
    copied = 0
    for name in (
        "jobs-lifecycle-state.json",
        "jobs-lifecycle-state.json.gz",
        "jobs-availability-tombstones.json",
        "jobs-availability-tombstones.json.gz",
    ):
        source = data_dir / name
        if source.is_file():
            shutil.copy2(source, backup_dir / name)
            copied += 1
    return backup_dir, copied


def _published_db_availability_ids(data_dir: Path) -> tuple[str, set[str], str]:
    db_path = data_dir / "baluffo-runtime.db"
    if not db_path.is_file():
        return "", set(), "no_sqlite_store"
    try:
        connection = sqlite3.connect(str(db_path), timeout=5.0)
    except sqlite3.Error as exc:
        return "", set(), str(exc) or "sqlite unavailable"
    try:
        connection.execute("PRAGMA query_only = ON")
        has_state = connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'job_feed_state'"
        ).fetchone()
        if has_state is None:
            return "", set(), "no_published_generation"
        row = connection.execute(
            "SELECT current_generation FROM job_feed_state WHERE id = 1"
        ).fetchone()
        generation = clean_text(row[0]) if row else ""
        if not generation:
            return "", set(), "no_published_generation"
        rows = connection.execute(
            "SELECT json_extract(payload_json, '$.availabilityId') "
            "FROM jobs WHERE feed_generation = ?",
            (generation,),
        ).fetchall()
        availability_ids = {clean_text(item[0]) for item in rows if clean_text(item[0])}
        return generation, availability_ids, ""
    except sqlite3.Error as exc:
        return "", set(), str(exc) or "sqlite error"
    finally:
        connection.close()


def repair_lifecycle_tombstones_on_startup(
    data_dir: Path | str,
    *,
    now_iso: str,
) -> dict[str, Any]:
    """One-time startup repair for lifecycle/tombstone/published-DB disagreement.

    Active lifecycle rows absent from the published SQLite generation have no
    live source row backing them and close as source-absent with their tombstone
    in the same commit. Verification_overdue rows are intentionally projected
    out of the published feed while staying active and restorable from their
    tombstone, so repair keeps them active and only backfills a missing
    tombstone. Missing likely_removed tombstones are backfilled and tombstones
    pointing at archived audit rows are pruned while the archived lifecycle rows
    stay in history. A backup of the pre-repair lifecycle and tombstone artifacts
    is written before any change; a second run sees zero counts and writes nothing.
    """
    from src.jobs.state_lifecycle_normalization import read_job_lifecycle_state

    resolved = Path(data_dir).expanduser().resolve()
    lifecycle_path = resolved / "jobs-lifecycle-state.json"
    tombstone_path = resolved / "jobs-availability-tombstones.json"
    empty_counts = LifecycleTombstoneCounts()
    with jobs_feed_reconciliation_lock(resolved, operation="lifecycle_tombstone_repair"):
        generation, db_ids, db_reason = _published_db_availability_ids(resolved)
        if not generation:
            return {
                "applied": False,
                "reason": db_reason or "no_published_generation",
                "generation": "",
                "countsBefore": empty_counts.as_dict(),
                "countsAfter": empty_counts.as_dict(),
                "closedCount": 0,
                "tombstonesWritten": 0,
                "tombstonesRemoved": 0,
                "tombstoneCountBefore": 0,
                "tombstoneCountAfter": 0,
                "backupDir": "",
                "backupFileCount": 0,
            }
        lifecycle_rows = read_job_lifecycle_state(lifecycle_path)
        existing_tombstones = read_availability_tombstones(tombstone_path)
        before_counts = reconcile_lifecycle_tombstone_counts(
            lifecycle_rows_with_archive_history(resolved, lifecycle_rows),
            existing_tombstones,
            db_ids,
        )
        if before_counts.ok:
            return {
                "applied": False,
                "reason": "already_reconciled",
                "generation": generation,
                "countsBefore": before_counts.as_dict(),
                "countsAfter": before_counts.as_dict(),
                "closedCount": 0,
                "tombstonesWritten": 0,
                "tombstonesRemoved": 0,
                "tombstoneCountBefore": len(existing_tombstones),
                "tombstoneCountAfter": len(existing_tombstones),
                "backupDir": "",
                "backupFileCount": 0,
            }
        backup_dir, backup_file_count = _backup_lifecycle_tombstone_files(resolved, now_iso=now_iso)
        now_dt = parse_datetime(now_iso) or datetime.now(UTC)
        staged_tombstones = dict(existing_tombstones)
        closed_count = 0
        for key, entry in list(lifecycle_rows.items()):
            if not isinstance(entry, Mapping) or _lifecycle_status(entry) != "active":
                continue
            availability_id = _availability_id(entry)
            if not availability_id or availability_id in db_ids:
                continue
            if _availability_status(entry) == "verification_overdue":
                continue
            next_entry = apply_missing_lifecycle_transition(
                entry,
                finished_at=now_iso,
                now_dt=now_dt,
                remove_to_archive_days=LIFECYCLE_REMOVE_TO_ARCHIVE_DAYS,
            )
            record_closed_lifecycle_entry(
                lifecycle_rows,
                staged_tombstones,
                lifecycle_key=str(key),
                next_entry=next_entry,
            )
            closed_count += 1
        tombstones = sync_tombstones_with_lifecycle(
            staged_tombstones, lifecycle_rows=lifecycle_rows
        )
        after_counts = reconcile_lifecycle_tombstone_counts(
            lifecycle_rows_with_archive_history(resolved, lifecycle_rows),
            tombstones,
            db_ids,
        )
        if not after_counts.ok:
            raise RuntimeError("lifecycle tombstone repair did not reconcile")
        tombstones_written = len(set(tombstones) - set(existing_tombstones))
        tombstones_removed = len(set(existing_tombstones) - set(tombstones))
        commit_lifecycle_and_tombstones(
            lifecycle_path=lifecycle_path,
            lifecycle_rows=lifecycle_rows,
            tombstones=tombstones,
            tombstone_path=tombstone_path,
            previous_tombstones=existing_tombstones,
            updated_at=now_iso,
        )
        return {
            "applied": True,
            "reason": "repaired",
            "generation": generation,
            "countsBefore": before_counts.as_dict(),
            "countsAfter": after_counts.as_dict(),
            "closedCount": closed_count,
            "tombstonesWritten": tombstones_written,
            "tombstonesRemoved": tombstones_removed,
            "tombstoneCountBefore": len(existing_tombstones),
            "tombstoneCountAfter": len(tombstones),
            "lifecycleRowCount": len(lifecycle_rows),
            "backupDir": str(backup_dir),
            "backupFileCount": backup_file_count,
        }


def reconcile_lifecycle_tombstone_counts(
    lifecycle_rows: Mapping[str, Mapping[str, Any]],
    tombstones: Mapping[str, Any] | set[str] | frozenset[str],
    db_availability_ids: set[str] | frozenset[str],
) -> LifecycleTombstoneCounts:
    """Report lifecycle/tombstone/DB disagreement counts and ignored overdue rows."""
    likely_missing = 0
    active_missing = 0
    archived_with = 0
    overdue_outside = 0
    for entry in lifecycle_rows.values():
        if not isinstance(entry, Mapping):
            continue
        availability_id = _availability_id(entry)
        if not availability_id:
            continue
        status = _lifecycle_status(entry)
        if status == "likely_removed" and availability_id not in tombstones:
            likely_missing += 1
        elif status == "active" and availability_id not in db_availability_ids:
            if (
                _availability_status(entry) == "verification_overdue"
                and availability_id in tombstones
            ):
                overdue_outside += 1
            else:
                active_missing += 1
        elif status == "archived" and availability_id in tombstones:
            archived_with += 1
    return LifecycleTombstoneCounts(
        likely_removed_without_tombstone=likely_missing,
        active_missing_from_db=active_missing,
        archived_with_tombstone=archived_with,
        overdue_outside_db_with_tombstone=overdue_outside,
    )


__all__ = [
    "LifecycleTombstoneCounts",
    "apply_direct_removal",
    "apply_direct_transition",
    "apply_missing_lifecycle_transition",
    "commit_lifecycle_and_tombstones",
    "lifecycle_rows_with_archive_history",
    "reconcile_lifecycle_tombstone_counts",
    "record_closed_lifecycle_entry",
    "repair_lifecycle_tombstones_on_startup",
    "sync_tombstones_with_lifecycle",
]
