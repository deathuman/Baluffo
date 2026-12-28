"""Post-publish jobs feed count assertion shared by every publish path.

The feed JSON files, the published SQLite generation, and ``job_feed_state``
must describe the same number of rows.  This helper only reads state; callers
decide how to surface a mismatch through the existing log, diagnostic, pipeline
warning, and data-quality detail surfaces.
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from src.shared.json_io import existing_json_candidate, read_json
from src.shared.utils import coerce_non_negative_int as _safe_count

FEED_PUBLISH_MISMATCH_CODE = "jobs_feed_publish_mismatch"
FEED_PUBLISH_MISMATCH_EVENT = "jobs_feed_publish_integrity_mismatch"
FEED_PUBLISH_MISMATCH_KIND = "feed_publish_mismatch"
DEFAULT_DB_NAME = "baluffo-runtime.db"
LIFECYCLE_ARTIFACT_NAME = "jobs-lifecycle-state.json"
TOMBSTONE_ARTIFACT_NAME = "jobs-availability-tombstones.json"


@dataclass(frozen=True)
class LifecycleTombstoneReconciliation:
    """Counts for lifecycle, tombstone, and published-DB disagreement."""

    checked: bool = True
    ok: bool = True
    likely_removed_without_tombstone: int = 0
    active_missing_from_db: int = 0
    archived_with_tombstone: int = 0
    overdue_outside_db_with_tombstone: int = 0
    reason: str = ""

    @property
    def mismatch(self) -> bool:
        return self.checked and not self.ok

    def message(self) -> str:
        if self.ok:
            return ""
        if self.checked:
            text = (
                "Jobs lifecycle/tombstone reconciliation mismatch: "
                f"likely_removed without tombstone={self.likely_removed_without_tombstone}, "
                f"active missing from DB={self.active_missing_from_db}, "
                f"archived with tombstone={self.archived_with_tombstone}"
            )
            return f"{text} ({self.reason})" if self.reason else text
        return f"Jobs lifecycle/tombstone reconciliation could not be checked: {self.reason or 'unavailable'}"

    def details(self) -> dict[str, Any]:
        return {
            "likelyRemovedWithoutTombstone": self.likely_removed_without_tombstone,
            "activeMissingFromDb": self.active_missing_from_db,
            "archivedWithTombstone": self.archived_with_tombstone,
            "overdueOutsideDbWithTombstone": self.overdue_outside_db_with_tombstone,
            "reason": self.reason,
        }

    def summary(self) -> dict[str, Any]:
        return {
            "checked": self.checked,
            "ok": self.ok,
            "message": self.message() if not self.ok else "",
            **self.details(),
        }


@dataclass(frozen=True)
class FeedPublishIntegrity:
    """Snapshot of the three publish row counts plus lifecycle agreement."""

    checked: bool
    ok: bool
    feed_count: int = 0
    db_count: int = 0
    state_count: int = 0
    generation: str = ""
    reason: str = ""
    lifecycle_reconciliation: LifecycleTombstoneReconciliation = field(
        default_factory=LifecycleTombstoneReconciliation
    )

    @property
    def mismatch(self) -> bool:
        return self.checked and not self.ok

    def message(self) -> str:
        if self.ok:
            return ""
        parts: list[str] = []
        if self.checked:
            if self.feed_count != self.db_count or self.feed_count != self.state_count:
                text = (
                    "Jobs feed publish count mismatch: "
                    f"feed rows={self.feed_count}, "
                    f"DB published rows={self.db_count}, "
                    f"feed state rows={self.state_count}"
                )
                parts.append(f"{text} ({self.reason})" if self.reason else text)
        elif self.reason:
            parts.append(f"Jobs feed publish count could not be checked: {self.reason}")
        if self.lifecycle_reconciliation.mismatch:
            parts.append(self.lifecycle_reconciliation.message())
        if parts:
            return "; ".join(parts)
        return f"Jobs feed publish count could not be checked: {self.reason or 'unavailable'}"

    def details(self) -> dict[str, Any]:
        return {
            "feedRowCount": self.feed_count,
            "dbRowCount": self.db_count,
            "feedStateRowCount": self.state_count,
            "generation": self.generation,
            "reason": self.reason,
            "lifecycleReconciliation": self.lifecycle_reconciliation.summary(),
        }

    def summary(self) -> dict[str, Any]:
        return {
            "checked": self.checked,
            "ok": self.ok,
            "message": self.message() if not self.ok else "",
            **self.details(),
        }


def count_jobs_feed_rows(feed_path: Path | str) -> int | None:
    """Return the row count in the published feed JSON, or ``None``."""
    path = Path(feed_path)
    if existing_json_candidate(path) is None:
        return None
    payload = read_json(path, None)
    if isinstance(payload, list):
        return sum(1 for row in payload if isinstance(row, dict))
    if isinstance(payload, dict) and isinstance(payload.get("jobs"), list):
        return sum(1 for row in payload["jobs"] if isinstance(row, dict))
    return None


def _read_authority_mode(connection: sqlite3.Connection) -> str:
    """Return the jobsFeed authority mode, defaulting to the store's sqlite mode."""
    try:
        has_table = connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'storage_authority_modes'"
        ).fetchone()
        if has_table is None:
            return "sqlite"
        row = connection.execute(
            "SELECT mode FROM storage_authority_modes WHERE surface = 'jobsFeed'"
        ).fetchone()
    except sqlite3.Error:
        return "sqlite"
    return str(row[0] or "sqlite").strip().lower() if row else "sqlite"


def _read_db_counts(data_dir: Path, runtime_store: Any | None) -> tuple[str, int, int, str, str]:
    """Return ``(generation, db_rows, state_rows, error, authority_mode)`` read-only."""
    if runtime_store is not None:
        mode = "json"
        try:
            modes = runtime_store.store.get_authority_modes() or {}
            mode = str(modes.get("jobsFeed") or "sqlite").strip().lower()
        except (AttributeError, sqlite3.Error):
            pass
        generation = str(runtime_store.current_generation() or "").strip()
        summary = runtime_store.current_summary() or {}
        state_count = _safe_count(summary.get("rowCount"))
        if not generation:
            return "", 0, state_count, "", mode
        scalar = runtime_store.store.execute_scalar(
            "SELECT COUNT(*) FROM jobs WHERE feed_generation = ?",
            (generation,),
        )
        return generation, _safe_count(scalar), state_count, "", mode
    db_path = Path(data_dir) / DEFAULT_DB_NAME
    if not db_path.exists():
        return "", 0, 0, "database missing", ""
    connection = sqlite3.connect(str(db_path), timeout=5.0)
    try:
        connection.execute("PRAGMA query_only = ON")
        mode = _read_authority_mode(connection)
        row = connection.execute(
            "SELECT current_generation, row_count FROM job_feed_state WHERE id = 1"
        ).fetchone()
        if row is None:
            return "", 0, 0, "feed state missing", mode
        generation = str(row[0] or "").strip()
        state_count = _safe_count(row[1])
        if not generation:
            return "", 0, state_count, "", mode
        db_row = connection.execute(
            "SELECT COUNT(*) FROM jobs WHERE feed_generation = ?",
            (generation,),
        ).fetchone()
        return generation, _safe_count(db_row[0] if db_row else 0), state_count, "", mode
    finally:
        connection.close()


def _read_db_availability_ids(
    data_dir: Path,
    runtime_store: Any | None,
    generation: str,
) -> set[str]:
    """Read published feed availability ids without loading full row payloads."""
    if runtime_store is not None:
        rows = runtime_store.store.execute_read(
            "SELECT json_extract(payload_json, '$.availabilityId') AS availability_id "
            "FROM jobs WHERE feed_generation = ?",
            (generation,),
        )
        return {
            str(row.get("availability_id") or "").strip()
            for row in rows
            if str(row.get("availability_id") or "").strip()
        }
    connection = sqlite3.connect(str(data_dir / DEFAULT_DB_NAME), timeout=5.0)
    try:
        connection.execute("PRAGMA query_only = ON")
        rows = connection.execute(
            "SELECT json_extract(payload_json, '$.availabilityId') "
            "FROM jobs WHERE feed_generation = ?",
            (generation,),
        ).fetchall()
        return {str(row[0] or "").strip() for row in rows if str(row[0] or "").strip()}
    finally:
        connection.close()


def check_lifecycle_tombstone_reconciliation(
    *,
    data_dir: Path | str,
    db_availability_ids: set[str] | frozenset[str],
) -> LifecycleTombstoneReconciliation:
    """Compare lifecycle statuses, tombstone ids, and published DB ids."""
    from src.jobs.availability_tombstones import read_availability_tombstone_ids
    from src.jobs.lifecycle_removal_owner import (
        lifecycle_rows_with_archive_history,
        reconcile_lifecycle_tombstone_counts,
    )
    from src.jobs.state_lifecycle_normalization import read_job_lifecycle_state

    resolved = Path(data_dir)
    try:
        lifecycle_rows = read_job_lifecycle_state(resolved / LIFECYCLE_ARTIFACT_NAME)
        reconciliation_rows = lifecycle_rows_with_archive_history(resolved, lifecycle_rows)
        tombstone_ids = read_availability_tombstone_ids(resolved / TOMBSTONE_ARTIFACT_NAME)
        counts = reconcile_lifecycle_tombstone_counts(
            reconciliation_rows, tombstone_ids, db_availability_ids
        )
    except (OSError, RuntimeError, TypeError, ValueError) as exc:
        return LifecycleTombstoneReconciliation(
            checked=True,
            ok=False,
            reason=str(exc) or type(exc).__name__,
        )
    overdue_ignored = counts.overdue_outside_db_with_tombstone
    ignored_reason = (
        f"ignored {overdue_ignored} active verification_overdue "
        f"{'row' if overdue_ignored == 1 else 'rows'} outside published DB "
        "with valid tombstones"
        if overdue_ignored
        else ""
    )
    return LifecycleTombstoneReconciliation(
        checked=True,
        ok=counts.ok,
        likely_removed_without_tombstone=counts.likely_removed_without_tombstone,
        active_missing_from_db=counts.active_missing_from_db,
        archived_with_tombstone=counts.archived_with_tombstone,
        overdue_outside_db_with_tombstone=overdue_ignored,
        reason=ignored_reason,
    )


def check_jobs_feed_publish_integrity(
    *,
    data_dir: Path | str,
    feed_path: Path | str,
    runtime_store: Any | None = None,
) -> FeedPublishIntegrity:
    """Compare feed rows, DB published rows, feed-state rows, and lifecycle."""
    feed_count = count_jobs_feed_rows(feed_path)
    feed_missing = feed_count is None
    feed_rows = 0 if feed_count is None else feed_count
    try:
        generation, db_count, state_count, read_note, authority_mode = _read_db_counts(
            Path(data_dir), runtime_store
        )
    except (sqlite3.Error, AttributeError, OSError, RuntimeError, TypeError, ValueError) as exc:
        return FeedPublishIntegrity(
            checked=True,
            ok=False,
            feed_count=feed_rows,
            reason=str(exc) or type(exc).__name__,
        )
    if not generation:
        skipped_reconciliation = LifecycleTombstoneReconciliation(
            checked=False,
            ok=True,
            reason=read_note or "no published generation",
        )
        if authority_mode in {"sqlite", "shadow"} and not feed_missing:
            return FeedPublishIntegrity(
                checked=True,
                ok=False,
                feed_count=feed_rows,
                db_count=0,
                state_count=state_count,
                reason=read_note or "no published generation",
                lifecycle_reconciliation=skipped_reconciliation,
            )
        return FeedPublishIntegrity(
            checked=False,
            ok=True,
            feed_count=feed_rows,
            state_count=state_count,
            reason=read_note or "no published generation",
            lifecycle_reconciliation=skipped_reconciliation,
        )
    reason = ""
    if feed_missing:
        reason = "feed rows unavailable"
    elif not (feed_rows == db_count == state_count):
        reason = "row counts differ"
    try:
        db_availability_ids = _read_db_availability_ids(Path(data_dir), runtime_store, generation)
        reconciliation = check_lifecycle_tombstone_reconciliation(
            data_dir=data_dir, db_availability_ids=db_availability_ids
        )
    except (sqlite3.Error, AttributeError, OSError, RuntimeError, TypeError, ValueError) as exc:
        reconciliation = LifecycleTombstoneReconciliation(
            checked=True,
            ok=False,
            reason=str(exc) or type(exc).__name__,
        )
    return FeedPublishIntegrity(
        checked=True,
        ok=not reason and reconciliation.ok,
        feed_count=feed_rows,
        db_count=db_count,
        state_count=state_count,
        generation=generation,
        reason=reason,
        lifecycle_reconciliation=reconciliation,
    )


__all__ = [
    "FEED_PUBLISH_MISMATCH_CODE",
    "FEED_PUBLISH_MISMATCH_EVENT",
    "FEED_PUBLISH_MISMATCH_KIND",
    "FeedPublishIntegrity",
    "LifecycleTombstoneReconciliation",
    "check_jobs_feed_publish_integrity",
    "check_lifecycle_tombstone_reconciliation",
    "count_jobs_feed_rows",
]
