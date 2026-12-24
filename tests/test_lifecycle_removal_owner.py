from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from src.jobs.availability_tombstones import read_availability_tombstones
from src.jobs.common.config import OUTPUT_FIELDS, REQUIRED_FIELDS
from src.jobs.lifecycle_removal_owner import (
    LifecycleTombstoneCounts,
    commit_lifecycle_and_tombstones,
    reconcile_lifecycle_tombstone_counts,
    sync_tombstones_with_lifecycle,
)
from src.jobs.state_lifecycle import read_job_lifecycle_state, write_job_lifecycle_state
from src.shared.json_io import read_json


def _partial_closed_entry(
    availability_id: str = "availability_1", *, status: str = "likely_removed"
) -> dict[str, Any]:
    return {
        "status": status,
        "availabilityId": availability_id,
        "availabilityStatus": "unavailable",
        "title": "Engine Programmer",
        "company": "Studio",
        "jobLink": "https://example.com/jobs/1",
        "source": "fixture",
        "sourceJobId": "src-1",
        "firstSeenAt": "2026-07-01T10:00:00+00:00",
        "lastSeenAt": "2026-07-10T10:00:00+00:00",
        "availabilityUnavailableAt": "2026-07-10T10:00:00+00:00",
        "availabilityEvidence": {"kind": "source_absent", "confidence": "definitive"},
    }


def test_sync_backfills_likely_removed_tombstone_from_partial_lifecycle_row() -> None:
    lifecycle = {"availability:availability_1": _partial_closed_entry()}

    tombstones = sync_tombstones_with_lifecycle({}, lifecycle_rows=lifecycle)

    tombstone = tombstones["availability_1"]
    canonical = tombstone["canonicalRow"]
    assert set(REQUIRED_FIELDS) <= set(canonical)
    assert set(OUTPUT_FIELDS) <= set(canonical)
    assert canonical["availabilityId"] == "availability_1"
    assert canonical["title"] == "Engine Programmer"
    assert canonical["workType"] == ""
    assert tombstone["reason"] == "source_absent"
    assert tombstone["retiredAt"] == "2026-07-10T10:00:00+00:00"


def test_sync_keeps_archived_history_and_removes_its_tombstone() -> None:
    archived = _partial_closed_entry("availability_archived", status="archived")
    archived["archivedAt"] = "2026-07-11T10:00:00+00:00"
    lifecycle = {
        "availability:availability_archived": archived,
        "availability:availability_closed": _partial_closed_entry("availability_closed"),
    }
    existing = {
        "availability_archived": {
            "canonicalRow": {field: "" for field in OUTPUT_FIELDS}
            | {"availabilityId": "availability_archived"},
            "retiredAt": "2026-07-10T10:00:00+00:00",
            "reason": "source_absent",
        }
    }

    tombstones = sync_tombstones_with_lifecycle(existing, lifecycle_rows=lifecycle)

    assert set(tombstones) == {"availability_closed"}
    assert lifecycle["availability:availability_archived"] is archived
    assert archived["status"] == "archived"


def test_reconciliation_counts_report_the_three_disagreements() -> None:
    lifecycle = {
        "a": {"status": "likely_removed", "availabilityId": "availability_missing_tombstone"},
        "b": {
            "status": "likely_removed",
            "availabilityId": "availability_closed_with_tombstone",
        },
        "c": {"status": "active", "availabilityId": "availability_active_absent_db"},
        "d": {"status": "active", "availabilityId": "availability_active_in_db"},
        "e": {"status": "archived", "availabilityId": "availability_archived_with_tombstone"},
    }
    tombstones: dict[str, dict[str, Any]] = {
        "availability_closed_with_tombstone": {},
        "availability_archived_with_tombstone": {},
    }

    counts = reconcile_lifecycle_tombstone_counts(
        lifecycle, tombstones, {"availability_active_in_db"}
    )

    assert counts == LifecycleTombstoneCounts(
        likely_removed_without_tombstone=1,
        active_missing_from_db=1,
        archived_with_tombstone=1,
    )
    assert counts.ok is False
    assert counts.as_dict() == {
        "likelyRemovedWithoutTombstone": 1,
        "activeMissingFromDb": 1,
        "archivedWithTombstone": 1,
    }


def test_commit_writes_archive_then_tombstones_then_lifecycle(tmp_path: Path) -> None:
    calls: list[str] = []
    lifecycle_path = tmp_path / "jobs-lifecycle-state.json"
    tombstone_path = tmp_path / "jobs-availability-tombstones.json"

    commit_lifecycle_and_tombstones(
        lifecycle_path=lifecycle_path,
        lifecycle_rows={"a": {"status": "likely_removed", "availabilityId": "availability_1"}},
        tombstones={"availability_1": {"rows": {}}},
        tombstone_path=tombstone_path,
        previous_tombstones={},
        updated_at="2026-07-10T10:00:00+00:00",
        archive_rows_by_year={2026: {"old": {"status": "archived"}}},
        archive_writer=lambda **_kwargs: calls.append("archive"),
        tombstone_writer=lambda *_args, **_kwargs: calls.append("tombstone"),
        lifecycle_writer=lambda *_args, **_kwargs: calls.append("lifecycle"),
    )

    assert calls == ["archive", "tombstone", "lifecycle"]


def test_commit_restores_previous_tombstones_when_lifecycle_write_fails(tmp_path: Path) -> None:
    lifecycle_path = tmp_path / "jobs-lifecycle-state.json"
    tombstone_path = tmp_path / "jobs-availability-tombstones.json"
    previous = {"availability_old": {"canonicalRow": {}, "retiredAt": "", "reason": ""}}
    written: list[Any] = []

    def tombstone_writer(_path: Path, rows: dict[str, Any], **_kwargs: Any) -> None:
        written.append(rows)

    def fail_lifecycle(_path: Path, _rows: dict[str, Any]) -> None:
        raise OSError("lifecycle locked")

    with pytest.raises(OSError, match="lifecycle locked"):
        commit_lifecycle_and_tombstones(
            lifecycle_path=lifecycle_path,
            lifecycle_rows={"a": {"status": "likely_removed", "availabilityId": "availability_1"}},
            tombstones={"availability_1": {"rows": {}}},
            tombstone_path=tombstone_path,
            previous_tombstones=previous,
            lifecycle_writer=fail_lifecycle,
            tombstone_writer=tombstone_writer,
        )

    assert written == [{"availability_1": {"rows": {}}}, previous]


def test_commit_persists_lifecycle_and_tombstone_files_together(tmp_path: Path) -> None:
    lifecycle_path = tmp_path / "jobs-lifecycle-state.json"
    tombstone_path = tmp_path / "jobs-availability-tombstones.json"
    write_job_lifecycle_state(lifecycle_path, {})
    archived = _partial_closed_entry("availability_archived", status="archived")
    lifecycle_rows = {
        "availability:availability_closed": _partial_closed_entry("availability_closed"),
        "availability:availability_archived": archived,
    }
    tombstones = sync_tombstones_with_lifecycle({}, lifecycle_rows=lifecycle_rows)

    commit_lifecycle_and_tombstones(
        lifecycle_path=lifecycle_path,
        lifecycle_rows=lifecycle_rows,
        tombstones=tombstones,
        tombstone_path=tombstone_path,
        previous_tombstones={},
        updated_at="2026-07-10T10:00:00+00:00",
    )

    assert set(read_job_lifecycle_state(lifecycle_path)) == {
        "availability:availability_closed",
        "availability:availability_archived",
    }
    assert set(read_availability_tombstones(tombstone_path)) == {"availability_closed"}
    assert set(read_json(tombstone_path, {})["rows"]) == {"availability_closed"}
