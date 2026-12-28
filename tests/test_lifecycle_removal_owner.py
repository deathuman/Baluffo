from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from src.jobs.availability_tombstones import (
    read_availability_tombstone_ids,
    read_availability_tombstones,
    write_availability_tombstones,
)
from src.jobs.common.config import OUTPUT_FIELDS, REQUIRED_FIELDS
from src.jobs.lifecycle_removal_owner import (
    LifecycleTombstoneCounts,
    commit_lifecycle_and_tombstones,
    reconcile_lifecycle_tombstone_counts,
    repair_lifecycle_tombstones_on_startup,
    sync_tombstones_with_lifecycle,
)
from src.jobs.state_lifecycle_normalization import (
    read_job_lifecycle_state,
    write_job_lifecycle_state,
)
from src.shared.json_io import gzip_backed_json_storage_path, read_json
from src.storage import BaluffoStore, JobRuntimeStore
from tests.helpers.pipeline_store_shapes import make_store_row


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
        "overdueOutsideDbWithTombstone": 0,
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


def test_commit_reads_existing_tombstones_for_rollback_when_previous_omitted(
    tmp_path: Path,
) -> None:
    lifecycle_path = tmp_path / "jobs-lifecycle-state.json"
    tombstone_path = tmp_path / "jobs-availability-tombstones.json"
    previous = {
        "availability_old": {
            "canonicalRow": make_store_row("availability_old", index=1),
            "retiredAt": "2026-07-01T00:00:00+00:00",
            "reason": "source_absent",
        }
    }
    write_availability_tombstones(tombstone_path, previous, updated_at="2026-07-01T00:00:00+00:00")

    def fail_lifecycle(_path: Path, _rows: dict[str, Any]) -> None:
        raise OSError("lifecycle locked")

    with pytest.raises(OSError, match="lifecycle locked"):
        commit_lifecycle_and_tombstones(
            lifecycle_path=lifecycle_path,
            lifecycle_rows={"a": {"status": "likely_removed", "availabilityId": "availability_1"}},
            tombstones={
                "availability_1": {
                    "canonicalRow": make_store_row("availability_1", index=2),
                    "retiredAt": "2026-07-10T00:00:00+00:00",
                    "reason": "direct_unavailable",
                }
            },
            tombstone_path=tombstone_path,
            updated_at="2026-07-10T00:00:00+00:00",
            lifecycle_writer=fail_lifecycle,
        )

    restored = read_availability_tombstones(tombstone_path)
    assert set(restored) == {"availability_old"}
    assert restored["availability_old"]["canonicalRow"]["availabilityId"] == "availability_old"


def _seed_published_db(data_dir: Path, availability_ids: list[str]) -> None:
    store = BaluffoStore(data_dir)
    try:
        store.set_authority_mode("jobsFeed", "sqlite", reason="test-seed")
        rows = [
            make_store_row(availability_id, index=index)
            for index, availability_id in enumerate(availability_ids, start=1)
        ]
        JobRuntimeStore(store).replace_feed(run_id="seed", rows=rows)
    finally:
        store.close()


def test_startup_repair_closes_missing_db_rows_and_fixes_tombstones_once(
    tmp_path: Path,
) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    _seed_published_db(data_dir, ["availability_live"])
    lifecycle_path = data_dir / "jobs-lifecycle-state.json"
    tombstone_path = data_dir / "jobs-availability-tombstones.json"
    lifecycle_rows = {
        "availability:availability_live": {
            **_partial_closed_entry("availability_live", status="active"),
            "availabilityStatus": "available",
        },
        "availability:availability_gone": {
            **_partial_closed_entry("availability_gone", status="active"),
            "availabilityStatus": "available",
        },
        "availability:availability_missing": _partial_closed_entry(
            "availability_missing", status="likely_removed"
        ),
        "availability:availability_closed_ok": _partial_closed_entry(
            "availability_closed_ok", status="likely_removed"
        ),
        "availability:availability_archived": _partial_closed_entry(
            "availability_archived", status="archived"
        ),
    }
    write_job_lifecycle_state(lifecycle_path, lifecycle_rows)
    write_availability_tombstones(
        tombstone_path,
        {
            "availability_closed_ok": {
                "canonicalRow": make_store_row("availability_closed_ok", index=5),
                "retiredAt": "2026-07-10T10:00:00+00:00",
                "reason": "source_absent",
            },
            "availability_archived": {
                "canonicalRow": make_store_row("availability_archived", index=6),
                "retiredAt": "2026-07-10T10:00:00+00:00",
                "reason": "source_absent",
            },
            "availability_archive_only": {
                "canonicalRow": make_store_row("availability_archive_only", index=7),
                "retiredAt": "2026-07-10T10:00:00+00:00",
                "reason": "source_absent",
            },
        },
        updated_at="2026-07-10T10:00:00+00:00",
    )
    write_job_lifecycle_state(
        data_dir / "jobs-lifecycle-archive-2025.json",
        {
            "availability:availability_archive_only": {
                "status": "archived",
                "availabilityId": "availability_archive_only",
            }
        },
    )
    stored_lifecycle = gzip_backed_json_storage_path(lifecycle_path)
    original_lifecycle = stored_lifecycle.read_bytes()
    original_tombstones = tombstone_path.read_bytes()

    result = repair_lifecycle_tombstones_on_startup(data_dir, now_iso="2026-12-24T00:00:00+00:00")

    assert result["applied"] is True
    assert result["reason"] == "repaired"
    assert result["countsBefore"] == {
        "likelyRemovedWithoutTombstone": 1,
        "activeMissingFromDb": 1,
        "archivedWithTombstone": 2,
        "overdueOutsideDbWithTombstone": 0,
    }
    assert result["countsAfter"] == {
        "likelyRemovedWithoutTombstone": 0,
        "activeMissingFromDb": 0,
        "archivedWithTombstone": 0,
        "overdueOutsideDbWithTombstone": 0,
    }
    assert result["closedCount"] == 1
    assert result["tombstonesWritten"] == 2
    assert result["tombstonesRemoved"] == 2
    assert result["tombstoneCountBefore"] == 3
    assert result["tombstoneCountAfter"] == 3
    backup_dir = Path(result["backupDir"])
    assert backup_dir.is_dir()
    assert result["backupFileCount"] == 2
    assert (backup_dir / stored_lifecycle.name).read_bytes() == original_lifecycle
    assert (backup_dir / tombstone_path.name).read_bytes() == original_tombstones

    repaired_lifecycle = read_job_lifecycle_state(lifecycle_path)
    gone = repaired_lifecycle["availability:availability_gone"]
    assert gone["status"] == "likely_removed"
    assert gone["availabilityStatus"] == "unavailable"
    assert gone["availabilityEvidence"]["kind"] == "source_absent"
    assert repaired_lifecycle["availability:availability_live"]["status"] == "active"
    assert repaired_lifecycle["availability:availability_archived"]["status"] == "archived"
    archived_history = read_job_lifecycle_state(data_dir / "jobs-lifecycle-archive-2025.json")
    assert archived_history["availability:availability_archive_only"]["status"] == "archived"
    tombstones = read_availability_tombstones(tombstone_path)
    assert set(tombstones) == {
        "availability_gone",
        "availability_missing",
        "availability_closed_ok",
    }
    assert "availability_archived" not in set(read_availability_tombstone_ids(tombstone_path))
    assert set(OUTPUT_FIELDS) <= set(tombstones["availability_gone"]["canonicalRow"])
    assert tombstones["availability_gone"]["canonicalRow"]["availabilityId"] == "availability_gone"

    repaired_bytes = {
        stored_lifecycle: stored_lifecycle.read_bytes(),
        tombstone_path: tombstone_path.read_bytes(),
    }
    second = repair_lifecycle_tombstones_on_startup(data_dir, now_iso="2026-12-24T00:00:00+00:00")

    assert second["applied"] is False
    assert second["reason"] == "already_reconciled"
    assert second["closedCount"] == 0
    assert second["tombstonesWritten"] == 0
    assert second["backupDir"] == ""
    assert second["countsAfter"] == {
        "likelyRemovedWithoutTombstone": 0,
        "activeMissingFromDb": 0,
        "archivedWithTombstone": 0,
        "overdueOutsideDbWithTombstone": 0,
    }
    assert {path: path.read_bytes() for path in repaired_bytes} == repaired_bytes
    assert len(list(data_dir.glob("lifecycle-tombstone-repair-backup-*"))) == 1


def test_startup_repair_noops_without_published_generation(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    lifecycle_path = data_dir / "jobs-lifecycle-state.json"
    write_job_lifecycle_state(
        lifecycle_path,
        {"availability:gone": _partial_closed_entry("gone", status="active")},
    )
    stored_lifecycle = gzip_backed_json_storage_path(lifecycle_path)
    before = stored_lifecycle.read_bytes()

    result = repair_lifecycle_tombstones_on_startup(data_dir, now_iso="2026-12-24T00:00:00+00:00")

    assert result["applied"] is False
    assert result["reason"] == "no_sqlite_store"
    assert result["closedCount"] == 0
    assert result["backupDir"] == ""
    assert stored_lifecycle.read_bytes() == before
    assert list(data_dir.glob("lifecycle-tombstone-repair-backup-*")) == []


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
