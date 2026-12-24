"""Live-shape non-game cleanup: 11,923 DB rows with 903 safe non-game rows.

The live 0.3.111 shape dropped 11,923 to 11,020 feed rows. This test rebuilds
that shape and checks the removed rows are all closed in the lifecycle state
and backed by tombstones, and that a second cleanup is a no-op.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from src.bridge.task_launch_jobs_feed import (
    JobsFeedContext,
    run_non_game_feed_cleanup,
)
from src.jobs.availability_tombstones import (
    read_availability_tombstones,
    write_availability_tombstones,
)
from src.jobs.common.config import OUTPUT_FIELDS
from src.jobs.state_lifecycle import read_job_lifecycle_state, write_job_lifecycle_state
from src.jobs.state_lifecycle_identity import availability_id_for_job
from src.pipeline_io import write_atomic_if_changed
from src.storage import BaluffoStore, JobRuntimeStore
from tests.helpers.pipeline_store_shapes import (
    CHECK_TIME,
    FEED_NAME,
    LIFECYCLE_NAME,
    REPORT_NAME,
    TOMBSTONE_NAME,
    lifecycle_entry_for_row,
    snapshot_changes,
    store_agreement,
    store_snapshot,
)

LIVE_DB_ROWS = 11_923
LIVE_SAFE_ROWS = 903
LIVE_KEPT_ROWS = LIVE_DB_ROWS - LIVE_SAFE_ROWS


def _live_row(index: int, *, safe: bool) -> dict[str, Any]:
    availability_id = f"availability_live_{index:05d}"
    row: dict[str, Any] = {field: "" for field in OUTPUT_FIELDS}
    row.update(
        {
            "id": f"job-{availability_id}",
            "title": "Shift Manager" if safe else f"Gameplay Programmer {index}",
            "company": "Dominos" if safe else f"Studio {index}",
            "city": "Remote",
            "country": "Remote",
            "workType": "Remote",
            "contractType": "Full-time",
            "jobLink": f"https://boards.example.test/jobs/{availability_id}",
            "sector": "Tech" if safe else "Games",
            "profession": "operations" if safe else "gameplay-programmer",
            "description": "Operate the store." if safe else "Build gameplay systems.",
            "source": "google_sheets" if safe else "shape_source",
            "sourceJobId": f"src-{index}",
            "fetchedAt": CHECK_TIME,
            "postedAt": "2026-12-01T08:00:00+00:00",
            "status": "active",
            "firstSeenAt": CHECK_TIME,
            "lastSeenAt": CHECK_TIME,
            "availabilityId": availability_id,
            "availabilityStatus": "available",
            "availabilityCheckedAt": CHECK_TIME,
            "availabilityVerifiedAt": CHECK_TIME,
            "availabilityEvidence": {
                "kind": "source_present",
                "confidence": "definitive",
                "checkedAt": CHECK_TIME,
                "source": "shape.fixture",
            },
            "dedupKey": f"shape-key-{index}",
            "qualityScore": 0,
            "focusScore": 0,
            "sourceBundleCount": 0,
            "sourceBundle": [],
            "locations": [],
            "locationSummary": "Remote",
        }
    )
    return row


def _live_rows() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    safe_rows = [_live_row(index, safe=True) for index in range(1, LIVE_SAFE_ROWS + 1)]
    kept_rows = [
        _live_row(index, safe=False) for index in range(LIVE_SAFE_ROWS + 1, LIVE_DB_ROWS + 1)
    ]
    return safe_rows, kept_rows


def _write_json_feed(data_dir: Path, rows: list[dict[str, Any]]) -> None:
    write_atomic_if_changed(
        data_dir / FEED_NAME,
        json.dumps(rows, ensure_ascii=False, separators=(",", ":")),
    )


def _historic_rows(count: int) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for offset in range(count):
        row = _live_row(LIVE_DB_ROWS + offset + 1, safe=False)
        row["availabilityStatus"] = "unavailable"
        rows.append(row)
    return rows


def _seed_live_shape(
    data_dir: Path,
    rows: list[dict[str, Any]],
    *,
    historic_tombstones: int = 0,
) -> tuple[JobRuntimeStore, JobsFeedContext]:
    data_dir.mkdir(parents=True, exist_ok=True)
    _write_json_feed(data_dir, rows)
    lifecycle = {
        f"availability:{row['availabilityId']}": lifecycle_entry_for_row(row) for row in rows
    }
    historic = _historic_rows(historic_tombstones)
    for row in historic:
        availability_id = row["availabilityId"]
        lifecycle[f"availability:{availability_id}"] = lifecycle_entry_for_row(
            row,
            status="archived",
            availability_status="unavailable",
            unavailable_at=CHECK_TIME,
            closure_origin="source_absent",
            evidence_kind="source_absent",
        )
    write_job_lifecycle_state(data_dir / LIFECYCLE_NAME, lifecycle)
    if historic:
        write_availability_tombstones(
            data_dir / TOMBSTONE_NAME,
            {
                row["availabilityId"]: {
                    "canonicalRow": row,
                    "retiredAt": CHECK_TIME,
                    "reason": "source_absent",
                }
                for row in historic
            },
            updated_at=CHECK_TIME,
        )
    store = BaluffoStore(data_dir)
    store.set_authority_mode("jobsFeed", "sqlite", reason="live-shape")
    runtime = JobRuntimeStore(store)
    runtime.replace_feed(run_id="live-shape-seed", rows=rows)
    ctx = JobsFeedContext(
        data_dir=data_dir,
        jobs_fetch_report=data_dir / REPORT_NAME,
        now_iso=lambda: CHECK_TIME,
        bridge_log=lambda *_args, **_kwargs: None,
        save_json_atomic=lambda _path, _payload: None,
        job_runtime_store_factory=lambda: runtime,
    )
    return runtime, ctx


def test_live_shape_cleanup_closes_903_lifecycle_rows_and_writes_tombstones(
    tmp_path: Path,
) -> None:
    data_dir = tmp_path / "data"
    safe_rows, kept_rows = _live_rows()
    rows = [*safe_rows, *kept_rows]
    historic_count = 2
    runtime, ctx = _seed_live_shape(data_dir, rows, historic_tombstones=historic_count)
    try:
        safe_ids = {row["availabilityId"] for row in safe_rows}
        kept_ids = {row["availabilityId"] for row in kept_rows}
        closed_keys = {f"availability:{availability_id}" for availability_id in safe_ids}
        kept_keys = {f"availability:{availability_id}" for availability_id in kept_ids}

        first = run_non_game_feed_cleanup(ctx, dry_run=False, trigger="live-shape")

        assert first["ok"] is True
        assert first["mode"] == "sqlite"
        assert first["rowCount"] == LIVE_DB_ROWS
        assert first["safe"] == LIVE_SAFE_ROWS
        assert first["removed"] == LIVE_SAFE_ROWS
        assert first["kept"] == LIVE_KEPT_ROWS
        assert first["leftovers"] == 0
        assert first["bySource"] == {"google_sheets": LIVE_SAFE_ROWS}
        integrity = first["publishIntegrity"]
        assert integrity["ok"] is True
        assert integrity["feedRowCount"] == LIVE_KEPT_ROWS
        assert integrity["dbRowCount"] == LIVE_KEPT_ROWS
        assert integrity["feedStateRowCount"] == LIVE_KEPT_ROWS
        assert integrity["generation"] == runtime.current_generation()

        agreement = store_agreement(data_dir, expected_sqlite=True)
        assert agreement["ok"], agreement["checks"]
        assert agreement["counts"]["feed"] == LIVE_KEPT_ROWS
        assert agreement["counts"]["sqlite"] == LIVE_KEPT_ROWS
        assert agreement["counts"]["availableOutsideFeed"] == 0
        assert {row["availabilityId"] for row in runtime.current_rows()} == kept_ids

        lifecycle = read_job_lifecycle_state(data_dir / LIFECYCLE_NAME)
        assert len(lifecycle) == LIVE_DB_ROWS + historic_count
        closed_entries = {key: entry for key, entry in lifecycle.items() if key in closed_keys}
        assert len(closed_entries) == LIVE_SAFE_ROWS
        for entry in closed_entries.values():
            assert entry["availabilityStatus"] == "unavailable"
            assert entry["availabilityClosureOrigin"] == "direct"
            assert entry["status"] == "likely_removed"
        kept_entries = {key: entry for key, entry in lifecycle.items() if key in kept_keys}
        assert len(kept_entries) == LIVE_KEPT_ROWS
        assert all(entry["availabilityStatus"] == "available" for entry in kept_entries.values())

        tombstones = read_availability_tombstones(data_dir / TOMBSTONE_NAME)
        historic_ids = set(tombstones) - safe_ids
        assert len(historic_ids) == historic_count
        assert set(tombstones) == safe_ids | historic_ids
        assert len(tombstones) == LIVE_SAFE_ROWS + historic_count
        for availability_id in safe_ids:
            tombstone = tombstones[availability_id]
            assert tombstone["canonicalRow"]["availabilityId"] == availability_id
            assert tombstone["reason"] == "direct_closed"
        for availability_id in historic_ids:
            tombstone = tombstones[availability_id]
            assert tombstone["canonicalRow"]["availabilityId"] == availability_id
            assert tombstone["reason"] == "source_absent"

        before_second = store_snapshot(data_dir)
        generation = runtime.current_generation()
        second = run_non_game_feed_cleanup(ctx, dry_run=False, trigger="live-shape")

        assert second["ok"] is True
        assert second["rowCount"] == LIVE_KEPT_ROWS
        assert second["safe"] == 0
        assert second["removed"] == 0
        assert second["kept"] == LIVE_KEPT_ROWS
        assert second["leftovers"] == 0
        assert runtime.current_generation() == generation
        assert snapshot_changes(before_second, store_snapshot(data_dir)) == []
        assert (
            len(read_availability_tombstones(data_dir / TOMBSTONE_NAME))
            == LIVE_SAFE_ROWS + historic_count
        )
    finally:
        runtime.store.close()


def test_cleanup_closes_and_tombstones_removed_row_without_lifecycle_entry(
    tmp_path: Path,
) -> None:
    data_dir = tmp_path / "data"
    row = _live_row(1, safe=True)
    availability_id = row["availabilityId"]
    runtime, ctx = _seed_live_shape(data_dir, [row])
    try:
        write_job_lifecycle_state(data_dir / LIFECYCLE_NAME, {})

        result = run_non_game_feed_cleanup(ctx, dry_run=False, trigger="missing-lifecycle")

        assert result["ok"] is True
        assert result["removed"] == 1
        assert result["leftovers"] == 0
        assert result["publishIntegrity"]["ok"] is True
        assert result["publishIntegrity"]["feedRowCount"] == 0
        lifecycle = read_job_lifecycle_state(data_dir / LIFECYCLE_NAME)
        entry = lifecycle[f"availability:{availability_id}"]
        assert entry["availabilityId"] == availability_id
        assert entry["availabilityStatus"] == "unavailable"
        assert entry["availabilityClosureOrigin"] == "direct"
        assert entry["status"] == "likely_removed"
        assert entry["title"] == row["title"]
        assert entry["company"] == row["company"]
        tombstones = read_availability_tombstones(data_dir / TOMBSTONE_NAME)
        assert set(tombstones) == {availability_id}
        assert tombstones[availability_id]["canonicalRow"]["title"] == row["title"]
        agreement = store_agreement(data_dir, expected_sqlite=True)
        assert agreement["ok"], agreement["checks"]
    finally:
        runtime.store.close()


def test_cleanup_derives_identity_and_tombstones_row_without_availability_id(
    tmp_path: Path,
) -> None:
    data_dir = tmp_path / "data"
    row = _live_row(1, safe=True)
    row["availabilityId"] = ""
    derived_id = availability_id_for_job(row)
    assert derived_id
    runtime, ctx = _seed_live_shape(data_dir, [row])
    try:
        write_job_lifecycle_state(data_dir / LIFECYCLE_NAME, {})

        result = run_non_game_feed_cleanup(ctx, dry_run=False, trigger="missing-id")

        assert result["ok"] is True
        assert result["removed"] == 1
        assert result["leftovers"] == 0
        lifecycle = read_job_lifecycle_state(data_dir / LIFECYCLE_NAME)
        entry = lifecycle[f"availability:{derived_id}"]
        assert entry["availabilityId"] == derived_id
        assert entry["availabilityStatus"] == "unavailable"
        assert entry["availabilityClosureOrigin"] == "direct"
        assert entry["status"] == "likely_removed"
        tombstones = read_availability_tombstones(data_dir / TOMBSTONE_NAME)
        assert set(tombstones) == {derived_id}
        tombstone_row = tombstones[derived_id]["canonicalRow"]
        assert tombstone_row["availabilityId"] == derived_id
        assert tombstone_row["title"] == row["title"]
        agreement = store_agreement(data_dir, expected_sqlite=True)
        assert agreement["ok"], agreement["checks"]
    finally:
        runtime.store.close()
