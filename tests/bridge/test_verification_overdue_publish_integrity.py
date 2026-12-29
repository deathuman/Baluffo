"""Publish-integrity and startup-repair behavior for restorable overdue rows."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from src.bridge.task_launch_jobs_feed import (
    JobsFeedContext,
    _assert_jobs_feed_publish_integrity,
)
from src.jobs.availability_tombstones import (
    read_availability_tombstone_ids,
    read_availability_tombstones,
    write_availability_tombstones,
)
from src.jobs.feed_publish_integrity import (
    FEED_PUBLISH_MISMATCH_EVENT,
    check_jobs_feed_publish_integrity,
)
from src.jobs.lifecycle_removal_owner import repair_lifecycle_tombstones_on_startup
from src.jobs.state_lifecycle_normalization import (
    read_job_lifecycle_state,
    write_job_lifecycle_state,
)
from src.pipeline_io import write_atomic_if_changed
from src.storage import BaluffoStore, JobRuntimeStore
from tests.helpers.inline_bridge_builders import (
    make_bridge_test_finalize_alias_lifecycle_167,
)
from tests.helpers.pipeline_store_shapes import (
    lifecycle_entry_for_row,
    make_store_row,
    tombstone_entry,
)


def _seed_runtime(data_dir: Path, request: Any, rows: list[dict[str, Any]]) -> JobRuntimeStore:
    store = BaluffoStore(data_dir)
    request.addfinalizer(store.close)
    store.set_authority_mode("jobsFeed", "sqlite", reason="test-seed")
    runtime = JobRuntimeStore(store)
    runtime.replace_feed(run_id="seed", rows=rows)
    return runtime


def _feed_rows(rows: list[dict[str, Any]]) -> str:
    return json.dumps([{"availabilityId": row["availabilityId"]} for row in rows])


def _ctx(
    data_dir: Path, logs: list[dict[str, Any]], diagnostics: list[dict[str, Any]]
) -> JobsFeedContext:
    return JobsFeedContext(
        data_dir=data_dir,
        jobs_fetch_report=data_dir / "jobs-fetch-report.json",
        now_iso=lambda: "2026-12-25T12:00:00+00:00",
        bridge_log=lambda level, event, **fields: logs.append(
            {"level": level, "event": event, **fields}
        ),
        save_json_atomic=lambda _path, _payload: None,
        record_storage_diagnostic=lambda **fields: diagnostics.append(fields),
    )


def _write_lifecycle_and_tombstones(
    data_dir: Path,
    lifecycle_rows: dict[str, dict[str, Any]],
    tombstones: dict[str, dict[str, Any]],
) -> None:
    write_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json", lifecycle_rows)
    write_availability_tombstones(
        data_dir / "jobs-availability-tombstones.json",
        tombstones,
        updated_at="2026-12-25T00:00:00+00:00",
    )


def _overdue_state(
    data_dir: Path,
    *,
    live_rows: list[dict[str, Any]],
    overdue_rows: list[dict[str, Any]],
    include_tombstones: bool,
) -> None:
    lifecycle = {
        f"availability:{row['availabilityId']}": lifecycle_entry_for_row(row) for row in live_rows
    }
    for row in overdue_rows:
        lifecycle[f"availability:{row['availabilityId']}"] = lifecycle_entry_for_row(
            row,
            status="active",
            availability_status="verification_overdue",
            evidence_kind="check_failed",
        )
    tombstones = (
        {row["availabilityId"]: tombstone_entry(row, reason="check_failed") for row in overdue_rows}
        if include_tombstones
        else {}
    )
    _write_lifecycle_and_tombstones(data_dir, lifecycle, tombstones)
    write_atomic_if_changed(data_dir / "jobs-unified.json", _feed_rows(live_rows))


def test_publish_integrity_logs_no_mismatch_for_tombstoned_overdue_rows(
    tmp_path: Path, request: Any
) -> None:
    data_dir = tmp_path / "data"
    live_rows = make_bridge_test_finalize_alias_lifecycle_167(make_store_row)
    overdue_rows = [
        make_store_row("availability_overdue_1", index=3),
        make_store_row("availability_overdue_2", index=4),
    ]
    runtime = _seed_runtime(data_dir, request, live_rows)
    _overdue_state(
        data_dir,
        live_rows=live_rows,
        overdue_rows=overdue_rows,
        include_tombstones=True,
    )
    feed_path = data_dir / "jobs-unified.json"

    integrity = check_jobs_feed_publish_integrity(
        data_dir=data_dir, feed_path=feed_path, runtime_store=runtime
    )

    assert integrity.ok is True
    assert integrity.feed_count == integrity.db_count == integrity.state_count == 2
    reconciliation = integrity.lifecycle_reconciliation
    assert reconciliation.active_missing_from_db == 0
    assert reconciliation.overdue_outside_db_with_tombstone == 2
    assert (
        "ignored 2 active verification_overdue rows outside published DB" in reconciliation.reason
    )
    summary = integrity.summary()
    assert summary["ok"] is True
    assert summary["lifecycleReconciliation"]["activeMissingFromDb"] == 0
    assert summary["lifecycleReconciliation"]["overdueOutsideDbWithTombstone"] == 2

    logs: list[dict[str, Any]] = []
    diagnostics: list[dict[str, Any]] = []
    ctx = _ctx(data_dir, logs, diagnostics)
    _assert_jobs_feed_publish_integrity(ctx, runtime, feed_path=feed_path)
    assert [item for item in logs if item["event"] == FEED_PUBLISH_MISMATCH_EVENT] == []
    assert diagnostics == []


def test_healthy_lifecycle_state_logs_no_publish_mismatch(tmp_path: Path, request: Any) -> None:
    data_dir = tmp_path / "data"
    live_rows = [
        make_store_row("availability_healthy_1", index=1),
        make_store_row("availability_healthy_2", index=2),
    ]
    runtime = _seed_runtime(data_dir, request, live_rows)
    _overdue_state(
        data_dir,
        live_rows=live_rows,
        overdue_rows=[],
        include_tombstones=True,
    )
    feed_path = data_dir / "jobs-unified.json"
    logs: list[dict[str, Any]] = []
    diagnostics: list[dict[str, Any]] = []
    ctx = _ctx(data_dir, logs, diagnostics)

    integrity = _assert_jobs_feed_publish_integrity(ctx, runtime, feed_path=feed_path)

    assert integrity.ok is True
    assert integrity.lifecycle_reconciliation.ok is True
    assert integrity.lifecycle_reconciliation.overdue_outside_db_with_tombstone == 0
    assert integrity.lifecycle_reconciliation.reason == ""
    assert logs == []
    assert diagnostics == []


def test_overdue_rows_without_valid_tombstone_still_log_mismatch(
    tmp_path: Path, request: Any
) -> None:
    data_dir = tmp_path / "data"
    live_rows = [make_store_row("availability_live", index=1)]
    overdue_rows = [make_store_row("availability_overdue", index=2)]
    runtime = _seed_runtime(data_dir, request, live_rows)
    _overdue_state(
        data_dir,
        live_rows=live_rows,
        overdue_rows=overdue_rows,
        include_tombstones=False,
    )
    feed_path = data_dir / "jobs-unified.json"
    logs: list[dict[str, Any]] = []
    diagnostics: list[dict[str, Any]] = []
    ctx = _ctx(data_dir, logs, diagnostics)

    integrity = _assert_jobs_feed_publish_integrity(ctx, runtime, feed_path=feed_path)

    assert integrity.ok is False
    reconciliation = integrity.lifecycle_reconciliation
    assert reconciliation.active_missing_from_db == 1
    assert reconciliation.overdue_outside_db_with_tombstone == 0
    assert any(item["event"] == FEED_PUBLISH_MISMATCH_EVENT for item in logs)
    assert any(item["code"] == "jobs_feed_publish_mismatch" for item in diagnostics)


def test_startup_repair_keeps_restorable_overdue_rows_and_backfills_tombstone(
    tmp_path: Path,
) -> None:
    data_dir = tmp_path / "data"
    live_row = make_store_row("availability_live", index=1)
    overdue_rows = [
        make_store_row("availability_overdue_tombstoned", index=2),
        make_store_row("availability_overdue_missing_tombstone", index=3),
    ]
    store = BaluffoStore(data_dir)
    try:
        store.set_authority_mode("jobsFeed", "sqlite", reason="test-seed")
        JobRuntimeStore(store).replace_feed(run_id="seed", rows=[live_row])
    finally:
        store.close()
    lifecycle_rows = {
        f"availability:{live_row['availabilityId']}": lifecycle_entry_for_row(live_row),
    }
    for row in overdue_rows:
        lifecycle_rows[f"availability:{row['availabilityId']}"] = lifecycle_entry_for_row(
            row,
            status="active",
            availability_status="verification_overdue",
            verified_at="2026-12-17T00:28:51.376592+00:00",
            evidence_kind="check_failed",
            extra={"consecutiveAvailabilityFailures": 7},
        )
    _write_lifecycle_and_tombstones(
        data_dir,
        lifecycle_rows,
        {
            "availability_overdue_tombstoned": tombstone_entry(
                overdue_rows[0], reason="check_failed"
            )
        },
    )

    result = repair_lifecycle_tombstones_on_startup(data_dir, now_iso="2026-12-25T12:00:00+00:00")

    assert result["applied"] is True
    assert result["reason"] == "repaired"
    assert result["closedCount"] == 0
    assert result["tombstonesWritten"] == 1
    assert result["countsBefore"] == {
        "likelyRemovedWithoutTombstone": 0,
        "activeMissingFromDb": 1,
        "archivedWithTombstone": 0,
        "overdueOutsideDbWithTombstone": 1,
    }
    assert result["countsAfter"] == {
        "likelyRemovedWithoutTombstone": 0,
        "activeMissingFromDb": 0,
        "archivedWithTombstone": 0,
        "overdueOutsideDbWithTombstone": 2,
    }
    repaired_lifecycle = read_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json")
    for row in overdue_rows:
        entry = repaired_lifecycle[f"availability:{row['availabilityId']}"]
        assert entry["status"] == "active"
        assert entry["availabilityStatus"] == "verification_overdue"
    tombstone_ids = read_availability_tombstone_ids(data_dir / "jobs-availability-tombstones.json")
    assert tombstone_ids == {row["availabilityId"] for row in overdue_rows}

    second = repair_lifecycle_tombstones_on_startup(data_dir, now_iso="2026-12-25T12:05:00+00:00")
    assert second["applied"] is False
    assert second["reason"] == "already_reconciled"
    assert second["countsAfter"]["overdueOutsideDbWithTombstone"] == 2
    assert (
        read_availability_tombstones(data_dir / "jobs-availability-tombstones.json")[
            "availability_overdue_tombstoned"
        ]["canonicalRow"]["availabilityId"]
        == "availability_overdue_tombstoned"
    )
