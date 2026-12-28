"""Sweep flow tests on live-shaped stores (not one-to-one hand-built rows).

Covers the store shapes that let the live ``apply_failed`` bug escape:
available lifecycle rows without a feed row, tombstones with missing/empty/
mismatched ``canonicalRow``, stale overdue rows with restorable tombstones,
closure-heavy batches, rollback on a failed batch, and resume from saved
progress.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest

import src.bridge.task_launch_jobs_feed as jobs_feed_module
from src.bridge import job_availability_service as availability_service_module
from src.bridge.job_availability_service import JobAvailabilityService
from src.bridge.task_launch_jobs_feed import run_non_game_feed_cleanup
from src.jobs.data_quality_check import DATA_QUALITY_LATEST_FILENAME
from src.jobs.state_lifecycle_normalization import read_job_lifecycle_state
from src.shared.json_io import read_json
from src.storage import BaluffoStore, JobRuntimeStore
from tests.helpers.lifecycle_owner_checks import assert_no_tombstone_points_at_archived_row
from tests.helpers.pipeline_store_shapes import (
    CHECKPOINT_NAME,
    HISTORY_NAME,
    PLAN_NAME,
    TOMBSTONE_NAME,
    StoreShape,
    StoreShapeBuilder,
    closed_evidence,
    lifecycle_entry_for_row,
    live_evidence,
    make_jobs_feed_context,
    make_store_row,
    snapshot_changes,
    store_agreement,
    store_snapshot,
    sweep_progress_check,
    wait_for_sweep,
    write_sweep_progress_shape,
)
from tests.helpers.task_lifecycle import admin_task_lifecycle


def _links_by_availability_id(data_dir: Path) -> dict[str, str]:
    lifecycle = read_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json")
    links: dict[str, str] = {}
    for entry in lifecycle.values():
        if not isinstance(entry, dict):
            continue
        availability_id = str(entry.get("availabilityId") or "")
        link = str(entry.get("jobLink") or "")
        if availability_id and link:
            links[availability_id] = link
    return links


def _policy_validator(policy: Mapping[str, str], checked_urls: list[str] | None = None) -> Any:
    class Validator:
        def check(self, url: str) -> dict[str, Any]:
            if checked_urls is not None:
                checked_urls.append(url)
            if str(policy.get(url, "closed")) == "live":
                return live_evidence(url)
            return closed_evidence(url)

    return Validator()


def _capture_diagnostics(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    diagnostics: list[dict[str, Any]] = []
    monkeypatch.setattr(
        jobs_feed_module.storage_health_mod,
        "record_storage_diagnostic",
        lambda _data_dir, **fields: diagnostics.append(fields),
    )
    return diagnostics


def _skipped_diagnostics(diagnostics: list[dict[str, Any]]) -> dict[str, str]:
    skipped: dict[str, str] = {}
    for item in diagnostics:
        if item.get("code") != "jobs_feed_availability_restore_skipped":
            continue
        raw_details = item.get("details")
        details = raw_details if isinstance(raw_details, dict) else {}
        availability_id = str(details.get("availabilityId") or "")
        if availability_id:
            skipped[availability_id] = str(details.get("rule") or "")
    return skipped


def _raw_tombstone_rows(data_dir: Path) -> dict[str, Any]:
    payload = read_json(data_dir / TOMBSTONE_NAME, {})
    rows = payload.get("rows") if isinstance(payload, dict) else None
    return rows if isinstance(rows, dict) else {}


def _current_feed_generation(data_dir: Path) -> str:
    with BaluffoStore(data_dir) as storage:
        return str(JobRuntimeStore(storage).current_generation() or "")


def test_cleanup_and_sweep_publishes_refresh_data_quality(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    builder = StoreShapeBuilder(data_dir, sqlite=True)
    feed_ids = builder.add_feed_jobs(3)
    non_game_id = "availability_non_game_0001"
    non_game_row = make_store_row(
        non_game_id,
        index=10,
        title="Shift Manager",
        company="Dominos",
        source="google_sheets",
    )
    non_game_row["sector"] = "Tech"
    builder.feed_rows.append(non_game_row)
    builder.lifecycle[f"job-{non_game_id}"] = lifecycle_entry_for_row(non_game_row)
    shape = builder.build()
    seed_generation = _current_feed_generation(data_dir)

    # Hold the sweep until the cleanup publish has refreshed data quality.
    empty_plan = dict(shape.plan)
    empty_plan["rows"] = []
    (data_dir / PLAN_NAME).write_text(json.dumps(empty_plan), encoding="utf-8")

    links = _links_by_availability_id(data_dir)
    closed_id = feed_ids[0]
    policy = {link: "live" for link in links.values()}
    policy[links[closed_id]] = "closed"
    lifecycle = admin_task_lifecycle(data_dir / "admin-task-lifecycle.json")
    logs: list[tuple[str, str, dict[str, Any]]] = []
    service = JobAvailabilityService(
        data_dir=data_dir,
        local_store_factory=lambda: None,
        validator=_policy_validator(policy),
        enforce_direct=True,
        apply_batch_size=2,
        task_lifecycle=lifecycle,
        bridge_log=lambda level, event, **fields: logs.append((level, event, fields)),
    )

    published = service.post_pipeline_publication({"runId": "pipeline_fix1"})
    cleanup = published["nonGameCleanup"]
    assert cleanup["ok"] is True
    assert cleanup["removed"] == 1
    cleanup_feed_rows = read_json(data_dir / "jobs-unified.json", [])
    assert len(cleanup_feed_rows) == len(feed_ids)
    cleanup_latest = read_json(data_dir / DATA_QUALITY_LATEST_FILENAME, {})
    cleanup_integrity = cleanup_latest["feedPublishIntegrity"]
    cleanup_generation = _current_feed_generation(data_dir)
    assert cleanup_generation
    assert cleanup_generation != seed_generation
    assert cleanup_latest["totalRows"] == len(cleanup_feed_rows) == 3
    assert cleanup_integrity["generation"] == cleanup_generation
    assert cleanup_integrity["ok"] is True
    assert cleanup_integrity["feedRowCount"] == 3
    assert cleanup_integrity["dbRowCount"] == 3
    assert cleanup_integrity["feedStateRowCount"] == 3
    assert cleanup_latest["runId"] == cleanup["applied"]["runId"]
    assert cleanup_latest["sourceTaskType"] == "non_game_cleanup"

    sweep_plan = dict(shape.plan)
    feed_id_set = set(feed_ids)
    sweep_plan["rows"] = [
        row
        for row in shape.plan.get("rows") or []
        if str(row.get("availabilityId") or "") in feed_id_set
    ]
    (data_dir / PLAN_NAME).write_text(
        json.dumps(sweep_plan, ensure_ascii=False, separators=(",", ":")), encoding="utf-8"
    )
    started = service.start_sweep_from_plan(max_concurrent=2)
    assert started["planned"] == len(feed_ids)
    assert wait_for_sweep(service, timeout_s=60.0)

    sweep_feed_rows = read_json(data_dir / "jobs-unified.json", [])
    assert len(sweep_feed_rows) == len(feed_ids) - 1 == 2
    sweep_latest = read_json(data_dir / DATA_QUALITY_LATEST_FILENAME, {})
    sweep_integrity = sweep_latest["feedPublishIntegrity"]
    sweep_generation = _current_feed_generation(data_dir)
    assert sweep_generation == cleanup_generation
    assert sweep_latest["totalRows"] == len(sweep_feed_rows) == 2
    assert sweep_integrity["generation"] == sweep_generation
    assert sweep_integrity["ok"] is True
    assert sweep_integrity["feedRowCount"] == 2
    assert sweep_integrity["dbRowCount"] == 2
    assert sweep_integrity["feedStateRowCount"] == 2
    assert sweep_latest["runId"] != cleanup_latest["runId"]
    assert str(sweep_latest["runId"]).startswith("sweep_")
    assert sweep_latest["sourceTaskType"] == "availability_sweep"

    activity_rows = {
        str(row.get("runId") or ""): row
        for row in lifecycle.rows()
        if str(row.get("taskType") or "") == "data_quality"
    }
    cleanup_activity = activity_rows[f"data_quality_{cleanup_latest['runId']}"]
    assert cleanup_activity["summary"]["sourceTaskType"] == "non_game_cleanup"
    assert cleanup_activity["summary"]["totalRows"] == 3
    sweep_activity = activity_rows[f"data_quality_{sweep_latest['runId']}"]
    assert sweep_activity["summary"]["sourceTaskType"] == "availability_sweep"
    assert sweep_activity["summary"]["totalRows"] == 2

    completed = [
        fields
        for _level, event, fields in logs
        if event == "jobs_feed_publish_data_quality_completed"
    ]
    assert any(
        fields.get("sourceTaskType") == "non_game_cleanup" and fields.get("totalRows") == 3
        for fields in completed
    )
    assert any(
        fields.get("sourceTaskType") == "availability_sweep" and fields.get("totalRows") == 2
        for fields in completed
    )


@pytest.mark.parametrize("sqlite", [False, True], ids=["json", "sqlite"])
def test_sweep_logs_deleted_feed_rows_and_batch_deleted_rows(tmp_path: Path, sqlite: bool) -> None:
    data_dir = tmp_path / "data"
    builder = StoreShapeBuilder(data_dir, sqlite=sqlite)
    feed_ids = builder.add_feed_jobs(4)
    builder.build()

    links = _links_by_availability_id(data_dir)
    sorted_feed = sorted(feed_ids)
    closed_ids = set(sorted_feed[:2])
    live_ids = set(sorted_feed[2:])
    policy = {links[aid]: ("closed" if aid in closed_ids else "live") for aid in feed_ids}
    logs: list[tuple[str, str, dict[str, Any]]] = []
    service = JobAvailabilityService(
        data_dir=data_dir,
        local_store_factory=lambda: None,
        validator=_policy_validator(policy),
        enforce_direct=True,
        apply_batch_size=2,
        bridge_log=lambda level, event, **fields: logs.append((level, event, fields)),
    )
    result = service.start_sweep_from_plan(max_concurrent=2)
    assert result["planned"] == len(feed_ids)
    assert wait_for_sweep(service, timeout_s=60.0)

    deleted_events = [
        (level, fields)
        for level, event, fields in logs
        if event == "availability_sweep_feed_rows_deleted"
    ]
    assert deleted_events
    assert all(level == "info" for level, _fields in deleted_events)
    assert sum(int(fields["deletedCount"]) for _level, fields in deleted_events) == len(closed_ids)
    emitted_ids = {
        str(availability_id)
        for _level, fields in deleted_events
        for availability_id in fields["deletedIds"]
    }
    assert emitted_ids == closed_ids
    for _level, fields in deleted_events:
        deleted_count = int(fields["deletedCount"])
        assert deleted_count == len(fields["deletedIds"])
        assert fields["statusCounts"] == {"unavailable": deleted_count}

    committed = [
        fields for _level, event, fields in logs if event == "availability_sweep_batch_committed"
    ]
    assert committed
    assert all("deletedRows" in fields for fields in committed)
    assert sum(int(fields["deletedRows"]) for fields in committed) == len(closed_ids)
    assert sum(int(fields["rows"]) for fields in committed) == len(feed_ids)
    feed_rows = read_json(data_dir / "jobs-unified.json", [])
    assert {str(row["availabilityId"]) for row in feed_rows} == live_ids


@pytest.mark.parametrize("sqlite", [False, True], ids=["json", "sqlite"])
def test_live_shape_sweep_finishes_clean_and_agrees(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, sqlite: bool
) -> None:
    data_dir = tmp_path / "data"
    builder = StoreShapeBuilder(data_dir, sqlite=sqlite)
    feed_ids = builder.add_feed_jobs(6)
    merged_away_ids = builder.add_merged_away(2)
    bad_tombstone_ids = builder.add_bad_tombstone_orphans(3)
    overdue_ids = builder.add_overdue_restorable(1)
    closed_ids = builder.add_closed_jobs(1)
    archived_ids = builder.add_archived_jobs(1)
    shape: StoreShape = builder.build()

    pre = store_agreement(
        data_dir,
        allow_orphan_ids=shape.orphan_ids,
        allow_bad_tombstone_ids=bad_tombstone_ids,
        expected_sqlite=sqlite,
        check_plan=True,
    )
    assert pre["ok"], pre["checks"]
    assert pre["counts"]["feed"] == len(feed_ids)
    assert len(shape.plan_ids) == len(feed_ids) + len(shape.orphan_ids)

    links = _links_by_availability_id(data_dir)
    closed_feed_ids = set(sorted(feed_ids)[:3])
    live_feed_ids = set(sorted(feed_ids)[3:])
    closed_merged_away = merged_away_ids[0]
    live_merged_away = merged_away_ids[1]
    skipped_expected = {live_merged_away, *bad_tombstone_ids}
    policy: dict[str, str] = {}
    for availability_id in closed_feed_ids:
        policy[links[availability_id]] = "closed"
    for availability_id in live_feed_ids | set(overdue_ids) | skipped_expected:
        policy[links[availability_id]] = "live"
    policy[links[closed_merged_away]] = "closed"

    diagnostics = _capture_diagnostics(monkeypatch)
    service = JobAvailabilityService(
        data_dir=data_dir,
        local_store_factory=lambda: None,
        validator=_policy_validator(policy),
        enforce_direct=True,
        apply_batch_size=4,
    )
    result = service.start_sweep_from_plan(max_concurrent=2)
    assert result["planned"] == len(shape.plan_ids)
    assert result["started"] == len(shape.plan_ids)
    assert wait_for_sweep(service, timeout_s=60.0)

    progress_check = sweep_progress_check(data_dir)
    assert progress_check["ok"], progress_check["checks"]
    progress = progress_check["progress"]
    assert progress["state"] == "completed"
    assert progress["leftReason"] == ""
    assert progress["plannedCount"] == len(shape.plan_ids)
    assert progress["checkedCount"] == len(shape.plan_ids)
    assert progress["closedCount"] == len(closed_feed_ids) + 1
    assert progress["leftCount"] == 0

    skipped = _skipped_diagnostics(diagnostics)
    assert set(skipped) == skipped_expected
    assert all(rule for rule in skipped.values())
    assert not any(
        item.get("code") == "jobs_feed_availability_reconcile_failed" for item in diagnostics
    )

    agreement = store_agreement(
        data_dir,
        allow_orphan_ids=sorted(skipped_expected),
        expected_sqlite=sqlite,
    )
    assert agreement["ok"], agreement["checks"]
    assert_no_tombstone_points_at_archived_row(data_dir)
    assert agreement["counts"]["feed"] == len(live_feed_ids) + len(overdue_ids)
    assert agreement["counts"]["availableOutsideFeed"] == len(skipped_expected)
    if sqlite:
        assert agreement["counts"]["sqlite"] == agreement["counts"]["feed"]
        assert agreement["authorityModes"]["jobsFeed"] == "sqlite"

    lifecycle = read_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json")
    by_id = {
        str(entry.get("availabilityId") or ""): entry
        for entry in lifecycle.values()
        if isinstance(entry, dict)
    }
    feed_rows = read_json(data_dir / "jobs-unified.json", [])
    feed_by_id = {str(row.get("availabilityId") or ""): row for row in feed_rows}
    assert set(feed_by_id) == live_feed_ids | set(overdue_ids)
    for availability_id in overdue_ids:
        restored = feed_by_id[availability_id]
        assert restored["workType"] == "Remote"
        assert restored["jobLink"] == links[availability_id]
        assert restored["availabilityStatus"] == "available"
        assert by_id[availability_id]["availabilityStatus"] == "available"
        assert by_id[availability_id]["availabilityEvidence"]["kind"] == "direct_live"
    for availability_id in closed_feed_ids:
        assert by_id[availability_id]["availabilityStatus"] == "unavailable"
        assert by_id[availability_id]["availabilityClosureOrigin"] == "direct"
    assert by_id[closed_merged_away]["availabilityStatus"] == "unavailable"
    for availability_id in skipped_expected:
        assert availability_id not in feed_by_id
        assert by_id[availability_id]["availabilityStatus"] == "available"
        assert by_id[availability_id]["availabilityCheckedAt"] == "2026-12-20T09:00:00+00:00"
    for availability_id in [*closed_ids, *archived_ids]:
        assert by_id[availability_id]["availabilityStatus"] == "unavailable"

    raw_tombstones = _raw_tombstone_rows(data_dir)
    assert set(raw_tombstones) == {
        *closed_feed_ids,
        *closed_ids,
        closed_merged_away,
    }
    assert not (set(raw_tombstones) & set(archived_ids))
    assert all(
        isinstance(entry.get("canonicalRow"), dict) and entry["canonicalRow"]
        for entry in raw_tombstones.values()
    )
    assert all(
        entry["canonicalRow"].get("availabilityId") == availability_id
        for availability_id, entry in raw_tombstones.items()
    )

    checkpoints = read_json(data_dir / CHECKPOINT_NAME, {})
    checkpoint_ids = {
        str(row.get("availabilityId") or "")
        for row in checkpoints.get("rows") or []
        if isinstance(row, dict)
    }
    assert set(shape.plan_ids) <= checkpoint_ids
    history = read_json(data_dir / HISTORY_NAME, {})
    history_ids = {
        str(row.get("availabilityId") or "")
        for row in history.get("rows") or []
        if isinstance(row, dict)
    }
    assert closed_feed_ids <= history_ids


@pytest.mark.parametrize("sqlite", [False, True], ids=["json", "sqlite"])
def test_closure_heavy_sweep_commits_in_batches_and_skips_bad_restores(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, sqlite: bool
) -> None:
    data_dir = tmp_path / "data"
    builder = StoreShapeBuilder(data_dir, sqlite=sqlite)
    feed_ids = builder.add_feed_jobs(36)
    merged_away_ids = builder.add_merged_away(2)
    bad_tombstone_ids = builder.add_bad_tombstone_orphans(2)
    overdue_ids = builder.add_overdue_restorable(1)
    shape = builder.build()

    links = _links_by_availability_id(data_dir)
    sorted_feed = sorted(feed_ids)
    closed_feed_ids = set(sorted_feed[:30])
    live_feed_ids = set(sorted_feed[30:])
    skipped_expected = set(bad_tombstone_ids)
    policy: dict[str, str] = {}
    for availability_id in closed_feed_ids | set(merged_away_ids):
        policy[links[availability_id]] = "closed"
    for availability_id in live_feed_ids | skipped_expected | set(overdue_ids):
        policy[links[availability_id]] = "live"

    diagnostics = _capture_diagnostics(monkeypatch)
    logs: list[tuple[str, str, dict[str, Any]]] = []
    service = JobAvailabilityService(
        data_dir=data_dir,
        local_store_factory=lambda: None,
        validator=_policy_validator(policy),
        enforce_direct=True,
        apply_batch_size=8,
        bridge_log=lambda level, event, **fields: logs.append((level, event, fields)),
    )
    result = service.start_sweep_from_plan(max_concurrent=2)
    assert result["planned"] == len(shape.plan_ids)
    assert wait_for_sweep(service, timeout_s=60.0)

    progress_check = sweep_progress_check(data_dir)
    assert progress_check["ok"], progress_check["checks"]
    progress = progress_check["progress"]
    assert progress["state"] == "completed"
    assert progress["plannedCount"] == len(shape.plan_ids)
    assert progress["checkedCount"] == len(shape.plan_ids)
    assert progress["closedCount"] == len(closed_feed_ids) + len(merged_away_ids)
    assert progress["leftCount"] == 0

    committed_batches = [
        fields for _level, event, fields in logs if event == "availability_sweep_batch_committed"
    ]
    assert len(committed_batches) >= 2
    assert all(int(fields.get("rows") or 0) > 0 for fields in committed_batches)

    skipped = _skipped_diagnostics(diagnostics)
    assert set(skipped) == skipped_expected
    assert not any(
        item.get("code") == "jobs_feed_availability_reconcile_failed" for item in diagnostics
    )

    agreement = store_agreement(
        data_dir,
        allow_orphan_ids=sorted(skipped_expected),
        expected_sqlite=sqlite,
    )
    assert agreement["ok"], agreement["checks"]
    assert agreement["counts"]["feed"] == len(live_feed_ids) + len(overdue_ids)
    if sqlite:
        assert agreement["counts"]["sqlite"] == agreement["counts"]["feed"]
    raw_tombstones = _raw_tombstone_rows(data_dir)
    assert set(raw_tombstones) == closed_feed_ids | set(merged_away_ids)


@pytest.mark.parametrize(
    ("state", "left_reason"),
    [("stopped", "apply_failed"), ("in_progress", "")],
    ids=["stopped", "in_progress"],
)
def test_sweep_resumes_saved_progress_and_checks_only_pending_rows(
    tmp_path: Path, state: str, left_reason: str
) -> None:
    data_dir = tmp_path / "data"
    builder = StoreShapeBuilder(data_dir, sqlite=True)
    feed_ids = builder.add_feed_jobs(5)
    shape = builder.build()
    completed_ids = shape.plan_ids[:2]
    pending_ids = shape.plan_ids[2:]
    write_sweep_progress_shape(
        data_dir,
        plan=shape.plan,
        completed_ids=completed_ids,
        pending_ids=pending_ids,
        state=state,
        left_reason=left_reason,
        run_id="sweep_previous",
    )
    assert len(completed_ids) == 2
    assert len(pending_ids) == 3
    assert set(pending_ids) == set(feed_ids) - set(completed_ids)

    links = _links_by_availability_id(data_dir)
    pending_urls = sorted(links[availability_id] for availability_id in pending_ids)
    checked_urls: list[str] = []
    service = JobAvailabilityService(
        data_dir=data_dir,
        local_store_factory=lambda: None,
        validator=_policy_validator(
            {link: "live" for link in links.values()},
            checked_urls=checked_urls,
        ),
        enforce_direct=True,
        apply_batch_size=2,
    )
    result = service.resume_sweep_if_pending()
    assert result["resumed"] is True
    assert result["planned"] == len(shape.plan_ids)
    assert result["started"] == len(pending_ids)
    assert result["checked"] == len(completed_ids)
    assert wait_for_sweep(service, timeout_s=60.0)

    assert sorted(checked_urls) == pending_urls
    progress_check = sweep_progress_check(data_dir)
    assert progress_check["ok"], progress_check["checks"]
    progress = progress_check["progress"]
    assert progress["state"] == "completed"
    assert progress["plannedCount"] == len(shape.plan_ids)
    assert progress["checkedCount"] == len(shape.plan_ids)
    assert progress["leftCount"] == 0
    assert progress["planCreatedAt"] == shape.plan["createdAt"]

    agreement = store_agreement(data_dir, expected_sqlite=True)
    assert agreement["ok"], agreement["checks"]
    assert agreement["counts"]["feed"] == len(feed_ids)
    checkpoints = read_json(data_dir / CHECKPOINT_NAME, {})
    checkpoint_ids = {
        str(row.get("availabilityId") or "")
        for row in checkpoints.get("rows") or []
        if isinstance(row, dict)
    }
    assert checkpoint_ids == set(pending_ids)


@pytest.mark.parametrize("sqlite", [False, True], ids=["json", "sqlite"])
def test_failed_batch_rolls_back_store_and_resume_completes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, sqlite: bool
) -> None:
    data_dir = tmp_path / "data"
    builder = StoreShapeBuilder(data_dir, sqlite=sqlite)
    feed_ids = builder.add_feed_jobs(4)
    builder.add_merged_away(1)
    overdue_ids = builder.add_overdue_restorable(1)
    shape = builder.build()
    links = _links_by_availability_id(data_dir)
    policy = {link: "closed" for link in links.values()}
    for availability_id in overdue_ids:
        policy[links[availability_id]] = "live"

    before = store_snapshot(data_dir)
    real_write = availability_service_module.write_job_lifecycle_state
    calls = {"count": 0}

    def fail_once(path: Path, rows: dict[str, Any]) -> None:
        calls["count"] += 1
        if calls["count"] == 1:
            raise OSError("lifecycle locked")
        real_write(path, rows)

    monkeypatch.setattr(availability_service_module, "write_job_lifecycle_state", fail_once)
    service = JobAvailabilityService(
        data_dir=data_dir,
        local_store_factory=lambda: None,
        validator=_policy_validator(policy),
        enforce_direct=True,
        apply_batch_size=2,
    )
    result = service.start_sweep_from_plan(max_concurrent=2)
    assert result["planned"] == len(shape.plan_ids)
    assert wait_for_sweep(service, timeout_s=60.0)
    assert calls["count"] == 1

    stopped = sweep_progress_check(data_dir, expect_completed=False)
    assert stopped["ok"], stopped["checks"]
    assert stopped["progress"]["state"] == "stopped"
    assert stopped["progress"]["leftReason"] == "apply_failed"
    assert stopped["progress"]["checkedCount"] == 0
    assert snapshot_changes(before, store_snapshot(data_dir)) == []
    checkpoints = read_json(data_dir / CHECKPOINT_NAME, {})
    checkpoint_ids = {
        str(row.get("availabilityId") or "")
        for row in checkpoints.get("rows") or []
        if isinstance(row, dict)
    }
    assert checkpoint_ids
    assert checkpoint_ids <= set(shape.plan_ids)

    resumed = service.resume_sweep_if_pending()
    assert resumed["resumed"] is True
    assert resumed["planned"] == len(shape.plan_ids)
    assert wait_for_sweep(service, timeout_s=60.0)
    finished = sweep_progress_check(data_dir)
    assert finished["ok"], finished["checks"]
    progress = finished["progress"]
    assert progress["state"] == "completed"
    assert progress["plannedCount"] == len(shape.plan_ids)
    assert progress["checkedCount"] == len(shape.plan_ids)
    assert progress["closedCount"] == 4 + 1
    assert progress["leftCount"] == 0

    agreement = store_agreement(data_dir, expected_sqlite=sqlite)
    assert agreement["ok"], agreement["checks"]
    assert agreement["counts"]["feed"] == len(overdue_ids)
    assert set(_raw_tombstone_rows(data_dir)) == set(feed_ids) | set(shape.merged_away_ids)


@pytest.mark.parametrize("sqlite", [False, True], ids=["json", "sqlite"])
def test_non_game_cleanup_closes_removed_lifecycle_rows_and_writes_tombstones(
    tmp_path: Path, sqlite: bool
) -> None:
    data_dir = tmp_path / "data"
    builder = StoreShapeBuilder(data_dir, sqlite=sqlite)
    removed_id = "availability_non_game_0001"
    row = make_store_row(
        removed_id,
        index=1,
        title="Shift Manager",
        company="Dominos",
        source="google_sheets",
    )
    row["sector"] = "Tech"
    builder.feed_rows.append(row)
    builder.lifecycle[f"job-{removed_id}"] = lifecycle_entry_for_row(row)
    builder.build()

    result = run_non_game_feed_cleanup(
        make_jobs_feed_context(data_dir), dry_run=False, trigger="test"
    )

    assert result["ok"] is True
    assert result["safe"] == 1
    assert result["removed"] == 1
    assert result["leftovers"] == 0
    agreement = store_agreement(data_dir, expected_sqlite=sqlite)
    assert agreement["ok"], agreement["checks"]
    assert agreement["counts"]["feed"] == 0
    assert agreement["counts"]["availableOutsideFeed"] == 0
    by_id = {
        str(entry.get("availabilityId") or ""): entry
        for entry in read_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json").values()
        if isinstance(entry, dict)
    }
    assert by_id[removed_id]["availabilityStatus"] == "unavailable"
    assert by_id[removed_id]["availabilityClosureOrigin"] == "direct"
    tombstones = _raw_tombstone_rows(data_dir)
    assert set(tombstones) == {removed_id}
    assert tombstones[removed_id]["canonicalRow"]["availabilityId"] == removed_id


@pytest.mark.parametrize("mismatch", ["planCreatedAt", "ids"], ids=["plan-time", "plan-ids"])
def test_stale_saved_progress_is_ignored_and_full_plan_runs(tmp_path: Path, mismatch: str) -> None:
    data_dir = tmp_path / "data"
    builder = StoreShapeBuilder(data_dir, sqlite=True)
    feed_ids = builder.add_feed_jobs(4)
    shape = builder.build()
    write_sweep_progress_shape(
        data_dir,
        plan=shape.plan,
        completed_ids=["availability_stale_0001"],
        pending_ids=["availability_stale_0002"],
        state="stopped",
        left_reason="apply_failed",
        run_id="sweep_stale",
        plan_created_at=("2026-12-21T17:13:42+00:00" if mismatch == "planCreatedAt" else ""),
    )

    links = _links_by_availability_id(data_dir)
    checked_urls: list[str] = []
    service = JobAvailabilityService(
        data_dir=data_dir,
        local_store_factory=lambda: None,
        validator=_policy_validator(
            {link: "live" for link in links.values()}, checked_urls=checked_urls
        ),
        enforce_direct=True,
        apply_batch_size=2,
    )
    result = service.start_sweep_from_plan(max_concurrent=2)
    assert result["planned"] == len(shape.plan_ids)
    assert result["started"] == len(shape.plan_ids)
    assert result["checked"] == 0
    assert not result.get("resumed")
    assert wait_for_sweep(service, timeout_s=60.0)

    assert sorted(checked_urls) == sorted(
        links[availability_id] for availability_id in shape.plan_ids
    )
    progress_check = sweep_progress_check(data_dir)
    assert progress_check["ok"], progress_check["checks"]
    progress = progress_check["progress"]
    assert progress["state"] == "completed"
    assert progress["plannedCount"] == len(shape.plan_ids)
    assert progress["checkedCount"] == len(shape.plan_ids)
    assert progress["planCreatedAt"] == shape.plan["createdAt"]
    agreement = store_agreement(data_dir, expected_sqlite=True)
    assert agreement["ok"], agreement["checks"]
    assert agreement["counts"]["feed"] == len(feed_ids)
