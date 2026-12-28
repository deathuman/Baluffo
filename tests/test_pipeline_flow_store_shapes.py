"""End-to-end pipeline flow tests on live-shaped stores.

Each flow runs the real pipeline finalization, the real SQLite jobs-feed
mirror, and the real availability sweep against a store built by
:mod:`tests.helpers.pipeline_store_shapes` (feed rows, dedupe-merged lifecycle
orphans, malformed tombstones, overdue rows, closed/archived rows).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

import src.bridge.job_availability_service as availability_service_module
import src.bridge.task_launch_jobs_feed as jobs_feed_module
from src.bridge.job_availability_service import JobAvailabilityService
from src.jobs.state_lifecycle_normalization import read_job_lifecycle_state
from src.shared.json_io import read_json
from tests.helpers.lifecycle_owner_checks import assert_no_tombstone_points_at_archived_row
from tests.helpers.pipeline_store_shapes import (
    CHECKPOINT_NAME,
    HISTORY_NAME,
    TOMBSTONE_NAME,
    StoreShapeBuilder,
    closed_evidence,
    dedupe_pair_loader,
    lifecycle_entry_for_row,
    live_evidence,
    make_store_row,
    publish_feed_to_sqlite,
    read_pipeline_report,
    run_real_pipeline,
    snapshot_changes,
    store_agreement,
    store_snapshot,
    sweep_progress_check,
    wait_for_sweep,
)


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


def _policy_validator(policy: dict[str, str]) -> Any:
    class Validator:
        def check(self, url: str) -> dict[str, Any]:
            if policy.get(url, "closed") == "live":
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


def _lifecycle_by_id(data_dir: Path) -> dict[str, dict[str, Any]]:
    lifecycle = read_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json")
    return {
        str(entry.get("availabilityId") or ""): entry
        for entry in lifecycle.values()
        if isinstance(entry, dict) and entry.get("availabilityId")
    }


def test_fetch_that_dedupes_duplicates_leaves_no_orphan_and_sweep_stays_clean(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_dir = tmp_path / "data"
    builder = StoreShapeBuilder(data_dir, sqlite=True)
    seed_feed_ids = builder.add_feed_jobs(3)
    closed_ids = builder.add_closed_jobs(1)
    shape = builder.build()
    assert store_agreement(data_dir, expected_sqlite=True, check_plan=True)["ok"]

    run_real_pipeline(
        data_dir,
        loaders=[("shape_source", dedupe_pair_loader(2, solo_count=1))],
    )
    report = read_pipeline_report(data_dir)
    assert report.get("runId")
    assert report.get("finishedAt")
    assert report.get("summary", {}).get("outputCount") == 6

    feed_rows = read_json(data_dir / "jobs-unified.json", [])
    feed_ids = {str(row.get("availabilityId") or "") for row in feed_rows}
    assert len(feed_rows) == 6
    assert len(feed_ids) == 6
    lifecycle = read_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json")
    assert len(lifecycle) == 9
    by_id = _lifecycle_by_id(data_dir)
    available_ids = {
        availability_id
        for availability_id, entry in by_id.items()
        if entry.get("availabilityStatus") == "available"
    }
    assert available_ids == feed_ids
    closed_merged_away = [
        availability_id
        for availability_id, entry in by_id.items()
        if availability_id not in feed_ids
        and availability_id not in closed_ids
        and entry.get("availabilityStatus") == "unavailable"
    ]
    assert len(closed_merged_away) == 2
    for availability_id in closed_merged_away:
        assert by_id[availability_id]["availabilityEvidence"]["kind"] == "source_absent"
    titles = sorted(str(row.get("title") or "") for row in feed_rows)
    assert sum("Pair" in title for title in titles) == 2
    assert sum("Solo" in title for title in titles) == 1
    assert set(seed_feed_ids) <= feed_ids

    plan = read_json(data_dir / "jobs-availability-sweep-plan.json", {})
    plan_ids = {str(row.get("availabilityId") or "") for row in plan.get("rows") or []}
    assert plan_ids == feed_ids

    pre_mirror = store_agreement(data_dir, expected_sqlite=True, check_plan=True)
    assert pre_mirror["problems"] == ["sqlite_matches_feed"]
    mirror = publish_feed_to_sqlite(data_dir, report)
    assert mirror.get("ok") is True
    assert mirror.get("status") == "published"
    assert mirror.get("mode") == "sqlite"
    assert mirror.get("rowCount") == 6
    assert mirror.get("generation")
    post_mirror = store_agreement(data_dir, expected_sqlite=True, check_plan=True)
    assert post_mirror["ok"], post_mirror["checks"]
    assert post_mirror["counts"]["sqlite"] == 6
    assert post_mirror["counts"]["tombstones"] == len(closed_ids) + len(closed_merged_away)

    links = _links_by_availability_id(data_dir)
    diagnostics = _capture_diagnostics(monkeypatch)
    service = JobAvailabilityService(
        data_dir=data_dir,
        local_store_factory=lambda: None,
        validator=_policy_validator({link: "live" for link in links.values()}),
        enforce_direct=True,
        apply_batch_size=4,
    )
    result = service.start_sweep_from_plan(max_concurrent=2)
    assert result["planned"] == 6
    assert result["started"] == 6
    assert wait_for_sweep(service, timeout_s=60.0)

    progress_check = sweep_progress_check(data_dir)
    assert progress_check["ok"], progress_check["checks"]
    progress = progress_check["progress"]
    assert progress["state"] == "completed"
    assert progress["leftReason"] == ""
    assert progress["plannedCount"] == 6
    assert progress["checkedCount"] == 6
    assert progress["closedCount"] == 0
    assert progress["leftCount"] == 0
    assert not _skipped_diagnostics(diagnostics)
    assert not any(
        item.get("code") == "jobs_feed_availability_reconcile_failed" for item in diagnostics
    )

    final = store_agreement(data_dir, expected_sqlite=True, check_plan=True)
    assert final["ok"], final["checks"]
    assert final["counts"]["feed"] == 6
    assert final["counts"]["sqlite"] == 6
    assert final["counts"]["availableOutsideFeed"] == 0


@pytest.mark.parametrize("sqlite", [False, True], ids=["json", "sqlite"])
def test_mixed_store_pipeline_and_sweep_agree_after_each_stage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, sqlite: bool
) -> None:
    data_dir = tmp_path / "data"
    builder = StoreShapeBuilder(data_dir, sqlite=sqlite)
    seed_feed_ids = builder.add_feed_jobs(4)
    merged_away_ids = builder.add_merged_away(2)
    bad_tombstone_ids = builder.add_bad_tombstone_orphans(3)
    overdue_ids = builder.add_overdue_restorable(1)
    closed_ids = builder.add_closed_jobs(1)
    archived_ids = builder.add_archived_jobs(1)
    shape = builder.build()
    legacy_orphan_ids = set(shape.orphan_ids) - set(overdue_ids)
    allowed_orphans = set(shape.orphan_ids)

    pre = store_agreement(
        data_dir,
        allow_orphan_ids=allowed_orphans,
        allow_bad_tombstone_ids=bad_tombstone_ids,
        expected_sqlite=sqlite,
        check_plan=True,
    )
    assert pre["ok"], pre["checks"]
    assert set(shape.plan_ids) == (set(seed_feed_ids) | allowed_orphans)

    run_real_pipeline(
        data_dir,
        loaders=[("shape_source", dedupe_pair_loader(1, solo_count=1))],
    )
    report = read_pipeline_report(data_dir)
    assert report.get("finishedAt")
    assert report.get("summary", {}).get("outputCount") == 6

    feed_rows = read_json(data_dir / "jobs-unified.json", [])
    feed_ids = {str(row.get("availabilityId") or "") for row in feed_rows}
    assert len(feed_rows) == 6
    assert set(seed_feed_ids) <= feed_ids
    lifecycle = read_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json")
    assert len(lifecycle) == 15
    by_id = _lifecycle_by_id(data_dir)
    available_ids = {
        availability_id
        for availability_id, entry in by_id.items()
        if entry.get("availabilityStatus") == "available"
    }
    assert available_ids == feed_ids | legacy_orphan_ids
    observed_merged_away = [
        availability_id
        for availability_id, entry in by_id.items()
        if availability_id not in feed_ids
        and availability_id not in allowed_orphans
        and availability_id not in closed_ids
        and availability_id not in archived_ids
        and entry.get("availabilityStatus") == "unavailable"
    ]
    assert len(observed_merged_away) == 1
    assert by_id[observed_merged_away[0]]["availabilityEvidence"]["kind"] == "source_absent"

    plan = read_json(data_dir / "jobs-availability-sweep-plan.json", {})
    plan_ids = [str(row.get("availabilityId") or "") for row in plan.get("rows") or []]
    assert set(plan_ids) == feed_ids | legacy_orphan_ids | set(overdue_ids)
    assert len(plan_ids) == 12

    raw_after_pipeline = _raw_tombstone_rows(data_dir)
    expected_after_pipeline = {
        availability_id
        for availability_id, entry in by_id.items()
        if entry.get("status") == "likely_removed"
    }
    assert expected_after_pipeline == {
        *closed_ids,
        *observed_merged_away,
    }
    assert set(raw_after_pipeline) == expected_after_pipeline | set(overdue_ids)
    assert not (set(raw_after_pipeline) & set(archived_ids))
    assert not (set(raw_after_pipeline) & set(bad_tombstone_ids))
    assert all(
        isinstance(entry.get("canonicalRow"), dict) and entry["canonicalRow"]
        for entry in raw_after_pipeline.values()
    )

    post_pipeline = store_agreement(
        data_dir,
        allow_orphan_ids=allowed_orphans,
        expected_sqlite=sqlite,
        check_plan=True,
    )
    assert post_pipeline["problems"] == (["sqlite_matches_feed"] if sqlite else [])
    if sqlite:
        mirror = publish_feed_to_sqlite(data_dir, report)
        assert mirror.get("ok") is True
        assert mirror.get("status") == "published"
        assert mirror.get("rowCount") == 6
        assert mirror.get("generation")
    post_mirror = store_agreement(
        data_dir,
        allow_orphan_ids=allowed_orphans,
        expected_sqlite=sqlite,
        check_plan=True,
    )
    assert post_mirror["ok"], post_mirror["checks"]
    assert_no_tombstone_points_at_archived_row(data_dir)
    assert post_mirror["counts"]["tombstones"] == len(expected_after_pipeline | set(overdue_ids))

    links = _links_by_availability_id(data_dir)
    closed_feed_ids = set(sorted(feed_ids)[:3])
    live_feed_ids = feed_ids - closed_feed_ids
    closed_merged_away = merged_away_ids[0]
    live_merged_away = merged_away_ids[1]
    skipped_expected = {live_merged_away, *bad_tombstone_ids}
    policy: dict[str, str] = {}
    for availability_id in closed_feed_ids | {closed_merged_away}:
        policy[links[availability_id]] = "closed"
    for availability_id in live_feed_ids | skipped_expected | set(overdue_ids):
        policy[links[availability_id]] = "live"

    diagnostics = _capture_diagnostics(monkeypatch)
    service = JobAvailabilityService(
        data_dir=data_dir,
        local_store_factory=lambda: None,
        validator=_policy_validator(policy),
        enforce_direct=True,
        apply_batch_size=4,
    )
    result = service.start_sweep_from_plan(max_concurrent=2)
    assert result["planned"] == 12
    assert result["started"] == 12
    assert wait_for_sweep(service, timeout_s=60.0)

    progress_check = sweep_progress_check(data_dir)
    assert progress_check["ok"], progress_check["checks"]
    progress = progress_check["progress"]
    assert progress["state"] == "completed"
    assert progress["leftReason"] == ""
    assert progress["plannedCount"] == 12
    assert progress["checkedCount"] == 12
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
    assert agreement["counts"]["feed"] == len(live_feed_ids) + 1
    assert agreement["counts"]["availableOutsideFeed"] == len(skipped_expected)
    if sqlite:
        assert agreement["counts"]["sqlite"] == agreement["counts"]["feed"]
        assert agreement["authorityModes"]["jobsFeed"] == "sqlite"

    feed_after = read_json(data_dir / "jobs-unified.json", [])
    feed_after_by_id = {str(row.get("availabilityId") or ""): row for row in feed_after}
    assert set(feed_after_by_id) == live_feed_ids | set(overdue_ids)
    after_by_id = _lifecycle_by_id(data_dir)
    for availability_id in overdue_ids:
        restored = feed_after_by_id[availability_id]
        assert restored["workType"] == "Remote"
        assert restored["jobLink"] == links[availability_id]
        assert restored["availabilityStatus"] == "available"
        assert after_by_id[availability_id]["availabilityStatus"] == "available"
        assert after_by_id[availability_id]["availabilityEvidence"]["kind"] == "direct_live"
    for availability_id in closed_feed_ids:
        assert after_by_id[availability_id]["availabilityStatus"] == "unavailable"
        assert after_by_id[availability_id]["availabilityClosureOrigin"] == "direct"
    assert after_by_id[closed_merged_away]["availabilityStatus"] == "unavailable"
    for availability_id in skipped_expected:
        assert availability_id not in feed_after_by_id
        assert after_by_id[availability_id]["availabilityStatus"] == "available"
        assert after_by_id[availability_id]["availabilityCheckedAt"] == "2026-12-20T09:00:00+00:00"

    raw_tombstones = _raw_tombstone_rows(data_dir)
    expected_after_sweep = {
        availability_id
        for availability_id, entry in after_by_id.items()
        if entry.get("status") == "likely_removed"
    }
    assert expected_after_sweep == {
        *closed_feed_ids,
        *closed_ids,
        *observed_merged_away,
        closed_merged_away,
    }
    assert set(raw_tombstones) == expected_after_sweep
    assert not (set(raw_tombstones) & set(archived_ids))
    assert all(
        isinstance(entry.get("canonicalRow"), dict) and entry["canonicalRow"]
        for entry in raw_tombstones.values()
    )

    checkpoints = read_json(data_dir / CHECKPOINT_NAME, {})
    checkpoint_ids = {
        str(row.get("availabilityId") or "")
        for row in checkpoints.get("rows") or []
        if isinstance(row, dict)
    }
    assert set(plan_ids) <= checkpoint_ids
    history = read_json(data_dir / HISTORY_NAME, {})
    history_ids = {
        str(row.get("availabilityId") or "")
        for row in history.get("rows") or []
        if isinstance(row, dict)
    }
    assert closed_feed_ids <= history_ids


@pytest.mark.parametrize("sqlite", [False, True], ids=["json", "sqlite"])
def test_pipeline_store_sweep_failure_rolls_back_and_resume_completes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, sqlite: bool
) -> None:
    data_dir = tmp_path / "data"
    builder = StoreShapeBuilder(data_dir, sqlite=sqlite)
    builder.add_feed_jobs(4)
    builder.add_merged_away(1)
    overdue_ids = builder.add_overdue_restorable(1)
    shape = builder.build()

    run_real_pipeline(
        data_dir,
        loaders=[("shape_source", dedupe_pair_loader(1, solo_count=0))],
    )
    report = read_pipeline_report(data_dir)
    if sqlite:
        mirror = publish_feed_to_sqlite(data_dir, report)
        assert mirror.get("ok") is True
        assert mirror.get("status") == "published"
        assert mirror.get("generation")
    post_pipeline = store_agreement(
        data_dir,
        allow_orphan_ids=shape.orphan_ids,
        expected_sqlite=sqlite,
        check_plan=True,
    )
    assert post_pipeline["ok"], post_pipeline["checks"]

    plan = read_json(data_dir / "jobs-availability-sweep-plan.json", {})
    plan_ids = [str(row.get("availabilityId") or "") for row in plan.get("rows") or []]
    assert len(plan_ids) == 7
    feed_before_sweep = {
        str(row.get("availabilityId") or "")
        for row in read_json(data_dir / "jobs-unified.json", [])
    }
    assert len(feed_before_sweep) == 5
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
        apply_batch_size=3,
    )
    result = service.start_sweep_from_plan(max_concurrent=2)
    assert result["planned"] == 7
    assert result["started"] == 7
    assert wait_for_sweep(service, timeout_s=60.0)
    assert calls["count"] == 1

    stopped = sweep_progress_check(data_dir, expect_completed=False)
    assert stopped["ok"], stopped["checks"]
    assert stopped["progress"]["state"] == "stopped"
    assert stopped["progress"]["leftReason"] == "apply_failed"
    assert stopped["progress"]["checkedCount"] == 0
    assert snapshot_changes(before, store_snapshot(data_dir)) == []

    resumed = service.resume_sweep_if_pending()
    assert resumed["resumed"] is True
    assert resumed["planned"] == 7
    assert wait_for_sweep(service, timeout_s=60.0)
    finished = sweep_progress_check(data_dir)
    assert finished["ok"], finished["checks"]
    progress = finished["progress"]
    assert progress["state"] == "completed"
    assert progress["plannedCount"] == 7
    assert progress["checkedCount"] == 7
    assert progress["closedCount"] == 6
    assert progress["leftCount"] == 0
    assert progress["planCreatedAt"] == plan["createdAt"]

    agreement = store_agreement(data_dir, expected_sqlite=sqlite)
    assert agreement["ok"], agreement["checks"]
    assert agreement["counts"]["feed"] == len(overdue_ids)
    feed_after = read_json(data_dir / "jobs-unified.json", [])
    assert {str(row.get("availabilityId") or "") for row in feed_after} == set(overdue_ids)
    after_by_id = _lifecycle_by_id(data_dir)
    assert set(_raw_tombstone_rows(data_dir)) == {
        availability_id
        for availability_id, entry in after_by_id.items()
        if entry.get("status") == "likely_removed"
    }
    assert feed_before_sweep <= set(_raw_tombstone_rows(data_dir)) | set(overdue_ids)


def test_seeded_rows_merged_away_by_dedupe_are_closed(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    builder = StoreShapeBuilder(data_dir, sqlite=True)
    first = make_store_row(
        "availability_seed_0001",
        index=1,
        title="Gameplay Programmer Duplicate",
        company="Shape Studio",
        job_link="https://boards.example.test/jobs/seed-a",
        dedup_key="seed-duplicate-key",
    )
    second = make_store_row(
        "availability_seed_0002",
        index=2,
        title="Gameplay Programmer Duplicate",
        company="Shape Studio",
        job_link="https://boards.example.test/jobs/seed-b",
        dedup_key="seed-duplicate-key",
    )
    builder.feed_rows.extend([first, second])
    builder.lifecycle[f"job-{first['availabilityId']}"] = lifecycle_entry_for_row(first)
    builder.lifecycle[f"job-{second['availabilityId']}"] = lifecycle_entry_for_row(second)
    builder.build()

    run_real_pipeline(
        data_dir,
        loaders=[("shape_source", dedupe_pair_loader(0, solo_count=1))],
    )
    report = read_pipeline_report(data_dir)
    assert report.get("summary", {}).get("outputCount") == 2

    feed_rows = read_json(data_dir / "jobs-unified.json", [])
    feed_ids = {str(row.get("availabilityId") or "") for row in feed_rows}
    seeded_ids = {"availability_seed_0001", "availability_seed_0002"}
    assert len(feed_ids & seeded_ids) == 1
    merged_away_id = next(iter(seeded_ids - feed_ids))
    by_id = _lifecycle_by_id(data_dir)
    assert by_id[merged_away_id]["availabilityStatus"] == "unavailable"

    pipeline_agreement = store_agreement(data_dir, expected_sqlite=False, check_plan=True)
    assert pipeline_agreement["ok"], pipeline_agreement["checks"]
    mirror = publish_feed_to_sqlite(data_dir, report)
    assert mirror.get("ok") is True
    assert mirror.get("rowCount") == 2
    final = store_agreement(data_dir, expected_sqlite=True, check_plan=True)
    assert final["ok"], final["checks"]
    assert final["counts"]["availableOutsideFeed"] == 0
