"""Finalize alias-identity lifecycle closure and publish-integrity warnings."""

from __future__ import annotations

import json
from pathlib import Path

from src import jobs_fetcher as jf
from src.bridge.task_launch_jobs_feed import (
    JobsFeedContext,
    _assert_jobs_feed_publish_integrity,
)
from src.jobs.availability_tombstones import read_availability_tombstones
from src.jobs.common.config import OUTPUT_FIELDS
from src.jobs.feed_publish_integrity import (
    FEED_PUBLISH_MISMATCH_CODE,
    FEED_PUBLISH_MISMATCH_EVENT,
)
from src.jobs.models import CanonicalJob
from src.jobs.state_lifecycle_identity import availability_id_for_job
from src.jobs.state_lifecycle_normalization import (
    read_job_lifecycle_state,
    write_job_lifecycle_state,
)
from src.pipeline_io import write_atomic_if_changed
from src.shared.json_io import read_json
from src.storage import BaluffoStore, JobRuntimeStore
from tests.helpers.inline_bridge_builders import (
    make_bridge_test_finalize_alias_lifecycle_167,
)
from tests.helpers.pipeline_store_shapes import lifecycle_entry_for_row, make_store_row


def _row(
    *,
    source: str,
    source_job_id: str,
    job_link: str,
    dedup_key: str,
    description: str = "Build gameplay systems.",
) -> dict:
    row = {field: "" for field in OUTPUT_FIELDS}
    row.update(
        {
            "id": f"job-{source_job_id}",
            "title": "Gameplay Programmer",
            "company": "Alias Studio",
            "city": "Remote",
            "country": "Remote",
            "workType": "Remote",
            "contractType": "Full-time",
            "jobLink": job_link,
            "sector": "Games",
            "profession": "gameplay-programmer",
            "description": description,
            "source": source,
            "sourceJobId": source_job_id,
            "postedAt": "2026-12-01T08:00:00+00:00",
            "fetchedAt": "2026-12-24T00:00:00+00:00",
            "dedupKey": dedup_key,
        }
    )
    return CanonicalJob.from_mapping(row).to_dict()


def _ctx(data_dir: Path, logs: list[dict], diagnostics: list[dict]) -> JobsFeedContext:
    return JobsFeedContext(
        data_dir=data_dir,
        jobs_fetch_report=data_dir / "jobs-fetch-report.json",
        now_iso=lambda: "2026-12-25T12:35:24+00:00",
        bridge_log=lambda level, event, **fields: logs.append(
            {"level": level, "event": event, **fields}
        ),
        save_json_atomic=lambda _path, _payload: None,
        record_storage_diagnostic=lambda **fields: diagnostics.append(fields),
    )


def test_finalize_closes_alias_entry_updated_by_merged_away_observed_row(
    tmp_path: Path,
) -> None:
    out = tmp_path / "data"
    out.mkdir()
    merged_away = _row(
        source="alias_source",
        source_job_id="x-a",
        job_link="https://alias.example/jobs/x-a",
        dedup_key="shared-alias-dedupe",
        description="Observed duplicate row.",
    )
    survivor = _row(
        source="alias_source_survivor",
        source_job_id="s-1",
        job_link="https://alias.example/jobs/s-1",
        dedup_key="shared-alias-dedupe",
    )
    alias_id = availability_id_for_job(merged_away)
    assert alias_id
    legacy_id = "availability_legacy_alias_entry"
    entry = {
        "status": "likely_removed",
        "availabilityId": legacy_id,
        "availabilityStatus": "unavailable",
        "availabilityClosureOrigin": "source_absent",
        "title": "Old Alias Job",
        "company": "Old Studio",
        "jobLink": "https://old.example/jobs/old",
        "source": "legacy_source",
        "sourceJobId": "legacy-1",
        "availabilityCheckedAt": "2026-12-23T00:25:00+00:00",
        "lastSeenAt": "2026-12-23T00:25:00+00:00",
        "availabilityAliases": [f"availability:{legacy_id}", f"availability:{alias_id}"],
    }
    write_job_lifecycle_state(
        out / "jobs-lifecycle-state.json", {f"availability:{legacy_id}": entry}
    )

    def survivor_loader(**_: object):
        return [dict(survivor)]

    def merged_loader(**_: object):
        return [dict(merged_away)]

    jf.run_pipeline(
        output_dir=out,
        source_loaders=[
            ("alias_source_survivor", survivor_loader),
            ("alias_source", merged_loader),
        ],
        seed_from_existing_output=False,
        preserve_previous_on_empty=False,
        force_refresh_all=True,
        show_progress=False,
        max_workers=1,
        ignore_circuit_breaker=True,
    )

    feed = read_json(out / "jobs-unified.json", [])
    feed_ids = {row.get("availabilityId") for row in feed}
    assert len(feed) == 1
    assert legacy_id not in feed_ids

    lifecycle = read_job_lifecycle_state(out / "jobs-lifecycle-state.json")
    closed_entry = lifecycle[f"availability:{legacy_id}"]
    assert closed_entry["status"] == "likely_removed"
    assert closed_entry["availabilityStatus"] == "unavailable"
    assert closed_entry["availabilityEvidence"]["kind"] == "source_absent"
    assert closed_entry["availabilityClosureOrigin"] == "source_absent"
    tombstones = read_availability_tombstones(out / "jobs-availability-tombstones.json")
    assert legacy_id in tombstones
    assert tombstones[legacy_id]["reason"] == "source_absent"

    available_outside_feed = {
        entry.get("availabilityId")
        for entry in lifecycle.values()
        if entry.get("status") == "active"
        and entry.get("availabilityStatus") == "available"
        and entry.get("availabilityId") not in feed_ids
    }
    assert available_outside_feed == set()


def _seed_publish_state(
    tmp_path: Path,
    request,
    *,
    include_missing_active: bool,
) -> tuple[Path, list[dict], list[dict]]:
    data_dir = tmp_path / "data"
    live_rows = make_bridge_test_finalize_alias_lifecycle_167(make_store_row)
    store = BaluffoStore(data_dir)
    request.addfinalizer(store.close)
    store.set_authority_mode("jobsFeed", "sqlite", reason="test-seed")
    runtime = JobRuntimeStore(store)
    runtime.replace_feed(run_id="seed", rows=live_rows)
    lifecycle = {
        f"availability:{row['availabilityId']}": lifecycle_entry_for_row(row) for row in live_rows
    }
    if include_missing_active:
        missing = make_store_row("availability_missing_active", index=3)
        lifecycle[f"availability:{missing['availabilityId']}"] = lifecycle_entry_for_row(
            missing, status="active", availability_status="available"
        )
    write_job_lifecycle_state(data_dir / "jobs-lifecycle-state.json", lifecycle)
    write_atomic_if_changed(
        data_dir / "jobs-unified.json",
        json.dumps([{"availabilityId": row["availabilityId"]} for row in live_rows]),
    )
    logs: list[dict] = []
    diagnostics: list[dict] = []
    return data_dir, logs, diagnostics


def test_healthy_publish_logs_no_mismatch(tmp_path: Path, request) -> None:
    data_dir, logs, diagnostics = _seed_publish_state(
        tmp_path, request, include_missing_active=False
    )
    runtime = JobRuntimeStore(BaluffoStore(data_dir))
    try:
        integrity = _assert_jobs_feed_publish_integrity(_ctx(data_dir, logs, diagnostics), runtime)
    finally:
        runtime.store.close()

    assert integrity.checked is True
    assert integrity.ok is True
    assert integrity.mismatch is False
    assert [item for item in logs if item["event"] == FEED_PUBLISH_MISMATCH_EVENT] == []
    assert [item for item in diagnostics if item.get("code") == FEED_PUBLISH_MISMATCH_CODE] == []


def test_inconsistent_lifecycle_state_still_warns(tmp_path: Path, request) -> None:
    data_dir, logs, diagnostics = _seed_publish_state(
        tmp_path, request, include_missing_active=True
    )
    runtime = JobRuntimeStore(BaluffoStore(data_dir))
    try:
        integrity = _assert_jobs_feed_publish_integrity(_ctx(data_dir, logs, diagnostics), runtime)
    finally:
        runtime.store.close()

    assert integrity.checked is True
    assert integrity.ok is False
    assert integrity.mismatch is True
    assert integrity.lifecycle_reconciliation is not None
    assert integrity.lifecycle_reconciliation.active_missing_from_db == 1
    warnings = [item for item in logs if item["event"] == FEED_PUBLISH_MISMATCH_EVENT]
    assert len(warnings) == 1
    assert warnings[0]["level"] == "warning"
    assert warnings[0]["lifecycleReconciliation"]["activeMissingFromDb"] == 1
    assert any(item.get("code") == FEED_PUBLISH_MISMATCH_CODE for item in diagnostics)
