"""Compact per-run source records and the sourceCostLedger on /ops/fetcher-metrics.

The ledger reads a small per-run record (top ten sources plus the run's own wall
clock and total source time) written when a terminal fetch report lands, instead
of re-parsing full history slots on every metrics poll.
"""

from __future__ import annotations

import json
import threading
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

from src.bridge.ops_api import OpsApi, OpsDeps, OpsPaths
from src.bridge.routes.get_ops_diagnostics import handle_ops_diagnostic_routes
from src.fetch_source_ledger import (
    SOURCE_LEDGER_FILE_NAME,
    SOURCE_LEDGER_KEEP,
    SOURCE_LEDGER_TOP_SOURCES,
    build_source_cost_ledger,
    build_source_record,
    load_source_records,
    upsert_source_record,
)
from src.fetcher_metrics import build_metrics
from src.pipeline_io import write_text_if_changed
from src.report_history_slots import FETCH_REPORT_HISTORY_DIR_NAME, upsert_history_slot
from src.shared.utils import parse_iso
from tests.helpers.bridge_api import FakeHandler


def _report(
    run_id: str,
    *,
    started: str = "2026-11-27T10:00:00+00:00",
    finished: str = "2026-11-27T12:00:00+00:00",
    total_duration_ms: int = 81 * 3600 * 1000,
    sources: list[dict] | None = None,
) -> dict:
    return {
        "runId": run_id,
        "startedAt": started,
        "finishedAt": finished,
        "runtime": {"timingSummary": {"totalDurationMs": total_duration_ms}},
        "sources": sources or [],
    }


def _source(name: str, duration_ms: int, kept: int = 0) -> dict:
    return {
        "name": name,
        "durationMs": duration_ms,
        "keptCount": kept,
        "stageTimingsMs": {"detailFetch": duration_ms // 2},
    }


def test_source_record_keeps_the_slowest_ten_and_the_runs_real_wall_clock() -> None:
    sources = [_source(f"studio-{index}", 12_000 - index * 1000, index % 3) for index in range(12)]
    sources.append(_source("studio-fast", 10))
    report = _report("fetch_one", sources=sources)

    record = build_source_record(report)

    assert record is not None
    assert record["runId"] == "fetch_one"
    # startedAt/finishedAt, never the clamped-or-inflated stage sum (81 h here).
    assert record["wallClockDurationMs"] == 7_200_000
    assert record["sourceCount"] == 13
    assert record["sourceDurationMs"] == sum(row["durationMs"] for row in sources)
    assert len(record["sources"]) == SOURCE_LEDGER_TOP_SOURCES
    assert [row["name"] for row in record["sources"]] == [
        f"studio-{index}" for index in range(SOURCE_LEDGER_TOP_SOURCES)
    ]
    assert record["sources"][0] == {
        "name": "studio-0",
        "durationMs": 12_000,
        "keptCount": 0,
        "detailFetchMs": 6000,
    }


def test_source_record_is_not_built_for_a_progress_shell() -> None:
    report = _report("fetch_running")
    report["finishedAt"] = ""

    assert build_source_record(report) is None


def test_upsert_source_record_dedupes_by_run_and_keeps_the_newest_window(tmp_path: Path) -> None:
    newer = _report("fetch_same", sources=[_source("a", 500)])
    newer["finishedAt"] = "2026-11-27T13:00:00+00:00"

    upsert_source_record(tmp_path, _report("fetch_same", sources=[_source("a", 100)]))
    upsert_source_record(tmp_path, newer)

    records = load_source_records(tmp_path)
    assert len(records) == 1
    assert records[0]["sources"][0]["durationMs"] == 500
    assert records[0]["finishedAt"] == "2026-11-27T13:00:00+00:00"

    for index in range(SOURCE_LEDGER_KEEP + 2):
        report = _report(f"fetch_{index}", sources=[_source(f"s{index}", 100)])
        report["finishedAt"] = f"2026-11-{index + 1:02d}T00:00:00+00:00"
        upsert_source_record(tmp_path, report)

    records = load_source_records(tmp_path)
    assert len(records) == SOURCE_LEDGER_KEEP
    assert records[0]["runId"] == "fetch_3"
    assert records[-1]["runId"] == f"fetch_{SOURCE_LEDGER_KEEP + 1}"


def test_upsert_source_record_recovers_from_a_malformed_store(tmp_path: Path) -> None:
    (tmp_path / SOURCE_LEDGER_FILE_NAME).write_text("{not json", encoding="utf-8")

    upsert_source_record(tmp_path, _report("fetch_ok", sources=[_source("a", 10)]))

    assert [row["runId"] for row in load_source_records(tmp_path)] == ["fetch_ok"]


def test_source_cost_ledger_ranks_by_total_duration_against_run_wall_clock() -> None:
    built = [
        build_source_record(
            _report(
                "fetch_one",
                started="2026-11-27T10:00:00+00:00",
                finished="2026-11-27T10:00:10+00:00",
                sources=[
                    _source("Studio A", 5000, 2),
                    _source("Studio B", 300, 0),
                    _source("Studio C", 200, 1),
                ],
            )
        ),
        build_source_record(
            _report(
                "fetch_two",
                started="2026-11-27T11:00:00+00:00",
                finished="2026-11-27T11:00:10+00:00",
                sources=[_source("Studio A", 9000, 0), _source("Studio B", 100, 5)],
            )
        ),
    ]
    records: list[dict] = [record for record in built if record is not None]

    ledger = build_source_cost_ledger(records, window_runs=20)

    assert ledger["window"] == {
        "runs": 2,
        "runsAvailable": 2,
        "latestRunId": "fetch_two",
        "oldestRunId": "fetch_one",
        "totalWallClockMs": 20_000,
        "totalSourceDurationMs": 14_600,
    }
    assert [row["name"] for row in ledger["sources"]] == ["Studio A", "Studio B", "Studio C"]
    studio_a, studio_b, studio_c = ledger["sources"]
    assert studio_a == {
        "name": "Studio A",
        "runs": 2,
        "totalDurationMs": 14_000,
        "wallClockShare": 0.7,
        "shareOfSourceTime": 0.9589,
        "keptCount": 2,
        "msPerKeptJob": 7000.0,
        # Hot in run one (top-three and >2/3 of its source time); the two-source
        # run needs a full equal-share multiple, which 98.9% does not reach.
        "hotRuns": 1,
        "worstRunSourceShare": 0.989,
        "detailFetchMs": 7000,
        "detailFetchShare": 0.5,
    }
    assert studio_b["msPerKeptJob"] == 80.0
    assert studio_b["hotRuns"] == 0
    assert studio_c["hotRuns"] == 0


def test_source_cost_ledger_splits_detail_fetch_from_the_rest() -> None:
    record = build_source_record(
        _report(
            "fetch_detail",
            sources=[
                {
                    "name": "Detail Heavy",
                    "durationMs": 4000,
                    "keptCount": 2,
                    "stageTimingsMs": {"detailFetch": 3000},
                },
                {"name": "Listing Only", "durationMs": 1000, "keptCount": 1},
                {
                    "name": "Overstated",
                    "durationMs": 1000,
                    "keptCount": 0,
                    "stageTimingsMs": {"detailFetch": 5000},
                },
            ],
        )
    )
    assert record is not None

    rows = {
        row["name"]: row for row in build_source_cost_ledger([record], window_runs=1)["sources"]
    }

    assert rows["Detail Heavy"]["detailFetchMs"] == 3000
    assert rows["Detail Heavy"]["detailFetchShare"] == 0.75
    assert rows["Listing Only"]["detailFetchMs"] == 0
    assert rows["Listing Only"]["detailFetchShare"] == 0.0
    # A stage timer larger than the row duration is bounded, never > 1.
    assert rows["Overstated"]["detailFetchShare"] == 1.0


def test_source_cost_ledger_reads_only_the_newest_runs_in_the_window() -> None:
    records = []
    for index in range(3):
        record = build_source_record(
            _report(
                f"fetch_{index}",
                finished=f"2026-11-2{index + 1}T00:00:00+00:00",
                sources=[_source(f"Studio {index}", 100 * (index + 1), 1)],
            )
        )
        assert record is not None
        records.append(record)

    ledger = build_source_cost_ledger(records, window_runs=2)

    assert ledger["window"]["runs"] == 2
    assert ledger["window"]["runsAvailable"] == 3
    assert ledger["window"]["latestRunId"] == "fetch_2"
    assert [row["name"] for row in ledger["sources"]] == ["Studio 2", "Studio 1"]


def test_build_metrics_carries_the_source_cost_ledger() -> None:
    record = build_source_record(
        _report("fetch_one", sources=[_source("Studio A", 500, 1), _source("Studio B", 100, 0)])
    )
    assert record is not None

    metrics = build_metrics(
        _report("fetch_one", sources=[_source("Studio A", 500, 1)]),
        [],
        window=20,
        source_records=[record],
    )

    assert {"latestRun", "history", "failureSummary", "sourceCostLedger"} <= set(metrics)
    assert metrics["sourceCostLedger"]["window"]["runs"] == 1
    assert metrics["sourceCostLedger"]["sources"][0]["name"] == "Studio A"


def test_build_metrics_reports_an_empty_ledger_without_records() -> None:
    metrics = build_metrics(_report("fetch_one"), [], window=20)

    assert metrics["sourceCostLedger"]["window"]["runs"] == 0
    assert metrics["sourceCostLedger"]["sources"] == []


def test_backfill_records_existing_history_slots_once(tmp_path: Path) -> None:
    from src.fetch_source_ledger import backfill_source_records

    for run in ("fetch_old", "fetch_new"):
        upsert_history_slot(
            json.dumps(_report(run, sources=[_source("Studio A", 400, 1)])),
            history_dir=tmp_path / FETCH_REPORT_HISTORY_DIR_NAME,
            file_stem="jobs-fetch-report",
        )

    assert backfill_source_records(tmp_path) == 2
    assert {row["runId"] for row in load_source_records(tmp_path)} == {"fetch_old", "fetch_new"}
    # Idempotent: the same slots do not duplicate records.
    assert backfill_source_records(tmp_path) == 2
    assert len(load_source_records(tmp_path)) == 2


def test_terminal_fetch_report_write_records_the_compact_source_row(tmp_path: Path) -> None:
    report_path = tmp_path / "jobs-fetch-report.json"

    assert write_text_if_changed(
        report_path,
        json.dumps(_report("fetch_live", sources=[_source("Studio A", 700, 2)])),
    )
    records = load_source_records(tmp_path)
    assert [row["runId"] for row in records] == ["fetch_live"]
    assert records[0]["sources"][0]["keptCount"] == 2

    progress = _report("fetch_live")
    progress["finishedAt"] = ""
    progress["sources"] = [_source("Studio A", 10)]
    write_text_if_changed(report_path, json.dumps(progress))

    assert len(load_source_records(tmp_path)) == 1
    assert load_source_records(tmp_path)[0]["sources"][0]["durationMs"] == 700


def _ops_api(root: Path) -> OpsApi:
    """A real OpsApi over the temp data dir; only the lifecycle row sources are empty."""
    paths = OpsPaths(
        ops_alert_state=root / "ops-alert-state.json",
        jobs_fetch_report=root / "jobs-fetch-report.json",
        active_task_snapshot=root / "admin-active-task-snapshot.json",
        dedup_review_state=root / "dedup-review-state.json",
        jobs_fetch_tasks=root / "jobs-fetch-tasks.json",
        discovery_report=root / "source-discovery-report.json",
        sync_live_task=root / "sync-live-task.json",
        task_state=root / "task-state.json",
    )
    deps = OpsDeps(
        load_json_object=lambda _path, default: default,
        save_json_atomic=lambda _path, _payload: None,
        load_state=lambda: {"active": [], "pending": [], "rejected": []},
        get_registry_summary_payload=lambda: {},
        load_tombstones=lambda: {},
        now_iso=lambda: "2026-11-27T12:00:00+00:00",
        now_utc=lambda: datetime(2026, 11, 27, 12, 0, tzinfo=UTC),
        parse_iso=parse_iso,
        read_tasks_config=lambda: {},
        ops_state_lock=threading.RLock(),
        load_run_history=lambda: [],
        save_run_history=lambda _rows: None,
        prune_started_rows_for_type=lambda *_args, **_kwargs: None,
        clear_task_state=lambda _task_type: None,
        clear_task_state_locked=lambda _task_type: None,
        upsert_run_history=lambda *_args, **_kwargs: {},
        report_is_stale_in_progress=lambda *_args, **_kwargs: False,
        get_active_sync_runs=lambda: set(),
        get_sync_status_payload=lambda: {},
        get_jobs_pipeline_status_payload=lambda: {},
        normalize_fetch_report_contract=lambda payload: payload,
        normalize_discovery_report_contract=lambda payload: payload,
        desktop_mode=False,
        get_desktop_last_activity_at=lambda: "",
        get_owner_state=lambda: {},
        ops_schema_version=1,
        get_updater_status_payload=lambda: {},
        app_version="0.0.0-test",
        get_lifecycle_current_runs=lambda: [],
        get_lifecycle_recent_runs=lambda: [],
        orphan_lifecycle_run=lambda *_args, **_kwargs: None,
        get_jobs_pipeline_schedule_ops_entry=lambda: {"enabled": False, "note": "disabled"},
    )
    return OpsApi(paths=paths, deps=deps)


def test_fetcher_metrics_route_returns_the_ledger_from_a_temp_data_dir(tmp_path: Path) -> None:
    report = _report(
        "fetch_live",
        sources=[_source("Studio A", 700, 2), _source("Studio B", 100, 0)],
    )
    # The production seam writes both the live report and its compact record.
    assert write_text_if_changed(tmp_path / "jobs-fetch-report.json", json.dumps(report))

    handler = FakeHandler()
    handled = handle_ops_diagnostic_routes(
        handler,
        # OpsApi implements this route's surface; the protocol declares the whole
        # diagnostics family, which this path never calls.
        api=cast(Any, _ops_api(tmp_path)),
        path="/ops/fetcher-metrics",
        query={"windowRuns": ["20"]},
    )

    assert handled is True
    payload = handler.sent[-1]["payload"]
    assert payload["latestRun"]["runId"] == "fetch_live"
    ledger = payload["sourceCostLedger"]
    assert ledger["window"]["runs"] == 1
    assert ledger["window"]["latestRunId"] == "fetch_live"
    studio_a, studio_b = ledger["sources"]
    assert studio_a["name"] == "Studio A"
    assert studio_a["msPerKeptJob"] == 350.0
    assert studio_a["shareOfSourceTime"] == 0.875
    assert studio_b["name"] == "Studio B"
    assert studio_b["msPerKeptJob"] is None
