"""Cross-run per-source cost ledger over the fetch-report history slots.

The ledger is read-only: it ranks every source seen in the newest history window
by its share of run wall clock and by milliseconds per kept job, and flags the
sources that dominate individual runs. Each test seeds the window through the
same ``upsert_history_slot`` writer the pipeline uses.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import pytest

from src.bridge.fetch_report_cost_ledger import (
    DEFAULT_LEDGER_RUNS,
    MAX_LEDGER_RUNS,
    build_fetch_report_cost_ledger,
)
from src.bridge.routes.get_fetch_report import handle_fetch_report_routes
from src.report_history_slots import FETCH_REPORT_HISTORY_DIR_NAME, upsert_history_slot
from tests.helpers.bridge_api import FakeHandler
from tests.helpers.fetch_report_api import MinimalFetchReportRouteApi


def _write_run(root: Path, report: dict[str, Any], *, mtime: float) -> Path:
    """Write one run's slot through the shared writer, then pin its mtime."""
    history_dir = root / FETCH_REPORT_HISTORY_DIR_NAME
    before = (
        {path.name for path in history_dir.glob("jobs-fetch-report-*.json.gz")}
        if history_dir.is_dir()
        else set()
    )
    upsert_history_slot(
        json.dumps(report),
        history_dir=history_dir,
        file_stem="jobs-fetch-report",
    )
    written = {path.name for path in history_dir.glob("jobs-fetch-report-*.json.gz")} - before
    assert len(written) == 1
    slot_path = history_dir / written.pop()
    os.utime(slot_path, (mtime, mtime))
    return slot_path


def _request_ledger(root: Path, query: dict[str, list[str]]) -> dict[str, Any]:
    handler = FakeHandler()
    assert (
        handle_fetch_report_routes(
            handler,
            api=MinimalFetchReportRouteApi(root),
            path="/ops/fetch-report-cost-ledger",
            query=query,
        )
        is True
    )
    response = handler.sent[-1]
    assert isinstance(response, dict)
    return response


def _two_run_window(root: Path) -> None:
    _write_run(
        root,
        {
            "runId": "fetch_run_one",
            "durationMs": 1000,
            "sources": [
                {"name": "Studio A", "durationMs": 600, "keptCount": 2},
                {"name": "Studio B", "durationMs": 400, "keptCount": 4},
            ],
        },
        mtime=1_000,
    )
    _write_run(
        root,
        {
            "runId": "fetch_run_two",
            "durationMs": 2000,
            "sources": [
                {"name": "Studio A", "durationMs": 1800, "keptCount": 0},
                {"name": "Studio B", "durationMs": 200, "keptCount": 1},
            ],
        },
        mtime=2_000,
    )


def test_ledger_ranks_sources_by_wall_clock_share_and_cost_per_kept_job(
    tmp_path: Path,
) -> None:
    _two_run_window(tmp_path)
    history_dir = tmp_path / FETCH_REPORT_HISTORY_DIR_NAME
    before = {path.name: path.stat().st_mtime for path in history_dir.glob("*.json.gz")}

    ledger = build_fetch_report_cost_ledger(data_dir=tmp_path, max_runs=12)

    assert ledger["window"]["runs"] == 2
    assert ledger["window"]["totalWallClockMs"] == 3000
    assert ledger["dominanceThreshold"] == 0.5
    assert [row["name"] for row in ledger["sources"]] == ["Studio A", "Studio B"]
    assert ledger["sources"][0] == {
        "name": "Studio A",
        "runs": 2,
        "totalDurationMs": 2400,
        "wallClockShare": 0.8,
        "keptCount": 2,
        "msPerKeptJob": 1200.0,
        "dominantRuns": 2,
        "worstRunShare": 0.9,
    }
    assert ledger["sources"][1] == {
        "name": "Studio B",
        "runs": 2,
        "totalDurationMs": 600,
        "wallClockShare": 0.2,
        "keptCount": 5,
        "msPerKeptJob": 120.0,
        "dominantRuns": 0,
        "worstRunShare": 0.4,
    }
    # Read-only: the window it just measured is untouched.
    assert {path.name: path.stat().st_mtime for path in history_dir.glob("*.json.gz")} == before


def test_ledger_does_not_flag_a_single_source_run_as_dominated(tmp_path: Path) -> None:
    _write_run(
        tmp_path,
        {
            "runId": "fetch_solo",
            "durationMs": 500,
            "sources": [{"name": "Solo Studio", "durationMs": 500, "keptCount": 1}],
        },
        mtime=1_000,
    )

    ledger = build_fetch_report_cost_ledger(data_dir=tmp_path)

    row = ledger["sources"][0]
    assert row["worstRunShare"] == 1.0
    assert row["dominantRuns"] == 0


def test_ledger_reports_no_cost_per_kept_job_when_nothing_was_kept(tmp_path: Path) -> None:
    _write_run(
        tmp_path,
        {
            "runId": "fetch_zero",
            "durationMs": 900,
            "sources": [{"name": "Barren Studio", "durationMs": 900, "keptCount": 0}],
        },
        mtime=1_000,
    )

    ledger = build_fetch_report_cost_ledger(data_dir=tmp_path)

    assert ledger["sources"][0]["keptCount"] == 0
    assert ledger["sources"][0]["msPerKeptJob"] is None


def test_ledger_reads_only_the_newest_runs_in_the_window(tmp_path: Path) -> None:
    for index, mtime in enumerate((1_000, 2_000, 3_000), start=1):
        _write_run(
            tmp_path,
            {
                "runId": f"fetch_run_{index}",
                "durationMs": 100,
                "sources": [{"name": f"Studio {index}", "durationMs": 100, "keptCount": 1}],
            },
            mtime=mtime,
        )

    ledger = build_fetch_report_cost_ledger(data_dir=tmp_path, max_runs=2)

    assert ledger["window"]["runs"] == 2
    assert ledger["window"]["maxRuns"] == 2
    assert ledger["window"]["latestRunId"] == "fetch_run_3"
    assert ledger["window"]["oldestRunId"] == "fetch_run_2"
    assert {row["name"] for row in ledger["sources"]} == {"Studio 2", "Studio 3"}


def test_ledger_skips_an_unreadable_slot_instead_of_losing_the_window(tmp_path: Path) -> None:
    _write_run(
        tmp_path,
        {
            "runId": "fetch_good",
            "durationMs": 400,
            "sources": [{"name": "Good Studio", "durationMs": 400, "keptCount": 1}],
        },
        mtime=1_000,
    )
    corrupt = (
        tmp_path
        / FETCH_REPORT_HISTORY_DIR_NAME
        / "jobs-fetch-report-0000000000000000-20260101-000000.json.gz"
    )
    corrupt.write_bytes(b"not a gzip stream")
    os.utime(corrupt, (2_000, 2_000))

    ledger = build_fetch_report_cost_ledger(data_dir=tmp_path)

    assert ledger["window"]["runs"] == 1
    assert [row["name"] for row in ledger["sources"]] == ["Good Studio"]


def test_cost_ledger_route_uses_the_default_window_and_reports_it(tmp_path: Path) -> None:
    _two_run_window(tmp_path)

    response = _request_ledger(tmp_path, {})

    assert response["status"] == 200
    body = response["payload"]
    assert body["window"]["runs"] == 2
    assert body["window"]["maxRuns"] == DEFAULT_LEDGER_RUNS
    assert body["sources"][0]["name"] == "Studio A"


@pytest.mark.parametrize("max_runs", ["0", "-1", "abc", str(MAX_LEDGER_RUNS + 1)])
def test_cost_ledger_route_rejects_an_invalid_max_runs(tmp_path: Path, max_runs: str) -> None:
    response = _request_ledger(tmp_path, {"maxRuns": [max_runs]})

    assert response["status"] == 400
    assert response["payload"]["ok"] is False
