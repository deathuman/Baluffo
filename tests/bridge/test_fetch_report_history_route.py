from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

import pytest

from src.bridge.fetch_report_history import MAX_HISTORY_RUN_ID_CHARS
from src.bridge.fetch_report_summary import HISTORY_TIMINGS_SOURCE_LIMIT
from src.bridge.routes.get_fetch_report import handle_fetch_report_routes
from src.report_history_slots import FETCH_REPORT_HISTORY_DIR_NAME, upsert_history_slot
from tests.helpers.bridge_api import FakeHandler
from tests.helpers.fetch_report_api import MinimalFetchReportRouteApi


def _write_slot(root: Path, report: dict[str, Any]) -> Path:
    upsert_history_slot(
        json.dumps(report),
        history_dir=root / FETCH_REPORT_HISTORY_DIR_NAME,
        file_stem="jobs-fetch-report",
    )
    slots = list((root / FETCH_REPORT_HISTORY_DIR_NAME).glob("jobs-fetch-report-*.json.gz"))
    assert len(slots) == 1
    return slots[0]


def _request_slot(root: Path, query: dict[str, list[str]]) -> dict[str, Any]:
    handler = FakeHandler()
    assert (
        handle_fetch_report_routes(
            handler,
            api=MinimalFetchReportRouteApi(root),
            path="/ops/fetch-report-history",
            query=query,
        )
        is True
    )
    response = handler.sent[-1]
    assert isinstance(response, dict)
    return response


def test_fetch_report_history_route_returns_the_slot_written_for_the_run(
    tmp_path: Path,
) -> None:
    report: dict[str, Any] = {
        "runId": "fetch_afda73f64c",
        "finishedAt": "2026-11-16T00:10:00+00:00",
        "sources": [
            {"name": "studio_a", "stageTimingsMs": {"listingFetch": 1335, "detailFetch": 402}},
            {"name": "studio_b", "stageTimingsMs": {"listingFetch": 61, "detailFetch": 0}},
        ],
    }
    slot_path = _write_slot(tmp_path, report)
    digest = hashlib.sha256(report["runId"].encode("utf-8")).hexdigest()[:16]

    response = _request_slot(tmp_path, {"runId": [report["runId"]]})

    assert response["status"] == 200
    body = response["payload"]
    assert body["ok"] is True
    assert body["runId"] == report["runId"]
    assert body["slot"] == slot_path.name
    assert body["slot"].startswith(f"jobs-fetch-report-{digest}-")
    assert body["report"] == report


def test_fetch_report_history_route_returns_404_for_a_run_without_a_slot(
    tmp_path: Path,
) -> None:
    _write_slot(tmp_path, {"runId": "fetch_present", "finishedAt": "2026-11-16T00:10:00+00:00"})

    response = _request_slot(tmp_path, {"runId": ["fetch_absent"]})

    assert response["status"] == 404
    assert response["payload"]["ok"] is False
    assert response["payload"]["runId"] == "fetch_absent"


@pytest.mark.parametrize(
    "query",
    [
        {},
        {"runId": [""]},
        {"runId": ["x" * (MAX_HISTORY_RUN_ID_CHARS + 1)]},
    ],
)
def test_fetch_report_history_route_rejects_a_missing_or_oversized_run_id(
    tmp_path: Path, query: dict[str, list[str]]
) -> None:
    response = _request_slot(tmp_path, query)

    assert response["status"] == 400
    assert response["payload"]["ok"] is False


def test_fetch_report_history_route_refuses_a_slot_over_the_read_cap(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    report = {
        "runId": "fetch_oversized",
        "finishedAt": "2026-11-16T00:10:00+00:00",
        "padding": "x" * 4096,
    }
    _write_slot(tmp_path, report)
    monkeypatch.setattr("src.bridge.fetch_report_history.MAX_HISTORY_SLOT_UNCOMPRESSED_BYTES", 1024)

    response = _request_slot(tmp_path, {"runId": [report["runId"]]})

    assert response["status"] == 413
    assert response["payload"]["ok"] is False


def test_fetch_report_history_timings_view_returns_only_the_source_timing_fields(
    tmp_path: Path,
) -> None:
    report = {
        "runId": "fetch_slow",
        "sources": [
            {
                "name": "Lanterns",
                "status": "error",
                "durationMs": 15_592_278,
                "keptCount": 3,
                "stageTimingsMs": {
                    "listingFetch": 1200,
                    "detailParse": 15_590_000,
                    "note": "not a duration",
                },
                "error": "detail parse never finished",
                "jobLink": "https://example.com/jobs/1",
            },
            {"name": "Bamboo", "status": "ok", "keptCount": 7},
        ],
    }
    _write_slot(tmp_path, report)

    response = _request_slot(tmp_path, {"runId": ["fetch_slow"], "view": ["timings"]})

    assert response["status"] == 200
    body = response["payload"]
    assert body["view"] == "timings"
    assert body["sourceCount"] == 2
    assert body["sourcesTruncated"] is False
    assert "report" not in body
    assert body["sources"] == [
        {
            "name": "Lanterns",
            "status": "error",
            "durationMs": 15_592_278,
            "stageTimingsMs": {"listingFetch": 1200, "detailParse": 15_590_000},
            "keptCount": 3,
        },
        {
            "name": "Bamboo",
            "status": "ok",
            "durationMs": 0,
            "stageTimingsMs": {},
            "keptCount": 7,
        },
    ]


def test_fetch_report_history_timings_view_caps_the_source_list(tmp_path: Path) -> None:
    limit = HISTORY_TIMINGS_SOURCE_LIMIT
    report = {
        "runId": "fetch_wide",
        "sources": [{"name": f"source-{index}", "status": "ok"} for index in range(limit + 1)],
    }
    _write_slot(tmp_path, report)

    response = _request_slot(tmp_path, {"runId": ["fetch_wide"], "view": ["timings"]})

    assert response["status"] == 200
    body = response["payload"]
    assert body["sourceCount"] == limit + 1
    assert len(body["sources"]) == limit
    assert body["sourcesTruncated"] is True


def test_fetch_report_history_route_rejects_an_unknown_view(tmp_path: Path) -> None:
    _write_slot(tmp_path, {"runId": "fetch_known", "finishedAt": "2026-11-16T00:10:00+00:00"})

    response = _request_slot(tmp_path, {"runId": ["fetch_known"], "view": ["everything"]})

    assert response["status"] == 400
    assert response["payload"]["ok"] is False
