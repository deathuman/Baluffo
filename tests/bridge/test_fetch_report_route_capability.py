from __future__ import annotations

from pathlib import Path

from src.bridge.fetch_report_review_state import load_fetch_report_with_dedup_review_state
from src.bridge.report_normalizer import normalize_fetch_report_contract
from src.bridge.routes.get_fetch_report import handle_fetch_report_routes
from tests.helpers.bridge_api import FakeHandler
from tests.helpers.fetch_report_api import MinimalFetchReportRouteApi
from tests.helpers.json_files import load_json_object, write_json

_load_json_object = load_json_object
_write_json = write_json


def test_fetch_report_routes_accept_minimal_capability_object(tmp_path: Path) -> None:
    api = MinimalFetchReportRouteApi(tmp_path)
    api.FETCHER_LOG_PATH.write_text("line one\nline two\n", encoding="utf-8")
    _write_json(api.DEDUP_REVIEW_STATE_PATH, {"schemaVersion": 1, "pairs": {}})
    _write_json(
        api.JOBS_FETCH_REPORT_PATH,
        {
            "runId": "fetch_minimal_1",
            "status": "ok",
            "summary": {
                "sourceCount": 2,
                "keptCount": 3,
                "currentRunMergedDedupKeys": ["dup_a", "dup_b"],
            },
            "sources": [
                {"name": "studio_a", "status": "ok"},
                {"name": "studio_b", "status": "error"},
            ],
            "sourceFamilies": [{"name": "studio_family", "status": "ok"}],
        },
    )

    log_handler = FakeHandler()
    assert (
        handle_fetch_report_routes(
            log_handler,
            api=api,
            path="/fetcher/log",
            query={"view": ["tail"]},
        )
        is True
    )
    assert log_handler.sent[-1]["payload"]["text"].splitlines() == ["line one", "line two"]

    summary_handler = FakeHandler()
    assert (
        handle_fetch_report_routes(
            summary_handler,
            api=api,
            path="/ops/fetch-report",
            query={"view": ["summary"]},
        )
        is True
    )
    assert summary_handler.sent[-1]["payload"]["summary"]["keptCount"] == 3

    report_handler = FakeHandler()
    assert (
        handle_fetch_report_routes(
            report_handler,
            api=api,
            path="/ops/fetch-report",
            query={},
        )
        is True
    )
    rendered = report_handler.sent[-1]["payload"]
    assert rendered["runId"] == "fetch_minimal_1"
    assert [row["name"] for row in rendered["sources"]] == ["studio_a", "studio_b"]
    assert rendered["summary"]["sourceCount"] == 2
    # The full view drops the duplicated source rows and the write-only dedup keys;
    # a directly written artifact keeps them (bridge-started terminal artifacts keep
    # only childless families and compact the rest into SQLite plus the archive).
    assert "sourceFamilies" not in rendered
    assert "currentRunMergedDedupKeys" not in rendered["summary"]
    artifact = _load_json_object(api.JOBS_FETCH_REPORT_PATH, {})
    assert artifact["sourceFamilies"][0]["name"] == "studio_family"
    assert artifact["summary"]["currentRunMergedDedupKeys"] == ["dup_a", "dup_b"]


def test_full_report_loader_drops_the_families_shell_the_normalizer_adds(
    tmp_path: Path,
) -> None:
    api = MinimalFetchReportRouteApi(tmp_path)
    _write_json(api.DEDUP_REVIEW_STATE_PATH, {"schemaVersion": 1, "pairs": {}})
    _write_json(
        api.JOBS_FETCH_REPORT_PATH,
        {
            "runId": "fetch_loader_1",
            "finishedAt": "2026-06-04T07:10:00Z",
            "summary": {"sourceCount": 1, "currentRunMergedDedupKeys": ["dup_a"]},
            "sources": [{"name": "studio_a", "status": "ok"}],
            "sourceFamilies": [{"name": "studio_family", "status": "ok"}],
        },
    )

    payload, _warning = load_fetch_report_with_dedup_review_state(
        normalize_fetch_report_contract=normalize_fetch_report_contract,
        jobs_fetch_report_path=api.JOBS_FETCH_REPORT_PATH,
        dedup_review_state_path=api.DEDUP_REVIEW_STATE_PATH,
    )

    # The real normalizer always emits sourceFamilies, empty when the input had none;
    # the loader must drop that shell too, not just the artifact's rows.
    assert "sourceFamilies" not in payload
    assert "currentRunMergedDedupKeys" not in payload["summary"]
    assert payload["sources"][0]["name"] == "studio_a"


def test_fetch_report_summary_and_live_views_prefer_active_task_live(tmp_path: Path) -> None:
    api = MinimalFetchReportRouteApi(tmp_path)
    _write_json(
        api.JOBS_FETCH_REPORT_PATH,
        {
            "runId": "fetch_published_old",
            "finishedAt": "2026-06-04T07:10:00Z",
            "summary": {"sourceCount": 4, "keptCount": 0, "failedSources": 9},
            "sources": [{"name": "stale_provider", "status": "error"}],
        },
    )
    api.live_task_payload = {
        "taskType": "fetch",
        "active": True,
        "status": "running",
        "runId": "fetch_live",
        "startedAt": "2026-06-04T08:00:00Z",
        "taskProgress": {
            "active": True,
            "phaseKey": "executing_sources",
            "phaseLabel": "Executing sources",
            "counts": {
                "sourceCount": 12,
                "resolvedSources": 3,
                "failedSources": 1,
                "outputCount": 42,
            },
        },
        "summary": {"sourceCount": 12, "failedSources": 9, "outputCount": 999},
        "workItems": [
            {"id": "live_broken", "name": "Live broken provider", "status": "error"},
        ],
    }

    summary_handler = FakeHandler()
    assert (
        handle_fetch_report_routes(
            summary_handler,
            api=api,
            path="/ops/fetch-report",
            query={"view": ["summary"]},
        )
        is True
    )
    summary_payload = summary_handler.sent[-1]["payload"]
    assert summary_payload["live"] is True
    assert summary_payload["runId"] == "fetch_live"
    assert summary_payload["summary"]["failedSources"] == 1
    assert summary_payload["summary"]["keptCount"] == 42

    live_handler = FakeHandler()
    assert (
        handle_fetch_report_routes(
            live_handler,
            api=api,
            path="/ops/fetch-report",
            query={"view": ["live"]},
        )
        is True
    )
    live_payload = live_handler.sent[-1]["payload"]
    assert live_payload["live"] is True
    assert live_payload["runId"] == "fetch_live"
    assert live_payload["sources"][0]["name"] == "Live broken provider"
