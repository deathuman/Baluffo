"""Reporting outcome tests for honest zero, dead listing and outcome split."""

from __future__ import annotations

from typing import Any

from src.bridge.fetch_report_summary import compact_source_health_summary
from src.jobs.common.contracts_fetch_report import normalize_fetch_report_payload
from src.jobs.common.contracts_source_health import (
    derive_source_health,
    normalize_source_health_payload,
    source_outcome_split,
)
from src.jobs.common.contracts_source_reports import normalize_source_report_row
from src.jobs.pipeline_source_results import _classify_report_outcome
from src.jobs.reporting_summary import build_pipeline_summary


def _zero_report(**overrides: Any) -> dict[str, Any]:
    report: dict[str, Any] = {
        "name": "static_source::static:listing_url:https://empty.example/careers",
        "adapter": "static",
        "status": "ok",
        "fetchedCount": 0,
        "keptCount": 0,
        "error": "",
        "details": [],
    }
    report.update(overrides)
    return report


def test_detail_ok_zero_row_stays_ok() -> None:
    report = _zero_report(
        details=[
            {
                "status": "ok",
                "classification": "needs_review",
                "httpStatus": 200,
                "error": "",
            }
        ]
    )

    _classify_report_outcome(report=report)

    assert report["status"] == "ok"
    assert report["error"] == ""


def test_detail_excluded_304_row_stays_ok() -> None:
    report = _zero_report(
        details=[
            {
                "status": "excluded",
                "httpStatus": 304,
                "cacheDecisionReason": "not_modified_304",
                "error": "not_modified_304",
            }
        ]
    )

    _classify_report_outcome(report=report)

    assert report["status"] == "ok"
    assert report["error"] == ""


def test_top_level_304_row_stays_ok() -> None:
    report = _zero_report(httpStatus=304, cacheDecisionReason="not_modified_304")

    _classify_report_outcome(report=report)

    assert report["status"] == "ok"
    assert report["error"] == ""


def test_detail_error_zero_row_still_becomes_error() -> None:
    report = _zero_report(
        details=[
            {
                "status": "error",
                "classification": "dead_listing_page",
                "httpStatus": 200,
                "error": "dead listing page",
            }
        ]
    )

    _classify_report_outcome(report=report)

    assert report["status"] == "error"
    assert report["error"]
    assert report["failureBucket"] == "dead_listing_page"
    assert report["failureClass"] == "dead_listing_page"
    assert report["detailStatus"] == "error"


def test_multi_detail_304_plus_dead_listing_is_error_and_dead_listing() -> None:
    report = _zero_report(
        details=[
            {
                "status": "excluded",
                "httpStatus": 304,
                "cacheDecisionReason": "not_modified_304",
                "error": "not_modified_304",
            },
            {
                "status": "error",
                "classification": "dead_listing_page",
                "error": "dead listing page",
            },
        ]
    )

    _classify_report_outcome(report=report)

    assert report["status"] == "error"
    assert report["detailStatus"] == "error"
    assert report["failureBucket"] == "dead_listing_page"
    assert report["failureClass"] == "dead_listing_page"


def test_completed_report_normalization_recomputes_outcome_split() -> None:
    rows = [
        _zero_report(
            name="hard",
            status="error",
            detailStatus="error",
            failureClass="network",
            details=[{"status": "error", "error": "connection reset"}],
        ),
        _zero_report(
            name="zero",
            status="ok",
            detailStatus="ok",
            details=[{"status": "ok", "error": ""}],
        ),
        _zero_report(name="skipped", status="excluded", keptCount=0),
    ]
    normalized = normalize_fetch_report_payload(
        {
            "runId": "fetch_split",
            "status": "ok",
            "finishedAt": "2026-12-19T12:00:00Z",
            "summary": {
                "failedSources": 99,
                "hardFailedSources": 9,
                "retryableHardFailedSources": 9,
                "zeroJobsKeptSources": 9,
                "skippedOrExcludedSources": 9,
            },
            "sources": rows,
        }
    )
    summary = normalized["summary"]
    health = normalized["sourceHealth"]

    assert summary["hardFailedSources"] == health["hardFailedSources"] == 1
    assert summary["retryableHardFailedSources"] == health["retryableHardFailedSources"] == 1
    assert summary["zeroJobsKeptSources"] == health["zeroJobsKeptSources"] == 1
    assert summary["skippedOrExcludedSources"] == health["skippedOrExcludedSources"] == 1


def test_detail_status_is_carried_on_pipeline_and_normalized_rows() -> None:
    report = _zero_report(
        details=[
            {
                "status": "ok",
                "classification": "needs_review",
                "httpStatus": 200,
                "error": "",
            }
        ]
    )

    _classify_report_outcome(report=report)
    normalized = normalize_source_report_row(report)
    derived = normalize_source_report_row(
        {key: value for key, value in report.items() if key != "detailStatus"}
    )

    assert report["status"] == "ok"
    assert report["detailStatus"] == "ok"
    assert normalized["detailStatus"] == "ok"
    assert derived["detailStatus"] == "ok"


def test_outcome_split_matches_summary_source_health_and_compact_kpis() -> None:
    rows = [
        _zero_report(
            name="hard-error",
            status="error",
            keptCount=0,
            detailStatus="error",
            details=[{"status": "error", "error": "dead listing page"}],
        ),
        _zero_report(
            name="zero-kept",
            status="ok",
            keptCount=0,
            detailStatus="ok",
            details=[{"status": "ok", "error": ""}],
        ),
        _zero_report(
            name="skipped-cached",
            status="ok",
            keptCount=0,
            detailStatus="excluded",
            details=[{"status": "excluded", "httpStatus": 304}],
        ),
        _zero_report(name="skipped-top", status="excluded", keptCount=0),
        _zero_report(
            name="no-detail-zero",
            status="error",
            keptCount=0,
            adapter="oracle_hcm",
        ),
        _zero_report(
            name="healthy",
            status="ok",
            keptCount=3,
            detailStatus="ok",
            details=[{"status": "ok", "keptCount": 3}],
        ),
    ]

    summary = build_pipeline_summary(
        {},
        [],
        rows,
        canonical_count=3,
        preserved_previous=False,
        active_source_count=6,
        pending_source_count=0,
        newly_approved_since_last_run=0,
        json_bytes=0,
        light_json_bytes=0,
    )
    health = derive_source_health(rows)
    normalized_health = normalize_source_health_payload(health, rows)
    compact = compact_source_health_summary(normalized_health)

    expected = {
        "hardFailedSources": 1,
        "retryableHardFailedSources": 0,
        "zeroJobsKeptSources": 2,
        "skippedOrExcludedSources": 2,
    }
    assert source_outcome_split(rows) == expected
    for key, value in expected.items():
        assert summary[key] == value
        assert health[key] == value
        assert normalized_health[key] == value
        assert compact[key] == value
