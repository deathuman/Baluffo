"""Reporting outcome tests for honest zero, dead listing and outcome split."""

from __future__ import annotations

from typing import Any

from src.jobs.common.contracts_source_reports import normalize_source_report_row
from src.jobs.pipeline_source_results import _classify_report_outcome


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
