"""Pipeline fetch warning splits hard errors, zero-kept and skipped counts."""

from __future__ import annotations

from tests.helpers.pipeline_service_factory import make_pipeline_service


def test_fetch_failure_warning_reports_split_counts() -> None:
    service = make_pipeline_service()
    report = {
        "summary": {
            "sourceCount": 10,
            "failedSources": 2,
            "hardFailedSources": 1,
            "zeroJobsKeptSources": 2,
            "skippedOrExcludedSources": 3,
        }
    }

    warning = service._fetch_failure_warning(report)

    assert warning is not None
    assert warning["kind"] == "fetch_sources_failed"
    assert warning["failedSources"] == 2
    assert warning["hardFailedSources"] == 1
    assert warning["zeroJobsKeptSources"] == 2
    assert warning["skippedOrExcludedSources"] == 3
    assert warning["sourceCount"] == 10
    assert warning["threshold"] == 3
    assert warning["message"] == (
        "1 of 10 sources had hard errors during fetch; 2 sources kept zero jobs; "
        "3 skipped or excluded."
    )
