from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from src.jobs.data_quality_check import (
    DATA_QUALITY_ISSUE_KEYS,
    DATA_QUALITY_LATEST_FILENAME,
    DATA_QUALITY_MAX_EXAMPLES,
    check_published_jobs_feed,
    evaluate_published_rows,
    failed_data_quality_result,
    partial_data_quality_result,
)
from src.pipeline_io import write_pipeline_rows_sidecar


def _row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "title": "Gameplay Engineer",
        "company": "Acme Games",
        "city": "Berlin",
        "country": "Germany",
        "locationSummary": "Berlin, Germany",
        "locations": [{"city": "Berlin", "country": "Germany"}],
        "jobLink": "https://example.test/jobs/1",
    }
    row.update(overrides)
    return row


def _clean_rows(count: int) -> list[dict[str, Any]]:
    return [
        _row(
            title=f"Gameplay Engineer {index}",
            company=f"Studio {index}",
            jobLink=f"https://example.test/jobs/{index}",
        )
        for index in range(count)
    ]


def test_clean_data_passes() -> None:
    result = evaluate_published_rows(_clean_rows(4), checked_at="2026-12-18T10:00:00+00:00")

    assert result["status"] == "clean"
    assert result["statusReason"] == "all checked data quality rules passed"
    assert result["totalRows"] == 4
    assert result["emptyFeed"] is False
    assert result["errorCode"] == ""
    assert result["error"] == ""
    assert result["counts"] == {key: 0 for key in DATA_QUALITY_ISSUE_KEYS}
    assert result["percentages"] == {key: 0.0 for key in DATA_QUALITY_ISSUE_KEYS}
    assert result["examples"] == {key: [] for key in DATA_QUALITY_ISSUE_KEYS}
    assert result["thresholds"]["badSeverePercent"] == 5.0
    assert result["thresholds"]["badMetadataPercent"] == 25.0


def test_each_junk_class_is_counted_with_percentages_and_examples() -> None:
    rows = [
        _row(title="Privacy Policy", company="Studio 1"),
        _row(city="privacy policy", company="Studio 2", jobLink="https://example.test/jobs/2"),
        _row(
            locationSummary="This is an amazing place to work",
            company="Studio 3",
            jobLink="https://example.test/jobs/3",
        ),
        _row(company="boards.greenhouse.io", jobLink="https://example.test/jobs/4"),
        _row(country="", company="Studio 5", jobLink="https://example.test/jobs/5"),
        _row(
            locationSummary="",
            locations=[],
            company="Studio 6",
            jobLink="https://example.test/jobs/6",
        ),
        _row(country="Unknown", company="Studio 7", jobLink="https://example.test/jobs/7"),
        _row(title="Duplicate Role", company="Studio 8", jobLink="https://example.test/jobs/8"),
        _row(title="Duplicate Role", company="Studio 8", jobLink="https://example.test/jobs/9"),
    ]

    result = evaluate_published_rows(rows, checked_at="2026-12-18T10:00:00+00:00")

    assert result["totalRows"] == 9
    assert result["status"] == "bad"
    assert result["counts"] == {
        "nonJobTitles": 1,
        "junkLocations": 2,
        "hostnameCompanies": 1,
        "blankCountry": 1,
        "emptyLocationSummary": 1,
        "unknownCountry": 1,
        "duplicates": 1,
    }
    assert result["percentages"]["nonJobTitles"] == 11.11
    assert result["percentages"]["junkLocations"] == 22.22
    assert result["percentages"]["blankCountry"] == 11.11
    assert result["percentages"]["emptyLocationSummary"] == 11.11
    assert result["percentages"]["unknownCountry"] == 11.11
    assert result["percentages"]["duplicates"] == 11.11
    for key in DATA_QUALITY_ISSUE_KEYS:
        assert result["examples"][key]
        assert set(result["examples"][key][0]) == {"title", "company", "value"}
    assert result["examples"]["hostnameCompanies"][0]["company"] == "boards.greenhouse.io"
    assert result["examples"]["unknownCountry"][0]["value"] == "Unknown"


def test_hostname_company_detection_is_conservative() -> None:
    rows = [
        _row(company="careers.acme.com"),
        _row(company="www.acme.com", title="Level Designer", jobLink="https://example.test/jobs/2"),
        _row(company="Navina.ai", title="Technical Artist", jobLink="https://example.test/jobs/3"),
        _row(company="Acme Games", title="Producer", jobLink="https://example.test/jobs/4"),
    ]

    result = evaluate_published_rows(rows)

    assert result["counts"]["hostnameCompanies"] == 2
    flagged = {item["company"] for item in result["examples"]["hostnameCompanies"]}
    assert flagged == {"careers.acme.com", "www.acme.com"}


def test_known_real_city_frankfurt_is_not_flagged_as_junk() -> None:
    rows = [
        _row(
            city="Frankfurt am Main",
            locationSummary="Frankfurt am Main, Germany",
            locations=[{"city": "Frankfurt am Main", "country": "Germany"}],
        ),
        _row(
            title="Tools Engineer",
            company="Main Studio",
            city="Frankfurt am Main",
            locationSummary="Frankfurt am Main, DE",
            locations=[],
            jobLink="https://example.test/jobs/2",
        ),
    ]

    result = evaluate_published_rows(rows)

    assert result["status"] == "clean"
    assert result["counts"]["junkLocations"] == 0
    assert result["examples"]["junkLocations"] == []


def test_threshold_boundaries_produce_warnings_and_bad() -> None:
    # 1/21 = 4.76% is below the 5% severe threshold, so it is a warning.
    warning_rows = [_row(title="Privacy Policy")] + _clean_rows(20)
    warning = evaluate_published_rows(warning_rows)
    assert warning["status"] == "warnings"
    assert warning["percentages"]["nonJobTitles"] == 4.76

    # 1/20 = 5% reaches the severe bad threshold.
    severe_rows = [_row(title="Privacy Policy")] + _clean_rows(19)
    severe = evaluate_published_rows(severe_rows)
    assert severe["status"] == "bad"
    assert "5%" in severe["statusReason"]

    # 1/4 = 25% reaches the metadata bad threshold even with no severe issues.
    metadata_rows = [_row(country="", company="Studio 2")] + _clean_rows(3)
    metadata = evaluate_published_rows(metadata_rows)
    assert metadata["status"] == "bad"
    assert "25%" in metadata["statusReason"]


def test_examples_are_bounded_and_priority_is_deterministic() -> None:
    rows = [
        _row(title="View all jobs", company="Studio A"),
        _row(title="Cookies Policy", company="Studio B"),
        _row(title="Privacy Policy", company="Studio C"),
        _row(title="Terms of Service", company="Studio D"),
    ]

    first = evaluate_published_rows(rows)
    second = evaluate_published_rows(rows)

    assert len(first["examples"]["nonJobTitles"]) == DATA_QUALITY_MAX_EXAMPLES
    assert first["examples"] == second["examples"]
    assert all(item["title"] for item in first["examples"]["nonJobTitles"])


def test_empty_rows_are_warnings_and_preserve_zero_percentages() -> None:
    result = evaluate_published_rows([])

    assert result["status"] == "warnings"
    assert result["emptyFeed"] is True
    assert result["totalRows"] == 0
    assert result["errorCode"] == ""
    assert result["percentages"] == {key: 0.0 for key in DATA_QUALITY_ISSUE_KEYS}
    assert "empty" in result["statusReason"].lower()


def test_empty_feed_file_is_handled(tmp_path: Path) -> None:
    feed_path = tmp_path / "jobs-unified.json"
    feed_path.write_text("[]", encoding="utf-8")

    result = check_published_jobs_feed(
        feed_path, checked_at="2026-12-18T10:00:00+00:00", run_id="pipeline_empty"
    )

    assert result["status"] == "warnings"
    assert result["emptyFeed"] is True
    assert result["runId"] == "pipeline_empty"
    assert result["totalRows"] == 0
    assert result["errorCode"] == ""


def test_object_feed_wrapper_and_missing_file(tmp_path: Path) -> None:
    feed_path = tmp_path / "jobs-unified.json"
    feed_path.write_text(json.dumps({"jobs": [_row()]}), encoding="utf-8")

    wrapped = check_published_jobs_feed(feed_path, checked_at="2026-12-18T10:00:00+00:00")
    assert wrapped["status"] == "clean"
    assert wrapped["totalRows"] == 1

    missing_path = tmp_path / "missing-jobs.json"
    missing = check_published_jobs_feed(
        missing_path,
        checked_at="2026-12-18T10:00:00+00:00",
        run_id="pipeline_missing",
        source_task_type="pipeline",
    )
    assert missing["status"] == "failed"
    assert missing["errorCode"] == "feed_missing"
    assert "missing-jobs.json" in missing["error"]
    assert missing["thresholds"]["badSevereRatio"] == 0.05
    assert missing["examples"] == {key: [] for key in DATA_QUALITY_ISSUE_KEYS}


@pytest.mark.parametrize(
    ("content", "error_code"),
    [
        ("{not json", "feed_invalid"),
        (json.dumps({"unexpected": []}), "feed_invalid"),
    ],
)
def test_invalid_feed_file_is_failed(tmp_path: Path, content: str, error_code: str) -> None:
    feed_path = tmp_path / "jobs-unified.json"
    feed_path.write_text(content, encoding="utf-8")

    result = check_published_jobs_feed(
        feed_path, checked_at="2026-12-18T10:00:00+00:00", run_id="pipeline_bad"
    )

    assert result["status"] == "failed"
    assert result["errorCode"] == error_code
    assert result["error"]
    assert result["runId"] == "pipeline_bad"


def test_failed_result_has_the_complete_shape() -> None:
    result = failed_data_quality_result(
        checked_at="2026-12-18T10:00:00+00:00",
        run_id="pipeline_boom",
        source_task_type="pipeline",
        error_code="check_exception",
        error="boom",
    )

    assert result["status"] == "failed"
    assert result["statusReason"] == "boom"
    assert result["counts"] == {key: 0 for key in DATA_QUALITY_ISSUE_KEYS}
    assert result["examples"] == {key: [] for key in DATA_QUALITY_ISSUE_KEYS}
    assert result["partial"] is False
    assert DATA_QUALITY_LATEST_FILENAME == "jobs-data-quality-latest.json"


def test_partial_timeout_result_is_a_warning_with_counts() -> None:
    result = partial_data_quality_result(
        checked_at="2026-12-18T10:00:00+00:00",
        run_id="pipeline_slow",
        source_task_type="pipeline",
        counts={"junkLocations": 3, "duplicates": 2},
        processed_rows=4000,
        timeout_s=120.0,
    )

    assert result["status"] == "warnings"
    assert result["partial"] is True
    assert result["errorCode"] == "check_timeout"
    assert result["totalRows"] == 4000
    assert result["counts"]["junkLocations"] == 3
    assert result["counts"]["duplicates"] == 2
    assert result["counts"]["blankCountry"] == 0
    assert result["percentages"]["junkLocations"] == 0.07
    assert "partial" in result["statusReason"].lower()
    assert "120.0s" in result["statusReason"]


def test_live_scale_rows_evaluate_and_report_progress() -> None:
    total_rows = 39_573
    progress_calls: list[tuple[int, dict[str, int]]] = []

    def make_rows():
        for index in range(total_rows):
            yield _row(
                title=f"Gameplay Engineer {index}",
                company=f"Studio {index}",
                jobLink=f"https://example.test/jobs/{index}",
            )

    result = evaluate_published_rows(
        make_rows(),
        checked_at="2026-12-19T11:00:00+00:00",
        run_id="pipeline_live_scale",
        progress=lambda processed, counts: progress_calls.append((processed, counts)),
    )

    assert result["totalRows"] == total_rows
    assert result["status"] == "clean"
    assert result["partial"] is False
    assert progress_calls[-1][0] == total_rows
    assert len(progress_calls) >= 2
    assert progress_calls[-1][1] == result["counts"]


def test_fresh_rows_sidecar_streams_the_published_feed(tmp_path: Path) -> None:
    feed_path = tmp_path / "jobs-unified.json"
    feed_path.write_text(json.dumps([_row(company="Studio Feed")]), encoding="utf-8")
    sidecar_rows = [
        _row(
            company=f"Studio {index}",
            title=f"Role {index}",
            jobLink=f"https://example.test/{index}",
        )
        for index in range(3)
    ]
    write_pipeline_rows_sidecar(feed_path, sidecar_rows)
    progress_calls: list[int] = []

    result = check_published_jobs_feed(
        feed_path,
        checked_at="2026-12-19T11:00:00+00:00",
        run_id="pipeline_sidecar",
        progress=lambda processed, _counts: progress_calls.append(processed),
    )

    assert result["totalRows"] == 3
    assert result["status"] == "clean"
    assert progress_calls[-1] == 3
