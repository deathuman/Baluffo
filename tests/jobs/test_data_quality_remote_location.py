from __future__ import annotations

from typing import Any

from src.jobs.data_quality_check import evaluate_published_rows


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


def test_remote_only_location_rows_do_not_count_as_blank_country() -> None:
    remote_rows = [
        _row(
            city="",
            country="",
            locationSummary=value,
            locations=[],
            company=f"Studio Remote {index}",
            jobLink=f"https://example.test/remote/{index}",
        )
        for index, value in enumerate(("Remote", "remote", "  REMOTE  "))
    ]

    result = evaluate_published_rows(remote_rows)

    assert result["totalRows"] == 3
    assert result["counts"]["blankCountry"] == 0
    assert result["counts"]["emptyLocationSummary"] == 0
    assert result["status"] == "clean"


def test_non_remote_location_text_without_country_still_counts_as_blank_country() -> None:
    values = ("Remote (EU)", "Remote, Canada", "EMEA", "Berlin")
    rows = [
        _row(
            city="",
            country="",
            locationSummary=value,
            locations=[],
            company=f"Studio Text {index}",
            jobLink=f"https://example.test/text/{index}",
        )
        for index, value in enumerate(values)
    ]

    result = evaluate_published_rows(rows)

    assert result["totalRows"] == 4
    assert result["counts"]["blankCountry"] == 4


def test_remote_location_rule_keeps_rows_with_a_country_unchanged() -> None:
    rows = [
        _row(city="", country="Canada", locationSummary="Remote", locations=[]),
        _row(
            city="",
            country="Unknown",
            locationSummary="remote",
            locations=[],
            company="Studio Unknown",
            jobLink="https://example.test/unknown",
        ),
    ]

    result = evaluate_published_rows(rows)

    assert result["counts"]["blankCountry"] == 0
    assert result["counts"]["unknownCountry"] == 1
    assert result["examples"]["unknownCountry"][0]["company"] == "Studio Unknown"
