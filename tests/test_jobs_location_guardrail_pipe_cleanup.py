from __future__ import annotations

from typing import Any

import pytest

from src.jobs.adapters.parsers.location import parse_generic_location_fields
from src.jobs.pipeline_finalize import _apply_final_location_quality_guardrail


def _row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "title": "Technical Artist",
        "company": "Example Studio",
        "city": "",
        "country": "",
        "locations": [],
        "locationSummary": "",
        "workType": "Onsite",
        "source": "static_source::example",
        "jobLink": "https://example.com/jobs/1",
    }
    row.update(overrides)
    return row


def test_pipe_duplicates_keep_the_first_clean_pair() -> None:
    rows = [
        _row(
            city="København, DK | Copenhagen, DK",
            country="DK",
            locations=[{"city": "København, DK | Copenhagen, DK", "country": "DK"}],
            locationSummary="København, DK | Copenhagen, DK",
        ),
        _row(
            city="Wrocław, PL | Wrocław, Poland",
            country="PL",
            locations=[{"city": "Wrocław, PL | Wrocław, Poland", "country": "PL"}],
            locationSummary="Wrocław, PL | Wrocław, Poland",
        ),
    ]

    _apply_final_location_quality_guardrail(rows)

    assert (rows[0]["city"], rows[0]["country"]) == ("København", "DK")
    assert rows[0]["locations"] == [{"city": "København", "country": "DK"}]
    assert rows[0]["locationSummary"] == "København, DK"
    assert (rows[1]["city"], rows[1]["country"]) == ("Wrocław", "PL")
    assert rows[1]["locations"] == [{"city": "Wrocław", "country": "PL"}]
    assert rows[1]["locationSummary"] == "Wrocław, PL"


def test_live_shape_pipe_summaries_collapse_duplicate_location_entries() -> None:
    rows = [
        _row(
            city="København",
            country="DK",
            locations=[
                {"city": "København", "country": "DK"},
                {"city": "Copenhagen", "country": "DK"},
            ],
            locationSummary="København, DK | Copenhagen, DK",
        ),
        _row(
            city="Wrocław",
            country="PL",
            locations=[
                {"city": "Wrocław", "country": "PL"},
                {"city": "Wrocław", "country": "Poland"},
            ],
            locationSummary="Wrocław, PL | Wrocław, Poland",
        ),
    ]

    _apply_final_location_quality_guardrail(rows)

    assert rows[0]["locations"] == [{"city": "København", "country": "DK"}]
    assert rows[0]["locationSummary"] == "København, DK"
    assert rows[1]["locations"] == [{"city": "Wrocław", "country": "PL"}]
    assert rows[1]["locationSummary"] == "Wrocław, PL"


def test_non_place_pipe_fragment_is_rejected_and_clean_fragment_is_kept() -> None:
    rows = [
        _row(
            city="related fields (VC | Singapore-Guoco Midtown",
            locationSummary="related fields (VC | Singapore-Guoco Midtown",
        ),
        _row(
            city="related fields (VC",
            locationSummary="related fields (VC",
            locations=[{"city": "related fields (VC", "country": ""}],
        ),
    ]

    report = _apply_final_location_quality_guardrail(rows)

    assert rows[0]["city"] == "Singapore-Guoco Midtown"
    assert rows[0]["country"] == ""
    assert rows[0]["locationSummary"] == "Singapore-Guoco Midtown"
    assert rows[1]["city"] == ""
    assert rows[1]["country"] == ""
    assert rows[1]["locations"] == []
    assert rows[1]["locationSummary"] == ""
    assert report["invalidLocationFieldCount"] > 0


@pytest.mark.parametrize(
    ("row", "expected_city", "expected_country", "expected_summary"),
    [
        (
            _row(
                city="London",
                country="UK",
                locations=[{"city": "London", "country": "UK"}],
                locationSummary="London, UK",
            ),
            "London",
            "GB",
            "London, GB",
        ),
        (
            _row(
                city="Guildford, UK",
                locationSummary="Guildford, UK",
            ),
            "Guildford",
            "GB",
            "Guildford, GB",
        ),
        (
            _row(
                city="Guildford",
                country="United Kingdom",
                locations=[{"city": "Guildford", "country": "United Kingdom"}],
                locationSummary="Guildford, United Kingdom",
            ),
            "Guildford",
            "GB",
            "Guildford, GB",
        ),
    ],
)
def test_country_code_uk_is_normalized_to_gb(
    row: dict[str, Any],
    expected_city: str,
    expected_country: str,
    expected_summary: str,
) -> None:
    rows = [row]

    _apply_final_location_quality_guardrail(rows)

    assert rows[0]["city"] == expected_city
    assert rows[0]["country"] == expected_country
    assert rows[0]["locationSummary"] == expected_summary
    if "locations" in rows[0] and rows[0]["locations"]:
        assert all(item["country"] == "GB" for item in rows[0]["locations"])


def test_location_parser_normalizes_uk_country_code_to_gb() -> None:
    assert parse_generic_location_fields("London, UK") == ("London", "GB", "")
    assert parse_generic_location_fields("Guildford, United Kingdom") == ("Guildford", "GB", "")
