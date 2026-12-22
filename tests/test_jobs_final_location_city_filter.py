from __future__ import annotations

from typing import Any

from src.jobs.pipeline_finalize import _apply_final_location_quality_guardrail


def test_final_location_quality_guardrail_cleans_dropdown_pollution_from_locations() -> None:
    rows = [
        {
            "title": "Technical Artist",
            "company": "Example Games",
            "city": "Development",
            "country": "Unknown",
            "locations": [
                {"city": "sqs", "country": "Unknown"},
                {"city": "McLean", "country": "US"},
                {"city": "Tokyo or Fukuoka", "country": "Japan"},
                {"city": "New York or London", "country": "US"},
                {"city": "For all applicants", "country": ""},
            ],
            "locationSummary": "sqs | For all applicants | McLean, US",
            "source": "static_source::static:listing_url:https://example.com/careers",
            "jobLink": "https://example.com/jobs/1",
        }
    ]

    report = _apply_final_location_quality_guardrail(rows)

    assert rows[0]["city"] == "McLean"
    assert rows[0]["country"] == "US"
    assert rows[0]["locations"] == [
        {"city": "McLean", "country": "US"},
        {"city": "Tokyo", "country": "JP"},
        {"city": "Fukuoka", "country": "JP"},
        {"city": "", "country": "US"},
    ]
    assert rows[0]["locationSummary"] == "McLean, US | Tokyo, JP | Fukuoka, JP | US"
    assert report["fieldCounts"]["city"] == 1
    assert report["fieldCounts"]["country"] == 1
    assert report["fieldCounts"]["locations.city"] == 5
    assert report["fieldCounts"]["locationSummary"] == 1
    assert _apply_final_location_quality_guardrail(rows)["invalidLocationFieldCount"] == 0


def test_final_location_guardrail_keeps_allowed_city_tokens_from_country_names() -> None:
    rows: list[dict[str, Any]] = [
        {
            "title": "Game Engineer",
            "company": "Studio",
            "city": "Singapore",
            "country": "SG",
            "locations": [{"city": "Singapore", "country": "SG"}],
            "locationSummary": "Singapore, SG",
            "jobLink": "https://example.com/jobs/singapore",
        }
    ]

    _apply_final_location_quality_guardrail(rows)

    assert rows[0]["city"] == "Singapore"
    assert rows[0]["country"] == "SG"
    assert rows[0]["locations"] == [{"city": "Singapore", "country": "SG"}]
    assert rows[0]["locationSummary"] == "Singapore, SG"


def test_final_location_guardrail_cleans_site_text_and_invalid_country_codes() -> None:
    rows: list[dict[str, Any]] = [
        {
            "title": "Environment Artist",
            "company": "Example Games",
            "city": "width",
            "country": "UI",
            "locations": [
                {"city": "Dream Harvest Games — Brighton", "country": "IF"},
                {"city": "Frankfurt am Main", "country": "DE"},
                {"city": "Balneário Camboriú", "country": "BR"},
                {"city": "Jakarta Selatan", "country": "ID"},
            ],
            "locationSummary": "Dream Harvest Games — Brighton, IF",
        },
        {
            "title": "3D Artist",
            "company": "Example Games",
            "city": "но вы всегда можете отправить резюме",
            "country": "HR",
            "locationSummary": "но вы всегда можете отправить резюме, HR",
        },
        {
            "title": "Technical Artist",
            "company": "Example Games",
            "city": "Montreal – Canada",
            "country": "BY",
            "locationSummary": "Montreal – Canada, BY",
        },
    ]

    report = _apply_final_location_quality_guardrail(rows)

    assert rows[0]["city"] == "Frankfurt am Main"
    assert rows[0]["country"] == "DE"
    assert rows[0]["locations"] == [
        {"city": "Frankfurt am Main", "country": "DE"},
        {"city": "Balneário Camboriú", "country": "BR"},
        {"city": "Jakarta Selatan", "country": "ID"},
    ]
    assert rows[0]["locationSummary"] == (
        "Frankfurt am Main, DE | Balneário Camboriú, BR | Jakarta Selatan, ID"
    )
    assert rows[1]["city"] == ""
    assert rows[1]["country"] == "HR"
    assert rows[1]["locationSummary"] == "HR"
    assert rows[2]["city"] == "Montreal"
    assert rows[2]["country"] == "CA"
    assert rows[2]["locationSummary"] == "Montreal, CA"
    assert report["reasonCounts"]["invalid_country_code"] == 2
    assert report["reasonCounts"]["prose_bleed"] == 1
    assert report["reasonCounts"]["cleaned_city"] == 6

    second = _apply_final_location_quality_guardrail(rows)
    assert second["invalidLocationFieldCount"] == 0


def test_final_location_guardrail_normalizes_valid_places_without_locations_list() -> None:
    rows = [
        {
            "title": "Technical Artist",
            "company": "Example Games",
            "city": value,
            "country": "",
            "locationSummary": value,
        }
        for value in (
            "Frankfurt am Main, DE",
            "Balneário Camboriú",
            "Jakarta Selatan",
            "British Columbia",
            "Montreal – Canada",
            "Port St. Lucie, US",
            "Truth or Consequences",
        )
    ]
    report = _apply_final_location_quality_guardrail(rows)
    assert report["invalidLocationFieldCount"] == 15
    assert [(row["city"], row["country"]) for row in rows] == [
        ("Frankfurt am Main", "DE"),
        ("Balneário Camboriú", "BR"),
        ("Jakarta Selatan", "ID"),
        ("British Columbia", "CA"),
        ("Montreal", "CA"),
        ("Port St. Lucie", "US"),
        ("Truth or Consequences", "US"),
    ]
    assert [row["locationSummary"] for row in rows] == [
        "Frankfurt am Main, DE",
        "Balneário Camboriú, BR",
        "Jakarta Selatan, ID",
        "British Columbia, CA",
        "Montreal, CA",
        "Port St. Lucie, US",
        "Truth or Consequences, US",
    ]
    assert _apply_final_location_quality_guardrail(rows)["invalidLocationFieldCount"] == 0
