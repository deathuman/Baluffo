from __future__ import annotations

import pytest

from src.jobs.adapters.parsers.location import (
    normalize_location_details,
    parse_generic_location_fields,
)
from src.jobs.text_utils import (
    classify_city_filter_rejection,
    get_city_filter_option_values,
    invalid_location_reason,
    sanitize_location_text,
)
from tests.helpers.job_fixtures import _fixture_json


@pytest.mark.parametrize(
    "value",
    [
        "00:00",
        "1fr);",
        "sqs",
        "box",
        "Accounting",
        "Android",
        "Announcement",
        "Development",
        "Operations",
        "Everything",
        "For all applicants",
        "Europe",
        "S.F. or North America",
        "UK or GMT ± 2",
    ],
)
def test_appdata_city_dropdown_pollutants_are_not_filter_eligible(value: str) -> None:
    assert classify_city_filter_rejection(value)


@pytest.mark.parametrize(
    "value",
    [
        "McLean",
        "Newport News",
        "Ciudad Juárez",
        "Thành phố Thủ Dầu Một",
        "Tweed Heads",
        "McKinney",
        "6th of October City",
        "St. Louis",
    ],
)
def test_appdata_city_false_positives_remain_filter_eligible(value: str) -> None:
    assert classify_city_filter_rejection(value) == ""


def test_city_filter_allowed_tokens_stay_valid_city_values() -> None:
    for value in ("Singapore", "McLean", "Newport News", "Brighton and Hove"):
        assert invalid_location_reason(value, field_name="city") == ""
        assert sanitize_location_text(value, field_name="city") == (value, "")
    assert sanitize_location_text("Japan", field_name="city") == (
        "",
        "invalid_city_semantic_noise",
    )


def test_parse_keeps_city_state_name_when_country_is_explicit() -> None:
    assert parse_generic_location_fields("Singapore, SG") == ("Singapore", "SG", "")
    details = normalize_location_details([{"city": "Singapore", "country": "SG"}])
    assert details["city"] == "Singapore"
    assert details["country"] == "SG"
    assert details["locations"] == [{"city": "Singapore", "country": "SG"}]
    assert details["locationSummary"] == "Singapore, SG"
    assert parse_generic_location_fields("Japan, JP") == ("", "JP", "")


def test_city_filter_compound_values_split_only_with_matching_country_hints() -> None:
    assert classify_city_filter_rejection("Tokyo or Fukuoka") == "compound_non_city"
    assert get_city_filter_option_values("Tokyo or Fukuoka", "Japan") == ["Tokyo", "Fukuoka"]
    assert get_city_filter_option_values("Tokyo or Fukuoka", "") == []
    assert get_city_filter_option_values("New York or London", "US") == []
    assert get_city_filter_option_values("S.F. or North America", "") == []


def test_normalize_location_details_splits_same_country_compound_city() -> None:
    details = normalize_location_details("Tokyo or Fukuoka, Japan")
    assert details["city"] == "Tokyo"
    assert details["country"] == "JP"
    assert details["locations"] == _fixture_json(
        "inline/jobs/adapters/parsers/test_location_city_filter_89.json"
    )
    assert details["locationSummary"] == "Tokyo, JP | Fukuoka, JP"


def test_normalize_location_details_keeps_remote_qualifier_out_of_city_and_country() -> None:
    details = normalize_location_details({"addressLocality": "Remote", "addressCountry": "US"})

    assert details["city"] == ""
    assert details["country"] == "US"
    assert details["locations"] == []
    assert details["locationSummary"] == "Remote, US"


@pytest.mark.parametrize(
    ("value", "expected_country"),
    [("New York or London, US", "US"), ("S.F. or North America", "")],
)
def test_normalize_location_details_drops_unsafe_compound_city_values(
    value: str, expected_country: str
) -> None:
    details = normalize_location_details(value)
    assert details["city"] == ""
    assert details["country"] == expected_country
    assert details["locations"] == []
    assert details["locationSummary"] == ""
