from __future__ import annotations

import pytest

from src.jobs.adapters.parsers import normalize_location_details
from src.jobs.adapters.parsers.location import parse_generic_location_fields
from src.jobs.country_contract import country_name_to_code
from src.jobs.normalizers import COUNTRY_NAME_TO_CODE, normalize_country
from src.jobs.text_utils import (
    _country_contract_names,
    load_country_acceptance_contract,
    looks_like_country_token,
    sanitize_country_text,
)


@pytest.mark.parametrize(
    "value, expected",
    [
        ("WA", "US"),
        ("TX", "US"),
        ("AZ", "AZ"),
        ("FL", "US"),
        ("NY", "US"),
        ("PA", "PA"),
        ("NJ", "US"),
        ("CA", "CA"),
        ("CO", "CO"),
        ("GA", "GA"),
        ("IL", "IL"),
        ("IN", "IN"),
        ("ID", "ID"),
        ("AL", "AL"),
        ("MD", "MD"),
        ("MA", "MA"),
        ("MT", "MT"),
        ("ME", "ME"),
        ("NE", "NE"),
        ("TN", "TN"),
        ("VA", "VA"),
        ("NC", "NC"),
        ("SC", "SC"),
    ],
)
def test_normalize_country_maps_non_iso_us_states_only(value: str, expected: str) -> None:
    assert normalize_country(value) == expected


@pytest.mark.parametrize(
    "value",
    [
        "東京",
        "首頁",
        "企画",
        "給与",
        "時給",
        "または",
        "또는",
        "搜索",
        "日吉",
        "大阪",
    ],
)
def test_normalize_country_maps_non_latin_garbage_to_blank(value: str) -> None:
    assert normalize_country(value) == ""


@pytest.mark.parametrize(
    "value",
    [
        "Türkiye",
        "Côte d'Ivoire",
        "MX",
        "MY",
        "TR",
        "HK",
        "US",
        "GB",
    ],
)
def test_normalize_country_keeps_real_country_values(value: str) -> None:
    assert (
        normalize_country(value) == value
        if len(value) == 2
        else normalize_country(value) in {"TR", "CI"}
    )


def test_normalize_country_normalizes_uk_alias_to_gb() -> None:
    assert normalize_country("UK") == "GB"
    assert normalize_country("uk") == "GB"


def test_normalize_country_treats_remote_as_missing_not_a_country() -> None:
    assert normalize_country("Remote") == ""


def test_country_codes_that_are_also_territories_round_trip() -> None:
    assert normalize_country("MS") == "MS"
    assert normalize_country("NA") == "NA"
    assert sanitize_country_text("MS") == ("MS", "")
    assert sanitize_country_text("NA") == ("NA", "")
    assert sanitize_country_text("na") == ("", "")
    assert sanitize_country_text("N/A") == ("", "")


def test_location_parser_keeps_uppercase_na_country_code() -> None:
    assert parse_generic_location_fields("NA") == ("", "NA", "")
    assert normalize_location_details("NA") == {
        "city": "",
        "country": "NA",
        "locations": [],
        "locationSummary": "",
    }
    assert normalize_location_details({"country": "NA"})["country"] == "NA"
    assert parse_generic_location_fields("na") == ("", "", "")
    assert parse_generic_location_fields("N/A") == ("", "", "")


@pytest.mark.parametrize(
    ("value", "expected_city", "expected_country"),
    [
        ("MS", "", "MS"),
        ("Jackson, MS", "Jackson", "US"),
        ("Jackson, MS, United States", "Jackson", "US"),
    ],
)
def test_location_parser_handles_ms_state_and_country(
    value: str, expected_city: str, expected_country: str
) -> None:
    assert parse_generic_location_fields(value) == (expected_city, expected_country, "")
    details = normalize_location_details(value)
    assert (details["city"], details["country"]) == (expected_city, expected_country)
    if expected_city:
        assert details["locations"] == [{"city": expected_city, "country": expected_country}]
        assert details["locationSummary"] == f"{expected_city}, {expected_country}"
    else:
        assert details["locations"] == []
        assert details["locationSummary"] == ""


@pytest.mark.parametrize(
    ("value", "expected_city", "expected_country"),
    [
        ("British Columbia, CA", "British Columbia", "CA"),
        ("Ontario, CA", "Ontario", "CA"),
    ],
)
def test_location_parser_keeps_canadian_province_with_colliding_ca_code(
    value: str, expected_city: str, expected_country: str
) -> None:
    assert parse_generic_location_fields(value) == (expected_city, expected_country, "")


def test_location_parser_keeps_montserrat_row_country_ms() -> None:
    row = {
        "title": "Game Developer",
        "company": "Montserrat Games",
        "city": "Brades",
        "country": "MS",
    }
    details = normalize_location_details(row)
    assert details["city"] == "Brades"
    assert details["country"] == "MS"
    assert details["locations"] == [{"city": "Brades", "country": "MS"}]
    assert details["locationSummary"] == "Brades, MS"
    assert normalize_location_details({"country": "MS"})["country"] == "MS"


@pytest.mark.parametrize(
    "value",
    [
        "東京",
        "首頁",
        "企画",
        "給与",
        "時給",
        "または",
        "또는",
        "搜索",
        "日吉",
        "大阪",
    ],
)
def test_sanitize_country_text_rejects_non_latin_garbage(value: str) -> None:
    sanitized, reason = sanitize_country_text(value)
    assert sanitized == ""
    assert reason == "invalid_country_semantic_noise"


# `countryNameByCode` is the contract's second canonical label list. Ten of its
# names never appeared in acceptedExactLabels, so nothing resolved them and
# sanitize_country_text rejected territories the contract itself lists.
CONTRACT_NAME_ONLY_LABELS = [
    "Anguilla",
    "Bermuda",
    "European Union",
    "Gibraltar",
    "Greenland",
    "Hong Kong",
    "Isle of Man",
    "Macau",
    "Montserrat",
    "Puerto Rico",
]
CONTRACT_NAME_ONLY_CODES = {
    "Anguilla": "AI",
    "Bermuda": "BM",
    "European Union": "EU",
    "Gibraltar": "GI",
    "Greenland": "GL",
    "Hong Kong": "HK",
    "Isle of Man": "IM",
    "Macau": "MO",
    "Montserrat": "MS",
    "Puerto Rico": "PR",
}


@pytest.mark.parametrize("value", CONTRACT_NAME_ONLY_LABELS)
def test_contract_country_names_are_accepted_as_canonical_codes(value: str) -> None:
    sanitized, reason = sanitize_country_text(value)
    assert reason == "", f"{value!r} is listed in countryNameByCode but was rejected"
    assert sanitized == CONTRACT_NAME_ONLY_CODES[value]


@pytest.mark.parametrize("value", CONTRACT_NAME_ONLY_LABELS)
def test_contract_country_names_do_not_reclassify_a_city(value: str) -> None:
    """Accepting a country label must not turn a same-named city into a country.

    ``normalize_location_details`` pins Greenland/Bermuda/Gibraltar/Hong Kong as a
    city whose country is inferred. That decision reads
    ``resolve_country_acceptance_value``, so folding the new names into
    ``exactLabelMap`` would have silently flipped all of them to country.
    """
    assert looks_like_country_token(value) is False


@pytest.mark.parametrize("value", ["Bermuda", "Gibraltar", "Greenland", "Hong Kong", "Isle of Man"])
def test_same_named_cities_still_resolve_to_a_country(value: str) -> None:
    details = normalize_location_details(value)
    assert details["city"] == value
    assert details["country"], "a same-named city must still infer its country"


def test_country_name_map_never_overrides_an_accepted_label() -> None:
    """The new names must not leak into the map city/country disambiguation reads."""
    accepted = load_country_acceptance_contract()["exactLabelMap"]
    contract_names = _country_contract_names()
    for value in CONTRACT_NAME_ONLY_LABELS:
        token = "".join(ch for ch in value.lower() if ch.isalnum())
        assert token not in accepted, f"{value!r} must stay out of exactLabelMap"
        assert token in contract_names


def test_ambiguous_country_name_is_skipped_rather_than_guessed() -> None:
    """The contract claims 'United Kingdom' for both GB and UK.

    ``country_name_to_code`` skips an ambiguous name instead of letting dict order
    decide, so the explicit GB entry in COUNTRY_NAME_TO_CODE is what remains.
    """
    derived = country_name_to_code(
        {"countryNameByCode": {"GB": "United Kingdom", "UK": "United Kingdom", "PL": "Poland"}}
    )
    assert derived == {"poland": "PL"}
    assert COUNTRY_NAME_TO_CODE["united kingdom"] == "GB"


@pytest.mark.parametrize(
    "value, expected",
    [
        ("Japan", "JP"),
        ("Canada", "CA"),
        ("Germany", "DE"),
        ("United Kingdom", "GB"),
        ("UK", "GB"),
        ("Türkiye", "TR"),
        ("Côte d'Ivoire", "CI"),
        ("South Korea", "KR"),
        ("England", "England"),
        ("United Arab Emirates", "United Arab Emirates"),
        ("", ""),
        ("Remote", ""),
    ],
)
def test_normalize_country_uses_contract_codes_and_preserves_other_labels(
    value: str, expected: str
) -> None:
    assert normalize_country(value) == expected
    sanitized, reason = sanitize_country_text(value)
    assert reason == ""
    if expected:
        assert sanitized == expected
    else:
        assert sanitized == ""


def test_location_parser_does_not_decode_url_fragment_as_compact_slug() -> None:
    url = "https://example.com/jobs/US-California-Palo-Alto"
    assert parse_generic_location_fields(url) == ("", "", "")


@pytest.mark.parametrize(
    ("slug", "expected_length", "expected_separators"),
    [
        ("US-" + "A" * 195 + "-X", 200, 2),
        ("-".join(["Ca"] * 13), 38, 12),
    ],
)
def test_compact_slug_caps_keep_raw_location(
    slug: str, expected_length: int, expected_separators: int
) -> None:
    assert len(slug) == expected_length
    assert slug.count("-") + slug.count("_") == expected_separators
    assert parse_generic_location_fields(slug) == (slug, "", "")
    details = normalize_location_details(slug)
    assert details["city"] == slug
    assert details["country"] == ""
    assert details["locations"] == [{"city": slug, "country": ""}]
    assert details["locationSummary"] == slug


def test_compact_slug_under_caps_still_parses_workday_location() -> None:
    assert parse_generic_location_fields("US-California-Palo Alto") == ("Palo Alto", "US", "")
