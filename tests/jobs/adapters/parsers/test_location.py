import json
from pathlib import Path

import pytest

from src.jobs.adapters.location_rules import (
    _looks_like_country_token as rules_looks_like_country_token,
)
from src.jobs.adapters.location_rules import classify_city_garbage
from src.jobs.adapters.parsers.location import (
    _is_plausibly_location_candidate,
    normalize_location_details,
    parse_generic_location_fields,
    parse_greenhouse_location,
)
from src.jobs.adapters.parsers.location import (
    _looks_like_country_token as parser_looks_like_country_token,
)
from src.jobs.text_utils import sanitize_location_text

CORPUS_PATH = Path(__file__).resolve().parents[3] / "fixtures" / "city_regression_corpus.json"
CORPUS = json.loads(CORPUS_PATH.read_text(encoding="utf-8"))


@pytest.mark.parametrize(
    "entry",
    CORPUS["shouldReject"],
)
def test_is_plausibly_location_candidate_rejects_non_location_noise(entry: dict[str, str]) -> None:
    assert not _is_plausibly_location_candidate(entry["input"])


@pytest.mark.parametrize(
    "entry",
    CORPUS["shouldAccept"],
)
def test_is_plausibly_location_candidate_accepts_legitimate_location_candidates(
    entry: dict[str, str],
) -> None:
    assert _is_plausibly_location_candidate(entry["input"])


@pytest.mark.parametrize("entry", CORPUS["shouldAccept"])
def test_parse_generic_location_fields_keeps_legitimate_locations(entry: dict[str, str]) -> None:
    assert parse_generic_location_fields(entry["input"]) == (
        entry["expectedCity"],
        entry["expectedCountry"],
        entry["expectedWorkType"],
    )


@pytest.mark.parametrize(
    "entry",
    CORPUS["shouldAccept"],
)
def test_parse_greenhouse_location_matches_generic_location_parsing(entry: dict[str, str]) -> None:
    assert parse_greenhouse_location(entry["input"]) == (
        entry["expectedCity"],
        entry["expectedCountry"],
        entry["expectedWorkType"],
    )


@pytest.mark.parametrize(
    "value, expected",
    [
        ("UK", True),
        ("Great Britain", True),
        ("United States of America", True),
        ("Türkiye", True),
        ("Côte d'Ivoire", True),
        ("cdmx", False),
        ("California", True),
        ("zz", True),
        ("", False),
    ],
)
def test_country_token_detection_stays_shared_between_parser_and_location_rules(
    value: str,
    expected: bool,
) -> None:
    assert parser_looks_like_country_token(value) is expected
    assert rules_looks_like_country_token(value) is expected


@pytest.mark.parametrize(
    "value",
    [
        "EU & NA",
        "Vancouver, CA | CA",
        "Munich, DE | München, DE",
        "Warszawa | Warszawa, PL",
        "Montréal, CA | Montreal, CA",
        "144 million+ Downloads",
        "3 to UTC+1",
        "9mo",
        "All",
        "Inc.",
    ],
)
def test_region_descriptors_and_location_summaries_stay_out_of_city_garbage_audit(
    value: str,
) -> None:
    assert classify_city_garbage(value) == ""
    if value == "EU & NA":
        assert not _is_plausibly_location_candidate(value)
        assert parse_generic_location_fields(value) == ("", "EU & NA", "")


@pytest.mark.parametrize(
    "value",
    [
        "Any",
        "Apps for kids",
        "CET +- 4",
        "CET +- 2",
        "COME FLY WITH US",
        "Chief Human Resource Officer (CHRO)",
        "Come work with us!",
        "Chronos: Before the Ashes",
        "Community",
        "Contact",
        "Create amazing characters that are efficient",
        "Create",
        "Cybersecurity",
        "Culture & Values",
        "Data & Engineering",
        "Data & Research",
        "Department",
        "Departments",
        "Do Not Sell My Information",
        "Do Not Share My Personal",
        "EU & NA",
        "Endless Legend is a 4X turn",
        "Ensure brand message is consistent",
        "Entertain the world",
        "Filter by",
        "Filter roles by",
        "Filters",
        "Finance",
        "Finance & Accounting",
        "Find us on Facebook",
        "From Concept to Console: Meet Winslow",
        "Full",
        "Full or part",
        "Games FQA Warsaw",
        "HUMANKIND is a turn",
        "Head of IP Licensing BD",
        "Head of Recruiting",
        "Help create video scripts",
        "In this role",
        "Imprint",
        "Internal Tools & Player Insights",
        "Interviews",
        "Junior",
        "Join our crew",
        "Join the community",
        "Join us",
        "Legal",
        "Ltd. )",
        "Mastery social platforms: Facebook",
        "Office",
        "Organization",
        "People & Culture",
        "Senior Production Accountant (Feature) : 2026",
        "Sega of America",
        "Sign in",
        "Spontaneous application",
        "Startup Directory Founder Directory Launch YC",
        "Student",
        "Student & Recent Graduates",
        "Studio",
        "Studios",
        "Titan Quest II Announced",
        "To be clear",
        "To be considered",
        "UNAVAILABLE",
        "UK",
        "Web Build Purple Imp",
        "Work & Innovation",
        "144 million+ Downloads",
        "3 to UTC+1",
        "9mo",
        "All",
        "Inc.",
    ],
)
def test_exact_city_noise_outliers_are_blankened_by_the_city_sanitizer(value: str) -> None:
    sanitized, reason = sanitize_location_text(value, field_name="city")
    assert sanitized == ""
    assert reason == "invalid_city_semantic_noise"


@pytest.mark.parametrize(
    "value, expected_country",
    [
        ("EU & NA", "EU & NA"),
        ("UK", "UK"),
        ("Türkiye", "TR"),
        ("Côte d'Ivoire", "CI"),
    ],
)
def test_country_labels_are_promoted_from_city_fields(
    value: str,
    expected_country: str,
) -> None:
    assert sanitize_location_text(value, field_name="city") == ("", "invalid_city_semantic_noise")
    assert sanitize_location_text(value, field_name="country") == (expected_country, "")
    parsed_country = "GB" if expected_country == "UK" else expected_country
    assert parse_generic_location_fields(value) == ("", parsed_country, "")


def test_normalize_location_details_deduplicates_bilingual_location_variants() -> None:
    details = normalize_location_details(
        [
            "Munich, DE | München, DE",
            "Vancouver, CA | CA",
            "Warszawa | Warszawa, PL",
            "Montréal, CA | Montreal, CA",
        ]
    )
    assert details["locations"] == [
        {"city": "Munich", "country": "DE"},
        {"city": "Vancouver", "country": "CA"},
        {"city": "Warszawa", "country": "PL"},
        {"city": "Montréal", "country": "CA"},
    ]
    assert details["locationSummary"] == (
        "Munich, DE | Vancouver, CA | Warszawa, PL | Montréal, CA"
    )


def test_normalize_location_details_deduplicates_countryless_same_city_after_country() -> None:
    details = normalize_location_details(
        [
            {"city": "Vancouver", "country": "CA"},
            {"city": "Vancouver", "country": ""},
        ]
    )

    assert details["locations"] == [{"city": "Vancouver", "country": "CA"}]
    assert details["locationSummary"] == "Vancouver, CA"


def test_normalize_location_details_rejects_illustrator_role_token() -> None:
    assert parse_generic_location_fields("Illustrator") == ("", "", "")

    details = normalize_location_details(
        [
            {"city": "Illustrator", "country": ""},
            {"city": "Salem", "country": "US"},
        ]
    )

    assert details["locations"] == [{"city": "Salem", "country": "US"}]
    assert details["locationSummary"] == "Salem, US"


@pytest.mark.parametrize(
    "value, expected_city, expected_country",
    [
        ("Quebec", "Quebec", "CA"),
        ("Québec", "Québec", "CA"),
        ("Barcelona", "Barcelona", "ES"),
        ("San Francisco Bay Area", "San Francisco Bay Area", "US"),
        ("Hong Kong", "Hong Kong", "HK"),
        ("Singapore", "Singapore", "SG"),
        ("Istanbul", "Istanbul", "TR"),
        ("İstanbul", "İstanbul", "TR"),
        ("Sydney", "Sydney", "AU"),
        ("Riyadh", "Riyadh", "SA"),
        ("Nicosia", "Nicosia", "CY"),
        ("Ankara", "Ankara", "TR"),
        ("Helsinki", "Helsinki", "FI"),
        ("Lviv", "Lviv", "UA"),
        ("Edinburgh", "Edinburgh", "GB"),
        ("Toronto", "Toronto", "CA"),
        ("Kuala Lumpur", "Kuala Lumpur", "MY"),
        ("Shanghai", "Shanghai", "CN"),
        ("Stockholm", "Stockholm", "SE"),
        ("Tokyo", "Tokyo", "JP"),
        ("Bucharest", "Bucharest", "RO"),
        ("Dublin", "Dublin", "IE"),
        ("Melbourne", "Melbourne", "AU"),
        ("Montreal", "Montreal", "CA"),
        ("Paris", "Paris", "FR"),
        ("Pune", "Pune", "IN"),
        ("Seoul", "Seoul", "KR"),
        ("Vilnius", "Vilnius", "LT"),
        ("Warsaw", "Warsaw", "PL"),
        ("Mosta", "Mosta", "MT"),
        ("Beijing", "Beijing", "CN"),
        ("Baku", "Baku", "AZ"),
        ("Bern", "Bern", "CH"),
        ("Bermuda", "Bermuda", "BM"),
        ("Bogotá", "Bogotá", "CO"),
        ("Brno", "Brno", "CZ"),
        ("Chicago", "Chicago", "US"),
        ("Copenhagen", "Copenhagen", "DK"),
        ("Espoo", "Espoo", "FI"),
        ("Gibraltar", "Gibraltar", "GI"),
        ("Abidjan", "Abidjan", "CI"),
        ("Islamabad", "Islamabad", "PK"),
        ("Isle of Man", "Isle of Man", "IM"),
        ("Lima", "Lima", "PE"),
        ("Lisbon", "Lisbon", "PT"),
        ("Manila", "Manila", "PH"),
        ("Mexico City", "Mexico City", "MX"),
        ("Milan", "Milan", "IT"),
        ("Mumbai", "Mumbai", "IN"),
        ("Nassau", "Nassau", "BS"),
        ("Pristina", "Pristina", "XK"),
        ("Rawabi", "Rawabi", "PS"),
        ("San Juan", "San Juan", "PR"),
        ("Scotland", "Scotland", "GB"),
        ("Tallinn", "Tallinn", "EE"),
        ("Tartu", "Tartu", "EE"),
        ("Karnataka", "Karnataka", "IN"),
        ("Wales", "Wales", "GB"),
        ("Hollywood", "Hollywood", "US"),
        ("Greenland", "Greenland", "GL"),
    ],
)
def test_normalize_location_details_infers_country_from_city_only_values(
    value: str, expected_city: str, expected_country: str
) -> None:
    details = normalize_location_details(value)
    assert details["city"] == expected_city
    assert details["country"] == expected_country
    assert details["locations"] == [{"city": expected_city, "country": expected_country}]
    assert details["locationSummary"] == f"{expected_city}, {expected_country}"


def test_normalize_location_details_uses_lookup_and_keeps_unknown_city_country_blank() -> None:
    assert normalize_location_details("HCMC")["country"] == "VN"
    details = normalize_location_details("Springfield")
    assert (details["city"], details["country"]) == ("Springfield", "")
    assert details["locations"] == [{"city": "Springfield", "country": ""}]
    assert details["locationSummary"] == "Springfield"


@pytest.mark.parametrize(
    ("value", "expected_country"), [("Cambridge", "GB"), ("London", "GB"), ("Vancouver", "CA")]
)
def test_normalize_location_details_resolves_ambiguous_city_hints_with_lookup(
    value: str, expected_country: str
) -> None:
    details = normalize_location_details(value)
    assert details["city"] == value
    assert details["country"] == expected_country
    assert details["locations"] == [{"city": value, "country": expected_country}]
    assert details["locationSummary"] == f"{value}, {expected_country}"


@pytest.mark.parametrize(
    "value",
    [
        "Al Ain",
        "Ann Arbor",
        "Bad Mergentheim",
        "Browns Plains",
        "Burleigh Heads",
        "Castle Donington",
        "Central Jakarta",
        "Dee Why",
        "Eagle River",
        "Englewood Cliffs",
        "Falls Church",
        "Greater Noida",
        "Hod Hasharon",
        "Johor Bahru",
        "Joint Base Andrews",
        "Koh Samui",
        "Kuta Selatan",
        "Mill Hall",
        "Noarlunga Centre",
        "Porto Nacional",
        "Round Rock",
        "Sankt Ingbert",
        "Schwäbisch Gmünd",
        "Thuringowa Central",
        "Vicente López",
        "Washington DC",
        "White Bear",
        "White Plains",
        "Mercer Island",
        "Novi Sad",
        "Long Beach",
        "The Hague",
        "Tel Aviv",
        "Frankfurt am Main",
        "MIlan",
        "United Arab Emirates",
        "Montreal – Canada",
    ],
)
def test_common_city_phrases_stay_out_of_city_garbage_audit(value: str) -> None:
    assert classify_city_garbage(value) == ""


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("Hybrid", ("", "", "Hybrid")),
        ("On-site", ("", "", "On-site")),
        ("Onsite", ("", "", "Onsite")),
        ("Full-time", ("", "", "Full-time")),
    ],
)
def test_parse_generic_location_fields_extracts_standalone_work_type_labels(
    value: str, expected: tuple[str, str, str]
) -> None:
    assert parse_generic_location_fields(value) == expected


def test_parse_generic_location_fields_recovers_country_from_noisy_suffix() -> None:
    assert parse_generic_location_fields("Argentina (PC") == ("", "Argentina", "")
    details = normalize_location_details("Argentina (PC")
    assert details["city"] == ""
    assert details["country"] == "Argentina"
    assert details["locationSummary"] == ""


def test_parse_generic_location_fields_recognizes_california_as_us_location() -> None:
    assert parse_generic_location_fields("Irvine, California") == ("Irvine", "US", "")


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("San Francisco, CA", ("San Francisco", "US", "")),
        ("Bellevue, WA", ("Bellevue", "US", "")),
        ("Montreal, QC", ("Montreal", "CA", "")),
    ],
)
def test_parse_generic_location_fields_maps_region_abbreviations_to_parent_country(
    value: str, expected: tuple[str, str, str]
) -> None:
    assert parse_generic_location_fields(value) == expected


def test_parse_generic_location_fields_prefers_city_over_state_country_triplet() -> None:
    assert parse_generic_location_fields("Norristown, Pennsylvania, United States") == (
        "Norristown",
        "US",
        "",
    )


def test_parse_generic_location_fields_prefers_city_over_cdmx_region_triplet() -> None:
    assert parse_generic_location_fields("Mexico City, CMDX, Mexico") == (
        "Mexico City",
        "Mexico",
        "",
    )


def test_parse_generic_location_fields_prefers_trailing_city_in_address_like_strings() -> None:
    assert parse_generic_location_fields(
        "7F NTF Takebashi Building, 3-15 Kanda Nishiki-cho, Chiyoda-ku, Tokyo"
    ) == ("Tokyo", "JP", "")


def test_parse_generic_location_fields_rejects_scroll_noise() -> None:
    assert parse_generic_location_fields("Scroll") == ("", "", "")


def test_trailing_role_residue_is_not_misread_as_a_city() -> None:
    for value in ("Principal)", "Lead)"):
        assert classify_city_garbage(value) == "role_category"
        assert not _is_plausibly_location_candidate(value)
        assert parse_generic_location_fields(value) == ("", "", "")
