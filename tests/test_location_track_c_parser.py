"""Track C parser, lookup and Remote/Unknown/blank rules."""

from __future__ import annotations

import pytest

from src.jobs.adapters.parsers.location import (
    normalize_location_details,
    parse_generic_location_fields,
)
from src.jobs.location_lookup import lookup_city_country, lookup_region_country
from tests.helpers.inline_jobs_builders import make_jobs_test_provider_posted_dates_92


@pytest.mark.parametrize(
    ("city", "expected"),
    [
        ("Delft", "NL"),
        ("Balneário Camboriú", "BR"),
        ("Gent", "BE"),
        ("Mountain View", "US"),
        ("Truth or Consequences", "US"),
        ("Xi'an", "CN"),
    ],
)
def test_track_c_lookup_covers_common_game_and_edge_cities(city: str, expected: str) -> None:
    assert lookup_city_country(city) == expected


@pytest.mark.parametrize(
    ("region", "expected"),
    [("Punjab", "IN"), ("Warwickshire", "GB"), ("Newfoundland and Labrador", "CA")],
)
def test_track_c_lookup_region_country(region: str, expected: str) -> None:
    assert lookup_region_country(region) == expected


def test_track_c_lookup_never_guesses_unknown_city() -> None:
    assert lookup_city_country("Atlantis") == ""
    assert lookup_city_country("Estela Corbellini") == ""
    assert lookup_city_country("Ubisoft") == ""


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("Berlin, Germany", ("Berlin", "DE", "")),
        ("Taylor, Texas, United States", ("Taylor", "US", "")),
        ("Austin, Texas, United States", ("Austin", "US", "")),
        ("Toronto, Ontario, Canada", ("Toronto", "CA", "")),
        ("Irvine, CA", ("Irvine", "US", "")),
        ("Vancouver, CA", ("Vancouver", "CA", "")),
        ("Delft, NL", ("Delft", "NL", "")),
        ("London, ON", ("London", "CA", "")),
        ("Paris, TX", ("Paris", "US", "")),
        ("Dublin, OH", ("Dublin", "US", "")),
        ("Athens, GA", ("Athens", "US", "")),
        ("Richmond, BC", ("Richmond", "CA", "")),
        ("Cambridge, MA", ("Cambridge", "US", "")),
        ("Troy, MI", ("Troy", "US", "")),
        ("Vancouver, WA", ("Vancouver", "US", "")),
        ("Remote", ("", "", "Remote")),
        ("Remote (US)", ("", "US", "Remote")),
        ("Berlin / Remote", ("Berlin", "DE", "Remote")),
        ("Berlin (Hybrid)", ("Berlin", "DE", "Hybrid")),
        ("Singapore-CapitaSky", ("Singapore", "SG", "")),
        ("US-California-Palo Alto", ("Palo Alto", "US", "")),
        ("Singapore-Guoco Midtown", ("Singapore", "SG", "")),
        ("Japan-Tokyo-Business Tower", ("Tokyo", "JP", "")),
        ("Spain (Barcelona)", ("Barcelona", "ES", "")),
        ("North Macedonia (Skopje)", ("Skopje", "MK", "")),
        ("Gibraltar (Waterport Wharf)", ("Waterport Wharf", "GI", "")),
        ("Noida-UP-IN", ("Noida", "IN", "")),
        ("Las-Vegas-NV-US", ("Las Vegas", "US", "")),
        ("Quincy-MA-US", ("Quincy", "US", "")),
        ("North-Ryde-NSW-AU", ("North Ryde", "AU", "")),
        ("AUS---NSW-North-Ryde", ("North Ryde", "AU", "")),
        ("NZL---Canterbury-Christchurch", ("Christchurch", "NZ", "")),
        ("Israel-Tel-Aviv-Yafo", ("Tel Aviv", "IL", "")),
        ("Winston-Salem", ("Winston-Salem", "", "")),
        ("Baden-Baden", ("Baden-Baden", "", "")),
        ("Aix-en-Provence", ("Aix-en-Provence", "", "")),
        ("width | tweak", ("", "", "")),
        ("Dream Harvest Games — Brighton", ("", "", "")),
        ("Company Careers", ("", "", "")),
        ("но вы всегда можете отправить резюме", ("", "", "")),
    ],
)
def test_track_c_parser_handles_location_formats_and_non_locations(
    value: str, expected: tuple[str, str, str]
) -> None:
    assert parse_generic_location_fields(value) == expected


@pytest.mark.parametrize(
    ("value", "city", "country", "summary"),
    [
        ("Berlin, Germany", "Berlin", "DE", "Berlin, DE"),
        ("Delft, NL", "Delft", "NL", "Delft, NL"),
        ("Remote (US)", "", "US", "Remote, US"),
        ("Remote, Germany", "", "DE", "Remote, DE"),
        ("US Remote", "", "US", "Remote, US"),
        ("Remote in US", "", "US", "Remote, US"),
        ("Singapore-CapitaSky", "Singapore", "SG", "Singapore, SG"),
        ("US-California-Palo Alto", "Palo Alto", "US", "Palo Alto, US"),
        ("Singapore-Guoco Midtown", "Singapore", "SG", "Singapore, SG"),
        ("Japan-Tokyo-Business Tower", "Tokyo", "JP", "Tokyo, JP"),
        ("Remote", "", "", "Remote"),
        ("Springfield, Unknown", "Springfield", "", "Springfield"),
        ("Unknown", "", "", ""),
        ("", "", "", ""),
    ],
)
def test_track_c_normalized_details_keep_public_contract(
    value: str, city: str, country: str, summary: str
) -> None:
    details = normalize_location_details(value)
    assert details["city"] == city
    assert details["country"] == country
    assert details["locationSummary"] == summary


def test_track_c_parser_decodes_iso3_and_country_only_compact_slugs() -> None:
    cases = {
        "GBR-London": ("London", "GB"),
        "IRL-Dublin-Charlemont": ("Dublin", "IE"),
        "AUS-Adelaide-Hindmarsh": ("Adelaide", "AU"),
        "FIN-Helsinki-Ruoholahdenkatu": ("Helsinki", "FI"),
        "JPN-Tokyo": ("Tokyo", "JP"),
        "TWN-Taipei": ("Taipei", "TW"),
        "NLD-Utrecht-Stadsplateau": ("Utrecht", "NL"),
        "BEL-Zaventem-Da Vincilaan": ("Zaventem", "BE"),
        "KOR-Seoul-SungRyung": ("Seoul", "KR"),
        "S.Korea-Seoul": ("Seoul", "KR"),
        "GBR-Bristol-Hartwell House": ("Bristol", "GB"),
        "USA-SC": ("", "US"),
        "New-Hampshire-US": ("", "US"),
    }
    for value, (city, country) in cases.items():
        assert parse_generic_location_fields(value) == (city, country, ""), value


def test_track_c_japanese_locations_resolve_to_city_and_japan() -> None:
    cases = {
        "東京": ("Tokyo", "JP", "Tokyo, JP"),
        "大阪": ("Osaka", "JP", "Osaka, JP"),
        "佐賀": ("Saga", "JP", "Saga, JP"),
        "東京都渋谷区": ("Tokyo", "JP", "Tokyo, JP"),
        "大阪市": ("Osaka", "JP", "Osaka, JP"),
        "福岡県福岡市": ("Fukuoka", "JP", "Fukuoka, JP"),
        "佐賀県佐賀市": ("Saga", "JP", "Saga, JP"),
    }
    for value, (city, country, summary) in cases.items():
        details = normalize_location_details(value)
        assert (
            details["city"],
            details["country"],
            details["locationSummary"],
        ) == make_jobs_test_provider_posted_dates_92(city, country, summary), value


def test_track_c_blank_unknown_remote_rules_never_invent_country() -> None:
    for value in ("", "   ", "Unknown", "N/A", "Remote"):
        details = normalize_location_details(value)
        assert details["country"] == ""
        assert details["locations"] == [] or all(
            entry.get("country") == "" for entry in details["locations"]
        )

    remote = normalize_location_details("Remote")
    assert remote["city"] == ""
    assert remote["country"] == ""
    assert remote["locationSummary"] == "Remote"

    hybrid = normalize_location_details("Berlin (Hybrid)")
    assert hybrid["city"] == "Berlin"
    assert hybrid["country"] == "DE"
    assert hybrid["locationSummary"] == "Berlin, DE"


def test_track_c_normalizer_drops_compound_country_list_city() -> None:
    details = normalize_location_details("United States, Canada, Spain")
    assert details["city"] == ""
    assert details["locations"] == []
    assert details["country"] == "US"
