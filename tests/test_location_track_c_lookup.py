from __future__ import annotations

import pytest

from src.jobs.location_lookup import (
    city_to_country,
    lookup_city_country,
    lookup_location_country,
    lookup_region_country,
    normalize_location_lookup_key,
    resolve_city_country,
    resolve_region_country,
)


@pytest.mark.parametrize(
    ("city", "expected"),
    [
        ("Vancouver", "CA"),
        ("London", "GB"),
        ("Tokyo", "JP"),
        ("Berlin", "DE"),
        ("San Francisco", "US"),
        ("Austin", "US"),
        ("Bengaluru", "IN"),
        ("Bangalore", "IN"),
        ("Ho Chi Minh City", "VN"),
        ("Saigon", "VN"),
        ("São Paulo", "BR"),
        ("Cebu", "PH"),
        ("Tbilisi", "GE"),
        ("Limassol", "CY"),
        ("Belgrade", "RS"),
        ("Wiesbaden", "DE"),
        ("Guildford", "GB"),
        ("Lahore", "PK"),
        ("Minsk", "BY"),
        ("Auckland", "NZ"),
    ],
)
def test_tracked_city_lookup_resolves_known_game_hubs(city: str, expected: str) -> None:
    assert lookup_city_country(city) == expected
    assert resolve_city_country(city) == expected
    assert city_to_country(city) == expected


@pytest.mark.parametrize("city", ["Definitely Not A City", "width", "Ubisoft", "What", "", None])
def test_tracked_city_lookup_returns_blank_for_unknown_locations(city: object) -> None:
    assert lookup_city_country(city) == ""


def test_tracked_city_lookup_normalizes_accents_and_aliases() -> None:
    assert normalize_location_lookup_key("São Paulo") == "sao paulo"
    assert normalize_location_lookup_key("Wrocław") == "wroclaw"
    assert lookup_city_country("Montréal") == "CA"
    assert lookup_city_country("Kraków") == "PL"
    assert lookup_city_country("Wrocław") == "PL"
    assert lookup_city_country("NYC") == "US"
    assert lookup_city_country("Warszawa") == "PL"
    assert lookup_city_country("Reykjavík") == "IS"
    assert lookup_city_country("České Budějovice") == "CZ"
    assert lookup_city_country("Stoke Trent") == "GB"
    assert lookup_city_country("Stoke-on-Trent") == "GB"
    assert lookup_city_country("Saga") == "JP"


def test_tracked_region_lookup_resolves_us_and_canadian_regions() -> None:
    assert lookup_region_country("California") == "US"
    assert lookup_region_country("TX") == "US"
    assert lookup_region_country("Ontario") == "CA"
    assert lookup_region_country("QC") == "CA"
    assert resolve_region_country("British Columbia") == "CA"
    assert lookup_region_country("Springfield Province") == ""


def test_lookup_uses_region_context_for_ambiguous_cities() -> None:
    assert lookup_city_country("London") == "GB"
    assert lookup_city_country("London", region="Ontario") == "CA"
    assert lookup_city_country("Vancouver", region="WA") == "US"
    assert lookup_location_country("Unknown Place", "California") == "US"
