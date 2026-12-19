from __future__ import annotations

import pytest

from src.jobs.adapters.location_rules import classify_city_garbage
from src.jobs.adapters.parsers.location import (
    _is_plausibly_location_candidate,
    parse_generic_location_fields,
)


@pytest.mark.parametrize(
    "value",
    [
        "Frankfurt am Main, DE",
        "Frankfurt am Main, Germany",
        "Bowling Green",
        "Hạ Long",
        "Hà Nội",
        "Vũng Tàu",
        "Quảng Ngãi",
        "Alphen aan den Rijn, NL",
        "Koog aan de Zaan, NL",
        "Newcastle upon Tyne, GB",
        "Malmö Municipality",
        "Pembroke Pines",
        "Antigua Guatemala",
        "Mountain Home, US",
        "Newport News, US",
        "Banja Luka, Bosnia and Herzegovina",
        "AlUla",
        "LaGrange",
        "London, UK",
        "Wrocław, PL",
        "København, DK",
        "杉並区",
        "US & Canada",
    ],
)
def test_real_cities_and_city_country_values_are_not_city_garbage(value: str) -> None:
    assert classify_city_garbage(value) == ""


def test_frankfurt_city_country_parses_as_frankfurt_germany() -> None:
    assert parse_generic_location_fields("Frankfurt am Main, DE") == (
        "Frankfurt am Main",
        "DE",
        "",
    )


@pytest.mark.parametrize(
    "value",
    [
        "Acme Games",
        "Riot Games",
        "London Rocksteady Studios Limited",
        "Riot Games, UK",
        "Acme Games, Germany",
    ],
)
def test_company_names_are_not_city_garbage_and_not_location_candidates(value: str) -> None:
    assert classify_city_garbage(value) == ""
    assert not _is_plausibly_location_candidate(value)
    city, _country, work_type = parse_generic_location_fields(value)
    assert city == ""
    assert work_type == ""


@pytest.mark.parametrize(
    "value",
    [
        "Brand Activation & Live",
        "Brand Activation & Live, UK",
        "Poland; Wrocław, Poland",
        "related fields (VC",
        "related fields (VC, UK",
        "Dream Harvest Games — Brighton",
        "Estela Corbellini",
        "TW | plus December 30 & 31",
        "a Match | manage",
        "At Meta 3D Studios | Starting at $1",
    ],
)
def test_real_junk_locations_are_still_flagged(value: str) -> None:
    assert classify_city_garbage(value)
    assert not _is_plausibly_location_candidate(value)
