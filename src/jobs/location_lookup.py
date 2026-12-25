"""Shared tracked city/region to country lookup.

AI boundary owns: loading ``data/contracts/location_city_country.json`` and resolving
a city or region token to an ISO 3166-1 alpha-2 country code.
AI boundary implement in: this file for lookup access; city/country parsing stays in
``src/jobs/adapters/parsers/location.py`` and final cleaning stays in
``src/jobs/finalize_locations.py``.
AI boundary search before contracts: ``data/contracts/location_city_country.json``,
parser location tests, and final location guardrail tests.
AI boundary verify: focused location lookup and parser tests.
"""

from __future__ import annotations

import json
import re
import unicodedata
from collections.abc import Iterable, Mapping
from functools import lru_cache
from pathlib import Path
from typing import Any

from src.jobs.country_contract import (
    COUNTRY_ACCEPTANCE_CONTRACT_NAME,
    country_code_to_name,
    resolve_contract_path,
)

LOCATION_CITY_COUNTRY_CONTRACT_NAME = "location_city_country.json"

_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")
_COMBINING_RE = re.compile(r"[\u0300-\u036f]")
_LOOKUP_TRANSLITERATION = str.maketrans(
    {
        "ł": "l",
        "ø": "o",
        "đ": "d",
        "ð": "d",
        "æ": "ae",
        "œ": "oe",
        "ß": "ss",
        "þ": "th",
        "ı": "i",
        "ħ": "h",
        "ŋ": "ng",
        "ŧ": "t",
    }
)


def normalize_location_lookup_key(value: Any) -> str:
    """Fold accents, case, punctuation and whitespace into one lookup key."""

    text = str(value or "").strip()
    if not text:
        return ""
    folded = unicodedata.normalize("NFKD", text)
    folded = _COMBINING_RE.sub("", folded).lower().translate(_LOOKUP_TRANSLITERATION)
    return _NON_ALNUM_RE.sub(" ", folded).strip()


def _country_map(values: Any) -> dict[str, str]:
    result: dict[str, str] = {}
    if not isinstance(values, Mapping):
        return result
    for key, code in values.items():
        city_key = normalize_location_lookup_key(key)
        country = str(code or "").strip().upper()
        if city_key and len(country) == 2 and country.isalpha():
            result[city_key] = country
    return result


def _city_aliases(raw_aliases: Any, cities: Mapping[str, str]) -> dict[str, str]:
    aliases: dict[str, str] = {}
    if not isinstance(raw_aliases, Mapping):
        return aliases
    for alias, target in raw_aliases.items():
        alias_key = normalize_location_lookup_key(alias)
        target_key = normalize_location_lookup_key(target)
        if alias_key and target_key in cities:
            aliases[alias_key] = target_key
    return aliases


def _region_acronyms(raw: Mapping[str, Any]) -> dict[str, str]:
    """Unique initialisms for multi-word contract regions, e.g. NSW -> AU."""

    candidates: dict[str, set[str]] = {}
    for bucket in ("usStates", "caProvinces", "regions"):
        values = raw.get(bucket)
        if not isinstance(values, Mapping):
            continue
        for name, code in values.items():
            words = normalize_location_lookup_key(name).split()
            country = str(code or "").strip().upper()
            if len(words) < 2 or len(country) != 2 or not country.isalpha():
                continue
            acronym = "".join(word[0] for word in words)
            if 2 <= len(acronym) <= 4:
                candidates.setdefault(acronym, set()).add(country)
    return {
        acronym: next(iter(countries))
        for acronym, countries in candidates.items()
        if len(countries) == 1
    }


@lru_cache(maxsize=1)
def _load_contract() -> dict[str, Any]:
    path = resolve_contract_path(LOCATION_CITY_COUNTRY_CONTRACT_NAME, anchor=Path(__file__))
    loaded = json.loads(path.read_text(encoding="utf-8"))
    raw: Mapping[str, Any] = loaded if isinstance(loaded, Mapping) else {}
    cities = _country_map(raw.get("cities"))
    return {
        "version": int(raw.get("version") or 1),
        "cities": cities,
        "aliases": _city_aliases(raw.get("cityAliases"), cities),
        "ambiguous": frozenset(
            normalize_location_lookup_key(item) for item in raw.get("ambiguousCities") or [] if item
        ),
        "usStates": _country_map(raw.get("usStates")),
        "caProvinces": _country_map(raw.get("caProvinces")),
        "regions": _country_map(raw.get("regions")),
        "regionAcronyms": _region_acronyms(raw),
    }


def clear_location_lookup_cache() -> None:
    """Testing hook: reload the tracked contract after a test patches its path."""

    _load_contract.cache_clear()
    _valid_country_codes.cache_clear()


@lru_cache(maxsize=1)
def _valid_country_codes() -> frozenset[str]:
    """ISO alpha-2 codes accepted by the country contract or tracked location dataset."""

    raw = json.loads(
        resolve_contract_path(COUNTRY_ACCEPTANCE_CONTRACT_NAME, anchor=Path(__file__)).read_text(
            encoding="utf-8"
        )
    )
    codes = set(country_code_to_name(raw))
    contract = _load_contract()
    for bucket in ("cities", "usStates", "caProvinces", "regions"):
        codes.update(contract[bucket].values())
    # Keep pseudo-remote labels out of the real country-code set.
    codes.discard("RM")
    return frozenset(codes)


def is_valid_country_code(value: Any) -> bool:
    """True for a known two-letter country code from the contracts."""

    text = str(value or "").strip().upper()
    if len(text) != 2 or not text.isalpha():
        return False
    return text in _valid_country_codes()


def valid_country_codes() -> frozenset[str]:
    """All known two-letter country codes (contract plus tracked city dataset)."""

    return _valid_country_codes()


def _canonical_city_key(value: Any, contract: Mapping[str, Any] | None = None) -> str:
    data = contract or _load_contract()
    key = normalize_location_lookup_key(value)
    if not key:
        return ""
    seen: set[str] = set()
    current = key
    while current in data["aliases"] and current not in seen:
        seen.add(current)
        current = data["aliases"][current]
    return current


def lookup_region_country(value: Any) -> str:
    """Resolve a state/province/region token to alpha-2, or ``""`` when unknown."""

    key = normalize_location_lookup_key(value)
    if not key:
        return ""
    contract = _load_contract()
    for bucket in ("usStates", "caProvinces", "regions"):
        country = str(contract[bucket].get(key, ""))
        if country:
            return country
    return str(contract["regionAcronyms"].get(key, ""))


def lookup_city_country(city: Any, region: Any = "") -> str:
    """Resolve a city token to alpha-2 using the tracked lookup, or ``""``.

    ``region`` is optional context (state/province/country). For a small curated set of
    cross-border city names (London, Cambridge, Vancouver, ...), a known region resolves
    the ambiguity. Without such context, the dataset's primary game-industry country is
    returned; unknown cities never get a guessed country.
    """

    contract = _load_contract()
    key = _canonical_city_key(city, contract)
    if not key:
        return ""
    country = str(contract["cities"].get(key, ""))
    region_country = lookup_region_country(region) if region else ""
    if region_country and key in contract["ambiguous"]:
        return region_country
    return country


def resolve_city_country(city: Any, region: Any = "") -> str:
    """Alias for :func:`lookup_city_country`."""

    return lookup_city_country(city, region)


def city_to_country(city: Any, region: Any = "") -> str:
    """Alias for :func:`lookup_city_country`."""

    return lookup_city_country(city, region)


def resolve_region_country(region: Any) -> str:
    """Alias for :func:`lookup_region_country`."""

    return lookup_region_country(region)


def lookup_location_country(city: Any, region: Any = "") -> str:
    """Resolve city with optional region context, falling back to the region itself."""

    return lookup_city_country(city, region) or (lookup_region_country(region) if region else "")


def resolve_location_country(city: Any, region: Any = "") -> str:
    """Alias for :func:`lookup_location_country`."""

    return lookup_location_country(city, region)


def known_city_keys() -> Iterable[str]:
    """All canonical city keys, for parser plausibility checks."""

    contract = _load_contract()
    return tuple(sorted(set(contract["cities"]) | set(contract["aliases"])))


__all__ = [
    "LOCATION_CITY_COUNTRY_CONTRACT_NAME",
    "city_to_country",
    "clear_location_lookup_cache",
    "known_city_keys",
    "lookup_city_country",
    "lookup_location_country",
    "lookup_region_country",
    "is_valid_country_code",
    "normalize_location_lookup_key",
    "resolve_city_country",
    "resolve_location_country",
    "resolve_region_country",
    "valid_country_codes",
]
