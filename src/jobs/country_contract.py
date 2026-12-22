"""Country acceptance contract helpers (leaf, pure).

AI boundary owns: locating a contract file relative to a caller-supplied anchor,
and deriving country label lookups from an already-parsed
``country_acceptance.json`` payload.
AI boundary implement in: this file for the derivations; caching and file IO stay
with the loader in ``src.jobs.text_utils``.
AI boundary search before contracts: country normalisation, location parsing, and
the packaged-contract fallback tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused country tests.

This is a leaf by necessity: ``src.jobs.normalizers`` and ``src.jobs.text_utils``
import each other, so neither can host shared country logic. It deliberately holds
no cached state and no module-level ``__file__`` lookup of its own — the anchor is
always passed in, because the contract loaders are redirected in tests by
monkeypatching ``text_utils.__file__`` to simulate a packaged ship layout, and a
resolver anchored on this module would silently read the repo copy instead.
"""

from __future__ import annotations

import re
import unicodedata
from collections.abc import Mapping
from pathlib import Path
from typing import Any

COUNTRY_ACCEPTANCE_CONTRACT_NAME = "country_acceptance.json"
_COUNTRY_TOKEN_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")
_COUNTRY_TOKEN_COMBINING_RE = re.compile(r"[\u0300-\u036f]")


def normalize_country_label_token(value: Any) -> str:
    """Fold case, accents and punctuation into the contract's alphanumeric key."""

    text = unicodedata.normalize("NFD", str(value or "").strip().lower())
    return _COUNTRY_TOKEN_NON_ALNUM_RE.sub("", _COUNTRY_TOKEN_COMBINING_RE.sub("", text))


def resolve_contract_path(filename: str, *, anchor: str | Path) -> Path:
    """Find ``data/contracts/<filename>`` by walking up from ``anchor``.

    Walking rather than assuming a fixed depth is what makes the packaged layout
    work: from ``app/versions/<v>/src/jobs/<module>.py`` the first match is the
    version-local contract, and a layout without one falls through to the shared
    ``data/contracts`` above it.
    """
    base = Path(anchor).resolve()
    for parent in base.parents:
        candidate = parent / "data" / "contracts" / filename
        if candidate.exists():
            return candidate
    return base.parents[2] / "data" / "contracts" / filename


def country_code_to_name(raw: Mapping[str, Any]) -> dict[str, str]:
    """ISO 3166-1 alpha-2 to the contract's country name, verbatim.

    Ten of these names never appear in ``acceptedExactLabels`` — Anguilla,
    Bermuda, European Union, Gibraltar, Greenland, Hong Kong, Isle of Man, Macau,
    Montserrat and Puerto Rico — so a loader reading only that list could not
    resolve territories the contract itself lists.
    """
    return {
        str(code or "").strip().upper(): str(name or "").strip()
        for code, name in (raw.get("countryNameByCode") or {}).items()
        if str(code or "").strip() and str(name or "").strip()
    }


def country_name_to_code(raw: Mapping[str, Any]) -> dict[str, str]:
    """Country name (lowercase) to ISO 3166-1 alpha-2, unambiguous entries only.

    A name claimed by more than one code is skipped rather than guessed.
    ``United Kingdom`` is the live case: the contract carries both ``GB`` and
    ``UK``, so silently picking either would make the persisted value depend on
    dict ordering.
    """
    claimed: dict[str, set[str]] = {}
    for code, name in (raw.get("countryNameByCode") or {}).items():
        label = str(name or "").strip().lower()
        if label:
            claimed.setdefault(label, set()).add(str(code or "").strip().upper())
    return {
        label: next(iter(codes))
        for label, codes in claimed.items()
        if len(codes) == 1 and next(iter(codes))
    }


def _canonical_iso_code(code: str, known_codes: set[str]) -> str:
    upper = str(code or "").strip().upper()
    if upper == "UK" and "GB" in known_codes:
        return "GB"
    return upper


def country_canonical_lookup(raw: Mapping[str, Any]) -> dict[str, str]:
    """Map contract country names and aliases to canonical codes or preserved labels."""

    country_names = raw.get("countryNameByCode") or {}
    known_codes = {str(code or "").strip().upper() for code in country_names}
    name_to_code: dict[str, str] = {}
    for code, name in country_names.items():
        canonical_code = _canonical_iso_code(str(code or ""), known_codes)
        if len(canonical_code) != 2 or not canonical_code.isalpha():
            continue
        token = normalize_country_label_token(name)
        if token and token not in name_to_code:
            name_to_code[token] = canonical_code

    lookup = dict(name_to_code)
    for alias, target in (raw.get("normalizeAliasesToValue") or {}).items():
        alias_token = normalize_country_label_token(alias)
        if not alias_token:
            continue
        target_text = str(target or "").strip()
        target_upper = str(target_text).strip().upper()
        if target_upper in known_codes:
            lookup[alias_token] = _canonical_iso_code(target_upper, known_codes)
            continue
        target_token = normalize_country_label_token(target_text)
        lookup[alias_token] = name_to_code.get(target_token, target_text)
    return lookup


__all__ = [
    "COUNTRY_ACCEPTANCE_CONTRACT_NAME",
    "country_canonical_lookup",
    "country_code_to_name",
    "country_name_to_code",
    "normalize_country_label_token",
    "resolve_contract_path",
]
