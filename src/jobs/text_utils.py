"""Text and URL normalization utilities (extracted from common).

AI boundary owns: jobs-specific text, URL, location-noise, and normalization primitives.
AI boundary implement in: this file for jobs-domain normalization helpers; shared stdlib-only helpers stay in src.shared.text_utils.
AI boundary search before contracts: canonicalization, parsers, adapters, and data contract tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused jobs text/quality tests.
"""

from __future__ import annotations

import json
import os
import re
import unicodedata
from collections.abc import Mapping, Sequence
from functools import lru_cache
from html import unescape
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlencode, urlparse, urlunparse

from src.jobs.country_contract import (
    COUNTRY_ACCEPTANCE_CONTRACT_NAME,
    country_code_to_name,
    resolve_contract_path,
)
from src.jobs.normalizers import COUNTRY_NAME_TO_CODE, normalize_country

TEXT_NORMALIZATION_ENV = "BALUFFO_TEXT_NORMALIZATION"
TEXT_NORMALIZATION_CACHE_SIZE = 4096
# One measurement switch, resolved once at import: ``legacy`` restores the pre-pass spellings and
# bypasses the memo caches below, so the corpus A/B can price this pass as a paired study. It is
# read as a module global at call time (one LOAD_GLOBAL, never an env lookup) so the equivalence
# test can exercise both paths in a single process; unset -- production and every other caller --
# runs the cheap, cached path.
LEGACY_NORMALIZATION = os.environ.get(TEXT_NORMALIZATION_ENV, "").strip().lower() == "legacy"
URL_NORMALIZATION_ENV = "BALUFFO_URL_NORMALIZATION"
URL_NORMALIZATION_CACHE_SIZE = 4096
# A second, narrower switch for the URL family only. It is separate from the text switch above
# because the two seams are priced on separate studies: a URL A/B runs both arms with text
# normalisation at its production setting, so the memo below is the only moving part. Unset --
# production and every other caller -- runs the cached path.
LEGACY_URL_NORMALIZATION = os.environ.get(URL_NORMALIZATION_ENV, "").strip().lower() == "legacy"

TRACKING_QUERY_KEYS = {"fbclid", "gclid", "mc_cid", "mc_eid", "ref", "source"}
HTML_TAG_RE = re.compile(r"(?is)<[^>]+>")
HTML_LIKE_RE = re.compile(r"(?is)</?[a-z][^>]*>|<[^\s>]+|[^\s<]+>")
SENTENCE_BREAK_RE = re.compile(r"[.!?。！？]")
LOCATION_NOISE_PATTERNS = (
    re.compile(
        r"(?i)\b(requirements?|responsibilit(?:y|ies)|qualifications?|experience|register|registration|apply|position|positions)\b"
    ),
    re.compile(r"(?i)\b(business level|job description|preferred|benefits?|contact us)\b"),
    re.compile(r"(?i)\b(open jobs?|followers?|following|connections?|employees?)\b"),
    re.compile(r"(?i)\b(report this post|view all jobs|job postings?|all jobs)\b"),
    re.compile(r"(?i)\b(admin|backdrop|blur|gutter|site|webkit)\b"),
    re.compile(
        r"(?i)\b(job|jobs|career|careers|hiring|quiz|game|artist|illustrator|animator|designer|developer|engineer|programmer|producer|director|writer|specialist|manager|intern|freelanc(?:e|ing)|technical)\b"
    ),
    re.compile(r"(?i)(?:https?://|www\.)"),
    re.compile(r"(キャリア登録|ポジション|ご案内|応募|職務経歴|ビジネスレベルの日本語能力)"),
)
LOCATION_CSS_NOISE_RE = re.compile(
    r"(?i)(?:--|var\(|calc\(|box-shadow|grid-gutter|\b\d+(?:\.\d+)?(?:px|vw|vh|rem|em|%)\)?)"
)
LOCATION_ADDRESS_NOISE_RE = re.compile(
    r"(?i)\b\d[^\n]*\b(?:street|st\.?|avenue|ave\.?|road|rd\.?|boulevard|blvd\.?|drive|dr\.?|lane|ln\.?|way|parkway|pkwy\.?|suite|ste\.?|apt\.?|unit|floor|fl\.?|building|bldg\.?)\b"
)
LOCATION_POSTAL_CODE_RE = re.compile(r"\b\d{2,6}(?:-\d{2,4})?\b")
LOCATION_SCRIPT_NOISE_RE = re.compile(
    r"(?i)(?:document\.|addEventListener|DOMContentLoaded|querySelector|innerHTML|setTimeout|console\.|function\s*\(|\{\{|\}\})"
)
LOCATION_ROLE_BLOB_RE = re.compile(
    r"(?i)\b(administratif|administration|assistant|assistante|gestion|human resources|hr|office|operations?|coordination|support)\b"
)
REMOTEISH_TOKENS = {"remote", "hybrid", "onsite", "on-site", "worldwide"}
CITY_FILTER_ONLY_TOKENS = {
    "unknown",
    "n/a",
    "na",
    "none",
    "blank",
    "remote",
    "fully remote",
    "hybrid",
    "onsite",
    "on-site",
    "on site",
    "office",
    "worldwide",
    "global",
    "emea",
    "apac",
    "latam",
    "cis",
    "full-time",
    "full time",
    "part-time",
    "part time",
    "temporary",
    "contract",
    "internship",
}
CITY_FILTER_DATE_NOISE_RE = re.compile(
    r"(?i)^(?:jan|feb|mar|apr|may|jun|jul|aug|sep|sept|oct|nov|dec)[a-z.]*\s+\d{1,2}$"
)
CITY_FILTER_COUNTRY_CODE_BUNDLE_RE = re.compile(
    r"(?i)^[a-z]{2}\s*-\s*[^;]+(?:\s*;\s*[a-z]{2}\s*-\s*[^;]+)+$"
)
CITY_FILTER_TIME_RE = re.compile(r"^\d{1,2}:\d{2}(?::\d{2})?$")
CITY_FILTER_CSS_UNIT_RE = re.compile(
    r"(?i)(?:\b\d+(?:\.\d+)?fr\b|[);]\s*$|var\(|calc\(|grid-template|grid-column)"
)
CITY_FILTER_OR_BUNDLE_RE = re.compile(r"(?i)\b(?:or|and)\b")
CITY_FILTER_COMPOUND_SPLIT_RE = re.compile(r"(?i)\s+\b(?:or|and)\b\s+")
CITY_FILTER_TWO_LETTER_ALLOWLIST = {"la", "dc", "sf"}
COUNTRY_TOKEN_ALIASES = {
    "england": "uk",
    "great britain": "uk",
    "united kingdom": "uk",
    "uk": "uk",
    "gb": "uk",
    "usa": "us",
    "u s a": "us",
    "united states": "us",
    "united states of america": "us",
}
LOWERCASE_CITY_NOISE_TOKENS = {
    "background",
    "block",
    "content",
    "document",
    "get started",
    "event:'pageviewed'",
    "justification",
    "intrinsic",
    "mobile",
    "paced",
    "primary",
    "pageviewed",
    "read more",
    "senior",
    "developers",
    "news",
    "runtime",
    "gutenify",
    "staff",
    "serving",
    "style",
    "styles",
    "swaziland",
    "testora",
    "space",
    "column",
    "moz",
    "button",
    "inner",
    "editor",
    "shadow",
    "object",
    "element",
    "node",
    "icon",
    "label",
    "text",
    "item",
    "items",
    "link",
    "links",
    "row",
    "rows",
    "list",
    "lists",
    "svg",
    "path",
    "image",
    "img",
    "size",
    "home",
    "wrapper",
    "container",
    "section",
    "header",
    "footer",
    "main",
    "body",
    "nav",
    "panel",
    "dropdown",
    "tab",
    "tabs",
    "techland",
    "menu",
    "walking",
    "touch",
    "widget",
}
CITY_NOISE_CONTRACT_NAME = "city_noise_contract.json"


def _resolve_contract_path(filename: str) -> Path:
    # Anchored on this module's own __file__ so the packaged-ship tests, which
    # redirect text_utils.__file__ to a version-local path, keep working.
    return resolve_contract_path(filename, anchor=Path(__file__))


def _unescape_if_needed(text: str) -> str:
    """``html.unescape`` only when an entity can exist: without ``&`` it returns the input."""

    if LEGACY_NORMALIZATION or "&" in text:
        return unescape(text)
    return text


def _strip_html_tags(text: str) -> str:
    """``HTML_TAG_RE.sub`` only when a tag can open: the pattern needs a ``<`` to match."""

    if LEGACY_NORMALIZATION or "<" in text:
        return HTML_TAG_RE.sub(" ", text)
    return text


def _collapse_whitespace(text: str) -> str:
    r"""``re.sub(r"\s+", " ", text).strip()``, sharing the whitespace predicate.

    CPython's splitter and ``re``'s ``\s`` agree on every whitespace code point, and
    ``" ".join(text.split())`` is several times cheaper on the short strings this sees. The
    equivalence test pins the two spellings against each other.
    """

    if LEGACY_NORMALIZATION:
        return re.sub(r"\s+", " ", text).strip()
    return " ".join(text.split())


def _clean_mapping_text(value: Mapping[Any, Any]) -> str:
    for key in ("name", "title", "value", "text", "label", "content"):
        candidate = clean_text(value.get(key))
        if candidate:
            return candidate
    for item in value.values():
        candidate = clean_text(item)
        if candidate:
            return candidate
    return ""


def _clean_sequence_text(value: list[Any] | tuple[Any, ...]) -> str:
    for item in value:
        candidate = clean_text(item)
        if candidate:
            return candidate
    return ""


def clean_text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="ignore").strip()
    if isinstance(value, Mapping):
        return _clean_mapping_text(value)
    if isinstance(value, (list, tuple)):
        return _clean_sequence_text(value)
    return str(value).strip()


def norm_text(value: Any) -> str:
    return _collapse_whitespace(clean_text(value)).lower()


def distinct_source_count(entries: Sequence[Mapping[str, Any]]) -> int:
    """Count unique non-empty normalized ``source`` values in bundle entries."""
    return len(
        {
            norm_text(item.get("source"))
            for item in entries
            if isinstance(item, Mapping) and clean_text(item.get("source"))
        }
    )


def title_identity_tokens(value: Any) -> list[str]:
    """Tokenize a title/slug into lowercased alphanumeric words for identity matching.

    ``&`` is treated as a separator, and ``+``/``#`` stay inside tokens so
    ``C++``/``C#`` survive tokenization.
    """
    raw = clean_text(value)
    if not raw:
        return []
    return [
        token.lower() for token in re.findall(r"[A-Za-z0-9+#]+", raw.replace("&", " ")) if token
    ]


def location_summary_from_entries(entries: Sequence[Mapping[str, Any]]) -> str:
    """Join location entries into ``"City, Country | City, Country"`` display text.

    Entries with neither a city nor a country are skipped, and a missing part of a
    kept entry is dropped rather than leaving an empty separator behind.
    """
    return " | ".join(
        ", ".join(
            part for part in [clean_text(item.get("city")), clean_text(item.get("country"))] if part
        )
        for item in entries
        if clean_text(item.get("city")) or clean_text(item.get("country"))
    )


_TITLE_SLASH_SPACING_RE = re.compile(r"(?<=[^\s/])/\s+(?=[^\s/])|(?<=[^\s/])\s+/(?=[^\s/])")


def normalize_title_slash_spacing(value: Any) -> str:
    """Balance spacing around a title slash only when the source has one-sided whitespace."""

    text = clean_text(value)
    if not text or "/" not in text:
        return text
    return _TITLE_SLASH_SPACING_RE.sub(" / ", text)


def sanitize_public_text(value: Any) -> str:
    text = _unescape_if_needed(clean_text(value))
    if not text:
        return ""
    stripped = _strip_html_tags(text)
    normalized = _collapse_whitespace(stripped)
    if not normalized:
        return ""
    if "<" in normalized or ">" in normalized:
        return ""
    lowered = normalized.lower()
    if lowered in {"div", "/div", "span", "/span", "cb", "location", "title"}:
        return ""
    return normalized


def _normalize_country_acceptance_token_impl(value: Any) -> str:
    text = sanitize_public_text(value)
    if not text:
        return ""
    normalized = unicodedata.normalize("NFD", text)
    return re.sub(r"[^a-z0-9]", "", re.sub(r"[\u0300-\u036f]", "", normalized.lower()))


_normalize_country_acceptance_token_cached = lru_cache(maxsize=TEXT_NORMALIZATION_CACHE_SIZE)(
    _normalize_country_acceptance_token_impl
)


def normalize_country_acceptance_token(value: Any) -> str:
    """NFD-folded alphanumeric token; memoised on the string because the fold is not cheap."""

    if isinstance(value, str) and not LEGACY_NORMALIZATION:
        return _normalize_country_acceptance_token_cached(value)
    return _normalize_country_acceptance_token_impl(value)


def normalize_city_noise_text(value: Any) -> str:
    text = sanitize_public_text(value)
    if not text:
        return ""
    return _collapse_whitespace(text).lower()


@lru_cache(maxsize=1)
def load_country_acceptance_contract() -> dict[str, Any]:
    raw = json.loads(
        _resolve_contract_path(COUNTRY_ACCEPTANCE_CONTRACT_NAME).read_text(encoding="utf-8")
    )
    exact_label_map: dict[str, str] = {}
    for label in raw.get("acceptedExactLabels", []) or []:
        token = normalize_country_acceptance_token(label)
        text = sanitize_public_text(label)
        if token and text and token not in exact_label_map:
            exact_label_map[token] = text

    # `countryNameByCode` is the contract's other canonical label list, and ten of
    # its names are absent from acceptedExactLabels: Anguilla, Bermuda, European
    # Union, Gibraltar, Greenland, Hong Kong, Isle of Man, Macau, Montserrat and
    # Puerto Rico. sanitize_country_text rejected those as
    # `invalid_country_semantic_noise` despite the contract listing them.
    #
    # Kept in a separate map, NOT merged into exactLabelMap: looks_like_country_token
    # reads that map to decide whether a location string is a country or a city, and
    # tests pin `Greenland`/`Bermuda`/`Gibraltar`/`Hong Kong` as a *city* whose country
    # is inferred. Widening exactLabelMap silently flipped all five to country.
    alias_to_canonical: dict[str, str] = {}
    for alias, canonical in (raw.get("normalizeAliasesToValue", {}) or {}).items():
        token = normalize_country_acceptance_token(alias)
        text = sanitize_public_text(canonical)
        if token and text and token not in alias_to_canonical:
            alias_to_canonical[token] = text

    return {
        "version": int(raw.get("version") or 1),
        "exactLabelMap": exact_label_map,
        "aliasToCanonical": alias_to_canonical,
    }


@lru_cache(maxsize=1)
def _country_contract_names() -> dict[str, str]:
    """Country names from ``countryNameByCode``, tokenised.

    Ten of these never appear in ``acceptedExactLabels`` — Anguilla, Bermuda,
    European Union, Gibraltar, Greenland, Hong Kong, Isle of Man, Macau,
    Montserrat, Puerto Rico — so ``sanitize_country_text`` rejected territories the
    contract itself lists.

    Deliberately NOT folded into ``exactLabelMap``: that map feeds
    ``looks_like_country_token``, which decides whether a location string is a
    country or a city, and tests pin Greenland/Bermuda/Gibraltar/Hong Kong/Isle of
    Man as a *city* whose country is inferred. Widening it flipped all five to
    country and emptied their city field.

    Also not part of ``load_country_acceptance_contract``'s return value, which
    ``test_location_sanitizer_parity`` pins to the frontend mirror.
    """
    raw = json.loads(
        _resolve_contract_path(COUNTRY_ACCEPTANCE_CONTRACT_NAME).read_text(encoding="utf-8")
    )
    names: dict[str, str] = {}
    for label in country_code_to_name(raw).values():
        token = normalize_country_acceptance_token(label)
        text = sanitize_public_text(label)
        if token and text and token not in names:
            names[token] = text
    return names


@lru_cache(maxsize=1)
def load_city_noise_contract() -> dict[str, Any]:
    raw = json.loads(_resolve_contract_path(CITY_NOISE_CONTRACT_NAME).read_text(encoding="utf-8"))

    def _load_fragments(values: Any) -> list[str]:
        fragments: list[str] = []
        seen: set[str] = set()
        for value in values or []:
            text = normalize_city_noise_text(value)
            if not text or text in seen:
                continue
            seen.add(text)
            fragments.append(text)
        return fragments

    def _load_country_hints(values: Any) -> dict[str, str]:
        hints: dict[str, str] = {}
        if not isinstance(values, dict):
            return hints
        for key, value in values.items():
            city_key = normalize_city_noise_text(key)
            country = clean_text(value)
            if city_key and country:
                hints[city_key] = country
        return hints

    return {
        "version": int(raw.get("version") or 1),
        "proseFragments": _load_fragments(raw.get("proseFragments")),
        "sentencePrefixes": _load_fragments(raw.get("sentencePrefixes")),
        "placeholderFragments": _load_fragments(raw.get("placeholderFragments")),
        "knownJunkTokens": _load_fragments(raw.get("knownJunkTokens")),
        "cityFilterAllowedTokens": _load_fragments(raw.get("cityFilterAllowedTokens")),
        "cityFilterRejectedTokens": _load_fragments(raw.get("cityFilterRejectedTokens")),
        "cityFilterRejectedFragments": _load_fragments(raw.get("cityFilterRejectedFragments")),
        "cityFilterRejectedPrefixes": _load_fragments(raw.get("cityFilterRejectedPrefixes")),
        "cityFilterSplitCountryHints": _load_country_hints(raw.get("cityFilterSplitCountryHints")),
    }


def _matches_city_sentence_prefix(text: str, prefix: str) -> bool:
    if not text or not prefix or not text.startswith(prefix):
        return False
    if len(text) == len(prefix):
        return True
    return not text[len(prefix)].isalnum()


def _is_city_noise_fragment_impl(value: Any) -> bool:
    text = normalize_city_noise_text(value)
    if not text:
        return False
    contract = load_city_noise_contract()
    if text in contract["knownJunkTokens"]:
        return True
    if any(fragment and fragment in text for fragment in contract["proseFragments"]):
        return True
    if any(fragment and fragment in text for fragment in contract["placeholderFragments"]):
        return True
    return any(
        _matches_city_sentence_prefix(text, prefix) for prefix in contract["sentencePrefixes"]
    )


_is_city_noise_fragment_cached = lru_cache(maxsize=TEXT_NORMALIZATION_CACHE_SIZE)(
    _is_city_noise_fragment_impl
)


def is_city_noise_fragment(value: Any) -> bool:
    """Pure contract lookup; memoised because the fragment scan walks the whole contract."""

    if isinstance(value, str) and not LEGACY_NORMALIZATION:
        return _is_city_noise_fragment_cached(value)
    return _is_city_noise_fragment_impl(value)


def _city_filter_contract_rejection(normalized: str, contract: dict[str, Any]) -> str:
    if normalized in contract["cityFilterRejectedTokens"]:
        return "known_non_city"
    if any(
        _matches_city_sentence_prefix(normalized, prefix)
        for prefix in contract["cityFilterRejectedPrefixes"]
    ):
        return "prose_or_navigation"
    if any(
        fragment and fragment in normalized for fragment in contract["cityFilterRejectedFragments"]
    ):
        return "prose_or_navigation"
    return ""


def _is_ambiguous_city_filter_code(text: str, normalized: str) -> bool:
    return (
        len(text) == 2
        and text.isalpha()
        and text.upper() == text
        and normalized not in CITY_FILTER_TWO_LETTER_ALLOWLIST
    )


def _classify_city_filter_rejection_impl(value: Any) -> str:
    text = sanitize_public_text(value)
    if not text:
        return "empty"
    normalized = normalize_city_noise_text(text)
    contract = load_city_noise_contract()
    if normalized in contract["cityFilterAllowedTokens"]:
        return ""
    if invalid_location_reason(text, field_name="city"):
        return "semantic_location_noise"
    if CITY_FILTER_TIME_RE.fullmatch(text):
        return "time_fragment"
    if CITY_FILTER_CSS_UNIT_RE.search(text) and not re.search(r"\b(?:st|saint)\.", text, re.I):
        return "css_fragment"
    contract_rejection = _city_filter_contract_rejection(normalized, contract)
    if contract_rejection:
        return contract_rejection
    if CITY_FILTER_OR_BUNDLE_RE.search(text):
        return "compound_non_city"
    if _is_ambiguous_city_filter_code(text, normalized):
        return "ambiguous_code"
    return ""


_classify_city_filter_rejection_cached = lru_cache(maxsize=TEXT_NORMALIZATION_CACHE_SIZE)(
    _classify_city_filter_rejection_impl
)


def classify_city_filter_rejection(value: Any) -> str:
    """Pure; memoised because one fragment is reclassified several times along the parse chain."""

    if isinstance(value, str) and not LEGACY_NORMALIZATION:
        return _classify_city_filter_rejection_cached(value)
    return _classify_city_filter_rejection_impl(value)


def _city_filter_country_key(value: Any) -> str:
    text = clean_text(value)
    if not text or norm_text(text) in {"unknown", "remote", "worldwide", "hybrid", "onsite"}:
        return ""
    country, _reason = sanitize_country_text(text)
    if not country or norm_text(country) in {"unknown", "remote", "worldwide", "hybrid", "onsite"}:
        return ""
    return normalize_country(country)


def _city_filter_compound_parts(value: Any) -> list[str]:
    text = sanitize_public_text(value)
    if not text:
        return []
    parts = [sanitize_public_text(part) for part in CITY_FILTER_COMPOUND_SPLIT_RE.split(text)]
    parts = [part for part in parts if part]
    if len(parts) < 2 or len(parts) > 4:
        return []
    return parts


def _get_city_filter_option_values_impl(value: Any, country: Any = "") -> tuple[str, ...]:
    text = sanitize_public_text(value)
    if not text:
        return ()
    rejection = classify_city_filter_rejection(text)
    if not rejection:
        return (text,)
    if rejection != "compound_non_city":
        return ()
    country_key = _city_filter_country_key(country)
    if not country_key:
        return ()
    hints = load_city_noise_contract()["cityFilterSplitCountryHints"]
    parts = _city_filter_compound_parts(text)
    if not parts:
        return ()
    option_values: list[str] = []
    seen: set[str] = set()
    for part in parts:
        if classify_city_filter_rejection(part):
            return ()
        hinted_country = hints.get(normalize_city_noise_text(part), "")
        if not hinted_country or normalize_country(hinted_country) != country_key:
            return ()
        option_key = normalize_city_noise_text(part)
        if option_key in seen:
            continue
        seen.add(option_key)
        option_values.append(part)
    return tuple(option_values)


_get_city_filter_option_values_cached = lru_cache(maxsize=TEXT_NORMALIZATION_CACHE_SIZE)(
    _get_city_filter_option_values_impl
)


def get_city_filter_option_values(value: Any, country: Any = "") -> list[str]:
    """Memoised on ``(city, country)``; the caller gets a fresh list, never the cached tuple."""

    if isinstance(value, str) and isinstance(country, str) and not LEGACY_NORMALIZATION:
        return list(_get_city_filter_option_values_cached(value, country))
    return list(_get_city_filter_option_values_impl(value, country))


def _resolve_country_acceptance_value_impl(value: Any) -> str:
    token = normalize_country_acceptance_token(value)
    if not token:
        return ""
    contract = load_country_acceptance_contract()
    alias_map = contract["aliasToCanonical"]
    exact_map = contract["exactLabelMap"]
    return str(alias_map.get(token) or exact_map.get(token, ""))


_resolve_country_acceptance_value_cached = lru_cache(maxsize=TEXT_NORMALIZATION_CACHE_SIZE)(
    _resolve_country_acceptance_value_impl
)


def resolve_country_acceptance_value(value: Any) -> str:
    """Two contract lookups over an NFD fold; pure, so the fold is paid once per distinct label."""

    if isinstance(value, str) and not LEGACY_NORMALIZATION:
        return _resolve_country_acceptance_value_cached(value)
    return _resolve_country_acceptance_value_impl(value)


def resolve_country_contract_name(value: Any) -> str:
    """Country name from the contract's ``countryNameByCode`` list.

    Deliberately separate from :func:`resolve_country_acceptance_value`, which also
    feeds city/country disambiguation. This only answers "is this a country the
    contract names?", so accepting a label here cannot reclassify a city.
    """
    token = normalize_country_acceptance_token(value)
    if not token:
        return ""
    return str(_country_contract_names().get(token, ""))


def _looks_like_country_token_impl(value: Any) -> bool:
    token = clean_text(value)
    if not token:
        return False
    lowered = token.lower()
    if lowered in COUNTRY_NAME_TO_CODE:
        return True
    if lowered in COUNTRY_TOKEN_ALIASES:
        return True
    if resolve_country_acceptance_value(token):
        return True
    return len(token) == 2 and token.isalpha()


_looks_like_country_token_cached = lru_cache(maxsize=TEXT_NORMALIZATION_CACHE_SIZE)(
    _looks_like_country_token_impl
)


def looks_like_country_token(value: Any) -> bool:
    """Pure predicate; memoised because it runs once per fragment per parse attempt."""

    if isinstance(value, str) and not LEGACY_NORMALIZATION:
        return _looks_like_country_token_cached(value)
    return _looks_like_country_token_impl(value)


def _uppercase_country_input(text: str) -> str | None:
    if len(text) != 2 or not text.isascii() or not text.isalpha() or text != text.upper():
        return None
    if text == "UK":
        return "GB"
    return normalize_country(text)


def sanitize_country_text(value: Any) -> tuple[str, str]:
    text = sanitize_public_text(value)
    if not text:
        return "", ""
    code = _uppercase_country_input(text)
    if code is not None:
        return code, ""
    if norm_text(text) in {"unknown", "n/a", "na", "none", "null", "remote"}:
        return "", ""
    resolved = resolve_country_acceptance_value(text)
    if resolved:
        normalized = normalize_country(resolved)
        if normalized and normalized != "Remote":
            return normalized, ""
    normalized = normalize_country(text)
    if normalized and normalized != text:
        return normalized, ""
    if normalized in set(COUNTRY_NAME_TO_CODE.values()) or text.lower() in COUNTRY_NAME_TO_CODE:
        return normalized, ""
    reason = invalid_location_reason(text, field_name="country")
    if reason:
        return "", reason
    # Names the contract lists in countryNameByCode but not in acceptedExactLabels.
    contract_name = resolve_country_contract_name(text)
    if contract_name:
        return normalize_country(contract_name), ""
    return "", "invalid_country_semantic_noise"


def has_html_like_fragment(value: Any) -> bool:
    text = unescape(clean_text(value))
    if not text:
        return False
    return bool(HTML_TAG_RE.search(text) or HTML_LIKE_RE.search(text))


def _invalid_location_basic_reason(text: str, *, field_name: str) -> str:
    if field_name == "city" and normalize_city_noise_text(text) in LOWERCASE_CITY_NOISE_TOKENS:
        return f"invalid_{field_name}_semantic_noise"
    if field_name == "city" and len(text) == 1 and text.isalpha() and text.islower():
        return f"invalid_{field_name}_semantic_noise"
    if field_name == "city" and resolve_country_acceptance_value(text):
        return f"invalid_{field_name}_semantic_noise"
    if text.isdigit():
        return f"invalid_{field_name}_semantic_noise"
    if not any(char.isalnum() for char in text):
        return f"invalid_{field_name}_semantic_noise"
    return ""


def _invalid_location_length_reason(text: str, *, field_name: str) -> str:
    if len(text) > 120:
        return f"invalid_{field_name}_semantic_overlong"
    if len(text) > 72 and (text.count(",") >= 3 or text.count(";") >= 2):
        return f"invalid_{field_name}_semantic_multi_location_blob"
    if len(text) > 48 and (text.count("・") >= 2 or text.count("※") >= 1):
        return f"invalid_{field_name}_semantic_bullet_noise"
    if len(text) > 48 and len(SENTENCE_BREAK_RE.findall(text)) >= 2:
        return f"invalid_{field_name}_semantic_sentence_noise"
    return ""


def _invalid_location_pattern_reason(text: str, *, field_name: str) -> str:
    if LOCATION_CSS_NOISE_RE.search(text):
        return f"invalid_{field_name}_semantic_noise"
    if any(pattern.search(text) for pattern in LOCATION_NOISE_PATTERNS):
        return f"invalid_{field_name}_semantic_noise"
    if LOCATION_ADDRESS_NOISE_RE.search(text):
        return f"invalid_{field_name}_semantic_noise"
    if "," in text and LOCATION_POSTAL_CODE_RE.search(text):
        return f"invalid_{field_name}_semantic_noise"
    if LOCATION_SCRIPT_NOISE_RE.search(text):
        return f"invalid_{field_name}_semantic_noise"
    if text.count(",") >= 3 and LOCATION_ROLE_BLOB_RE.search(text):
        return f"invalid_{field_name}_semantic_noise"
    if LOCATION_ROLE_BLOB_RE.search(text) and ("(" in text or ")" in text):
        return f"invalid_{field_name}_semantic_noise"
    return ""


def _invalid_location_punctuation_reason(text: str, *, field_name: str) -> str:
    if "/" in text:
        return f"invalid_{field_name}_semantic_noise"
    if text.endswith(","):
        return f"invalid_{field_name}_semantic_noise"
    if text.startswith("#"):
        return f"invalid_{field_name}_semantic_noise"
    if '"' in text and ":" in text:
        return f"invalid_{field_name}_semantic_noise"
    if "{" in text or "}" in text:
        return f"invalid_{field_name}_semantic_noise"
    return ""


def _invalid_location_reason_impl(value: Any, field_name: str = "city") -> str:
    text = sanitize_public_text(value)
    if not text:
        return ""
    if (
        field_name == "city"
        and normalize_city_noise_text(text) in load_city_noise_contract()["cityFilterAllowedTokens"]
    ):
        return ""
    lowered = norm_text(text)
    if field_name == "city" and (
        lowered in CITY_FILTER_ONLY_TOKENS
        or lowered.startswith("(none)")
        or CITY_FILTER_DATE_NOISE_RE.search(text)
        or CITY_FILTER_COUNTRY_CODE_BUNDLE_RE.search(text)
    ):
        return f"invalid_{field_name}_semantic_noise"
    if lowered in {"unknown", "n/a", "na", "none"}:
        return ""
    if lowered in REMOTEISH_TOKENS:
        return ""
    for check in (
        _invalid_location_basic_reason,
        _invalid_location_length_reason,
        _invalid_location_pattern_reason,
        _invalid_location_punctuation_reason,
    ):
        reason = check(text, field_name=field_name)
        if reason:
            return reason
    if field_name == "city" and is_city_noise_fragment(text):
        return f"invalid_{field_name}_semantic_noise"
    return ""


_invalid_location_reason_cached = lru_cache(maxsize=TEXT_NORMALIZATION_CACHE_SIZE)(
    _invalid_location_reason_impl
)


def invalid_location_reason(value: Any, *, field_name: str = "city") -> str:
    """Pure; memoised because every location fragment is judged several times per parse."""

    if isinstance(value, str) and not LEGACY_NORMALIZATION:
        return _invalid_location_reason_cached(value, field_name)
    return _invalid_location_reason_impl(value, field_name=field_name)


def sanitize_location_text(value: Any, *, field_name: str = "city") -> tuple[str, str]:
    text = sanitize_public_text(value)
    if not text:
        return "", ""
    if field_name == "country":
        return sanitize_country_text(text)
    if norm_text(text) in REMOTEISH_TOKENS:
        return "", ""
    reason = invalid_location_reason(text, field_name=field_name)
    if reason:
        return "", reason
    return text, ""


def _normalize_url_uncached(raw: str) -> str:
    """The normalisation itself; ``normalize_url`` decides whether to memoise it."""
    if not raw:
        return ""
    try:
        parsed = urlparse(raw)
    except ValueError:
        return ""
    if parsed.scheme not in {"http", "https"}:
        return ""
    pairs = []
    for key, values in parse_qs(parsed.query, keep_blank_values=True).items():
        lower_key = key.lower()
        if lower_key.startswith("utm_") or lower_key in TRACKING_QUERY_KEYS:
            continue
        for value in values:
            pairs.append((key, value))
    pairs.sort(key=lambda item: (item[0].lower(), item[1]))
    query = urlencode(pairs, doseq=True)
    path = parsed.path.rstrip("/") or "/"
    return urlunparse((parsed.scheme.lower(), parsed.netloc.lower(), path, "", query, ""))


_normalize_url_cached = lru_cache(maxsize=URL_NORMALIZATION_CACHE_SIZE)(_normalize_url_uncached)


def normalize_url(url: Any) -> str:
    """This URL's canonical form, memoised on the cleaned URL.

    The key is ``clean_text(url)`` -- the exact string the uncached body would derive before it
    does any work -- so the cache cannot hold an input the function did not already re-derive, and
    every non-string input lands on the same key its cleaned form would. The recorded run calls
    this ~3.2 million times for far fewer distinct URLs, dragging ``urlparse``/``parse_qs``/
    ``urlencode``/``urlunparse`` along each time; the strings it returns are immutable, so sharing
    one cached result between callers is observably the same value.
    """
    raw = clean_text(url)
    if LEGACY_URL_NORMALIZATION:
        return _normalize_url_uncached(raw)
    return _normalize_url_cached(raw)
