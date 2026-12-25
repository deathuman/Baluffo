"""Location/city filtering guardrails for pipeline output finalization.

AI boundary owns: final-location entry cleaning, city-filter rejection classification,
and location quality guardrail application on final output rows.
AI boundary implement in: this file for location guardrails; report writing, lifecycle,
and availability finalization live in sibling finalize_* leaves coordinated by
``pipeline_finalize.py``.
AI boundary search before contracts: pipeline finalization tests and fetch-report location fields.
AI boundary verify: `npm run lint:repo-guardrails` plus focused pipeline finalization tests.
"""

from __future__ import annotations

import re
import unicodedata
from collections import Counter
from functools import lru_cache
from typing import Any

from src.jobs.adapters.location_rules import site_text_location_reason
from src.jobs.adapters.parsers.location import (
    normalize_location_details,
    parse_generic_location_fields,
)
from src.jobs.location_lookup import (
    is_valid_country_code,
    lookup_city_country,
    valid_country_codes,
)
from src.jobs.text_utils import (
    classify_city_filter_rejection,
    clean_text,
    get_city_filter_option_values,
    norm_text,
    sanitize_location_text,
)
from src.jobs.text_utils import (
    location_summary_from_entries as _location_summary_from_clean_entries,
)

_MISSING_COUNTRY_PLACEHOLDERS = {
    "",
    "unknown",
    "n/a",
    "na",
    "none",
    "null",
    "blank",
    "undefined",
}
_REMOTE_WORK_TYPES = {"", "onsite", "on-site", "on site"}
_REMOTE_LOCATION_TOKENS = {
    "remote",
    "fully remote",
    "remote first",
    "work from home",
    "wfh",
    "worldwide",
    "anywhere",
    "global",
}
_REMOTE_PHRASE_RE = re.compile(r"\bremote(?:[- ]first)?\b", re.I)
_LOCATION_SEPARATOR_RE = re.compile(r"\s*[,/|;]\s*|\s+[–—-]\s+")
_TITLE_LOCATION_SEPARATOR_RE = re.compile(r"\s+[-–—|]\s+|\s*[,/／]\s*")
_TITLE_LOCATION_ROLE_ACRONYMS = frozenset({"AI", "FX", "II", "IP", "QA", "TD", "UI", "UX"})


@lru_cache(maxsize=1)
def _valid_country_codes() -> frozenset[str]:
    return frozenset(valid_country_codes())


def _is_invalid_alpha2_country(value: str) -> bool:
    if not re.fullmatch(r"[A-Za-z]{2}", value):
        return False
    return not is_valid_country_code(value.upper())


def _is_missing_country_placeholder(value: Any) -> bool:
    return norm_text(value) in _MISSING_COUNTRY_PLACEHOLDERS


def _is_remote_marker(value: Any) -> bool:
    text = norm_text(value)
    if not text:
        return False
    if text in _REMOTE_LOCATION_TOKENS:
        return True
    return bool(_REMOTE_PHRASE_RE.search(text))


def _has_remote_location_marker(row: dict[str, Any]) -> bool:
    raw_locations = row.get("locations")
    values = [
        row.get("city"),
        row.get("country"),
        row.get("locationSummary"),
        row.get("workType"),
    ]
    if isinstance(raw_locations, list):
        for item in raw_locations:
            if isinstance(item, dict):
                values.extend((item.get("city"), item.get("country")))
            else:
                values.append(item)
    return any(_is_remote_marker(value) for value in values)


def _usable_country_text(value: Any) -> tuple[str, str]:
    raw = clean_text(value)
    if not raw or _is_missing_country_placeholder(raw) or _is_remote_marker(raw):
        return "", ""
    cleaned, reason = sanitize_location_text(raw, field_name="country")
    if not cleaned:
        return "", reason or "cleaned_country"
    if cleaned.upper() == "UK":
        cleaned = "GB"
    if _is_invalid_alpha2_country(cleaned):
        return "", "invalid_country_code"
    if norm_text(cleaned) in {"hybrid", "onsite", "on-site"}:
        return "", "invalid_country_semantic_noise"
    site_reason = site_text_location_reason(cleaned)
    if site_reason:
        return "", site_reason
    return cleaned, ""


def _city_matches_company(city: str, row: dict[str, Any]) -> bool:
    company = clean_text(row.get("company"))
    if not company or norm_text(company) in {"unknown", "unknown studio"}:
        return False
    city_key = norm_text(city)
    company_key = norm_text(company)
    if not city_key or not company_key:
        return False
    if city_key == company_key:
        return True
    if lookup_city_country(city):
        return False
    city_tokens = set(city_key.split())
    company_tokens = set(company_key.split())
    if len(city_tokens) == 1 and city_tokens <= company_tokens:
        return True
    return company_key in city_key


_PIPE_FRAGMENT_ALLOWED_PUNCTUATION = frozenset(" ,.'’-")
_PIPE_FRAGMENT_CONNECTORS = frozenset(
    {
        "a",
        "am",
        "an",
        "and",
        "da",
        "de",
        "del",
        "den",
        "der",
        "di",
        "do",
        "dos",
        "du",
        "el",
        "in",
        "la",
        "le",
        "of",
        "or",
        "sur",
        "the",
        "van",
        "von",
        "y",
    }
)
_CITY_FOLD_TABLE = str.maketrans(
    {
        "ø": "o",
        "Ø": "O",
        "ł": "l",
        "Ł": "L",
        "đ": "d",
        "Đ": "D",
        "ð": "d",
        "Ð": "D",
        "æ": "ae",
        "Æ": "ae",
        "œ": "oe",
        "Œ": "oe",
        "ß": "ss",
    }
)
_CITY_NAME_EQUIVALENCE = {
    "kobenhavn": "copenhagen",
    "kjobenhavn": "copenhagen",
    "munchen": "munich",
    "muenchen": "munich",
    "warszawa": "warsaw",
    "praha": "prague",
    "wien": "vienna",
    "roma": "rome",
    "lisboa": "lisbon",
    "bruxelles": "brussels",
    "brussel": "brussels",
    "goteborg": "gothenburg",
    "geneve": "geneva",
}


def _canonical_city_name_key(city: str) -> str:
    folded = unicodedata.normalize("NFKD", city.translate(_CITY_FOLD_TABLE)).lower()
    folded = "".join(char for char in folded if not unicodedata.combining(char))
    key = re.sub(r"[^a-z0-9]+", " ", folded).strip()
    return _CITY_NAME_EQUIVALENCE.get(key, key)


def _has_unbalanced_location_brackets(text: str) -> bool:
    return any(
        text.count(opening) != text.count(closing)
        for opening, closing in (("(", ")"), ("[", "]"), ("{", "}"))
    )


def _pipe_fragment_has_lowercase_prose(city: str) -> bool:
    if lookup_city_country(city):
        return False
    alpha_words = re.findall(r"[^\W\d_]+", city, flags=re.UNICODE)
    return any(word.islower() and word not in _PIPE_FRAGMENT_CONNECTORS for word in alpha_words)


def _is_clean_pipe_fragment(fragment: str) -> bool:
    text = clean_text(fragment)
    if not text or "|" in text or ";" in text:
        return False
    if _has_unbalanced_location_brackets(text):
        return False
    if any(char.isdigit() for char in text):
        return False
    if any(
        not (char.isalpha() or char.isspace() or char in _PIPE_FRAGMENT_ALLOWED_PUNCTUATION)
        for char in text
    ):
        return False
    city, _country, _work = parse_generic_location_fields(text)
    if not city:
        return False
    if _pipe_fragment_has_lowercase_prose(city):
        return False
    if site_text_location_reason(city) or classify_city_filter_rejection(city):
        return False
    return True


def _first_clean_pipe_fragment(raw: Any) -> str:
    text = clean_text(raw)
    if "|" not in text:
        return text
    for fragment in text.split("|"):
        cleaned = clean_text(fragment)
        if cleaned and _is_clean_pipe_fragment(cleaned):
            return cleaned
    return ""


def _clean_city_candidate(city: Any, row: dict[str, Any]) -> tuple[str, str]:
    raw = clean_text(city)
    if not raw or _is_missing_country_placeholder(raw) or _is_remote_marker(raw):
        return "", ""
    if "|" in raw:
        raw = _first_clean_pipe_fragment(raw)
        if not raw:
            return "", "invalid_city_semantic_noise"
    if any(separator in raw for separator in (",", ";", "|")):
        return "", "invalid_city_semantic_noise"
    cleaned, reason = sanitize_location_text(raw, field_name="city")
    if not cleaned:
        return "", reason or "cleaned_city"
    if _has_unbalanced_location_brackets(cleaned):
        return "", "invalid_city_semantic_noise"
    if site_text_location_reason(cleaned):
        return "", site_text_location_reason(cleaned)
    filter_reason = classify_city_filter_rejection(cleaned)
    if filter_reason:
        return "", filter_reason
    if _city_matches_company(cleaned, row):
        return "", "company_bleed"
    return cleaned, ""


def _expand_city_options(city: str, country: str) -> list[str]:
    if not city:
        return [""]
    if classify_city_filter_rejection(city) != "compound_non_city":
        return [city]
    options = get_city_filter_option_values(city, country)
    return options or [city]


def _country_for_city(city: str, country: str) -> str:
    if country:
        return country
    looked_up = lookup_city_country(city)
    if looked_up and is_valid_country_code(looked_up):
        return looked_up
    return ""


def _parse_pair_entries(
    raw_city: Any,
    raw_country: Any,
    row: dict[str, Any],
    work_state: dict[str, Any],
) -> list[dict[str, str]]:
    city_text = _first_clean_pipe_fragment(raw_city)
    country_text = clean_text(raw_country)
    usable_country, _ = _usable_country_text(country_text)
    parsed_locations: list[dict[str, Any]] = []
    parsed_work = ""
    if city_text:
        city_details = normalize_location_details(city_text)
        combined_text = (
            f"{city_text}, {usable_country}" if city_text and usable_country else city_text
        )
        combined_details = normalize_location_details(combined_text)
        _, _, combined_work = parse_generic_location_fields(combined_text)
        _, _, city_work = parse_generic_location_fields(city_text)
        parsed_work = combined_work or city_work
        city_entries = city_details.get("locations") or []
        combined_entries = combined_details.get("locations") or []
        if (
            city_entries
            and _LOCATION_SEPARATOR_RE.search(city_text)
            and any(clean_text(item.get("country")) for item in city_entries)
        ):
            parsed_locations = city_entries
        else:
            parsed_locations = combined_entries or city_entries
        if not parsed_locations:
            city_country, _ = _usable_country_text(city_details.get("country"))
            if city_country:
                parsed_locations = [{"city": "", "country": city_country}]
    if parsed_work:
        work_state["parsed_work"] = parsed_work
    if not parsed_locations and usable_country:
        parsed_locations = [{"city": "", "country": usable_country}]
    return _clean_parsed_entries(parsed_locations, row)


def _clean_parsed_entries(
    parsed_locations: list[dict[str, Any]],
    row: dict[str, Any],
) -> list[dict[str, str]]:
    entries: list[dict[str, str]] = []
    for item in parsed_locations:
        if not isinstance(item, dict):
            continue
        raw_city = clean_text(item.get("city"))
        raw_country = clean_text(item.get("country"))
        country, _ = _usable_country_text(raw_country)
        for option in _expand_city_options(raw_city, country):
            city, _ = _clean_city_candidate(option, row)
            entry_country = _country_for_city(city, country)
            if city or entry_country:
                entries.append({"city": city, "country": entry_country})
    return _dedupe_location_entries(entries)


def _dedupe_location_entries(entries: list[dict[str, str]]) -> list[dict[str, str]]:
    result: list[dict[str, str]] = []
    for entry in entries:
        city = clean_text(entry.get("city"))
        country = clean_text(entry.get("country"))
        if not city and not country:
            continue
        key = "|".join([norm_text(city), norm_text(country)])
        if any(
            "|".join([norm_text(existing.get("city")), norm_text(existing.get("country"))]) == key
            for existing in result
        ):
            continue
        if city and not country:
            matching_with_country = next(
                (
                    existing
                    for existing in result
                    if norm_text(existing.get("city")) == norm_text(city)
                    and clean_text(existing.get("country"))
                ),
                None,
            )
            if matching_with_country:
                continue
        if city and country:
            blank_match = next(
                (
                    existing
                    for existing in result
                    if norm_text(existing.get("city")) == norm_text(city)
                    and not clean_text(existing.get("country"))
                ),
                None,
            )
            if blank_match is not None:
                blank_match["country"] = country
                continue
        result.append({"city": city, "country": country})
    return result


def _raw_location_pairs(raw_locations: Any) -> list[tuple[Any, Any]]:
    if not isinstance(raw_locations, list):
        return []
    pairs: list[tuple[Any, Any]] = []
    for item in raw_locations:
        if isinstance(item, dict):
            pairs.append((item.get("city"), item.get("country")))
        elif clean_text(item):
            pairs.append((item, ""))
    return pairs


def _entries_from_pairs(
    pairs: list[tuple[Any, Any]],
    row: dict[str, Any],
    work_state: dict[str, Any],
) -> list[dict[str, str]]:
    entries: list[dict[str, str]] = []
    for city, country in pairs:
        entries.extend(_parse_pair_entries(city, country, row, work_state))
    return _dedupe_location_entries(entries)


def _target_summary(entries: list[dict[str, str]], pure_remote: bool) -> str:
    if pure_remote:
        country = next(
            (clean_text(item.get("country")) for item in entries if item.get("country")),
            "",
        )
        return f"Remote, {country}" if country else "Remote"
    return _location_summary_from_clean_entries(entries)


def _is_pure_remote(
    entries: list[dict[str, str]],
    work_state: dict[str, Any],
    remote_marker: bool,
) -> bool:
    has_city = any(clean_text(item.get("city")) for item in entries)
    if has_city:
        return False
    if remote_marker or work_state.get("remote") or work_state.get("parsed_work") == "Remote":
        return True
    return False


def _pipe_summary_is_duplicate_pair(raw_summary: str) -> bool:
    if "|" not in raw_summary:
        return False
    fragments = [clean_text(part) for part in raw_summary.split("|") if clean_text(part)]
    if len(fragments) < 2 or not all(_is_clean_pipe_fragment(part) for part in fragments):
        return False
    parsed = [parse_generic_location_fields(part) for part in fragments]
    if not all(city for city, _country, _work in parsed):
        return False
    city_keys = {_canonical_city_name_key(city) for city, _country, _work in parsed}
    return len(city_keys) == 1


def _title_location_candidate(title: Any) -> str:
    text = clean_text(title)
    if not text:
        return ""
    candidate = clean_text(_TITLE_LOCATION_SEPARATOR_RE.split(text)[-1])
    if not candidate or len(candidate) > 40:
        return ""
    if any(char.isdigit() or char in "()[]{}&;|" for char in candidate):
        return ""
    if not all(char.isalpha() or char in " .'’-–—" for char in candidate):
        return ""
    if candidate.upper() in _TITLE_LOCATION_ROLE_ACRONYMS:
        return ""
    city, country, work = parse_generic_location_fields(candidate)
    if work or (not city and not country):
        return ""
    if city and not lookup_city_country(city):
        return ""
    return candidate


def _rebuild_row_locations(
    row: dict[str, Any],
) -> tuple[list[dict[str, str]], str, str, str, str]:
    raw_locations = row.get("locations")
    raw_city = clean_text(row.get("city"))
    raw_country = clean_text(row.get("country"))
    raw_summary = clean_text(row.get("locationSummary"))
    work_state: dict[str, Any] = {"remote": False}
    pairs = _raw_location_pairs(raw_locations)
    entries: list[dict[str, str]] = []
    if pairs:
        entries = _entries_from_pairs(pairs, row, work_state)
    if entries and _pipe_summary_is_duplicate_pair(raw_summary):
        first_summary = _first_clean_pipe_fragment(raw_summary)
        collapsed = (
            _entries_from_pairs([(first_summary, "")], row, work_state) if first_summary else []
        )
        if collapsed:
            entries = collapsed
    if not entries:
        entries = _entries_from_pairs([(raw_city, raw_country)], row, work_state)
    if not entries and raw_summary:
        entries = _entries_from_pairs([(raw_summary, "")], row, work_state)
    if not entries and not pairs and not raw_city and not raw_country and not raw_summary:
        title_candidate = _title_location_candidate(row.get("title"))
        if title_candidate:
            entries = _entries_from_pairs([(title_candidate, "")], row, work_state)
    remote_marker = _has_remote_location_marker(row)
    pure_remote = _is_pure_remote(entries, work_state, remote_marker)
    summary = _target_summary(entries, pure_remote)
    primary = next(
        (item for item in entries if clean_text(item.get("country"))),
        entries[0] if entries else {"city": "", "country": ""},
    )
    return entries, primary["city"], primary["country"], summary, "Remote" if pure_remote else ""


def _append_location_guardrail_example(
    examples: list[dict[str, Any]],
    row: dict[str, Any],
    *,
    field: str,
    reason: str,
    value: Any,
) -> None:
    if len(examples) >= 20:
        return
    examples.append(
        {
            "company": clean_text(row.get("company")),
            "title": clean_text(row.get("title")),
            "source": clean_text(row.get("source")),
            "jobLink": clean_text(row.get("jobLink")),
            "field": field,
            "reason": reason,
            "value": clean_text(value),
        }
    )


def _country_change_reason(old_country: Any, new_country: str) -> str:
    raw = clean_text(old_country)
    if _is_invalid_alpha2_country(raw):
        return "invalid_country_code"
    if _is_remote_marker(raw):
        return "remote_country_removed"
    if _is_missing_country_placeholder(raw):
        return "cleaned_country_placeholder"
    if new_country:
        return "lookup_country"
    _, reason = _usable_country_text(raw)
    return reason or "cleaned_country"


def _city_change_reason(old_city: Any, row: dict[str, Any], new_city: str) -> str:
    raw = clean_text(old_city)
    if not raw:
        return "rebuilt_from_locations"
    if not new_city:
        _, reason = _clean_city_candidate(raw, row)
        if reason:
            return reason
    return "cleaned_city"


def _record_locations_diff(
    row: dict[str, Any],
    old_locations: Any,
    new_locations: list[dict[str, str]],
    *,
    field_counts: Counter[str],
    reason_counts: Counter[str],
    examples: list[dict[str, Any]],
) -> None:
    if old_locations == new_locations:
        return
    old_list = old_locations if isinstance(old_locations, list) else []
    field_counts["locations"] += 1
    reason_counts["cleaned_locations"] += 1
    _append_location_guardrail_example(
        examples,
        row,
        field="locations",
        reason="cleaned_locations",
        value=old_locations,
    )
    for index, old_item in enumerate(old_list):
        old_city = clean_text(old_item.get("city")) if isinstance(old_item, dict) else ""
        old_country = clean_text(old_item.get("country")) if isinstance(old_item, dict) else ""
        new_item = (
            new_locations[index] if index < len(new_locations) else {"city": "", "country": ""}
        )
        if old_city and old_city != new_item.get("city"):
            reason = _city_change_reason(old_city, row, new_item.get("city", ""))
            field_counts["locations.city"] += 1
            reason_counts[reason] += 1
        if old_country and old_country != new_item.get("country"):
            reason = _country_change_reason(old_country, new_item.get("country", ""))
            field_counts["locations.country"] += 1
            reason_counts[reason] += 1


def _apply_row_location_target(
    row: dict[str, Any],
    *,
    entries: list[dict[str, str]],
    city: str,
    country: str,
    summary: str,
    remote_work_type: str,
    field_counts: Counter[str],
    reason_counts: Counter[str],
    examples: list[dict[str, Any]],
) -> None:
    old_locations = row.get("locations")
    if isinstance(old_locations, list) or "locations" in row:
        _record_locations_diff(
            row,
            old_locations,
            entries,
            field_counts=field_counts,
            reason_counts=reason_counts,
            examples=examples,
        )
        if old_locations != entries:
            row["locations"] = [dict(item) for item in entries]
    for field_name, new_value in (("city", city), ("country", country)):
        old_value = clean_text(row.get(field_name))
        if old_value == new_value:
            continue
        reason = (
            _city_change_reason(row.get(field_name), row, new_value)
            if field_name == "city"
            else _country_change_reason(row.get(field_name), new_value)
        )
        old_field_value = row.get(field_name)
        row[field_name] = new_value
        field_counts[field_name] += 1
        reason_counts[reason] += 1
        _append_location_guardrail_example(
            examples,
            row,
            field=field_name,
            reason=reason,
            value=old_field_value,
        )
    old_summary = clean_text(row.get("locationSummary"))
    if old_summary != summary:
        row["locationSummary"] = summary
        reason = (
            "remote_summary" if summary.startswith("Remote") else "rebuilt_from_clean_locations"
        )
        field_counts["locationSummary"] += 1
        reason_counts[reason] += 1
        _append_location_guardrail_example(
            examples,
            row,
            field="locationSummary",
            reason=reason,
            value=old_summary,
        )
    if remote_work_type and norm_text(row.get("workType")) in _REMOTE_WORK_TYPES:
        old_work_type = clean_text(row.get("workType"))
        if old_work_type != remote_work_type:
            row["workType"] = remote_work_type
            field_counts["workType"] += 1
            reason_counts["remote_work_type"] += 1
            _append_location_guardrail_example(
                examples,
                row,
                field="workType",
                reason="remote_work_type",
                value=old_work_type,
            )


def _apply_final_location_quality_guardrail(rows: list[dict[str, Any]]) -> dict[str, Any]:
    field_counts: Counter[str] = Counter()
    reason_counts: Counter[str] = Counter()
    examples: list[dict[str, Any]] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        entries, city, country, summary, remote_work_type = _rebuild_row_locations(row)
        _apply_row_location_target(
            row,
            entries=entries,
            city=city,
            country=country,
            summary=summary,
            remote_work_type=remote_work_type,
            field_counts=field_counts,
            reason_counts=reason_counts,
            examples=examples,
        )
    return {
        "totalRows": len(rows),
        "invalidLocationFieldCount": int(sum(field_counts.values())),
        "fieldCounts": dict(field_counts),
        "reasonCounts": dict(reason_counts),
        "examples": examples,
    }


def _merge_refreshed_location_audit(
    rows: list[dict[str, Any]], audit: dict[str, Any]
) -> dict[str, Any]:
    refreshed = _apply_final_location_quality_guardrail(rows)
    if not int(refreshed.get("invalidLocationFieldCount") or 0):
        return audit
    return _merge_location_quality_audits(audit, refreshed)


def _merge_location_quality_audits(first: dict[str, Any], second: dict[str, Any]) -> dict[str, Any]:
    field_counts: Counter[str] = Counter(first.get("fieldCounts") or {})
    field_counts.update(second.get("fieldCounts") or {})
    reason_counts: Counter[str] = Counter(first.get("reasonCounts") or {})
    reason_counts.update(second.get("reasonCounts") or {})
    examples = list(first.get("examples") or [])
    examples.extend(list(second.get("examples") or []))
    return {
        "totalRows": max(int(first.get("totalRows") or 0), int(second.get("totalRows") or 0)),
        "invalidLocationFieldCount": int(
            int(first.get("invalidLocationFieldCount") or 0)
            + int(second.get("invalidLocationFieldCount") or 0)
        ),
        "fieldCounts": dict(field_counts),
        "reasonCounts": dict(reason_counts),
        "examples": examples[:20],
    }
