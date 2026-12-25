"""Source bundle and location accumulation state.

AI boundary owns: building ``sourceBundle`` and location state across rows during a
dedup pass, including working samples and elevation staleness rules.
AI boundary implement in: this leaf for state accumulation; record merging and
targeting live in sibling dedup_* leaves.
"""

from __future__ import annotations

from typing import Any

from src.jobs.adapters.parsers.location import normalize_location_details
from src.jobs.canonicalize import (
    clean_text,
    norm_text,
    normalize_url,
    to_iso,
)
from src.jobs.common.smartrecruiters_identity import posting_evidence_fields
from src.jobs.dedup_identity import (
    _LOCATION_DEDUP_WORKING_SAMPLE_LIMIT,
    _SOURCE_BUNDLE_OUTPUT_SAMPLE_LIMIT,
    _is_elevato_static_row,
    _is_elevato_url,
    _is_meaningful_location_value,
)
from src.jobs.text_utils import (
    distinct_source_count,
    get_city_filter_option_values,
)
from src.jobs.text_utils import (
    location_summary_from_entries as _location_summary_from_entries,
)


def _normalized_bundle_item(item: dict[str, Any]) -> dict[str, Any]:
    normalized: dict[str, Any] = {
        "source": clean_text(item.get("source")),
        "sourceJobId": clean_text(item.get("sourceJobId")),
        "jobLink": normalize_url(item.get("jobLink")),
        "postedAt": to_iso(item.get("postedAt")),
        "adapter": clean_text(item.get("adapter")),
        "studio": clean_text(item.get("studio")),
    }
    normalized.update(posting_evidence_fields(item))
    return normalized


def _bundle_key(item: dict[str, Any]) -> str:
    return "|".join(
        [
            norm_text(item.get("source")),
            norm_text(item.get("sourceJobId")),
            norm_text(item.get("jobLink")),
        ]
    )


def _merge_bundle_entry_evidence(existing: dict[str, Any], incoming: dict[str, Any]) -> None:
    if isinstance(incoming.get("active"), bool):
        existing["active"] = incoming["active"]
    for field in ("uuid", "bodyHash"):
        if clean_text(incoming.get(field)):
            existing[field] = incoming[field]


def _merge_source_bundle(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    bundle: list[dict[str, Any]] = []
    by_key: dict[str, dict[str, Any]] = {}
    for row in rows:
        entries = row.get("sourceBundle")
        if not isinstance(entries, list):
            continue
        for item in entries:
            if not isinstance(item, dict):
                continue
            normalized_item = _normalized_bundle_item(item)
            key = _bundle_key(normalized_item)
            if key in by_key:
                _merge_bundle_entry_evidence(by_key[key], normalized_item)
                continue
            by_key[key] = normalized_item
            bundle.append(normalized_item)
    return bundle


def _source_bundle_sources(bundle: list[dict[str, Any]]) -> set[str]:
    return {norm_text(item.get("source")) for item in bundle if clean_text(item.get("source"))}


def _source_bundle_count(bundle: list[dict[str, Any]]) -> int:
    return distinct_source_count(bundle)


def _source_marker(source: str) -> str:
    return f"\x00source:{norm_text(source)}"


def _should_hide_stale_elevato_bundle_item(
    *, primary: dict[str, Any], item: dict[str, Any]
) -> bool:
    return (
        _is_elevato_static_row(primary)
        and clean_text(item.get("source")).startswith("google_sheets")
        and _is_elevato_url(item.get("jobLink"))
    )


def _source_bundle_working_sample(
    bundle: list[dict[str, Any]], *, primary: dict[str, Any] | None = None
) -> list[dict[str, Any]]:
    limit = max(0, int(_SOURCE_BUNDLE_OUTPUT_SAMPLE_LIMIT))
    filtered: list[dict[str, Any]] = []
    primary_payload = primary or {}
    for item in bundle:
        if primary_payload and _should_hide_stale_elevato_bundle_item(
            primary=primary_payload, item=item
        ):
            continue
        filtered.append(dict(item))
        if len(filtered) >= limit:
            break
    return filtered


def _source_bundle_state_from_payload(
    payload: dict[str, Any],
) -> tuple[list[dict[str, Any]], set[str], int]:
    bundle = _merge_source_bundle([payload])
    keys = {_bundle_key(item) for item in bundle}
    sources = _source_bundle_sources(bundle)
    keys.update(_source_marker(source) for source in sources)
    return bundle, keys, _source_bundle_count(bundle)


def _extend_source_bundle_state(
    *,
    bundle: list[dict[str, Any]],
    keys: set[str],
    count: int,
    incoming: dict[str, Any],
) -> int:
    incoming_bundle = _merge_source_bundle([incoming])
    for source in _source_bundle_sources(incoming_bundle):
        marker = _source_marker(source)
        if marker not in keys:
            keys.add(marker)
            count += 1
    evidence_incoming = False
    for item in incoming_bundle:
        key = _bundle_key(item)
        if key in keys:
            if not evidence_incoming:
                evidence_incoming = any(
                    clean_text(item.get(field)) for field in ("uuid", "bodyHash")
                ) or isinstance(item.get("active"), bool)
            continue
        keys.add(key)
        bundle.append(item)
    if evidence_incoming:
        by_key = {_bundle_key(existing): existing for existing in bundle}
        for item in incoming_bundle:
            existing = by_key.get(_bundle_key(item))
            if existing is not None:
                _merge_bundle_entry_evidence(existing, item)
    return count


def _normalized_location_item(item: dict[str, Any]) -> dict[str, Any]:
    return {
        "city": clean_text(item.get("city")),
        "country": clean_text(item.get("country")),
    }


def _location_key(item: dict[str, Any]) -> str:
    return "|".join([norm_text(item.get("city")), norm_text(item.get("country"))])


def _collect_location_entries(
    rows: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    location_entries: list[dict[str, Any]] = []
    placeholder_location_entries: list[dict[str, Any]] = []
    for row in rows:
        entries = row.get("locations")
        if not isinstance(entries, list):
            continue
        for item in entries:
            if not isinstance(item, dict):
                continue
            normalized_item = _normalized_location_item(item)
            city_options = (
                get_city_filter_option_values(
                    normalized_item.get("city"),
                    normalized_item.get("country"),
                )
                if normalized_item.get("city")
                else []
            )
            normalized_items = [
                {**normalized_item, "city": city_option} for city_option in city_options
            ]
            if normalized_item.get("city") and not normalized_items:
                normalized_items = [{**normalized_item, "city": ""}]
            if not normalized_items:
                normalized_items = [normalized_item]
            for normalized_item in normalized_items:
                if not _is_meaningful_location_value(
                    normalized_item.get("city")
                ) and not _is_meaningful_location_value(normalized_item.get("country")):
                    if not placeholder_location_entries:
                        placeholder_location_entries.append(normalized_item)
                    continue
                location_entries.append(normalized_item)
    return location_entries, placeholder_location_entries


def _fallback_merged_locations(
    *,
    normalized_locations: dict[str, Any],
    merged_locations: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    if normalized_locations.get("locations"):
        return merged_locations
    fallback_city = clean_text(normalized_locations.get("city"))
    fallback_country = clean_text(normalized_locations.get("country"))
    if not any(
        clean_text(item.get("city")) or clean_text(item.get("country")) for item in merged_locations
    ):
        return []
    if not merged_locations and (fallback_city or fallback_country):
        return [{"city": fallback_city, "country": fallback_country}]
    return merged_locations


def _location_state_from_payload(
    payload: dict[str, Any],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], set[str]]:
    location_entries, placeholder_location_entries = _collect_location_entries([payload])
    keys = {_location_key(item) for item in location_entries}
    return location_entries, placeholder_location_entries, keys


def _extend_location_state(
    *,
    location_entries: list[dict[str, Any]],
    placeholder_location_entries: list[dict[str, Any]],
    location_keys: set[str],
    incoming: dict[str, Any],
) -> None:
    incoming_locations, incoming_placeholders = _collect_location_entries([incoming])
    for item in incoming_locations:
        key = _location_key(item)
        if key in location_keys:
            continue
        location_keys.add(key)
        location_entries.append(item)
    if not location_entries and not placeholder_location_entries and incoming_placeholders:
        placeholder_location_entries.extend(incoming_placeholders[:1])


def _preserve_remote_summary(
    *,
    existing_summary: str,
    computed_summary: str,
    location_entries: list[dict[str, Any]],
) -> str:
    has_city = any(clean_text(item.get("city")) for item in location_entries)
    if (
        computed_summary
        and not has_city
        and (existing_summary == "Remote" or existing_summary.startswith("Remote, "))
    ):
        return existing_summary
    return computed_summary


def _apply_location_state_sample(
    *,
    merged: dict[str, Any],
    location_entries: list[dict[str, Any]],
    placeholder_location_entries: list[dict[str, Any]],
) -> None:
    if location_entries:
        sample = [
            dict(item)
            for item in location_entries[: max(0, int(_LOCATION_DEDUP_WORKING_SAMPLE_LIMIT))]
        ]
        merged["locations"] = sample
        merged["locationSummary"] = _preserve_remote_summary(
            existing_summary=clean_text(merged.get("locationSummary")),
            computed_summary=_location_summary_from_entries(sample),
            location_entries=sample,
        )
    elif placeholder_location_entries:
        merged["locations"] = [dict(item) for item in placeholder_location_entries[:1]]


def _apply_location_state(
    *,
    merged: dict[str, Any],
    location_entries: list[dict[str, Any]],
    placeholder_location_entries: list[dict[str, Any]],
) -> None:
    if location_entries:
        normalized_locations = normalize_location_details(location_entries)
        merged_locations = normalized_locations.get("locations") or location_entries
        merged_locations = _fallback_merged_locations(
            normalized_locations=normalized_locations,
            merged_locations=merged_locations,
        )
        merged["locations"] = merged_locations
        computed_summary = clean_text(normalized_locations.get("locationSummary"))
        if not computed_summary and merged_locations:
            computed_summary = _location_summary_from_entries(merged_locations)
        merged["locationSummary"] = _preserve_remote_summary(
            existing_summary=clean_text(merged.get("locationSummary")),
            computed_summary=computed_summary,
            location_entries=merged_locations,
        )
    elif placeholder_location_entries:
        merged["locations"] = [dict(item) for item in placeholder_location_entries[:1]]
