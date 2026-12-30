"""Merge target selection and dedup index building.

AI boundary owns: finding a merge target for a row across primary/secondary/social/
sparse/alias indexes, with google-sheets and provider/static guards.
AI boundary implement in: this leaf for target selection; gate accounting lives in
``dedup_gate.py`` and is applied after targeting in the coordinator.
"""

from __future__ import annotations

import bisect
import hashlib
import re
from collections.abc import Mapping
from typing import Any
from urllib.parse import urlparse

from src.jobs.canonicalize import (
    clean_text,
    compute_focus_score,
    compute_quality_score,
    norm_text,
    normalize_url,
)
from src.jobs.dedup_identity import (
    _SHEET_ROLE_BUCKET_GUARD_REASON,
    SOCIAL_SOURCE_NAMES,
    _has_meaningful_locations,
    _has_sheet_role_bucket_title,
    _is_elevato_static_google_sheets_pair,
    _is_elevato_static_row,
    _is_google_sheets_elevato_row,
    _is_google_sheets_row,
    _is_provider_gracklehq_redirect_alias,
    _merge_source_class,
    _provider_job_identities,
    fingerprint_url,
)
from src.jobs.dedup_record_merge import _is_gracklehq_gamesjobsdirect_known_mirror_pair
from src.jobs.dedup_state import (
    _apply_location_state_sample,
    _location_state_from_payload,
    _source_bundle_state_from_payload,
    _source_bundle_working_sample,
)
from src.jobs.models import CanonicalJob
from src.jobs.row_payload import row_payload

from .common.smartrecruiters_identity import (
    is_smartrecruiters_title_location_alias_match,
    smartrecruiters_title_location_alias_keys,
)


def _has_provider_identity(payload: Mapping[str, Any]) -> bool:
    return _merge_source_class(payload) == "provider"


_WORK_ARRANGEMENT_FIELDS = ("workType", "contractType")
_WORK_ARRANGEMENT_UNKNOWN_VALUES = frozenset({"", "unknown", "n/a", "na", "none"})


_NUMERIC_JOB_ID_RE = re.compile(r"^(\d{3,})(?:[-_].*)?$")


def _job_link_numeric_id(job_link: Any) -> str:
    normalized = normalize_url(job_link)
    if not normalized:
        return ""
    path = (urlparse(normalized).path or "").rstrip("/")
    last_segment = path.rsplit("/", 1)[-1] if path else ""
    match = _NUMERIC_JOB_ID_RE.match(last_segment)
    return match.group(1) if match else ""


def _blocks_same_source_distinct_job_ids(*, current: CanonicalJob, target: CanonicalJob) -> bool:
    """Keep distinct requisitions from one board apart when their URLs carry different job IDs."""
    current_payload = row_payload(current)
    target_payload = row_payload(target)
    current_source = norm_text(current_payload.get("source"))
    if not current_source or current_source != norm_text(target_payload.get("source")):
        return False
    current_adapter = clean_text(current_payload.get("adapter")).lower()
    if current_adapter != "static" and not current_source.startswith("static_source::"):
        return False
    current_identity = _job_link_numeric_id(current_payload.get("jobLink"))
    target_identity = _job_link_numeric_id(target_payload.get("jobLink"))
    return bool(current_identity and target_identity and current_identity != target_identity)


def _blocks_distinct_strong_secondary_merge(
    *, current: CanonicalJob, target: CanonicalJob, current_primary: str
) -> bool:
    """Block distinct Epic/Greenhouse job IDs sharing a title and location."""
    current_payload = row_payload(current)
    target_payload = row_payload(target)
    current_identities = _provider_job_identities(current_payload)
    target_identities = _provider_job_identities(target_payload)
    if not (current_identities and target_identities):
        return False
    if _is_provider_gracklehq_redirect_alias(existing=target, payload=current_payload):
        return False
    if _is_gracklehq_gamesjobsdirect_known_mirror_pair(current, target):
        return False
    target_primary = fingerprint_url(target_payload.get("jobLink"))
    if current_primary and target_primary and current_primary == target_primary:
        return False
    return current_identities.isdisjoint(target_identities)


def _blocks_work_arrangement_conflict(*, current: CanonicalJob, target: CanonicalJob) -> bool:
    """Block a non-primary merge when two known work arrangements disagree."""
    current_payload = row_payload(current)
    target_payload = row_payload(target)
    if _is_provider_gracklehq_redirect_alias(existing=target, payload=current_payload):
        return False
    if _is_gracklehq_gamesjobsdirect_known_mirror_pair(current, target):
        return False
    for field in _WORK_ARRANGEMENT_FIELDS:
        current_value = norm_text(current_payload.get(field))
        target_value = norm_text(target_payload.get(field))
        if (
            current_value
            and target_value
            and current_value not in _WORK_ARRANGEMENT_UNKNOWN_VALUES
            and target_value not in _WORK_ARRANGEMENT_UNKNOWN_VALUES
            and current_value != target_value
        ):
            return True
    return False


def _blocks_trusted_distinct_non_primary_merge(
    *,
    current: CanonicalJob,
    target: CanonicalJob,
    current_primary: str,
) -> bool:
    current_payload = row_payload(current)
    target_payload = row_payload(target)
    if "provider" not in {
        _merge_source_class(current_payload),
        _merge_source_class(target_payload),
    }:
        return False
    if _is_provider_gracklehq_redirect_alias(existing=target, payload=current_payload):
        return False
    target_primary = fingerprint_url(target_payload.get("jobLink"))
    if current_primary and target_primary and current_primary == target_primary:
        return False
    current_source_job_id = norm_text(current_payload.get("sourceJobId"))
    target_source_job_id = norm_text(target_payload.get("sourceJobId"))
    if (
        _has_provider_identity(current_payload)
        and _has_provider_identity(target_payload)
        and current_source_job_id
        and target_source_job_id
    ):
        return current_source_job_id != target_source_job_id
    return bool(current_primary and target_primary and current_primary != target_primary)


class _ElevatoSideIndex:
    """The two Elevato sides of the accumulated rows, kept in row order.

    A pair is one static-Elevato row and one google-sheets row on an Elevato link, so the
    candidates for such a row are the *opposite* side and nothing else. Walking every
    accumulated row per Elevato-shaped row is what made dedup superlinear on live feeds: 40 such
    rows among 40,247 cost 791,402 pair checks -- 57% of dedup's CPU -- for 0.1% of the rows.
    Each row is classified once as it is appended, and re-classified when a merge rewrites it,
    so carrying more non-Elevato rows adds no checks at all.
    """

    __slots__ = ("_scanned", "_sheet_idxs", "_static_idxs")

    def __init__(self) -> None:
        self._static_idxs: list[int] = []
        self._sheet_idxs: list[int] = []
        self._scanned = 0

    def candidates(self, row: CanonicalJob) -> list[int]:
        """The opposite-side indices, ascending: the only rows ``row`` can pair with."""
        candidates: list[int] = []
        if _is_google_sheets_elevato_row(row):
            candidates.extend(self._static_idxs)
        if _is_elevato_static_row(row):
            candidates.extend(self._sheet_idxs)
        if len(candidates) > 1:
            return sorted(set(candidates))
        return candidates

    def sync(self, merged_rows: list[CanonicalJob]) -> None:
        """Classify every row appended since the last call, exactly once."""
        while self._scanned < len(merged_rows):
            self._index_row(self._scanned, merged_rows[self._scanned])
            self._scanned += 1

    def refresh(self, idx: int, row: CanonicalJob) -> None:
        """Re-classify a row a merge rewrote, so its side membership stays exact."""
        for idxs, member in (
            (self._static_idxs, _is_elevato_static_row(row)),
            (self._sheet_idxs, _is_google_sheets_elevato_row(row)),
        ):
            if member:
                self._add(idxs, idx)
            elif idx in idxs:
                idxs.remove(idx)

    def _index_row(self, idx: int, row: CanonicalJob) -> None:
        if _is_elevato_static_row(row):
            self._add(self._static_idxs, idx)
        if _is_google_sheets_elevato_row(row):
            self._add(self._sheet_idxs, idx)

    @staticmethod
    def _add(idxs: list[int], idx: int) -> None:
        position = bisect.bisect_left(idxs, idx)
        if position == len(idxs) or idxs[position] != idx:
            idxs.insert(position, idx)


def _find_elevato_static_google_sheets_target(
    current: CanonicalJob,
    merged_rows: list[CanonicalJob],
    elevato_sides: _ElevatoSideIndex,
) -> int | None:
    if not (_is_elevato_static_row(current) or _is_google_sheets_elevato_row(current)):
        return None
    elevato_sides.sync(merged_rows)
    for idx in elevato_sides.candidates(current):
        if _is_elevato_static_google_sheets_pair(current, merged_rows[idx]):
            return idx
    return None


def _social_key(payload: Mapping[str, Any]) -> str:
    if clean_text(payload.get("source")) in SOCIAL_SOURCE_NAMES and clean_text(
        payload.get("sourceJobId")
    ):
        return f"{clean_text(payload.get('source'))}|{clean_text(payload.get('sourceJobId'))}"
    return ""


def _dedup_key(
    *,
    item: dict[str, Any],
    primary: str,
    secondary: str,
    social_key: str,
) -> str:
    if primary:
        return f"url:{primary}"
    if secondary:
        return f"secondary:{hashlib.sha1(secondary.encode('utf-8')).hexdigest()}"
    if social_key:
        return f"social:{hashlib.sha1(social_key.encode('utf-8')).hexdigest()}"
    fallback = "|".join([norm_text(item.get("company")), norm_text(item.get("title"))])
    return f"secondary:{hashlib.sha1(fallback.encode('utf-8')).hexdigest()}"


def _find_evidence_merge_target(
    *,
    primary: str,
    current: CanonicalJob,
    merged_rows: list[CanonicalJob],
    current_posting_identity_keys: frozenset[str],
    current_body_identity_keys: frozenset[str],
    posting_identity_keys_by_idx: list[frozenset[str]],
    body_identity_keys_by_idx: list[frozenset[str]],
    by_posting_identity: dict[str, int],
    by_body_identity: dict[str, int],
) -> int | None:
    """Find a target sharing a posting identity or body-hash plus title/company."""
    candidates: list[tuple[str, int]] = []
    for key in current_posting_identity_keys:
        target_idx = by_posting_identity.get(key)
        if target_idx is not None and key in posting_identity_keys_by_idx[target_idx]:
            candidates.append((key, target_idx))
    for key in current_body_identity_keys:
        target_idx = by_body_identity.get(key)
        if target_idx is not None and key in body_identity_keys_by_idx[target_idx]:
            candidates.append((key, target_idx))
    for _key, target_idx in candidates:
        if _blocks_google_sheets_generic_role_url_merge(
            current=current,
            target=merged_rows[target_idx],
            current_primary=primary,
        ):
            continue
        return target_idx
    return None


def _index_evidence_keys(
    *,
    idx: int,
    posting_identity_keys: frozenset[str],
    body_identity_keys: frozenset[str],
    by_posting_identity: dict[str, int],
    by_body_identity: dict[str, int],
    posting_identity_keys_by_idx: list[frozenset[str]],
    body_identity_keys_by_idx: list[frozenset[str]],
) -> None:
    if idx == len(posting_identity_keys_by_idx):
        posting_identity_keys_by_idx.append(posting_identity_keys)
        body_identity_keys_by_idx.append(body_identity_keys)
    else:
        posting_identity_keys_by_idx[idx] = posting_identity_keys
        body_identity_keys_by_idx[idx] = body_identity_keys
    for key in posting_identity_keys:
        by_posting_identity[key] = idx
    for key in body_identity_keys:
        by_body_identity[key] = idx


def _find_merge_target(
    *,
    primary: str,
    secondary: str,
    social_key: str,
    sparse_identity: str,
    current: CanonicalJob,
    current_posting_identity_keys: frozenset[str],
    current_body_identity_keys: frozenset[str],
    current_has_meaningful_locations: bool,
    merged_rows: list[CanonicalJob],
    by_primary: dict[str, int],
    by_secondary: dict[str, int],
    by_social: dict[str, int],
    by_sparse_identity: dict[str, int],
    by_smartrecruiters_title_location_alias: dict[str, int],
    posting_identity_keys_by_idx: list[frozenset[str]],
    body_identity_keys_by_idx: list[frozenset[str]],
    by_posting_identity: dict[str, int],
    by_body_identity: dict[str, int],
    elevato_sides: _ElevatoSideIndex,
    google_sheets_generic_role_guard_samples: list[dict[str, str]],
    google_sheets_generic_role_guard_counts: dict[str, int],
) -> tuple[int | None, str]:
    if primary and primary in by_primary:
        return by_primary[primary], "primary_url"
    evidence_target_idx = _find_evidence_merge_target(
        primary=primary,
        current=current,
        merged_rows=merged_rows,
        current_posting_identity_keys=current_posting_identity_keys,
        current_body_identity_keys=current_body_identity_keys,
        posting_identity_keys_by_idx=posting_identity_keys_by_idx,
        body_identity_keys_by_idx=body_identity_keys_by_idx,
        by_posting_identity=by_posting_identity,
        by_body_identity=by_body_identity,
    )
    if evidence_target_idx is not None:
        return evidence_target_idx, "secondary_key"
    secondary_target_idx, secondary_reason, secondary_blocked = _find_secondary_merge_target(
        primary=primary,
        secondary=secondary,
        current=current,
        merged_rows=merged_rows,
        by_secondary=by_secondary,
        google_sheets_generic_role_guard_samples=(google_sheets_generic_role_guard_samples),
        google_sheets_generic_role_guard_counts=(google_sheets_generic_role_guard_counts),
    )
    if secondary_blocked or secondary_target_idx is not None:
        return secondary_target_idx, secondary_reason
    if social_key and social_key in by_social:
        return by_social[social_key], "social_key"
    sparse_target_idx, sparse_reason, sparse_blocked = _find_sparse_merge_target(
        primary=primary,
        sparse_identity=sparse_identity,
        current=current,
        current_has_meaningful_locations=current_has_meaningful_locations,
        merged_rows=merged_rows,
        by_sparse_identity=by_sparse_identity,
        google_sheets_generic_role_guard_samples=google_sheets_generic_role_guard_samples,
        google_sheets_generic_role_guard_counts=google_sheets_generic_role_guard_counts,
    )
    if sparse_blocked or sparse_target_idx is not None:
        return sparse_target_idx, sparse_reason
    elevato_target_idx = _find_elevato_static_google_sheets_target(
        current, merged_rows, elevato_sides
    )
    if elevato_target_idx is not None:
        return elevato_target_idx, "sparse_identity"
    alias_target_idx = _find_smartrecruiters_title_location_alias_target(
        current=current,
        merged_rows=merged_rows,
        by_smartrecruiters_title_location_alias=by_smartrecruiters_title_location_alias,
    )
    if alias_target_idx is not None:
        return alias_target_idx, "secondary_key"
    return None, ""


def _find_smartrecruiters_title_location_alias_target(
    *,
    current: CanonicalJob,
    merged_rows: list[CanonicalJob],
    by_smartrecruiters_title_location_alias: dict[str, int],
) -> int | None:
    current_payload = row_payload(current)
    for alias_key in smartrecruiters_title_location_alias_keys(current_payload):
        alias_target_idx = by_smartrecruiters_title_location_alias.get(alias_key)
        if alias_target_idx is None:
            continue
        alias_target = merged_rows[alias_target_idx]
        if is_smartrecruiters_title_location_alias_match(
            current_payload, row_payload(alias_target)
        ):
            return alias_target_idx
    return None


def _blocks_google_sheets_generic_role_url_merge(
    *,
    current: CanonicalJob,
    target: CanonicalJob,
    current_primary: str,
) -> bool:
    if _is_google_sheets_row(current) and _has_sheet_role_bucket_title(current):
        if not _is_google_sheets_row(target):
            return True
        target_primary = fingerprint_url(target.jobLink)
        if _has_sheet_role_bucket_title(target):
            return bool(current_primary and target_primary and current_primary != target_primary)
    if not _is_google_sheets_row(current) or not _is_google_sheets_row(target):
        return False
    if not _has_sheet_role_bucket_title(current) and not _has_sheet_role_bucket_title(target):
        return False
    target_primary = fingerprint_url(target.jobLink)
    return bool(current_primary and target_primary and current_primary != target_primary)


def _record_google_sheets_generic_role_guard_sample(
    *,
    samples: list[dict[str, str]],
    counts: dict[str, int],
    blocked_merge_reason: str,
    current: CanonicalJob,
    target: CanonicalJob,
) -> None:
    counts["total"] = int(counts.get("total") or 0) + 1
    counts[blocked_merge_reason] = int(counts.get(blocked_merge_reason) or 0) + 1
    if len(samples) >= 10:
        return
    current_payload = row_payload(current)
    target_payload = row_payload(target)
    samples.append(
        {
            "classification": "fixed_by_generic_role_guard",
            "blockedMergeReason": clean_text(blocked_merge_reason),
            "guardReason": _SHEET_ROLE_BUCKET_GUARD_REASON,
            "existingDedupKey": clean_text(target.dedupKey),
            "targetSource": clean_text(target_payload.get("source")),
            "targetTitle": clean_text(target_payload.get("title")),
            "targetCompany": clean_text(target_payload.get("company")),
            "targetJobLink": normalize_url(target_payload.get("jobLink")),
            "targetSourceJobId": clean_text(target_payload.get("sourceJobId")),
            "incomingSource": clean_text(current_payload.get("source")),
            "incomingTitle": clean_text(current_payload.get("title")),
            "incomingCompany": clean_text(current_payload.get("company")),
            "incomingJobLink": normalize_url(current_payload.get("jobLink")),
            "incomingSourceJobId": clean_text(current_payload.get("sourceJobId")),
        }
    )


def _find_secondary_merge_target(
    *,
    primary: str,
    secondary: str,
    current: CanonicalJob,
    merged_rows: list[CanonicalJob],
    by_secondary: dict[str, int],
    google_sheets_generic_role_guard_samples: list[dict[str, str]],
    google_sheets_generic_role_guard_counts: dict[str, int],
) -> tuple[int | None, str, bool]:
    if not secondary or secondary not in by_secondary:
        return None, "", False
    target_idx = by_secondary[secondary]
    target = merged_rows[target_idx]
    if _blocks_google_sheets_generic_role_url_merge(
        current=current,
        target=target,
        current_primary=primary,
    ):
        _record_google_sheets_generic_role_guard_sample(
            samples=google_sheets_generic_role_guard_samples,
            counts=google_sheets_generic_role_guard_counts,
            blocked_merge_reason="secondary_key",
            current=current,
            target=target,
        )
        return None, "", False
    if _is_gracklehq_gamesjobsdirect_known_mirror_pair(current, target):
        return target_idx, "known_mirror_pair", False
    if _blocks_work_arrangement_conflict(current=current, target=target):
        return None, "", True
    if _blocks_same_source_distinct_job_ids(current=current, target=target):
        return None, "", True
    if _blocks_distinct_strong_secondary_merge(
        current=current,
        target=target,
        current_primary=primary,
    ):
        return None, "", True
    if _blocks_trusted_distinct_non_primary_merge(
        current=current,
        target=target,
        current_primary=primary,
    ):
        return None, "", True
    return target_idx, "secondary_key", False


def _find_sparse_merge_target(
    *,
    primary: str,
    sparse_identity: str,
    current: CanonicalJob,
    current_has_meaningful_locations: bool,
    merged_rows: list[CanonicalJob],
    by_sparse_identity: dict[str, int],
    google_sheets_generic_role_guard_samples: list[dict[str, str]],
    google_sheets_generic_role_guard_counts: dict[str, int],
) -> tuple[int | None, str, bool]:
    if not sparse_identity or sparse_identity not in by_sparse_identity:
        return None, "", False
    target_idx = by_sparse_identity[sparse_identity]
    target = merged_rows[target_idx]
    if _blocks_google_sheets_generic_role_url_merge(
        current=current,
        target=target,
        current_primary=primary,
    ):
        if _is_google_sheets_row(target):
            _record_google_sheets_generic_role_guard_sample(
                samples=google_sheets_generic_role_guard_samples,
                counts=google_sheets_generic_role_guard_counts,
                blocked_merge_reason="sparse_identity",
                current=current,
                target=target,
            )
            return None, "", True
    if _has_meaningful_locations(target) and current_has_meaningful_locations:
        return None, "", False
    if _blocks_work_arrangement_conflict(current=current, target=target):
        return None, "", True
    if _blocks_same_source_distinct_job_ids(current=current, target=target):
        return None, "", True
    if _blocks_trusted_distinct_non_primary_merge(
        current=current,
        target=target,
        current_primary=primary,
    ):
        return None, "", True
    return target_idx, "sparse_identity", False


def _index_row_keys(
    *,
    idx: int,
    primary: str,
    secondary: str,
    sparse_identity: str,
    social_key: str,
    by_primary: dict[str, int],
    by_secondary: dict[str, int],
    by_sparse_identity: dict[str, int],
    by_social: dict[str, int],
) -> None:
    if primary:
        by_primary[primary] = idx
    if secondary:
        by_secondary[secondary] = idx
    if sparse_identity:
        by_sparse_identity[sparse_identity] = idx
    if social_key:
        by_social[social_key] = idx


def _index_smartrecruiters_title_location_alias_keys(
    *,
    idx: int,
    row: CanonicalJob | dict[str, Any],
    by_smartrecruiters_title_location_alias: dict[str, int],
) -> None:
    payload = row_payload(row)
    for key in smartrecruiters_title_location_alias_keys(payload):
        by_smartrecruiters_title_location_alias[key] = idx


def _append_new_dedup_row(
    *,
    payload: Mapping[str, Any],
    primary: str,
    secondary: str,
    sparse_identity: str,
    social_key: str,
    posting_identity_keys: frozenset[str],
    body_identity_keys: frozenset[str],
    merged_rows: list[CanonicalJob],
    by_primary: dict[str, int],
    by_secondary: dict[str, int],
    by_sparse_identity: dict[str, int],
    by_social: dict[str, int],
    by_smartrecruiters_title_location_alias: dict[str, int],
    by_posting_identity: dict[str, int],
    by_body_identity: dict[str, int],
    posting_identity_keys_by_idx: list[frozenset[str]],
    body_identity_keys_by_idx: list[frozenset[str]],
    source_bundles_by_idx: list[list[dict[str, Any]]],
    source_bundle_keys_by_idx: list[set[str]],
    source_bundle_counts_by_idx: list[int],
    location_entries_by_idx: list[list[dict[str, Any]]],
    placeholder_location_entries_by_idx: list[list[dict[str, Any]]],
    location_keys_by_idx: list[set[str]],
) -> None:
    item = dict(payload)
    source_bundle, source_bundle_keys, source_bundle_count = _source_bundle_state_from_payload(item)
    location_entries, placeholder_location_entries, location_keys = _location_state_from_payload(
        item
    )
    item["sourceBundle"] = _source_bundle_working_sample(source_bundle, primary=item)
    item["sourceBundleCount"] = source_bundle_count
    _apply_location_state_sample(
        merged=item,
        location_entries=location_entries,
        placeholder_location_entries=placeholder_location_entries,
    )
    item["dedupKey"] = _dedup_key(
        item=item,
        primary=primary,
        secondary=secondary,
        social_key=social_key,
    )
    item["qualityScore"] = compute_quality_score(item)
    item["focusScore"] = compute_focus_score(item)
    merged_rows.append(CanonicalJob.from_mapping(item))
    source_bundles_by_idx.append(source_bundle)
    source_bundle_keys_by_idx.append(source_bundle_keys)
    source_bundle_counts_by_idx.append(source_bundle_count)
    location_entries_by_idx.append(location_entries)
    placeholder_location_entries_by_idx.append(placeholder_location_entries)
    location_keys_by_idx.append(location_keys)
    _index_row_keys(
        idx=len(merged_rows) - 1,
        primary=primary,
        secondary=secondary,
        sparse_identity=sparse_identity,
        social_key=social_key,
        by_primary=by_primary,
        by_secondary=by_secondary,
        by_sparse_identity=by_sparse_identity,
        by_social=by_social,
    )
    _index_smartrecruiters_title_location_alias_keys(
        idx=len(merged_rows) - 1,
        row=merged_rows[-1],
        by_smartrecruiters_title_location_alias=by_smartrecruiters_title_location_alias,
    )
    _index_evidence_keys(
        idx=len(merged_rows) - 1,
        posting_identity_keys=posting_identity_keys,
        body_identity_keys=body_identity_keys,
        by_posting_identity=by_posting_identity,
        by_body_identity=by_body_identity,
        posting_identity_keys_by_idx=posting_identity_keys_by_idx,
        body_identity_keys_by_idx=body_identity_keys_by_idx,
    )
