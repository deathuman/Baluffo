"""Finalization-time row sanitization for known bad provider rows.

The feed is seeded from the previous output, so parser fixes alone do not clean
rows that are already published.  This pass drops known non-job rows, repairs
Linktree/PDF labels, replaces hostname companies with readable studio names,
and lets fresh Game Jobs rows replace stale seeded rows from the same source.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Sequence
from dataclasses import replace
from typing import Any
from urllib.parse import urlparse

from src.jobs.common.non_job_rows import (
    classify_non_job_row,
    gamejobs_company_from_description,
    is_non_job_provider_row,
    looks_like_generic_gamejobs_company,
    repair_hostname_company,
    repair_non_job_row,
)
from src.jobs.models import CanonicalJob
from src.jobs.row_payload import row_payload
from src.jobs.text_utils import clean_text, normalize_title_slash_spacing


def _row_payload(row: CanonicalJob) -> dict[str, Any]:
    return dict(row_payload(row))


def _is_gamejobs_row(row: CanonicalJob) -> bool:
    try:
        host = (urlparse(row.jobLink).hostname or "").lower()
    except ValueError:
        return False
    return host in {"gamejobs.work", "www.gamejobs.work"}


def _repair_row_company(row: CanonicalJob) -> CanonicalJob:
    if _is_gamejobs_row(row) and looks_like_generic_gamejobs_company(row.company):
        recovered = gamejobs_company_from_description(row.description) or "Unknown"
        if recovered != row.company:
            return replace(row, company=recovered)
        return row
    repaired = repair_hostname_company(row.company, row.jobLink, row.studio)
    if repaired and repaired != row.company:
        return replace(row, company=repaired)
    return row


def _repair_row_fields(row: CanonicalJob) -> CanonicalJob:
    payload = _row_payload(row)
    repaired_payload = repair_non_job_row(payload)
    title = normalize_title_slash_spacing(clean_text(repaired_payload.get("title")) or row.title)
    company = clean_text(repaired_payload.get("company")) or row.company
    repaired_row = row
    if title != row.title or company != row.company:
        repaired_row = replace(row, title=title, company=company)
    return _repair_row_company(repaired_row)


def _sanitize_row_status(row: Any) -> tuple[Any | None, str]:
    """Return ``(cleaned_row | None, non_job_group)``."""
    if not isinstance(row, CanonicalJob):
        return row, ""
    group = classify_non_job_row(_row_payload(row))
    if group:
        return None, group
    return _repair_row_fields(row), ""


def _record_group(groups: Counter[str], group: str) -> None:
    if group:
        groups[group] += 1


def _sanitize_rows_with_count(
    rows: Sequence[Any],
) -> tuple[list[Any], int, Counter[str]]:
    sanitized: list[Any] = []
    removed = 0
    groups: Counter[str] = Counter()
    for row in rows:
        cleaned, group = _sanitize_row_status(row)
        if cleaned is not None:
            sanitized.append(cleaned)
        elif group:
            removed += 1
            _record_group(groups, group)
    return sanitized, removed, groups


def _observed_state(
    observed_list: Sequence[Any],
) -> tuple[set[int], dict[int, tuple[Any | None, str]], list[Any]]:
    observed_ids: set[int] = set()
    observed_map: dict[int, tuple[Any | None, str]] = {}
    observed_clean: list[Any] = []
    for row in observed_list:
        row_id = id(row)
        observed_ids.add(row_id)
        cleaned, group = _sanitize_row_status(row)
        observed_map[row_id] = (cleaned, group)
        if cleaned is not None:
            observed_clean.append(cleaned)
    return observed_ids, observed_map, observed_clean


def _has_clean_gamejobs(observed_list: Sequence[Any]) -> bool:
    return any(
        isinstance(row, CanonicalJob)
        and _is_gamejobs_row(row)
        and not is_non_job_provider_row(_row_payload(row))
        for row in observed_list
    )


def _sanitize_unobserved_row_status(row: Any, *, observed_gamejobs: bool) -> tuple[Any | None, str]:
    cleaned, group = _sanitize_row_status(row)
    if cleaned is None:
        return None, group
    if observed_gamejobs and isinstance(row, CanonicalJob):
        is_seeded = bool(clean_text(row.availabilityId))
        if is_seeded and _is_gamejobs_row(row):
            return None, ""
    return cleaned, ""


def _clean_canonical_rows_with_count(
    rows: Sequence[Any],
    *,
    observed_ids: set[int],
    observed_map: dict[int, tuple[Any | None, str]],
    observed_gamejobs: bool,
) -> tuple[list[Any], int, Counter[str]]:
    canonical_clean: list[Any] = []
    removed = 0
    groups: Counter[str] = Counter()
    for row in rows:
        if id(row) in observed_ids:
            mapped, group = observed_map.get(id(row), (None, ""))
            if mapped is not None:
                canonical_clean.append(mapped)
            elif group:
                removed += 1
                _record_group(groups, group)
            continue
        cleaned, group = _sanitize_unobserved_row_status(row, observed_gamejobs=observed_gamejobs)
        if cleaned is not None:
            canonical_clean.append(cleaned)
        elif group:
            removed += 1
            _record_group(groups, group)
    return canonical_clean, removed, groups


def _cleanup_stats(removed: int, groups: Counter[str]) -> dict[str, Any]:
    return {
        "nonJobRowsRemoved": removed,
        "nonJobRowsRemovedByGroup": {
            str(key): int(value) for key, value in sorted(groups.items()) if value
        },
    }


def sanitize_finalize_rows_with_stats(
    rows: Sequence[Any],
    *,
    observed_rows: Sequence[Any] | None = None,
) -> tuple[list[Any], list[Any] | None, dict[str, Any]]:
    """Drop known non-job rows, repair labels, and count removals.

    The returned stats carry ``nonJobRowsRemoved`` next to
    ``nonJobRowsRemovedByGroup`` for the published/canonical rows removed by
    the cleanup rules.  The pass is idempotent: a second call on its own output
    reports zero removals and keeps the same rows.
    """
    if observed_rows is None:
        cleaned, removed, groups = _sanitize_rows_with_count(rows)
        return cleaned, None, _cleanup_stats(removed, groups)
    observed_list = list(observed_rows)
    observed_ids, observed_map, observed_clean = _observed_state(observed_list)
    observed_gamejobs = _has_clean_gamejobs(observed_list)
    canonical_clean, removed, groups = _clean_canonical_rows_with_count(
        rows,
        observed_ids=observed_ids,
        observed_map=observed_map,
        observed_gamejobs=observed_gamejobs,
    )
    return canonical_clean, observed_clean, _cleanup_stats(removed, groups)


def sanitize_finalize_rows(
    rows: Sequence[Any],
    *,
    observed_rows: Sequence[Any] | None = None,
) -> tuple[list[Any], list[Any] | None]:
    """Drop known non-job rows and repair hostname companies.

    When ``observed_rows`` is supplied, seeded Game Jobs rows are dropped if the
    current run observed fresh Game Jobs rows, so the clean plugin output wins
    deduplication.  Observed rows keep their object identity with the returned
    canonical list.  Rows that are not ``CanonicalJob`` instances (for example
    lightweight finalize test doubles) pass through untouched.
    """
    cleaned, observed_clean, _stats = sanitize_finalize_rows_with_stats(
        rows, observed_rows=observed_rows
    )
    return cleaned, observed_clean
