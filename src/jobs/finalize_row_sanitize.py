"""Finalization-time row sanitization for known bad provider rows.

The feed is seeded from the previous output, so parser fixes alone do not clean
rows that are already published.  This pass drops known non-job rows, replaces
hostname companies with readable studio names, and lets fresh Game Jobs rows
replace stale seeded rows from the same source.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import replace
from typing import Any
from urllib.parse import urlparse

from src.jobs.common.non_job_rows import (
    gamejobs_company_from_description,
    is_non_job_provider_row,
    looks_like_generic_gamejobs_company,
    repair_hostname_company,
)
from src.jobs.models import CanonicalJob
from src.jobs.text_utils import clean_text


def _row_payload(row: CanonicalJob) -> dict[str, Any]:
    return {"title": row.title, "jobLink": row.jobLink}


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


def _sanitize_row(row: Any) -> Any | None:
    if not isinstance(row, CanonicalJob):
        return row
    if is_non_job_provider_row(_row_payload(row)):
        return None
    return _repair_row_company(row)


def _sanitize_rows(rows: Sequence[Any]) -> list[Any]:
    sanitized: list[Any] = []
    for row in rows:
        cleaned = _sanitize_row(row)
        if cleaned is not None:
            sanitized.append(cleaned)
    return sanitized


def _observed_state(
    observed_list: Sequence[Any],
) -> tuple[set[int], dict[int, Any | None], list[Any]]:
    observed_ids: set[int] = set()
    observed_map: dict[int, Any | None] = {}
    observed_clean: list[Any] = []
    for row in observed_list:
        row_id = id(row)
        observed_ids.add(row_id)
        cleaned = _sanitize_row(row)
        observed_map[row_id] = cleaned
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


def _sanitize_unobserved_row(row: Any, *, observed_gamejobs: bool) -> Any | None:
    cleaned = _sanitize_row(row)
    if cleaned is None:
        return None
    if observed_gamejobs and isinstance(row, CanonicalJob):
        is_seeded = bool(clean_text(row.availabilityId))
        if is_seeded and _is_gamejobs_row(row):
            return None
    return cleaned


def _clean_canonical_rows(
    rows: Sequence[Any],
    *,
    observed_ids: set[int],
    observed_map: dict[int, Any | None],
    observed_gamejobs: bool,
) -> list[Any]:
    canonical_clean: list[Any] = []
    for row in rows:
        if id(row) in observed_ids:
            mapped = observed_map.get(id(row))
            if mapped is not None:
                canonical_clean.append(mapped)
            continue
        cleaned = _sanitize_unobserved_row(row, observed_gamejobs=observed_gamejobs)
        if cleaned is not None:
            canonical_clean.append(cleaned)
    return canonical_clean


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
    if observed_rows is None:
        return _sanitize_rows(rows), None
    observed_list = list(observed_rows)
    observed_ids, observed_map, observed_clean = _observed_state(observed_list)
    observed_gamejobs = _has_clean_gamejobs(observed_list)
    canonical_clean = _clean_canonical_rows(
        rows,
        observed_ids=observed_ids,
        observed_map=observed_map,
        observed_gamejobs=observed_gamejobs,
    )
    return canonical_clean, observed_clean
