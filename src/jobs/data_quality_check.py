"""Post-run data-quality check for the published jobs feed.

The check reads ``jobs-unified.json`` after a pipeline or fetch run publishes
it and reports counts, percentages, and a small set of examples for seven
problem classes:

* ``nonJobTitles`` - rows matched by the shared ``non_job_rows`` rules.
* ``junkLocations`` - city/location text matched by the shared city garbage or
  site-text/prose rules (including ``site_chrome`` and ``prose_bleed``).
* ``hostnameCompanies`` - ATS or web-hostname values used as the company name.
* ``blankCountry`` - rows whose country is blank, except rows with an empty
  city and country and a location summary of ``Remote``.
* ``emptyLocationSummary`` - rows whose locationSummary is blank.
* ``unknownCountry`` - rows whose country is ``Unknown``.
* ``duplicates`` - extra copies sharing the same normalized company, title,
  and location.

Thresholds (also carried in every result under ``thresholds``):

* ``bad``: any severe class (``nonJobTitles``, ``junkLocations``,
  ``hostnameCompanies``, ``duplicates``) is at or above 5% of rows, or any
  metadata class (``blankCountry``, ``emptyLocationSummary``,
  ``unknownCountry``) is at or above 25% of rows.
* ``warnings``: issues are present below the bad thresholds, or the published
  feed is empty (0 rows).
* ``clean``: the feed has rows and every checked issue count is 0.
* ``failed``: the feed is missing, unreadable, or invalid, or the check itself
  threw or timed out. The bridge service turns those into failed results.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable, Mapping
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from src.jobs.adapters.location_rules import classify_city_garbage, site_text_location_reason
from src.jobs.common.non_job_rows import is_ats_hostname_company, is_non_job_provider_row
from src.jobs.text_utils import clean_text, norm_text
from src.pipeline_io import open_pipeline_rows_sidecar
from src.shared.json_io import existing_json_candidate, read_json

DATA_QUALITY_SCHEMA_VERSION = 1
DATA_QUALITY_LATEST_FILENAME = "jobs-data-quality-latest.json"

DATA_QUALITY_ISSUE_KEYS = (
    "nonJobTitles",
    "junkLocations",
    "hostnameCompanies",
    "blankCountry",
    "emptyLocationSummary",
    "unknownCountry",
    "duplicates",
)

DATA_QUALITY_SEVERE_ISSUE_KEYS = (
    "nonJobTitles",
    "junkLocations",
    "hostnameCompanies",
    "duplicates",
)
DATA_QUALITY_METADATA_ISSUE_KEYS = (
    "blankCountry",
    "emptyLocationSummary",
    "unknownCountry",
)

DATA_QUALITY_BAD_SEVERE_RATIO = 0.05
DATA_QUALITY_BAD_METADATA_RATIO = 0.25
DATA_QUALITY_MAX_EXAMPLES = 3
DATA_QUALITY_THRESHOLDS = {
    "badSevereRatio": DATA_QUALITY_BAD_SEVERE_RATIO,
    "badSeverePercent": round(DATA_QUALITY_BAD_SEVERE_RATIO * 100.0, 2),
    "badMetadataRatio": DATA_QUALITY_BAD_METADATA_RATIO,
    "badMetadataPercent": round(DATA_QUALITY_BAD_METADATA_RATIO * 100.0, 2),
    "examplesPerIssue": DATA_QUALITY_MAX_EXAMPLES,
}
_SAMPLE_TEXT_LIMIT = 240
# Known valid place names that the broader garbage classifier over-matches.
# Frankfurt am Main contains the role/category keyword "main".
_KNOWN_VALID_LOCATION_PATTERNS = (
    re.compile(r"^frankfurt am main(?:,\s*[a-z][a-z .'-]*)?$", re.IGNORECASE),
)
_HOSTNAME_COMPANY_PREFIXES = (
    "www.",
    "careers.",
    "jobs.",
    "boards.",
    "apply.",
    "recruiting.",
    "hire.",
)


ProgressCallback = Callable[[int, dict[str, int]], None]
_PROGRESS_INTERVAL_ROWS = 500


def _zero_counts() -> dict[str, int]:
    return {key: 0 for key in DATA_QUALITY_ISSUE_KEYS}


def _zero_percentages() -> dict[str, float]:
    return {key: 0.0 for key in DATA_QUALITY_ISSUE_KEYS}


def _empty_examples() -> dict[str, list[dict[str, str]]]:
    return {key: [] for key in DATA_QUALITY_ISSUE_KEYS}


def _sample_text(value: Any) -> str:
    text = clean_text(value)
    if len(text) <= _SAMPLE_TEXT_LIMIT:
        return text
    return text[: _SAMPLE_TEXT_LIMIT - 1].rstrip() + "…"


def _example(row: Mapping[str, Any], value: Any) -> dict[str, str]:
    return {
        "title": _sample_text(row.get("title")),
        "company": _sample_text(row.get("company")),
        "value": _sample_text(value),
    }


def _select_examples(items: list[dict[str, str]]) -> list[dict[str, str]]:
    ordered = sorted(
        items,
        key=lambda item: (
            -len(item.get("value") or ""),
            (item.get("title") or "").casefold(),
            (item.get("company") or "").casefold(),
        ),
    )
    return ordered[:DATA_QUALITY_MAX_EXAMPLES]


def _is_hostname_company(company: Any) -> bool:
    """True for ATS hostnames and clearly web-hostname company values.

    Bare brand domains such as ``Navina.ai`` are left alone; only known ATS
    hosts and explicit web/careers hostnames such as ``careers.acme.com`` count.
    """
    if is_ats_hostname_company(clean_text(company)):
        return True
    raw = clean_text(company).lower()
    if not raw or " " in raw:
        return False
    if "://" in raw:
        raw = (urlparse(raw).hostname or "").lower()
    host = raw.split("/", 1)[0]
    if not host or not any(host.startswith(prefix) for prefix in _HOSTNAME_COMPANY_PREFIXES):
        return False
    return bool(re.fullmatch(r"[a-z0-9][a-z0-9.-]*\.[a-z]{2,}", host))


def _is_known_valid_location(value: str) -> bool:
    normalized = re.sub(r"\s+", " ", clean_text(value))
    return any(pattern.match(normalized) for pattern in _KNOWN_VALID_LOCATION_PATTERNS)


def _junk_location_value(row: Mapping[str, Any]) -> str:
    candidates: list[Any] = [row.get("city"), row.get("locationSummary")]
    locations = row.get("locations")
    if isinstance(locations, list):
        for item in locations:
            if isinstance(item, Mapping):
                candidates.append(item.get("city"))
                candidates.append(item.get("locationSummary"))
    for candidate in candidates:
        raw = clean_text(candidate)
        if not raw:
            continue
        if (
            classify_city_garbage(raw) or site_text_location_reason(raw)
        ) and not _is_known_valid_location(raw):
            return raw
    return ""


def _duplicate_identity(row: Mapping[str, Any]) -> tuple[str, str, str]:
    company = norm_text(clean_text(row.get("company")))
    title = norm_text(clean_text(row.get("title")))
    location = norm_text(clean_text(row.get("locationSummary")))
    if not location:
        city = norm_text(clean_text(row.get("city")))
        country = norm_text(clean_text(row.get("country")))
        location = f"{city}|{country}"
    return company, title, location


def _duplicate_location_text(row: Mapping[str, Any]) -> str:
    summary = clean_text(row.get("locationSummary"))
    if summary:
        return summary
    parts = [clean_text(row.get("city")), clean_text(row.get("country"))]
    return ", ".join(part for part in parts if part)


def failed_data_quality_result(
    *,
    checked_at: str,
    run_id: str = "",
    source_task_type: str = "",
    error_code: str,
    error: str,
) -> dict[str, Any]:
    """Build a failed result with the complete data-quality shape."""
    clean_error = clean_text(error)
    return {
        "schemaVersion": DATA_QUALITY_SCHEMA_VERSION,
        "status": "failed",
        "statusReason": clean_error or clean_text(error_code) or "data quality check failed",
        "checkedAt": clean_text(checked_at),
        "runId": clean_text(run_id),
        "sourceTaskType": clean_text(source_task_type).lower(),
        "totalRows": 0,
        "emptyFeed": False,
        "counts": _zero_counts(),
        "percentages": _zero_percentages(),
        "examples": _empty_examples(),
        "thresholds": dict(DATA_QUALITY_THRESHOLDS),
        "errorCode": clean_text(error_code) or "data_quality_failed",
        "error": clean_error,
        "partial": False,
    }


def partial_data_quality_result(
    *,
    checked_at: str,
    run_id: str = "",
    source_task_type: str = "",
    counts: Mapping[str, Any] | None,
    processed_rows: int,
    timeout_s: float,
) -> dict[str, Any]:
    """Build a warning result from the counts collected before a timeout."""
    total_rows = max(0, int(processed_rows))
    normalized_counts = _zero_counts()
    if isinstance(counts, Mapping):
        for key in DATA_QUALITY_ISSUE_KEYS:
            try:
                normalized_counts[key] = max(0, int(counts.get(key) or 0))
            except (TypeError, ValueError, OverflowError):
                normalized_counts[key] = 0
    checked = clean_text(checked_at)
    return {
        "schemaVersion": DATA_QUALITY_SCHEMA_VERSION,
        "status": "warnings",
        "statusReason": (
            f"data quality check timed out after {timeout_s:.1f}s; "
            f"counts are partial ({total_rows} rows processed before timeout)"
        ),
        "checkedAt": checked,
        "runId": clean_text(run_id),
        "sourceTaskType": clean_text(source_task_type).lower(),
        "totalRows": total_rows,
        "emptyFeed": False,
        "counts": normalized_counts,
        "percentages": _percentage_map(normalized_counts, total_rows),
        "examples": _empty_examples(),
        "thresholds": dict(DATA_QUALITY_THRESHOLDS),
        "errorCode": "check_timeout",
        "error": (
            f"data quality check did not finish within {timeout_s:.1f}s; "
            f"counts reflect {total_rows} rows processed before timeout"
        ),
        "partial": True,
    }


def _record_issue(
    counts: dict[str, int],
    raw_examples: dict[str, list[dict[str, str]]],
    key: str,
    row: Mapping[str, Any],
    value: Any,
) -> None:
    counts[key] += 1
    raw_examples[key].append(_example(row, value))


def _check_row_titles_and_locations(
    row: Mapping[str, Any],
    counts: dict[str, int],
    raw_examples: dict[str, list[dict[str, str]]],
) -> None:
    if is_non_job_provider_row(row):
        _record_issue(
            counts,
            raw_examples,
            "nonJobTitles",
            row,
            clean_text(row.get("title")) or clean_text(row.get("jobLink")),
        )
    junk_location = _junk_location_value(row)
    if junk_location:
        _record_issue(counts, raw_examples, "junkLocations", row, junk_location)


def _is_remote_only_location(row: Mapping[str, Any]) -> bool:
    if clean_text(row.get("city")) or clean_text(row.get("country")):
        return False
    return norm_text(row.get("locationSummary")) == "remote"


def _check_row_company_and_metadata(
    row: Mapping[str, Any],
    counts: dict[str, int],
    raw_examples: dict[str, list[dict[str, str]]],
) -> None:
    company = clean_text(row.get("company"))
    if _is_hostname_company(company):
        _record_issue(counts, raw_examples, "hostnameCompanies", row, company)
    country = clean_text(row.get("country"))
    if not country:
        if not _is_remote_only_location(row):
            _record_issue(counts, raw_examples, "blankCountry", row, "")
    elif country.casefold() == "unknown":
        _record_issue(counts, raw_examples, "unknownCountry", row, country)
    if not clean_text(row.get("locationSummary")):
        _record_issue(counts, raw_examples, "emptyLocationSummary", row, "")


def _check_row_duplicate(
    row: Mapping[str, Any],
    counts: dict[str, int],
    raw_examples: dict[str, list[dict[str, str]]],
    seen_identities: set[tuple[str, str, str]],
) -> None:
    identity = _duplicate_identity(row)
    if identity in seen_identities:
        _record_issue(counts, raw_examples, "duplicates", row, _duplicate_location_text(row))
        return
    seen_identities.add(identity)


def _percentage_map(counts: dict[str, int], total_rows: int) -> dict[str, float]:
    return {
        key: (round(counts[key] * 100.0 / total_rows, 2) if total_rows else 0.0)
        for key in DATA_QUALITY_ISSUE_KEYS
    }


def _classify_status(counts: dict[str, int], total_rows: int) -> tuple[str, str]:
    if total_rows == 0:
        return "warnings", "published jobs feed is empty (0 rows)"
    severe_bad = any(
        counts[key] / total_rows >= DATA_QUALITY_BAD_SEVERE_RATIO
        for key in DATA_QUALITY_SEVERE_ISSUE_KEYS
    )
    metadata_bad = any(
        counts[key] / total_rows >= DATA_QUALITY_BAD_METADATA_RATIO
        for key in DATA_QUALITY_METADATA_ISSUE_KEYS
    )
    if severe_bad or metadata_bad:
        reasons: list[str] = []
        if severe_bad:
            reasons.append(
                "severe data issues are at or above "
                f"{DATA_QUALITY_THRESHOLDS['badSeverePercent']:g}% of published rows"
            )
        if metadata_bad:
            reasons.append(
                "metadata gaps are at or above "
                f"{DATA_QUALITY_THRESHOLDS['badMetadataPercent']:g}% of published rows"
            )
        return "bad", "; ".join(reasons)
    if any(counts.values()):
        return "warnings", "data quality issues are present below the bad thresholds"
    return "clean", "all checked data quality rules passed"


def _fresh_rows_sidecar(path: Path, candidate: Path) -> Any | None:
    reader = open_pipeline_rows_sidecar(path)
    if reader is None:
        return None
    try:
        sidecar_path = path.with_name(path.name + ".rows.jsonl.gz")
        if sidecar_path.stat().st_mtime < candidate.stat().st_mtime:
            reader.close()
            return None
    except OSError:
        reader.close()
        return None
    return reader


def evaluate_published_rows(
    rows: Iterable[Mapping[str, Any]] | None,
    *,
    checked_at: str = "",
    run_id: str = "",
    source_task_type: str = "",
    progress: ProgressCallback | None = None,
) -> dict[str, Any]:
    """Evaluate published rows lazily and return the check result."""
    counts = _zero_counts()
    raw_examples: dict[str, list[dict[str, str]]] = {key: [] for key in DATA_QUALITY_ISSUE_KEYS}
    seen_identities: set[tuple[str, str, str]] = set()
    total_rows = 0
    iterable = rows if rows is not None else ()
    for row in iterable:
        if not isinstance(row, Mapping):
            continue
        total_rows += 1
        _check_row_titles_and_locations(row, counts, raw_examples)
        _check_row_company_and_metadata(row, counts, raw_examples)
        _check_row_duplicate(row, counts, raw_examples, seen_identities)
        if progress is not None and total_rows % _PROGRESS_INTERVAL_ROWS == 0:
            progress(total_rows, dict(counts))
    if progress is not None:
        progress(total_rows, dict(counts))
    percentages = _percentage_map(counts, total_rows)
    status, status_reason = _classify_status(counts, total_rows)

    return {
        "schemaVersion": DATA_QUALITY_SCHEMA_VERSION,
        "status": status,
        "statusReason": status_reason,
        "checkedAt": clean_text(checked_at),
        "runId": clean_text(run_id),
        "sourceTaskType": clean_text(source_task_type).lower(),
        "totalRows": total_rows,
        "emptyFeed": total_rows == 0,
        "counts": counts,
        "percentages": percentages,
        "examples": {key: _select_examples(raw_examples[key]) for key in DATA_QUALITY_ISSUE_KEYS},
        "thresholds": dict(DATA_QUALITY_THRESHOLDS),
        "errorCode": "",
        "error": "",
        "partial": False,
    }


def check_published_jobs_feed(
    feed_path: Path | str,
    *,
    checked_at: str,
    run_id: str = "",
    source_task_type: str = "",
    progress: ProgressCallback | None = None,
) -> dict[str, Any]:
    """Read the published feed once and return its data-quality result."""
    path = Path(feed_path)
    try:
        candidate = existing_json_candidate(path)
    except (OSError, TypeError, ValueError) as exc:
        return failed_data_quality_result(
            checked_at=checked_at,
            run_id=run_id,
            source_task_type=source_task_type,
            error_code="feed_unreadable",
            error=f"published jobs feed could not be read: {exc}",
        )
    if candidate is None:
        return failed_data_quality_result(
            checked_at=checked_at,
            run_id=run_id,
            source_task_type=source_task_type,
            error_code="feed_missing",
            error=f"published jobs feed not found: {path.name}",
        )
    sidecar = _fresh_rows_sidecar(path, candidate)
    if sidecar is not None:
        try:
            with sidecar:
                result = evaluate_published_rows(
                    sidecar,
                    checked_at=checked_at,
                    run_id=run_id,
                    source_task_type=source_task_type,
                    progress=progress,
                )
            if not sidecar.damaged:
                return result
        except Exception:
            pass
    sentinel = object()
    try:
        payload = read_json(path, sentinel)
    except (OSError, TypeError, ValueError) as exc:
        return failed_data_quality_result(
            checked_at=checked_at,
            run_id=run_id,
            source_task_type=source_task_type,
            error_code="feed_unreadable",
            error=f"published jobs feed could not be read: {exc}",
        )
    if payload is sentinel:
        return failed_data_quality_result(
            checked_at=checked_at,
            run_id=run_id,
            source_task_type=source_task_type,
            error_code="feed_invalid",
            error="published jobs feed is not valid JSON",
        )
    if isinstance(payload, list):
        rows = payload
    elif isinstance(payload, dict) and isinstance(payload.get("jobs"), list):
        rows = payload["jobs"]
    else:
        return failed_data_quality_result(
            checked_at=checked_at,
            run_id=run_id,
            source_task_type=source_task_type,
            error_code="feed_invalid",
            error="published jobs feed is not a list of rows",
        )
    return evaluate_published_rows(
        rows,
        checked_at=checked_at,
        run_id=run_id,
        source_task_type=source_task_type,
        progress=progress,
    )


__all__ = [
    "DATA_QUALITY_BAD_METADATA_RATIO",
    "DATA_QUALITY_BAD_SEVERE_RATIO",
    "DATA_QUALITY_ISSUE_KEYS",
    "DATA_QUALITY_LATEST_FILENAME",
    "DATA_QUALITY_MAX_EXAMPLES",
    "DATA_QUALITY_METADATA_ISSUE_KEYS",
    "DATA_QUALITY_SCHEMA_VERSION",
    "DATA_QUALITY_SEVERE_ISSUE_KEYS",
    "DATA_QUALITY_THRESHOLDS",
    "check_published_jobs_feed",
    "evaluate_published_rows",
    "failed_data_quality_result",
    "partial_data_quality_result",
]
