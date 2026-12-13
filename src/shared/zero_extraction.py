"""Classify a fetch that completed but extracted zero postings.

A live page that returns no postings is not a broken fetch.  The static lane has
historically stamped that shape as ``status=error`` with ``no jobs extracted from
source pages``, which makes the source-state writer increment the fetch-failure
counter and park the row on the seven-day breaker.  This leaf separates the two
outcomes without changing the report row: the row keeps its status, error text and
HTTP fields, and callers use this predicate to record the outcome as zero extraction.

AI boundary owns: the zero-extraction predicate and its reason code.
AI boundary implement in: this leaf; source-state mutation stays in state_source_records.py.
AI boundary search before contracts: failure_class.py, state_source_records.py, and the
fetch-report source-health summary before changing the reason vocabulary.
AI boundary verify: ``python -m pytest tests/jobs/test_zero_extraction_outcome.py``.
"""

from __future__ import annotations

import re
from typing import Any

from src.shared.failure_class import NO_JOBS, resolve_failure_class

ZERO_EXTRACTION = "zero_extraction"

# Failure buckets that describe extraction or emptiness, not a failed request.
_ZERO_EXTRACTION_BUCKETS = frozenset(
    {
        "js_required",
        "needs_review",
        "no_openings",
        "parser_empty",
    }
)
# ``details_broken`` is a mass detail-fetch failure, not an empty read; it stays
# on the failure path.
_REAL_FAILURE_BUCKETS = frozenset(
    {"anti_bot_or_challenge", "details_broken", "seed_invalid", "site_changed", "timeout"}
)
_REAL_FAILURE_CLASSIFICATIONS = frozenset(
    {
        "anti_bot_or_challenge",
        "blocked_or_challenge",
        "browser_timeout",
        "dead_listing_page",
        "site_changed",
        "timeout",
    }
)

# Any of these in the error text means the request itself (or the URL) failed.
# Reject even when a no-jobs phrase is also present: a 404 or a timeout must keep
# the existing failure/breaker behaviour.
_REAL_FAILURE_HINT = re.compile(
    r"http\s+(?:4\d\d|5\d\d|999)\b"
    r"|\b(?:401|403|404|410|429|999)\b"
    r"|timed?\s?out|timeout|time budget|deadline"
    r"|\bssl\b|certificate|tls"
    r"|name or service|name resolution|\bdns\b|no address"
    r"|connection|network error"
    r"|unsafe static redirect|redirect loop|too many redirects"
    r"|invalid\s+(?:url|uri|ipv6)|unexpected\s+\w+"
    r"|blocked|forbidden|captcha|challenge|rate[-\s]?limit|too many requests"
    r"|bad gateway|service unavailable|internal server error|gateway timeout"
    r"|connection refused|connection aborted|name or service not known"
    r"|certificate verify failed|ssl error",
    re.IGNORECASE,
)
_NO_JOBS_HINT = re.compile(
    r"no\s+jobs\s+(?:extracted|found|parsed)|no\s+openings|empty extract"
    r"|parsed\s+0\s+jobs|extract[_ -]?zero|fetch_ok_extract_zero",
    re.IGNORECASE,
)


def _int(value: Any) -> int:
    if value is None or value == "":
        return 0
    try:
        return int(value)
    except (TypeError, ValueError, OverflowError):
        return 0


def _text(value: Any) -> str:
    return str(value or "").strip().lower()


def _detail_failed(row: dict[str, Any]) -> bool:
    details = row.get("details")
    if not isinstance(details, list):
        return False
    for detail in details:
        if not isinstance(detail, dict):
            continue
        if _int(detail.get("httpStatus")) >= 400:
            return True
        if _text(detail.get("failureBucket")) in _REAL_FAILURE_BUCKETS:
            return True
        if _text(detail.get("classification")) in _REAL_FAILURE_CLASSIFICATIONS:
            return True
        detail_class = _text(detail.get("failureClass"))
        if detail_class and detail_class != NO_JOBS:
            return True
        if _REAL_FAILURE_HINT.search(_text(detail.get("error"))):
            return True
    return False


def _has_failure_signal(row: dict[str, Any]) -> bool:
    if _int(row.get("httpStatus")) >= 400 or _detail_failed(row):
        return True
    error = _text(row.get("error"))
    if _text(row.get("failureBucket")) in _REAL_FAILURE_BUCKETS:
        return True
    if _text(row.get("classification")) in _REAL_FAILURE_CLASSIFICATIONS:
        return True
    return bool(_REAL_FAILURE_HINT.search(error))


def is_zero_extraction_row(row: dict[str, Any]) -> bool:
    """True for a completed read that yielded no postings and no fetch failure."""
    if not isinstance(row, dict):
        return False
    status = _text(row.get("status"))
    if status == "excluded":
        return False
    if _int(row.get("keptCount")) != 0:
        return False
    if _has_failure_signal(row):
        return False

    failure_class = _text(row.get("failureClass")) or resolve_failure_class(row)
    if failure_class != NO_JOBS:
        return False
    if status == "ok":
        return True
    if status != "error":
        return False
    bucket = _text(row.get("failureBucket"))
    return bucket in _ZERO_EXTRACTION_BUCKETS or bool(_NO_JOBS_HINT.search(_text(row.get("error"))))


def zero_extraction_reason(row: dict[str, Any]) -> str:
    """Stable reason for a zero-extraction row, or ``""`` for any other row."""
    if not is_zero_extraction_row(row):
        return ""
    bucket = _text(row.get("failureBucket"))
    if bucket in _ZERO_EXTRACTION_BUCKETS:
        return bucket
    zero_kept = _text(row.get("zeroKeptClassification"))
    if zero_kept == "legit_empty":
        return "no_openings"
    if zero_kept == "needs_review":
        return "needs_review"
    classification = _text(row.get("classification"))
    if classification in {"empty_confirmed", "ok_no_jobs"}:
        return "no_openings"
    if classification in {"parse_error", "parser_stale"}:
        return "parser_empty"
    if classification in {"js_required", "needs_review"}:
        return classification
    return ZERO_EXTRACTION


__all__ = ["ZERO_EXTRACTION", "is_zero_extraction_row", "zero_extraction_reason"]
