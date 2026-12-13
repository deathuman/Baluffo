"""Per-board fetch result rows and counts for the fetch report.

Provider families fetch many registry boards behind one loader.  The loader's
report row is an aggregate; its ``details`` are the real results.  This leaf
promotes those detail rows to a report surface without changing the existing
``sources`` aggregate, so a single board's status, count, error, timestamp and
HTTP result are never inherited from its family.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Sequence
from typing import Any

from src.jobs.common.contracts_source_reports import normalize_source_report_row
from src.jobs.text_utils import clean_text, norm_text
from src.shared.json_shapes import json_object_rows
from src.shared.provider_board_adapters import is_board_level_provider_adapter
from src.shared.zero_extraction import is_zero_extraction_row, zero_extraction_reason


def _detail_text(detail: dict[str, Any], key: str) -> str:
    return clean_text(detail.get(key))


def _board_key(*, adapter: str, detail: dict[str, Any], name: str) -> str:
    tenant = _detail_text(detail, "slug") or _detail_text(detail, "providerUrl")
    identity = f"{adapter}:{tenant}" if tenant else f"{adapter}:{name}"
    return identity.lower()


def build_board_result_rows(source_reports: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """One row per board detail, with its own outcome and no family aggregate.

    The split is fair because the adapter already builds one entry report per
    registry board before it makes that board's request.  Its status, counts,
    error, duration and HTTP fields describe that request, not the family.
    """
    rows: list[dict[str, Any]] = []
    for family in json_object_rows(list(source_reports)):
        adapter = norm_text(family.get("adapter"))
        if not is_board_level_provider_adapter(adapter):
            continue
        family_name = clean_text(family.get("name"))
        for detail in json_object_rows(family.get("details")):
            name = clean_text(detail.get("name"))
            if not name:
                continue
            row = normalize_source_report_row(detail)
            row["name"] = name
            row["adapter"] = adapter or clean_text(row.get("adapter"))
            row["parentSource"] = family_name
            row["resultScope"] = "board"
            row["boardKey"] = _board_key(adapter=adapter, detail=detail, name=name)
            row["lastStatus"] = norm_text(detail.get("status")) or norm_text(row.get("status"))
            provider_url = _detail_text(detail, "providerUrl")
            if provider_url:
                row["providerUrl"] = provider_url
            slug = _detail_text(detail, "slug")
            if slug:
                row["slug"] = slug
            http_status = int(detail.get("httpStatus") or 0)
            if http_status > 0:
                row["httpStatus"] = http_status
            # Board rows are flat.  A family's nested details belong to the
            # family row; repeating them here would make the report recursive.
            row.pop("details", None)
            rows.append(row)
    return rows


def build_board_outcome_counts(board_rows: Sequence[dict[str, Any]]) -> dict[str, Any]:
    """Count board outcomes for ``summary.boardOutcomeCounts``."""
    rows = json_object_rows(list(board_rows))
    fetched = [
        row
        for row in rows
        if norm_text(row.get("status")) in {"ok", "error"}
        and not clean_text(row.get("exclusionReason")).startswith("cache_circuit_breaker")
    ]
    zero_rows = [row for row in rows if is_zero_extraction_row(row)]
    failed_rows = [
        row
        for row in rows
        if norm_text(row.get("status")) == "error" and not is_zero_extraction_row(row)
    ]
    failed_by_reason: Counter[str] = Counter()
    for row in failed_rows:
        reason = (
            clean_text(row.get("failureBucket"))
            or clean_text(row.get("failureClass"))
            or clean_text(row.get("classification"))
            or "unknown"
        )
        failed_by_reason[reason] += 1
    zero_by_reason: Counter[str] = Counter(zero_extraction_reason(row) for row in zero_rows)
    breaker_skips = sum(
        1
        for row in rows
        if clean_text(row.get("exclusionReason")).startswith("cache_circuit_breaker")
    )
    return {
        "boardsTotal": len(rows),
        "boardsFetched": len(fetched),
        "boardsWithPostings": sum(
            1
            for row in rows
            if norm_text(row.get("status")) != "excluded" and int(row.get("keptCount") or 0) > 0
        ),
        "boardsZeroExtraction": len(zero_rows),
        "boardsZeroExtractionByReason": dict(sorted(zero_by_reason.items())),
        "boardsFailed": len(failed_rows),
        "boardsFailedByReason": dict(sorted(failed_by_reason.items())),
        "boardsExcluded": sum(1 for row in rows if norm_text(row.get("status")) == "excluded"),
        "boardsSkippedByBreaker": breaker_skips,
    }


def merge_board_state_health(
    board_rows: Sequence[dict[str, Any]],
    source_state_rows: dict[str, dict[str, Any]] | None,
) -> list[dict[str, Any]]:
    """Attach each board's own persisted health fields to its report row."""
    from src.jobs.state_source_records import derive_source_health_fields

    merged: list[dict[str, Any]] = []
    for row in json_object_rows(list(board_rows)):
        updated = dict(row)
        name = clean_text(updated.get("name"))
        entry = (source_state_rows or {}).get(name) if name else None
        if isinstance(entry, dict):
            updated.update(derive_source_health_fields(entry))
            # The report detail for a breaker-skipped board names the skip, not the
            # request that earned the breaker.  Keep that last real failure beside
            # the current outcome so the row explains why it is quarantined.
            for key in (
                "lastError",
                "lastFailureBucket",
                "lastHttpStatus",
                "quarantinedUntilAt",
            ):
                value = entry.get(key)
                if value not in (None, "", 0):
                    updated[key] = value
            failures = int(updated.get("consecutiveFailures") or 0)
            if clean_text(updated.get("lastStatus")) == "excluded" and failures > 0:
                # Excluding a board for its own breaker does not make its health
                # unknown: the failures that opened the breaker still describe it.
                # A no-jobs read is zero extraction, not a breaker failure.
                probe = {
                    "status": "error",
                    "keptCount": int(updated.get("lastKeptCount") or 0),
                    "error": clean_text(updated.get("lastError")),
                    "httpStatus": int(updated.get("lastHttpStatus") or 0),
                    "failureBucket": clean_text(updated.get("lastFailureBucket")),
                }
                if not is_zero_extraction_row(probe):
                    updated["health"] = "broken"
                    updated["healthReason"] = "circuit breaker active"
        merged.append(updated)
    return merged


__all__ = [
    "build_board_outcome_counts",
    "build_board_result_rows",
    "merge_board_state_health",
]
