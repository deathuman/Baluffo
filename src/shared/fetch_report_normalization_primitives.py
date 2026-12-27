"""Fetch-report row primitives: shared coercion, text, and base source-row normalization.

AI boundary owns: the shared fetch-report row primitives every other normalization leaf builds on, including the base source-row normalizers and the literal-parsing detail-row coercer.
AI boundary implement in: this leaf for row primitives; enrichment, loss, detail, timing, and social rules live in their own fetch_report_normalization_* leaves.
AI boundary search before contracts: bridge report normalizer, jobs report contracts, and DATA_CONTRACT.md.
AI boundary verify: `python -m pytest tests/test_fetch_report_normalization_parity.py tests/bridge/test_report_normalizer_exception_ratchet.py -q`.
"""

from __future__ import annotations

import ast
import json
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from src.shared.coerce import as_float as _float_or_zero
from src.shared.coerce import as_text as _clean_text
from src.shared.failure_class import resolve_failure_class
from src.shared.json_shapes import as_json_list, as_json_object

FINALIZATION_TIMING_KEYS = (
    "deduplicatingMs",
    "reconciling_identitiesMs",
    "applying_lifecycleMs",
    "running_quality_auditsMs",
    "writing_outputsMs",
    # The phase timer stops when writing_outputs exits, but the report only
    # turns terminal after the report-assembly tail and its write. These
    # segment timings make that tail attributable instead of a silent gap
    # between the last ledger phase and feed_projection.
    "tailTimingSummaryMs",
    "tailSummaryPayloadMs",
    "tailDedupEvidenceMs",
    "tailReportNormalizeMs",
    "tailSourceStateMs",
    "tailProviderOverlapMs",
    "tailHealthSummaryMs",
    "tailAssemblyMs",
)


def _clamped_int(
    value: Any,
    default: int = 0,
    minimum: int = 0,
    maximum: int = 1_000_000,
) -> int:
    try:
        parsed = int(value)
    except (TypeError, ValueError, OverflowError):
        parsed = int(default)
    return max(minimum, min(maximum, parsed))


def _normalize_text(value: Any) -> str:
    return " ".join(_clean_text(value).split()).lower()


def _clean_label(value: Any, *, clean_text_func: Any = _clean_text) -> str:
    text = clean_text_func(value)
    return "" if text.lower() in {"n/a", "na", "none"} else text


def _enum_value(value: Any) -> str:
    return str(getattr(value, "value", value) or "")


def _clean_pages(pages: Any, *, clean_text_func: Any = _clean_text) -> list[str]:
    return [clean_text_func(page) for page in as_json_list(pages) if clean_text_func(page)]


def normalize_jobs_fetch_report_drop_reasons(
    reasons: Any, *, clean_text_func: Any = _clean_text
) -> dict[str, int]:
    """Nonzero parser drop counts, keyed by the parser's own reason."""
    normalized: dict[str, int] = {}
    for reason, count in sorted(as_json_object(reasons).items()):
        reason_key = clean_text_func(reason)
        drop_count = _clamped_int(count, 0, 0)
        if reason_key and drop_count:
            normalized[reason_key] = drop_count
    return normalized


def _parser_accounting_fields(
    source: dict[str, Any],
    *,
    clean_text_func: Any = _clean_text,
) -> dict[str, Any]:
    """Parser drop accounting carried by one row, keyed as the report spells it.

    Additive: a row without the block contributes nothing, so a row that never met a
    parser keeps its old shape. ``fetchedCount`` on a provider family row is raised to
    ``rawCount`` by the rollup, not here, and ``loss`` stays loader-derived.
    """
    fields: dict[str, Any] = {}
    raw_count = _clamped_int(source.get("rawCount"))
    if raw_count:
        fields["rawCount"] = raw_count
    dropped_count = _clamped_int(source.get("droppedCount"))
    if dropped_count:
        fields["droppedCount"] = dropped_count
    drop_reasons = normalize_jobs_fetch_report_drop_reasons(
        source.get("dropReasons"), clean_text_func=clean_text_func
    )
    if drop_reasons:
        fields["dropReasons"] = drop_reasons
    return fields


_PARTIAL_FAILURE_NUMBER_KEYS = (
    "failedBoards",
    "totalBoards",
    "succeededBoards",
    "skippedBoards",
    "rateLimitedBoards",
    "http429Count",
)


def _board_timing_fields(source: dict[str, Any]) -> dict[str, Any]:
    """Carry per-board timing and outcome fields through report normalization."""
    fields: dict[str, Any] = {}
    for key in ("startedAt", "finishedAt"):
        value = _clean_text(source.get(key))
        if value:
            fields[key] = value
    deadline_kind = _clean_text(source.get("deadlineKind"))
    if deadline_kind:
        fields["deadlineKind"] = deadline_kind
    outcome = _clean_text(source.get("outcome")).lower()
    if outcome:
        fields["outcome"] = outcome
    if source.get("boardTimeoutMs") is not None:
        fields["boardTimeoutMs"] = _clamped_int(source.get("boardTimeoutMs"))
    if source.get("timedOut"):
        fields["timedOut"] = True
    if source.get("retryEligible"):
        fields["retryEligible"] = True
    return fields


def _optional_leftover_float(value: Any) -> float | None:
    if value is None:
        return None
    try:
        return round(max(0.0, float(value)), 1)
    except (TypeError, ValueError, OverflowError):
        return None


def _optional_leftover_int(value: Any) -> int | None:
    if value is None:
        return None
    return _clamped_int(value, 0, 0)


def _leftover_report_fields(value: Any) -> dict[str, Any]:
    """Normalize one leftover section: remaining, cleared, runs to clear, oldest age."""
    raw = as_json_object(value)
    if not raw:
        return {}
    fields: dict[str, Any] = {
        "remainingCount": _clamped_int(raw.get("remainingCount"), 0, 0),
        "clearedThisRun": _clamped_int(raw.get("clearedThisRun"), 0, 0),
        "estimatedRunsToClear": _optional_leftover_int(raw.get("estimatedRunsToClear")),
        "oldestAgeSeconds": _optional_leftover_float(raw.get("oldestAgeSeconds")),
        "detailTailRemaining": _clamped_int(raw.get("detailTailRemaining"), 0, 0),
        "detailTailClearedThisRun": _clamped_int(raw.get("detailTailClearedThisRun"), 0, 0),
        "providerRemainingCount": _clamped_int(raw.get("providerRemainingCount"), 0, 0),
        "paginationPagesNotFetched": _clamped_int(raw.get("paginationPagesNotFetched"), 0, 0),
        "detailCandidatesCapped": _clamped_int(raw.get("detailCandidatesCapped"), 0, 0),
        "externalDetailLinksCapped": _clamped_int(raw.get("externalDetailLinksCapped"), 0, 0),
    }
    oldest_waiting_at = _clean_text(raw.get("oldestWaitingAt"))
    if oldest_waiting_at:
        fields["oldestWaitingAt"] = oldest_waiting_at
    return fields


def _truncation_report_fields(source: dict[str, Any]) -> dict[str, Any]:
    """Truncation counters every source row carries, so dropped work is visible.

    ``externalDetailLinksCapped`` was booked in static stats but never reached the
    fetch report; the per-source page/row counts make each cap's cut-off explicit.
    Values default to 0/false for rows whose adapter does not measure them.
    """
    collected = _clamped_int(source.get("collected"), 0, 0)
    fields: dict[str, Any] = {
        "pagesFetched": _clamped_int(source.get("pagesFetched"), 0, 0),
        "totalReported": _clamped_int(source.get("totalReported"), 0, 0),
        "collected": collected,
        "collectedCount": _clamped_int(source.get("collectedCount"), collected, 0),
        "paginationTruncated": bool(source.get("paginationTruncated")),
        "paginationPagesNotFetched": _clamped_int(source.get("paginationPagesNotFetched"), 0, 0),
        "paginationRemainingCount": _clamped_int(source.get("paginationRemainingCount"), 0, 0),
        "detailCandidatesCapped": _clamped_int(source.get("detailCandidatesCapped"), 0, 0),
        "detailTailRemaining": _clamped_int(source.get("detailTailRemaining"), 0, 0),
        "detailTailClearedThisRun": _clamped_int(source.get("detailTailClearedThisRun"), 0, 0),
        "externalDetailLinksCapped": _clamped_int(source.get("externalDetailLinksCapped"), 0, 0),
        "detailPagesDeferredByTimeSlice": _clamped_int(
            source.get("detailPagesDeferredByTimeSlice"), 0, 0
        ),
    }
    detail_since = _clean_text(source.get("detailTailSince"))
    if detail_since:
        fields["detailTailSince"] = detail_since
    leftover = _leftover_report_fields(source.get("leftover"))
    if leftover:
        fields["leftover"] = leftover
    return fields


def _partial_failure_fields(source: dict[str, Any]) -> dict[str, Any]:
    """Carry provider-family partial failure evidence without dropping it on normalize."""
    fields: dict[str, Any] = {}
    partial_errors = [
        _clean_text(item) for item in as_json_list(source.get("partialErrors")) if _clean_text(item)
    ]
    if partial_errors:
        fields["partialErrors"] = partial_errors
    family_status = _clean_text(source.get("familyStatus")).lower()
    if family_status:
        fields["familyStatus"] = family_status
    raw = as_json_object(source.get("partialFailure"))
    if raw:
        clean: dict[str, Any] = {}
        summary = _clean_text(raw.get("summary"))
        if summary:
            clean["summary"] = summary
        for key in _PARTIAL_FAILURE_NUMBER_KEYS:
            if key in raw:
                clean[key] = _clamped_int(raw.get(key))
        if clean:
            fields["partialFailure"] = clean
    return fields


@dataclass(frozen=True)
class _SourceRowBaseOptions:
    clean_text_func: Callable[[Any], str]
    normalize_text_func: Callable[[Any], str] | None
    lowercase_status: bool
    lowercase_adapter: bool
    status_default: str
    adapter_default: str
    fetch_strategy_default: str
    last_status_fallback_status: bool
    last_status_lowercase: bool
    last_checked_fallback_last_seen: bool
    last_success_fallback_last_successful: bool
    last_successful_fallback_last_success: bool
    last_seen_fallback_last_checked: bool
    last_seen_fallback_last_run: bool
    health_score_default: int
    health_score_max: int | None
    count_max: int | None
    duration_max: int | None
    include_duplicate_rate: bool


def _source_row_clean(value: Any, options: _SourceRowBaseOptions) -> str:
    return str(options.clean_text_func(value) or "").strip()


def _source_row_norm(value: Any, options: _SourceRowBaseOptions) -> str:
    if options.normalize_text_func is not None:
        return str(options.normalize_text_func(value) or "").strip()
    return _normalize_text(value)


def _source_row_number(
    value: Any,
    options: _SourceRowBaseOptions,
    *,
    default: int = 0,
    maximum: int | None = None,
) -> int:
    ceiling = options.count_max if maximum is None else maximum
    parsed = _clamped_int(value, default=default, maximum=ceiling or 1_000_000_000)
    return parsed if ceiling is None else min(ceiling, parsed)


def _first_text(
    src: dict[str, Any],
    options: _SourceRowBaseOptions,
    *keys: str,
) -> str:
    for key in keys:
        value = _source_row_clean(src.get(key), options)
        if value:
            return value
    return ""


def _source_row_text_fields(src: dict[str, Any], options: _SourceRowBaseOptions) -> dict[str, Any]:
    clean = lambda value: _source_row_clean(value, options)
    norm = lambda value: _source_row_norm(value, options)
    status = norm(src.get("status")) if options.lowercase_status else clean(src.get("status"))
    adapter = clean(src.get("adapter"))
    if options.lowercase_adapter:
        adapter = adapter.lower()
    last_status = clean(src.get("lastStatus"))
    if not last_status and options.last_status_fallback_status:
        last_status = clean(src.get("status"))
    if options.last_status_lowercase:
        last_status = last_status.lower()
    return {
        "name": clean(src.get("name")),
        "status": status or options.status_default,
        "adapter": adapter or options.adapter_default,
        "fetchStrategy": clean(src.get("fetchStrategy")) or options.fetch_strategy_default,
        "studio": clean(src.get("studio")),
        "error": clean(src.get("error")),
        "lastStatus": last_status,
        "lastRunAt": clean(src.get("lastRunAt")),
        "health": norm(src.get("health")) if options.lowercase_status else clean(src.get("health")),
        "healthReason": clean(src.get("healthReason")),
    }


def _source_row_date_fields(src: dict[str, Any], options: _SourceRowBaseOptions) -> dict[str, str]:
    checked_keys = (
        ("lastCheckedAt", "lastSeenInFetchAt")
        if options.last_checked_fallback_last_seen
        else ("lastCheckedAt",)
    )
    success_keys = (
        ("lastSuccessAt", "lastSuccessfulFetchAt")
        if options.last_success_fallback_last_successful
        else ("lastSuccessAt",)
    )
    successful_keys = (
        ("lastSuccessfulFetchAt", "lastSuccessAt")
        if options.last_successful_fallback_last_success
        else ("lastSuccessfulFetchAt",)
    )
    seen_keys = ["lastSeenInFetchAt"]
    if options.last_seen_fallback_last_checked:
        seen_keys.append("lastCheckedAt")
    if options.last_seen_fallback_last_run:
        seen_keys.append("lastRunAt")
    return {
        "lastCheckedAt": _first_text(src, options, *checked_keys),
        "lastSuccessAt": _first_text(src, options, *success_keys),
        "lastSuccessfulFetchAt": _first_text(src, options, *successful_keys),
        "lastSeenInFetchAt": _first_text(src, options, *seen_keys),
    }


def _source_row_count_fields(src: dict[str, Any], options: _SourceRowBaseOptions) -> dict[str, int]:
    number = lambda value, default=0, maximum=None: _source_row_number(
        value, options, default=default, maximum=maximum
    )
    # Canonical counters only (alias collapse Phase 5): the wire contract no
    # longer carries the legacy alias spellings, so legacy alias-only inputs
    # are normalized away entirely (docs/DATA_CONTRACT.md §2.5).
    return {
        "fetchedCount": number(src.get("fetchedCount")),
        "keptCount": number(src.get("keptCount")),
        "lowConfidenceDropped": number(src.get("lowConfidenceDropped")),
        "durationMs": number(src.get("durationMs"), maximum=options.duration_max),
        "lastKeptCount": number(src.get("lastKeptCount")),
        "consecutiveFailures": number(src.get("consecutiveFailures")),
        "consecutiveZeroKept": number(src.get("consecutiveZeroKept")),
        "healthScore": number(
            src.get("healthScore"),
            default=options.health_score_default,
            maximum=options.health_score_max,
        ),
    }


def normalize_fetch_report_source_row_base(
    row: Any,
    *,
    clean_text_func: Any = _clean_text,
    normalize_text_func: Any | None = None,
    lowercase_status: bool = False,
    lowercase_adapter: bool = False,
    status_default: str = "",
    adapter_default: str = "",
    fetch_strategy_default: str = "",
    last_status_fallback_status: bool = False,
    last_status_lowercase: bool = False,
    last_checked_fallback_last_seen: bool = False,
    last_success_fallback_last_successful: bool = False,
    last_successful_fallback_last_success: bool = True,
    last_seen_fallback_last_checked: bool = True,
    last_seen_fallback_last_run: bool = False,
    # Alias collapse Phase 5: the wire contract is canonical-only — the legacy
    # alias input spellings are no longer normalized into the output at all
    # (docs/DATA_CONTRACT.md §2.5).
    health_score_default: int = 0,
    health_score_max: int | None = 100,
    count_max: int | None = None,
    duration_max: int | None = None,
    include_duplicate_rate: bool = False,
) -> dict[str, Any]:
    src = as_json_object(row)
    options = _SourceRowBaseOptions(
        clean_text_func=clean_text_func,
        normalize_text_func=normalize_text_func,
        lowercase_status=lowercase_status,
        lowercase_adapter=lowercase_adapter,
        status_default=status_default,
        adapter_default=adapter_default,
        fetch_strategy_default=fetch_strategy_default,
        last_status_fallback_status=last_status_fallback_status,
        last_status_lowercase=last_status_lowercase,
        last_checked_fallback_last_seen=last_checked_fallback_last_seen,
        last_success_fallback_last_successful=last_success_fallback_last_successful,
        last_successful_fallback_last_success=last_successful_fallback_last_success,
        last_seen_fallback_last_checked=last_seen_fallback_last_checked,
        last_seen_fallback_last_run=last_seen_fallback_last_run,
        health_score_default=health_score_default,
        health_score_max=health_score_max,
        count_max=count_max,
        duration_max=duration_max,
        include_duplicate_rate=include_duplicate_rate,
    )
    payload = _source_row_text_fields(src, options)
    payload.update(_source_row_date_fields(src, options))
    payload.update(_source_row_count_fields(src, options))
    if options.include_duplicate_rate:
        payload["duplicateRate"] = _float_or_zero(src.get("duplicateRate"))
    http_counters = _source_row_http_counters(src)
    if http_counters is not None:
        payload["httpCounters"] = http_counters
    # Parser accounting rolls up from the per-board details onto a provider family row:
    # additive, and only when the row carries it, so every other source row keeps the
    # shape it had. `fetchedCount` on a family row is raised to `rawCount` (the rows its
    # boards served), matching each board's own detail row; `loss` still describes the
    # loader-to-output flow, which is why it can read 0 for a fully filtered family.
    payload.update(_parser_accounting_fields(src, clean_text_func=clean_text_func))
    payload.update(_partial_failure_fields(src))
    payload.update(_board_timing_fields(src))
    payload.update(_truncation_report_fields(src))
    # Additive: a stored report written before this key backfills from the same row
    # fields, so Retry classifies old reports too instead of treating every source as
    # unclassified and re-queuing the dead ones.
    payload["failureClass"] = resolve_failure_class(src)
    return payload


# Per-source HTTP counters (S2 of the fetch perf plan) are the one source-row block that
# is carried through as a nested object rather than a flat counter. Additive: a row
# without the key normalizes to exactly the same payload as before, so no existing reader
# or stored report sees a new field appear.
_HTTP_COUNTER_NUMBER_KEYS = (
    "attempts",
    "succeeded",
    "failed",
    "repeatFetches",
    "distinctUrls",
    "decodedChars",
    "textBytes",
)
_HTTP_COUNTER_BUCKET_KEYS = ("statusCodes", "errorClasses")


def _source_row_http_counters(src: dict[str, Any]) -> dict[str, Any] | None:
    """Validated ``httpCounters`` block, or ``None`` when the row carries none.

    Counting that ran and recorded nothing returns ``None`` here, so an empty object can
    never be read as "this source was measured and made no requests".
    """

    raw = src.get("httpCounters")
    if not isinstance(raw, dict):
        return None
    counters: dict[str, Any] = {}
    for key in _HTTP_COUNTER_NUMBER_KEYS:
        value = raw.get(key)
        if isinstance(value, bool) or not isinstance(value, int):
            continue
        counters[key] = max(0, int(value))
    for key in _HTTP_COUNTER_BUCKET_KEYS:
        buckets = raw.get(key)
        if not isinstance(buckets, dict):
            continue
        cleaned = {
            str(name): max(0, int(count))
            for name, count in buckets.items()
            if isinstance(count, int) and not isinstance(count, bool)
        }
        if cleaned:
            counters[key] = cleaned
    if not counters.get("attempts"):
        return None
    return counters


def normalize_jobs_fetch_report_source_row_base(
    row: Any,
    *,
    clean_text_func: Any = _clean_text,
    normalize_text_func: Any | None = _normalize_text,
) -> dict[str, Any]:
    # Alias collapse Phases 4–5
    # (docs/DATA_CONTRACT.md §2.5): repo-side producers
    # normalize the canonical counters only — no alias-shaped dual-write on
    # any wire surface since Phase 5 dropped the bridge alias contract.
    return normalize_fetch_report_source_row_base(
        row,
        clean_text_func=clean_text_func,
        normalize_text_func=normalize_text_func,
        lowercase_status=True,
        status_default="error",
        adapter_default="custom",
        fetch_strategy_default="auto",
        last_seen_fallback_last_run=True,
        health_score_default=100,
        health_score_max=None,
        include_duplicate_rate=True,
    )


def _detail_row_from_literal(text: str) -> dict[str, Any] | None:
    """A detail row serialized as JSON, or as a Python literal in older reports.

    Only the malformed-literal failures are swallowed; an unexpected parser bug must
    surface, which is what the report-normalizer exception ratchet pins.
    """
    raw = text.strip()
    if not (raw.startswith("{") and raw.endswith("}")):
        return None
    parsed: Any = None
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        try:
            parsed = ast.literal_eval(raw)
        except (SyntaxError, ValueError):
            parsed = None
    return parsed if isinstance(parsed, dict) else None


def coerce_fetch_report_detail_row(detail: Any) -> dict[str, Any] | None:
    candidate = _detail_row_from_literal(detail) if isinstance(detail, str) else detail
    if not isinstance(candidate, dict):
        return None
    row = {
        "name": _clean_text(candidate.get("name")),
        "status": _clean_text(candidate.get("status")).lower(),
        "adapter": _clean_text(candidate.get("adapter")).lower(),
        "studio": _clean_text(candidate.get("studio")),
        "fetchedCount": _clamped_int(candidate.get("fetchedCount")),
        "keptCount": _clamped_int(candidate.get("keptCount")),
        "lowConfidenceDropped": _clamped_int(candidate.get("lowConfidenceDropped")),
        "error": _clean_text(candidate.get("error")),
    }
    source_id = _clean_text(candidate.get("sourceId"))
    if source_id:
        row["sourceId"] = source_id
    for key in (
        "quarantinedUntilAt",
        "cooldownReason",
        "cacheDecision",
        "cacheDecisionReason",
        "exclusionReason",
    ):
        value = _clean_text(candidate.get(key))
        if value:
            row[key] = value
    row.update(_board_timing_fields(candidate))
    row.update(_parser_accounting_fields(candidate))
    return row
