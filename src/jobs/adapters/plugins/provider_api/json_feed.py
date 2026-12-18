"""JSON feed factory and runner for provider APIs (lever, workable, smartrecruiters, recruitee, pinpoint).

AI boundary owns: JSON-feed provider runner factory, request handling, and parser handoff.
AI boundary implement in: this file for JSON-feed runner behavior; payload parsing stays in parser leaves.
AI boundary search before contracts: JSON payload parsers, lifecycle helpers, and provider API tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused JSON-feed provider tests.
"""

from __future__ import annotations

import json
import re
import threading
import time
import urllib.parse
from collections.abc import Callable, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from typing import Any

from src.ashby_board_urls import ashby_board_slug, ashby_source_api_url
from src.exceptions import AdapterValidationError
from src.jobs.adapters import provider_parsers as _provider_parsers
from src.jobs.adapters.plugins.types import AdapterPluginContext, SimpleAdapterPlugin
from src.jobs.common.diagnostics import set_source_diagnostics
from src.jobs.common.fetch import fetch_with_retries
from src.jobs.models import RawJob
from src.jobs.registry import registry_entries
from src.jobs.text_utils import clean_text
from src.jobs.transport import apply_full_read_response_headers, conditional_revalidate_url

from .lifecycle import (
    apply_parser_stats,
    apply_provider_cache_decision,
    build_provider_entry_report,
    provider_revalidate_not_modified,
    skip_provider_for_cache,
)
from .source_errors import (
    EXPECTED_PROVIDER_API_SOURCE_EXCEPTIONS,
    reraise_unexpected_provider_api_source_exception,
)

ParsePayload = Callable[[dict[str, object], Any, str], list[RawJob]]
ParsePayloadWithStats = Callable[[dict[str, object], Any, str], tuple[list[RawJob], dict[str, Any]]]
BuildUrl = Callable[[dict[str, object]], str]
PayloadCount = Callable[[Any, list[RawJob]], int]
StatsProviderParser = Callable[[Any, str, str], tuple[list[RawJob], dict[str, Any]]]
FetchPayload = Callable[[str, dict[str, str] | None], Any]
SourceSlug = Callable[[dict[str, object]], str]

JSON_FEED_SOURCE_FETCH_CONCURRENCY = 6
WORKABLE_SOURCE_FETCH_CONCURRENCY = 1
WORKABLE_REQUEST_MIN_INTERVAL_S = 1.0
WORKABLE_429_COOLDOWN_MINUTES = 60
WORKABLE_429_MIN_COOLDOWN_S = 60.0
_RETRY_AFTER_CAP_S = 120.0


class _RequestPacer:
    """Serialize request starts (or space them out) for one provider family."""

    def __init__(self, interval_s: float) -> None:
        self._interval_s = max(0.0, float(interval_s or 0.0))
        self._lock = threading.Lock()
        self._last_started: float | None = None

    def wait(self) -> None:
        if self._interval_s <= 0:
            return
        with self._lock:
            if self._last_started is not None:
                remaining = self._interval_s - (time.monotonic() - self._last_started)
                if remaining > 0:
                    time.sleep(remaining)
            self._last_started = time.monotonic()


def _retry_after_header_value(exc: Exception) -> str:
    headers = getattr(exc, "headers", None)
    if not isinstance(headers, Mapping):
        return ""
    for key, value in headers.items():
        if str(key or "").strip().lower() != "retry-after":
            continue
        if isinstance(value, (list, tuple)):
            value = next((item for item in value if clean_text(item)), "")
        return clean_text(value)
    return ""


def _is_rate_limit_error(exc: Exception) -> bool:
    status_code = getattr(exc, "status_code", None)
    try:
        if int(status_code or 0) == 429:
            return True
    except (TypeError, ValueError, OverflowError):
        pass
    text = str(exc).lower()
    return bool(re.search(r"\b429\b", text)) or "too many requests" in text


def _workable_429_cooldown_until(exc: Exception) -> str:
    retry_after_s = _retry_after_seconds(exc)
    cooldown_s = (
        max(WORKABLE_429_MIN_COOLDOWN_S, retry_after_s)
        if retry_after_s > 0
        else WORKABLE_429_COOLDOWN_MINUTES * 60.0
    )
    return (datetime.now(UTC) + timedelta(seconds=cooldown_s)).isoformat()


def _apply_workable_429_cooldown(
    entry_report: dict[str, object], adapter_name: str, exc: Exception
) -> None:
    if adapter_name == "workable" and _is_rate_limit_error(exc):
        entry_report["quarantinedUntilAt"] = _workable_429_cooldown_until(exc)
        entry_report["cooldownReason"] = "http_429"


def _retry_after_seconds(exc: Exception) -> float:
    """Server-stated Retry-After for a Workable 429, capped like other providers."""
    value = _retry_after_header_value(exc)
    if not value:
        return 0.0
    try:
        return min(max(0.0, float(value)), _RETRY_AFTER_CAP_S)
    except (TypeError, ValueError):
        pass
    try:
        parsed = parsedate_to_datetime(value)
        if parsed is None:
            return 0.0
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=UTC)
        delay_s = (parsed - datetime.now(UTC)).total_seconds()
        return min(max(0.0, delay_s), _RETRY_AFTER_CAP_S)
    except (TypeError, ValueError, OverflowError, IndexError):
        return 0.0


@dataclass(frozen=True)
class JsonFeedSpec:
    default_error: str
    source_key: str
    url_template: str
    # The stats parser returns the rows and the accounting of the rows it dropped in
    # one pass. There is deliberately no rows-only twin beside it: two parsers over the
    # same payload drift, and every JSON feed now reports its drops.
    parser: StatsProviderParser
    payload_key: str = ""
    dotted_url_template: str = ""
    list_payload: bool = False
    # Offset pagination, for the feeds that cap a response. SmartRecruiters answers with
    # `totalFound` postings and returns at most 100 of them however the request is phrased,
    # so a single GET sees a third of Ubisoft's board and the rest never arrive: measured
    # `totalFound=332` against 100 rows returned, with 175 of the catalogue's missing
    # Ubisoft roles in the pages that were never requested.
    #
    # Pages are merged back into one payload before parsing rather than parsed separately,
    # so a parser sees exactly the shape it always did.
    page_offset_param: str = ""
    page_size_param: str = ""
    page_total_key: str = ""
    page_size: int = 100
    max_pages: int = 1
    # A seed row that carries only its compact identity still knows its tenant: the
    # suffix of `smartrecruiters:company_id:<slug>` is the API's company id. Only an
    # exact prefix match is used, so an unrelated id cannot invent a URL.
    id_fallback_prefix: str = ""
    source_fetch_concurrency: int = JSON_FEED_SOURCE_FETCH_CONCURRENCY
    request_min_interval_s: float = 0.0
    honor_retry_after: bool = False


def _with_query(url: str, **params: object) -> str:
    """Append query parameters, respecting a URL that already carries some."""
    added = "&" if "?" in url else "?"
    return (
        url
        + added
        + urllib.parse.urlencode({k: v for k, v in params.items() if v not in (None, "")})
    )


def _json_feed_total(payload: Any, spec: JsonFeedSpec) -> int:
    if not spec.page_total_key or not isinstance(payload, dict):
        return 0
    try:
        return int(payload.get(spec.page_total_key) or 0)
    except (TypeError, ValueError):
        return 0


def _merge_json_feed_page(payload: Any, page: Any, spec: JsonFeedSpec) -> Any:
    """Fold one page into the payload, so the parser sees a single listing."""
    if spec.list_payload and isinstance(payload, list) and isinstance(page, list):
        return [*payload, *page]
    if not spec.payload_key or not isinstance(payload, dict) or not isinstance(page, dict):
        return payload
    merged = dict(payload)
    merged[spec.payload_key] = [
        *(payload.get(spec.payload_key) or []),
        *(page.get(spec.payload_key) or []),
    ]
    return merged


def _fetch_json_text(
    url: str,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
    *,
    capture_headers: dict[str, str] | None = None,
    retry_after: Callable[[Exception], float] | None = None,
) -> str:
    if retry_after is not None:
        return fetch_with_retries(
            url,
            fetch_text,
            timeout_s,
            retries,
            backoff_s,
            capture_headers=capture_headers,
            retry_after=retry_after,
        )
    return fetch_with_retries(
        url, fetch_text, timeout_s, retries, backoff_s, capture_headers=capture_headers
    )


def _fetch_json_feed_payload(
    endpoint: str,
    spec: JsonFeedSpec,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
    *,
    capture_headers: dict[str, str] | None = None,
    retry_after: Callable[[Exception], float] | None = None,
) -> Any:
    """Fetch the listing, following offset pages when the feed caps a response.

    The first request is the bare endpoint so the conditional-revalidate path, which is keyed
    on that exact URL, keeps working unchanged. Only that first response may set the
    validator: a later page's ETag describes the page, not the listing.
    """
    payload = json.loads(
        _fetch_json_text(
            endpoint,
            fetch_text,
            timeout_s,
            retries,
            backoff_s,
            capture_headers=capture_headers,
            retry_after=retry_after,
        )
    )
    if not spec.page_offset_param or spec.max_pages <= 1:
        return payload
    total = _json_feed_total(payload, spec)
    have = len(payload.get(spec.payload_key) or []) if isinstance(payload, dict) else 0
    if not total or have >= total:
        return payload
    page_size = max(1, spec.page_size)
    for page_number in range(2, spec.max_pages + 1):
        offset = (page_number - 1) * page_size
        if offset >= total:
            break
        url = _with_query(
            endpoint,
            **{
                spec.page_size_param: page_size,
                spec.page_offset_param: offset,
            },
        )
        try:
            page = json.loads(
                _fetch_json_text(
                    url,
                    fetch_text,
                    timeout_s,
                    retries,
                    backoff_s,
                    retry_after=retry_after,
                )
            )
        except (ValueError, OSError):
            # A later page failing must not discard the pages already fetched.
            break
        merged = _merge_json_feed_page(payload, page, spec)
        if merged is payload or len(merged.get(spec.payload_key) or []) == have:
            break
        payload, have = merged, len(merged.get(spec.payload_key) or [])
    return payload


def _source_value_from_registry_id(source: dict[str, object], spec: JsonFeedSpec) -> str:
    prefix = spec.id_fallback_prefix
    source_id = clean_text(source.get("id"))
    if not prefix or not source_id:
        return ""
    if not source_id.casefold().startswith(prefix.casefold()):
        return ""
    value = clean_text(source_id[len(prefix) :])
    if not value or ":" in value:
        return ""
    return value


def _source_value(source: dict[str, object], spec: JsonFeedSpec) -> str:
    value = clean_text(source.get(spec.source_key))
    return value or _source_value_from_registry_id(source, spec)


def _json_feed_board_slug(source: dict[str, object], spec: JsonFeedSpec) -> str:
    """The registry tenant a board is keyed by, for coverage detail matching.

    Greenhouse records its board slug on the detail entry and coverage matches on it.
    The JSON feeds must record the same identity, or a per-board filtered result is
    reported as the family's ``rollup_only`` instead of ``filtered_empty``.
    """
    if spec.source_key == "board_url":
        return ashby_board_slug(
            source.get("board_url")
            or source.get("api_url")
            or source.get("careersUrl")
            or source.get("listing_url")
        )
    value = _source_value(source, spec)
    if spec.dotted_url_template and "." in value:
        return value.split(".", 1)[0]
    return value


def _entry_extra_for_board(
    *, endpoint: str, board_slug: str, source_id: str = ""
) -> dict[str, object]:
    """Per-board entry-report extras: the endpoint, plus the tenant it is keyed by."""
    extra: dict[str, object] = {"providerUrl": endpoint}
    if board_slug:
        extra["slug"] = board_slug
    if source_id:
        extra["sourceId"] = source_id
    return extra


def _build_json_feed_url(source: dict[str, object], spec: JsonFeedSpec) -> str:
    if spec.source_key == "board_url":
        # Ashby: the slug lives in the board URL's path, so the posting-API URL is
        # derived rather than templated. A row that already carries its API URL
        # keeps it.
        return ashby_source_api_url(source)
    api_url = clean_text(source.get("api_url"))
    if api_url:
        return api_url
    source_value = _source_value(source, spec)
    if not source_value:
        return ""
    if spec.dotted_url_template and "." in source_value:
        return spec.dotted_url_template.format(value=source_value)
    return spec.url_template.format(value=source_value)


def _parse_json_feed_payload(
    source: dict[str, object], payload: Any, studio: str, spec: JsonFeedSpec
) -> tuple[list[RawJob], dict[str, Any]]:
    return spec.parser(payload, _source_value(source, spec), studio)


JSON_FEED_SPECS: dict[str, JsonFeedSpec] = {
    "smartrecruiters": JsonFeedSpec(
        default_error="missing company_id/api_url",
        source_key="company_id",
        url_template="https://api.smartrecruiters.com/v1/companies/{value}/postings",
        parser=_provider_parsers.parse_smartrecruiters_jobs_payload_with_stats,
        payload_key="content",
        page_offset_param="offset",
        page_size_param="limit",
        page_total_key="totalFound",
        page_size=100,
        max_pages=20,
        id_fallback_prefix="smartrecruiters:company_id:",
    ),
    "workable": JsonFeedSpec(
        default_error="missing account/api_url",
        source_key="account",
        url_template="https://apply.workable.com/api/v1/widget/accounts/{value}?details=true",
        parser=_provider_parsers.parse_workable_jobs_payload_with_stats,
        payload_key="jobs",
        # Workable answers a burst of widget requests with HTTP 429 (67 of 69
        # boards in one live run). One request at a time with a gap, and honor
        # Retry-After when it is stated instead of retrying into the same wall.
        source_fetch_concurrency=WORKABLE_SOURCE_FETCH_CONCURRENCY,
        request_min_interval_s=WORKABLE_REQUEST_MIN_INTERVAL_S,
        honor_retry_after=True,
    ),
    "recruitee": JsonFeedSpec(
        default_error="missing subdomain/api_url",
        source_key="subdomain",
        url_template="https://{value}.recruitee.com/api/offers/",
        dotted_url_template="https://{value}/api/offers/",
        parser=_provider_parsers.parse_recruitee_jobs_payload_with_stats,
        payload_key="offers",
    ),
    "pinpoint": JsonFeedSpec(
        default_error="missing subdomain/api_url",
        source_key="subdomain",
        url_template="https://{value}.pinpointhq.com/postings.json",
        dotted_url_template="https://{value}/postings.json",
        parser=_provider_parsers.parse_pinpoint_jobs_payload_with_stats,
        payload_key="data",
    ),
    "lever": JsonFeedSpec(
        default_error="missing account/api_url",
        source_key="account",
        url_template="https://api.lever.co/v0/postings/{value}?mode=json",
        parser=_provider_parsers.parse_lever_jobs_payload_with_stats,
        list_payload=True,
    ),
    # Ashby boards are client-rendered: `jobs.ashbyhq.com/<slug>` serves no `/job/`
    # anchors at all, so the HTML-board path read every Ashby board as empty and the
    # registered ones kept 0. The posting API is the same data the page renders from.
    # `source_key` is `board_url` and the slug is extracted from it, because that is
    # the field Ashby registry rows actually carry.
    "ashby": JsonFeedSpec(
        default_error="missing board_url",
        source_key="board_url",
        url_template="",
        parser=_provider_parsers.parse_ashby_jobs_from_payload_with_stats,
        payload_key="jobs",
    ),
}


def _json_feed_source_identity(source: dict[str, object], registry_adapter: str) -> tuple[str, str]:
    source_name = clean_text(source.get("name")) or f"{registry_adapter}_source"
    studio = clean_text(source.get("studio")) or source_name
    return source_name, studio


def _elapsed_ms(started: float) -> int:
    return max(0, int((time.perf_counter() - started) * 1000))


def _resolve_json_feed_fetch(
    endpoint: str,
    fetch_payload: FetchPayload | None,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
    capture_headers: dict[str, str] | None = None,
    retry_after: Callable[[Exception], float] | None = None,
) -> Any:
    """The injected paginating fetcher, or a single plain request without one.

    A caller that supplies no fetcher gets the behaviour this had before pagination
    existed. Kept as the default so the seam is additive rather than a signature every
    caller has to adopt. ``capture_headers`` is the sink the first response reports its
    validators to, whichever path fetches it.
    """
    if fetch_payload is not None:
        return fetch_payload(endpoint, capture_headers)
    return json.loads(
        _fetch_json_text(
            endpoint,
            fetch_text,
            timeout_s,
            retries,
            backoff_s,
            capture_headers=capture_headers,
            retry_after=retry_after,
        )
    )


def _parse_with_optional_stats(
    parse_payload: ParsePayload | None,
    parse_payload_with_stats: ParsePayloadWithStats | None,
    source: dict[str, object],
    payload: Any,
    studio: str,
) -> tuple[list[RawJob], dict[str, Any]]:
    """The stats parser when a caller has one, else the legacy rows-only parser.

    Every JSON feed spec supplies a stats parser; the rows-only pair stays as an
    additive seam for a caller that only needs rows, the way
    ``_resolve_json_feed_fetch`` keeps the plain single-request path.
    """
    if parse_payload_with_stats is not None:
        return parse_payload_with_stats(source, payload, studio)
    if parse_payload is None:
        raise AdapterValidationError.from_errors(["json feed runner has no parser"])
    return parse_payload(source, payload, studio), {}


def _apply_parse_accounting(
    entry_report: dict[str, object],
    parse_stats: dict[str, Any],
    payload: Any,
    parsed: list[RawJob],
    payload_count: PayloadCount | None,
) -> None:
    """Record what the source returned, not only what survived parsing.

    A stats parser names its own raw row count. A legacy rows-only parser has no
    accounting, so its detail keeps the two counts it always had.
    """
    if parse_stats:
        apply_parser_stats(entry_report, parse_stats)
        return
    entry_report["fetchedCount"] = (
        payload_count(payload, parsed) if payload_count is not None else len(parsed)
    )
    entry_report["keptCount"] = len(parsed)


def _run_json_feed_sources(
    *,
    adapter_name: str,
    registry_adapter: str,
    default_error: str,
    parse_payload: ParsePayload | None = None,
    build_url: BuildUrl,
    payload_count: PayloadCount | None = None,
    fetch_text: Callable[[str, int], str],
    fetch_payload: FetchPayload | None = None,
    timeout_s: int,
    retries: int,
    backoff_s: float,
    source_state_rows: dict[str, dict[str, object]] | None = None,
    force_refresh_all: bool = False,
    parse_payload_with_stats: ParsePayloadWithStats | None = None,
    source_slug: SourceSlug | None = None,
    source_fetch_concurrency: int = JSON_FEED_SOURCE_FETCH_CONCURRENCY,
    request_min_interval_s: float = 0.0,
    retry_after: Callable[[Exception], float] | None = None,
) -> list[RawJob]:
    jobs: list[RawJob] = []
    errors: list[str] = []
    details: list[dict[str, object]] = []
    provider_url = ""
    pacer = _RequestPacer(request_min_interval_s)

    def _process_source(
        source: dict[str, object],
    ) -> tuple[list[RawJob], dict[str, object], str, str]:
        source_started = time.perf_counter()
        source_name, studio = _json_feed_source_identity(source, registry_adapter)
        endpoint = build_url(source)
        source_jobs: list[RawJob] = []
        error = ""
        error_provider_url = ""
        board_slug = source_slug(source) if source_slug is not None else ""
        entry_report = build_provider_entry_report(
            adapter_name=adapter_name,
            studio=studio,
            source_name=source_name,
            extra=_entry_extra_for_board(
                endpoint=endpoint,
                board_slug=board_slug,
                source_id=clean_text(source.get("id")),
            ),
        )
        apply_provider_cache_decision(
            entry_report=entry_report,
            source_name=source_name,
            adapter_name=adapter_name,
            source_state_rows=source_state_rows,
            force_refresh_all=force_refresh_all,
            url=endpoint,
        )
        if not endpoint:
            entry_report["status"] = "error"
            entry_report["error"] = default_error
            entry_report["durationMs"] = _elapsed_ms(source_started)
            error = f"{registry_adapter}:{source_name}: {default_error}"
            return source_jobs, entry_report, error, error_provider_url
        if skip_provider_for_cache(entry_report):
            entry_report["durationMs"] = _elapsed_ms(source_started)
            return source_jobs, entry_report, error, error_provider_url
        pacer.wait()
        if provider_revalidate_not_modified(
            url=endpoint,
            entry_report=entry_report,
            source_name=source_name,
            source_state_rows=source_state_rows,
            timeout_s=timeout_s,
            revalidate_url=conditional_revalidate_url,
        ):
            entry_report["durationMs"] = _elapsed_ms(source_started)
            return source_jobs, entry_report, error, error_provider_url
        try:
            fetch_started = time.perf_counter()
            captured: dict[str, str] = {}
            payload = _resolve_json_feed_fetch(
                endpoint,
                fetch_payload,
                fetch_text,
                timeout_s,
                retries,
                backoff_s,
                capture_headers=captured,
                retry_after=retry_after,
            )
            apply_full_read_response_headers(entry_report, captured)
            entry_report["fetchMs"] = _elapsed_ms(fetch_started)
            parse_started = time.perf_counter()
            parsed, parse_stats = _parse_with_optional_stats(
                parse_payload,
                parse_payload_with_stats,
                source,
                payload,
                studio,
            )
            entry_report["parseMs"] = _elapsed_ms(parse_started)
            _apply_parse_accounting(entry_report, parse_stats, payload, parsed, payload_count)
            for row in parsed:
                row["adapter"] = adapter_name
                row["studio"] = studio
            source_jobs.extend(parsed)
        except EXPECTED_PROVIDER_API_SOURCE_EXCEPTIONS as exc:
            reraise_unexpected_provider_api_source_exception(exc)
            entry_report["status"] = "error"
            entry_report["error"] = str(exc)
            _apply_workable_429_cooldown(entry_report, adapter_name, exc)
            error_provider_url = endpoint
            error = f"{registry_adapter}:{source_name}: {exc}"
        entry_report["durationMs"] = _elapsed_ms(source_started)
        return source_jobs, entry_report, error, error_provider_url

    sources = list(registry_entries(registry_adapter))
    concurrency = max(1, min(source_fetch_concurrency, len(sources) or 1))
    if concurrency <= 1 or len(sources) <= 1:
        results = [_process_source(source) for source in sources]
    else:
        with ThreadPoolExecutor(max_workers=concurrency) as executor:
            results = list(executor.map(_process_source, sources))
    for source_jobs, entry_report, error, error_provider_url in results:
        entry_report["sourceFetchConcurrency"] = concurrency
        if source_jobs:
            jobs.extend(source_jobs)
        details.append(entry_report)
        if error:
            errors.append(error)
            if error_provider_url and not provider_url:
                provider_url = error_provider_url

    _emit_json_feed_diagnostics(
        registry_adapter=registry_adapter,
        adapter_name=adapter_name,
        provider_url=provider_url,
        details=details,
        errors=errors,
        family_status=_family_status(details, errors),
    )
    if jobs:
        return jobs
    if errors:
        raise AdapterValidationError.from_errors(errors)
    return []


def _family_status(details: list[dict[str, object]], errors: list[str]) -> str:
    total = len(details)
    if total <= 1:
        return ""
    failed = len(errors)
    succeeded = sum(1 for detail in details if clean_text(detail.get("status")).lower() == "ok")
    cooling_down = sum(
        1
        for detail in details
        if clean_text(detail.get("status")).lower() == "excluded"
        and clean_text(detail.get("cacheDecision")) == "cooldown_skip"
    )
    if (failed or cooling_down) and (succeeded or cooling_down):
        return "partial"
    if failed >= total:
        return "failed"
    return ""


def _emit_json_feed_diagnostics(
    *,
    registry_adapter: str,
    adapter_name: str,
    provider_url: str,
    details: list[dict[str, object]],
    errors: list[str],
    family_status: str = "",
) -> None:
    partial_failure = _partial_failure_summary(details, errors)
    if partial_failure is not None:
        set_source_diagnostics(
            f"{registry_adapter}_sources",
            adapter=adapter_name,
            studio="multiple",
            provider_url=provider_url,
            details=details,
            partial_errors=errors,
            partial_failure=partial_failure,
            family_status=family_status,
        )
        return
    set_source_diagnostics(
        f"{registry_adapter}_sources",
        adapter=adapter_name,
        studio="multiple",
        provider_url=provider_url,
        details=details,
        partial_errors=errors,
        family_status=family_status,
    )


def _partial_failure_summary(
    details: list[dict[str, object]], errors: list[str]
) -> dict[str, object] | None:
    if not errors:
        return None
    total = len(details)
    failed = len(errors)
    succeeded = sum(1 for detail in details if clean_text(detail.get("status")).lower() == "ok")
    http_429 = sum(1 for error in errors if re.search(r"\b429\b", clean_text(error)))
    summary = f"{failed}/{total} boards failed"
    if http_429:
        summary += f" ({http_429} HTTP 429)"
    return {
        "summary": summary,
        "failedBoards": failed,
        "totalBoards": total,
        "succeededBoards": succeeded,
        "skippedBoards": max(0, total - failed - succeeded),
        "rateLimitedBoards": http_429,
        "http429Count": http_429,
    }


def _json_feed_plugin(adapter_name: str) -> SimpleAdapterPlugin:
    spec = JSON_FEED_SPECS.get(adapter_name, JSON_FEED_SPECS["lever"])
    registry_adapter = adapter_name

    adapter_key = f"{adapter_name}_sources"

    def can_handle(ctx: AdapterPluginContext) -> bool:
        return ctx.family == "provider_api" and ctx.adapter_key == adapter_key

    def run_plugin(**kwargs: Any) -> list[RawJob]:
        # Pulled out of kwargs because the pagination closure needs them; they are still
        # forwarded below, because _run_json_feed_sources uses fetch_text for its own retries.
        fetch_text = kwargs["fetch_text"]
        timeout_s = kwargs["timeout_s"]
        retries = kwargs["retries"]
        backoff_s = kwargs["backoff_s"]
        retry_after = _retry_after_seconds if spec.honor_retry_after else None
        return _run_json_feed_sources(
            adapter_name=adapter_name,
            registry_adapter=registry_adapter,
            default_error=spec.default_error,
            parse_payload_with_stats=lambda source, payload, studio: _parse_json_feed_payload(
                source, payload, studio, spec
            ),
            build_url=lambda source: _build_json_feed_url(source, spec),
            source_slug=lambda source: _json_feed_board_slug(source, spec),
            fetch_payload=lambda endpoint, capture: _fetch_json_feed_payload(
                endpoint,
                spec,
                fetch_text,
                timeout_s,
                retries,
                backoff_s,
                capture_headers=capture,
                retry_after=retry_after,
            ),
            source_fetch_concurrency=spec.source_fetch_concurrency,
            request_min_interval_s=spec.request_min_interval_s,
            retry_after=retry_after,
            **kwargs,
        )

    return SimpleAdapterPlugin(
        name=adapter_key,
        family="provider_api",
        priority=50,
        can_handle_fn=can_handle,
        run_fn=run_plugin,
    )
