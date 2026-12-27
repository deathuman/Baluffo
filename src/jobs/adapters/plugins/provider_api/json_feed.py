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
from functools import partial
from typing import Any

from src.ashby_board_urls import ashby_board_slug, ashby_source_api_url
from src.exceptions import AdapterValidationError
from src.jobs.adapters import provider_parsers as _provider_parsers
from src.jobs.adapters.plugins.types import AdapterPluginContext, SimpleAdapterPlugin
from src.jobs.common.diagnostics import set_source_diagnostics
from src.jobs.common.fetch import fetch_with_retries
from src.jobs.common.smartrecruiters_identity import smartrecruiters_detail_evidence
from src.jobs.models import RawJob
from src.jobs.registry import registry_entries
from src.jobs.text_utils import clean_text
from src.jobs.transport import apply_full_read_response_headers, conditional_revalidate_url
from src.shared.utils import now_iso

from .lifecycle import (
    ProviderBoardTimeoutError,
    apply_parser_stats,
    apply_provider_cache_decision,
    build_provider_entry_report,
    emit_provider_board_progress,
    finalize_provider_board_report,
    mark_provider_board_timeout,
    provider_family_deadline,
    provider_family_status,
    provider_partial_failure_summary,
    provider_revalidate_not_modified,
    resolve_provider_board_timeout_s,
    run_provider_board_with_timeout,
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
FetchPayloadWithMeta = Callable[[str, dict[str, str] | None], tuple[Any, dict[str, Any]]]
SourceSlug = Callable[[dict[str, object]], str]

JSON_FEED_SOURCE_FETCH_CONCURRENCY = 6
SMARTRECRUITERS_DETAIL_CONCURRENCY = 4
SMARTRECRUITERS_DETAIL_PACING_S = 0.05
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
            now = time.monotonic()
            start_at = now
            if self._last_started is not None:
                start_at = max(now, self._last_started + self._interval_s)
            self._last_started = start_at
        delay = start_at - now
        if delay > 0:
            # Sleep outside the lock: an abandoned timed-out board worker must
            # never hold the pacer and block the sibling boards behind it.
            time.sleep(delay)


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
    # 0 = follow the feed's own total without a fixed page cap; 1 = single page.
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


def _json_feed_payload_count(payload: Any, spec: JsonFeedSpec) -> int:
    if isinstance(payload, list):
        return len(payload)
    if isinstance(payload, dict) and spec.payload_key:
        rows = payload.get(spec.payload_key)
        if isinstance(rows, list):
            return len(rows)
    return 0


def _json_feed_pagination_meta(
    *, pages_fetched: int, total: int, have: int, page_size: int
) -> dict[str, Any]:
    remaining = max(0, total - have)
    return {
        "pagesFetched": pages_fetched,
        "totalReported": max(total, have),
        "paginationTruncated": bool(remaining > 0),
        "paginationPagesNotFetched": (remaining + page_size - 1) // page_size if remaining else 0,
        "paginationRemainingCount": remaining,
    }


def _fetch_json_feed_payload_with_meta(
    endpoint: str,
    spec: JsonFeedSpec,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
    *,
    capture_headers: dict[str, str] | None = None,
    retry_after: Callable[[Exception], float] | None = None,
) -> tuple[Any, dict[str, Any]]:
    """Fetch the listing and report pages fetched, reported total, and leftover pages.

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
    page_size = max(1, spec.page_size)
    total = _json_feed_total(payload, spec)
    have = _json_feed_payload_count(payload, spec)
    if not spec.page_offset_param or spec.max_pages == 1:
        return payload, _json_feed_pagination_meta(
            pages_fetched=1, total=total or have, have=have, page_size=page_size
        )
    if not total or have >= total:
        return payload, _json_feed_pagination_meta(
            pages_fetched=1, total=total or have, have=have, page_size=page_size
        )
    pages_fetched = 1
    while have < total:
        if spec.max_pages > 1 and pages_fetched >= spec.max_pages:
            break
        offset = pages_fetched * page_size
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
        merged_count = _json_feed_payload_count(merged, spec)
        if merged is payload or merged_count <= have:
            break
        page_rows = _json_feed_payload_count(page, spec)
        payload, have = merged, merged_count
        pages_fetched += 1
        if page_rows < page_size:
            break
    return payload, _json_feed_pagination_meta(
        pages_fetched=pages_fetched, total=total, have=have, page_size=page_size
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
    payload, _meta = _fetch_json_feed_payload_with_meta(
        endpoint,
        spec,
        fetch_text,
        timeout_s,
        retries,
        backoff_s,
        capture_headers=capture_headers,
        retry_after=retry_after,
    )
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


_SMARTRECRUITERS_DETAIL_EXCEPTIONS = (
    *EXPECTED_PROVIDER_API_SOURCE_EXCEPTIONS,
    ValueError,
    TypeError,
)


def _smartrecruiters_detail_target(
    row: Mapping[str, Any], source: dict[str, object], spec: JsonFeedSpec
) -> tuple[str, str]:
    source_job_id = clean_text(row.get("sourceJobId"))
    match = re.match(r"^smartrecruiters:[^:]+:(\d+)$", source_job_id)
    posting_id = match.group(1) if match else ""
    if not posting_id:
        link = clean_text(row.get("jobLink"))
        link_match = re.search(r"/(?:postings/)?(\d+)(?:-[^/?#]+)?/?$", link)
        posting_id = link_match.group(1) if link_match else ""
    if not posting_id:
        return "", ""
    endpoint = _build_json_feed_url(source, spec)
    base = endpoint.split("?", 1)[0].rstrip("/")
    if base.endswith("/postings"):
        return f"{base}/{posting_id}", posting_id
    endpoint_match = re.match(r"^(https?://[^/]+/v1/companies/[^/]+/postings)", base)
    if endpoint_match:
        return f"{endpoint_match.group(1)}/{posting_id}", posting_id
    company_id = clean_text(source.get("company_id"))
    if company_id:
        return (
            f"https://api.smartrecruiters.com/v1/companies/{company_id}/postings/{posting_id}",
            posting_id,
        )
    return "", ""


def _enrich_smartrecruiters_rows_with_detail(
    rows: list[RawJob],
    *,
    source: dict[str, object],
    spec: JsonFeedSpec,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
    pacer: _RequestPacer | None = None,
) -> None:
    """Attach API ``active``/uuid/body evidence from each posting detail.

    The list endpoint only returns currently active postings and omits ``active``
    and ``jobAd``. The detail endpoint is the only API source of the real
    ``active`` flag (an expired posting answers ``active: false`` while its public
    page still returns HTTP 200) and of the body sections. A failed detail fetch
    leaves the list-row evidence in place; it must not discard the posting.
    """
    pairs = [(row, *_smartrecruiters_detail_target(row, source, spec)) for row in rows]
    pairs = [(row, url, posting_id) for row, url, posting_id in pairs if url]
    if not pairs:
        return
    deadline = time.monotonic() + max(1.0, float(timeout_s or 0)) if timeout_s else None

    def enrich(pair: tuple[RawJob, str, str]) -> None:
        row, url, posting_id = pair
        if deadline is not None and time.monotonic() > deadline:
            return
        if pacer is not None:
            pacer.wait()
        detail_payload = _fetch_smartrecruiters_detail(
            url, fetch_text, timeout_s, retries, backoff_s
        )
        if detail_payload is None:
            return
        _apply_smartrecruiters_detail_evidence(row, detail_payload, posting_id)

    workers = min(SMARTRECRUITERS_DETAIL_CONCURRENCY, len(pairs))
    if workers <= 1:
        for pair in pairs:
            enrich(pair)
        return
    with ThreadPoolExecutor(max_workers=workers) as executor:
        list(executor.map(enrich, pairs))


def _fetch_smartrecruiters_detail(
    url: str,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
) -> dict[str, Any] | None:
    try:
        payload = json.loads(
            _fetch_json_text(
                url,
                fetch_text,
                timeout_s,
                min(max(0, int(retries or 0)), 1),
                backoff_s,
            )
        )
    except _SMARTRECRUITERS_DETAIL_EXCEPTIONS:
        return None
    return payload if isinstance(payload, dict) else None


def _apply_smartrecruiters_detail_evidence(
    row: RawJob, detail_payload: dict[str, Any], posting_id: str
) -> None:
    returned_id = clean_text(detail_payload.get("id") or detail_payload.get("postingId"))
    if returned_id and returned_id != posting_id:
        return
    evidence = smartrecruiters_detail_evidence(detail_payload)
    if evidence.get("active") is not None:
        row["active"] = evidence["active"]
    if evidence.get("uuid"):
        row["uuid"] = evidence["uuid"]
    if evidence.get("bodyHash"):
        row["bodyHash"] = evidence["bodyHash"]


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
        max_pages=0,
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


def _init_json_feed_pagination_fields(entry_report: dict[str, object]) -> None:
    entry_report.setdefault("pagesFetched", 0)
    entry_report.setdefault("totalReported", 0)
    entry_report.setdefault("collectedCount", 0)
    entry_report.setdefault("paginationTruncated", False)
    entry_report.setdefault("paginationPagesNotFetched", 0)
    entry_report.setdefault("paginationRemainingCount", 0)


def _apply_json_feed_pagination_fields(
    entry_report: dict[str, object], meta: dict[str, Any], parsed: list[RawJob]
) -> None:
    raw_fetched = entry_report.get("fetchedCount")
    fetched = raw_fetched if isinstance(raw_fetched, int) else 0
    entry_report["pagesFetched"] = max(1, int(meta.get("pagesFetched") or 1))
    entry_report["totalReported"] = max(int(meta.get("totalReported") or 0), fetched)
    entry_report["collectedCount"] = len(parsed)
    entry_report["paginationTruncated"] = bool(meta.get("paginationTruncated"))
    entry_report["paginationPagesNotFetched"] = max(
        0, int(meta.get("paginationPagesNotFetched") or 0)
    )
    entry_report["paginationRemainingCount"] = max(
        0, int(meta.get("paginationRemainingCount") or 0)
    )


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


@dataclass
class _JsonFeedBoardRun:
    """One family run's per-board execution, timing, and progress state."""

    adapter_name: str
    registry_adapter: str
    default_error: str
    parse_payload: ParsePayload | None
    build_url: BuildUrl
    payload_count: PayloadCount | None
    fetch_text: Callable[[str, int], str]
    fetch_payload: FetchPayload | None
    fetch_payload_with_meta: FetchPayloadWithMeta | None
    timeout_s: int
    retries: int
    backoff_s: float
    source_state_rows: dict[str, dict[str, object]] | None
    force_refresh_all: bool
    parse_payload_with_stats: ParsePayloadWithStats | None
    source_slug: SourceSlug | None
    retry_after: Callable[[Exception], float] | None
    progress_callback: Callable[..., Any] | None
    board_bound_s: float
    family_deadline: float | None
    sources_total: int
    pacer: _RequestPacer
    state_lock: Any
    progress_state: dict[str, int]

    def _family_deadline_exhausted(self) -> bool:
        return self.family_deadline is not None and time.monotonic() >= self.family_deadline

    def _emit(
        self,
        source_name: str,
        endpoint: str,
        board_index: int,
        outcome: str = "",
        *,
        notify: bool = True,
    ) -> None:
        with self.state_lock:
            if outcome:
                self.progress_state["completed"] += 1
                if outcome in {"failed", "timed_out"}:
                    self.progress_state["failed"] += 1
                if outcome == "timed_out":
                    self.progress_state["timedOut"] += 1
            if not notify or self._family_deadline_exhausted():
                # The finish reserve is only ~1s. Once the family clock is spent,
                # keep the per-board result rows in memory and stop writing task
                # state from every remaining board; those writes are what pushed
                # the outer source ceiling over the edge and discarded the family.
                return
            # Callbacks may update one shared task file: emit under the lock so two
            # boards finishing together cannot race their progress writes.
            emit_provider_board_progress(
                self.progress_callback,
                adapter_name=self.adapter_name,
                board_name=source_name,
                board_url=endpoint,
                board_index=board_index,
                board_total=self.sources_total,
                completed=int(self.progress_state["completed"]),
                failed=int(self.progress_state["failed"]),
                timed_out=int(self.progress_state["timedOut"]),
                outcome=outcome,
            )

    def _deadline(self) -> tuple[float, str, str, bool]:
        if self.family_deadline is None:
            return self.board_bound_s, "board_timeout", "", False
        remaining = self.family_deadline - time.monotonic()
        if remaining <= 0:
            return (
                0.0,
                "family_ceiling",
                "family safety ceiling timeout: timed out before board start",
                True,
            )
        if remaining < self.board_bound_s:
            return (
                remaining,
                "family_ceiling",
                f"family safety ceiling timeout: timed out after {remaining:.1f}s "
                "before the board finished",
                False,
            )
        return self.board_bound_s, "board_timeout", "", False

    def _execute_board(
        self,
        source: dict[str, object],
        *,
        source_name: str,
        studio: str,
        endpoint: str,
        base_report: dict[str, object],
    ) -> tuple[list[RawJob], dict[str, object], str, str]:
        source_jobs: list[RawJob] = []
        error = ""
        error_provider_url = ""
        entry_report = dict(base_report)
        _init_json_feed_pagination_fields(entry_report)
        if not endpoint:
            entry_report["status"] = "error"
            entry_report["error"] = self.default_error
            error = f"{self.registry_adapter}:{source_name}: {self.default_error}"
            return source_jobs, entry_report, error, error_provider_url
        if skip_provider_for_cache(entry_report):
            return source_jobs, entry_report, error, error_provider_url
        self.pacer.wait()
        if provider_revalidate_not_modified(
            url=endpoint,
            entry_report=entry_report,
            source_name=source_name,
            source_state_rows=self.source_state_rows,
            timeout_s=self.timeout_s,
            revalidate_url=conditional_revalidate_url,
        ):
            return source_jobs, entry_report, error, error_provider_url
        try:
            fetch_started = time.perf_counter()
            captured: dict[str, str] = {}
            pagination_meta: dict[str, Any] = {}
            if self.fetch_payload_with_meta is not None:
                payload, pagination_meta = self.fetch_payload_with_meta(endpoint, captured)
            else:
                payload = _resolve_json_feed_fetch(
                    endpoint,
                    self.fetch_payload,
                    self.fetch_text,
                    self.timeout_s,
                    self.retries,
                    self.backoff_s,
                    capture_headers=captured,
                    retry_after=self.retry_after,
                )
            apply_full_read_response_headers(entry_report, captured)
            entry_report["fetchMs"] = _elapsed_ms(fetch_started)
            parse_started = time.perf_counter()
            parsed, parse_stats = _parse_with_optional_stats(
                self.parse_payload,
                self.parse_payload_with_stats,
                source,
                payload,
                studio,
            )
            entry_report["parseMs"] = _elapsed_ms(parse_started)
            _apply_parse_accounting(entry_report, parse_stats, payload, parsed, self.payload_count)
            _apply_json_feed_pagination_fields(entry_report, pagination_meta, parsed)
            for row in parsed:
                row["adapter"] = self.adapter_name
                row["studio"] = studio
            source_jobs.extend(parsed)
        except EXPECTED_PROVIDER_API_SOURCE_EXCEPTIONS as exc:
            reraise_unexpected_provider_api_source_exception(exc)
            entry_report["status"] = "error"
            entry_report["error"] = str(exc)
            _apply_workable_429_cooldown(entry_report, self.adapter_name, exc)
            error_provider_url = endpoint
            error = f"{self.registry_adapter}:{source_name}: {exc}"
        return source_jobs, entry_report, error, error_provider_url

    def _record_timeout(
        self,
        base_report: dict[str, object],
        *,
        source_name: str,
        endpoint: str,
        board_index: int,
        started_monotonic: float,
        timeout_s: float,
        deadline_kind: str,
        detail: str,
        notify: bool = True,
    ) -> tuple[list[RawJob], dict[str, object], str, str]:
        mark_provider_board_timeout(
            base_report,
            adapter_name=self.adapter_name,
            source_name=source_name,
            bound_s=self.board_bound_s,
            deadline_kind=deadline_kind,
            timeout_s=timeout_s,
            started_monotonic=started_monotonic,
            detail=detail,
        )
        self._emit(source_name, endpoint, board_index, "timed_out", notify=notify)
        return [], base_report, str(base_report["error"]), endpoint

    def process_source(
        self, board_index: int, source: dict[str, object]
    ) -> tuple[list[RawJob], dict[str, object], str, str]:
        source_name, studio = _json_feed_source_identity(source, self.registry_adapter)
        endpoint = self.build_url(source)
        board_slug = self.source_slug(source) if self.source_slug is not None else ""
        started_monotonic = time.perf_counter()
        base_report: dict[str, object] = build_provider_entry_report(
            adapter_name=self.adapter_name,
            studio=studio,
            source_name=source_name,
            extra=_entry_extra_for_board(
                endpoint=endpoint,
                board_slug=board_slug,
                source_id=clean_text(source.get("id")),
            ),
        )
        base_report["startedAt"] = now_iso()
        base_report["boardTimeoutMs"] = max(0, int(round(self.board_bound_s * 1000)))
        apply_provider_cache_decision(
            entry_report=base_report,
            source_name=source_name,
            adapter_name=self.adapter_name,
            source_state_rows=self.source_state_rows,
            force_refresh_all=self.force_refresh_all,
            url=endpoint,
        )
        if self._family_deadline_exhausted():
            return self._record_timeout(
                base_report,
                source_name=source_name,
                endpoint=endpoint,
                board_index=board_index,
                started_monotonic=started_monotonic,
                timeout_s=0.0,
                deadline_kind="family_ceiling",
                detail="family safety ceiling timeout: timed out before board start",
                notify=False,
            )
        self._emit(source_name, endpoint, board_index)
        timeout_to_use, deadline_kind, detail, exhausted = self._deadline()
        if exhausted:
            return self._record_timeout(
                base_report,
                source_name=source_name,
                endpoint=endpoint,
                board_index=board_index,
                started_monotonic=started_monotonic,
                timeout_s=0.0,
                deadline_kind=deadline_kind,
                detail=detail,
                notify=False,
            )
        try:
            source_jobs, entry_report, error, error_provider_url = run_provider_board_with_timeout(
                partial(
                    self._execute_board,
                    source,
                    source_name=source_name,
                    studio=studio,
                    endpoint=endpoint,
                    base_report=base_report,
                ),
                board_name=source_name,
                timeout_s=timeout_to_use,
                deadline_kind=deadline_kind,
            )
            finalize_provider_board_report(
                entry_report,
                started_monotonic=started_monotonic,
                timeout_ms=self.board_bound_s * 1000,
            )
        except ProviderBoardTimeoutError:
            return self._record_timeout(
                base_report,
                source_name=source_name,
                endpoint=endpoint,
                board_index=board_index,
                started_monotonic=started_monotonic,
                timeout_s=timeout_to_use,
                deadline_kind=deadline_kind,
                detail=detail,
                notify=not self._family_deadline_exhausted(),
            )
        outcome = clean_text(entry_report.get("outcome")) or (
            "ok" if clean_text(entry_report.get("status")).lower() == "ok" else "failed"
        )
        self._emit(source_name, endpoint, board_index, outcome)
        return source_jobs, entry_report, error, error_provider_url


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
    fetch_payload_with_meta: FetchPayloadWithMeta | None = None,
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
    progress_callback: Callable[..., Any] | None = None,
    board_timeout_s: float | None = None,
) -> list[RawJob]:
    jobs: list[RawJob] = []
    errors: list[str] = []
    details: list[dict[str, object]] = []
    provider_url = ""
    sources = list(registry_entries(registry_adapter))
    board_bound_s = resolve_provider_board_timeout_s(
        board_timeout_s=board_timeout_s,
        retries=retries,
        timeout_s=timeout_s,
        backoff_s=backoff_s,
        source_state_rows=source_state_rows,
        source_names=[
            _json_feed_source_identity(source, registry_adapter)[0] for source in sources
        ],
    )
    family_deadline, _family_ceiling_s = provider_family_deadline()
    concurrency = max(1, min(source_fetch_concurrency, len(sources) or 1))
    run = _JsonFeedBoardRun(
        adapter_name=adapter_name,
        registry_adapter=registry_adapter,
        default_error=default_error,
        parse_payload=parse_payload,
        build_url=build_url,
        payload_count=payload_count,
        fetch_text=fetch_text,
        fetch_payload=fetch_payload,
        fetch_payload_with_meta=fetch_payload_with_meta,
        timeout_s=timeout_s,
        retries=retries,
        backoff_s=backoff_s,
        source_state_rows=source_state_rows,
        force_refresh_all=force_refresh_all,
        parse_payload_with_stats=parse_payload_with_stats,
        source_slug=source_slug,
        retry_after=retry_after,
        progress_callback=progress_callback,
        board_bound_s=board_bound_s,
        family_deadline=family_deadline,
        sources_total=len(sources),
        pacer=_RequestPacer(request_min_interval_s),
        state_lock=threading.Lock(),
        progress_state={"completed": 0, "failed": 0, "timedOut": 0},
    )
    if concurrency <= 1 or len(sources) <= 1:
        results = [
            run.process_source(index, source) for index, source in enumerate(sources, start=1)
        ]
    else:
        with ThreadPoolExecutor(max_workers=concurrency) as executor:
            results = list(
                executor.map(
                    run.process_source,
                    range(1, len(sources) + 1),
                    sources,
                )
            )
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
        family_status=provider_family_status(details, errors),
    )
    return jobs


def _emit_json_feed_diagnostics(
    *,
    registry_adapter: str,
    adapter_name: str,
    provider_url: str,
    details: list[dict[str, object]],
    errors: list[str],
    family_status: str = "",
) -> None:
    partial_failure = provider_partial_failure_summary(details, errors)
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
        detail_pacer = (
            _RequestPacer(SMARTRECRUITERS_DETAIL_PACING_S)
            if adapter_name == "smartrecruiters"
            else None
        )

        def parse_and_enrich(
            source: dict[str, object], payload: Any, studio: str
        ) -> tuple[list[RawJob], dict[str, Any]]:
            rows, stats = _parse_json_feed_payload(source, payload, studio, spec)
            if adapter_name == "smartrecruiters" and rows:
                _enrich_smartrecruiters_rows_with_detail(
                    rows,
                    source=source,
                    spec=spec,
                    fetch_text=fetch_text,
                    timeout_s=timeout_s,
                    retries=retries,
                    backoff_s=backoff_s,
                    pacer=detail_pacer,
                )
            return rows, stats

        return _run_json_feed_sources(
            adapter_name=adapter_name,
            registry_adapter=registry_adapter,
            default_error=spec.default_error,
            parse_payload_with_stats=parse_and_enrich,
            build_url=lambda source: _build_json_feed_url(source, spec),
            source_slug=lambda source: _json_feed_board_slug(source, spec),
            fetch_payload_with_meta=lambda endpoint, capture: _fetch_json_feed_payload_with_meta(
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
