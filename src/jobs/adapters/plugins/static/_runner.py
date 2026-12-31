"""Static plugin runner infrastructure.

AI boundary owns: shared static plugin run orchestration, detail fetching, card parsing, and diagnostics.
AI boundary implement in: this file for generic static plugin execution; individual studio extraction stays in plugin modules.
AI boundary search before contracts: static rendered-card helpers, plugin types, static runtime support, and jobs_static tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused static plugin runner tests.
"""

from __future__ import annotations

import hashlib
import re
import time
from collections.abc import Callable
from dataclasses import dataclass
from html import unescape
from typing import Any
from urllib.parse import urljoin, urlparse

from src.jobs.adapters.html_parsers import strip_html_text
from src.jobs.adapters.plugins.static import _heuristics
from src.jobs.adapters.plugins.types import AdapterPluginContext
from src.jobs.adapters.static_listing_pagination import (
    STATIC_PAGINATION_FOLLOW_TIME_BUDGET_S,
    pagination_anchors_for_html,
)
from src.jobs.adapters.static_runtime_support import (
    is_static_fetch_fallback_exception,
    safe_page_urljoin,
)
from src.jobs.common.browser_fallback_policy import browser_fallback_block_reason
from src.jobs.models import RawJob
from src.jobs.page_gating import (
    classify_job_page,
    dead_listing_page_meta,
    looks_like_job_title_candidate,
    looks_like_static_parser_noise_title,
)
from src.jobs.text_utils import clean_text
from src.scrapers import domain_profiles

_EXPECTED_STATIC_PLUGIN_FETCH_EXCEPTIONS = (OSError, RuntimeError, ValueError)


@dataclass(frozen=True)
class SimpleStaticPlugin:
    source_id: str
    default_company: str
    fallback_source: str = ""
    parser_stale_hint: str = ""
    use_page_gate: bool = False
    playwright_on_fetch_error: bool = False
    playwright_on_js_shell: bool = False
    require_generic_parser: bool = False
    empty_detail_fetch_required: bool | None = False
    empty_detail_traversal_mode: str = "listing_only"
    # Feed mode: when set, the plugin recovers rows from a server-rendered RSS feed
    # instead of parsing the page HTML (see ``_feed_postings``); ``filter_feed_keywords``
    # applies the conservative role-keyword gate for mixed news feeds, and should be
    # disabled for dedicated jobs-only feeds.
    feed_url_builder: Callable[[str], str] | None = None
    filter_feed_keywords: bool = True


@dataclass(frozen=True)
class SimpleStaticContext:
    page_url: str
    html: str
    source_row: dict[str, Any]
    company: str
    source_id: str
    parse_jobpostings_from_html: Callable[..., list[dict[str, Any]]] | None = None


def static_identity_handler(*identities: str) -> Callable[[AdapterPluginContext], bool]:
    normalized = {clean_text(identity).lower() for identity in identities if clean_text(identity)}

    def can_handle(ctx: AdapterPluginContext) -> bool:
        return clean_text(ctx.source_identity).lower() in normalized

    return can_handle


def looks_like_listing_role_title(title: str) -> bool:
    """Job-title-looking listing heading that is not noise or a section header.

    Shared by the generic WP10 list-only fallback and leaf plugins that post-filter
    extracted titles (e.g. pages where the hero heading shares the role-title markup).
    """
    if looks_like_static_parser_noise_title(title):
        return False
    return looks_like_job_title_candidate(title)


def static_job_row(
    ctx: SimpleStaticContext,
    *,
    link: str,
    title: str,
    city: str = "",
    country: str = "",
    work_type: str = "",
    contract_type: str = "",
    **extra: Any,
) -> RawJob:
    return {
        "sourceJobId": f"static:{ctx.source_id}:{hashlib.sha1(link.encode('utf-8')).hexdigest()[:10]}",
        "title": title,
        "company": ctx.company,
        "city": city,
        "country": country,
        "workType": work_type,
        "contractType": contract_type,
        "jobLink": link,
        "sector": "Game",
        "postedAt": "",
        **extra,
    }


def static_listing_anchor_link(page_url: str, title: str) -> str:
    """On-page anchor link for a list-only role that has no per-role detail URL.

    Anchors the row to the careers page with a title-derived ``?static-role=<slug>``
    query parameter so ``sourceJobId`` stays distinct per role and the link stays
    on-domain. A query parameter is used (not a ``#`` fragment) deliberately: URL
    normalization strips fragments at several pipeline stages (plugin-row dedup,
    canonicalization, dedup fingerprinting), which would otherwise collapse every
    role on the page into a single surviving row. Query parameters survive
    normalization, so list-only rows stay distinct end-to-end.
    """
    slug = clean_text(title).lower().replace("&", "and").replace(" ", "-")
    return clean_text(urljoin(page_url, "?static-role=" + slug))


def static_list_only_job_rows(
    ctx: SimpleStaticContext,
    *,
    block_sep: re.Pattern[str],
    title_re: re.Pattern[str],
) -> list[RawJob]:
    """Extract list-only roles from a server-rendered page with no per-role links.

    ``block_sep`` must be a lookahead pattern that splits the HTML just before each role
    block (e.g. ``(?=class="role")``); ``title_re`` must capture the role title in
    group 1. Each title becomes a ``static_job_row`` anchored via
    :func:`static_listing_anchor_link` so rows are distinct and on-domain.
    """
    jobs: list[RawJob] = []
    seen: set[str] = set()
    blocks = block_sep.split(ctx.html or "")
    for block in blocks[1:]:
        title_match = title_re.search(block)
        if not title_match:
            continue
        title = clean_text(unescape(strip_html_text(title_match.group(1))))
        if not title:
            continue
        link = static_listing_anchor_link(ctx.page_url, title)
        if link in seen:
            continue
        seen.add(link)
        jobs.append(static_job_row(ctx, link=link, title=title))
    return jobs


def static_listing_job_row(
    *,
    source_id: str,
    link: str,
    title: str,
    company: str,
    city: str = "",
    country: str = "",
    work_type: str = "",
    contract_type: str = "",
    locations: list[dict[str, str]] | None = None,
    location_summary: str | None = None,
    **extra: Any,
) -> RawJob:
    row: RawJob = {
        "sourceJobId": f"static:{source_id}:{hashlib.sha1(link.encode('utf-8')).hexdigest()[:10]}",
        "title": title,
        "company": company,
        "city": city,
        "country": country,
        "workType": work_type,
        "contractType": contract_type,
        "jobLink": link,
        "sector": "Game",
        "postedAt": "",
        "adapter": "static",
        "studio": company,
        "source": "",
    }
    if locations is not None:
        row["locations"] = locations
    if location_summary is not None:
        row["locationSummary"] = location_summary
    row.update(extra)
    return row


def first_static_page(pages: list[str]) -> str:
    return clean_text(pages[0]) if pages else ""


def static_plugin_context_values(
    *,
    source_row: dict[str, Any],
    default_company: str,
    default_source_id: str,
    default_source_name: str,
) -> tuple[str, str, str]:
    company = (
        clean_text(source_row.get("company") or source_row.get("studio") or source_row.get("name"))
        or default_company
    )
    source_id = clean_text(source_row.get("id")) or default_source_id
    source_name = clean_text(source_row.get("name")) or default_source_name
    return company, source_id, source_name


def _meta(source_row: dict[str, Any], classification: str, **values: Any) -> None:
    source_row["_staticPluginMeta"] = _heuristics.build_static_plugin_meta(classification, **values)


def fetch_static_plugin_html(
    *,
    fetch_text: Callable[[str, int], str],
    page_url: str,
    timeout_s: int,
    source_row: dict[str, Any],
) -> str:
    try:
        return fetch_text(page_url, timeout_s)
    except _EXPECTED_STATIC_PLUGIN_FETCH_EXCEPTIONS as exc:
        if not is_static_fetch_fallback_exception(exc):
            raise
        classification, recommend = _heuristics.classify_fetch_exception(exc)
        _meta(
            source_row,
            classification,
            browser_fallback_recommended=bool(recommend),
            extractor_hint="fetch_failed",
            error=str(exc),
        )
        return ""


def static_plugin_blocked_by_js_shell(
    *,
    html: str,
    page_url: str,
    source_row: dict[str, Any],
) -> bool:
    if not _heuristics.detect_js_shell(html):
        return False
    _meta(
        source_row,
        _heuristics.CLASSIFICATION_BLOCKED_OR_CHALLENGE,
        browser_fallback_recommended=True,
        extractor_hint="js_shell_detected",
        ats_links=_heuristics.detect_outbound_ats_links(html, base_url=page_url),
    )
    return True


def stamp_static_plugin_rows(
    *,
    rows: list[dict[str, Any]],
    company: str,
    source_name: str,
) -> list[RawJob]:
    for row in rows:
        if isinstance(row, dict):
            row["adapter"] = "static"
            row["studio"] = company
            row["source"] = source_name
    return [row for row in rows if isinstance(row, dict)]


def record_static_plugin_empty_parse(
    *,
    html: str,
    page_url: str,
    source_row: dict[str, Any],
) -> None:
    ats_links = _heuristics.detect_outbound_ats_links(html, base_url=page_url)
    if _heuristics.detect_no_openings(html):
        _meta(
            source_row,
            _heuristics.CLASSIFICATION_EMPTY_CONFIRMED,
            browser_fallback_recommended=False,
            empty_confirmed=True,
            extractor_hint="explicit_no_openings_marker",
            ats_links=ats_links,
        )
        return
    likely_js = _heuristics.detect_js_shell(html) or _heuristics.visible_text_len(html) < 400
    _meta(
        source_row,
        _heuristics.CLASSIFICATION_BLOCKED_OR_CHALLENGE
        if likely_js
        else _heuristics.CLASSIFICATION_FETCH_OK_EXTRACT_ZERO,
        browser_fallback_recommended=True,
        extractor_hint="parse_empty_js_shell_suspected" if likely_js else "parse_empty",
        ats_links=ats_links,
    )


def static_detail_link_rows(
    *,
    html: str,
    page_url: str,
    company: str,
    source_id: str,
    is_probable_detail_url: Callable[[str], bool],
) -> list[RawJob]:
    base_host = (urlparse(page_url).netloc or "").lower()
    row_index_by_link: dict[str, int] = {}
    rows: list[RawJob] = []
    for match in re.finditer(r'(?is)<a[^>]+href=["\']([^"\']+)["\'][^>]*>(.*?)</a>', html or ""):
        href = clean_text(match.group(1))
        if not href:
            continue
        absolute = safe_page_urljoin(page_url, href)
        if (urlparse(absolute).netloc or "").lower() != base_host:
            continue
        if not is_probable_detail_url(absolute):
            continue
        anchor_inner = match.group(2) or ""
        anchor_text = strip_html_text(re.sub(r"(?is)<[^>]+>", " ", anchor_inner)).strip() or "Job"
        row_index = row_index_by_link.get(absolute)
        if row_index is not None:
            existing = rows[row_index]
            if not looks_like_job_title_candidate(clean_text(existing.get("title"))) and (
                looks_like_job_title_candidate(anchor_text)
            ):
                existing["title"] = anchor_text[:200]
            continue
        row_index_by_link[absolute] = len(rows)
        rows.append(
            {
                "title": anchor_text[:200],
                "company": company,
                "jobLink": absolute,
                "sourceJobId": f"{source_id}:{absolute}",
                "city": "",
                "country": "",
                "workType": "",
                "contractType": "",
                "sector": "Game",
                "postedAt": "",
            }
        )
    return rows


def parse_generic_jobpostings(ctx: SimpleStaticContext) -> list[dict[str, Any]]:
    parser = ctx.parse_jobpostings_from_html
    if not callable(parser):
        return []
    return parser(
        ctx.html,
        base_url=ctx.page_url,
        fallback_company=ctx.company,
        fallback_source_id_prefix=f"static:{ctx.source_id}",
    )


def parse_domain_profile_jobpostings(ctx: SimpleStaticContext) -> list[dict[str, Any]]:
    profile = domain_profiles.domain_profile_for_url(ctx.page_url)
    return generic_parser_then_detail_links(
        ctx,
        extra_anchor_filter=lambda url: domain_profiles.is_probable_job_detail_url(url, profile),
    )


def generic_parser_then_detail_links(
    ctx: SimpleStaticContext,
    *,
    extra_anchor_filter: Callable[[str], bool] | None = None,
) -> list[dict[str, Any]]:
    rows = parse_generic_jobpostings(ctx)
    if rows:
        return rows
    return static_detail_link_rows(
        html=ctx.html,
        page_url=ctx.page_url,
        company=ctx.company,
        source_id=ctx.source_id,
        is_probable_detail_url=extra_anchor_filter or (lambda _href: True),
    )


def try_static_plugin_browser_fallback(
    try_playwright: Callable[[str, int], tuple[str, str]] | None,
    page_url: str,
    timeout_s: int,
    *,
    error: str = "",
) -> tuple[str, str]:
    """Call a static plugin's browser fallback only when policy allows it."""
    if not callable(try_playwright):
        return "", ""
    if browser_fallback_block_reason(page_url, error=error):
        return "", ""
    return try_playwright(page_url, timeout_s)


def run_listing_plugin(
    *,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
    pages: list[str],
    source_row: dict[str, Any],
    extract_jobs: Callable[..., list[RawJob]],
    expected_fetch_exceptions: tuple[type[Exception], ...],
    default_company: str,
    default_source_id: str,
    parser_stale_hint: str,
    try_playwright: Callable[[str, int], tuple[str, str]] | None = None,
    **kwargs: Any,
) -> list[RawJob]:
    _ = (retries, backoff_s, kwargs)
    if not pages:
        return []
    page_url = clean_text(pages[0])
    if not page_url:
        return []
    company = (
        clean_text(source_row.get("company") or source_row.get("studio") or source_row.get("name"))
        or default_company
    )
    source_id = (source_row.get("id") or "").strip() or default_source_id

    try:
        html = fetch_text(page_url, timeout_s)
    except expected_fetch_exceptions as exc:
        if not is_static_fetch_fallback_exception(exc):
            raise
        classification, recommend = _heuristics.classify_fetch_exception(exc)
        source_row["_staticPluginMeta"] = _heuristics.build_static_plugin_meta(
            classification,
            browser_fallback_recommended=bool(recommend),
            extractor_hint="fetch_failed",
            error=str(exc),
        )
        return []

    rows = extract_jobs(html, page_url=page_url, company=company, source_id=source_id)
    if not rows and callable(try_playwright):
        browser_html, _ = try_static_plugin_browser_fallback(
            try_playwright, page_url, max(3, min(timeout_s, 25))
        )
        if browser_html:
            html = browser_html
            rows = extract_jobs(html, page_url=page_url, company=company, source_id=source_id)

    if rows:
        source_row["_staticPluginMeta"] = _heuristics.build_static_plugin_meta(
            _heuristics.CLASSIFICATION_OK_WITH_JOBS,
            detail_fetch_required=False,
            detail_traversal_mode="listing_only",
        )
        source_name = clean_text(source_row.get("name")) or company
        for row in rows:
            row["source"] = source_name
        return rows

    if _heuristics.detect_no_openings(html):
        source_row["_staticPluginMeta"] = _heuristics.build_static_plugin_meta(
            _heuristics.CLASSIFICATION_EMPTY_CONFIRMED,
            browser_fallback_recommended=False,
            empty_confirmed=True,
            extractor_hint="explicit_no_openings_marker",
            detail_fetch_required=False,
            detail_traversal_mode="listing_only",
        )
        return []

    browser_recommended = bool(_heuristics.detect_js_shell(html))
    source_row["_staticPluginMeta"] = _heuristics.build_static_plugin_meta(
        _heuristics.CLASSIFICATION_JS_REQUIRED
        if browser_recommended
        else _heuristics.CLASSIFICATION_PARSER_STALE,
        browser_fallback_recommended=browser_recommended,
        extractor_hint=("js_shell_detected" if browser_recommended else parser_stale_hint),
        detail_fetch_required=False,
        detail_traversal_mode="listing_only",
    )
    return []


def _fetch_html(
    fetch_text: Callable[[str, int], str],
    page_url: str,
    timeout_s: int,
    source_row: dict[str, Any],
    spec: SimpleStaticPlugin,
    try_playwright: Callable[[str, int], tuple[str, str]] | None,
) -> str:
    try:
        html = fetch_text(page_url, timeout_s)
    except _EXPECTED_STATIC_PLUGIN_FETCH_EXCEPTIONS as exc:
        if not is_static_fetch_fallback_exception(exc):
            raise
        blocked = browser_fallback_block_reason(page_url, error=str(exc))
        if spec.playwright_on_fetch_error and try_playwright and not blocked:
            html, _ = try_static_plugin_browser_fallback(
                try_playwright, page_url, max(3, min(timeout_s, 30)), error=str(exc)
            )
            if html:
                return html
        if spec.parser_stale_hint:
            classification, recommend = _heuristics.classify_fetch_exception(exc)
            _meta(
                source_row,
                classification,
                browser_fallback_recommended=bool(recommend) and not blocked,
                extractor_hint="fetch_failed",
                error=str(exc),
            )
        return ""
    if spec.playwright_on_js_shell and try_playwright and _heuristics.detect_js_shell(html):
        rendered_html, _ = try_static_plugin_browser_fallback(
            try_playwright, page_url, max(3, min(timeout_s, 30))
        )
        return rendered_html or html
    return html


def _blocked_by_page_gate(
    html: str,
    page_url: str,
    source_row: dict[str, Any],
    company: str,
    spec: SimpleStaticPlugin,
    try_playwright: Callable[[str, int], tuple[str, str]] | None = None,
    timeout_s: int = 10,
) -> bool:
    if not spec.use_page_gate:
        return False
    job_like, gate_reason = classify_job_page(
        html, page_url, profile=source_row if isinstance(source_row, dict) else None
    )
    if job_like:
        return False
    if gate_reason == "dead_listing_page":
        if try_playwright:
            rendered_html, _ = try_static_plugin_browser_fallback(
                try_playwright, page_url, max(3, min(timeout_s, 30))
            )
            if rendered_html and rendered_html != html:
                job_like2, _ = classify_job_page(
                    rendered_html,
                    page_url,
                    profile=source_row if isinstance(source_row, dict) else None,
                )
                if job_like2:
                    return False
        source_row["_staticPluginMeta"] = dead_listing_page_meta(page_url=page_url, company=company)
    return True


def _pagination_now() -> float:
    """Clock seam for the measured pagination-follow time budget."""
    return time.perf_counter()


def _merge_plugin_fetch_stats(
    source_row: dict[str, Any],
    *,
    pages_fetched: int,
    total_reported: int,
    pagination_pages_not_fetched: int,
) -> None:
    meta = source_row.get("_staticPluginMeta")
    if not isinstance(meta, dict):
        meta = {}
    meta.update(
        {
            "pagesFetched": max(0, int(pages_fetched or 0)),
            "totalReported": max(0, int(total_reported or 0)),
            "paginationPagesNotFetched": max(0, int(pagination_pages_not_fetched or 0)),
            "paginationTruncated": int(pagination_pages_not_fetched or 0) > 0,
        }
    )
    source_row["_staticPluginMeta"] = meta


def _append_plugin_pagination_anchors(
    html: str,
    page_url: str,
    *,
    seen_pages: set[str],
    pending: list[str],
    queued_pagination: set[str],
) -> None:
    for url in pagination_anchors_for_html(html, page_url):
        if url not in seen_pages and url not in pending:
            pending.append(url)
            queued_pagination.add(url)


def _collect_plugin_seed_pages(
    *,
    fetch_text: Callable[[str, int], str],
    seed_pages: list[str],
    timeout_s: int,
    source_row: dict[str, Any],
    spec: SimpleStaticPlugin,
    try_playwright: Callable[[str, int], tuple[str, str]] | None,
) -> tuple[list[tuple[str, str]], set[str], set[str], list[str], set[str]] | None:
    fetched: list[tuple[str, str]] = []
    fetched_urls: set[str] = set()
    seen_pages: set[str] = set()
    pending: list[str] = []
    queued_pagination: set[str] = set()
    for index, seed_url in enumerate(seed_pages):
        try:
            html = _fetch_html(fetch_text, seed_url, timeout_s, source_row, spec, try_playwright)
        except Exception:
            if index == 0:
                raise
            break  # later seeds are best-effort
        if not html:
            if index == 0:
                return None
            break
        seen_pages.add(seed_url)
        fetched.append((seed_url, html))
        fetched_urls.add(seed_url)
        _append_plugin_pagination_anchors(
            html,
            seed_url,
            seen_pages=seen_pages,
            pending=pending,
            queued_pagination=queued_pagination,
        )
    return fetched, fetched_urls, seen_pages, pending, queued_pagination


def _follow_plugin_pagination_pages(
    *,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    source_row: dict[str, Any],
    spec: SimpleStaticPlugin,
    try_playwright: Callable[[str, int], tuple[str, str]] | None,
    fetched: list[tuple[str, str]],
    fetched_urls: set[str],
    seen_pages: set[str],
    pending: list[str],
    queued_pagination: set[str],
) -> None:
    follow_started: float | None = None
    while pending:
        next_url = clean_text(pending.pop(0))
        if not next_url or next_url in seen_pages:
            continue
        if follow_started is None:
            follow_started = _pagination_now()
        if _pagination_now() - follow_started >= max(
            0.0, float(STATIC_PAGINATION_FOLLOW_TIME_BUDGET_S)
        ):
            break
        seen_pages.add(next_url)
        try:
            next_html = _fetch_html(
                fetch_text, next_url, timeout_s, source_row, spec, try_playwright
            )
        except Exception:  # continuation pages are best-effort
            break
        if not next_html:
            break
        fetched.append((next_url, next_html))
        fetched_urls.add(next_url)
        _append_plugin_pagination_anchors(
            next_html,
            next_url,
            seen_pages=seen_pages,
            pending=pending,
            queued_pagination=queued_pagination,
        )


def _fetch_plugin_listing_pages(
    *,
    fetch_text: Callable[[str, int], str],
    seed_pages: list[str],
    timeout_s: int,
    source_row: dict[str, Any],
    spec: SimpleStaticPlugin,
    try_playwright: Callable[[str, int], tuple[str, str]] | None,
) -> tuple[list[tuple[str, str]], int]:
    """Every registry window page plus same-listing ``?page=N`` continuations.

    Registry windows are honored in full: every operator-configured ``pages``
    entry is fetched as a seed (first-seed failure aborts as before; later
    seed failures skip best-effort so one dead page never zeroes the
    harvest). Server-paginated boards advertise the rest of their universe
    via same-path ``?page=N`` anchors; continuation follows are bounded by the
    measured ``STATIC_PAGINATION_FOLLOW_TIME_BUDGET_S`` slice instead of the
    former fixed 6-page cap. Any discovered page the slice leaves unfetched is
    returned as a count, so pagination truncation is never silent. The kill
    switch gates only anchor *discovery* — configured seed windows always run.
    """
    seeded = _collect_plugin_seed_pages(
        fetch_text=fetch_text,
        seed_pages=seed_pages,
        timeout_s=timeout_s,
        source_row=source_row,
        spec=spec,
        try_playwright=try_playwright,
    )
    if seeded is None:
        return [], 0
    fetched, fetched_urls, seen_pages, pending, queued_pagination = seeded
    _follow_plugin_pagination_pages(
        fetch_text=fetch_text,
        timeout_s=timeout_s,
        source_row=source_row,
        spec=spec,
        try_playwright=try_playwright,
        fetched=fetched,
        fetched_urls=fetched_urls,
        seen_pages=seen_pages,
        pending=pending,
        queued_pagination=queued_pagination,
    )
    not_fetched = len([url for url in queued_pagination if url not in fetched_urls])
    return fetched, not_fetched


def run_simple_static_plugin(
    *,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
    pages: list[str],
    source_row: dict[str, Any],
    spec: SimpleStaticPlugin,
    parse_html: Callable[[SimpleStaticContext], list[RawJob]] | None = None,
    parse_jobpostings_from_html: Callable[..., list[dict[str, Any]]] | None = None,
    try_playwright: Callable[[str, int], tuple[str, str]] | None = None,
    company_override: str = "",
    source_id_override: str = "",
    **kwargs: Any,
) -> list[RawJob]:
    _ = (retries, backoff_s, kwargs)
    if not pages or (spec.require_generic_parser and not callable(parse_jobpostings_from_html)):
        return []
    if spec.feed_url_builder is not None:
        from ._feed_postings import run_website_feed_postings

        return run_website_feed_postings(
            fetch_text=fetch_text,
            timeout_s=timeout_s,
            retries=retries,
            backoff_s=backoff_s,
            pages=pages,
            source_row=source_row,
            source_id=spec.source_id,
            default_company=spec.default_company,
            feed_url_builder=spec.feed_url_builder,
            filter_role_keywords=spec.filter_feed_keywords,
        )
    assert parse_html is not None  # non-feed specs always supply a parser
    seed_pages = [clean_text(page) for page in pages if clean_text(page)]
    if not seed_pages:
        return []
    page_url = seed_pages[0]
    company = company_override or (
        clean_text(source_row.get("company") or source_row.get("studio") or source_row.get("name"))
        or spec.default_company
    )
    source_id = source_id_override or clean_text(source_row.get("id")) or spec.source_id
    fetched_pages, pagination_pages_not_fetched = _fetch_plugin_listing_pages(
        fetch_text=fetch_text,
        seed_pages=seed_pages,
        timeout_s=timeout_s,
        source_row=source_row,
        spec=spec,
        try_playwright=try_playwright,
    )
    _merge_plugin_fetch_stats(
        source_row,
        pages_fetched=len(fetched_pages),
        total_reported=0,
        pagination_pages_not_fetched=pagination_pages_not_fetched,
    )
    if not fetched_pages:
        return []
    if _blocked_by_page_gate(
        fetched_pages[0][1], page_url, source_row, company, spec, try_playwright, timeout_s
    ):
        return []
    rows: list[RawJob] = []
    seen_links: set[str] = set()
    for page_url_i, html_i in fetched_pages:
        for row in parse_html(
            SimpleStaticContext(
                page_url_i, html_i, source_row, company, source_id, parse_jobpostings_from_html
            )
        ):
            if not isinstance(row, dict):
                continue
            link = clean_text(row.get("jobLink"))
            if link and link in seen_links:
                continue
            if link:
                seen_links.add(link)
            rows.append(row)
    if rows:
        if spec.parser_stale_hint and spec.empty_detail_fetch_required is not None:
            _meta(
                source_row,
                _heuristics.CLASSIFICATION_OK_WITH_JOBS,
                detail_fetch_required=False,
                detail_traversal_mode=spec.empty_detail_traversal_mode,
            )
        _merge_plugin_fetch_stats(
            source_row,
            pages_fetched=len(fetched_pages),
            total_reported=len(rows),
            pagination_pages_not_fetched=pagination_pages_not_fetched,
        )
        source_name = clean_text(source_row.get("name")) or spec.fallback_source or company
        for row in rows:
            row["adapter"] = "static"
            row["studio"] = company
            row["source"] = source_name
        return rows
    if spec.parser_stale_hint:
        _meta(
            source_row,
            _heuristics.CLASSIFICATION_PARSER_STALE,
            browser_fallback_recommended=False,
            extractor_hint=spec.parser_stale_hint,
            detail_fetch_required=spec.empty_detail_fetch_required,
            detail_traversal_mode=spec.empty_detail_traversal_mode,
        )
    _merge_plugin_fetch_stats(
        source_row,
        pages_fetched=len(fetched_pages),
        total_reported=0,
        pagination_pages_not_fetched=pagination_pages_not_fetched,
    )
    return []


def simple_static_run(
    spec: SimpleStaticPlugin,
    parse_html: Callable[[SimpleStaticContext], list[RawJob]] | None = None,
) -> Callable[..., list[RawJob]]:
    def run(
        *,
        fetch_text: Callable[[str, int], str],
        timeout_s: int,
        retries: int,
        backoff_s: float,
        pages: list[str],
        source_row: dict[str, Any],
        **kwargs: Any,
    ) -> list[RawJob]:
        return run_simple_static_plugin(
            fetch_text=fetch_text,
            timeout_s=timeout_s,
            retries=retries,
            backoff_s=backoff_s,
            pages=pages,
            source_row=source_row,
            spec=spec,
            parse_html=parse_html,
            **kwargs,
        )

    return run


# ``(_SPEC, can_handle, run)`` as a leaf plugin module exposes them.
StaticLeafModuleGlobals = tuple[
    SimpleStaticPlugin,
    Callable[[AdapterPluginContext], bool],
    Callable[..., list[RawJob]],
]


def static_list_only_leaf(
    *,
    source_id: str,
    default_company: str,
    identities: tuple[str, ...],
    block_sep: re.Pattern[str],
    title_re: re.Pattern[str],
    parser_stale_hint: str = "",
    row_filter: Callable[[RawJob], bool] | None = None,
) -> StaticLeafModuleGlobals:
    """Build a list-only leaf plugin's module globals from its one row of data.

    A list-only leaf is exactly "split the page on ``block_sep`` and read each role
    title with ``title_re``", so the modules differ only in that row: the studio
    identity, the claimed hosts, and the two documented regexes. This factory owns the
    repeated spec/handler/run scaffolding so the module keeps the part that is real
    content -- the commented regexes.

    ``row_filter`` is the escape hatch for the pages whose hero heading or speculative
    block reuses the role markup and must be dropped after extraction.
    """
    spec = SimpleStaticPlugin(
        source_id=source_id,
        default_company=default_company,
        parser_stale_hint=parser_stale_hint,
    )

    def _parse_html(ctx: SimpleStaticContext) -> list[RawJob]:
        rows = static_list_only_job_rows(ctx, block_sep=block_sep, title_re=title_re)
        if row_filter is None:
            return rows
        return [row for row in rows if row_filter(row)]

    return spec, static_identity_handler(*identities), simple_static_run(spec, _parse_html)


def static_feed_leaf(
    *,
    source_id: str,
    default_company: str,
    identities: tuple[str, ...],
    feed_url_builder: Callable[[str], str],
    filter_feed_keywords: bool = True,
) -> StaticLeafModuleGlobals:
    """Build a feed-mode leaf plugin's module globals from its one row of data.

    Feed-mode leaves recover rows from a server-rendered RSS/Atom feed instead of
    parsing the page, so they carry no listing regexes: ``feed_url_builder`` resolves
    the feed URL from the page URL, and ``filter_feed_keywords`` enables the
    conservative role-keyword gate for feeds that mix studio news in with postings.
    """
    spec = SimpleStaticPlugin(
        source_id=source_id,
        default_company=default_company,
        feed_url_builder=feed_url_builder,
        filter_feed_keywords=filter_feed_keywords,
    )
    return spec, static_identity_handler(*identities), simple_static_run(spec, None)
