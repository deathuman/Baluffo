"""Static plugin for findgamejobs.com listings.

The listing page can carry job cards as anchors or as job objects in its
Next.js payload.  Those objects do not carry a location, while each job's
detail page publishes the location as schema.org ``JobPosting`` JSON-LD
(``jobLocation`` for onsite roles, ``jobLocationType`` plus
``applicantLocationRequirements`` for remote roles).  This plugin keeps the
listing title/link and fills the location from the detail page, leaving it
blank when the detail page gives none.
"""

from __future__ import annotations

import hashlib
import re
from concurrent.futures import ThreadPoolExecutor
from html import unescape
from typing import Any
from urllib.parse import urljoin, urlparse

from src.jobs.adapters.html_parsers import (
    extract_first_tag_text,
    iter_anchor_fragments,
    parse_jobpostings_from_html,
    strip_html_text,
)
from src.jobs.adapters.plugins.static import _heuristics
from src.jobs.adapters.plugins.static._runner import (
    SimpleStaticContext,
    SimpleStaticPlugin,
    _meta,
    static_identity_handler,
    static_job_row,
    static_plugin_context_values,
)
from src.jobs.adapters.plugins.static.embedded_json import extract_embedded_json_rows
from src.jobs.models import RawJob
from src.jobs.page_gating import looks_like_static_parser_noise_title
from src.jobs.text_utils import clean_text, normalize_url

_SPEC = SimpleStaticPlugin(
    source_id="findgamejobs",
    default_company="FindGameJobs",
    fallback_source="FindGameJobs",
    parser_stale_hint="findgamejobs_listing_present_but_plugin_empty",
    empty_detail_fetch_required=True,
    empty_detail_traversal_mode="detail_pages",
)
can_handle = static_identity_handler("findgamejobs.com", "www.findgamejobs.com")
_EXPECTED_FETCH_EXCEPTIONS = (OSError, RuntimeError, ValueError)
_DETAIL_FETCH_WORKERS = 6
_DETAIL_PATH_RE = re.compile(r"/job/[^/?#]+")


def _is_job_link(link: str) -> bool:
    try:
        parsed = urlparse(link)
    except ValueError:
        return False
    host = (parsed.hostname or "").lower()
    if host not in {"findgamejobs.com", "www.findgamejobs.com"}:
        return False
    path = (parsed.path or "").rstrip("/")
    return path.startswith("/job/") and len(path) > len("/job/")


def _listing_row(
    *,
    link: str,
    title: str,
    company: str,
) -> dict[str, str]:
    return {
        "jobLink": link,
        "title": clean_text(title),
        "company": clean_text(company),
    }


def _listing_rows(
    html: str,
    *,
    page_url: str,
    company: str,
) -> list[dict[str, str]]:
    rows: list[dict[str, str]] = []
    seen: set[str] = set()

    def _add(link: str, title: str) -> None:
        absolute = normalize_url(urljoin(page_url, clean_text(link)))
        if not absolute or not _is_job_link(absolute) or absolute in seen:
            return
        normalized_title = clean_text(unescape(title))
        if not normalized_title or looks_like_static_parser_noise_title(normalized_title):
            return
        seen.add(absolute)
        rows.append(_listing_row(link=absolute, title=normalized_title, company=company))

    for embedded in extract_embedded_json_rows(html, board_url=page_url, fallback_company=company):
        _add(str(embedded.get("jobLink") or ""), str(embedded.get("title") or ""))

    for anchor in iter_anchor_fragments(html or ""):
        href = clean_text(anchor.get("href"))
        if not href or not _DETAIL_PATH_RE.search(href):
            continue
        body = anchor.get("body") or ""
        title = extract_first_tag_text(body, ["h1", "h2", "h3", "h4"])
        if not title:
            title = unescape(strip_html_text(body))
        _add(href, title)
    return rows


def _detail_location_row(
    detail_url: str,
    *,
    fetch_text: Any,
    timeout_s: int,
    listing: dict[str, str],
) -> dict[str, str] | None:
    try:
        detail_html = fetch_text(detail_url, timeout_s)
    except _EXPECTED_FETCH_EXCEPTIONS:
        return None
    if not clean_text(detail_html):
        return None
    parsed = parse_jobpostings_from_html(
        detail_html,
        base_url=detail_url,
        fallback_company=listing.get("company") or "",
    )
    if not parsed:
        return None
    return dict(parsed[0])


def _merge_listing_and_detail(
    listing: dict[str, str],
    detail: dict[str, str] | None,
) -> dict[str, Any]:
    link = listing["jobLink"]
    title = listing["title"] or (detail or {}).get("title", "")
    company = listing["company"] or (detail or {}).get("company", "")
    if detail is None:
        return {
            "jobLink": link,
            "title": title,
            "company": company,
            "city": "",
            "country": "",
            "workType": "",
            "contractType": "",
            "locations": [],
            "locationSummary": "",
            "postedAt": "",
        }
    return {
        "jobLink": link,
        "title": title,
        "company": company,
        "city": clean_text(detail.get("city")),
        "country": clean_text(detail.get("country")),
        "workType": clean_text(detail.get("workType")),
        "contractType": clean_text(detail.get("contractType")),
        "locations": detail.get("locations") or [],
        "locationSummary": clean_text(detail.get("locationSummary")),
        "postedAt": clean_text(detail.get("postedAt")),
    }


def _row_from_payload(
    payload: dict[str, Any],
    *,
    ctx: SimpleStaticContext,
) -> RawJob:
    link = clean_text(payload.get("jobLink"))
    row = static_job_row(
        ctx,
        link=link,
        title=clean_text(payload.get("title")),
        company=clean_text(payload.get("company")) or ctx.company,
        city=clean_text(payload.get("city")),
        country=clean_text(payload.get("country")),
        work_type=clean_text(payload.get("workType")),
        contract_type=clean_text(payload.get("contractType")),
        locations=payload.get("locations") or [],
        locationSummary=clean_text(payload.get("locationSummary")),
        postedAt=clean_text(payload.get("postedAt")),
        sourceJobId=f"static:{ctx.source_id}:{hashlib.sha1(link.encode('utf-8')).hexdigest()[:10]}",
    )
    return row


def run(
    *,
    fetch_text: Any,
    timeout_s: int,
    retries: int,
    backoff_s: float,
    pages: list[str],
    source_row: dict[str, Any],
    **kwargs: Any,
) -> list[RawJob]:
    _ = (retries, backoff_s, kwargs)
    source_row = source_row if isinstance(source_row, dict) else {}
    page_url = clean_text(pages[0]) if pages else ""
    if not page_url:
        return []
    company, source_id, source_name = static_plugin_context_values(
        source_row=source_row,
        default_company=_SPEC.default_company,
        default_source_id=_SPEC.source_id,
        default_source_name=_SPEC.fallback_source,
    )
    try:
        listing_html = fetch_text(page_url, timeout_s)
    except _EXPECTED_FETCH_EXCEPTIONS as exc:
        classification, recommend = _heuristics.classify_fetch_exception(exc)
        _meta(
            source_row,
            classification,
            browser_fallback_recommended=bool(recommend),
            extractor_hint="fetch_failed",
            error=str(exc),
        )
        return []
    listings = _listing_rows(listing_html, page_url=page_url, company=company)
    if not listings:
        _meta(
            source_row,
            _heuristics.CLASSIFICATION_PARSER_STALE,
            browser_fallback_recommended=True,
            extractor_hint=_SPEC.parser_stale_hint,
            detail_fetch_required=False,
            detail_traversal_mode="listing_only",
        )
        return []
    workers = max(1, min(_DETAIL_FETCH_WORKERS, len(listings)))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        details = list(
            pool.map(
                lambda listing: _detail_location_row(
                    listing["jobLink"],
                    fetch_text=fetch_text,
                    timeout_s=timeout_s,
                    listing=listing,
                ),
                listings,
            )
        )
    ctx = SimpleStaticContext(page_url, listing_html, source_row, company, source_id, None)
    rows = [
        _row_from_payload(_merge_listing_and_detail(listing, detail), ctx=ctx)
        for listing, detail in zip(listings, details, strict=False)
    ]
    for row in rows:
        row["adapter"] = "static"
        row["studio"] = company
        row["source"] = source_name
    _meta(
        source_row,
        _heuristics.CLASSIFICATION_OK_WITH_JOBS,
        detail_fetch_required=True,
        detail_traversal_mode="detail_pages",
    )
    return rows
