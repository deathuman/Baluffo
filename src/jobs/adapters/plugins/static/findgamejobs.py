"""Static plugin for findgamejobs.com job listings.

The board's ``/hiring-report`` URL is a hiring statistics report whose
``/jobs/<discipline>`` category links lead to server-rendered job cards. Each
card carries the role title, studio, link and a location line. The linked
``/job/<slug>`` detail page publishes the location as schema.org ``JobPosting``
JSON-LD (``jobLocation`` for onsite roles, ``jobLocationType`` plus
``applicantLocationRequirements`` for remote roles). This plugin follows the
category links, keeps the card title/company/link, and fills city, country and
location summary from the detail page. When the detail page exposes no structured
location (or only a country for an onsite role), the card's displayed location
line is parsed into structured entries; unknown or non-geographic labels stay
blank rather than being invented.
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
from src.jobs.adapters.parsers.location import normalize_location_details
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
from src.jobs.page_gating import dead_listing_page_meta, looks_like_static_parser_noise_title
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
_FETCH_WORKERS = 6
_DETAIL_FETCH_WORKERS = 6
_DETAIL_PATH_RE = re.compile(r"/job/[^/?#]+")
_JOB_ROW_BLOCK_RE = re.compile(
    r'(?is)<article\b[^>]*class="[^"]*\bjob-row\b[^"]*"[^>]*>(.*?)</article>'
)
_SPAN_RE = re.compile(r"(?is)<span\b[^>]*>(.*?)</span>")
_TRUNCATE_SPAN_RE = re.compile(r'(?is)<span\b[^>]*class="[^"]*\btruncate\b[^"]*"[^>]*>(.*?)</span>')


def _host_allowed(link: str) -> bool:
    try:
        parsed = urlparse(link)
    except ValueError:
        return False
    host = (parsed.hostname or "").lower()
    return host in {"findgamejobs.com", "www.findgamejobs.com"}


def _is_job_link(link: str) -> bool:
    if not _host_allowed(link):
        return False
    path = (urlparse(link).path or "").rstrip("/")
    return path.startswith("/job/") and len(path) > len("/job/")


def _is_category_link(link: str) -> bool:
    if not _host_allowed(link):
        return False
    parts = [part for part in (urlparse(link).path or "").split("/") if part]
    return len(parts) == 2 and parts[0] == "jobs" and bool(parts[1])


def _listing_row(
    *,
    link: str,
    title: str,
    company: str,
    location_text: str = "",
) -> dict[str, str]:
    return {
        "jobLink": link,
        "title": clean_text(title),
        "company": clean_text(company),
        "locationText": clean_text(location_text),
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


def _category_page_urls(html: str, *, page_url: str) -> list[str]:
    urls: list[str] = []
    seen: set[str] = set()
    for anchor in iter_anchor_fragments(html or ""):
        href = clean_text(anchor.get("href"))
        if not href:
            continue
        absolute = normalize_url(urljoin(page_url, href))
        if not absolute or not _is_category_link(absolute) or absolute in seen:
            continue
        seen.add(absolute)
        urls.append(absolute)
    return urls


def _category_listing_rows(html: str, *, page_url: str) -> list[dict[str, str]]:
    rows: list[dict[str, str]] = []
    seen: set[str] = set()
    for block_match in _JOB_ROW_BLOCK_RE.finditer(html or ""):
        block = block_match.group(1) or ""
        anchor = None
        absolute = ""
        for candidate in iter_anchor_fragments(block):
            href = clean_text(candidate.get("href"))
            if not href:
                continue
            candidate_url = normalize_url(urljoin(page_url, href))
            if candidate_url and _is_job_link(candidate_url):
                anchor = candidate
                absolute = candidate_url
                break
        if anchor is None or absolute in seen:
            continue
        title = clean_text(unescape(anchor.get("text") or ""))
        if not title or looks_like_static_parser_noise_title(title):
            continue
        details_start = block.find("job-row-details")
        prefix = block[:details_start] if details_start >= 0 else block
        company_match = _SPAN_RE.search(prefix)
        company = (
            clean_text(unescape(strip_html_text(company_match.group(1)))) if company_match else ""
        )
        location_text = ""
        if details_start >= 0:
            location_match = _TRUNCATE_SPAN_RE.search(block[details_start:])
            if location_match:
                location_text = clean_text(unescape(strip_html_text(location_match.group(1))))
        seen.add(absolute)
        rows.append(
            _listing_row(
                link=absolute,
                title=title,
                company=company,
                location_text=location_text,
            )
        )
    return rows


def _fetch_category_pages(
    urls: list[str],
    *,
    fetch_text: Any,
    timeout_s: int,
) -> tuple[list[tuple[str, str]], list[str]]:
    if not urls:
        return [], []

    def _fetch(url: str) -> tuple[str, str, str]:
        try:
            html = fetch_text(url, timeout_s) or ""
        except _EXPECTED_FETCH_EXCEPTIONS as exc:
            return url, "", f"{url}: {exc}"
        if not clean_text(html):
            return url, "", f"{url}: empty response"
        return url, html, ""

    workers = max(1, min(_FETCH_WORKERS, len(urls)))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        results = list(pool.map(_fetch, urls))
    pages: list[tuple[str, str]] = []
    failures: list[str] = []
    for url, html, failure in results:
        if failure:
            failures.append(failure)
        else:
            pages.append((url, html))
    return pages, failures


def _collect_category_listings(category_pages: list[tuple[str, str]]) -> list[dict[str, str]]:
    by_link: dict[str, dict[str, str]] = {}
    for category_url, html in category_pages:
        if not clean_text(html):
            continue
        for listing in _category_listing_rows(html, page_url=category_url):
            link = listing["jobLink"]
            existing = by_link.get(link)
            if existing is None:
                by_link[link] = listing
                continue
            for field in ("title", "company", "locationText"):
                if not existing.get(field) and listing.get(field):
                    existing[field] = listing[field]
    return list(by_link.values())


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


def _append_card_location_entry(
    entries: list[dict[str, str]],
    seen: set[tuple[str, str]],
    city: Any,
    country: Any,
) -> None:
    clean_city = clean_text(city)
    clean_country = clean_text(country)
    if not clean_country:
        return
    key = (clean_city.casefold(), clean_country)
    if key in seen:
        return
    seen.add(key)
    entries.append({"city": clean_city, "country": clean_country})


def _collect_card_location_entries(location_text: str) -> list[dict[str, str]]:
    entries: list[dict[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for part in location_text.split(";"):
        fragment = clean_text(part)
        if not fragment:
            continue
        details = normalize_location_details(fragment)
        raw_locations = details.get("locations") or []
        if raw_locations:
            for item in raw_locations:
                _append_card_location_entry(entries, seen, item.get("city"), item.get("country"))
            continue
        _append_card_location_entry(entries, seen, "", details.get("country"))
    return entries


def _card_location_payload(location_text: str) -> dict[str, Any]:
    text = clean_text(location_text)
    if not text:
        return {}
    entries = _collect_card_location_entries(text)
    if not entries:
        return {}
    primary = entries[0]
    summary = " | ".join(
        f"{item['city']}, {item['country']}" if item["city"] else item["country"]
        for item in entries
    )
    return {
        "city": primary["city"],
        "country": primary["country"],
        "locations": entries,
        "locationSummary": summary,
    }


def _detail_location_present(detail: dict[str, Any] | None) -> bool:
    if not detail:
        return False
    return bool(
        clean_text(detail.get("city"))
        or clean_text(detail.get("country"))
        or clean_text(detail.get("locationSummary"))
        or detail.get("locations")
    )


def _merge_listing_and_detail(
    listing: dict[str, str],
    detail: dict[str, Any] | None,
) -> dict[str, Any]:
    link = listing["jobLink"]
    title = listing["title"] or (detail or {}).get("title", "")
    company = listing["company"] or (detail or {}).get("company", "")
    detail_city = clean_text((detail or {}).get("city"))
    detail_country = clean_text((detail or {}).get("country"))
    detail_summary = clean_text((detail or {}).get("locationSummary"))
    detail_locations: list[dict[str, str]] = (detail or {}).get("locations") or []
    detail_work_type = clean_text((detail or {}).get("workType"))
    card_location = _card_location_payload(listing.get("locationText", ""))
    remote_detail = "remote" in detail_work_type.casefold() or detail_summary.casefold().startswith(
        "remote"
    )
    use_card_location = bool(card_location) and (
        not _detail_location_present(detail)
        or (not remote_detail and (not detail_city or not detail_country))
    )
    if use_card_location:
        city = clean_text(card_location.get("city"))
        country = clean_text(card_location.get("country"))
        locations = card_location.get("locations") or []
        location_summary = clean_text(card_location.get("locationSummary"))
    else:
        city = detail_city
        country = detail_country
        locations = detail_locations
        location_summary = detail_summary
    if detail is None:
        return {
            "jobLink": link,
            "title": title,
            "company": company,
            "city": city,
            "country": country,
            "workType": "",
            "contractType": "",
            "locations": locations,
            "locationSummary": location_summary,
            "postedAt": "",
        }
    return {
        "jobLink": link,
        "title": title,
        "company": company,
        "city": city,
        "country": country,
        "workType": detail_work_type,
        "contractType": clean_text(detail.get("contractType")),
        "locations": locations,
        "locationSummary": location_summary,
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


def _record_empty_listing(source_row: dict[str, Any]) -> None:
    _meta(
        source_row,
        _heuristics.CLASSIFICATION_PARSER_STALE,
        browser_fallback_recommended=True,
        extractor_hint=_SPEC.parser_stale_hint,
        detail_fetch_required=False,
        detail_traversal_mode="listing_only",
    )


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
    category_urls: list[str] = []
    if not listings:
        category_urls = _category_page_urls(listing_html, page_url=page_url)
        if category_urls:
            category_pages, category_failures = _fetch_category_pages(
                category_urls,
                fetch_text=fetch_text,
                timeout_s=timeout_s,
            )
            if category_failures:
                _meta(
                    source_row,
                    _heuristics.CLASSIFICATION_PARSER_STALE,
                    browser_fallback_recommended=False,
                    extractor_hint="category_fetch_failed",
                    error=f"findgamejobs category fetch failed: {category_failures[0]}",
                    detail_fetch_required=False,
                    detail_traversal_mode="listing_only",
                )
                return []
            listings = _collect_category_listings(category_pages)
    if not listings:
        if not category_urls:
            source_row["_staticPluginMeta"] = dead_listing_page_meta(
                page_url=page_url,
                company=company,
            )
            return []
        _record_empty_listing(source_row)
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
