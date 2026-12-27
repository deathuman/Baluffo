"""Static plugin for giantsquidstudios.com's Cargo job board.

The Cargo bootstrap JSON on ``/jobs`` carries every site page, not only the job
entries.  Job entries are the pages in the Jobs-Entries Cargo set
(``set_id`` 8130367); only pages without a set id fall back to role-title
matching.  Each job detail page is read for its work arrangement.  The detail
pages state "remote position" / "fully remote" when remote; they carry no city
or country, so those fields stay blank.
"""

from __future__ import annotations

import json
import re
from concurrent.futures import ThreadPoolExecutor
from html import unescape
from typing import Any
from urllib.parse import urlparse

from src.jobs.adapters.html_parsers import strip_html_text
from src.jobs.adapters.plugins.static import _heuristics
from src.jobs.adapters.plugins.static._runner import (
    SimpleStaticContext,
    SimpleStaticPlugin,
    _meta,
    static_identity_handler,
    static_job_row,
    static_plugin_context_values,
)
from src.jobs.models import RawJob
from src.jobs.page_gating import looks_like_static_parser_noise_title
from src.jobs.text_utils import clean_text, normalize_url

_SPEC = SimpleStaticPlugin(
    source_id="giantsquid",
    default_company="Giant Squid",
    fallback_source="Giant Squid",
    parser_stale_hint="giantsquid_listing_present_but_plugin_empty",
    empty_detail_fetch_required=True,
    empty_detail_traversal_mode="detail_pages",
)
can_handle = static_identity_handler("giantsquidstudios.com", "www.giantsquidstudios.com")
_EXPECTED_FETCH_EXCEPTIONS = (OSError, RuntimeError, ValueError)
_DETAIL_FETCH_WORKERS = 4
_SCRIPT_RE = re.compile(r'(?is)<script[^>]*type=["\']text/json["\'][^>]*>(.*?)</script>')
_SCRIPT_STYLE_RE = re.compile(r"(?is)<(script|style)\b[^>]*>.*?</\1\s*>")
_ROLE_TITLE_RE = re.compile(
    r"(?i)\b(?:engineer|programmer|developer|artist|designer|tester|animator|"
    r"producer|manager|director|writer|specialist|technician|architect|lead)\b"
)
_JOB_SET_ID = 8130367
_NON_JOB_TITLE_RE = re.compile(
    r"(?i)\b(?:interview|blog|news|notice|warning|index|description|legal|"
    r"contact|trailer|about|guidelines)\b"
)
_REMOTE_RE = re.compile(
    r"(?i)\b(?:fully\s+remote|remote\s+(?:position|role|team|work|first)|remotely)\b"
)


def _iter_page_objects(value: Any, found: list[dict[str, Any]]) -> None:
    if isinstance(value, dict):
        if isinstance(value.get("url"), str) and isinstance(value.get("title"), str):
            found.append(value)
        for child in value.values():
            _iter_page_objects(child, found)
    elif isinstance(value, list):
        for child in value:
            _iter_page_objects(child, found)


def _cargo_pages(html: str) -> list[dict[str, Any]]:
    found: list[dict[str, Any]] = []
    for match in _SCRIPT_RE.finditer(html or ""):
        body = (match.group(1) or "").strip()
        if len(body) < 20:
            continue
        try:
            payload = json.loads(body)
        except (json.JSONDecodeError, ValueError):
            continue
        _iter_page_objects(payload, found)
    return found


def _job_entries(html: str, page_url: str, company: str) -> list[dict[str, str]]:
    entries: list[dict[str, str]] = []
    seen: set[str] = set()
    parsed_page = urlparse(page_url)
    origin = f"{parsed_page.scheme or 'https'}://{parsed_page.netloc}"
    for page in _cargo_pages(html):
        project_url = clean_text(page.get("url") or page.get("project_url"))
        title = clean_text(page.get("title"))
        if not project_url or not title or looks_like_static_parser_noise_title(title):
            continue
        set_id = page.get("set_id")
        if set_id is not None and str(set_id) != str(_JOB_SET_ID):
            continue
        if set_id is None and (not _ROLE_TITLE_RE.search(title) or _NON_JOB_TITLE_RE.search(title)):
            continue
        link = normalize_url(f"{origin}/{project_url.lstrip('/')}")
        if not link or link in seen:
            continue
        seen.add(link)
        entries.append({"jobLink": link, "title": title, "company": company})
    return entries


def _detail_remote(detail_html: str) -> bool:
    without_code = _SCRIPT_STYLE_RE.sub(" ", detail_html or "")
    text = unescape(strip_html_text(without_code))
    return bool(_REMOTE_RE.search(text))


def _fetch_detail(
    fetch_text: Any,
    link: str,
    timeout_s: int,
) -> bool:
    try:
        html = fetch_text(link, timeout_s)
    except _EXPECTED_FETCH_EXCEPTIONS:
        return False
    if not clean_text(html):
        return False
    return _detail_remote(html)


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
    entries = _job_entries(listing_html, page_url, company)
    if not entries:
        _meta(
            source_row,
            _heuristics.CLASSIFICATION_PARSER_STALE,
            browser_fallback_recommended=True,
            extractor_hint=_SPEC.parser_stale_hint,
            detail_fetch_required=False,
            detail_traversal_mode="listing_only",
        )
        return []
    workers = max(1, min(_DETAIL_FETCH_WORKERS, len(entries)))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        remote_flags = list(
            pool.map(
                lambda entry: _fetch_detail(fetch_text, entry["jobLink"], timeout_s),
                entries,
            )
        )
    ctx = SimpleStaticContext(page_url, listing_html, source_row, company, source_id, None)
    rows: list[RawJob] = []
    for entry, remote in zip(entries, remote_flags, strict=False):
        rows.append(
            static_job_row(
                ctx,
                link=entry["jobLink"],
                title=entry["title"],
                company=company,
                work_type="Remote" if remote else "",
                locations=[],
                locationSummary="Remote" if remote else "",
            )
        )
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
