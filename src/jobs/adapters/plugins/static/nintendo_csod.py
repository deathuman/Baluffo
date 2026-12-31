"""Static plugin for Nintendo / CSOD careers pages."""

from __future__ import annotations

import re
from functools import partial

from src.jobs.adapters.html_parsers import html_fragment_lines, strip_html_text
from src.jobs.adapters.plugins.static._runner import (
    run_listing_plugin,
    static_identity_handler,
    static_listing_job_row,
)
from src.jobs.adapters.provider_parsers import normalize_location_details
from src.jobs.adapters.static_runtime_support import safe_page_urljoin
from src.jobs.models import RawJob
from src.jobs.page_gating import looks_like_static_parser_noise_title
from src.jobs.text_utils import clean_text, normalize_url

_EXPECTED_NINTENDO_CSOD_FETCH_EXCEPTIONS = (OSError, RuntimeError, ValueError)

_HOSTS = frozenset({"jobs.nintendo.de", "nintendoeurope.csod.com"})
_ANCHOR_RE = re.compile(
    r"(?is)<a\b(?P<attrs>[^>]*)href\s*=\s*(?P<quote>[\"\'])(?P<href>.*?)(?P=quote)(?P<tail>[^>]*)>(?P<body>.*?)</a>"
)
_LI_RE = re.compile(
    r'(?is)<li\b[^>]*class\s*=\s*(?P<quote>["\'])(?P<class>.*?)(?P=quote)[^>]*>(?P<body>.*?)</li>'
)


can_handle = static_identity_handler(*_HOSTS)


def _window(text: str, start: int, end: int, *, pad: int = 2000) -> str:
    left = max(0, start - pad)
    right = min(len(text), end + pad)
    return text[left:right]


def _pick_title(window_before: str, window: str, anchor_body: str) -> str:
    title = clean_text(strip_html_text(anchor_body))
    if title and not looks_like_static_parser_noise_title(title):
        return title
    headings = list(re.finditer(r"(?is)<h[1-6]\b[^>]*>(.*?)</h[1-6]>", window_before or ""))
    for match in reversed(headings):
        heading = clean_text(strip_html_text(match.group(1) or ""))
        if heading and not looks_like_static_parser_noise_title(heading):
            return heading
    for line in html_fragment_lines(window):
        heading = clean_text(line)
        if not heading or looks_like_static_parser_noise_title(heading):
            continue
        if heading.lower().startswith(("location", "term", "type", "contract")):
            continue
        return heading
    return ""


def _nintendo_detail_href(li_html: str) -> str:
    href_match = re.search(
        r"(?is)<a\b[^>]*href\s*=\s*(?P<quote>[\"\'])(?P<href>.*?)(?P=quote)[^>]*>\s*Details\s*</a>",
        li_html,
    )
    href = clean_text(href_match.group("href")) if href_match else ""
    return href if "target-req" in href.lower() else ""


def _nintendo_title_from_li(li_html: str) -> str:
    title_match = re.search(r"(?is)<h[1-6]\b[^>]*>(.*?)</h[1-6]>", li_html)
    if title_match:
        return clean_text(strip_html_text(title_match.group(1) or ""))
    for line in html_fragment_lines(li_html):
        candidate = clean_text(line)
        if candidate and not looks_like_static_parser_noise_title(candidate):
            return candidate
    return ""


def _nintendo_location_from_li(li_html: str) -> str:
    location_match = re.search(
        r"(?is)<p\b[^>]*class\s*=\s*(?P<quote>[\"\'])SearchResult_job_item__location[^\"\']*(?P=quote)[^>]*>(.*?)</p>",
        li_html,
    )
    if location_match:
        return clean_text(strip_html_text(location_match.group(2) or ""))
    for line in html_fragment_lines(li_html):
        lower = line.lower()
        if " | " in line or "," in line or "germany" in lower or "netherlands" in lower:
            return line
    return ""


def _nintendo_terms_from_sub_items(li_html: str) -> tuple[str, str]:
    sub_match = re.search(
        r"(?is)<ul\b[^>]*class\s*=\s*(?P<quote>[\"\'])SearchResult_job_item__sub[^\"\']*(?P=quote)[^>]*>(.*?)</ul>",
        li_html,
    )
    if not sub_match:
        return "", ""
    work_type = ""
    contract_type = ""
    sub_items = [
        clean_text(strip_html_text(item))
        for item in re.findall(r"(?is)<li\b[^>]*>(.*?)</li>", sub_match.group(2) or "")
    ]
    for item in [item for item in sub_items if item]:
        lower = item.lower()
        if not work_type and any(
            token in lower for token in ("full-time", "part-time", "remote", "hybrid")
        ):
            work_type = item
            continue
        if not contract_type and any(
            token in lower for token in ("temporary", "permanent", "contract", "fixed-term")
        ):
            contract_type = item
    return work_type, contract_type


def _nintendo_job_row(
    *,
    source_id: str,
    link: str,
    title: str,
    company: str,
    location: str,
    work_type: str,
    contract_type: str,
) -> RawJob:
    location_details = normalize_location_details(location)
    return static_listing_job_row(
        source_id=source_id,
        link=link,
        title=title,
        company=company,
        city=clean_text(location_details.get("city")),
        country=clean_text(location_details.get("country")),
        work_type=work_type,
        contract_type=contract_type,
        locations=location_details.get("locations") or [],
        location_summary=clean_text(location_details.get("locationSummary")),
    )


def _extract_from_li_blocks(
    html: str, *, page_url: str, company: str, source_id: str
) -> list[RawJob]:
    jobs: list[RawJob] = []
    seen_links: set[str] = set()
    for li_match in _LI_RE.finditer(html or ""):
        li_class = clean_text(li_match.group("class"))
        li_html = li_match.group("body") or ""
        if "SearchResult_job_item" not in li_class and "target-req" not in li_html:
            continue
        href = _nintendo_detail_href(li_html)
        if not href:
            continue
        link = normalize_url(safe_page_urljoin(page_url, href))
        if not link or link in seen_links:
            continue
        title = _nintendo_title_from_li(li_html)
        if not title:
            continue
        location = _nintendo_location_from_li(li_html)
        work_type, contract_type = _nintendo_terms_from_sub_items(li_html)
        seen_links.add(link)
        jobs.append(
            _nintendo_job_row(
                source_id=source_id,
                link=link,
                title=title,
                company=company,
                location=location,
                work_type=work_type,
                contract_type=contract_type,
            )
        )
    return jobs


def _nintendo_anchor_terms(lines: list[str], title: str) -> tuple[str, str, str]:
    location = ""
    work_type = ""
    contract_type = ""
    for line in lines:
        lower = line.lower()
        if line == title or looks_like_static_parser_noise_title(line):
            continue
        if not location and ("," in line or "germany" in lower or "netherlands" in lower):
            location = line
            continue
        if not work_type and any(
            token in lower for token in ("full time", "part time", "hybrid", "remote")
        ):
            work_type = line
            continue
        if not contract_type and any(
            token in lower for token in ("permanent", "contract", "temporary", "fixed term")
        ):
            contract_type = line
    return location, work_type, contract_type


def _extract_jobs(html: str, *, page_url: str, company: str, source_id: str) -> list[RawJob]:
    jobs = _extract_from_li_blocks(html, page_url=page_url, company=company, source_id=source_id)
    if jobs:
        return jobs
    seen_links: set[str] = set()
    for match in _ANCHOR_RE.finditer(html or ""):
        attrs = clean_text(match.group("attrs"))
        href = clean_text(match.group("href"))
        anchor_body = clean_text(strip_html_text(match.group("body") or ""))
        if not href:
            continue
        if "target-req" not in f"{attrs} {href}".lower():
            continue
        link = normalize_url(safe_page_urljoin(page_url, href))
        if not link or link in seen_links:
            continue
        window = _window(html, match.start(), match.end())
        title = _pick_title(html[: match.start()], window, anchor_body)
        if not title:
            continue
        lines = [clean_text(line) for line in html_fragment_lines(window) if clean_text(line)]
        location, work_type, contract_type = _nintendo_anchor_terms(lines, title)
        seen_links.add(link)
        jobs.append(
            _nintendo_job_row(
                source_id=source_id,
                link=link,
                title=title,
                company=company,
                location=location,
                work_type=work_type,
                contract_type=contract_type,
            )
        )
    return jobs


run = partial(
    run_listing_plugin,
    extract_jobs=_extract_jobs,
    expected_fetch_exceptions=_EXPECTED_NINTENDO_CSOD_FETCH_EXCEPTIONS,
    default_company="Nintendo",
    default_source_id="nintendo_csod",
    parser_stale_hint="nintendo_listing_present_but_empty",
)
