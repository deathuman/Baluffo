"""Community and special-case adapters extracted from the legacy fetcher.

AI boundary owns: community adapter compatibility exports and legacy special-case source loaders.
AI boundary implement in: this file for community adapter surface changes; parser details stay in community leaf modules.
AI boundary search before contracts: Google Sheets adapter leaves, community parser tests, and jobs fetcher compatibility tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused community adapter tests.
"""

from __future__ import annotations

import json
import re
import time
from collections.abc import Callable, Sequence
from datetime import datetime
from typing import Any, Dict, List, Protocol
from urllib.parse import urljoin

from src.exceptions import AdapterValidationError
from src.jobs.adapters.community import djinni as _djinni
from src.jobs.adapters.community import google_sheets as _google_sheets
from src.jobs.adapters.html_parsers import parse_gamesindustry_html, parse_wellfound_html
from src.jobs.adapters.provider_parsers import (
    parse_epic_games_jobs_payload,
    parse_generic_location_fields,
)
from src.jobs.adapters.recovery import run_recoverable_adapter_attempt
from src.jobs.common.config import (
    EPIC_CAREERS_API_URL,
    GAMES_INDUSTRY_URLS,
    REMOTE_OK_URLS,
    REMOTIVE_API_URLS,
    WELLFOUND_URLS,
)
from src.jobs.common.datetime_utils import to_iso
from src.jobs.common.diagnostics import set_source_diagnostics
from src.jobs.common.fetch import fetch_with_retries
from src.jobs.common.parsing import (
    parse_remote_ok_payload as _parse_remote_ok_payload,
)
from src.jobs.common.parsing import (
    parse_remotive_payload as _parse_remotive_payload,
)
from src.jobs.game_detection import looks_like_game_job
from src.jobs.models import RawJob
from src.jobs.text_utils import clean_text

DJINNI_LISTING_URL = _djinni.DJINNI_LISTING_URL
parse_djinni_jsonld = _djinni.parse_djinni_jsonld
run_djinni_source = _djinni.run_djinni_source
google_sheet_candidate_urls = _google_sheets.google_sheet_candidate_urls
direct_sheet_endpoints_exhausted = _google_sheets.direct_sheet_endpoints_exhausted
is_unauthorized_sheet_error = _google_sheets.is_unauthorized_sheet_error
GOOGLE_SHEETS_SOURCES = _google_sheets.GOOGLE_SHEETS_SOURCES
DEFAULT_GOOGLE_SHEET_ID = _google_sheets.DEFAULT_GOOGLE_SHEET_ID
DEFAULT_GOOGLE_SHEET_GID = _google_sheets.DEFAULT_GOOGLE_SHEET_GID
DEFAULT_GOOGLE_SHEETS_REDIRECT_CONCURRENCY = (
    _google_sheets.DEFAULT_GOOGLE_SHEETS_REDIRECT_CONCURRENCY
)
parse_google_sheets_csv = _google_sheets.parse_google_sheets_csv

GAMEJOBS_URLS = ["https://gamejobs.co/"]
GAMEJOBS_SEARCH_URL = "https://gamejobs.co/search"
WORKWITHINDIES_URLS = ["https://www.workwithindies.com/"]
EIGHTBITPLAY_URLS = ["https://8bitplay.com/jobs/"]
GRACKLEHQ_URLS = ["https://gracklehq.com/jobs"]
# Measured 2026-12-25: full 40-page run 59.57s / 524 jobs, slowest page 2.48s,
# first page 1.11s. Live 0.3.112 lost page 1 at the shared 15s request deadline.
# 30s keeps 2x the measured slowest page; a measured 60s run leaves ~840s of
# the 900s per-source ceiling for retries and remaining pages.
GRACKLEHQ_REQUEST_TIMEOUT_S = 30


def _run_google_sheets_candidate_url(
    *,
    url: str,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
    diagnostics_name: str,
    details: list[dict[str, Any]],
    errors: list[str],
    heartbeat_callback: Callable[[], None] | None,
) -> list[RawJob]:
    if heartbeat_callback:
        heartbeat_callback()
    text = fetch_with_retries(
        url,
        fetch_text,
        timeout_s,
        retries,
        backoff_s,
        non_retriable=is_unauthorized_sheet_error,
    )
    parse_started = time.perf_counter()
    jobs = parse_google_sheets_csv(
        text,
        heartbeat_callback=heartbeat_callback,
        source_name=diagnostics_name or "google_sheets",
    )
    parse_csv_ms = int((time.perf_counter() - parse_started) * 1000)
    details.append(
        {
            "adapter": "csv",
            "studio": "community_sheet",
            "name": diagnostics_name or "google_sheets",
            "status": "ok" if jobs else "error",
            "fetchedCount": len(jobs),
            "keptCount": len(jobs),
            "error": "" if jobs else "empty/invalid CSV",
            "stats": {"parse_csv_ms": parse_csv_ms},
        }
    )
    if not jobs:
        errors.append(f"{url}: empty/invalid CSV")
    return jobs


def _try_google_sheet_url(
    url: str,
    *,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
    source_name: str,
    details: list[dict[str, Any]],
    errors: list[str],
    heartbeat_callback: Callable[[], None] | None,
) -> tuple[list[RawJob], bool]:
    """Try one candidate URL; return its rows and whether this URL refused access (401/403)."""
    access_denied = False

    def _attempt() -> list[RawJob]:
        jobs = _run_google_sheets_candidate_url(
            url=url,
            fetch_text=fetch_text,
            timeout_s=timeout_s,
            retries=retries,
            backoff_s=backoff_s,
            diagnostics_name=source_name,
            details=details,
            errors=errors,
            heartbeat_callback=heartbeat_callback,
        )
        if jobs:
            if heartbeat_callback:
                heartbeat_callback()
            if source_name:
                set_source_diagnostics(
                    source_name,
                    adapter="csv",
                    studio="community_sheet",
                    details=details,
                    partial_errors=[],
                )
            return jobs
        return []

    def _record_error(exc: Exception) -> None:
        nonlocal access_denied
        errors.append(f"{url}: {exc}")
        if is_unauthorized_sheet_error(exc):
            access_denied = True

    jobs = run_recoverable_adapter_attempt(_attempt, _record_error)
    return jobs or [], access_denied


def run_google_sheets_source(
    *,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
    sheet_id: str = DEFAULT_GOOGLE_SHEET_ID,
    gid: str = DEFAULT_GOOGLE_SHEET_GID,
    diagnostics_name: str = "",
    heartbeat_callback: Callable[[], None] | None = None,
) -> list[RawJob]:
    errors: list[str] = []
    details: list[dict[str, Any]] = []
    source_name = diagnostics_name or f"google_sheets:{sheet_id}:{gid}"
    denied_direct_kinds: set[str] = set()
    for url in google_sheet_candidate_urls(sheet_id, gid):
        jobs, access_denied = _try_google_sheet_url(
            url,
            fetch_text=fetch_text,
            timeout_s=timeout_s,
            retries=retries,
            backoff_s=backoff_s,
            source_name=source_name,
            details=details,
            errors=errors,
            heartbeat_callback=heartbeat_callback,
        )
        if jobs:
            return jobs
        if direct_sheet_endpoints_exhausted(url, access_denied, denied_direct_kinds):
            # Each direct Google endpoint refused access; no mirror can add credentials.
            break
        if heartbeat_callback:
            heartbeat_callback()
    if diagnostics_name:
        set_source_diagnostics(
            diagnostics_name,
            adapter="csv",
            studio="community_sheet",
            details=details,
            partial_errors=errors,
        )
    raise (
        AdapterValidationError.from_errors(errors)
        if errors
        else AdapterValidationError("Google Sheets source failed")
    )


def run_remote_ok_source(
    *, fetch_text: Callable[[str, int], str], timeout_s: int, retries: int, backoff_s: float
) -> list[RawJob]:
    def _valid_remote_ok_payload(payload: Any) -> bool:
        return isinstance(payload, list) or (
            isinstance(payload, dict) and isinstance(payload.get("jobs"), list)
        )

    errors: list[str] = []
    for url in REMOTE_OK_URLS:
        valid_empty = False

        def _attempt(url: str = url) -> list[RawJob]:
            nonlocal valid_empty
            text = fetch_with_retries(url, fetch_text, timeout_s, retries, backoff_s)
            payload = json.loads(text)
            parsed = _parse_remote_ok_payload(payload, looks_like_game_job=looks_like_game_job)
            if parsed:
                return parsed
            if _valid_remote_ok_payload(payload):
                valid_empty = True
                return []
            errors.append(f"{url}: empty/invalid payload")
            return []

        def _record_error(exc: Exception, url: str = url) -> None:
            errors.append(f"{url}: {exc}")

        parsed = run_recoverable_adapter_attempt(_attempt, _record_error)
        if parsed:
            return parsed
        if valid_empty:
            return []
    raise (
        AdapterValidationError.from_errors(errors)
        if errors
        else AdapterValidationError("Remote OK source failed")
    )


def run_remotive_source(
    *, fetch_text: Callable[[str, int], str], timeout_s: int, retries: int, backoff_s: float
) -> list[RawJob]:
    errors: list[str] = []
    for url in REMOTIVE_API_URLS:
        valid_empty = False

        def _attempt(url: str = url) -> list[RawJob]:
            nonlocal valid_empty
            text = fetch_with_retries(url, fetch_text, timeout_s, retries, backoff_s)
            payload = json.loads(text)
            parsed = _parse_remotive_payload(payload, looks_like_game_job=looks_like_game_job)
            if parsed:
                return parsed
            if isinstance(payload, dict) and isinstance(payload.get("jobs"), list):
                valid_empty = True
                return []
            errors.append(f"{url}: empty/invalid payload")
            return []

        def _record_error(exc: Exception, url: str = url) -> None:
            errors.append(f"{url}: {exc}")

        parsed = run_recoverable_adapter_attempt(_attempt, _record_error)
        if parsed:
            return parsed
        if valid_empty:
            return []
    raise (
        AdapterValidationError.from_errors(errors)
        if errors
        else AdapterValidationError("Remotive source failed")
    )


class _HtmlParser(Protocol):
    """HTML parser accepted by ``_run_multi_url_source``.

    The keyword-only ``base_url`` matches the call the shared body makes and is
    satisfied by both parser shapes in this package: keyword-only parsers and
    parsers whose ``base_url`` is positional-or-keyword with a default.
    """

    def __call__(self, html_text: str, *, base_url: str) -> list[RawJob]: ...


def _run_multi_url_source(
    urls: Sequence[str],
    parse_html: _HtmlParser,
    *,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
) -> list[RawJob]:
    """Try every URL in ``urls``, keeping parsed rows and per-URL errors.

    Shared body for the multi-URL community adapters: each URL is attempted
    through ``run_recoverable_adapter_attempt``, parsed rows accumulate, and
    the accumulated errors are raised only when nothing parsed.
    """
    jobs: list[RawJob] = []
    errors: list[str] = []
    for url in urls:

        def _attempt(url: str = url) -> list[RawJob]:
            text = fetch_with_retries(url, fetch_text, timeout_s, retries, backoff_s)
            return parse_html(text, base_url=url)

        def _record_error(exc: Exception, url: str = url) -> None:
            errors.append(f"{url}: {exc}")

        parsed = run_recoverable_adapter_attempt(_attempt, _record_error)
        if parsed:
            jobs.extend(parsed)
    if jobs:
        return jobs
    if errors:
        raise AdapterValidationError.from_errors(errors)
    return []


def run_gamesindustry_source(
    *,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
) -> list[RawJob]:
    return _run_multi_url_source(
        GAMES_INDUSTRY_URLS,
        parse_gamesindustry_html,
        fetch_text=fetch_text,
        timeout_s=timeout_s,
        retries=retries,
        backoff_s=backoff_s,
    )


_GAMEJOBS_CARD_PATTERN = re.compile(
    r'(?is)<div[^>]+class=["\']job["\'][^>]*>\s*'
    r'<a[^>]+class=["\']title["\'][^>]+href=["\'](?P<href>[^"\']+)["\'][^>]*>(?P<title>.*?)</a>(?P<rest>.*?)</div>'
)
_GAMEJOBS_COMPANY_PATTERN = re.compile(r'(?is)<a[^>]+class=["\']c["\'][^>]*>(?P<company>.*?)</a>')
_GAMEJOBS_LOCATION_PATTERN = re.compile(r'(?is)<a[^>]+class=["\']w["\'][^>]*>(?P<location>.*?)</a>')
_GAMEJOBS_SKIPPED_TITLE_TOKENS = {"gamejobs.co", "hire", "alerts", "track", "profile", "next"}
_GAMEJOBS_RELATIVE_TIME_PATTERN = re.compile(
    r"(?i)\b(?:just\s+now|today|yesterday|"
    r"(?:\d+|an?)\+?\s*(?:second|minute|hour|day|week|month|year)s?\s+ago)\b"
)


def parse_gamejobs_html(
    html_text: str,
    *,
    base_url: str,
    now: datetime | None = None,
) -> list[RawJob]:
    """Parse real gamejobs.co job cards.

    Only ``<div class="job">`` cards with a class-``title`` anchor count as
    postings; the directory/facet ``/search?c=`` links and nav text that the
    previous whole-page anchor-chain regex swept into rows (``Apple 50`` /
    ``Wargaming 51``-class pagination artifacts) never match. Cards without a
    company anchor are skipped defensively: every observed listing page
    (homepage and ``/search?page=N``) carries company anchors, so a card
    missing one is a page-shape change, not a posting.
    """
    jobs: list[RawJob] = []
    seen_links = set()
    for match in _GAMEJOBS_CARD_PATTERN.finditer(html_text):
        href = clean_text(match.group("href"))
        title = clean_text(re.sub(r"\s+", " ", match.group("title")))
        if not title or not href:
            continue
        link = urljoin(base_url, href)
        if link in seen_links:
            continue
        if title.lower() in _GAMEJOBS_SKIPPED_TITLE_TOKENS:
            continue
        company_match = _GAMEJOBS_COMPANY_PATTERN.search(match.group("rest"))
        if not company_match:
            continue
        company = clean_text(company_match.group("company"))
        if not company:
            continue
        if not looks_like_game_job(title, company, url=link, source="gamejobs"):
            continue
        location_match = _GAMEJOBS_LOCATION_PATTERN.search(match.group("rest"))
        location = clean_text(location_match.group("location")) if location_match else ""
        seen_links.add(link)
        city, country, work_type = _location_fields(location)
        posted_match = _GAMEJOBS_RELATIVE_TIME_PATTERN.search(match.group("rest"))
        posted_at = to_iso(clean_text(posted_match.group(0)), now=now) if posted_match else ""
        jobs.append(
            {
                "sourceJobId": f"gamejobs:{link}",
                "title": title,
                "company": company,
                "city": city,
                "country": country,
                "workType": work_type,
                "contractType": "",
                "jobLink": link,
                "sector": "Game",
                "postedAt": posted_at,
            }
        )
    return jobs


def parse_workwithindies_html(
    html_text: str,
    *,
    base_url: str,
) -> list[RawJob]:
    jobs: list[RawJob] = []
    seen_links = set()
    pattern = re.compile(
        r'(?is)<a[^>]+href=["\'](?P<href>[^"\']*/careers/[^"\']+)["\'][^>]*class=["\'][^"\']*job-card[^"\']*["\'][^>]*>(?P<body>.*?)</a>'
    )
    for match in pattern.finditer(html_text):
        link = urljoin(base_url, clean_text(match.group("href")))
        if not link or link in seen_links:
            continue
        body = match.group("body")
        bold_fields = re.findall(
            r'(?is)<div[^>]*class=["\'][^"\']*job-card-text bold[^"\']*["\'][^>]*>(.*?)</div>', body
        )
        company = _strip_html(bold_fields[0]) if bold_fields else ""
        location = _strip_html(bold_fields[-1]) if len(bold_fields) > 1 else ""
        title_match = re.search(
            r'(?is)<div[^>]*class=["\'][^"\']*(?:text-block-28|text-block-14)[^"\']*["\'][^>]*>(.*?)</div>',
            body,
        )
        title = _strip_html(title_match.group(1)) if title_match else ""
        if not company or not title:
            continue
        if not looks_like_game_job(title, company, url=link, source="workwithindies"):
            continue
        seen_links.add(link)
        city, country, work_type = _location_fields(location)
        jobs.append(
            {
                "sourceJobId": f"workwithindies:{link}",
                "title": title,
                "company": company,
                "city": city,
                "country": country,
                "workType": work_type,
                "contractType": "",
                "jobLink": link,
                "sector": "Game",
                "postedAt": "",
            }
        )
    return jobs


def parse_8bitplay_html(
    html_text: str,
    *,
    base_url: str,
) -> list[RawJob]:
    jobs: list[RawJob] = []
    seen_links = set()
    pattern = re.compile(
        r'(?is)<a[^>]+href=["\'](?P<href>[^"\']*/job/[^"\']+)["\'][^>]*class=["\'][^"\']*post__similar-job[^"\']*["\'][^>]*>(?P<body>.*?)</a>'
    )
    for match in pattern.finditer(html_text):
        link = urljoin(base_url, clean_text(match.group("href")))
        body = match.group("body")
        title_match = re.search(
            r'(?is)<h3[^>]*class=["\'][^"\']*acf-jtw__title[^"\']*["\'][^>]*>(.*?)</h3>', body
        )
        company_match = re.search(
            r'(?is)<p[^>]*class=["\'][^"\']*acf-job-board__img-text[^"\']*["\'][^>]*>(.*?)</p>',
            body,
        )
        props_match = re.search(
            r'(?is)<h2[^>]*class=["\'][^"\']*acf-job-board__props[^"\']*["\'][^>]*>(.*?)</h2>', body
        )
        title = _strip_html(title_match.group(1)) if title_match else ""
        company = _strip_html(company_match.group(1)) if company_match else ""
        location = _props_to_location(props_match.group(1) if props_match else "")
        if not link or link in seen_links or not title or not company:
            continue
        if not looks_like_game_job(title, company, url=link, source="8bitplay"):
            continue
        seen_links.add(link)
        city, country, work_type = _location_fields(location)
        jobs.append(
            {
                "sourceJobId": f"8bitplay:{link}",
                "title": title,
                "company": company,
                "city": city,
                "country": country,
                "workType": work_type,
                "contractType": "",
                "jobLink": link,
                "sector": "Game",
                "postedAt": "",
            }
        )
    return jobs


def parse_gracklehq_html(
    html_text: str,
    *,
    base_url: str,
) -> list[RawJob]:
    jobs: list[RawJob] = []
    seen_links = set()
    pattern = re.compile(
        r'(?is)<div[^>]*class=["\'][^"\']*joblisting[^"\']*["\'][^>]*>.*?<a[^>]+href=["\'](?P<href>/rd/[^"\']+)["\'][^>]*>(?P<title>.*?)</a>\s*<div>(?P<company_location>.*?)</div>'
    )
    for match in pattern.finditer(html_text):
        link = urljoin(base_url, clean_text(match.group("href")))
        title = _strip_html(match.group("title"))
        company_location = _strip_html(match.group("company_location"))
        if not link or link in seen_links or not title or not company_location:
            continue
        company, _, location = company_location.partition(" - ")
        company = clean_text(company)
        location = clean_text(location)
        if not company:
            continue
        if not looks_like_game_job(title, company, url=link, source="gracklehq"):
            continue
        seen_links.add(link)
        city, country, work_type = _location_fields(location)
        jobs.append(
            {
                "sourceJobId": f"gracklehq:{link}",
                "title": title,
                "company": company,
                "city": city,
                "country": country,
                "workType": work_type,
                "contractType": "",
                "jobLink": link,
                "sector": "Game",
                "postedAt": "",
            }
        )
    return jobs


def _location_fields(location_text: str) -> tuple[str, str, str]:
    text = clean_text(location_text)
    if not text:
        return "", "", ""
    return parse_generic_location_fields(text)


def _strip_html(value: str) -> str:
    return clean_text(re.sub(r"\s+", " ", re.sub(r"(?is)<[^>]+>", " ", value)))


def _props_to_location(props_html: str) -> str:
    props = [
        _strip_html(item)
        for item in re.findall(r"(?is)<span[^>]*>(.*?)</span>", props_html)
        if _strip_html(item)
    ]
    for value in reversed(props):
        lowered = value.lower()
        if lowered in {
            "pc/console",
            "mobile",
            "cloud",
            "other",
            "player support",
            "vr/ar/xr",
            "metaverse",
        }:
            continue
        return value
    return ""


def _emit_community_pagination(
    name: str,
    *,
    adapter: str,
    studio: str,
    pages_fetched: int,
    collected: int,
    truncated: bool = False,
    pages_not_fetched: int = 0,
) -> None:
    set_source_diagnostics(
        name,
        adapter=adapter,
        studio=studio,
        pagination={
            "pagesFetched": pages_fetched,
            "totalReported": collected,
            "collectedCount": collected,
            "paginationTruncated": bool(truncated or pages_not_fetched > 0),
            "paginationPagesNotFetched": max(0, int(pages_not_fetched or 0)),
            "paginationRemainingCount": 0,
        },
    )


def run_epic_games_careers_source(
    *,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
) -> list[RawJob]:
    jobs: list[RawJob] = []
    seen_source_ids: set[str] = set()
    skip = 0
    limit = 20
    pages_fetched = 0

    while True:
        page_url = f"{EPIC_CAREERS_API_URL}?skip={skip}&limit={limit}"
        text = fetch_with_retries(page_url, fetch_text, timeout_s, retries, backoff_s)
        pages_fetched += 1
        payload = json.loads(text)
        page_jobs = parse_epic_games_jobs_payload(payload, fallback_company="Epic Games")
        if not page_jobs:
            break
        new_rows = 0
        for row in page_jobs:
            source_job_id = clean_text(row.get("sourceJobId"))
            if source_job_id and source_job_id in seen_source_ids:
                continue
            if source_job_id:
                seen_source_ids.add(source_job_id)
            row["adapter"] = "epic_api"
            row["studio"] = "Epic Games"
            jobs.append(row)
            new_rows += 1
        if len(page_jobs) < limit or new_rows <= 0:
            break
        skip += limit

    _emit_community_pagination(
        "epic_games_careers",
        adapter="api",
        studio="epic_games",
        pages_fetched=pages_fetched,
        collected=len(jobs),
    )
    return jobs


def _append_unique_source_jobs(
    parsed: list[RawJob],
    jobs: list[RawJob],
    seen_source_ids: set[str],
) -> int:
    new_rows = 0
    for row in parsed:
        source_job_id = clean_text(row.get("sourceJobId"))
        if source_job_id and source_job_id in seen_source_ids:
            continue
        if source_job_id:
            seen_source_ids.add(source_job_id)
        jobs.append(row)
        new_rows += 1
    return new_rows


def run_gamejobs_source(
    *,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
) -> list[RawJob]:
    jobs: list[RawJob] = []
    errors: list[str] = []
    seen_source_ids: set[str] = set()
    gamejobs_urls = list(GAMEJOBS_URLS)
    # No in-page "next" links are followed: those anchors are nav text that a
    # page-1 (or page-2) card carries in its trailing content, and hrefs on
    # gamejobs.co point at /search (directory/facet) URLs, not detail pages.
    # Search pages stop at the first page with no new rows (natural end).
    index = 0
    page_number = 2
    pages_fetched = 0
    while True:
        if index < len(gamejobs_urls):
            url = gamejobs_urls[index]
        else:
            url = f"{GAMEJOBS_SEARCH_URL}?page={page_number}"
            page_number += 1

        def _attempt(url: str = url) -> int:
            text = fetch_with_retries(url, fetch_text, timeout_s, retries, backoff_s)
            parsed = parse_gamejobs_html(text, base_url=url)
            return _append_unique_source_jobs(parsed, jobs, seen_source_ids)

        def _record_error(exc: Exception, url: str = url) -> None:
            errors.append(f"{url}: {exc}")

        new_rows = run_recoverable_adapter_attempt(_attempt, _record_error)
        if new_rows is None:
            break
        pages_fetched += 1
        index += 1
        if index > 1 and new_rows <= 0:
            break
    truncated = bool(errors)
    if jobs:
        _emit_community_pagination(
            "gamejobs",
            adapter="html",
            studio="gamejobs",
            pages_fetched=pages_fetched,
            collected=len(jobs),
            truncated=truncated,
            pages_not_fetched=1 if truncated else 0,
        )
        return jobs
    if errors:
        raise AdapterValidationError.from_errors(errors)
    _emit_community_pagination(
        "gamejobs",
        adapter="html",
        studio="gamejobs",
        pages_fetched=pages_fetched,
        collected=0,
    )
    return []


def run_workwithindies_source(
    *,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
) -> list[RawJob]:
    return _run_multi_url_source(
        WORKWITHINDIES_URLS,
        parse_workwithindies_html,
        fetch_text=fetch_text,
        timeout_s=timeout_s,
        retries=retries,
        backoff_s=backoff_s,
    )


def run_8bitplay_source(
    *,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
) -> list[RawJob]:
    jobs: list[RawJob] = []
    errors: list[str] = []
    seen_source_ids: set[str] = set()
    eightbit_urls = list(EIGHTBITPLAY_URLS)
    index = 0
    page_number = 2
    pages_fetched = 0
    while True:
        if index < len(eightbit_urls):
            url = eightbit_urls[index]
        else:
            url = f"{EIGHTBITPLAY_URLS[0]}?job-board-paged={page_number}"
            page_number += 1

        def _attempt(url: str = url) -> int:
            text = fetch_with_retries(url, fetch_text, timeout_s, retries, backoff_s)
            parsed = parse_8bitplay_html(text, base_url=url)
            return _append_unique_source_jobs(parsed, jobs, seen_source_ids)

        def _record_error(exc: Exception, url: str = url) -> None:
            errors.append(f"{url}: {exc}")

        new_rows = run_recoverable_adapter_attempt(_attempt, _record_error)
        if new_rows is None:
            break
        pages_fetched += 1
        index += 1
        if index > 1 and new_rows <= 0:
            break
    truncated = bool(errors)
    if jobs:
        _emit_community_pagination(
            "8bitplay",
            adapter="html",
            studio="8bitplay",
            pages_fetched=pages_fetched,
            collected=len(jobs),
            truncated=truncated,
            pages_not_fetched=1 if truncated else 0,
        )
        return jobs
    if errors:
        raise AdapterValidationError.from_errors(errors)
    _emit_community_pagination(
        "8bitplay",
        adapter="html",
        studio="8bitplay",
        pages_fetched=pages_fetched,
        collected=0,
    )
    return []


def run_gracklehq_source(
    *,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
) -> list[RawJob]:
    jobs: list[RawJob] = []
    errors: list[str] = []
    seen_source_ids: set[str] = set()
    seen_page_urls: set[str] = set()
    next_url = GRACKLEHQ_URLS[0]
    page_count = 0
    request_timeout_s = max(int(timeout_s or 0), GRACKLEHQ_REQUEST_TIMEOUT_S)
    while next_url:
        current_url = next_url
        if current_url in seen_page_urls:
            break
        seen_page_urls.add(current_url)

        def _attempt(current_url: str = current_url) -> str:
            text = fetch_with_retries(
                current_url, fetch_text, request_timeout_s, retries, backoff_s
            )
            parsed = parse_gracklehq_html(text, base_url=current_url)
            new_rows = _append_unique_source_jobs(parsed, jobs, seen_source_ids)
            next_match = re.search(
                r'(?is)<a[^>]+href=["\'](?P<href>\./jobs\?pageidx=\d+)["\'][^>]*>\s*Next\s*</a>',
                text,
            )
            candidate_next_url = (
                urljoin(current_url, clean_text(next_match.group("href")))
                if next_match and new_rows > 0
                else ""
            )
            next_url = (
                candidate_next_url
                if candidate_next_url and candidate_next_url not in seen_page_urls
                else ""
            )
            return next_url

        def _record_error(exc: Exception, current_url: str = current_url) -> None:
            errors.append(f"{current_url}: {exc}")

        next_candidate = run_recoverable_adapter_attempt(_attempt, _record_error)
        if next_candidate is None:
            break
        next_url = next_candidate
        page_count += 1
    truncated = bool(errors)
    if jobs:
        _emit_community_pagination(
            "gracklehq",
            adapter="html",
            studio="gracklehq",
            pages_fetched=page_count,
            collected=len(jobs),
            truncated=truncated,
            pages_not_fetched=1 if truncated else 0,
        )
        return jobs
    if errors:
        raise AdapterValidationError.from_errors(errors)
    _emit_community_pagination(
        "gracklehq",
        adapter="html",
        studio="gracklehq",
        pages_fetched=page_count,
        collected=0,
    )
    return []


def run_wellfound_source(
    *, fetch_text: Callable[[str, int], str], timeout_s: int, retries: int, backoff_s: float
) -> list[RawJob]:
    return _run_multi_url_source(
        WELLFOUND_URLS,
        parse_wellfound_html,
        fetch_text=fetch_text,
        timeout_s=timeout_s,
        retries=retries,
        backoff_s=backoff_s,
    )
