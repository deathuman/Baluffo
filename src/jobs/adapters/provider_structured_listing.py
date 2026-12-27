"""Structured listing provider execution helpers.

AI boundary owns: BambooHR/Workday-style structured listing provider execution and extraction helpers.
AI boundary implement in: this file for structured provider execution; generic structured parsing belongs in parser leaves.
AI boundary search before contracts: structured listing parser, provider API callers, and provider tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused structured provider tests.
"""

from __future__ import annotations

import hashlib
import json
import re
import ssl
import time
import urllib.request
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from functools import partial
from html import unescape
from types import ModuleType
from typing import Any
from urllib.error import HTTPError
from urllib.parse import parse_qs, unquote, urljoin, urlparse
from urllib.request import Request, build_opener, urlopen

from src.exceptions import AdapterValidationError
from src.jobs.adapters import provider_parsers as _provider_parsers
from src.jobs.adapters.html_parsers import parse_jobpostings_from_html, strip_html_text
from src.jobs.adapters.parsers.location import (
    normalize_location_details,
    parse_generic_location_fields,
)
from src.jobs.adapters.plugins.provider_api.lifecycle import (
    ProviderBoardTimeoutError,
    emit_provider_board_progress,
    finalize_provider_board_report,
    mark_provider_board_timeout,
    provider_family_deadline,
    provider_family_status,
    provider_partial_failure_summary,
    resolve_provider_board_timeout_s,
    run_provider_board_with_timeout,
)
from src.jobs.adapters.plugins.provider_api.lifecycle import (
    apply_provider_cache_decision as _apply_structured_cache_decision,
)
from src.jobs.adapters.plugins.provider_api.source_errors import (
    EXPECTED_PROVIDER_API_SOURCE_EXCEPTIONS,
    reraise_unexpected_provider_api_source_exception,
)
from src.jobs.common.datetime_utils import to_iso
from src.jobs.common.diagnostics import set_source_diagnostics
from src.jobs.common.fetch import _retry_sleep_s, fetch_with_retries
from src.jobs.common.http import HttpStatusError
from src.jobs.common.non_job_rows import is_ats_hostname_company, repair_hostname_company
from src.jobs.game_detection import looks_like_game_job
from src.jobs.location_lookup import is_valid_country_code
from src.jobs.normalizers import normalize_country
from src.jobs.registry import registry_entries
from src.jobs.text_utils import clean_text, norm_text, normalize_url
from src.shared.utils import now_iso

certifi: ModuleType | None
try:
    import certifi as _certifi
except ImportError:  # pragma: no cover - optional dependency at runtime
    certifi = None
else:
    certifi = _certifi

# ponytail (T5/WP18): verified Python TLS rejects *.myworkdayjobs.com while curl/openssl
# accept the same endpoints. Root cause (reproduced 2026-09-05): the served chain is valid
# (leaf re-issued daily under a 90-day rotation), but the OS cert store can hold a stale
# Workday-chain intermediate that poisons chain building during verification with
# "certificate has expired". Python only calls load_default_certs() (the OS store) when no
# cafile is passed, so anchoring verification on certifi alone sidesteps the polluted store
# while staying fully verified (CERT_REQUIRED + hostname check). Browsers/curl do exactly
# this class of chain resolution, which is why they never saw the failure.
_WORKDAY_TLS_HOST_SUFFIX = ".myworkdayjobs.com"

# The CXS endpoint honours `limit`, so pages are as large as the API accepts. The old
# `range(0, limit * 5, limit)` capped a board at five pages regardless of its size, which
# is how NVIDIA's 2,000 openings resolved to 100 collected: the loop simply stopped. The
# ceiling is now a safety bound on a pathological `total`, not a page budget.
_WORKDAY_PAGE_LIMIT = 20
_WORKDAY_MAX_POSTINGS = 5000
# A Retry-After is honoured up to this many seconds. A wrong header (a typo, a
# timestamp in the wrong unit) must not stall a fetch run for hours.
_RETRY_AFTER_CAP_S = 120.0


def _is_workday_tls_host(endpoint: str) -> bool:
    host = (urlparse(str(endpoint or "")).hostname or "").lower()
    return host.endswith(_WORKDAY_TLS_HOST_SUFFIX)


def _workday_tls_context() -> ssl.SSLContext | None:
    """Certifi-anchored verified TLS context for *.myworkdayjobs.com CXS endpoints.

    Returns None when certifi is unavailable or the context cannot be built, in which
    case the caller falls back to urlopen's default verified context (strictly no
    verification downgrade anywhere).
    """
    if certifi is None:
        return None
    try:
        return ssl.create_default_context(cafile=certifi.where())
    except (OSError, ssl.SSLError):
        return None


class _WorkdayCxsNoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """CXS POSTs must never be silently followed: a 303 carries no re-POSTable body,
    and Workday's maintenance redirect lands on an HTML page that would surface as a
    confusing JSON decode error instead of the upstream status."""

    def redirect_request(
        self, req: Any, fp: Any, code: Any, msg: Any, headers: Any, newurl: Any
    ) -> None:
        return None


def _build_cxs_opener(tls_context: ssl.SSLContext | None) -> urllib.request.OpenerDirector:
    handlers: list[Any] = [_WorkdayCxsNoRedirectHandler()]
    if tls_context is not None:
        handlers.append(urllib.request.HTTPSHandler(context=tls_context))
    return build_opener(*handlers)


@dataclass
class _StructuredRowsResult:
    discovered_candidates: int
    emitted_rows: list[dict[str, Any]]
    raw_count: int | None = None
    drop_reasons: dict[str, int] | None = None
    pages_fetched: int = 0
    total_reported: int = 0
    pagination_truncated: bool = False
    pagination_pages_not_fetched: int = 0
    pagination_remaining_count: int = 0


def _default_listing_url(source: dict[str, Any]) -> str:
    pages = source.get("pages") if isinstance(source.get("pages"), list) else []
    listing_url = clean_text(source.get("listing_url"))
    if listing_url:
        return listing_url
    if pages:
        return clean_text(pages[0])
    # Pending provider-migration rows from this checkout's snapshot have
    # listing_url null but id = workday:listing_url:<url>. Fall back to that so
    # the adapter can still probe these rows without a first-class listing_url field.
    row_id = clean_text(source.get("id"))
    if row_id and row_id.startswith("workday:listing_url:"):
        return row_id.split(":", 2)[-1].strip()
    return ""


def _bamboohr_list_url(listing_url: str) -> str:
    parsed = urlparse(normalize_url(listing_url) or listing_url)
    host = clean_text(parsed.netloc)
    if not parsed.scheme or not host:
        return ""
    return f"{parsed.scheme}://{host}/careers/list"


def _fetch_bamboohr_list_page(
    list_url: str,
    *,
    timeout_s: int,
    retries: int,
    backoff_s: float,
) -> dict[str, Any]:
    attempts = max(1, retries + 1)
    last_error: Exception | None = None
    for attempt in range(attempts):
        try:
            request = Request(
                list_url,
                headers={
                    "Accept": "application/json",
                    "User-Agent": "Mozilla/5.0",
                },
            )
            with urlopen(request, timeout=timeout_s) as response:
                payload = response.read().decode("utf-8", errors="replace")
            data = json.loads(payload)
            return data if isinstance(data, dict) else {}
        except (OSError, ValueError) as exc:
            last_error = exc
            if attempt + 1 < attempts and backoff_s > 0:
                time.sleep(backoff_s)
    if last_error is not None:
        raise last_error
    return {}


def _bamboohr_detail_url(listing_url: str, posting_id: str) -> str:
    parsed = urlparse(normalize_url(listing_url) or listing_url)
    host = clean_text(parsed.netloc)
    if not parsed.scheme or not host:
        return ""
    return f"{parsed.scheme}://{host}/careers/{posting_id}"


_BAMBOOHR_GENERIC_SITE_NAMES = frozenset(
    {"", "bamboohr", "bamboohr.com", "careers", "jobs", "home", "unknown"}
)
_BAMBOOHR_OG_SITE_NAME_RE = re.compile(
    r'<meta[^>]+property=["\']og:site_name["\'][^>]+content=["\']([^"\']*)["\']',
    re.I,
)
_BAMBOOHR_OG_SITE_NAME_REVERSED_RE = re.compile(
    r'<meta[^>]+content=["\']([^"\']*)["\'][^>]+property=["\']og:site_name["\']',
    re.I,
)
_BAMBOOHR_LOCATION_TYPE_WORK = {"0": "Onsite", "1": "Remote", "2": "Hybrid"}


def _bamboohr_board_company(html_text: str, fallback_company: str) -> str:
    company = clean_text(fallback_company)
    if company and not is_ats_hostname_company(company):
        return company
    match = _BAMBOOHR_OG_SITE_NAME_RE.search(html_text or "") or (
        _BAMBOOHR_OG_SITE_NAME_REVERSED_RE.search(html_text or "")
    )
    if match:
        site_name = clean_text(unescape(match.group(1)))
        if site_name and site_name.lower() not in _BAMBOOHR_GENERIC_SITE_NAMES:
            return site_name
    if company:
        repaired = repair_hostname_company(company, "", "")
        if repaired and repaired != company:
            return repaired
    return company or "Unknown"


def _bamboohr_work_type(posting: dict[str, Any], location_summary: str = "") -> str:
    is_remote = posting.get("isRemote")
    if is_remote is True or clean_text(is_remote).lower() == "true":
        return "Remote"
    location_type = clean_text(posting.get("locationType"))
    mapped = _BAMBOOHR_LOCATION_TYPE_WORK.get(location_type)
    if mapped:
        return mapped
    lowered = clean_text(location_summary).lower()
    if "remote" in lowered:
        return "Remote"
    if "hybrid" in lowered:
        return "Hybrid"
    return ""


def _bamboohr_location_fields(posting: dict[str, Any]) -> tuple[str, str, str]:
    location = posting.get("location")
    ats_location = posting.get("atsLocation")
    loc = location if isinstance(location, dict) else {}
    ats = ats_location if isinstance(ats_location, dict) else {}
    city = clean_text(loc.get("city")) or clean_text(ats.get("city"))
    state = clean_text(loc.get("state") or loc.get("province")) or clean_text(
        ats.get("state") or ats.get("province")
    )
    raw_country = clean_text(loc.get("country") or loc.get("addressCountry")) or clean_text(
        ats.get("country")
    )
    country = _bamboohr_country(raw_country, f"{city}, {state}, {raw_country}")
    summary = clean_text(loc.get("name") or loc.get("label"))
    if not summary and isinstance(location, str):
        summary = clean_text(location)
    if not summary:
        parts: list[str] = []
        seen: set[str] = set()
        for part in (city, state, country):
            key = part.casefold()
            if part and key not in seen:
                seen.add(key)
                parts.append(part)
        summary = ", ".join(parts)
    parsed_city, parsed_country, _ = parse_generic_location_fields(summary or raw_country)
    city = city or parsed_city
    country = country or parsed_country
    return city, country, summary


def _bamboohr_country(raw_country: str, location_text: str) -> str:
    if not raw_country:
        _, inferred, _ = parse_generic_location_fields(location_text)
        return inferred
    if norm_text(raw_country) in {"unknown", "n/a", "na", "none", "remote"}:
        return ""
    if len(raw_country) == 2 and raw_country.isalpha() and not is_valid_country_code(raw_country):
        return ""
    return normalize_country(raw_country)


def _bamboohr_api_job_row(
    posting: dict[str, Any],
    *,
    listing_url: str,
    fallback_company: str,
) -> dict[str, Any] | None:
    posting_id = clean_text(posting.get("id") or posting.get("jobOpeningId"))
    title = clean_text(posting.get("jobOpeningName") or posting.get("title"))
    if not posting_id or not title:
        return None
    detail_url = _bamboohr_detail_url(listing_url, posting_id)
    if not detail_url:
        return None
    city, country, location_summary = _bamboohr_location_fields(posting)
    work_type = _bamboohr_work_type(posting, location_summary)
    if not location_summary and work_type == "Remote":
        location_summary = "Remote"
    contract_type = clean_text(
        posting.get("employmentStatusLabel")
        or posting.get("employmentStatus")
        or posting.get("jobType")
    )
    department = clean_text(posting.get("departmentLabel") or posting.get("department"))
    return {
        "sourceJobId": f"bamboohr:{posting_id}",
        "title": title,
        "company": fallback_company,
        "city": city,
        "country": country,
        "workType": work_type,
        "contractType": contract_type,
        "jobLink": detail_url,
        "sector": "Game",
        "postedAt": "",
        "locations": [{"city": city, "country": country}] if city or country else [],
        "locationSummary": location_summary,
        "department": department,
        "_skipDetailFetch": True,
    }


def _collect_bamboohr_api_rows(
    listing_url: str,
    fallback_company: str,
    *,
    timeout_s: int,
    retries: int,
    backoff_s: float,
) -> list[dict[str, Any]]:
    list_url = _bamboohr_list_url(listing_url)
    if not list_url:
        return []
    payload = _fetch_bamboohr_list_page(
        list_url,
        timeout_s=timeout_s,
        retries=retries,
        backoff_s=backoff_s,
    )
    result = payload.get("result")
    if not isinstance(result, list):
        result = payload.get("jobs")
    if not isinstance(result, list):
        raise ValueError("bamboohr careers/list response missing result list")
    rows: list[dict[str, Any]] = []
    for posting in result:
        if not isinstance(posting, dict):
            continue
        row = _bamboohr_api_job_row(
            posting,
            listing_url=listing_url,
            fallback_company=fallback_company,
        )
        if row is not None and looks_like_game_job(
            row.get("title"), row.get("company"), url=row.get("jobLink") or row.get("url") or ""
        ):
            rows.append(row)
    return rows


def _workday_cxs_config(listing_url: str) -> tuple[str, str, str]:
    parsed = urlparse(normalize_url(listing_url) or listing_url)
    host = clean_text(parsed.netloc)
    if not host:
        return "", "", ""
    path_parts = [clean_text(part) for part in (parsed.path or "").split("/") if clean_text(part)]
    if not path_parts:
        return "", "", ""
    tenant = clean_text(host.split(".", 1)[0])
    site = clean_text(path_parts[-1])
    if not tenant or not site:
        return "", "", ""
    scheme = parsed.scheme or "https"
    site_path = "/" + "/".join(path_parts)
    endpoint = f"{scheme}://{host}/wday/cxs/{tenant}/{site}/jobs"
    site_base_url = f"{scheme}://{host}{site_path}"
    query = parse_qs(parsed.query or "")
    search_text = clean_text((query.get("q") or [""])[0])
    return endpoint, site_base_url, search_text


def _header_value(headers: Any, name: str) -> str:
    """First value of a header from a urllib Message, dict, or httpx Headers.

    ``HttpStatusError.headers`` lowercases its keys, a urllib ``Message`` is
    case-insensitive, and httpx keeps the server's case. Try the given name and
    its lowercase form, and unwrap the first item of a list-valued header.
    """
    if headers is None:
        return ""
    try:
        value = headers.get(name)
    except AttributeError:
        return ""
    if not value:
        try:
            value = headers.get(name.lower())
        except AttributeError:
            return ""
    if isinstance(value, (list, tuple)):
        value = value[0] if value else ""
    return str(value or "").strip()


def _retry_after_seconds(headers: Any) -> float:
    """Seconds to wait from a Retry-After header, or 0 when absent or invalid.

    The wait is capped at ``_RETRY_AFTER_CAP_S`` so a malformed or hostile header
    cannot hold a fetch run for longer than the cap.
    """
    value = _header_value(headers, "Retry-After")
    if not value:
        return 0.0
    try:
        return min(max(0.0, float(value)), _RETRY_AFTER_CAP_S)
    except ValueError:
        pass
    try:
        when = parsedate_to_datetime(value)
    except (TypeError, ValueError, OverflowError):
        return 0.0
    if when is None:
        return 0.0
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    return min(max(0.0, (when - datetime.now(UTC)).total_seconds()), _RETRY_AFTER_CAP_S)


def _fetch_workday_cxs_page(
    *,
    endpoint: str,
    payload: dict[str, Any],
    timeout_s: int,
    retries: int,
    backoff_s: float,
) -> dict[str, Any]:
    # ponytail (T5): certifi-anchored context for Workday CXS hosts (see module note);
    # redirects are surfaced as errors instead of followed (see _WorkdayCxsNoRedirectHandler).
    tls_context = _workday_tls_context() if _is_workday_tls_host(endpoint) else None
    opener = _build_cxs_opener(tls_context)
    attempt = 0
    last_error: Exception | None = None
    while attempt <= max(0, retries):
        try:
            request = Request(
                endpoint,
                data=json.dumps(payload).encode("utf-8"),
                headers={
                    "Accept": "application/json",
                    "Content-Type": "application/json",
                    "User-Agent": "Mozilla/5.0",
                },
                method="POST",
            )
            with opener.open(request, timeout=timeout_s) as response:
                text = response.read().decode("utf-8", errors="replace")
            parsed = json.loads(text) if clean_text(text) else {}
            return parsed if isinstance(parsed, dict) else {}
        except (OSError, ValueError) as exc:
            if isinstance(exc, HTTPError):
                location = str(exc.headers.get("Location") or "") if exc.headers else ""
                # ponytail (T5): Workday 303s CXS to its maintenance page during tenant
                # maintenance. urlopen cannot follow it (no body to re-POST) and retries
                # cannot help; surface it as a classified HTTP status error instead of a
                # generic JSON decode failure.
                if "maintenance" in location.lower():
                    raise HttpStatusError(int(exc.code or 0), endpoint, location=location) from exc
            last_error = exc
            if attempt >= max(0, retries):
                break
            sleep_s = _retry_sleep_s(
                exc=exc,
                attempt=attempt,
                backoff_s=backoff_s,
                retry_after=_workday_retry_after,
            )
            if sleep_s > 0:
                time.sleep(sleep_s)
            attempt += 1
    if last_error:
        raise last_error
    return {}


def _workday_retry_after(exc: Exception) -> float:
    """The server's stated delay for a 429; the shared helper calls this only for a 429."""
    return _retry_after_seconds(getattr(exc, "headers", None))


def _workday_detail_url(site_base_url: str, external_path: str) -> str:
    clean_path = clean_text(external_path)
    if not clean_path:
        return ""
    parsed = urlparse(clean_path)
    if parsed.scheme and parsed.netloc:
        return normalize_url(clean_path)
    if not clean_path.startswith("/"):
        return normalize_url(urljoin(site_base_url.rstrip("/") + "/", clean_path))
    first_segment = clean_path.lstrip("/").split("/", 1)[0].lower()
    if first_segment == "job":
        return normalize_url(site_base_url.rstrip("/") + clean_path)
    site = urlparse(site_base_url)
    return normalize_url(f"{site.scheme or 'https'}://{site.netloc}{clean_path}")


def _workday_location_slug_from_external_path(external_path: str) -> str:
    path = clean_text(external_path)
    if "/job/" not in path:
        return ""
    tail = path.split("/job/", 1)[1]
    return clean_text(unquote(tail.split("/", 1)[0]))


def _workday_api_job_row(
    posting: dict[str, Any],
    *,
    site_base_url: str,
    fallback_company: str,
    now: datetime | None = None,
) -> dict[str, Any] | None:
    title = clean_text(posting.get("title") or posting.get("jobTitle"))
    external_path = clean_text(posting.get("externalPath"))
    detail_url = _workday_detail_url(site_base_url, external_path)
    if not title or not detail_url:
        return None
    bullet_fields = posting.get("bulletFields")
    bullet_values = [
        clean_text(item)
        for item in (bullet_fields if isinstance(bullet_fields, list) else [])
        if clean_text(item)
    ]
    location_text = clean_text(posting.get("locationsText")) or (
        bullet_values[0] if bullet_values else ""
    )
    location_details = normalize_location_details(location_text)
    if not clean_text(location_details.get("city")) or not clean_text(
        location_details.get("country")
    ):
        location_slug = _workday_location_slug_from_external_path(external_path)
        slug_details = normalize_location_details(location_slug) if location_slug else {}
        if not clean_text(location_details.get("city")) and clean_text(slug_details.get("city")):
            location_details = slug_details
    city = clean_text(location_details.get("city"))
    country = clean_text(location_details.get("country"))
    locations = location_details.get("locations") or []
    location_summary = clean_text(location_details.get("locationSummary"))
    time_type = clean_text(posting.get("timeType"))
    remote_type = clean_text(posting.get("remoteType"))
    posted_text = clean_text(posting.get("postedOn"))
    posted_at = to_iso(posted_text, now=now) or posted_text
    return {
        "sourceJobId": f"workday:{hashlib.sha1(detail_url.encode('utf-8')).hexdigest()[:10]}",
        "title": title,
        "company": clean_text(fallback_company) or "Unknown",
        "city": city,
        "country": country,
        "workType": remote_type,
        "contractType": time_type,
        "jobLink": detail_url,
        "sector": "Game",
        "postedAt": posted_at,
        "locations": locations,
        "locationSummary": location_summary,
        "_skipDetailFetch": True,
    }


def _workday_page_new_rows(
    postings: list[Any],
    *,
    site_base_url: str,
    studio: str,
    seen_external_paths: set[str],
    now: datetime | None = None,
) -> tuple[list[dict[str, Any]], int, dict[str, int]]:
    """New postings on one CXS page: kept rows, identities seen, and drop reasons.

    Workday repeats a posting across pages when facets shift under the offset, so
    identity is the posting's own external path, not its position. A page whose rows
    were all filtered still counts its new identities, so the paging loop does not stop
    early on a page of back-office roles.
    """
    rows: list[dict[str, Any]] = []
    new_identities = 0
    drop_reasons: dict[str, int] = {}
    for posting in postings:
        if not isinstance(posting, dict):
            continue
        row = _workday_api_job_row(
            posting,
            site_base_url=site_base_url,
            fallback_company=studio,
            now=now,
        )
        identity = str(row.get("sourceJobId") or row.get("url") or "") if row else ""
        if not row or not identity:
            drop_reasons["missing_title_or_link"] = drop_reasons.get("missing_title_or_link", 0) + 1
            continue
        if identity in seen_external_paths:
            continue
        seen_external_paths.add(identity)
        new_identities += 1
        if looks_like_game_job(
            row.get("title"), row.get("company"), url=row.get("jobLink") or row.get("url") or ""
        ):
            rows.append(row)
        else:
            drop_reasons["non_game_job"] = drop_reasons.get("non_game_job", 0) + 1
    return rows, new_identities, drop_reasons


def _collect_workday_api_rows(
    *,
    listing_url: str,
    studio: str,
    timeout_s: int,
    retries: int,
    backoff_s: float,
    now: datetime | None = None,
) -> _StructuredRowsResult:
    endpoint, site_base_url, search_text = _workday_cxs_config(listing_url)
    if not endpoint:
        return _StructuredRowsResult(discovered_candidates=0, emitted_rows=[])
    rows: list[dict[str, Any]] = []
    raw_count = 0
    drop_reasons: dict[str, int] = {}
    seen_external_paths: set[str] = set()
    reference_now = now or datetime.now(UTC)
    offset = 0
    total: int | None = None
    total_reported = 0
    pages_fetched = 0
    pagination_truncated = False
    pagination_pages_not_fetched = 0
    while True:
        if total is None and offset >= _WORKDAY_MAX_POSTINGS:
            # Only an endless board that never reports `total` hits this guard.
            pagination_truncated = True
            pagination_pages_not_fetched = 1
            break
        if total is not None and offset >= total:
            break
        payload = {
            "appliedFacets": {},
            "limit": _WORKDAY_PAGE_LIMIT,
            "offset": offset,
            "searchText": search_text,
        }
        page = _fetch_workday_cxs_page(
            endpoint=endpoint,
            payload=payload,
            timeout_s=timeout_s,
            retries=retries,
            backoff_s=backoff_s,
        )
        pages_fetched += 1
        postings = page.get("jobPostings")
        if not isinstance(postings, list) or not postings:
            break
        page_rows, new_identities, page_drop_reasons = _workday_page_new_rows(
            postings,
            site_base_url=site_base_url,
            studio=studio,
            seen_external_paths=seen_external_paths,
            now=reference_now,
        )
        rows.extend(page_rows)
        # The new identities plus the rows too broken to carry one. Keeping both
        # makes `rawCount - keptCount == sum(dropReasons)` hold; the identity count
        # alone is what `discovered_candidates` reports, so paging is unchanged.
        raw_count += new_identities + page_drop_reasons.get("missing_title_or_link", 0)
        for reason, count in page_drop_reasons.items():
            drop_reasons[reason] = drop_reasons.get(reason, 0) + count
        offset += _WORKDAY_PAGE_LIMIT
        reported_total = page.get("total")
        if isinstance(reported_total, int) and reported_total > 0:
            total = reported_total
            total_reported = reported_total
        # A short page means the board is exhausted, whatever it claims its total is.
        # "No new identities" (not "nothing kept") is the repeat tell: a page whose
        # rows were all filtered still proves the board has more pages.
        if len(postings) < _WORKDAY_PAGE_LIMIT or new_identities == 0:
            break
        if total is not None and offset >= total:
            break
    return _StructuredRowsResult(
        discovered_candidates=raw_count,
        emitted_rows=rows,
        raw_count=raw_count,
        drop_reasons=drop_reasons,
        pages_fetched=pages_fetched,
        total_reported=total_reported,
        pagination_truncated=pagination_truncated,
        pagination_pages_not_fetched=pagination_pages_not_fetched,
    )


def _merge_detail_job(
    *,
    detail_row: dict[str, Any],
    listing_row: dict[str, Any],
    adapter_name: str,
    studio: str,
    source_name: str,
) -> dict[str, Any]:
    merged = dict(listing_row)
    for key, value in detail_row.items():
        if isinstance(value, (dict, list)):
            if value:
                merged[key] = value
        elif clean_text(value) or value == 0:
            merged[key] = value
    merged["adapter"] = adapter_name
    merged["studio"] = studio
    merged["source"] = source_name
    merged["jobLink"] = normalize_url(merged.get("jobLink")) or normalize_url(
        listing_row.get("jobLink")
    )
    merged["sourceJobId"] = clean_text(merged.get("sourceJobId")) or clean_text(
        listing_row.get("sourceJobId")
    )
    merged["company"] = clean_text(merged.get("company")) or clean_text(listing_row.get("company"))
    merged["title"] = clean_text(merged.get("title")) or clean_text(listing_row.get("title"))
    merged["city"] = clean_text(merged.get("city")) or clean_text(listing_row.get("city"))
    merged["country"] = clean_text(merged.get("country")) or clean_text(listing_row.get("country"))
    merged["workType"] = clean_text(merged.get("workType")) or clean_text(
        listing_row.get("workType")
    )
    merged["contractType"] = clean_text(merged.get("contractType")) or clean_text(
        listing_row.get("contractType")
    )
    merged["sector"] = clean_text(merged.get("sector")) or clean_text(listing_row.get("sector"))
    merged["postedAt"] = clean_text(merged.get("postedAt")) or clean_text(
        listing_row.get("postedAt")
    )
    return merged


def _parse_text_detail_location(detail_html: str, detail_url: str) -> dict[str, Any]:
    text = clean_text(strip_html_text(detail_html))
    if not text:
        return {}
    title = clean_text(urlparse(detail_url).path.rstrip("/").split("/")[-1].replace("-", " "))
    for line in (clean_text(line) for line in text.splitlines() if clean_text(line)):
        if title and line.lower() == title.lower():
            continue
        candidates = []
        lowered = line.lower()
        if " in " in lowered:
            candidates.append(clean_text(line.rsplit(" in ", 1)[-1]))
        if " at " in lowered:
            candidates.append(clean_text(line.rsplit(" at ", 1)[-1]))
        candidates.append(line)
        for candidate in candidates:
            city, country, _ = parse_generic_location_fields(candidate)
            if clean_text(city).lower().startswith(("in ", "at ")):
                continue
            if not city and not country:
                continue
            locations = [{"city": city, "country": country}] if city or country else []
            return {
                "city": city,
                "country": country,
                "locations": locations,
                "locationSummary": ", ".join(part for part in [city, country] if part),
                "workType": "Onsite" if "in person" in text.lower() else "",
            }
    return {}


def _structured_source_identity(source: dict[str, Any], registry_adapter: str) -> tuple[str, str]:
    source_name = clean_text(source.get("name")) or f"{registry_adapter}_source"
    studio = clean_text(source.get("studio")) or source_name
    return source_name, studio


def _structured_entry_report(
    *, adapter_name: str, studio: str, source_name: str, source_id: str = ""
) -> dict[str, Any]:
    return {
        "adapter": adapter_name,
        "studio": studio,
        "name": source_name,
        "sourceId": source_id,
        "status": "ok",
        "fetchedCount": 0,
        "keptCount": 0,
        "error": "",
        "duplicateRate": 0.0,
    }


def _skip_structured_for_cache(entry_report: dict[str, Any]) -> bool:
    if entry_report["cacheDecision"] not in {"skip_fresh", "cooldown_skip"}:
        return False
    entry_report["status"] = "excluded"
    entry_report["error"] = entry_report["cacheDecisionReason"]
    entry_report["exclusionReason"] = f"cache_{entry_report['cacheDecision']}"
    return True


def _queue_structured_next_pages(
    *, next_pages: list[str], page_queue: list[str], seen_pages: set[str]
) -> None:
    for next_page in next_pages:
        normalized_next = clean_text(next_page)
        if (
            normalized_next
            and normalized_next not in seen_pages
            and normalized_next not in page_queue
        ):
            page_queue.append(normalized_next)


def _structured_detail_rows(
    *,
    detail_url: str,
    adapter_name: str,
    source_name: str,
    studio: str,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
    errors: list[str],
) -> list[dict[str, Any]]:
    try:
        detail_html = fetch_with_retries(detail_url, fetch_text, timeout_s, retries, backoff_s)
        parsed_detail_rows = parse_jobpostings_from_html(
            detail_html,
            base_url=detail_url,
            fallback_company=studio,
            fallback_source_id_prefix=f"{adapter_name}:{source_name}",
        )
        if parsed_detail_rows:
            return parsed_detail_rows
        text_detail_row = _parse_text_detail_location(detail_html, detail_url)
        return [text_detail_row] if text_detail_row else []
    except EXPECTED_PROVIDER_API_SOURCE_EXCEPTIONS as exc:
        reraise_unexpected_provider_api_source_exception(exc)
        errors.append(f"{adapter_name}:{source_name}:{detail_url}: {exc}")
        return []


def _append_structured_rows(
    *,
    listing_row: dict[str, Any],
    detail_url: str,
    detail_rows: list[dict[str, Any]],
    adapter_name: str,
    studio: str,
    source_name: str,
    seen_output_links: set[str],
    emitted_rows_for_source: list[dict[str, Any]],
) -> None:
    for detail_row in detail_rows or [{}]:
        merged = _merge_detail_job(
            detail_row=detail_row,
            listing_row=listing_row,
            adapter_name=adapter_name,
            studio=studio,
            source_name=source_name,
        )
        link = normalize_url(merged.get("jobLink")) or detail_url
        if not link or link in seen_output_links:
            continue
        seen_output_links.add(link)
        emitted_rows_for_source.append(merged)


def _collect_structured_rows(
    *,
    listing_url: str,
    adapter_name: str,
    source_name: str,
    studio: str,
    parse_listing,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
    errors: list[str],
    retry_after: Callable[[Exception], float] | None = None,
) -> _StructuredRowsResult:
    page_queue = [listing_url]
    seen_pages: set[str] = set()
    seen_output_links: set[str] = set()
    discovered_candidates = 0
    emitted_rows_for_source: list[dict[str, Any]] = []
    pages_fetched = 0
    while page_queue:
        page_url = clean_text(page_queue.pop(0))
        if not page_url or page_url in seen_pages:
            continue
        seen_pages.add(page_url)
        pages_fetched += 1
        page_html = fetch_with_retries(
            page_url,
            fetch_text,
            timeout_s,
            retries,
            backoff_s,
            retry_after=retry_after,
        )
        listing_rows, next_pages = parse_listing(page_html, page_url, studio)
        discovered_candidates += len(listing_rows)
        _queue_structured_next_pages(
            next_pages=next_pages, page_queue=page_queue, seen_pages=seen_pages
        )
        for listing_row in listing_rows:
            detail_url = normalize_url(listing_row.get("jobLink")) or ""
            if not detail_url or detail_url in seen_output_links:
                continue
            skip_detail_fetch = bool(listing_row.pop("_skipDetailFetch", False))
            detail_rows = (
                []
                if skip_detail_fetch
                else _structured_detail_rows(
                    detail_url=detail_url,
                    adapter_name=adapter_name,
                    source_name=source_name,
                    studio=studio,
                    fetch_text=fetch_text,
                    timeout_s=timeout_s,
                    retries=retries,
                    backoff_s=backoff_s,
                    errors=errors,
                )
            )
            _append_structured_rows(
                listing_row=listing_row,
                detail_url=detail_url,
                detail_rows=detail_rows,
                adapter_name=adapter_name,
                studio=studio,
                source_name=source_name,
                seen_output_links=seen_output_links,
                emitted_rows_for_source=emitted_rows_for_source,
            )
    return _StructuredRowsResult(
        discovered_candidates=discovered_candidates,
        emitted_rows=emitted_rows_for_source,
        pages_fetched=pages_fetched,
    )


def _collect_workday_rows(
    *,
    listing_url: str,
    adapter_name: str,
    source_name: str,
    studio: str,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
    errors: list[str],
) -> _StructuredRowsResult:
    errors_before = len(errors)
    api_failed = False
    try:
        api_result = _collect_workday_api_rows(
            listing_url=listing_url,
            studio=studio,
            timeout_s=timeout_s,
            retries=retries,
            backoff_s=backoff_s,
        )
    except EXPECTED_PROVIDER_API_SOURCE_EXCEPTIONS as exc:
        reraise_unexpected_provider_api_source_exception(exc)
        errors.append(str(exc))
        api_failed = True
        api_result = _StructuredRowsResult(discovered_candidates=0, emitted_rows=[])
    # An API that returned postings is authoritative even when the game filter kept
    # none of them. Falling back to the board page here turned "14 postings, 0 game
    # jobs" into a page 429 error.
    if api_result.discovered_candidates > 0:
        return api_result
    try:
        html_result = _collect_structured_rows(
            listing_url=listing_url,
            adapter_name=adapter_name,
            source_name=source_name,
            studio=studio,
            parse_listing=_provider_parsers.parse_workday_jobs_html,
            fetch_text=fetch_text,
            timeout_s=timeout_s,
            retries=retries,
            backoff_s=backoff_s,
            errors=errors,
            retry_after=_workday_retry_after,
        )
    except EXPECTED_PROVIDER_API_SOURCE_EXCEPTIONS as exc:
        reraise_unexpected_provider_api_source_exception(exc)
        errors.append(str(exc))
        raise AdapterValidationError.from_errors(errors[errors_before:]) from exc
    if html_result.emitted_rows:
        return html_result
    if api_failed:
        raise AdapterValidationError.from_errors(errors[errors_before:])
    return _StructuredRowsResult(
        discovered_candidates=html_result.discovered_candidates,
        emitted_rows=[],
        pages_fetched=html_result.pages_fetched,
    )


def _finalize_structured_entry_report(
    entry_report: dict[str, Any], result: _StructuredRowsResult
) -> None:
    entry_report["fetchedCount"] = result.discovered_candidates
    entry_report["keptCount"] = len(result.emitted_rows)
    entry_report["pagesFetched"] = result.pages_fetched
    entry_report["totalReported"] = max(result.total_reported, result.discovered_candidates)
    entry_report["collectedCount"] = len(result.emitted_rows)
    entry_report["paginationTruncated"] = result.pagination_truncated
    entry_report["paginationPagesNotFetched"] = result.pagination_pages_not_fetched
    entry_report["paginationRemainingCount"] = result.pagination_remaining_count
    if result.raw_count is not None:
        entry_report["rawCount"] = result.raw_count
        dropped_count = max(0, result.raw_count - len(result.emitted_rows))
        if dropped_count:
            entry_report["droppedCount"] = dropped_count
        reasons = {key: value for key, value in (result.drop_reasons or {}).items() if value}
        if reasons:
            entry_report["dropReasons"] = reasons
    if result.discovered_candidates > 0:
        entry_report["duplicateRate"] = round(
            max(0.0, result.discovered_candidates - len(result.emitted_rows))
            / float(result.discovered_candidates),
            4,
        )


@dataclass
class _StructuredFamilyRun:
    """One structured-family run's per-board execution, timing, and progress."""

    adapter_name: str
    registry_adapter: str
    default_error: str
    build_url: Callable[[dict[str, Any]], str]
    collect_board: Callable[[str, str, str, list[str]], _StructuredRowsResult]
    source_state_rows: dict[str, dict[str, Any]] | None
    force_refresh_all: bool
    progress_callback: Callable[..., Any] | None
    board_bound_s: float
    family_deadline: float | None
    sources: list[dict[str, Any]]
    progress_state: dict[str, int]

    def _emit(self, board_name: str, board_url: str, board_index: int, outcome: str = "") -> None:
        if outcome:
            self.progress_state["completed"] += 1
            if outcome in {"failed", "timed_out"}:
                self.progress_state["failed"] += 1
            if outcome == "timed_out":
                self.progress_state["timedOut"] += 1
        emit_provider_board_progress(
            self.progress_callback,
            adapter_name=self.adapter_name,
            board_name=board_name,
            board_url=board_url,
            board_index=board_index,
            board_total=len(self.sources),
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
        *,
        source_name: str,
        studio: str,
        listing_url: str,
        base_report: dict[str, Any],
    ) -> tuple[dict[str, Any], _StructuredRowsResult, list[str]]:
        entry_report = dict(base_report)
        if not listing_url:
            entry_report["status"] = "error"
            entry_report["error"] = self.default_error
            return (
                entry_report,
                _StructuredRowsResult(discovered_candidates=0, emitted_rows=[]),
                [f"{self.adapter_name}:{source_name}: {self.default_error}"],
            )
        if _skip_structured_for_cache(entry_report):
            return (
                entry_report,
                _StructuredRowsResult(discovered_candidates=0, emitted_rows=[]),
                [],
            )
        board_errors: list[str] = []
        try:
            result = self.collect_board(listing_url, source_name, studio, board_errors)
        except EXPECTED_PROVIDER_API_SOURCE_EXCEPTIONS as exc:
            reraise_unexpected_provider_api_source_exception(exc)
            entry_report["status"] = "error"
            entry_report["error"] = str(exc)
            return (
                entry_report,
                _StructuredRowsResult(discovered_candidates=0, emitted_rows=[]),
                [*board_errors, str(exc)],
            )
        for row in result.emitted_rows:
            row["adapter"] = self.adapter_name
            row["studio"] = studio
            row["source"] = source_name
        return entry_report, result, board_errors

    def _record_timeout(
        self,
        base_report: dict[str, Any],
        *,
        errors: list[str],
        details: list[dict[str, Any]],
        source_name: str,
        listing_url: str,
        board_index: int,
        started_monotonic: float,
        timeout_s: float,
        deadline_kind: str,
        detail: str,
    ) -> None:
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
        errors.append(str(base_report["error"]))
        details.append(base_report)
        self._emit(source_name, listing_url, board_index, "timed_out")

    def run_board(
        self,
        board_index: int,
        source: dict[str, Any],
        *,
        errors: list[str],
        details: list[dict[str, Any]],
        jobs: list[dict[str, Any]],
    ) -> None:
        source_name, studio = _structured_source_identity(source, self.registry_adapter)
        listing_url = self.build_url(source)
        started_monotonic = time.perf_counter()
        base_report = _structured_entry_report(
            adapter_name=self.adapter_name,
            studio=studio,
            source_name=source_name,
            source_id=clean_text(source.get("id")),
        )
        base_report["startedAt"] = now_iso()
        base_report["boardTimeoutMs"] = max(0, int(round(self.board_bound_s * 1000)))
        _apply_structured_cache_decision(
            entry_report=base_report,
            source_name=source_name,
            adapter_name=self.adapter_name,
            source_state_rows=self.source_state_rows,
            force_refresh_all=self.force_refresh_all,
        )
        self._emit(source_name, listing_url, board_index)
        timeout_to_use, deadline_kind, detail, exhausted = self._deadline()
        if exhausted:
            self._record_timeout(
                base_report,
                errors=errors,
                details=details,
                source_name=source_name,
                listing_url=listing_url,
                board_index=board_index,
                started_monotonic=started_monotonic,
                timeout_s=0.0,
                deadline_kind=deadline_kind,
                detail=detail,
            )
            return
        try:
            entry_report, result, board_errors = run_provider_board_with_timeout(
                partial(
                    self._execute_board,
                    source_name=source_name,
                    studio=studio,
                    listing_url=listing_url,
                    base_report=base_report,
                ),
                board_name=source_name,
                timeout_s=timeout_to_use,
                deadline_kind=deadline_kind,
            )
        except ProviderBoardTimeoutError:
            self._record_timeout(
                base_report,
                errors=errors,
                details=details,
                source_name=source_name,
                listing_url=listing_url,
                board_index=board_index,
                started_monotonic=started_monotonic,
                timeout_s=timeout_to_use,
                deadline_kind=deadline_kind,
                detail=detail,
            )
            return
        finalize_provider_board_report(
            entry_report,
            started_monotonic=started_monotonic,
            timeout_ms=self.board_bound_s * 1000,
        )
        _finalize_structured_entry_report(entry_report, result)
        errors.extend(board_errors)
        jobs.extend(result.emitted_rows)
        details.append(entry_report)
        outcome = clean_text(entry_report.get("outcome")) or (
            "ok" if clean_text(entry_report.get("status")).lower() == "ok" else "failed"
        )
        self._emit(source_name, listing_url, board_index, outcome)


def _run_structured_family(
    *,
    adapter_name: str,
    registry_adapter: str,
    default_error: str,
    build_url: Callable[[dict[str, Any]], str],
    collect_board: Callable[[str, str, str, list[str]], _StructuredRowsResult],
    timeout_s: int,
    retries: int,
    backoff_s: float,
    source_state_rows: dict[str, dict[str, Any]] | None = None,
    force_refresh_all: bool = False,
    progress_callback: Callable[..., Any] | None = None,
    board_timeout_s: float | None = None,
) -> list[dict[str, Any]]:
    jobs: list[dict[str, Any]] = []
    errors: list[str] = []
    details: list[dict[str, Any]] = []
    sources = list(registry_entries(registry_adapter))
    board_bound_s = resolve_provider_board_timeout_s(
        board_timeout_s=board_timeout_s,
        retries=retries,
        timeout_s=timeout_s,
        backoff_s=backoff_s,
        source_state_rows=source_state_rows,
        source_names=[
            _structured_source_identity(source, registry_adapter)[0] for source in sources
        ],
    )
    family_deadline, _family_ceiling_s = provider_family_deadline()
    run = _StructuredFamilyRun(
        adapter_name=adapter_name,
        registry_adapter=registry_adapter,
        default_error=default_error,
        build_url=build_url,
        collect_board=collect_board,
        source_state_rows=source_state_rows,
        force_refresh_all=force_refresh_all,
        progress_callback=progress_callback,
        board_bound_s=board_bound_s,
        family_deadline=family_deadline,
        sources=sources,
        progress_state={"completed": 0, "failed": 0, "timedOut": 0},
    )
    for board_index, source in enumerate(sources, start=1):
        run.run_board(
            board_index,
            source,
            errors=errors,
            details=details,
            jobs=jobs,
        )
    partial_failure = provider_partial_failure_summary(details, errors)
    family_status = provider_family_status(details, errors)
    diagnostics_kwargs: dict[str, Any] = {
        "adapter": adapter_name,
        "studio": "multiple",
        "details": details,
        "partial_errors": errors,
        "family_status": family_status,
    }
    if partial_failure is not None:
        diagnostics_kwargs["partial_failure"] = partial_failure
    set_source_diagnostics(f"{registry_adapter}_sources", **diagnostics_kwargs)
    return jobs


def _run_structured_listing_sources(
    *,
    adapter_name: str,
    registry_adapter: str,
    default_error: str,
    parse_listing,
    build_url,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
    source_state_rows: dict[str, dict[str, Any]] | None = None,
    force_refresh_all: bool = False,
    progress_callback: Callable[..., Any] | None = None,
    board_timeout_s: float | None = None,
) -> list[dict[str, Any]]:
    def collect_board(
        listing_url: str, source_name: str, studio: str, board_errors: list[str]
    ) -> _StructuredRowsResult:
        return _collect_structured_rows(
            listing_url=listing_url,
            adapter_name=adapter_name,
            source_name=source_name,
            studio=studio,
            parse_listing=parse_listing,
            fetch_text=fetch_text,
            timeout_s=timeout_s,
            retries=retries,
            backoff_s=backoff_s,
            errors=board_errors,
        )

    return _run_structured_family(
        adapter_name=adapter_name,
        registry_adapter=registry_adapter,
        default_error=default_error,
        build_url=build_url,
        collect_board=collect_board,
        timeout_s=timeout_s,
        retries=retries,
        backoff_s=backoff_s,
        source_state_rows=source_state_rows,
        force_refresh_all=force_refresh_all,
        progress_callback=progress_callback,
        board_timeout_s=board_timeout_s,
    )


def run_bamboohr_sources_source(
    *,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
    source_state_rows: dict[str, dict[str, Any]] | None = None,
    force_refresh_all: bool = False,
    progress_callback: Callable[..., Any] | None = None,
    board_timeout_s: float | None = None,
) -> list[dict[str, Any]]:
    def parse_bamboohr_with_list_fallback(
        html: str,
        listing_url: str,
        fallback_company: str,
    ):
        company = _bamboohr_board_company(html, fallback_company)
        rows, next_pages = _provider_parsers.parse_bamboohr_jobs_html(html, listing_url, company)
        if rows:
            return rows, next_pages
        return (
            _collect_bamboohr_api_rows(
                listing_url,
                company,
                timeout_s=timeout_s,
                retries=retries,
                backoff_s=backoff_s,
            ),
            next_pages,
        )

    return _run_structured_listing_sources(
        adapter_name="bamboohr",
        registry_adapter="bamboohr",
        default_error="missing listing_url/pages",
        parse_listing=parse_bamboohr_with_list_fallback,
        build_url=_default_listing_url,
        fetch_text=fetch_text,
        timeout_s=timeout_s,
        retries=retries,
        backoff_s=backoff_s,
        source_state_rows=source_state_rows,
        force_refresh_all=force_refresh_all,
        progress_callback=progress_callback,
        board_timeout_s=board_timeout_s,
    )


def run_workday_sources_source(
    *,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
    source_state_rows: dict[str, dict[str, Any]] | None = None,
    force_refresh_all: bool = False,
    progress_callback: Callable[..., Any] | None = None,
    board_timeout_s: float | None = None,
) -> list[dict[str, Any]]:
    def collect_board(
        listing_url: str, source_name: str, studio: str, board_errors: list[str]
    ) -> _StructuredRowsResult:
        return _collect_workday_rows(
            listing_url=listing_url,
            adapter_name="workday",
            source_name=source_name,
            studio=studio,
            fetch_text=fetch_text,
            timeout_s=timeout_s,
            retries=retries,
            backoff_s=backoff_s,
            errors=board_errors,
        )

    return _run_structured_family(
        adapter_name="workday",
        registry_adapter="workday",
        default_error="missing listing_url/pages",
        build_url=_default_listing_url,
        collect_board=collect_board,
        timeout_s=timeout_s,
        retries=retries,
        backoff_s=backoff_s,
        source_state_rows=source_state_rows,
        force_refresh_all=force_refresh_all,
        progress_callback=progress_callback,
        board_timeout_s=board_timeout_s,
    )
