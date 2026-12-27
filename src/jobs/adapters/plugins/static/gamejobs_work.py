"""Static plugin for the gamejobs.work RSS feed and listing cards.

The RSS feed carries the full board, while the homepage renders only the latest
cards.  This plugin reads RSS item fields first and falls back to the card's own
markup (``<h3>`` title, ``span.font-medium`` employer, contract/location spans).
It never uses the site name as a job company and marks fetch/parse failures as
errors so a transient outage cannot drain the source's rows.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC
from email.utils import parsedate_to_datetime
from html import unescape
from typing import Any
from urllib.parse import urljoin, urlparse

from src.jobs.adapters.html_parsers import (
    iter_anchor_fragments,
    strip_html_text,
)
from src.jobs.adapters.plugins.static import _heuristics
from src.jobs.adapters.plugins.static._runner import (
    SimpleStaticContext,
    SimpleStaticPlugin,
    static_identity_handler,
    static_job_row,
)
from src.jobs.adapters.provider_parsers import normalize_location_details
from src.jobs.common.non_job_rows import (
    GAMEJOBS_JOB_PATH_RE,
    looks_like_generic_gamejobs_company,
    repair_gamejobs_company,
)
from src.jobs.models import RawJob
from src.jobs.page_gating import looks_like_static_parser_noise_title
from src.jobs.text_utils import clean_text

_SPEC = SimpleStaticPlugin(
    source_id="gamejobs_work",
    default_company="Game Jobs",
    fallback_source="Game Jobs",
    parser_stale_hint="gamejobs_work_listing_present_but_plugin_empty",
    empty_detail_fetch_required=False,
    empty_detail_traversal_mode="listing_only",
)

can_handle = static_identity_handler("gamejobs.work", "www.gamejobs.work")

_RSS_URL = "https://gamejobs.work/jobs.rss"
_HOMEPAGE_URL = "https://gamejobs.work/"
_EXPECTED_FETCH_EXCEPTIONS = (OSError, RuntimeError, ValueError)
_CONTRACT_LABELS = (
    ("full-time", "Full-time"),
    ("full time", "Full-time"),
    ("part-time", "Part-time"),
    ("part time", "Part-time"),
    ("internship", "Internship"),
    ("intern", "Internship"),
    ("freelance", "Freelance"),
    ("contractor", "Contract"),
    ("fixed-term", "Contract"),
    ("fixed term", "Contract"),
    ("ftc", "Contract"),
    ("contract", "Contract"),
    ("temporary", "Temporary"),
    ("project-based", "Project-based"),
    ("project based", "Project-based"),
    ("b2b", "B2B"),
    ("permanent", "Permanent"),
)
_REMOTE_TOKENS = (
    "remote",
    "télétravail",
    "teletravail",
    "telecommute",
    "anywhere",
    "worldwide",
    "home office",
    "homeoffice",
)
_RSS_ITEM_RE = re.compile(r"(?is)<item\b[^>]*>(.*?)</item>")
_CDATA_RE = re.compile(r"(?is)^\s*<!\[CDATA\[(.*?)\]\]>\s*$")
_DETAIL_DIV_RE = re.compile(r"(?is)<div\b([^>]*)>(.*?)</div>")
_SVG_RE = re.compile(r"(?is)<svg\b.*?</svg>")
_DETAIL_FETCH_WORKERS = 6


def _rss_field(item: str, tag: str, *, html_text: bool = False) -> str:
    match = re.search(
        rf"(?is)<{re.escape(tag)}\b[^>]*>(.*?)</{re.escape(tag)}>",
        item or "",
    )
    if not match:
        return ""
    raw = match.group(1).strip()
    cdata = _CDATA_RE.match(raw)
    if cdata:
        raw = cdata.group(1)
    if html_text:
        raw = unescape(strip_html_text(unescape(raw)))
    else:
        raw = unescape(raw)
    return clean_text(raw)


def _first_tag_text(body: str, tag: str) -> str:
    match = re.search(rf"(?is)<{tag}\b[^>]*>(.*?)</{tag}>", body or "")
    if not match:
        return ""
    return clean_text(unescape(strip_html_text(match.group(1) or "")))


def _span_entries(body: str) -> list[tuple[str, str]]:
    entries: list[tuple[str, str]] = []
    for match in re.finditer(r"(?is)<span\b([^>]*)>(.*?)</span>", body or ""):
        attrs = match.group(1) or ""
        text = clean_text(unescape(strip_html_text(match.group(2) or "")))
        if text:
            entries.append((attrs, text))
    return entries


def _company_from_spans(entries: list[tuple[str, str]], title: str) -> str:
    for attrs, text in entries:
        if "rounded-full" in attrs or "whitespace-nowrap" in attrs:
            continue
        if re.search(r'(?i)\bclass=["\'][^"\']*\bfont-medium\b', attrs) and text != title:
            return text
    return ""


def _meta_texts(entries: list[tuple[str, str]], *, title: str, company: str) -> list[str]:
    texts: list[str] = []
    for attrs, text in entries:
        if "rounded-full" in attrs or "whitespace-nowrap" in attrs:
            continue
        if text in {title, company, "·", "•", "-"} or len(text) <= 1:
            continue
        if re.match(r"(?i)^\d+\s+(?:hour|day|week|month|year)s?\s+ago$", text):
            continue
        texts.append(text)
    return texts


def _infer_contract(*texts: str) -> str:
    combined = " ".join(clean_text(text) for text in texts if clean_text(text)).casefold()
    if not combined:
        return ""
    for token, label in _CONTRACT_LABELS:
        if re.search(rf"(?<![a-z0-9]){re.escape(token)}(?![a-z0-9])", combined):
            return label
    return ""


def _classify_meta(texts: list[str]) -> tuple[str, str]:
    contract_type = ""
    location_text = ""
    for text in texts:
        if not contract_type:
            label = _infer_contract(text)
            if label:
                contract_type = label
                continue
        if not location_text:
            location_text = text
    return contract_type, location_text


def _company_for_row(company: str, description: str, link: str, fallback: str) -> str:
    return repair_gamejobs_company(company, description, link, fallback)


def _is_location_part(part: str, tokens: list[str]) -> bool:
    low = clean_text(part).casefold()
    if not low:
        return False
    for token in _REMOTE_TOKENS:
        if low == token or low.startswith(token + ","):
            return True
    for token in tokens:
        token = clean_text(token).casefold()
        if not token:
            continue
        if low == token or low.startswith(token + ",") or low.endswith(", " + token):
            return True
    return False


def _split_rss_title(
    raw_title: str, *, city: str, state: str, country: str
) -> tuple[str, str, str]:
    title = clean_text(raw_title)
    if not title:
        return "", "", ""
    normalized = re.sub(r"\s+-\s*$", "", title).strip()
    parts = [clean_text(part) for part in normalized.split(" - ") if clean_text(part)]
    if len(parts) <= 1:
        return normalized or title, "", ""
    tokens = [city, state, country]
    location_start = next(
        (index for index in range(1, len(parts)) if _is_location_part(parts[index], tokens)),
        None,
    )
    if location_start is not None:
        location = " - ".join(parts[location_start:])
        before = parts[:location_start]
        if len(before) >= 2:
            return " - ".join(before[:-1]), before[-1], location
        return (before[0] if before else normalized), "", location
    if len(parts) >= 3:
        return " - ".join(parts[:-2]), parts[-2], parts[-1]
    return parts[0], parts[1], ""


def _infer_work_type(combined: str) -> str:
    if any(token in combined for token in _REMOTE_TOKENS):
        return "Remote"
    if "hybrid" in combined:
        return "Hybrid"
    if "on-site" in combined or "onsite" in combined:
        return "Onsite"
    return ""


def _location_summary(city: str, state: str, country: str, work_type: str) -> str:
    parts: list[str] = []
    for value in (city, state, country):
        if value and value not in parts:
            parts.append(value)
    summary = ", ".join(parts)
    if work_type == "Remote" and "remote" not in summary.casefold():
        return f"{summary}, Remote" if summary else "Remote"
    return summary


def _build_location(
    city: str, state: str, country: str, location_text: str
) -> tuple[str, str, str, list[dict[str, str]], str]:
    city = clean_text(city)
    state = clean_text(state)
    country = clean_text(country)
    location_text = clean_text(location_text)
    combined = " ".join(
        value for value in (location_text, city, state, country) if value
    ).casefold()
    work_type = _infer_work_type(combined)
    if city or state or country:
        if not country and (city or state):
            inferred = normalize_location_details(", ".join(part for part in (city, state) if part))
            country = clean_text(inferred.get("country"))
        summary = _location_summary(city, state, country, work_type)
        locations = [{"city": city, "country": country}] if city or country else []
        return city, country, summary, locations, work_type
    if not location_text:
        return "", "", "", [], work_type
    details = normalize_location_details(location_text)
    city = clean_text(details.get("city"))
    country = clean_text(details.get("country"))
    summary = clean_text(details.get("locationSummary")) or location_text
    locations = [{"city": city, "country": country}] if city or country else []
    return city, country, summary, locations, work_type


def _iso_date(raw: str) -> str:
    text = clean_text(raw)
    if not text:
        return ""
    try:
        parsed = parsedate_to_datetime(text)
    except (TypeError, ValueError):
        return ""
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC).isoformat()


def _div_text(fragment: str) -> str:
    without_icons = _SVG_RE.sub(" ", fragment or "")
    return clean_text(unescape(strip_html_text(without_icons)))


def _detail_location_labels(html: str) -> tuple[str, str]:
    location_label = ""
    work_label = ""
    for match in _DETAIL_DIV_RE.finditer(html or ""):
        attrs = match.group(1) or ""
        inner = match.group(2) or ""
        class_match = re.search(r'(?i)\bclass\s*=\s*["\']([^"\']*)["\']', attrs)
        classes = (class_match.group(1) if class_match else "").casefold()
        text = _div_text(inner)
        if not text:
            continue
        if "flex-shrink-0" in classes and "items-center" in classes and "text-sm" in classes:
            if not location_label:
                location_label = text
            continue
        if not work_label and "M5.05 4.05" in inner:
            work_label = text
    return location_label, work_label


def _apply_detail_location(row: RawJob, location_label: str, work_label: str) -> None:
    location_text = clean_text(location_label)
    if not location_text:
        return
    details = normalize_location_details(location_text)
    city = clean_text(details.get("city"))
    country = clean_text(details.get("country"))
    if not city and not country:
        return
    work_type = _infer_work_type(work_label) or clean_text(row.get("workType"))
    summary = location_text
    if "remote" in work_type.casefold() and "remote" not in summary.casefold():
        summary = f"{summary}, Remote"
    row["city"] = clean_text(row.get("city")) or city
    row["country"] = clean_text(row.get("country")) or country
    row["locations"] = [{"city": row["city"], "country": row["country"]}]
    row["locationSummary"] = summary
    if not clean_text(row.get("workType")) and work_type:
        row["workType"] = work_type


def _detail_for_row(
    fetch_text: Callable[[str, int], str],
    link: str,
    timeout_s: int,
) -> tuple[str, str]:
    try:
        html = fetch_text(link, timeout_s)
    except _EXPECTED_FETCH_EXCEPTIONS:
        return "", ""
    if not clean_text(html):
        return "", ""
    return _detail_location_labels(html)


def _enrich_missing_country_locations(
    rows: list[RawJob],
    *,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
) -> None:
    targets = [
        row for row in rows if not clean_text(row.get("country")) and clean_text(row.get("jobLink"))
    ]
    if not targets:
        return
    workers = max(1, min(_DETAIL_FETCH_WORKERS, len(targets)))

    def _fetch(row: RawJob) -> tuple[str, str]:
        return _detail_for_row(fetch_text, clean_text(row.get("jobLink")), timeout_s)

    with ThreadPoolExecutor(max_workers=workers) as pool:
        labels = list(pool.map(_fetch, targets))
    for row, (location_label, work_label) in zip(targets, labels, strict=False):
        _apply_detail_location(row, location_label, work_label)


def _parse_rss(feed_text: str, ctx: SimpleStaticContext) -> list[RawJob]:
    rows: list[RawJob] = []
    seen: set[str] = set()
    for item in _RSS_ITEM_RE.findall(feed_text or ""):
        raw_title = _rss_field(item, "title", html_text=True)
        raw_link = _rss_field(item, "link")
        if not raw_title or not raw_link:
            continue
        absolute = clean_text(urljoin(ctx.page_url, unescape(raw_link)))
        try:
            parsed = urlparse(absolute)
        except ValueError:
            continue
        host = (parsed.hostname or "").lower()
        if host not in {"gamejobs.work", "www.gamejobs.work"}:
            continue
        path = (parsed.path or "").rstrip("/").lower()
        if path == "/jobs/new" or not GAMEJOBS_JOB_PATH_RE.match(path):
            continue
        if absolute in seen:
            continue
        seen.add(absolute)
        description = _rss_field(item, "description", html_text=True)
        city_custom = _rss_field(item, "job:city", html_text=True)
        state_custom = _rss_field(item, "job:state", html_text=True) or _rss_field(
            item, "job:region", html_text=True
        )
        country_custom = _rss_field(item, "job:country", html_text=True)
        pub_date = _rss_field(item, "pubDate", html_text=True)
        title, company, location_text = _split_rss_title(
            raw_title, city=city_custom, state=state_custom, country=country_custom
        )
        if not title or looks_like_static_parser_noise_title(title):
            continue
        company = _company_for_row(company, description, absolute, ctx.company)
        contract_type = _infer_contract(title, raw_title)
        city, country, summary, locations, work_type = _build_location(
            city_custom, state_custom, country_custom, location_text
        )
        rows.append(
            static_job_row(
                ctx,
                link=absolute,
                title=title,
                city=city,
                country=country,
                work_type=work_type,
                contract_type=contract_type,
                company=company,
                locations=locations,
                locationSummary=summary,
                postedAt=_iso_date(pub_date),
            )
        )
    return rows


def _parse_html(ctx: SimpleStaticContext) -> list[RawJob]:
    rows: list[RawJob] = []
    seen: set[str] = set()
    for anchor in iter_anchor_fragments(ctx.html or ""):
        href = clean_text(anchor.get("href"))
        if not href:
            continue
        absolute = clean_text(urljoin(ctx.page_url, href))
        try:
            parsed = urlparse(absolute)
        except ValueError:
            continue
        host = (parsed.hostname or "").lower()
        if host not in {"gamejobs.work", "www.gamejobs.work"}:
            continue
        path = (parsed.path or "").rstrip("/").lower()
        if path == "/jobs/new" or not GAMEJOBS_JOB_PATH_RE.match(path):
            continue
        if absolute in seen:
            continue
        body = anchor.get("body") or ""
        title = _first_tag_text(body, "h3") or _first_tag_text(body, "h2")
        if not title or looks_like_static_parser_noise_title(title):
            continue
        entries = _span_entries(body)
        raw_company = _company_from_spans(entries, title)
        company = _company_for_row(raw_company, "", absolute, ctx.company)
        contract_type, location_text = _classify_meta(
            _meta_texts(entries, title=title, company=raw_company or company)
        )
        city, country, location_summary, locations, work_type = _build_location(
            "", "", "", location_text
        )
        seen.add(absolute)
        rows.append(
            static_job_row(
                ctx,
                link=absolute,
                title=title,
                city=city,
                country=country,
                work_type=work_type,
                contract_type=contract_type,
                company=company,
                locations=locations,
                locationSummary=location_summary,
            )
        )
    return rows


def _merge_row(existing: RawJob, incoming: RawJob) -> None:
    for key in (
        "title",
        "city",
        "country",
        "workType",
        "locationSummary",
        "locations",
        "postedAt",
    ):
        value = incoming.get(key)
        if value not in (None, "", []):
            existing[key] = value
    incoming_company = clean_text(incoming.get("company"))
    existing_company = clean_text(existing.get("company"))
    incoming_is_real = bool(incoming_company) and not looks_like_generic_gamejobs_company(
        incoming_company
    )
    existing_is_real = bool(existing_company) and not looks_like_generic_gamejobs_company(
        existing_company
    )
    if incoming_is_real:
        existing["company"] = incoming_company
    elif not existing_is_real:
        existing["company"] = incoming_company or existing_company or "Unknown"
    if not clean_text(existing.get("contractType")):
        existing["contractType"] = clean_text(incoming.get("contractType"))


def _candidate_pages(pages: list[str]) -> list[str]:
    candidates: list[str] = []
    for page in [_HOMEPAGE_URL, _RSS_URL, *(pages or [])]:
        page_url = clean_text(page)
        if page_url and page_url not in candidates:
            candidates.append(page_url)
    return candidates


def _read_page(fetch_text, page_url: str, timeout_s: int) -> tuple[bool, str, Exception | None]:
    is_rss = "/jobs.rss" in page_url
    try:
        text = fetch_text(page_url, timeout_s)
    except _EXPECTED_FETCH_EXCEPTIONS as exc:
        return is_rss, "", exc
    if not clean_text(text):
        return is_rss, "", RuntimeError("empty RSS feed") if is_rss else None
    return is_rss, text, None


def _merge_new_rows(rows_by_link: dict[str, RawJob], new_rows: list[RawJob]) -> None:
    for row in new_rows:
        link = clean_text(row.get("jobLink"))
        if not link:
            continue
        existing = rows_by_link.get(link)
        if existing is None:
            rows_by_link[link] = row
        else:
            _merge_row(existing, row)


def _collect_rows(
    *,
    fetch_text,
    timeout_s: int,
    candidates: list[str],
    source_row: dict[str, Any],
    company: str,
    source_id: str,
) -> tuple[dict[str, RawJob], bool, Exception | None, bool, Exception | None]:
    rows_by_link: dict[str, RawJob] = {}
    fetched_any = False
    last_error: Exception | None = None
    rss_ok = False
    rss_error: Exception | None = None
    for page_url in candidates:
        is_rss, text, error = _read_page(fetch_text, page_url, timeout_s)
        if error is not None:
            if last_error is None:
                last_error = error
            if is_rss:
                rss_error = error
            continue
        fetched_any = True
        if is_rss:
            rss_ok = True
        ctx = SimpleStaticContext(page_url, text, source_row, company, source_id, None)
        new_rows = _parse_rss(text, ctx) if is_rss else _parse_html(ctx)
        _merge_new_rows(rows_by_link, new_rows)
    return rows_by_link, fetched_any, last_error, rss_ok, rss_error


def _set_fetch_failure_meta(source_row: dict[str, Any], error: Exception) -> None:
    classification, recommend = _heuristics.classify_fetch_exception(error)
    source_row["_staticPluginMeta"] = _heuristics.build_static_plugin_meta(
        classification,
        browser_fallback_recommended=bool(recommend),
        extractor_hint="fetch_failed",
        error=str(error),
    )


def _set_jobs_meta(
    source_row: dict[str, Any],
    rows: list[RawJob],
    *,
    company: str,
    source_name: str,
) -> None:
    source_row["_staticPluginMeta"] = _heuristics.build_static_plugin_meta(
        _heuristics.CLASSIFICATION_OK_WITH_JOBS,
        detail_fetch_required=False,
        detail_traversal_mode="listing_only",
    )
    for row in rows:
        row["adapter"] = "static"
        row["studio"] = company
        row["source"] = source_name


def run(
    *,
    fetch_text,
    timeout_s: int,
    retries: int,
    backoff_s: float,
    pages: list[str],
    source_row: dict[str, Any],
    **kwargs: Any,
) -> list[RawJob]:
    _ = (retries, backoff_s, kwargs)
    source_row = source_row if isinstance(source_row, dict) else {}
    company = (
        clean_text(source_row.get("company") or source_row.get("studio") or source_row.get("name"))
        or _SPEC.default_company
    )
    source_id = clean_text(source_row.get("id")) or _SPEC.source_id
    source_name = clean_text(source_row.get("name")) or _SPEC.fallback_source or company
    candidates = _candidate_pages(pages)
    rows_by_link, fetched_any, last_error, rss_ok, rss_error = _collect_rows(
        fetch_text=fetch_text,
        timeout_s=timeout_s,
        candidates=candidates,
        source_row=source_row,
        company=company,
        source_id=source_id,
    )
    if rss_error is not None and not rss_ok:
        _set_fetch_failure_meta(source_row, rss_error)
        return []
    rows = list(rows_by_link.values())
    if rows:
        _enrich_missing_country_locations(rows, fetch_text=fetch_text, timeout_s=timeout_s)
        _set_jobs_meta(source_row, rows, company=company, source_name=source_name)
        return rows
    if not fetched_any and last_error is not None:
        _set_fetch_failure_meta(source_row, last_error)
        return []
    source_row["_staticPluginMeta"] = _heuristics.build_static_plugin_meta(
        _heuristics.CLASSIFICATION_PARSER_STALE,
        browser_fallback_recommended=True,
        extractor_hint=_SPEC.parser_stale_hint,
        detail_fetch_required=False,
        detail_traversal_mode="listing_only",
    )
    return []
