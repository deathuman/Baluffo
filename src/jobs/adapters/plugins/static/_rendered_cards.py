"""Static plugin rendered-card extraction helpers.

AI boundary owns: rendered HTML card extraction, title/link/location hydration, and static plugin fallback parsing.
AI boundary implement in: this file for generic rendered-card parsing; studio-specific selectors stay in plugin modules.
AI boundary search before contracts: static plugin runner, HTML parsers, static detail heuristics, and rendered-card tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused rendered-card tests.
"""

from __future__ import annotations

import json
import re
import time
from collections.abc import Callable
from typing import Any

from src.jobs.adapters.html_parsers import (
    extract_tag_texts,
    html_fragment_lines,
    iter_anchor_fragments_with_spans,
    iter_block_fragments,
    strip_html_text,
)
from src.jobs.adapters.location_rules import (
    _WORK_TYPE_NOISE_TOKENS,
    _looks_like_location_name,
    classify_city_garbage,
    is_plausibly_location_candidate,
    site_text_location_reason,
)
from src.jobs.adapters.parsers.location import normalize_location_details
from src.jobs.adapters.plugins.static import _heuristics
from src.jobs.adapters.plugins.static._runner import (
    static_listing_job_row,
    try_static_plugin_browser_fallback,
)
from src.jobs.adapters.plugins.types import AdapterPluginContext
from src.jobs.adapters.provider_parsers import parse_generic_location_fields
from src.jobs.adapters.static_runtime_support import (
    TIME_BUDGET_EXCEEDED_ERROR,
    is_static_fetch_fallback_exception,
    safe_page_urljoin,
)
from src.jobs.common.browser_fallback_policy import browser_fallback_block_reason
from src.jobs.common.non_job_rows import looks_like_non_job_link
from src.jobs.models import RawJob
from src.jobs.page_gating import classify_job_page, looks_like_static_parser_noise_title
from src.jobs.text_utils import clean_text, normalize_url

_EXPECTED_RENDERED_CARD_FETCH_EXCEPTIONS = (OSError, RuntimeError, ValueError)

_RENDERED_CARD_HOSTS = frozenset(
    {
        "workwithindies.com",
        "www.workwithindies.com",
        "romerogames.com",
        "www.romerogames.com",
        "starbreeze.com",
        "www.starbreeze.com",
        "stepico.com",
        "www.stepico.com",
        "mobge.net",
        "www.mobge.net",
        "juegostudio.com",
        "www.juegostudio.com",
        "jetpackinteractive.ca",
        "www.jetpackinteractive.ca",
        "sozap.com",
        "www.sozap.com",
        "smokingguninc.com",
        "www.smokingguninc.com",
        "sybogames.com",
        "www.sybogames.com",
        "whatwapp.com",
        "www.whatwapp.com",
        "kinaliworks.com",
        "www.kinaliworks.com",
        "applovin.com",
        "www.applovin.com",
        "offroadgames.co",
        "www.offroadgames.co",
        "zenosinteractive.com",
        "www.zenosinteractive.com",
        "careers.bohemia.net",
        "pixiongames.com",
        "www.pixiongames.com",
        "leartesstudios.com",
        "www.leartesstudios.com",
        "jobs.moonrover.games",
        "gs-studio.eu",
        "www.gs-studio.eu",
        "hitberrygames.com",
        "www.hitberrygames.com",
        "purebang.com",
        "www.purebang.com",
        "ultra-factory.com",
        "www.ultra-factory.com",
        "rollicgames.com",
        "www.rollicgames.com",
        "gameberry.keka.com",
    }
)

_IGNORED_TOKENS = frozenset(
    {
        "apply",
        "apply now",
        "details",
        "learn more",
        "read more",
        "view job",
        "view details",
        "more details",
        "open positions",
        "open positions ›",
        "open positions ->",
    }
)
_CTA_TOKENS = frozenset(
    {
        "apply",
        "apply now",
        "details",
        "learn more",
        "read more",
        "view job",
        "view details",
        "more details",
    }
)
_JOB_HINT_TOKENS = frozenset(
    {
        "job",
        "jobs",
        "career",
        "careers",
        "position",
        "positions",
        "role",
        "opening",
        "openings",
        "roles",
        "vacanc",
        "opportunity",
        "opportunities",
        "hiring",
    }
)
_OPEN_POSITION_HINTS = frozenset(
    {
        "open position",
        "open positions",
        "open role",
        "open roles",
    }
)

_TITLE_CAMPAIGN_NOISE_PHRASES = (
    "internships at",
    "student and recent graduates",
    "students and recent graduates",
    "explore internship and apprenticeship roles",
    "apprenticeship roles across exciting teams",
    "across exciting teams including",
)
_JOB_TITLE_HINT_TOKENS = frozenset(
    {
        "artist",
        "designer",
        "engineer",
        "programmer",
        "developer",
        "manager",
        "director",
        "producer",
        "scrum master",
        "specialist",
        "analyst",
        "scientist",
        "writer",
        "animator",
        "coordinator",
        "recruiter",
        "architect",
        "consultant",
        "assistant",
        "lead",
        "principal",
        "intern",
        "technician",
        "technical",
        "qa",
        "quality assurance",
        "operations",
        "marketing",
        "community",
        "data",
        "security",
        "devops",
        "infrastructure",
        "finance",
        "legal",
        "counsel",
        "attorney",
        "lawyer",
        "paralegal",
        "hr",
        "talent",
        "mobile",
        "web",
        "backend",
        "frontend",
        "full stack",
        "fullstack",
        "ui",
        "ux",
        "audio",
        "content",
        "training",
        "sales",
        "account",
        "partnership",
        "research",
        "software",
        "systems",
        "localization",
        "monetization",
        "retention",
    }
)
_NON_JOB_TITLE_EXACT_TOKENS = frozenset(
    {
        "about",
        "art",
        "blog",
        "career",
        "careers",
        "contact",
        "games",
        "home",
        "join us",
        "news",
        "privacy",
        "products",
        "search faq",
        "support",
        "tech",
        "terms",
    }
)
_NON_JOB_TITLE_PHRASE_TOKENS = frozenset(
    {
        "about us",
        "all games",
        "cookie policy",
        "cookies policy",
        "our games",
        "privacy policy",
    }
)
_JOB_URL_HINT_TOKENS = (
    "jobs.ashbyhq.com",
    "/job/",
    "/jobs/",
    "/career/",
    "/careers/",
    "/position/",
    "/positions/",
    "/opening/",
    "/openings/",
    "/vacanc",
    "/apply/",
)
_LOCATION_HINTS = (
    ",",
    "remote",
    "hybrid",
    "onsite",
    "permanent",
    "temporary",
    "fixed-term",
    "full-time",
    "part-time",
    "contract",
)
_LEADING_POSTED_DATE_RE = re.compile(
    r"(?is)^\s*(?:"
    r"(?:jan|january|feb|february|mar|march|apr|april|may|jun|june|jul|july|aug|august|sep|sept|september|oct|october|nov|november|dec|december)\.?\s+\d{1,2}(?:,\s*\d{2,4})?"
    r"|\d{1,2}[./-]\d{1,2}(?:[./-]\d{2,4})?"
    r"|\d{4}-\d{2}-\d{2}"
    r")\s*(?:[|\-–—:]\s*|\s+)"
)


# A card block is a card, not a page.
#
# The per-anchor text heuristics (title, location, terms) read the whole block for
# every anchor it holds. A page whose one <div> swallows the document therefore made
# the parse quadratic: the Lanterns detail page is 7.78 MB with a 6.58 MB block and
# 6,065 anchors, which is hundreds of gigabytes of tag-stripping regex per parse. It
# held a live fetch run for 3,999,782 ms -- and a later one for 15.6 M ms -- against a
# 90 s source budget, because the budget was only checked between rows and a pure
# parse never reached a guard. A block above this size is a page wrapper, not a card,
# so each anchor is read from a bounded window around it instead; smaller blocks
# compute their text lines once and share them across their anchors.
_RENDERED_CARD_BLOCK_MAX_CHARS = 200_000

# How much surrounding markup a page-wrapper block contributes to one anchor.
#
# The window, not the anchor body alone: a card's location or contract term usually
# sits in a sibling element (``<tr><td><a>Title</a></td><td>Berlin</td></tr>``), so
# reading the body alone would silently drop fields that exist a few dozen bytes
# away. 2 KB each side is wider than any card and small enough that a page with
# thousands of anchors still parses in seconds.
_RENDERED_CARD_WINDOW_CHARS = 2_000


def _raise_if_rendered_deadline_exhausted(deadline_monotonic: float | None) -> None:
    """Stop a pure rendered-card parse at the source clock, not only between rows."""
    if deadline_monotonic is not None and time.perf_counter() >= deadline_monotonic:
        raise TimeoutError(TIME_BUDGET_EXCEEDED_ERROR)


def _window_around_anchor(block_html: str, start: int, end: int) -> str:
    """A bounded slice of a page-wrapper block around one anchor.

    Wide enough to keep the sibling markup that usually carries a card's title or
    location, far too narrow to re-scan the page once per anchor.
    """
    return block_html[
        max(0, start - _RENDERED_CARD_WINDOW_CHARS) : end + _RENDERED_CARD_WINDOW_CHARS
    ]


def can_handle_rendered_cards(ctx: AdapterPluginContext) -> bool:
    identity = (ctx.source_identity or "").strip().lower()
    return identity in _RENDERED_CARD_HOSTS


def _fetch_rendered_card_listing_html(
    *,
    fetch_text: Callable[[str, int], str],
    try_playwright: Callable[[str, int], tuple[str, str]] | None,
    page_url: str,
    timeout_s: int,
    source_row: dict[str, Any],
) -> str:
    try:
        return fetch_text(page_url, timeout_s)
    except _EXPECTED_RENDERED_CARD_FETCH_EXCEPTIONS as exc:
        if not is_static_fetch_fallback_exception(exc):
            raise
        classification, recommend = _heuristics.classify_fetch_exception(exc)
        blocked = browser_fallback_block_reason(page_url, error=str(exc))
        if callable(try_playwright) and recommend and not blocked:
            html, _ = try_static_plugin_browser_fallback(
                try_playwright, page_url, max(3, min(timeout_s, 25)), error=str(exc)
            )
            if html:
                source_row["_staticPluginMeta"] = _heuristics.build_static_plugin_meta(
                    _heuristics.CLASSIFICATION_JS_REQUIRED,
                    browser_fallback_recommended=True,
                    extractor_hint="fetch_failed_browser_rendered",
                    error=str(exc),
                )
                return html
            source_row["_staticPluginMeta"] = _heuristics.build_static_plugin_meta(
                classification,
                browser_fallback_recommended=True,
                extractor_hint="fetch_failed_browser_empty",
                error=str(exc),
            )
            return ""
        source_row["_staticPluginMeta"] = _heuristics.build_static_plugin_meta(
            classification,
            browser_fallback_recommended=bool(recommend) and not blocked,
            extractor_hint="fetch_failed",
            error=str(exc),
        )
        return ""


def _record_rendered_card_empty_result(
    *,
    html: str,
    page_url: str,
    company: str,
    source_row: dict[str, Any],
) -> None:
    ats_links = _heuristics.detect_outbound_ats_links(html, base_url=page_url)
    if _heuristics.detect_no_openings(html):
        source_row["_staticPluginMeta"] = _heuristics.build_static_plugin_meta(
            _heuristics.CLASSIFICATION_EMPTY_CONFIRMED,
            browser_fallback_recommended=False,
            empty_confirmed=True,
            extractor_hint="explicit_no_openings_marker",
            ats_links=ats_links,
            detail_fetch_required=False,
            detail_traversal_mode="listing_only",
        )
        return

    job_like, gate_reason = classify_job_page(
        html,
        page_url,
        profile=source_row if isinstance(source_row, dict) else None,
    )
    if not job_like and gate_reason == "dead_listing_page":
        source_row["_staticPluginMeta"] = _heuristics.build_static_plugin_meta(
            _heuristics.CLASSIFICATION_DEAD_LISTING_PAGE,
            browser_fallback_recommended=False,
            extractor_hint="regular_page_rejected",
            ats_links=ats_links,
            detail_fetch_required=False,
            detail_traversal_mode="listing_only",
            deadListingPageCount=1,
            deadListingPageExamples=[f"{page_url} | {company}"],
        )
        return

    likely_js = (
        _heuristics.detect_js_shell(html)
        or _heuristics.visible_text_len(html) < 400
        or bool(re.search(r"(?is)(?:fetch|axios)\s*\([^)]*(?:career|job|position)", html))
        or bool(
            re.search(r"(?is)(?:career|job|position)[^<]{0,80}(?:api|json|graphql|document)", html)
        )
    )
    source_row["_staticPluginMeta"] = _heuristics.build_static_plugin_meta(
        _heuristics.CLASSIFICATION_JS_REQUIRED
        if likely_js
        else _heuristics.CLASSIFICATION_PARSER_STALE,
        browser_fallback_recommended=bool(likely_js),
        extractor_hint=(
            "rendered_cards_js_shell_suspected"
            if likely_js
            else "rendered_cards_listing_present_but_empty"
        ),
        ats_links=ats_links,
        detail_fetch_required=False,
        detail_traversal_mode="listing_only",
    )


def _normalize_title_candidate(text: str) -> str:
    candidate = clean_text(text)
    if not candidate:
        return ""
    lower = candidate.lower()
    if lower in _IGNORED_TOKENS:
        return ""
    if "placeholder" in lower:
        candidate = candidate.split("Placeholder", 1)[0].strip()
    candidate = re.sub(
        r"(?is)\b(?:apply now|learn more|details|read more|view job|view details)\b.*$",
        "",
        candidate,
    )
    hiring_match = re.search(
        r"(?is)^(?:.*?\bis hiring (?:a|an)\s+)(.+?)(?:\s+(?:to|for|from|in|at|on)\b.*)?$",
        candidate,
    )
    if hiring_match:
        candidate = hiring_match.group(1)
    candidate = clean_text(candidate)
    candidate = _strip_leading_posted_date_prefix(candidate)
    lowered = candidate.lower()
    if any(phrase in lowered for phrase in _TITLE_CAMPAIGN_NOISE_PHRASES):
        return ""
    return "" if candidate.lower() in _IGNORED_TOKENS else candidate


def _strip_leading_posted_date_prefix(text: str) -> str:
    candidate = clean_text(text)
    if not candidate:
        return ""
    match = _LEADING_POSTED_DATE_RE.match(candidate)
    if not match:
        return candidate
    remainder = clean_text(candidate[match.end() :])
    if not remainder:
        return candidate
    if _looks_like_job_title(remainder):
        return remainder
    return candidate


def _extract_structured_cell_texts(fragment: str) -> list[str]:
    return [
        text for text in extract_tag_texts(fragment or "", ("div", "td", "span", "p", "li")) if text
    ]


def _pick_title(block_html: str, anchor_body: str, lines: list[str]) -> str:
    return (
        _pick_structured_cell_title(anchor_body)
        or _normalize_title_candidate(strip_html_text(anchor_body))
        or _pick_heading_title(block_html)
        or _pick_line_title(lines)
    )


def _looks_like_title_metadata(text: str) -> bool:
    lowered = clean_text(text).lower()
    return any(
        hint in lowered for hint in ("location", "term", "type", "contract", "department", "team")
    )


def _pick_structured_cell_title(anchor_body: str) -> str:
    for candidate in _extract_structured_cell_texts(anchor_body):
        normalized = _normalize_title_candidate(candidate)
        lowered = normalized.lower()
        if not normalized or lowered in _IGNORED_TOKENS:
            continue
        if _looks_like_title_metadata(lowered) or _looks_like_non_job_title(lowered):
            continue
        if _looks_like_job_title(normalized):
            return normalized
    return ""


def _pick_heading_title(block_html: str) -> str:
    for match in re.finditer(r"(?is)<h[1-6]\b[^>]*>(.*?)</h[1-6]>", block_html or ""):
        heading = _normalize_title_candidate(strip_html_text(match.group(1) or ""))
        if heading:
            return heading
    return ""


def _pick_line_title(lines: list[str]) -> str:
    for line in lines:
        candidate = _normalize_title_candidate(line)
        lower = candidate.lower()
        if candidate and lower not in _IGNORED_TOKENS and not _looks_like_title_metadata(lower):
            return candidate
    return ""


def _pick_location_and_terms(lines: list[str], title: str) -> tuple[str, str, str]:
    location = ""
    work_type = ""
    contract_type = ""
    for line in lines:
        candidate = clean_text(strip_html_text(line))
        if not candidate or candidate == title or candidate.lower() in _IGNORED_TOKENS:
            continue
        lower = candidate.lower()
        normalized = re.sub(r"[\s_-]+", " ", lower).strip()
        if normalized in {"full", "part"}:
            continue
        if not location:
            parsed_city, parsed_country, parsed_work_type = parse_generic_location_fields(candidate)
            if parsed_city or parsed_country:
                location = candidate
                continue
        if not work_type and (normalized in _WORK_TYPE_NOISE_TOKENS or normalized in {"remote"}):
            work_type = candidate
            continue
        if not contract_type and any(
            token in lower
            for token in ("permanent", "contract", "temporary", "fixed term", "fixed-term")
        ):
            contract_type = candidate
            continue
    return location, work_type, contract_type


def _looks_like_location_cell(text: str) -> bool:
    candidate = clean_text(text)
    if not candidate or candidate.lower() in _IGNORED_TOKENS:
        return False
    lowered = candidate.lower()
    if lowered in _NON_JOB_TITLE_EXACT_TOKENS or lowered in _NON_JOB_TITLE_PHRASE_TOKENS:
        return False
    normalized = re.sub(r"[\s_-]+", " ", lowered).strip()
    if normalized in {"full", "part"}:
        return False
    if normalized in _WORK_TYPE_NOISE_TOKENS:
        return False
    city, country, work_type = parse_generic_location_fields(candidate)
    if city or country:
        if any(token in lowered for token in _JOB_TITLE_HINT_TOKENS) and not any(
            delimiter in candidate for delimiter in (",", "/", "-")
        ):
            return False
        words = re.findall(r"[A-Za-zÀ-ÿ0-9']+", candidate)
        if len(words) > 1 and not any(delimiter in candidate for delimiter in (",", "/", "-", "|")):
            if not _looks_like_location_name(candidate, words):
                return False
        return True
    if work_type:
        return False
    return is_plausibly_location_candidate(candidate)


def _parse_structured_locations(
    structured_cells: list[str], title: str
) -> tuple[list[dict[str, str]], str, str]:
    work_type = ""
    contract_type = ""
    location_candidates: list[str] = []
    for candidate in structured_cells[1:]:
        candidate = clean_text(candidate)
        if not candidate or candidate == title or candidate.lower() in _IGNORED_TOKENS:
            continue
        lower = candidate.lower()
        normalized = re.sub(r"[\s_-]+", " ", lower).strip()
        if normalized in {"full", "part"}:
            continue
        if normalized in _WORK_TYPE_NOISE_TOKENS:
            if not work_type and normalized in {"full time", "part time", "remote", "hybrid"}:
                work_type = candidate
            continue
        if _looks_like_location_cell(candidate):
            location_candidates.append(candidate)
            continue
        if not work_type and normalized in {"full time", "part time", "remote", "hybrid"}:
            work_type = candidate
            continue
        if not contract_type and any(
            token in lower
            for token in ("permanent", "contract", "temporary", "fixed term", "fixed-term")
        ):
            contract_type = candidate
            continue
    locations = normalize_location_details(location_candidates).get("locations") or []
    return locations, work_type, contract_type


def _pick_job_anchor(
    anchors: list[dict[str, str]],
    *,
    href_tokens: tuple[str, ...],
    allow_any_anchor: bool,
) -> dict[str, str] | None:
    if not anchors:
        return None

    def _score(anchor: dict[str, str]) -> tuple[int, int]:
        href = clean_text(anchor.get("href"))
        text = clean_text(anchor.get("text"))
        haystack = f"{href} {text}".lower()
        if not href:
            return (-999, -999)
        if any(token in haystack for token in ("privacy", "terms", "cookie", "mailto:", "tel:")):
            return (-999, -999)
        score = 0
        if any(token in haystack for token in href_tokens):
            score += 10
        if any(token in haystack for token in _JOB_HINT_TOKENS):
            score += 5
        if any(token in haystack for token in _CTA_TOKENS):
            score += 3
        return (score, len(haystack))

    ranked = sorted(anchors, key=_score, reverse=True)
    best = ranked[0] if ranked else None
    if best and _score(best)[0] > 0:
        return best
    return None


def _looks_like_job_title(title: str) -> bool:
    lowered = clean_text(title).lower()
    if not lowered or lowered in _IGNORED_TOKENS:
        return False
    if any(phrase in lowered for phrase in _TITLE_CAMPAIGN_NOISE_PHRASES):
        return False
    return any(token in lowered for token in _JOB_TITLE_HINT_TOKENS)


def _looks_like_non_job_title(title: str) -> bool:
    lowered = clean_text(title).lower()
    if not lowered:
        return False
    if lowered in _NON_JOB_TITLE_EXACT_TOKENS:
        return True
    return any(token in lowered for token in _NON_JOB_TITLE_PHRASE_TOKENS)


def _has_job_entry_evidence(
    *,
    href: str,
    anchor_text: str,
    block_text: str,
    title: str,
    location: str,
    work_type: str,
    contract_type: str,
    href_tokens: tuple[str, ...],
) -> bool:
    href_lower = clean_text(href).lower()
    anchor_lower = clean_text(anchor_text).lower()
    block_lower = clean_text(block_text).lower()
    title_lower = clean_text(title).lower()
    title_is_job_like = _looks_like_job_title(title_lower)
    if not href_lower:
        return False
    href_has_job_signal = any(token in href_lower for token in href_tokens) or any(
        token in href_lower for token in _JOB_URL_HINT_TOKENS
    )
    open_position_block = any(token in block_lower for token in _OPEN_POSITION_HINTS)
    if _looks_like_non_job_title(title_lower):
        return bool(open_position_block and href_has_job_signal)
    if href_has_job_signal:
        return True
    if title_is_job_like:
        return True
    if any(token in block_lower for token in _JOB_HINT_TOKENS):
        if open_position_block and href_has_job_signal:
            return True
        return title_is_job_like and (
            href_has_job_signal
            or bool(location)
            or bool(work_type)
            or bool(contract_type)
            or any(token in anchor_lower for token in _CTA_TOKENS)
        )
    if title_is_job_like and (
        href_has_job_signal
        or bool(location)
        or bool(work_type)
        or bool(contract_type)
        or any(token in anchor_lower for token in _CTA_TOKENS)
    ):
        return True
    return False


def _rendered_card_location_fields(
    *,
    title: str,
    structured_cells: list[str],
    lines: list[str],
) -> tuple[str, str, str, str, list[dict[str, str]], str]:
    locations: list[dict[str, str]] = []
    structured_work_type = ""
    structured_contract_type = ""
    if structured_cells:
        locations, structured_work_type, structured_contract_type = _parse_structured_locations(
            structured_cells, title
        )
    location, work_type, contract_type = _pick_location_and_terms(lines, title)
    if locations:
        location = " | ".join(
            ", ".join(
                part
                for part in [
                    clean_text(item.get("city", "")),
                    clean_text(item.get("country", "")),
                ]
                if part
            )
            for item in locations
            if clean_text(item.get("city", "")) or clean_text(item.get("country", ""))
        )
        location_details = normalize_location_details(locations)
        primary_location: dict[str, Any] = next(
            (
                item
                for item in location_details.get("locations", [])
                if clean_text(item.get("city", "")) or clean_text(item.get("country", ""))
            ),
            {},
        )
        city = (
            clean_text(primary_location.get("city", ""))
            or clean_text(location_details.get("city", ""))
            or location
        )
        country = clean_text(primary_location.get("country", "")) or clean_text(
            location_details.get("country", "")
        )
        return (
            city,
            country,
            structured_work_type or work_type,
            structured_contract_type or contract_type,
            locations,
            location,
        )
    location_details = normalize_location_details(location)
    city = clean_text(location_details.get("city", ""))
    country = clean_text(location_details.get("country", ""))
    locations = location_details.get("locations") or []
    location = clean_text(location_details.get("locationSummary")) or location
    if not city and not country:
        location = ""
    return city, country, work_type, contract_type, locations, location


def _rendered_location_hint(lines: list[str], title: str) -> str:
    for line in lines:
        candidate = clean_text(strip_html_text(line))
        if not candidate or candidate == title or candidate.lower() in _IGNORED_TOKENS:
            continue
        if site_text_location_reason(candidate):
            continue
        if classify_city_garbage(candidate):
            return candidate
    return ""


def _append_rendered_anchor_candidate(
    *,
    jobs: list[RawJob],
    seen_links: set[str],
    anchor: dict[str, str],
    block_html: str,
    block_text: str,
    lines: list[str],
    mode: str,
    page_url: str,
    company: str,
    source_id: str,
    href_tokens: tuple[str, ...],
) -> None:
    href = clean_text(anchor.get("href"))
    if not href:
        return
    if href.startswith("#"):
        return
    link = normalize_url(safe_page_urljoin(page_url, href))
    if not link or link in seen_links or looks_like_non_job_link(link):
        return
    anchor_body = anchor.get("body") or anchor.get("text") or ""
    structured_cells = _extract_structured_cell_texts(anchor_body)
    title = _pick_title(block_html, anchor_body, lines)
    if not title:
        return
    # The plugin lane returns these rows directly, so the shared listing-boundary
    # gate has to run at the extractor's own row boundary too.
    if looks_like_static_parser_noise_title(title):
        return
    location_hint = _rendered_location_hint(lines, title)
    city, country, work_type, contract_type, locations, location = _rendered_card_location_fields(
        title=title,
        structured_cells=structured_cells,
        lines=lines,
    )
    if not _has_job_entry_evidence(
        href=href,
        anchor_text=anchor.get("text") or "",
        block_text=block_text,
        title=title,
        location=location,
        work_type=work_type,
        contract_type=contract_type,
        href_tokens=href_tokens,
    ):
        return
    seen_links.add(link)
    jobs.append(
        static_listing_job_row(
            source_id=source_id,
            link=link,
            title=title,
            company=company,
            city=city,
            country=country,
            work_type=work_type,
            contract_type=contract_type,
            locations=locations,
            location_summary=location,
            _locationHint=location_hint,
            _renderedCardMode=mode,
        )
    )


def _rendered_card_block_has_candidates(block_text: str, *, allow_any_anchor: bool) -> bool:
    if not block_text:
        return False
    if allow_any_anchor:
        return True
    return any(token in block_text.lower() for token in _JOB_HINT_TOKENS | _CTA_TOKENS)


_RenderedAnchorEntry = tuple[dict[str, str], int, int]


def _rendered_card_anchor_candidates(
    entries: list[_RenderedAnchorEntry],
    *,
    href_tokens: tuple[str, ...],
    allow_any_anchor: bool,
) -> list[_RenderedAnchorEntry]:
    """The anchors to read, each still paired with its span in the block."""
    if allow_any_anchor:
        return entries
    anchor = _pick_job_anchor(
        [entry[0] for entry in entries],
        href_tokens=href_tokens,
        allow_any_anchor=allow_any_anchor,
    )
    return [entry for entry in entries if entry[0] is anchor] if anchor else []


def _scan_rendered_card_blocks(
    *,
    html: str,
    jobs: list[RawJob],
    seen_links: set[str],
    page_url: str,
    company: str,
    source_id: str,
    href_tokens: tuple[str, ...],
    allow_any_anchor: bool,
    block_tags: tuple[str, ...],
    deadline_monotonic: float | None = None,
) -> None:
    for tag in block_tags:
        for block_html in iter_block_fragments(html or "", tag):
            _raise_if_rendered_deadline_exhausted(deadline_monotonic)
            oversized_block = len(block_html) > _RENDERED_CARD_BLOCK_MAX_CHARS
            # The slice is the whole block unless it is a page wrapper, whose head is
            # as good as its tail for the page-level evidence these checks want.
            block_text = clean_text(strip_html_text(block_html[:_RENDERED_CARD_BLOCK_MAX_CHARS]))
            if not _rendered_card_block_has_candidates(
                block_text, allow_any_anchor=allow_any_anchor
            ):
                continue
            entries = list(iter_anchor_fragments_with_spans(block_html))
            # Derived once per block: re-deriving it for every anchor is what made a
            # large block quadratic. A wrapper derives its windows in the loop, so
            # this stays empty for it and is never read.
            block_lines = [] if oversized_block else html_fragment_lines(block_html)
            for anchor, start, end in _rendered_card_anchor_candidates(
                entries,
                href_tokens=href_tokens,
                allow_any_anchor=allow_any_anchor,
            ):
                _raise_if_rendered_deadline_exhausted(deadline_monotonic)
                if oversized_block:
                    anchor_block = _window_around_anchor(block_html, start, end)
                    anchor_lines = html_fragment_lines(anchor_block)
                else:
                    anchor_block = block_html
                    anchor_lines = block_lines
                _append_rendered_anchor_candidate(
                    jobs=jobs,
                    seen_links=seen_links,
                    anchor=anchor,
                    block_html=anchor_block,
                    block_text=block_text,
                    lines=anchor_lines,
                    mode="block",
                    page_url=page_url,
                    company=company,
                    source_id=source_id,
                    href_tokens=href_tokens,
                )


def _scan_rendered_card_fallback_anchors(
    *,
    html: str,
    jobs: list[RawJob],
    seen_links: set[str],
    page_url: str,
    company: str,
    source_id: str,
    href_tokens: tuple[str, ...],
    deadline_monotonic: float | None = None,
) -> None:
    page_html = html or ""
    oversized_page = len(page_html) > _RENDERED_CARD_BLOCK_MAX_CHARS
    page_text = clean_text(strip_html_text(page_html[:_RENDERED_CARD_BLOCK_MAX_CHARS]))
    # One pass over the page, shared by every anchor; a page too large to be a card
    # set derives a bounded window per anchor instead.
    page_lines = [] if oversized_page else html_fragment_lines(page_html)
    for anchor, anchor_start, anchor_end in iter_anchor_fragments_with_spans(page_html):
        _raise_if_rendered_deadline_exhausted(deadline_monotonic)
        if oversized_page:
            anchor_block = _window_around_anchor(page_html, anchor_start, anchor_end)
            anchor_lines = html_fragment_lines(anchor_block)
        else:
            anchor_block = page_html
            anchor_lines = page_lines
        _append_rendered_anchor_candidate(
            jobs=jobs,
            seen_links=seen_links,
            anchor=anchor,
            block_html=anchor_block,
            block_text=page_text,
            lines=anchor_lines,
            mode="fallback",
            page_url=page_url,
            company=company,
            source_id=source_id,
            href_tokens=href_tokens,
        )


def extract_rendered_card_jobs(
    html: str,
    *,
    page_url: str,
    company: str,
    source_id: str,
    href_tokens: tuple[str, ...] = (),
    allow_any_anchor: bool = False,
    block_tags: tuple[str, ...] = ("tr", "td", "li", "article", "section", "div"),
    deadline_monotonic: float | None = None,
) -> list[RawJob]:
    """Extract rendered-card rows, bounded by the caller's source clock.

    ``deadline_monotonic`` is a ``time.perf_counter`` value. A pure parse has no
    network to interrupt it, so without this a single oversized document could hold
    a source far past its budget; when the clock is reached the parse raises
    ``TimeoutError("time_budget_exceeded")`` exactly like a deadline-capped fetch.
    """
    jobs: list[RawJob] = []
    seen_links: set[str] = set()

    _scan_rendered_card_blocks(
        html=html,
        jobs=jobs,
        seen_links=seen_links,
        page_url=page_url,
        company=company,
        source_id=source_id,
        href_tokens=href_tokens,
        allow_any_anchor=allow_any_anchor,
        block_tags=block_tags,
        deadline_monotonic=deadline_monotonic,
    )
    if allow_any_anchor and not jobs:
        _scan_rendered_card_fallback_anchors(
            html=html,
            jobs=jobs,
            seen_links=seen_links,
            page_url=page_url,
            company=company,
            source_id=source_id,
            href_tokens=href_tokens,
            deadline_monotonic=deadline_monotonic,
        )
    return jobs


def _embedded_rendered_document_urls(html: str, page_url: str) -> list[str]:
    candidates = re.findall(r"(?is)fetch\(\s*['\"]([^'\"]+)['\"]", html or "")
    return list(dict.fromkeys(safe_page_urljoin(page_url, candidate) for candidate in candidates))


def _keka_api_urls(html: str, page_url: str) -> list[str]:
    match = re.search(
        r"(?is)(?:identifier\s*:\s*|embedjobs/|ats/documents/)(['\"]?)([0-9a-f-]{20,})(?:\1)",
        html or "",
    )
    if not match:
        return []
    identifier = match.group(2)
    base = safe_page_urljoin(page_url, "/careers/")
    return [safe_page_urljoin(base, f"api/embedjobs/default/active/{identifier}")]


def _keka_api_rows(
    payload: str,
    *,
    page_url: str,
    company: str,
    source_id: str,
) -> list[RawJob]:
    try:
        data = json.loads(payload)
    except (TypeError, ValueError):
        return []
    if not isinstance(data, list):
        return []
    rows: list[RawJob] = []
    for item in data:
        if not isinstance(item, dict):
            continue
        job_id = clean_text(item.get("id"))
        title = clean_text(item.get("title"))
        if not job_id or not title:
            continue
        locations = []
        for location in item.get("jobLocations") or []:
            if not isinstance(location, dict):
                continue
            city = clean_text(location.get("city") or location.get("name"))
            country = clean_text(location.get("country"))
            if city or country:
                locations.append({"city": city, "country": country})
        city = locations[0]["city"] if locations else ""
        rows.append(
            static_listing_job_row(
                source_id=source_id,
                link=safe_page_urljoin(page_url, f"careers/jobdetails/{job_id}"),
                title=title,
                company=company,
                city=city,
                locations=locations,
                location_summary=", ".join(
                    dict.fromkeys(item.get("city", "") for item in locations if item.get("city"))
                ),
            )
        )
    return rows


def run_rendered_cards_plugin(
    *,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
    pages: list[str],
    source_row: dict[str, Any],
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
        or "Unknown"
    )
    source_id = (source_row.get("id") or "").strip() or "rendered_cards"

    html = _fetch_rendered_card_listing_html(
        fetch_text=fetch_text,
        try_playwright=try_playwright,
        page_url=page_url,
        timeout_s=timeout_s,
        source_row=source_row,
    )
    if not html:
        return []

    rows = extract_rendered_card_jobs(
        html,
        page_url=page_url,
        company=company,
        source_id=source_id,
        allow_any_anchor=True,
    )
    if not rows:
        for embedded_url in _embedded_rendered_document_urls(html, page_url):
            try:
                embedded_html = fetch_text(embedded_url, timeout_s)
            except _EXPECTED_RENDERED_CARD_FETCH_EXCEPTIONS:
                continue
            rows = extract_rendered_card_jobs(
                embedded_html,
                page_url=page_url,
                company=company,
                source_id=source_id,
                allow_any_anchor=True,
            )
            if rows:
                html = embedded_html
                break
    if not rows:
        for api_url in _keka_api_urls(html, page_url):
            try:
                api_payload = fetch_text(api_url, timeout_s)
            except _EXPECTED_RENDERED_CARD_FETCH_EXCEPTIONS:
                continue
            rows = _keka_api_rows(
                api_payload,
                page_url=page_url,
                company=company,
                source_id=source_id,
            )
            if rows:
                break
    if not rows and callable(try_playwright):
        browser_html, _ = try_static_plugin_browser_fallback(
            try_playwright, page_url, max(3, min(timeout_s, 25))
        )
        if browser_html:
            html = browser_html
            rows = extract_rendered_card_jobs(
                html,
                page_url=page_url,
                company=company,
                source_id=source_id,
                allow_any_anchor=True,
            )

    if rows:
        source_row["_staticPluginMeta"] = _heuristics.build_static_plugin_meta(
            _heuristics.CLASSIFICATION_OK_WITH_JOBS,
            detail_fetch_required=False,
            detail_traversal_mode="listing_only",
        )
        source_name = clean_text(source_row.get("name")) or company
        for row in rows:
            if isinstance(row, dict):
                row.pop("_renderedCardMode", None)
            row["source"] = source_name
        return rows

    _record_rendered_card_empty_result(
        html=html,
        page_url=page_url,
        company=company,
        source_row=source_row,
    )
    return []
