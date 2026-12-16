"""Probe discovery candidates (validate, fetch, parse job count).

AI boundary owns: candidate validation, probe fetching, and provider/static job count parsing.
AI boundary implement in: this file for probe behavior; orchestration and runtime batching stay in orchestrator_probe/probe_runtime.
AI boundary search before contracts: source discovery orchestrator, jobs HTML parsers, provider configs, and probe tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused discovery probe tests.
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import sys
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from html import unescape
from typing import Any
from urllib.parse import parse_qsl, unquote, urljoin, urlparse
from xml.etree import ElementTree as ET

import httpx

from src.ashby_board_urls import ashby_source_api_url
from src.dover_board_urls import dover_jobs_api_url, dover_slug_api_url
from src.jobs.adapters.html_parsers import parse_jobpostings_from_html
from src.jobs.adapters.parsers.json_payloads import parse_greenhouse_jobs_payload
from src.jobs.adapters.parsers.personio import looks_like_personio_marketing_html
from src.jobs.adapters.parsers.provider_html import parse_jazzhr_jobs_html
from src.jobs.adapters.provider_structured_listing import (
    _fetch_workday_cxs_page,
    _workday_cxs_config,
)
from src.jobs.common.fetch import RATE_LIMIT_RETRY_FLOOR_S
from src.jobs.common.no_openings import contains_no_openings_marker, visible_text_from_html
from src.source_registry_probe_endpoint import with_probe_endpoint
from src.url_hosts import host_matches_domain_pattern, host_matches_subdomain

from .io_runtime import endpoint_url
from .web_search import (
    async_fetch_text_with_retry,
    fetch_text,
    fetch_text_with_retry,
)

# Optional Playwright fallback: (url, timeout_s) -> (html, error). Used only for static adapter.
TryPlaywrightFn = Callable[[str, int], tuple[str, str]]

_EXPECTED_PROBE_FETCH_EXCEPTIONS = (
    OSError,
    TimeoutError,
    RuntimeError,
    KeyError,
    ValueError,
    json.JSONDecodeError,
    ET.ParseError,
    httpx.HTTPError,
)

_STATIC_DETAIL_PATH_RE = re.compile(r"(?i)/(?:jobs?|positions?|openings?|vacanc(?:y|ies))/[^/?#]+")
_ELEVATO_DETAIL_PATH_RE = re.compile(r"(?i)/(?:[a-z]{2}/)?[^/?#]+,j,\d+(?:$|[/?#])")
_STATIC_LISTING_PATH_RE = re.compile(
    r"(?i)/(?:careers?|jobs?|positions?|openings?|vacanc(?:y|ies)|work-with-us|join-us)(?:/|$)"
)
_STATIC_RESULT_COUNT_RE = re.compile(
    r"(?i)\b(\d{1,5})\s+(?:results?\s+found|jobs?(?:\s+found)?|openings?|positions?|vacancies?)\b"
    r"|(\d{1,5})\s*개의\s*채용공고"
)
_STATIC_DETAIL_QUERY_KEYS = frozenset(
    {
        "gh_jid",
        "job",
        "jobid",
        "job_id",
        "jobno",
        "job_no",
        "jobposting",
        "job_posting",
        "openingid",
        "opening_id",
        "positionid",
        "position_id",
        "postingid",
        "posting_id",
        "requisitionid",
        "requisition_id",
    }
)
_HIDDEN_BLOCK_RE = re.compile(
    r"(?is)<(?P<tag>[a-z0-9]+)\b[^>]*"
    r"(?:hidden\b|aria-hidden\s*=\s*['\"]?true|display\s*:\s*none|visibility\s*:\s*hidden)"
    r"[^>]*>.*?</(?P=tag)>"
)

_GENERIC_APPLICATION_TOKENS = (
    "can't find",
    "cannot find",
    "general application",
    "open application",
    "submit your application",
    "spontaneous application",
    "speculative application",
    "talent community",
    "unsolicited application",
)

_BOARD_URL_HOST_SUFFIX_BY_ADAPTER = {
    "ashby": "ashbyhq.com",
    "jazzhr": ".applytojob.com",
}

# The head segment of a same-host link that announces itself as a postings area. Boards disagree on
# how they spell it: `/careers/<slug>`, `/career/<slug>`, `/job-listing/<slug>`,
# `/career_listing/<id>`, `/open_positions`, `/jobdetails`. Requiring the child to sit under the exact
# base path misses every board whose listing section is named differently from its landing page, or
# whose landing page is not a listing path at all (Jyamma's `/careersjyamma`).
_KEYWORD_HEADED_DETAIL_RE = re.compile(
    r"(?i)^(?:jobs?|careers?|positions?|openings?|vacanc(?:y|ies)|job[-_]details?|jobdetails?"
    r"|job-openings?|open[-_]positions?|job[-_]listings?|job[-_]listing|career[-_]listings?"
    r"|career[-_]listing)$"
)

# A section tab, a programme page, or a nav target rather than a posting. Matched against the *last*
# path segment, so `/careers/faq/` and `/careers/veterans` are refused while `/careers/vfx-artist/`
# and `/careers/239898-lead-writer` are not. This is the guard that keeps a keyword-headed head from
# turning every category page into a counted role.
_SECTION_SEGMENT_TOKENS = frozenset(
    {
        "about",
        "all",
        "all-openings",
        "all-openings-1",
        "benefits",
        "categories",
        "category",
        "commitment",
        "community",
        "contact",
        "culture",
        "early-careers",
        "faq",
        "faqs",
        "graduates",
        "internships",
        "job-category",
        "jobs",
        "life",
        "news",
        "open-application",
        "people",
        "positions",
        "press",
        "students",
        "teams",
        "veterans",
        "why-us",
    }
)


# A posting leaf is a hyphenated slug (`vfx-artist`, `senior-game-programmer`, `flconcept-azk86`).
# Counting hyphens is the wrong test -- `/careers/benefits-and-perks` has two of them -- so the leaf is
# split on hyphens and refused if *any* part is a section word. A single bare word is not a posting
# either: that is a section, and section pages are what this whole branch must not count.
def _looks_like_posting_leaf(segment: str) -> bool:
    lowered = segment.lower()
    if lowered in _SECTION_SEGMENT_TOKENS:
        return False
    if "-" not in lowered:
        return False
    if any(part in _SECTION_SEGMENT_TOKENS for part in lowered.split("-")):
        return False
    return len(lowered) >= 10


@dataclass(frozen=True)
class StaticProbeEvidence:
    count: int
    confidence: str
    reason: str
    sample_urls: tuple[str, ...] = ()


def _html_text(html: str) -> str:
    return visible_text_from_html(html)


def _visible_link_html(html: str) -> str:
    text = re.sub(r"(?is)<(script|style|template)\b.*?</\1\s*>", " ", str(html or ""))
    return _HIDDEN_BLOCK_RE.sub(" ", text)


def _anchor_links(html: str) -> list[tuple[str, str]]:
    anchors: list[tuple[str, str]] = []
    for match in re.finditer(r"(?is)<a\b(?P<attrs>[^>]*)>(?P<label>.*?)</a>", str(html or "")):
        attrs = match.group("attrs") or ""
        href_match = re.search(r'(?is)href=["\']([^"\']+)["\']', attrs)
        if not href_match:
            continue
        label = re.sub(r"(?is)<[^>]+>", " ", match.group("label") or "")
        label = " ".join(unescape(label).split()).strip().lower()
        anchors.append((href_match.group(1), label))
    return anchors


def _is_generic_application_link(label: str, parsed_path: str) -> bool:
    text = f"{label} {parsed_path}".lower()
    return any(token in text for token in _GENERIC_APPLICATION_TOKENS)


_SLUG_LIKE_SEGMENT = re.compile(r"^[a-z0-9]*[a-z][a-z0-9]*(?:[-_][a-z0-9]+)+$", re.I)


def _listing_path_variants(base_path: str) -> tuple[str, ...]:
    """The listing path plus its singular/plural sibling.

    A board's landing page and its listing section are routinely `/careers` and `/career/...` (or the
    reverse). Requiring the child to sit under the exact base path silently dropped every role on
    Bandai Namco Malaysia's `/career/<slug>` while the base is `/careers` -- 20 real openings.
    """
    variants = [base_path]
    if base_path.endswith("s") and len(base_path) > 1:
        variants.append(base_path[:-1])
    else:
        variants.append(f"{base_path}s")
    return tuple(variants)


def _is_same_listing_detail_link(base_url: str, absolute_url: str, label: str) -> bool:
    base = urlparse(base_url or "")
    parsed = urlparse(absolute_url or "")
    if (parsed.scheme, parsed.netloc) != (base.scheme, base.netloc):
        return False
    base_path = (base.path or "/").rstrip("/")
    for suffix in ("/index.html", "/index.htm"):
        if base_path.lower().endswith(suffix):
            base_path = base_path[: -len(suffix)].rstrip("/") or "/"
            break
    parsed_path = (parsed.path or "/").rstrip("/")
    if not base_path or base_path == "/" or not _STATIC_LISTING_PATH_RE.search(base_path):
        return False
    detail_segment = ""
    for variant in _listing_path_variants(base_path):
        if parsed_path.startswith(f"{variant}/"):
            detail_segment = parsed_path[len(variant) + 1 :].strip("/").split("/", 1)[0]
            break
    if not detail_segment or len(detail_segment) < 4:
        return False
    # A multi-word label is the strong signal. A single-token label still qualifies when the detail
    # segment is itself slug-like, because plenty of boards render the slug as the link text and some
    # emit a zero-width space that `str.split()` cannot see (buffalobuffalo.ca/careers/<slug>).
    if len(str(label or "").split()) >= 2:
        return True
    return bool(_SLUG_LIKE_SEGMENT.match(detail_segment))


def _is_keyword_headed_detail_link(absolute_url: str, label: str) -> bool:
    """A same-host posting under a keyword-headed section the base path does not name.

    The sibling rule above requires the child to sit under the board's own base path, which misses two
    very common shapes. Either the landing page is not a listing path at all -- Jyamma Games serves its
    master list at `/careersjyamma`, so the base check bails before a single link is examined, and the
    probe reports `no_jobs` at `confidence=high` on a page carrying four real roles -- or the listing
    section is spelled differently from the landing page, as with `/join-us` boards whose roles live
    under `/career/<slug>`.

    The head must be a postings keyword, including the compound spellings boards actually use
    (`job-listing`, `career_listing`, `open_positions`, `jobdetails`). The last segment must then look
    like a posting rather than a section: a long multi-hyphen slug, or a multi-word label that is not
    itself a section word. That second test is the whole safety of this branch -- without it every
    `/careers/faq/`, `/careers/veterans/` and `/careers/job-category/<dept>/` on the internet counts as
    a role, which is how a category page ends up reported as an opening.
    """
    parsed = urlparse(absolute_url or "")
    # A generic-application link is never a posting, whatever its path looks like. Checked before the
    # shape tests because a slug like `speculative-application-2026` is otherwise a perfect posting
    # shape, and `/careers/open-application` is a real 200 on at least one board.
    if _is_generic_application_link(label, parsed.path):
        return False
    segments = [s for s in (parsed.path or "").split("/") if s]
    if len(segments) < 2:
        return False
    head, last = segments[0], segments[-1]
    if not _KEYWORD_HEADED_DETAIL_RE.match(unquote(head)):
        return False
    # A category path is a department index, not a role: `/careers/all-openings/job-category/<dept>/`
    # is three segments deep and the one above the leaf is the giveaway. Without this the multi-word
    # label rescue below admits every department on a board that uses that shape.
    if len(segments) >= 3 and unquote(segments[-2]).lower() in _SECTION_SEGMENT_TOKENS:
        return False

    decoded_last = unquote(last).lower()
    if decoded_last in _SECTION_SEGMENT_TOKENS:
        return False
    # A trailing extension is an asset or a document, never a posting page.
    if re.search(r"\.(?:pdf|png|jpe?g|gif|svg|css|js|html?|php|docx?|xlsx?)$", decoded_last, re.I):
        return False
    # Template seams render as literal source; the fetched page is not a posting.
    if any(token in decoded_last for token in ("<?", "${", "{{", "%7b")):
        return False
    if _looks_like_posting_leaf(decoded_last):
        return True
    # A multi-word label rescues a slug this branch cannot read (an opaque id such as `/careers/34124/`,
    # whose own link text is "1 position available"), but only when the label is not a section word.
    words = str(label or "").split()
    if len(words) >= 2 and not _is_generic_application_link(label, parsed.path):
        return not all(word.lower().strip(".,:;()") in _SECTION_SEGMENT_TOKENS for word in words)
    return False


def _normalized_listing_path(url: str) -> str:
    parsed = urlparse(url or "")
    path = (parsed.path or "/").rstrip("/") or "/"
    for suffix in ("/index.html", "/index.htm"):
        if path.lower().endswith(suffix):
            return path[: -len(suffix)].rstrip("/") or "/"
    return path


def _is_same_listing_query_detail_link(base_url: str, absolute_url: str, label: str) -> bool:
    base = urlparse(base_url or "")
    parsed = urlparse(absolute_url or "")
    if (parsed.scheme, parsed.netloc) != (base.scheme, base.netloc):
        return False
    if _normalized_listing_path(base_url) != _normalized_listing_path(absolute_url):
        return False
    if not _STATIC_LISTING_PATH_RE.search(_normalized_listing_path(base_url)):
        return False
    if len(str(label or "").split()) < 2:
        return False
    query_keys = {key.strip().lower().replace("-", "_") for key, _value in parse_qsl(parsed.query)}
    if not query_keys:
        return False
    return bool(query_keys & _STATIC_DETAIL_QUERY_KEYS)


def _is_elevato_detail_link(absolute_url: str) -> bool:
    parsed = urlparse(absolute_url or "")
    host = (parsed.hostname or "").lower()
    if host != "elevato.net" and not host.endswith(".elevato.net"):
        return False
    return bool(_ELEVATO_DETAIL_PATH_RE.search(unquote(parsed.path or "")))


def _static_result_count(text: str, base_url: str) -> int:
    if not _STATIC_LISTING_PATH_RE.search(_normalized_listing_path(base_url)):
        return 0
    page_text = _html_text(text)
    for match in _STATIC_RESULT_COUNT_RE.finditer(page_text):
        raw = next((group for group in match.groups() if group), "")
        try:
            value = int(raw)
        except ValueError:
            continue
        if value > 0:
            return value
    return 0


def _static_detail_links(text: str, base_url: str) -> tuple[str, ...]:
    links = _anchor_links(_visible_link_html(text))
    base = urlparse(base_url or "")
    base_page = (base.scheme, base.netloc, base.path.rstrip("/") or "/")
    seen: set[str] = set()
    for raw, label in links:
        value = str(raw or "").strip()
        if (
            not value
            or value.startswith("#")
            or value.startswith("mailto:")
            or value.startswith("javascript:")
            or value.startswith("data:")
        ):
            continue
        absolute = urljoin(base_url, value) if base_url else value
        parsed = urlparse(absolute)
        if parsed.scheme not in {"http", "https", ""}:
            # Inline-asset URIs (data:, blob:, tel:, ...) are page content, not
            # detail links. The CarX Technologies 2026-09-07 contamination
            # traced to a 6.5 MB data:image href whose base64 path noise
            # matched _STATIC_DETAIL_PATH_RE; a data: URI must never enter
            # detail samples or registry pages. The empty scheme is a relative
            # link with no base_url to resolve against (test/probe-less paths)
            # and must keep flowing; urljoin in the absolute case always
            # produces http(s) here.
            continue
        page = (parsed.scheme, parsed.netloc, parsed.path.rstrip("/") or "/")
        same_listing_query_detail = _is_same_listing_query_detail_link(base_url, absolute, label)
        if page == base_page and not same_listing_query_detail:
            continue
        if _is_generic_application_link(label, parsed.path):
            continue
        if (
            not _STATIC_DETAIL_PATH_RE.search(parsed.path)
            and not _is_elevato_detail_link(absolute)
            and not _is_same_listing_detail_link(base_url, absolute, label)
            and not _is_keyword_headed_detail_link(absolute, label)
            and not same_listing_query_detail
        ):
            continue
        normalized = absolute.split("#", 1)[0]
        if normalized in seen:
            continue
        seen.add(normalized)
    return tuple(sorted(seen))


def static_probe_evidence(text: str, base_url: str) -> StaticProbeEvidence:
    detail_links = _static_detail_links(text, base_url)
    result_count = _static_result_count(text, base_url)
    if detail_links:
        count = max(len(detail_links), result_count)
        return StaticProbeEvidence(
            count=count,
            confidence="high",
            reason="result_count_label" if result_count > len(detail_links) else "detail_links",
            sample_urls=detail_links[:5],
        )
    if result_count:
        return StaticProbeEvidence(
            count=result_count,
            confidence="high",
            reason="result_count_label",
        )

    no_openings = contains_no_openings_marker(text)
    jobs = parse_jobpostings_from_html(
        text,
        base_url=base_url,
        fallback_source_id_prefix="static-probe",
    )
    if jobs:
        sample_urls = tuple(
            str(job.get("jobLink") or "").strip()
            for job in jobs[:5]
            if str(job.get("jobLink") or "").strip()
        )
        return StaticProbeEvidence(
            count=0,
            confidence="weak",
            reason="no_openings_overrides_jsonld" if no_openings else "jsonld_only",
            sample_urls=sample_urls,
        )
    if no_openings:
        return StaticProbeEvidence(count=0, confidence="high", reason="no_openings")
    return StaticProbeEvidence(count=0, confidence="high", reason="no_jobs")


def _static_probe_count(text: str, base_url: str) -> int:
    return static_probe_evidence(text, base_url).count


def _apply_static_probe_evidence(candidate: dict[str, Any], evidence: StaticProbeEvidence) -> None:
    candidate["lastProbeCountReason"] = evidence.reason
    candidate["lastProbeCountConfidence"] = evidence.confidence
    candidate["lastReliableJobsFound"] = int(evidence.count if evidence.confidence == "high" else 0)
    if evidence.sample_urls:
        candidate["lastProbeSampleUrls"] = list(evidence.sample_urls)
    if evidence.confidence != "high":
        candidate["lastProbeWeakSignal"] = True
        candidate["weakSignal"] = True


def is_playwright_fallback_error(error: str) -> bool:
    """True if the probe failure is worth retrying with a browser (403, timeout, challenge)."""
    if not error:
        return False
    lower = str(error).lower()
    if "403" in lower or "http error 403" in lower:
        return True
    if "timed out" in lower or "timeout" in lower:
        return True
    challenge_tokens = (
        "challenge",
        "cloudflare",
        "just a moment",
        "enable javascript",
        "captcha",
    )
    return any(tok in lower for tok in challenge_tokens)


def _is_playwright_fallback_error(error: str) -> bool:
    return is_playwright_fallback_error(error)


def _is_valid_identity_token(token: str) -> bool:
    value = str(token or "").strip()
    # Real tenants can be two characters (Workable `8i`, Greenhouse `2k`); still
    # reject one-character and all-digit tokens, which only look like ids.
    return bool(
        len(value) >= 2 and re.match(r"^[A-Za-z0-9][A-Za-z0-9_-]*$", value) and not value.isdigit()
    )


PROBE_TIMEOUT_RETRY_ENV = "BALUFFO_PROBE_TIMEOUT_RETRY"
# A probe URL that fails by **timing out** earns ONE retry here, not the shared ladder's two.
# Measured across the audit's own 2,935-candidate population, four arms: a second attempt rescued
# 2 boards (both at `static` listing pages, and both real), a third attempt rescued 0 of the 5 it
# was given -- while the third attempt is exactly what sets a probe batch's clock, because a
# timeout costs a whole request budget (`3 x timeout_s` plus backoff = 21.6 s at `timeout_s=6`).
# Failures that cost milliseconds (429, 5xx, a reset) keep the full ladder.
#
# `legacy` restores the shared ladder, so the A/B can price this cut in one process. Read as a
# module global at call time, like the other measurement switches.
LEGACY_PROBE_TIMEOUT_ATTEMPTS = (
    os.environ.get(PROBE_TIMEOUT_RETRY_ENV, "").strip().lower() == "legacy"
)
_PROBE_TIMEOUT_ATTEMPTS = 2


def probe_timeout_attempts() -> int | None:
    """Total attempts a timed-out probe URL earns; None = the shared ladder (control arm)."""
    return None if LEGACY_PROBE_TIMEOUT_ATTEMPTS else _PROBE_TIMEOUT_ATTEMPTS


# The provider keys every probe URL of a candidate is built from: the board-page fallback reads
# `slug` (Greenhouse), `account` (Lever, Workable) and `company_id` (SmartRecruiters), and the
# subdomain fallbacks read the host label that `subdomain` names.
_PROVIDER_IDENTITY_KEYS = ("slug", "account", "company_id", "subdomain")

# Providers whose own listing endpoint answers authoritatively for the board it names: a 404/410
# from `boards-api.greenhouse.io/v1/boards/<slug>/jobs` or `api.lever.co/v0/postings/<account>`
# says that board does not exist, and the sibling URL `_fallback_probe_url` builds from the same
# slug/account addresses that same board. Measured across 244 real audit candidates: 152 sibling
# requests followed such a 404, and every one of them answered 404 (or timed out) as well -- no
# board was rescued, and 39% of the phase's requests were spent restating a known answer.
#
# Workable is deliberately not on this list, and a measured counterexample is why: its widget API
# answers 404 for `abhitechgames` while `apply.workable.com/abhitechgames` serves that board
# (verified directly, and the one live case where a sibling request changed a verdict). An
# adapter joins this set only on that evidence; trying the sibling stays the default.
_AUTHORITATIVE_BOARD_ENDPOINTS = frozenset({"greenhouse", "lever"})

# A provider's own listing API answers "this board does not exist" with 404 and 410 for one taken
# down. Nothing else in the failure family means that: a timeout, a 403 or a 5xx says the URL could
# not be read, not that the identifier is unknown -- and those keep the sibling request.
_DEFINITIVE_NOT_FOUND_CODES = frozenset({404, 410})

_HTTP_STATUS_RES = (
    re.compile(r"\bHTTP Error (\d{3})\b"),  # urllib.error.HTTPError
    re.compile(r"\b(?:Client|Server) error '(\d{3})"),  # httpx.HTTPStatusError
    re.compile(r"\bHTTP (\d{3})\b"),
)


def parse_probe_status(text: str) -> int | None:
    """The HTTP status a probe failure's text names, or None when it names none.

    Public because a probe result outlives its exception: the audit's durable known-dead memo reads
    statuses back from the rejection text it stored, and must classify them by the same rule this
    module uses live.
    """
    for pattern in _HTTP_STATUS_RES:
        match = pattern.search(str(text or ""))
        if match:
            return int(match.group(1))
    return None


def probe_http_status(exc: BaseException) -> int | None:
    """The HTTP status behind a probe failure, from whichever client raised it."""
    response = getattr(exc, "response", None)
    status = getattr(response, "status_code", None)
    if isinstance(status, int):
        return status
    code = getattr(exc, "code", None)
    if isinstance(code, int):
        return code
    return parse_probe_status(str(exc))


def is_definitive_not_found(exc: BaseException) -> bool:
    """True when the board identifier itself does not exist (404/410), not merely unreadable."""
    return probe_http_status(exc) in _DEFINITIVE_NOT_FOUND_CODES


def _provider_identity_token(candidate: Mapping[str, Any] | None) -> str:
    """The candidate's own provider key, as the fallback builders read it."""
    if not isinstance(candidate, Mapping):
        return ""
    for key in _PROVIDER_IDENTITY_KEYS:
        token = str(candidate.get(key) or "").strip()
        if token:
            return token
    return ""


def _settles_the_board(exc: BaseException, *, adapter: str, probe_url: str, token: str) -> bool:
    """True when this failure answers for every remaining probe URL of the same board.

    Only the adapters in `_AUTHORITATIVE_BOARD_ENDPOINTS` answer that way, only for 404/410, and
    only from a URL carrying the candidate's own provider key -- the sibling URL is built from
    that key (`_fallback_probe_url` reads `slug`/`account`/`company_id`, `_subdomain_candidate`
    reads the host label), so it addresses the same board and can only restate the answer.
    """
    return (
        adapter in _AUTHORITATIVE_BOARD_ENDPOINTS
        and is_definitive_not_found(exc)
        and bool(token)
        and token.lower() in str(probe_url or "").lower()
    )


# Personio operates two domains and a board is real on either. The feed format and the
# runtime's parser are identical across them.
_PERSONIO_HOST_SUFFIXES = ("jobs.personio.de", "jobs.personio.com")


def validate_candidate_for_probe(candidate: dict[str, Any]) -> tuple[bool, str]:
    adapter = str(candidate.get("adapter") or "").strip().lower()
    if adapter in {"lever", "workable"}:
        token = str(candidate.get("account") or "").strip()
        return (
            _is_valid_identity_token(token),
            "" if _is_valid_identity_token(token) else "invalid account token",
        )
    if adapter == "greenhouse":
        slug = str(candidate.get("slug") or "").strip()
        return (
            _is_valid_identity_token(slug),
            "" if _is_valid_identity_token(slug) else "invalid board slug",
        )
    if adapter == "smartrecruiters":
        company_id = str(candidate.get("company_id") or "").strip()
        valid = len(company_id) >= 3 and bool(re.search(r"[A-Za-z]", company_id))
        return (valid, "" if valid else "invalid company identifier")
    if adapter == "personio":
        host = (urlparse(str(candidate.get("feed_url") or "")).hostname or "").lower()
        # Personio serves both `jobs.personio.de` and `jobs.personio.com`, and a board on
        # either serves the same `<workzag-jobs>` feed the runtime's parser reads. Accepting
        # only `.de` rejected every `.com` board as an invalid host, which cost all nine of
        # them: altagramgroup, aesir, weltenbauer, nitrado, bigpoint, gvc2u, traviangames,
        # remotecontrol and unitedgames all parsed a real feed and registered zero of nine.
        valid = any(host_matches_subdomain(host, suffix) for suffix in _PERSONIO_HOST_SUFFIXES)
        return (valid, "" if valid else "invalid personio host")
    if adapter == "teamtailor":
        parsed = urlparse(str(candidate.get("listing_url") or "").strip())
        host = (parsed.hostname or "").lower()
        path = (parsed.path or "").lower()
        valid = host_matches_subdomain(host, "teamtailor.com") or path.startswith("/jobs")
        return (valid, "" if valid else "invalid teamtailor host")
    if adapter in _BOARD_URL_HOST_SUFFIX_BY_ADAPTER:
        suffix = _BOARD_URL_HOST_SUFFIX_BY_ADAPTER[adapter]
        host = (urlparse(str(candidate.get("board_url") or "").strip()).hostname or "").lower()
        valid = host_matches_domain_pattern(host, suffix)
        return (valid, "" if valid else f"invalid {adapter} host")
    if adapter == "recruitee":
        host = (urlparse(str(candidate.get("api_url") or "").strip()).hostname or "").lower()
        return (
            host_matches_subdomain(host, "recruitee.com"),
            "" if host_matches_subdomain(host, "recruitee.com") else "invalid recruitee host",
        )
    if adapter == "pinpoint":
        host = (urlparse(str(candidate.get("api_url") or "").strip()).hostname or "").lower()
        return (
            host_matches_subdomain(host, "pinpointhq.com"),
            "" if host_matches_subdomain(host, "pinpointhq.com") else "invalid pinpoint host",
        )
    if adapter == "static":
        listing = str(candidate.get("listing_url") or "").strip()
        pages = candidate.get("pages")
        valid = bool(listing) or bool(
            isinstance(pages, list) and any(str(item or "").strip() for item in pages)
        )
        return (valid, "" if valid else "invalid static source")
    return True, ""


def fallback_probe_urls(candidate: dict[str, Any]) -> list[str]:
    adapter = str(candidate.get("adapter") or "").strip().lower()
    url = _fallback_probe_url(candidate, adapter)
    return [url] if url else []


def _fallback_probe_url(candidate: dict[str, Any], adapter: str) -> str:
    if adapter == "ashby":
        # The board page is client-rendered and serves no `/job/` anchors, so
        # counting them reads a live board as empty -- which is how Voodoo's board
        # was quarantined as `zero_jobs` three times while serving 122 jobs. The
        # posting API is the data the page renders from.
        return ashby_source_api_url(candidate)
    if adapter == "dover":
        # Same shape as Ashby, and the same failure it caused: the Dover board page is
        # client-rendered, so an anchor count reads a live board as empty. `api_url` on
        # a Dover row is the *slug* endpoint (the first of the fetch adapter's two
        # requests), which returns the client record and no postings at all -- probing
        # it would read every board as zero just as surely. The probe has to skip to the
        # jobs endpoint, which is where the rows are.
        return _dover_jobs_probe_url(candidate)
    if adapter in {"greenhouse", "lever", "smartrecruiters", "workable"}:
        return _provider_homepage_probe_url(candidate, adapter)
    if adapter in {"recruitee", "pinpoint"}:
        return _host_probe_url(str(candidate.get("api_url") or ""))
    if adapter == "personio":
        return _host_probe_url(str(candidate.get("feed_url") or ""))
    return ""


def _provider_homepage_probe_url(candidate: dict[str, Any], adapter: str) -> str:
    if adapter == "greenhouse":
        slug = str(candidate.get("slug") or "").strip()
        return f"https://boards.greenhouse.io/{slug}" if slug else ""
    if adapter == "smartrecruiters":
        company_id = str(candidate.get("company_id") or "").strip()
        return f"https://jobs.smartrecruiters.com/{company_id}" if company_id else ""
    account = str(candidate.get("account") or "").strip()
    if not account:
        return ""
    if adapter == "lever":
        return f"https://jobs.lever.co/{account}"
    if adapter == "workable":
        return f"https://apply.workable.com/{account}"
    return ""


def _host_probe_url(raw_url: str) -> str:
    host = (urlparse(str(raw_url or "")).netloc or "").strip()
    return f"https://{host}/" if host else ""


def _json_count(text: str, key: str | None = None) -> int:
    payload = json.loads(text)
    if key is None:
        return len(payload) if isinstance(payload, list) else 0
    return len(payload.get(key, [])) if isinstance(payload, dict) else 0


def _html_link_count(text: str, pattern: str) -> int:
    return len(set(re.findall(pattern, text)))


def _json_or_html_count(text: str, *, json_key: str | None, html_pattern: str) -> int:
    if text.strip().startswith("{"):
        return _json_count(text, json_key)
    return _html_link_count(text, html_pattern)


def _parse_provider_probe_count(adapter: str, text: str) -> int | None:
    if adapter == "smartrecruiters" and text.strip().startswith("{"):
        payload = json.loads(text)
        if isinstance(payload, dict):
            total = payload.get("totalFound")
            if isinstance(total, int):
                return max(0, total)
    if adapter == "greenhouse" and text.strip().startswith("{"):
        payload = json.loads(text)
        if isinstance(payload, dict):
            return len(parse_greenhouse_jobs_payload(payload, ""))
    provider_specs = {
        "lever": (None, r'(?is)href=["\'][^"\']+/jobs/[^"\']+["\']'),
        "greenhouse": ("jobs", r'(?is)href=["\'][^"\']+/jobs/\d+[^"\']*["\']'),
        "smartrecruiters": ("content", r'(?is)href=["\'][^"\']+/job/[^"\']+["\']'),
        "workable": ("jobs", r'(?is)href=["\'][^"\']+/j/[^"\']+["\']'),
        "recruitee": ("offers", r'(?is)href=["\'][^"\']+/o/[^"\']+["\']'),
        "pinpoint": ("data", r'(?is)href=["\'][^"\']+/postings/[^"\']+["\']'),
        # Ashby and Breezy were missing here, so a board whose api_url returns JSON
        # fell through to an anchor-counting branch that only ever matches HTML. The
        # effect was that every Ashby board probed as zero jobs and sat in pending
        # forever despite its API returning 21-36 rows: measured across the curated
        # set, Ashby landed 0 of 39 boards while Greenhouse and Lever, which were
        # listed, landed 40 of 44 and 20 of 22.
        #
        # Ashby's API returns {"jobs": [...]}; Breezy's /json returns a bare array.
        "ashby": ("jobs", r'(?is)href=["\'][^"\']+/job/[^"\']+["\']'),
        "breezy": (None, r'(?is)href=["\'][^"\']+/j/[^"\']+["\']'),
    }
    spec = provider_specs.get(adapter)
    if spec is None:
        return None
    json_key, html_pattern = spec
    if adapter == "lever":
        return _json_count(text, "data") if text.strip().startswith("{") else _json_count(text)
    if adapter == "breezy":
        # Breezy returns a top-level array, so there is no envelope key to read.
        return _json_count(text, None)
    return _json_or_html_count(text, json_key=json_key, html_pattern=html_pattern)


def _personio_probe_count(text: str, _base_url: str) -> int:
    if looks_like_personio_marketing_html(text):
        # Dead board slugs serve Personio's marketing page instead of the
        # XML feed; report the real story instead of a raw expat offset
        # from deep inside minified page CSS, and keep the failure
        # distinct from a genuinely empty board.
        raise ValueError("personio feed redirected to marketing site")
    if text.lstrip().startswith("<"):
        try:
            return len(ET.fromstring(text).findall(".//position"))
        except ET.ParseError as exc:
            raise ValueError(f"invalid personio XML: {exc}") from exc
    return 0


def _bamboohr_payload_count(text: str) -> int | None:
    """Openings from a BambooHR ``/careers/list`` JSON body, or None when it is not one."""
    if not text.lstrip().startswith("{"):
        return None
    try:
        payload = json.loads(text)
    except ValueError:
        return 0
    if not isinstance(payload, dict):
        return 0
    result = payload.get("result")
    if isinstance(result, list):
        return len(result)
    meta = payload.get("meta")
    total = meta.get("totalCount") if isinstance(meta, dict) else None
    if isinstance(total, int):
        return max(0, total)
    return 0


def _bamboohr_probe_count(text: str, _base_url: str) -> int:
    # BambooHR's public listing is a GET to /careers/list returning
    # {"meta": {"totalCount": N}, "result": [...]}. The /careers page itself is a
    # single-anchor JavaScript shell, which is why these boards read as empty and
    # why an earlier branch counted anchors.
    counted = _bamboohr_payload_count(text)
    if counted is not None:
        return counted
    return _html_link_count(text, r'(?is)href=["\'][^"\']+/careers/\d+[^"\']*["\']')


def _rendered_only_probe_count(text: str, _base_url: str) -> int:
    # Workday and Oracle HCM both render through JavaScript and expose no GET-accessible
    # listing. Counted as zero rather than refusing: refusing meant these boards were
    # reported as probe failures (68 of 71 recorded) instead of as undecided, which is the
    # distinction the zero-yield quarantine exists to preserve.
    #
    # Workday's real count needs the CXS POST behind a certifi-anchored context, which
    # `provider_structured_listing` implements and `structured_api_probe_count` reuses.
    # Until the probe is wired to that, zero is correct and non-blocking.
    return 0


def _ashby_probe_count(text: str, _base_url: str) -> int:
    return len(set(re.findall(r'(?is)<a[^>]+href=["\']([^"\']+/job/[^"\']+)["\']', text)))


def _dover_probe_count(text: str, _base_url: str) -> int:
    """Rows on a Dover board, counted from the careers-page jobs payload.

    The board page itself is client-rendered and carries no anchors, so the probe has
    to read the same API the fetch adapter reads. That API is two requests, but only
    the second one is countable: this counter therefore only ever sees the jobs
    payload, and ``_fallback_probe_url`` is what aims the probe at it.
    """
    if not text.strip().startswith("{"):
        return 0
    try:
        payload = json.loads(text)
    except ValueError:
        return 0
    if not isinstance(payload, dict):
        return len(payload) if isinstance(payload, list) else 0
    total = payload.get("count")
    if isinstance(total, int):
        return max(0, total)
    results = payload.get("results")
    return len(results) if isinstance(results, list) else 0


def _teamtailor_probe_count(text: str, base_url: str) -> int:
    link_count = len(set(re.findall(r'(?is)<a[^>]+href=["\']([^"\']+/jobs/[^"\']+)["\']', text)))
    return max(link_count, _static_result_count(text, base_url))


def _jazzhr_probe_count(text: str, base_url: str) -> int:
    return len(parse_jazzhr_jobs_html(text, base_url))


# One counter per adapter, so adding a vendor is a table entry rather than another branch in
# one function. `parse_probe_count` reached 17, and every branch in it had to be found by
# running discovery rather than by reading it -- six defects came out of this function.
_PROBE_COUNTERS: dict[str, Callable[[str, str], int]] = {
    "personio": _personio_probe_count,
    "ashby": _ashby_probe_count,
    "dover": _dover_probe_count,
    "teamtailor": _teamtailor_probe_count,
    "jazzhr": _jazzhr_probe_count,
    "bamboohr": _bamboohr_probe_count,
    "workday": _rendered_only_probe_count,
    "oracle_hcm": _rendered_only_probe_count,
    "static": _static_probe_count,
}


def parse_probe_count(adapter: str, text: str, *, base_url: str = "") -> int:
    provider_count = _parse_provider_probe_count(adapter, text)
    if provider_count is not None:
        return provider_count
    counter = _PROBE_COUNTERS.get(adapter)
    if counter is None:
        raise ValueError(f"unsupported adapter: {adapter}")
    return counter(text, base_url)


def _probe_urls(candidate: dict[str, Any]) -> list[str]:
    return [endpoint_url(candidate), *fallback_probe_urls(candidate)]


def probe_row_timeout_units(candidate: dict[str, Any] | None, timeout_s: int) -> int:
    """Upper bound, in units of `timeout_s`, a single candidate may consume while probing.

    1 = a single fetch of `timeout_s`, which is what every deadline formula currently assumes.
    >1 means legitimate multi-request work — fallback URLs, per-URL timeout retries, and the
    Workday structured POST with its retries + backoff — that a deadline sized for a single request
    would falsely truncate. It is a ceiling (never truncates valid work), not a measured sum, and it
    is bounded so a pathological row cannot inflate it without bound.

    The bound is intentionally adapter-known rather than counted from a live fetch, so the deadline
    can be computed before any request starts.
    """
    if not isinstance(candidate, dict):
        return 1
    adapter = str(candidate.get("adapter") or "").strip().lower()
    listing = str(candidate.get("listing_url") or candidate.get("careersUrl") or "").strip()
    if adapter == "workday" and listing:
        # The structured POST (`structured_api_probe_count`) fires first; when it returns, the
        # probe is _that_ one POST with `retries=2` and `backoff_s=1.0`. The shared 429 policy
        # waits its floor (8 s, then 16 s) when the server states no delay, on top of the shared
        # timeout retry — up to 4 attempts at `max(5, timeout_s)` each. Express the whole budget
        # in `timeout_s` units as a ceiling.
        step = max(5, int(timeout_s))
        wait_s = RATE_LIMIT_RETRY_FLOOR_S * (1 + 2)
        units = (4 * step + wait_s) / timeout_s
        return max(1, int(units) + 1)
    # Ordinary adapter: tries each URL in `_probe_urls` in turn; a timed-out URL earns
    # `probe_timeout_attempts()` attempts (2 default, the shared ladder otherwise), never fewer than
    # one, so each URL can consume up to `attempts * timeout_s`. Actually the retry only fires on
    # timeout, so some rows use 1 — but the deadline must not truncate the ones that fully retry.
    attempts = probe_timeout_attempts() or 3  # 2 default, 3 for the legacy shared ladder
    return max(1, len(_probe_urls(candidate)) * attempts)


def _dover_jobs_probe_url(candidate: Mapping[str, Any]) -> str:
    """The jobs URL for a Dover row that only carries its slug endpoint.

    ``api_url`` is the slug endpoint on every Dover row this repo writes, so the
    probe cannot GET it: it answers with the client record, not the postings.
    Resolving the client id is what :func:`_dover_structured_probe_count` does.
    Returns empty when the row names no board at all.
    """
    return dover_slug_api_url(
        candidate.get("board_url")
        or candidate.get("api_url")
        or candidate.get("careersUrl")
        or candidate.get("listing_url")
    )


def _dover_structured_probe_count(candidate: Mapping[str, Any], *, timeout_s: int) -> int | None:
    """Count a Dover board through its two-request API, or ``None`` to fall through.

    A Dover board cannot be counted by a single GET: the board page is
    client-rendered, and the row's own ``api_url`` is the *slug* endpoint, which
    returns the client record and zero postings. Reading it as the listing is the
    Ashby mistake in a new costume -- every board probes as zero and is quarantined
    while it is serving jobs.

    ``None`` on any failure, so the caller falls through to the ordinary probe and
    the board is undecided rather than falsely empty.
    """
    slug_url = _dover_jobs_probe_url(candidate)
    if not slug_url:
        return None
    client_id = ""
    try:
        slug_text = fetch_text_with_retry(slug_url, timeout_s, adapter="dover")
    except Exception:
        return None
    try:
        slug_payload = json.loads(slug_text)
    except ValueError:
        return None
    if isinstance(slug_payload, Mapping):
        client_id = str(slug_payload.get("id") or "").strip()
    if not client_id:
        return None
    jobs_url = dover_jobs_api_url(client_id)
    if not jobs_url:
        return None
    try:
        jobs_text = fetch_text_with_retry(jobs_url, timeout_s, adapter="dover")
    except Exception:
        return None
    return _dover_probe_count(jobs_text, jobs_url)


def structured_api_probe_count(
    candidate: Mapping[str, Any] | None, *, timeout_s: int
) -> int | None:
    """Count openings from a vendor listing that a plain GET cannot reach.

    Workday is the case that matters. Its CXS endpoint is a **POST** to
    ``/wday/cxs/<tenant>/<site>/jobs`` behind a certifi-anchored TLS context, because
    the OS cert store poisons chain building for ``*.myworkdayjobs.com``. A GET hits
    an SPA redirect stub, so the board probes as zero no matter what URL it carries.
    The runtime already implements the POST in
    :mod:`src.jobs.adapters.provider_structured_listing`, and this reuses it rather
    than writing a second copy of a rule that is easy to get subtly wrong.

    Measured on the curated set: Workday holds 1,065 openings across 17 boards, the
    largest single undelivered block, and every one of them probed as zero.

    Returns ``None`` when the adapter has no such path, when the board lacks a
    listing URL, or when the fetch fails -- so the caller falls through to the
    ordinary HTML/JSON probe rather than reporting a failure. A genuine zero from the
    API is returned as ``0`` and handled by the zero-yield quarantine.
    """
    if not isinstance(candidate, Mapping):
        return None
    if str(candidate.get("adapter") or "") == "dover":
        return _dover_structured_probe_count(candidate, timeout_s=timeout_s)
    if str(candidate.get("adapter") or "") != "workday":
        return None
    listing = str(candidate.get("listing_url") or candidate.get("careersUrl") or "").strip()
    if not listing:
        return None
    endpoint, _site, _search = _workday_cxs_config(listing)
    if not endpoint:
        return None
    try:
        payload = _fetch_workday_cxs_page(
            endpoint=endpoint,
            payload={"appliedFacets": {}, "limit": 20, "offset": 0, "searchText": ""},
            timeout_s=max(5, int(timeout_s)),
            retries=2,
            backoff_s=1.0,
        )
    except Exception:
        # Fall through to the generic probe. The board is undecided, not empty, and
        # the zero-yield quarantine will retire it if it keeps yielding nothing.
        return None
    total = payload.get("total") if isinstance(payload, Mapping) else None
    if isinstance(total, int):
        return max(0, total)
    postings = payload.get("jobPostings") if isinstance(payload, Mapping) else None
    return len(postings) if isinstance(postings, list) else None


def _probe_fetch_urls(
    probe_urls: list[str],
    *,
    adapter: str,
    timeout_s: int,
    fetcher: Callable[[str, int], str],
    candidate: dict[str, Any] | None = None,
) -> tuple[bool, int, str]:
    structured = structured_api_probe_count(candidate, timeout_s=timeout_s)
    if structured is not None:
        return True, structured, ""
    identity_token = _provider_identity_token(candidate)
    seen_urls = set()
    last_error = "probe failed"
    for probe_url in probe_urls:
        if not probe_url or probe_url in seen_urls:
            continue
        seen_urls.add(probe_url)
        try:
            text = fetch_text_with_retry(
                probe_url,
                timeout_s,
                adapter=adapter,
                fetcher=fetcher,
                timeout_attempts=probe_timeout_attempts(),
            )
            if adapter == "static":
                evidence = static_probe_evidence(text, probe_url)
                if candidate is not None:
                    _apply_static_probe_evidence(candidate, evidence)
                return True, max(0, int(evidence.count)), ""
            return True, max(0, int(parse_probe_count(adapter, text, base_url=probe_url))), ""
        except _EXPECTED_PROBE_FETCH_EXCEPTIONS as exc:
            last_error = f"{probe_url}: {exc}"
            if _settles_the_board(exc, adapter=adapter, probe_url=probe_url, token=identity_token):
                break
    return False, 0, last_error


def _probe_with_playwright(
    probe_urls: list[str],
    *,
    timeout_s: int,
    try_playwright: TryPlaywrightFn | None,
    candidate: dict[str, Any] | None = None,
) -> tuple[bool, int, str] | None:
    if try_playwright is None:
        return None
    for probe_url in probe_urls[:3]:
        if not probe_url:
            continue
        try:
            html, pw_err = try_playwright(probe_url, timeout_s)
        except (OSError, RuntimeError):
            continue
        if html and not pw_err:
            try:
                evidence = static_probe_evidence(html, probe_url)
            except (TypeError, ValueError, json.JSONDecodeError, ET.ParseError):
                continue
            if candidate is not None:
                _apply_static_probe_evidence(candidate, evidence)
            count = evidence.count
            print(
                f"[discovery] probe_playwright_fallback url={probe_url!r} success=True count={count}",
                file=sys.stderr,
                flush=True,
            )
            return True, max(0, int(count)), ""
    return None


def _fill_probe_endpoint(candidate: dict[str, Any]) -> None:
    """Fill the endpoint the adapter builds from this row's own identity."""
    shaped = with_probe_endpoint(candidate)
    for key, value in shaped.items():
        if not candidate.get(key):
            candidate[key] = value


def probe_candidate(
    candidate: dict[str, Any],
    timeout_s: int,
    *,
    fetcher=fetch_text,
    try_playwright: TryPlaywrightFn | None = None,
) -> tuple[bool, int, str]:
    _fill_probe_endpoint(candidate)
    adapter = str(candidate.get("adapter") or "").strip().lower()
    url = endpoint_url(candidate)
    if not adapter or not url:
        return False, 0, "missing adapter or URL"
    valid, reason = validate_candidate_for_probe(candidate)
    if not valid:
        return False, 0, reason
    probe_urls = _probe_urls(candidate)
    ok, count, last_error = _probe_fetch_urls(
        probe_urls,
        adapter=adapter,
        timeout_s=timeout_s,
        fetcher=fetcher,
        candidate=candidate,
    )
    if ok:
        return ok, count, last_error
    if adapter == "static" and try_playwright and _is_playwright_fallback_error(last_error):
        playwright_result = _probe_with_playwright(
            probe_urls,
            timeout_s=timeout_s,
            try_playwright=try_playwright,
            candidate=candidate,
        )
        if playwright_result is not None:
            return playwright_result
    return False, 0, last_error


async def _async_probe_fetch_urls(
    probe_urls: list[str],
    *,
    adapter: str,
    timeout_s: int,
    fetcher: Callable[[str, int], str],
    candidate: dict[str, Any] | None = None,
) -> tuple[bool, int, str]:
    # Off the event loop: the structured fetch is a blocking POST, and the async probe
    # batch runs many boards concurrently, so calling it inline would serialise them.
    structured = await asyncio.to_thread(structured_api_probe_count, candidate, timeout_s=timeout_s)
    if structured is not None:
        return True, structured, ""
    identity_token = _provider_identity_token(candidate)
    seen_urls = set()
    last_error = "probe failed"
    for probe_url in probe_urls:
        if not probe_url or probe_url in seen_urls:
            continue
        seen_urls.add(probe_url)
        try:
            text = await async_fetch_text_with_retry(
                probe_url,
                timeout_s,
                adapter=adapter,
                fetcher=fetcher,
                timeout_attempts=probe_timeout_attempts(),
            )
            if adapter == "static":
                evidence = static_probe_evidence(text, probe_url)
                if candidate is not None:
                    _apply_static_probe_evidence(candidate, evidence)
                return True, max(0, int(evidence.count)), ""
            return True, max(0, int(parse_probe_count(adapter, text, base_url=probe_url))), ""
        except _EXPECTED_PROBE_FETCH_EXCEPTIONS as exc:
            last_error = f"{probe_url}: {exc}"
            if _settles_the_board(exc, adapter=adapter, probe_url=probe_url, token=identity_token):
                break
    return False, 0, last_error


async def _async_playwright_fetch(
    probe_url: str,
    *,
    timeout_s: int,
    try_playwright: TryPlaywrightFn,
    playwright_semaphore: asyncio.Semaphore | None,
) -> tuple[str, str]:
    if playwright_semaphore is not None:
        await playwright_semaphore.acquire()
    try:
        try:
            return await asyncio.to_thread(try_playwright, probe_url, timeout_s)
        except (OSError, RuntimeError) as exc:
            return "", str(exc)
    finally:
        if playwright_semaphore is not None:
            playwright_semaphore.release()


async def _async_probe_with_playwright(
    probe_urls: list[str],
    *,
    timeout_s: int,
    try_playwright: TryPlaywrightFn | None,
    playwright_semaphore: asyncio.Semaphore | None,
    candidate: dict[str, Any] | None = None,
) -> tuple[bool, int, str] | None:
    if try_playwright is None:
        return None
    for probe_url in probe_urls[:3]:
        if not probe_url:
            continue
        html, pw_err = await _async_playwright_fetch(
            probe_url,
            timeout_s=timeout_s,
            try_playwright=try_playwright,
            playwright_semaphore=playwright_semaphore,
        )
        if html and not pw_err:
            try:
                evidence = static_probe_evidence(html, probe_url)
            except (TypeError, ValueError, json.JSONDecodeError, ET.ParseError):
                continue
            if candidate is not None:
                _apply_static_probe_evidence(candidate, evidence)
            count = evidence.count
            print(
                f"[discovery] probe_playwright_fallback url={probe_url!r} success=True count={count}",
                file=sys.stderr,
                flush=True,
            )
            return True, max(0, int(count)), ""
    return None


async def async_probe_candidate(
    candidate: dict[str, Any],
    timeout_s: int,
    *,
    fetcher,
    try_playwright: TryPlaywrightFn | None = None,
    playwright_semaphore: asyncio.Semaphore | None = None,
) -> tuple[bool, int, str]:
    _fill_probe_endpoint(candidate)
    adapter = str(candidate.get("adapter") or "").strip().lower()
    url = endpoint_url(candidate)
    if not adapter or not url:
        return False, 0, "missing adapter or URL"
    valid, reason = validate_candidate_for_probe(candidate)
    if not valid:
        return False, 0, reason
    probe_urls = _probe_urls(candidate)
    ok, count, last_error = await _async_probe_fetch_urls(
        probe_urls,
        adapter=adapter,
        timeout_s=timeout_s,
        fetcher=fetcher,
        candidate=candidate,
    )
    if ok:
        return ok, count, last_error
    if adapter == "static" and try_playwright and _is_playwright_fallback_error(last_error):
        playwright_result = await _async_probe_with_playwright(
            probe_urls,
            timeout_s=timeout_s,
            try_playwright=try_playwright,
            playwright_semaphore=playwright_semaphore,
            candidate=candidate,
        )
        if playwright_result is not None:
            return playwright_result
    return False, 0, last_error
