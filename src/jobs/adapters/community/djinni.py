"""djinni.co game-development job directory adapter.

AI boundary owns: the djinni.co JSON-LD listing parser, its page walk, and the
title filter that keeps gambling and affiliate noise out of the feed.
AI boundary implement in: this leaf; the community surface re-exports only.
AI boundary verify: `python -m pytest tests/test_djinni_adapter.py` plus
`npm run lint:repo-guardrails`.

djinni.co is a directory, so one listing page carries every posting it shows:
the page embeds a schema.org `JobPosting` JSON-LD array with title, company,
company site, dates, employment type, location mode and the full description.
No per-job fetch is needed, and none is made.

The gamedev slice is the form field `domain`, not `category`: `?domain=gamedev`.
The listing ends with a short last page, and a page past the end answers 302 to
`/jobs/` — the *unfiltered* listing. The walk therefore stops on a short page
instead of asking for the next one, and the parser keeps only postings whose
`industry` is `gamedev`, so a followed redirect cannot smuggle other domains
into the feed.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Iterator
from typing import Any
from urllib.parse import urljoin, urlparse

from src.exceptions import AdapterValidationError
from src.jobs.adapters.parsers.location import parse_generic_location_fields
from src.jobs.adapters.recovery import run_recoverable_adapter_attempt
from src.jobs.common.diagnostics import set_source_diagnostics
from src.jobs.common.fetch import fetch_with_retries
from src.jobs.common.parsing import normalize_contract_type
from src.jobs.models import RawJob
from src.jobs.text_utils import clean_text

DJINNI_LISTING_URL = "https://djinni.co/jobs/"
DJINNI_DOMAIN = "gamedev"

_LD_JSON_BLOCK_RE = re.compile(
    r"<script[^>]+type=[\"']application/ld\+json[\"'][^>]*>(?P<body>.*?)</script>",
    re.DOTALL | re.IGNORECASE,
)

# Roles this directory lists under `domain=gamedev` that are not game work.
# Social-casino/gambling: social casino, sweepstakes, igaming, i-gaming, casino,
# slots, slot game, gambling, betting, sportsbook, poker.
# Affiliate/media-buying: affiliate, media buying, mediabuying, media buyer,
# user acquisition, performance marketing, offerwall, bizdev, business
# development.
# Matched on the title only, as whole words, so `Business Development` is dropped
# while a producer role at the same company is kept.
_NOISE_TITLE_KEYWORDS = (
    "social casino",
    "sweepstakes",
    "igaming",
    "i-gaming",
    "casino",
    "slots",
    "slot game",
    "gambling",
    "betting",
    "sportsbook",
    "poker",
    "affiliate",
    "media buying",
    "mediabuying",
    "media buyer",
    "user acquisition",
    "performance marketing",
    "offerwall",
    "bizdev",
    "business development",
)
_NOISE_TITLE_RE = re.compile(
    r"\b(?:" + "|".join(re.escape(word) for word in _NOISE_TITLE_KEYWORDS) + r")\b",
    re.IGNORECASE,
)


def djinni_listing_url(page: int) -> str:
    """Listing URL for a 1-based page; page 1 is the plain filtered listing."""
    if page <= 1:
        return f"{DJINNI_LISTING_URL}?domain={DJINNI_DOMAIN}"
    return f"{DJINNI_LISTING_URL}?domain={DJINNI_DOMAIN}&page={int(page)}"


def title_is_dropped(title: str) -> bool:
    """Whether a posting title names a gambling or affiliate/media-buying role."""
    return bool(_NOISE_TITLE_RE.search(clean_text(title)))


def _jsonld_nodes(payload: Any) -> Iterator[dict[str, Any]]:
    if isinstance(payload, list):
        for item in payload:
            yield from _jsonld_nodes(item)
        return
    if not isinstance(payload, dict):
        return
    graph = payload.get("@graph")
    if isinstance(graph, list):
        yield from _jsonld_nodes(graph)
        return
    yield payload


def jsonld_job_postings(html_text: str) -> list[dict[str, Any]]:
    """Every `JobPosting` node in the page's JSON-LD blocks, in page order."""
    postings: list[dict[str, Any]] = []
    for match in _LD_JSON_BLOCK_RE.finditer(html_text or ""):
        body = match.group("body").strip()
        if not body:
            continue
        try:
            payload = json.loads(body)
        except json.JSONDecodeError:
            # A broken block is one page-shape change, not a parse failure for
            # the others: keep walking the blocks that do decode.
            continue
        for node in _jsonld_nodes(payload):
            node_type = node.get("@type")
            types = node_type if isinstance(node_type, list) else [node_type]
            if any(str(item or "").strip().lower() == "jobposting" for item in types):
                postings.append(node)
    return postings


def _identifier(node: dict[str, Any]) -> str:
    raw = node.get("identifier")
    if isinstance(raw, dict):
        raw = raw.get("value")
    return clean_text(raw)


def _organization(node: dict[str, Any]) -> dict[str, str]:
    """Company identity as the row carries it: `company` and `studio`.

    `hiringOrganization.name` is the employer the feed shows and the field dedup
    matches on; `sameAs` is the employer's own site, used only when the name is
    missing so a row never falls back to the directory host as its company.
    """
    org = node.get("hiringOrganization")
    if not isinstance(org, dict):
        return {"company": "", "studio": ""}
    name = clean_text(org.get("name"))
    same_as = org.get("sameAs")
    if isinstance(same_as, list):
        same_as = next((item for item in same_as if clean_text(item)), "")
    if not name:
        host = urlparse(clean_text(same_as)).netloc.lower().removeprefix("www.")
        name = host
    return {"company": name, "studio": name}


def _location_fields(node: dict[str, Any]) -> tuple[str, str, str]:
    """`(city, country, workType)` from the schema.org location blocks."""
    if clean_text(node.get("jobLocationType")).upper() == "TELECOMMUTE":
        return "", "", "Remote"
    place = node.get("jobLocation")
    if isinstance(place, list):
        place = next((item for item in place if isinstance(item, dict)), None)
    address = place.get("address") if isinstance(place, dict) else None
    if not isinstance(address, dict):
        return "", "", ""
    locality = address.get("addressLocality")
    if isinstance(locality, list):
        locality = next((item for item in locality if clean_text(item)), "")
    region = clean_text(address.get("addressRegion"))
    raw = ", ".join(
        part
        for part in (
            clean_text(locality) or region,
            clean_text(address.get("addressCountry")),
        )
        if part
    )
    city, country, _ = parse_generic_location_fields(raw)
    return city, country, ""


def _row_for(node: dict[str, Any], *, base_url: str) -> RawJob | None:
    industry = clean_text(node.get("industry")).lower()
    if industry and industry != DJINNI_DOMAIN:
        # A page that answered outside the `domain` filter still yields its own
        # postings; only this directory's domain belongs in the row set.
        return None
    title = clean_text(node.get("title"))
    raw_url = clean_text(node.get("url"))
    url = urljoin(base_url, raw_url)
    identifier = _identifier(node)
    company = _organization(node)
    # A posting with no link of its own must not borrow the listing URL as its
    # job link: the row would then point every applicant at the directory.
    if not title or not raw_url or not url.startswith(("http://", "https://")):
        return None
    if not company["company"]:
        return None
    if title_is_dropped(title):
        return None
    city, country, work_type = _location_fields(node)
    return {
        "sourceJobId": f"djinni:{identifier}" if identifier else f"djinni:{url}",
        "title": title,
        "company": company["company"],
        "studio": company["studio"],
        "city": city,
        "country": country,
        "workType": work_type,
        "contractType": normalize_contract_type(
            clean_text(node.get("employmentType")).replace("_", "-").lower(), title
        ),
        "jobLink": url,
        "sector": "Game",
        "postedAt": clean_text(node.get("datePosted")),
        "description": clean_text(node.get("description")),
    }


def parse_djinni_jsonld(html_text: str, *, base_url: str) -> list[RawJob]:
    """Postings from one listing page, with the noise and foreign-domain rows out."""
    rows: list[RawJob] = []
    seen: set[str] = set()
    for node in jsonld_job_postings(html_text):
        row = _row_for(node, base_url=base_url)
        if row is None:
            continue
        source_id = str(row["sourceJobId"])
        if source_id in seen:
            continue
        seen.add(source_id)
        rows.append(row)
    return rows


def _append_unique(parsed: list[RawJob], jobs: list[RawJob], seen: set[str]) -> int:
    new_rows = 0
    for row in parsed:
        source_id = str(row.get("sourceJobId") or "")
        if source_id and source_id in seen:
            continue
        if source_id:
            seen.add(source_id)
        jobs.append(row)
        new_rows += 1
    return new_rows


def _read_listing_page(
    url: str,
    *,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
) -> tuple[int, list[RawJob]]:
    """One page as `(postings on the page, kept rows)`.

    The posting count is the page's own size, before the title filter removes
    rows, so the walk can tell a short last page from a filtered full one.
    """
    text = fetch_with_retries(url, fetch_text, timeout_s, retries, backoff_s)
    return len(jsonld_job_postings(text)), parse_djinni_jsonld(text, base_url=url)


def run_djinni_source(
    *,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
) -> list[RawJob]:
    """Walk the gamedev listing until it runs out, keeping every kept posting."""
    jobs: list[RawJob] = []
    errors: list[str] = []
    seen: set[str] = set()
    page_size = 0
    page = 1
    pages_fetched = 0
    while True:
        url = djinni_listing_url(page)

        def _attempt(url: str = url) -> tuple[int, list[RawJob]]:
            return _read_listing_page(
                url,
                fetch_text=fetch_text,
                timeout_s=timeout_s,
                retries=retries,
                backoff_s=backoff_s,
            )

        def _record_error(exc: Exception, url: str = url) -> None:
            errors.append(f"{url}: {exc}")

        page_result = run_recoverable_adapter_attempt(_attempt, _record_error)
        if page_result is None:
            break
        pages_fetched += 1
        page_rows, parsed = page_result
        new_rows = _append_unique(parsed, jobs, seen)
        page_size = page_size or page_rows
        # A short page is the last one. It is also the only way to stop
        # before the 302 that answers a page past the end, which would
        # otherwise hand the walk the unfiltered listing.
        if page_size <= 0 or page_rows < page_size or new_rows <= 0:
            break
        page += 1
    if jobs:
        set_source_diagnostics(
            "djinni",
            adapter="html",
            studio="djinni",
            pagination={
                "pagesFetched": pages_fetched,
                "totalReported": len(jobs),
                "collectedCount": len(jobs),
                "paginationTruncated": False,
                "paginationPagesNotFetched": 0,
                "paginationRemainingCount": 0,
            },
        )
        return jobs
    if errors:
        raise AdapterValidationError.from_errors(errors)
    set_source_diagnostics(
        "djinni",
        adapter="html",
        studio="djinni",
        pagination={
            "pagesFetched": pages_fetched,
            "totalReported": 0,
            "collectedCount": 0,
            "paginationTruncated": False,
            "paginationPagesNotFetched": 0,
            "paginationRemainingCount": 0,
        },
    )
    return []
