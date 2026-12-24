"""JSON payload parsers for ATS provider APIs.

AI boundary owns: ATS JSON payload parsing and provider-specific job row extraction.
AI boundary implement in: this file for JSON provider payload parsing; transport and lifecycle behavior stay in provider runner leaves.
AI boundary search before contracts: provider API runners, CanonicalJob contracts, and parser tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused JSON payload parser tests.
"""

from __future__ import annotations

import hashlib
import re
from typing import Any
from urllib.parse import urljoin, urlparse, urlunparse

from src.dover_board_urls import dover_board_slug
from src.jobs.common.smartrecruiters_identity import (
    smartrecruiters_active_flag,
    smartrecruiters_body_hash,
)
from src.jobs.game_detection import looks_like_game_job
from src.jobs.models import RawJob
from src.jobs.normalizers import normalize_country
from src.jobs.text_utils import clean_text
from src.shared.json_shapes import (
    as_json_list as _as_list,
)
from src.shared.json_shapes import (
    as_json_object as _as_dict,
)

from ..html_parsers import strip_html_text
from .location import (
    normalize_location_details,
    parse_generic_location_fields,
    parse_greenhouse_location,
)


def _smartrecruiters_public_job_link(company_id: str, posting_id: str, ref_value: Any) -> str:
    raw_link = clean_text(ref_value)
    normalized_company = clean_text(company_id)
    normalized_posting_id = clean_text(posting_id)
    if not raw_link:
        if normalized_company and normalized_posting_id:
            return f"https://jobs.smartrecruiters.com/{normalized_company}/{normalized_posting_id}"
        return ""
    parsed = urlparse(raw_link)
    host = parsed.netloc.lower()
    path = parsed.path or ""
    if host == "api.smartrecruiters.com":
        api_match = re.match(r"^/v1/companies/([^/]+)/postings/(\d+)$", path)
        if api_match:
            api_company_id, api_posting_id = api_match.groups()
            public_company = normalized_company or api_company_id
            public_posting_id = normalized_posting_id or api_posting_id
            if public_company and public_posting_id:
                return f"https://jobs.smartrecruiters.com/{public_company}/{public_posting_id}"
        if normalized_company and normalized_posting_id:
            return f"https://jobs.smartrecruiters.com/{normalized_company}/{normalized_posting_id}"
        return raw_link
    if raw_link.startswith("http"):
        return raw_link
    if normalized_company and raw_link:
        return f"https://jobs.smartrecruiters.com/{normalized_company}/{raw_link}"
    if normalized_company and normalized_posting_id:
        return f"https://jobs.smartrecruiters.com/{normalized_company}/{normalized_posting_id}"
    return raw_link


def _normalized_location_details(location_value: Any) -> dict[str, Any]:
    return normalize_location_details(location_value)


def _first_clean(row: dict[str, Any], *keys: str) -> str:
    for key in keys:
        value = clean_text(row.get(key))
        if value:
            return value
    return ""


def _infer_workable_location_details(
    *,
    location_details_source: Any,
    description_text: str,
) -> dict[str, Any]:
    location_details = _normalized_location_details(location_details_source)
    location_city = clean_text(location_details.get("city"))
    location_country = clean_text(location_details.get("country"))
    if (location_city or location_country) or not description_text:
        return location_details
    description_candidate = ""
    for pattern in (
        r"\b(?:based in|located in|located at|in|at)\s+([^.;:\n]+(?:,\s*[^.;:\n]+){1,3})",
        r"\b(?:location|office location)\s*:\s*([^.;:\n]+(?:,\s*[^.;:\n]+){1,3})",
    ):
        match = re.search(pattern, description_text, flags=re.I)
        if match:
            description_candidate = clean_text(match.group(1))
            if description_candidate:
                break
    if not description_candidate:
        for fragment in re.split(r"[.;\n]+", description_text):
            fragment = clean_text(fragment)
            if fragment and "," in fragment:
                description_candidate = fragment
                break
    description_source = description_candidate or description_text
    description_details = _normalized_location_details(description_source)
    if clean_text(description_details.get("city")) or clean_text(
        description_details.get("country")
    ):
        return description_details
    desc_city, desc_country, desc_work_type = parse_generic_location_fields(description_source)
    if desc_city or desc_country or desc_work_type:
        return {
            "city": desc_city,
            "country": desc_country,
            "locations": [{"city": desc_city, "country": desc_country}]
            if desc_city or desc_country
            else [],
            "locationSummary": ", ".join(part for part in [desc_city, desc_country] if part),
        }
    return location_details


def _trim_location_candidate(value: str) -> str:
    text = clean_text(value)
    if not text:
        return ""
    text = re.split(
        r"\b(?:onsite|on site|on-site|remote|hybrid|full time|full-time|part time|part-time|role|position)\b",
        text,
        maxsplit=1,
        flags=re.I,
    )[0]
    return clean_text(text).strip(" ,;:/-")


def _infer_location_details_from_text(text: Any) -> dict[str, Any]:
    content_text = clean_text(strip_html_text(text))
    if not content_text:
        return _normalized_location_details("")

    content_candidate = ""
    for pattern in (
        r"\b(?:based in|located in|located at|in|at)\s+([^.;:\n]+(?:,\s*[^.;:\n]+){1,3})",
        r"\b(?:location|office location)\s*:\s*([^.;:\n]+(?:,\s*[^.;:\n]+){1,3})",
    ):
        match = re.search(pattern, content_text, flags=re.I)
        if match:
            content_candidate = _trim_location_candidate(match.group(1))
            if content_candidate:
                break
    if not content_candidate:
        for fragment in re.split(r"[.;\n]+", content_text):
            fragment = _trim_location_candidate(fragment)
            if fragment and "," in fragment:
                content_candidate = fragment
                break

    location_source = content_candidate or content_text
    content_details = _normalized_location_details(location_source)
    if clean_text(content_details.get("city")) or clean_text(content_details.get("country")):
        return content_details

    city, country, _ = parse_generic_location_fields(location_source)
    if city or country:
        return {
            "city": city,
            "country": country,
            "locations": [{"city": city, "country": country}] if city or country else [],
            "locationSummary": ", ".join(part for part in [city, country] if part),
        }
    return content_details


def _infer_greenhouse_location_details(row: dict[str, Any], location_name: str) -> dict[str, Any]:
    location_details = _normalized_location_details(location_name)
    if clean_text(location_details.get("city")) or clean_text(location_details.get("country")):
        return location_details
    content_details = _infer_location_details_from_text(
        row.get("content")
        or row.get("description")
        or row.get("summary")
        or row.get("content_html")
        or row.get("contentHtml")
    )
    if clean_text(content_details.get("city")) or clean_text(content_details.get("country")):
        return content_details
    return location_details


# One reason vocabulary for every provider parser, so a report reader can compare
# them. A parser only emits the reasons it can reach: `unlisted` is Ashby's own
# `isListed: false`, and `general_application` only Greenhouse and Recruitee.
DROP_REASONS = (
    "invalid_row",
    "missing_title_or_link",
    "general_application",
    "non_game_job",
    "unlisted",
)


def _drop_counts(*reasons: str) -> dict[str, int]:
    return dict.fromkeys(reasons, 0)


def _parse_stats(raw_count: int, jobs: list[RawJob], drop_counts: dict[str, int]) -> dict[str, Any]:
    return {
        "rawCount": raw_count,
        "keptCount": len(jobs),
        "droppedCount": raw_count - len(jobs),
        "dropReasons": {reason: count for reason, count in drop_counts.items() if count},
    }


def parse_greenhouse_jobs_payload_with_stats(
    payload: Any, board_slug: str, fallback_company: str = ""
) -> tuple[list[RawJob], dict[str, Any]]:
    """Rows plus the accounting of every raw row the parser dropped.

    A zero kept count cannot tell an empty board from a board whose rows were all
    filtered: a board serving only "Spontaneous applications" and a board serving
    thirty-two legal, finance and marketing roles both parse to zero. The raw and
    dropped counts travel with the rows so that zero reads as a filter result.
    """
    rows = payload.get("jobs") if isinstance(payload, dict) else None
    raw_rows = rows if isinstance(rows, list) else []
    drop_counts = _drop_counts(*DROP_REASONS)
    company_fallback = clean_text(fallback_company) or board_slug.replace("-", " ").title()
    jobs: list[RawJob] = []
    for row in raw_rows:
        if not isinstance(row, dict):
            drop_counts["invalid_row"] += 1
            continue
        title = clean_text(row.get("title"))
        job_link = clean_text(row.get("absolute_url") or row.get("url"))
        if _is_general_application_title(title):
            drop_counts["general_application"] += 1
            continue
        if not title or not job_link:
            drop_counts["missing_title_or_link"] += 1
            continue
        company = clean_text(row.get("company_name")) or company_fallback
        if not looks_like_game_job(title, company, url=job_link):
            drop_counts["non_game_job"] += 1
            continue
        location_obj = row.get("location")
        location_name = (
            clean_text(location_obj.get("name"))
            if isinstance(location_obj, dict)
            else clean_text(location_obj)
        )
        city, country, work_type = parse_greenhouse_location(location_name)
        location_details = _infer_greenhouse_location_details(row, location_name)
        jobs.append(
            {
                "sourceJobId": f"greenhouse:{board_slug}:{clean_text(row.get('id') or row.get('internal_job_id'))}",
                "title": title,
                "company": company,
                "city": clean_text(location_details.get("city")) or city,
                "country": clean_text(location_details.get("country")) or country,
                "workType": work_type,
                "contractType": "",
                "jobLink": job_link,
                "sector": "Game",
                "postedAt": row.get("first_published") or row.get("updated_at"),
                "locations": location_details.get("locations") or [],
                "locationSummary": clean_text(location_details.get("locationSummary")),
            }
        )
    return jobs, _parse_stats(len(raw_rows), jobs, drop_counts)


def parse_greenhouse_jobs_payload(
    payload: Any, board_slug: str, fallback_company: str = ""
) -> list[RawJob]:
    jobs, _stats = parse_greenhouse_jobs_payload_with_stats(
        payload, board_slug, fallback_company=fallback_company
    )
    return jobs


def parse_ashby_jobs_from_payload_with_stats(
    payload: Any, board_url: str, fallback_company: str = ""
) -> tuple[list[RawJob], dict[str, Any]]:
    """Rows plus the accounting of every raw row the parser dropped.

    The API is the board's own data; the rendered page is not a substitute,
    because Ashby serves it with zero ``/job/`` anchors. ``board_url`` is the
    board the payload came from and only supplies the link prefix, so a row
    missing ``jobUrl`` still resolves to a stable link.
    """
    raw_rows = _as_list(_as_dict(payload).get("jobs"))
    drop_counts = _drop_counts(*DROP_REASONS)
    jobs: list[RawJob] = []
    for row_value in raw_rows:
        if not isinstance(row_value, dict):
            drop_counts["invalid_row"] += 1
            continue
        row = _as_dict(row_value)
        if row.get("isListed") is False:
            drop_counts["unlisted"] += 1
            continue
        posting_id = clean_text(row.get("id"))
        title = clean_text(row.get("title"))
        if not posting_id or not title:
            drop_counts["missing_title_or_link"] += 1
            continue
        company = clean_text(fallback_company) or "Unknown"
        job_link = clean_text(row.get("jobUrl") or row.get("applyUrl"))
        if not job_link:
            job_link = f"{clean_text(board_url).rstrip('/')}/{posting_id}"
        if not looks_like_game_job(title, company, url=job_link):
            # The row filter every JSON-feed parser applies: an Ashby board serves
            # the studio's whole board, and back-office roles are not the feed.
            drop_counts["non_game_job"] += 1
            continue
        location_parts = [clean_text(row.get("location"))]
        location_parts.extend(
            clean_text(item.get("location"))
            for item in _as_list(row.get("secondaryLocations"))
            if isinstance(item, dict)
        )
        location_parts = [part for part in location_parts if part]
        # The primary location decides city/country/workType; the secondaries are kept
        # as additional locations. Joining them into one string stops parsing as a city
        # ("Paris; Warsaw" yields no city at all).
        primary_location = location_parts[0] if location_parts else ""
        city, country, work_type = parse_generic_location_fields(primary_location)
        location_details = _normalized_location_details(location_parts)
        contract_type = re.sub(r"(?<=[a-z])(?=[A-Z])", " ", clean_text(row.get("employmentType")))
        jobs.append(
            {
                "sourceJobId": f"ashby:{posting_id}",
                "title": title,
                "company": company,
                "city": clean_text(location_details.get("city")) or city,
                "country": clean_text(location_details.get("country")) or country,
                "workType": clean_text(row.get("workplaceType")) or work_type,
                "contractType": contract_type,
                "jobLink": job_link,
                "sector": "Game",
                "postedAt": clean_text(row.get("publishedAt")),
                "locations": location_details.get("locations") or [],
                "locationSummary": clean_text(location_details.get("locationSummary")),
            }
        )
    return jobs, _parse_stats(len(raw_rows), jobs, drop_counts)


def parse_ashby_jobs_from_payload(
    payload: Any, board_url: str, fallback_company: str = ""
) -> list[RawJob]:
    jobs, _stats = parse_ashby_jobs_from_payload_with_stats(
        payload, board_url, fallback_company=fallback_company
    )
    return jobs


DOVER_JOB_LINK_TEMPLATE = "https://app.dover.com/apply/{slug}/{job_id}"


def _dover_row_location(row: dict[str, Any]) -> tuple[str, str, str, list[Any]]:
    """``(location_text, city, country, locations)`` from a Dover row's ``locations``.

    Dover names a posting's sites in ``locations``; the primary entry decides the
    location and the rest are kept as additional ones. ``workplace_type: REMOTE``
    stands in when no entry names a place, so a remote-only board reads ``Remote``
    rather than a blank city.
    """
    entries = [entry for entry in _as_list(row.get("locations")) if isinstance(entry, dict)]
    names = [clean_text(entry.get("name")) for entry in entries]
    names = [name for name in names if name]
    primary = names[0] if names else ""
    if not primary and clean_text(row.get("workplace_type")).lower() == "remote":
        primary = "Remote"
    city, country, work_type = parse_generic_location_fields(primary)
    location_details = _normalized_location_details(names or primary)
    return (
        primary,
        clean_text(location_details.get("city")) or city,
        clean_text(location_details.get("country")) or country,
        location_details.get("locations") or [],
    )


def _dover_link_slug(slug_or_source: Any) -> str:
    """The board slug for an apply link, from a slug, a board URL, or a registry row.

    The runner hands this parser the whole registry row (as ``json_feed`` hands
    ``<source_key>``), so a mapping is resolved through the same leaf that resolves
    the fetch URL -- otherwise the parser would stringify a dict and emit a link
    with no slug in it.
    """
    if isinstance(slug_or_source, dict):
        for key in ("board_url", "api_url", "careersUrl", "listing_url", "url"):
            slug = dover_board_slug(slug_or_source.get(key))
            if slug:
                return slug
        return ""
    return dover_board_slug(slug_or_source)


def parse_dover_jobs_payload(
    payload: Any, slug_or_source: Any, fallback_company: str = ""
) -> list[RawJob]:
    """Rows from a Dover careers-page payload (``{"count": N, "results": [...]}``).

    The board page is client-rendered and serves no job anchors, so the
    careers-page API is the only listing; ``slug_or_source`` is the board the
    payload came from and supplies the apply-link slug, whether it is the slug
    itself, a board/API URL, or the registry row. ``is_published: false`` and
    ``is_sample: true`` rows are Dover's own hidden and demo postings.

    Note on row filtering, deliberately unlike the Ashby/lever/SmartRecruiters parsers:
    this one does **not** apply ``looks_like_game_job``. That keyword gate exists to
    strip back-office roles out of a *wide, multi-studio* feed, where the studio behind a
    row is unknown and a keyword is the only signal available. A Dover payload is one
    named studio's own board, fetched from that studio's own registry row, so every
    published row on it is that studio's opening by construction -- the studio is already
    known and a keyword test can only delete real roles. Measured on the audited board:
    of its two openings, "Character Lighting & Look Development Artist" carries no game
    keyword and was dropped, so the source reported one opening where the studio had two.
    Do not restore the gate "for consistency": the inconsistency is the point.
    """
    rows = _as_list(payload.get("results")) if isinstance(payload, dict) else _as_list(payload)
    if not rows:
        return []
    slug = _dover_link_slug(slug_or_source)
    company = clean_text(fallback_company) or "Unknown"
    jobs: list[RawJob] = []
    for row_value in rows:
        if not isinstance(row_value, dict):
            continue
        row = _as_dict(row_value)
        if row.get("is_published") is False or row.get("is_sample") is True:
            continue
        posting_id = clean_text(row.get("id"))
        title = clean_text(row.get("title"))
        if not posting_id or not title:
            continue
        location_text, city, country, locations = _dover_row_location(row)
        job_link = DOVER_JOB_LINK_TEMPLATE.format(slug=slug, job_id=posting_id) if slug else ""
        jobs.append(
            {
                "sourceJobId": f"dover:{posting_id}",
                "title": title,
                "company": company,
                "city": city,
                "country": country,
                # Held raw, as the Ashby and Pinpoint parsers hold theirs ("REMOTE"):
                # the repo has no workplace-type normaliser, and `locations` already
                # carries the geography, so falling back to a location string here
                # would put a place name in a workplace-type field.
                "workType": clean_text(row.get("workplace_type")),
                "contractType": "",
                "jobLink": job_link,
                "url": job_link,
                "sector": "Game",
                "postedAt": row.get("published_at") or row.get("created_at"),
                "locations": locations,
                "locationSummary": location_text,
            }
        )
    return jobs


def _is_general_application_title(title: str) -> bool:
    normalized = re.sub(r"\s+", " ", clean_text(title)).strip().lower()
    return bool(
        re.fullmatch(
            r"(open|general|spontaneous|unsolicited)\s+applications?",
            normalized,
        )
    ) or normalized in {
        "join our talent community",
        "no job that suits you",
        "no job that suits you?",
        "talent community",
    }


def parse_lever_jobs_payload_with_stats(
    payload: Any, account: str, fallback_company: str = ""
) -> tuple[list[RawJob], dict[str, Any]]:
    raw_rows = payload if isinstance(payload, list) else []
    drop_counts = _drop_counts(*DROP_REASONS)
    jobs: list[RawJob] = []
    company = clean_text(fallback_company) or account.replace("-", " ").title()
    for row_value in raw_rows:
        if not isinstance(row_value, dict):
            drop_counts["invalid_row"] += 1
            continue
        row = _as_dict(row_value)
        title = clean_text(row.get("text"))
        link = clean_text(row.get("hostedUrl") or row.get("applyUrl") or row.get("url"))
        if not title or not link:
            drop_counts["missing_title_or_link"] += 1
            continue
        categories = _as_dict(row.get("categories"))
        location_text = clean_text(categories.get("location") or row.get("location"))
        city, country, work_type = parse_generic_location_fields(location_text)
        location_details = _normalized_location_details(location_text)
        if not clean_text(location_details.get("city")) and not clean_text(
            location_details.get("country")
        ):
            location_details = _infer_location_details_from_text(
                row.get("descriptionPlain") or row.get("description")
            )
        commitment = clean_text(categories.get("commitment") or row.get("commitment"))
        tags_text = " ".join(
            [
                clean_text(categories.get("team")),
                clean_text(categories.get("department")),
                clean_text(row.get("descriptionPlain")),
            ]
        )
        if not looks_like_game_job(title, company, tags_text, url=link):
            drop_counts["non_game_job"] += 1
            continue
        jobs.append(
            {
                "sourceJobId": f"lever:{account}:{clean_text(row.get('id') or row.get('requisitionCode'))}",
                "title": title,
                "company": company,
                "city": clean_text(location_details.get("city")) or city,
                "country": clean_text(location_details.get("country")) or country,
                "workType": work_type or location_text,
                "contractType": commitment,
                "jobLink": link,
                "sector": "Game",
                "postedAt": row.get("createdAt") or row.get("updatedAt"),
                "locations": location_details.get("locations") or [],
                "locationSummary": clean_text(location_details.get("locationSummary")),
            }
        )
    return jobs, _parse_stats(len(raw_rows), jobs, drop_counts)


def parse_lever_jobs_payload(
    payload: Any, account: str, fallback_company: str = ""
) -> list[RawJob]:
    jobs, _stats = parse_lever_jobs_payload_with_stats(
        payload, account, fallback_company=fallback_company
    )
    return jobs


def parse_smartrecruiters_jobs_payload_with_stats(
    payload: Any, company_id: str, fallback_company: str = ""
) -> tuple[list[RawJob], dict[str, Any]]:
    payload_dict = _as_dict(payload)
    raw_rows = _as_list(payload_dict.get("content"))
    if not raw_rows and clean_text(payload_dict.get("id")) and clean_text(payload_dict.get("name")):
        # The posting detail endpoint returns one posting object, not a content list.
        raw_rows = [payload_dict]
    drop_counts = _drop_counts(*DROP_REASONS)
    jobs: list[RawJob] = []
    company = clean_text(fallback_company) or company_id
    for row_value in raw_rows:
        if not isinstance(row_value, dict):
            drop_counts["invalid_row"] += 1
            continue
        row = _as_dict(row_value)
        title = clean_text(row.get("name"))
        posting_id = clean_text(row.get("id") or row.get("ref"))
        link = _smartrecruiters_public_job_link(company_id, posting_id, row.get("ref"))
        if not title or not (posting_id or link):
            drop_counts["missing_title_or_link"] += 1
            continue
        location_obj = _as_dict(row.get("location"))
        location_details = _normalized_location_details(location_obj)
        if not clean_text(location_details.get("city")) and not clean_text(
            location_details.get("country")
        ):
            location_details = _infer_location_details_from_text(
                row.get("description")
                or row.get("jobDescription")
                or row.get("jobDescriptionPlain")
                or row.get("content")
            )
        city = clean_text(location_details.get("city")) or clean_text(location_obj.get("city"))
        country = normalize_country(
            clean_text(location_obj.get("country")) or clean_text(location_obj.get("countryCode"))
        )
        work_type = clean_text(location_obj.get("remote")) or clean_text(location_obj.get("region"))
        tags = " ".join(
            [
                clean_text(row.get("department")),
                clean_text(row.get("function")),
                clean_text(row.get("typeOfEmployment")),
            ]
        )
        if not looks_like_game_job(title, company, tags, url=link):
            drop_counts["non_game_job"] += 1
            continue
        active_flag = smartrecruiters_active_flag(row)
        # The SmartRecruiters list endpoint returns only active postings. If the
        # API omits the flag on a listed row, the listing itself is the API's live
        # signal; an explicit API false/true always wins. Never infer this from
        # the public page, which returns HTTP 200 for expired postings too.
        active = active_flag if active_flag is not None else True
        jobs.append(
            {
                "sourceJobId": f"smartrecruiters:{company_id}:{posting_id or hashlib.sha1(title.encode('utf-8')).hexdigest()[:10]}",
                "title": title,
                "company": company,
                "city": city,
                "country": country,
                "workType": work_type,
                "contractType": clean_text(row.get("typeOfEmployment")),
                "jobLink": link or f"https://jobs.smartrecruiters.com/{company_id}/{posting_id}",
                "sector": "Game",
                "postedAt": row.get("releasedDate") or row.get("createdOn"),
                "locations": location_details.get("locations") or [],
                "locationSummary": clean_text(location_details.get("locationSummary")),
                "active": active,
                "uuid": clean_text(row.get("uuid")),
                "bodyHash": smartrecruiters_body_hash(row),
            }
        )
    return jobs, _parse_stats(len(raw_rows), jobs, drop_counts)


def parse_smartrecruiters_jobs_payload(
    payload: Any, company_id: str, fallback_company: str = ""
) -> list[RawJob]:
    jobs, _stats = parse_smartrecruiters_jobs_payload_with_stats(
        payload, company_id, fallback_company=fallback_company
    )
    return jobs


def parse_workable_jobs_payload_with_stats(
    payload: Any, account: str, fallback_company: str = ""
) -> tuple[list[RawJob], dict[str, Any]]:
    payload_dict = _as_dict(payload)
    raw_rows = _as_list(payload_dict.get("jobs"))
    drop_counts = _drop_counts(*DROP_REASONS)
    company = clean_text(payload_dict.get("name")) or clean_text(fallback_company) or account
    jobs: list[RawJob] = []
    for row_value in raw_rows:
        if not isinstance(row_value, dict):
            drop_counts["invalid_row"] += 1
            continue
        row = _as_dict(row_value)
        title = clean_text(row.get("title"))
        link = clean_text(row.get("url") or row.get("shortlink"))
        if link and not link.startswith("http"):
            link = urljoin(f"https://apply.workable.com/{account}/", link)
        location = _as_dict(row.get("location"))
        locations = _as_list(row.get("locations"))
        description_text = clean_text(row.get("description"))
        raw_city = clean_text(location.get("city") or row.get("city"))
        raw_country = clean_text(
            location.get("country") or location.get("countryCode") or row.get("country")
        )
        location_text = " ".join(
            [
                raw_city,
                raw_country,
                "Remote"
                if bool(location.get("telecommuting")) or bool(row.get("telecommuting"))
                else "",
            ]
        ).strip()
        city, country, work_type = parse_generic_location_fields(
            ", ".join(part for part in [raw_city, raw_country] if part)
        )
        location_details_source: Any = locations if locations else location
        if not location_details_source and (raw_city or raw_country):
            location_details_source = {"city": raw_city, "country": raw_country}
        location_details = _infer_workable_location_details(
            location_details_source=location_details_source or location_text,
            description_text=description_text,
        )
        if bool(location.get("telecommuting")) or bool(row.get("telecommuting")):
            work_type = "Remote"
        tags = " ".join(
            [
                clean_text(row.get("department")),
                description_text,
            ]
        )
        if not title or not link:
            drop_counts["missing_title_or_link"] += 1
            continue
        if not looks_like_game_job(title, company, tags, url=link):
            drop_counts["non_game_job"] += 1
            continue
        jobs.append(
            {
                "sourceJobId": f"workable:{account}:{clean_text(row.get('shortcode') or row.get('id'))}",
                "title": title,
                "company": company,
                "city": clean_text(location_details.get("city")) or city or raw_city,
                "country": clean_text(location_details.get("country")) or country or raw_country,
                "workType": work_type or ("Remote" if "Remote" in location_text else ""),
                "contractType": clean_text(row.get("employment_type")),
                "jobLink": link,
                "sector": "Game",
                "postedAt": row.get("published") or row.get("created_at"),
                "locations": location_details.get("locations") or [],
                "locationSummary": clean_text(location_details.get("locationSummary")),
            }
        )
    return jobs, _parse_stats(len(raw_rows), jobs, drop_counts)


def parse_workable_jobs_payload(
    payload: Any, account: str, fallback_company: str = ""
) -> list[RawJob]:
    jobs, _stats = parse_workable_jobs_payload_with_stats(
        payload, account, fallback_company=fallback_company
    )
    return jobs


def parse_epic_games_jobs_payload(
    payload: Any, fallback_company: str = "Epic Games"
) -> list[RawJob]:
    rows = payload.get("hits") if isinstance(payload, dict) else None
    if not isinstance(rows, list):
        return []
    jobs: list[RawJob] = []
    company = clean_text(fallback_company) or "Epic Games"
    for row in rows:
        if not isinstance(row, dict):
            continue
        job = _epic_games_job_row(row, company)
        if job and looks_like_game_job(
            job.get("title"), job.get("company"), url=job.get("jobLink") or ""
        ):
            jobs.append(job)
    return jobs


def _epic_location_text(row: dict[str, Any]) -> str:
    location_obj = row.get("location")
    if isinstance(location_obj, dict):
        return ", ".join(
            part
            for part in [
                clean_text(location_obj.get("name")),
                clean_text(location_obj.get("country")),
            ]
            if part
        )
    location_text = clean_text(row.get("location"))
    if location_text:
        return location_text
    return ", ".join(
        part for part in [clean_text(row.get("city")), clean_text(row.get("country"))] if part
    )


def _epic_location_details(row: dict[str, Any], location_text: str) -> dict[str, Any]:
    location_details = _normalized_location_details(location_text)
    if clean_text(location_details.get("city")) or clean_text(location_details.get("country")):
        return location_details
    return _infer_location_details_from_text(
        row.get("description") or row.get("body") or row.get("content")
    )


def _epic_games_job_row(row: dict[str, Any], company: str) -> RawJob | None:
    title = clean_text(row.get("title"))
    posting_id = clean_text(
        row.get("id") or row.get("internal_job_id") or row.get("requisition_id")
    )
    link = clean_text(row.get("absolute_url"))
    if not link and posting_id:
        link = f"https://www.epicgames.com/site/en-US/careers/jobs/{posting_id}"
    if not title or not link:
        return None
    company_name = clean_text(row.get("company_name") or row.get("company")) or company
    location_text = _epic_location_text(row)
    city, country, work_type = parse_generic_location_fields(location_text)
    location_details = _epic_location_details(row, location_text)
    if bool(row.get("remote")):
        work_type = "Remote"
    tags = " ".join(
        clean_text(row.get(key)) for key in ("department", "product", "type", "filterText")
    )
    if not looks_like_game_job(title, company_name, tags, url=link):
        return None
    return {
        "sourceJobId": f"epic:{posting_id or hashlib.sha1(link.encode('utf-8')).hexdigest()[:10]}",
        "title": title,
        "company": company_name,
        "city": clean_text(location_details.get("city")) or city,
        "country": clean_text(location_details.get("country")) or country,
        "workType": work_type or location_text,
        "contractType": clean_text(row.get("type")),
        "jobLink": link,
        "sector": "Game",
        "postedAt": row.get("first_published") or row.get("updated_at"),
        "locations": location_details.get("locations") or [],
        "locationSummary": clean_text(location_details.get("locationSummary")),
    }


def parse_recruitee_jobs_payload_with_stats(
    payload: Any,
    subdomain: str,
    fallback_company: str = "",
) -> tuple[list[RawJob], dict[str, Any]]:
    payload_dict = _as_dict(payload)
    raw_rows = _as_list(payload_dict.get("offers"))
    drop_counts = _drop_counts(*DROP_REASONS)
    company_payload = _as_dict(payload_dict.get("company"))
    company = (
        clean_text(company_payload.get("name"))
        or clean_text(fallback_company)
        or subdomain.replace("-", " ").title()
    )
    jobs: list[RawJob] = []
    for row_value in raw_rows:
        if not isinstance(row_value, dict):
            drop_counts["invalid_row"] += 1
            continue
        row = _as_dict(row_value)
        title = clean_text(row.get("title") or row.get("name"))
        link = clean_text(
            row.get("careers_url")
            or row.get("careers_apply_url")
            or row.get("url")
            or row.get("apply_url")
        )
        if _is_general_application_title(title):
            drop_counts["general_application"] += 1
            continue
        location_obj = _as_dict(row.get("location"))
        location_text = " ".join(
            [
                clean_text(location_obj.get("city") or row.get("city")),
                clean_text(location_obj.get("country") or row.get("country")),
                "Remote" if bool(row.get("remote")) else "",
            ]
        ).strip()
        city, country, work_type = parse_generic_location_fields(location_text)
        location_details = _normalized_location_details(location_text)
        if not clean_text(location_details.get("city")) and not clean_text(
            location_details.get("country")
        ):
            location_details = _infer_location_details_from_text(
                row.get("description") or row.get("requirements")
            )
        if bool(row.get("remote")):
            work_type = "Remote"
        department = _as_dict(row.get("department"))
        tags = " ".join(
            [
                clean_text(department.get("name") or row.get("department")),
                clean_text(row.get("employment_type") or row.get("employment_type_text")),
                clean_text(row.get("description")),
                clean_text(row.get("requirements")),
            ]
        )
        if not title or not link:
            drop_counts["missing_title_or_link"] += 1
            continue
        if not looks_like_game_job(title, company, tags, url=link):
            drop_counts["non_game_job"] += 1
            continue
        jobs.append(
            {
                "sourceJobId": f"recruitee:{subdomain}:{clean_text(row.get('id') or row.get('slug'))}",
                "title": title,
                "company": company,
                "city": clean_text(location_details.get("city")) or city,
                "country": clean_text(location_details.get("country")) or country,
                "workType": work_type or location_text,
                "contractType": clean_text(
                    row.get("employment_type_text") or row.get("employment_type")
                ),
                "jobLink": link,
                "sector": "Game",
                "postedAt": row.get("published_at")
                or row.get("created_at")
                or row.get("updated_at"),
                "locations": location_details.get("locations") or [],
                "locationSummary": clean_text(location_details.get("locationSummary")),
            }
        )
    return jobs, _parse_stats(len(raw_rows), jobs, drop_counts)


def parse_recruitee_jobs_payload(
    payload: Any,
    subdomain: str,
    fallback_company: str = "",
) -> list[RawJob]:
    jobs, _stats = parse_recruitee_jobs_payload_with_stats(
        payload, subdomain, fallback_company=fallback_company
    )
    return jobs


def parse_pinpoint_jobs_payload_with_stats(
    payload: Any,
    subdomain: str,
    fallback_company: str = "",
) -> tuple[list[RawJob], dict[str, Any]]:
    payload_dict = _as_dict(payload)
    raw_rows = _as_list(payload_dict.get("data"))
    drop_counts = _drop_counts(*DROP_REASONS)
    company = clean_text(fallback_company) or subdomain.replace("-", " ").title()
    jobs: list[RawJob] = []
    for row_value in raw_rows:
        if not isinstance(row_value, dict):
            drop_counts["invalid_row"] += 1
            continue
        row = _as_dict(row_value)
        title = clean_text(row.get("title"))
        link = clean_text(row.get("url"))
        if not title or not link:
            drop_counts["missing_title_or_link"] += 1
            continue
        location_obj = _as_dict(row.get("location"))
        location_text = clean_text(location_obj.get("name"))
        city, country, work_type = parse_generic_location_fields(location_text)
        location_details = _normalized_location_details(location_text)
        if not clean_text(location_details.get("city")) and not clean_text(
            location_details.get("country")
        ):
            location_details = _infer_location_details_from_text(
                row.get("description") or row.get("content") or row.get("summary")
            )
        workplace_type_text = clean_text(
            row.get("workplace_type_text") or row.get("workplace_type")
        )
        if "remote" in workplace_type_text.lower():
            work_type = "Remote"
        job_obj = _as_dict(row.get("job"))
        department = _as_dict(job_obj.get("department"))
        tags = " ".join(
            [
                clean_text(department.get("name")),
                clean_text(workplace_type_text),
                clean_text(row.get("employment_type_text") or row.get("employment_type")),
                clean_text(str(row.get("description") or "")),
            ]
        )
        if not looks_like_game_job(title, company, tags, url=link):
            drop_counts["non_game_job"] += 1
            continue
        jobs.append(
            {
                "sourceJobId": f"pinpoint:{subdomain}:{clean_text(row.get('id') or job_obj.get('id') or row.get('requisition_id'))}",
                "title": title,
                "company": company,
                "city": clean_text(location_details.get("city")) or city,
                "country": clean_text(location_details.get("country")) or country,
                "workType": work_type or workplace_type_text or location_text,
                "contractType": clean_text(
                    row.get("employment_type_text") or row.get("employment_type")
                ),
                "jobLink": link,
                "sector": "Game",
                "postedAt": row.get("published_at")
                or row.get("posted_at")
                or row.get("opened_at")
                or "",
                "locations": location_details.get("locations") or [],
                "locationSummary": clean_text(location_details.get("locationSummary")),
            }
        )
    return jobs, _parse_stats(len(raw_rows), jobs, drop_counts)


def parse_pinpoint_jobs_payload(
    payload: Any,
    subdomain: str,
    fallback_company: str = "",
) -> list[RawJob]:
    jobs, _stats = parse_pinpoint_jobs_payload_with_stats(
        payload, subdomain, fallback_company=fallback_company
    )
    return jobs


def _oracle_child_rows(row: dict[str, Any]) -> list[dict[str, Any]]:
    for key in ("requisitionList", "requisitions", "jobs"):
        value = row.get(key)
        if isinstance(value, list):
            return [item for item in value if isinstance(item, dict)]
        if isinstance(value, dict):
            items = value.get("items")
            if isinstance(items, list):
                return [item for item in items if isinstance(item, dict)]
    return []


def _oracle_requisition_rows(payload: Any) -> list[dict[str, Any]]:
    payload_dict = _as_dict(payload)
    items = _as_list(payload_dict.get("items"))
    rows: list[dict[str, Any]] = []
    for item_value in items:
        if not isinstance(item_value, dict):
            continue
        parent = _as_dict(item_value)
        children = _oracle_child_rows(parent)
        if children:
            for child in children:
                merged = dict(parent)
                merged.update(child)
                rows.append(merged)
            continue
        rows.append(parent)
    return rows


def _oracle_site_key(site_path: str) -> str:
    parts = [piece for piece in clean_text(site_path).split("/") if piece]
    lowered = [piece.lower() for piece in parts]
    if "sites" in lowered:
        idx = lowered.index("sites")
        if idx + 1 < len(parts):
            return clean_text(parts[idx + 1])
    return hashlib.sha1(clean_text(site_path).encode("utf-8")).hexdigest()[:10]


def _oracle_hcm_location_text(row: dict[str, Any]) -> str:
    value = row.get("PrimaryLocation") or row.get("primaryLocation")
    if value:
        return clean_text(value)
    for key in (
        "Location",
        "location",
        "JobLocation",
        "jobLocation",
        "WorkLocation",
        "workLocation",
    ):
        value = row.get(key)
        if value:
            return clean_text(value)
    for key in ("Locations", "locations", "RecruitingLocations", "recruitingLocations"):
        value = row.get(key)
        if isinstance(value, list):
            return "; ".join(clean_text(item) for item in value if clean_text(item))
    return ""


def _oracle_hcm_public_link(
    row: dict[str, Any],
    *,
    listing_url: str,
    job_id: str,
) -> str:
    explicit = _first_clean(
        row,
        "ExternalApplyURL",
        "externalApplyURL",
        "ExternalApplyUrl",
        "externalApplyUrl",
        "ApplyURL",
        "applyURL",
        "ApplyUrl",
        "applyUrl",
        "JobURL",
        "jobURL",
        "JobUrl",
        "jobUrl",
        "CandidateJobUrl",
        "candidateJobUrl",
        "deepLinkUrl",
    )
    if explicit:
        return explicit
    links = _as_list(row.get("links"))
    for link in links:
        if not isinstance(link, dict):
            continue
        href = clean_text(link.get("href"))
        if href.startswith("http"):
            return href
    if not listing_url or not job_id:
        return listing_url
    parsed = urlparse(listing_url)
    base_path = (parsed.path or "").rstrip("/")
    return urlunparse(
        (
            parsed.scheme,
            parsed.netloc,
            f"{base_path}/{job_id}",
            "",
            "",
            "",
        )
    )


def parse_oracle_hcm_requisitions_payload(
    payload: Any,
    listing_url: str,
    fallback_company: str = "",
    *,
    site_path: str = "",
) -> list[RawJob]:
    rows = _oracle_requisition_rows(payload)
    if not rows:
        return []
    company = clean_text(fallback_company) or "Unknown"
    site_key = _oracle_site_key(site_path or urlparse(listing_url).path)
    jobs: list[RawJob] = []
    for row in rows:
        title = _first_clean(
            row,
            "Title",
            "title",
            "RequisitionTitle",
            "requisitionTitle",
            "ExternalTitle",
            "externalTitle",
            "JobTitle",
            "jobTitle",
            "Name",
            "name",
        )
        job_id = _first_clean(
            row,
            "RequisitionNumber",
            "requisitionNumber",
            "RequisitionId",
            "requisitionId",
            "SearchId",
            "searchId",
            "Id",
            "id",
        )
        link = _oracle_hcm_public_link(row, listing_url=listing_url, job_id=job_id)
        if not title or not link:
            continue
        location_text = _oracle_hcm_location_text(row)
        city, country, work_type = parse_generic_location_fields(location_text)
        location_details = _normalized_location_details(location_text)
        contract_type = _first_clean(
            row,
            "JobType",
            "jobType",
            "WorkerType",
            "workerType",
            "EmploymentType",
            "employmentType",
        )
        tags = " ".join(
            _first_clean(row, key)
            for key in (
                "DepartmentName",
                "departmentName",
                "OrganizationName",
                "organizationName",
                "JobFamilyName",
                "jobFamilyName",
                "Description",
                "description",
                "ShortDescription",
                "shortDescription",
            )
        )
        if not looks_like_game_job(title, company, tags, url=link):
            continue
        stable_id = job_id or hashlib.sha1(link.encode("utf-8")).hexdigest()[:10]
        jobs.append(
            {
                "sourceJobId": f"oracle_hcm:{site_key}:{stable_id}",
                "title": title,
                "company": company,
                "city": clean_text(location_details.get("city")) or city,
                "country": clean_text(location_details.get("country")) or country,
                "workType": work_type or _first_clean(row, "WorkplaceType", "workplaceType"),
                "contractType": contract_type,
                "jobLink": link,
                "sector": "Game",
                "postedAt": _first_clean(
                    row,
                    "PostingDate",
                    "postingDate",
                    "PostedDate",
                    "postedDate",
                    "CreationDate",
                    "creationDate",
                ),
                "locations": location_details.get("locations") or [],
                "locationSummary": clean_text(location_details.get("locationSummary")),
            }
        )
    return jobs
