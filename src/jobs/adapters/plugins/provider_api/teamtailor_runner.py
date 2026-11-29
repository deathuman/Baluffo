"""Teamtailor provider runner.

AI boundary owns: Teamtailor provider API execution and job row extraction.
AI boundary implement in: this file for Teamtailor runner behavior; shared provider lifecycle stays in provider_api helpers.
AI boundary search before contracts: provider plugin register, JSON parsers, and Teamtailor provider tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused Teamtailor provider tests.
"""

from __future__ import annotations

import re
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlparse

from src.exceptions import AdapterValidationError
from src.jobs.adapters.html_parsers import (
    parse_jobpostings_from_html,
    parse_teamtailor_listing_links,
)
from src.jobs.common.diagnostics import set_source_diagnostics
from src.jobs.common.fetch import fetch_with_retries
from src.jobs.models import RawJob
from src.jobs.registry import registry_entries
from src.jobs.text_utils import clean_text
from src.jobs.transport import apply_full_read_response_headers

from .lifecycle import (
    apply_provider_cache_decision,
    build_provider_entry_report,
    provider_revalidate_not_modified,
    skip_provider_for_cache,
)
from .source_errors import (
    EXPECTED_PROVIDER_API_SOURCE_EXCEPTIONS,
    reraise_unexpected_provider_api_source_exception,
)

TEAMTAILOR_DETAIL_FETCH_CONCURRENCY = 6
TEAMTAILOR_SOURCE_FETCH_CONCURRENCY = 4


def _strip_leading_slug_id(title: str) -> str:
    """Strip a leading ``<digits> `` prefix from a slug-derived title."""
    return re.sub(r"^\d+\s+", "", title)


def _teamtailor_fallback_job(
    *,
    job_link: str,
    source_name: str,
    fallback_company: str,
    studio: str,
) -> RawJob | None:
    slug = urlparse(job_link).path.rstrip("/").split("/")[-1]
    title = slug.replace("-", " ").strip()
    # Teamtailor job slugs commonly begin with the numeric id ("8351271-senior-
    # technical-artist-..."), which produces a title that starts with a bare id.
    # Drop a leading "<digits> " so the fallback reads like a role title.
    title = _strip_leading_slug_id(title)
    if not title:
        return None
    return {
        "sourceJobId": f"teamtailor:{source_name}:{slug}",
        "title": title,
        "company": fallback_company or "Unknown",
        "city": "",
        "country": "Unknown",
        "workType": "",
        "contractType": "",
        "jobLink": job_link,
        "sector": "Game",
        "postedAt": "",
        "adapter": "teamtailor",
        "studio": studio,
    }


def _append_teamtailor_jobs(
    *,
    jobs: list[RawJob],
    job_links: list[str],
    seen_links: set[str],
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
    source_name: str,
    fallback_company: str,
    studio: str,
    errors: list[str],
    detail_concurrency: int = TEAMTAILOR_DETAIL_FETCH_CONCURRENCY,
) -> int:
    kept_before = len(jobs)
    unique_links: list[tuple[int, str]] = []
    for idx, job_link in enumerate(job_links, start=1):
        if job_link in seen_links:
            continue
        seen_links.add(job_link)
        unique_links.append((idx, job_link))

    def _fetch_parse_job(item: tuple[int, str]) -> tuple[list[RawJob], str]:
        idx, job_link = item
        try:
            detail_html = fetch_with_retries(job_link, fetch_text, timeout_s, retries, backoff_s)
            parsed = parse_jobpostings_from_html(
                detail_html,
                base_url=job_link,
                fallback_company=fallback_company,
                fallback_source_id_prefix=f"teamtailor:{source_name}:{idx}",
            )
            if parsed:
                for row in parsed:
                    row["adapter"] = "teamtailor"
                    row["studio"] = studio
                return list(parsed), ""
            fallback_row = _teamtailor_fallback_job(
                job_link=job_link,
                source_name=source_name,
                fallback_company=fallback_company,
                studio=studio,
            )
            if fallback_row:
                return [fallback_row], ""
        except EXPECTED_PROVIDER_API_SOURCE_EXCEPTIONS as exc:
            reraise_unexpected_provider_api_source_exception(exc)
            return [], f"teamtailor:{source_name}:{job_link}: {exc}"
        return [], ""

    concurrency = max(1, min(int(detail_concurrency or 1), len(unique_links) or 1))
    if concurrency <= 1 or len(unique_links) <= 1:
        results = [_fetch_parse_job(item) for item in unique_links]
    else:
        with ThreadPoolExecutor(max_workers=concurrency) as executor:
            results = list(executor.map(_fetch_parse_job, unique_links))
    for parsed_rows, error in results:
        if error:
            errors.append(error)
        elif parsed_rows:
            jobs.extend(parsed_rows)
    return max(0, len(jobs) - kept_before)


def _run_teamtailor_sources(
    *,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
    source_state_rows: dict[str, dict[str, object]] | None = None,
    force_refresh_all: bool = False,
) -> list[RawJob]:
    jobs: list[RawJob] = []
    errors: list[str] = []
    seen_links = set()
    details: list[dict[str, object]] = []

    def _dedupe_rows(rows: list[RawJob]) -> list[RawJob]:
        deduped: list[RawJob] = []
        for row in rows:
            job_link = clean_text(row.get("jobLink"))
            if job_link and job_link in seen_links:
                continue
            if job_link:
                seen_links.add(job_link)
            deduped.append(row)
        return deduped

    def _process_source(
        source: dict[str, object],
    ) -> tuple[list[RawJob], dict[str, object], list[str]]:
        source_started = time.perf_counter()
        source_jobs: list[RawJob] = []
        source_errors: list[str] = []
        source_name = clean_text(source.get("name")) or "teamtailor_source"
        listing_url = clean_text(source.get("listing_url"))
        base_url = clean_text(source.get("base_url")) or listing_url
        fallback_company = clean_text(source.get("company"))
        studio = clean_text(source.get("studio")) or fallback_company or source_name
        entry_report = build_provider_entry_report(
            adapter_name="teamtailor",
            studio=studio,
            source_name=source_name,
            extra={
                "sourceId": clean_text(source.get("id")),
                "listingUrl": listing_url,
                "sourceUrl": listing_url,
            },
        )
        apply_provider_cache_decision(
            entry_report=entry_report,
            source_name=source_name,
            adapter_name="teamtailor",
            source_state_rows=source_state_rows,
            force_refresh_all=force_refresh_all,
            url=listing_url,
        )
        if not listing_url:
            entry_report["status"] = "error"
            entry_report["error"] = "missing listing_url"
            entry_report["durationMs"] = _elapsed_ms(source_started)
            return source_jobs, entry_report, source_errors
        if skip_provider_for_cache(entry_report):
            entry_report["durationMs"] = _elapsed_ms(source_started)
            return source_jobs, entry_report, source_errors
        if provider_revalidate_not_modified(
            entry_report=entry_report,
            url=listing_url,
            timeout_s=timeout_s,
            source_name=source_name,
            source_state_rows=source_state_rows,
        ):
            entry_report["durationMs"] = _elapsed_ms(source_started)
            return source_jobs, entry_report, source_errors

        try:
            fetch_started = time.perf_counter()
            captured: dict[str, str] = {}
            listing_html = fetch_with_retries(
                listing_url,
                fetch_text,
                timeout_s,
                retries,
                backoff_s,
                capture_headers=captured,
            )
            apply_full_read_response_headers(entry_report, captured)
            entry_report["fetchMs"] = _elapsed_ms(fetch_started)
            parse_started = time.perf_counter()
            job_links = parse_teamtailor_listing_links(listing_html, base_url=base_url)
            entry_report["listingParseMs"] = _elapsed_ms(parse_started)
            entry_report["fetchedCount"] = len(job_links)
            entry_report["detailFetchConcurrency"] = TEAMTAILOR_DETAIL_FETCH_CONCURRENCY
            detail_started = time.perf_counter()
            entry_report["keptCount"] = _append_teamtailor_jobs(
                jobs=source_jobs,
                job_links=job_links,
                seen_links=set(),
                fetch_text=fetch_text,
                timeout_s=timeout_s,
                retries=retries,
                backoff_s=backoff_s,
                source_name=source_name,
                fallback_company=fallback_company,
                studio=studio,
                errors=source_errors,
            )
            entry_report["detailFetchMs"] = _elapsed_ms(detail_started)
        except EXPECTED_PROVIDER_API_SOURCE_EXCEPTIONS as exc:
            reraise_unexpected_provider_api_source_exception(exc)
            entry_report["status"] = "error"
            entry_report["error"] = str(exc)
            source_errors.append(f"teamtailor:{source_name}:{listing_url}: {exc}")
        entry_report["durationMs"] = _elapsed_ms(source_started)
        return source_jobs, entry_report, source_errors

    sources = list(registry_entries("teamtailor"))
    concurrency = max(1, min(TEAMTAILOR_SOURCE_FETCH_CONCURRENCY, len(sources) or 1))
    if concurrency <= 1 or len(sources) <= 1:
        results = [_process_source(source) for source in sources]
    else:
        with ThreadPoolExecutor(max_workers=concurrency) as executor:
            results = list(executor.map(_process_source, sources))
    for source_jobs, entry_report, source_errors in results:
        entry_report["sourceFetchConcurrency"] = concurrency
        deduped_jobs = _dedupe_rows(source_jobs)
        if len(deduped_jobs) != len(source_jobs):
            entry_report["keptCount"] = len(deduped_jobs)
        if deduped_jobs:
            jobs.extend(deduped_jobs)
        details.append(entry_report)
        errors.extend(source_errors)

    set_source_diagnostics(
        "teamtailor_sources",
        adapter="teamtailor",
        studio="multiple",
        details=details,
        partial_errors=errors,
    )
    if jobs:
        return jobs
    if errors:
        raise AdapterValidationError.from_errors(errors)
    return []


def _elapsed_ms(started: float) -> int:
    return max(0, int((time.perf_counter() - started) * 1000))
