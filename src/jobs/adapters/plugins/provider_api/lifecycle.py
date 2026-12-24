"""Shared provider-board lifecycle helpers.

AI boundary owns: provider-board lifecycle metadata, source diagnostics, and run result helpers.
AI boundary implement in: this file for provider lifecycle shape; concrete fetch/parsing stays in runner/parser leaves.
AI boundary search before contracts: provider API runners, source error helpers, and provider lifecycle tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused provider lifecycle tests.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from typing import Any

from src.jobs.state_incremental import get_incremental_cache_decision
from src.jobs.text_utils import clean_text, normalize_url
from src.jobs.transport import (
    apply_conditional_revalidate_result,
    conditional_revalidate_url,
    probe_retirement_active,
)


def build_provider_entry_report(
    *,
    adapter_name: str,
    studio: str,
    source_name: str,
    extra: dict[str, object] | None = None,
) -> dict[str, object]:
    row: dict[str, object] = {
        "adapter": adapter_name,
        "studio": studio,
        "name": source_name,
        "status": "ok",
        "fetchedCount": 0,
        "keptCount": 0,
        "error": "",
    }
    if extra:
        row.update(extra)
    return row


def _state_observation_urls(state_entry: dict[str, Any] | None) -> set[str]:
    """Every URL the stored state says it observed; empty when it names none.

    ``lastFetchUrl`` is the endpoint that earned the validators. ``sourceUrl`` is the
    board identity a two-step adapter (Dover) asks about before it knows its second
    request, so a matching source URL still means this board's window is earned.
    """
    return {
        normalized
        for value in ((state_entry or {}).get("lastFetchUrl"), (state_entry or {}).get("sourceUrl"))
        if (normalized := normalize_url(clean_text(value)))
    }


def apply_provider_cache_decision(
    *,
    entry_report: dict[str, object],
    source_name: str,
    adapter_name: str,
    source_state_rows: dict[str, dict[str, object]] | None,
    force_refresh_all: bool,
    url: str = "",
) -> None:
    cache_decision = get_incremental_cache_decision(
        source_name,
        source_state_rows or {},
        adapter=adapter_name,
        force_refresh_all=force_refresh_all,
        respect_quarantine=True,
    )
    state_entry = (
        (source_state_rows or {}).get(source_name) if isinstance(source_state_rows, dict) else {}
    )
    observed_urls = _state_observation_urls(state_entry)
    if (
        clean_text(cache_decision.get("cacheDecision")) != "cooldown_skip"
        and observed_urls
        and clean_text(url)
        and normalize_url(url) not in observed_urls
    ):
        # The stored observation came from another endpoint, so no window it earned can
        # skip the first read of this one.  A quarantine is not a window: it must skip
        # the board until its cooldown ends even if the URL changed.
        cache_decision = {"cacheDecision": "run_now", "cacheDecisionReason": "provider_url_changed"}
    entry_report["cacheDecision"] = clean_text(cache_decision.get("cacheDecision")) or "run_now"
    entry_report["cacheDecisionReason"] = (
        clean_text(cache_decision.get("cacheDecisionReason")) or "run_now"
    )


def provider_family_status(details: list[dict[str, object]], errors: list[str]) -> str:
    """Family rollup while every board keeps its own outcome."""
    total = len(details)
    if total <= 1:
        return ""
    failed = len(errors)
    succeeded = sum(1 for detail in details if clean_text(detail.get("status")).lower() == "ok")
    cooling_down = sum(
        1
        for detail in details
        if clean_text(detail.get("status")).lower() == "excluded"
        and clean_text(detail.get("cacheDecision")) == "cooldown_skip"
    )
    if (failed or cooling_down) and (succeeded or cooling_down):
        return "partial"
    if failed >= total:
        return "failed"
    return ""


def provider_partial_failure_summary(
    details: list[dict[str, object]], errors: list[str]
) -> dict[str, object] | None:
    if not errors:
        return None
    total = len(details)
    failed = len(errors)
    succeeded = sum(1 for detail in details if clean_text(detail.get("status")).lower() == "ok")
    http_429 = sum(1 for error in errors if re.search(r"\b429\b", clean_text(error)))
    summary = f"{failed}/{total} boards failed"
    if http_429:
        summary += f" ({http_429} HTTP 429)"
    return {
        "summary": summary,
        "failedBoards": failed,
        "totalBoards": total,
        "succeededBoards": succeeded,
        "skippedBoards": max(0, total - failed - succeeded),
        "rateLimitedBoards": http_429,
        "http429Count": http_429,
    }


def run_registry_entries_source(
    *,
    registry_entries_fn: Callable[[str], list[dict[str, Any]]],
    registry_key: str,
    source_name: str,
    adapter_name: str,
    run_entry: Callable[..., tuple[list[Any], dict[str, object], str | None]],
    set_diagnostics: Callable[..., None],
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
    source_state_rows: dict[str, dict[str, object]] | None = None,
    force_refresh_all: bool = False,
) -> list[Any]:
    """Iterate ``registry_key`` entries, aggregating jobs, errors, and details.

    Every per-entry runner shares this shape: run one registry source, collect
    its report, accumulate rows and error text, remember the first provider URL
    for diagnostics, then either return the jobs or raise the collected errors.
    """
    jobs: list[Any] = []
    errors: list[str] = []
    details: list[dict[str, object]] = []
    provider_url = ""
    for source in registry_entries_fn(registry_key):
        source_jobs, entry_report, error_text = run_entry(
            source,
            fetch_text=fetch_text,
            timeout_s=timeout_s,
            retries=retries,
            backoff_s=backoff_s,
            source_state_rows=source_state_rows,
            force_refresh_all=force_refresh_all,
        )
        if not clean_text(entry_report.get("sourceId")):
            entry_report["sourceId"] = clean_text(source.get("id"))
        details.append(entry_report)
        jobs.extend(source_jobs)
        if error_text:
            errors.append(error_text)
            provider_url = provider_url or clean_text(entry_report.get("providerUrl"))

    partial_failure = provider_partial_failure_summary(details, errors)
    family_status = provider_family_status(details, errors)
    diagnostics_kwargs: dict[str, Any] = {
        "adapter": adapter_name,
        "studio": "multiple",
        "provider_url": provider_url,
        "details": details,
        "partial_errors": errors,
        "family_status": family_status,
    }
    if partial_failure is not None:
        diagnostics_kwargs["partial_failure"] = partial_failure
    set_diagnostics(source_name, **diagnostics_kwargs)
    return jobs


def apply_parser_stats(entry_report: dict[str, object], stats: Mapping[str, Any]) -> None:
    """Copy a parser's raw/dropped accounting onto its entry report.

    ``fetchedCount`` is the rows the source returned, not the rows that survived, so a
    board whose rows were all filtered reads ``fetchedCount == rawCount`` with
    ``droppedCount`` and ``dropReasons`` instead of looking like an empty board.
    """
    raw_count = int(stats.get("rawCount") or 0)
    entry_report["rawCount"] = raw_count
    entry_report["fetchedCount"] = raw_count
    entry_report["keptCount"] = int(stats.get("keptCount") or 0)
    dropped_count = int(stats.get("droppedCount") or 0)
    if dropped_count:
        entry_report["droppedCount"] = dropped_count
        entry_report["dropReasons"] = dict(stats.get("dropReasons") or {})


def skip_provider_for_cache(entry_report: dict[str, object]) -> bool:
    if entry_report["cacheDecision"] not in {"skip_fresh", "cooldown_skip"}:
        return False
    entry_report["status"] = "excluded"
    entry_report["error"] = entry_report["cacheDecisionReason"]
    entry_report["exclusionReason"] = f"cache_{entry_report['cacheDecisionReason']}"
    return True


def _validators_were_earned_here(state_entry: dict[str, Any] | None, url: str) -> bool:
    stored_url = clean_text((state_entry or {}).get("lastFetchUrl"))
    if not stored_url or not clean_text(url):
        return False
    return normalize_url(stored_url) == normalize_url(url)


def provider_revalidate_not_modified(
    *,
    entry_report: dict[str, object],
    url: str,
    timeout_s: int,
    source_name: str,
    source_state_rows: dict[str, dict[str, object]] | None,
    revalidate_url: Callable[..., dict[str, Any]] = conditional_revalidate_url,
) -> bool:
    if entry_report["cacheDecision"] != "revalidate_only":
        return False
    state_entry = (
        (source_state_rows or {}).get(source_name) if isinstance(source_state_rows, dict) else {}
    )
    if probe_retirement_active(state_entry):
        # This feed answered a past conditional request with 200 and the same tag it was
        # sent, so a HEAD here only delays the read that has to happen anyway.
        return False
    sent_etag = clean_text((state_entry or {}).get("lastHttpEtag"))
    sent_last_modified = clean_text((state_entry or {}).get("lastHttpLastModified"))
    if (sent_etag or sent_last_modified) and not _validators_were_earned_here(state_entry, url):
        # These tags belong to another URL -- or predate the state recording which one --
        # so a 304 here would skip the read this board actually needs. Read it instead;
        # that response replaces the tags and records their endpoint.
        return False
    revalidate = revalidate_url(
        url,
        timeout_s,
        etag=sent_etag,
        last_modified=sent_last_modified,
    )
    apply_conditional_revalidate_result(
        entry_report,
        revalidate,
        sent_etag=sent_etag,
        sent_last_modified=sent_last_modified,
    )
    if not bool(revalidate.get("notModified")):
        return False
    entry_report["status"] = "excluded"
    entry_report["error"] = "not_modified_304"
    entry_report["exclusionReason"] = "cache_not_modified_304"
    entry_report["cacheDecisionReason"] = "not_modified_304"
    return True
