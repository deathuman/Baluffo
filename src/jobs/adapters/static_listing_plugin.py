"""Static listing plugin fast path and static-artifact repair.

AI boundary owns: plugin context/registry invocation, empty-listing probing, static artifact
detail repair, plugin meta application, and the fast-path decision used by `process_static_source`.
AI boundary implement in: this leaf for plugin handling; state helpers come from
``static_listing_state.py`` and source labels from ``static_listing_rows.py``. Seam: detail/parser
helpers are resolved from their owner modules at call time so tests can patch them.
"""

from __future__ import annotations

import inspect
import time
from typing import Any
from urllib.parse import urlparse

from src.jobs.adapters.plugins import default_registry
from src.jobs.adapters.plugins.errors import NoPluginFoundError
from src.jobs.adapters.plugins.static._rendered_cards import can_handle_rendered_cards
from src.jobs.adapters.plugins.types import AdapterPluginContext
from src.jobs.adapters.static_listing_common import (
    _EXPECTED_STATIC_LISTING_FETCH_FALLBACK_EXCEPTIONS,
    _PLUGIN_STATIC_ARTIFACT_NESTED_DETAIL_LIMIT,
    _is_expected_static_listing_fetch_fallback,
)
from src.jobs.adapters.static_listing_rows import _source_label, _source_studio
from src.jobs.adapters.static_listing_state import (
    _apply_one_man_studio_cleanup,
    _complete_source_without_generic_flow,
    _is_provisional_static_artifact_row,
)
from src.jobs.adapters.static_runtime_support import (
    stamp_static_deadline_kind,
    static_deadline_error_token,
)
from src.jobs.adapters.static_zero_kept_guard import promote_clean_zero_kept
from src.jobs.common.browser_fallback_policy import browser_fallback_decision
from src.jobs.page_gating import (
    classify_job_page,
    looks_like_static_parser_noise_title,
)
from src.jobs.text_utils import clean_text, normalize_url
from src.shared.dead_listing import mark_dead_listing_failure

from .static_runtime import StaticSourceContext, drop_non_game_rows, drop_non_job_rows


def _static_plugin_context(ctx: StaticSourceContext) -> AdapterPluginContext | None:
    host = ""
    if ctx.pages:
        try:
            parsed = urlparse(clean_text(ctx.pages[0]) or "")
            host = (parsed.netloc or "").strip().lower()
        except ValueError:
            pass
    plugin_identity = host or ctx.source_name
    if host == "jobs.jobvite.com" and ctx.pages:
        plugin_identity = clean_text(ctx.pages[0]) or plugin_identity
    if plugin_identity == "example.com" and not clean_text(ctx.source.get("id")):
        return None
    return AdapterPluginContext(
        family="static",
        adapter_key="static",
        source_identity=plugin_identity,
    )


def static_board_renders_cards(ctx: StaticSourceContext) -> bool:
    """Whether the rendered-cards plugin is what reads this board.

    Those listings are JS shells: an unchanged document says nothing about the rows the
    page renders, so a 304 cannot vouch for the jobs and these boards keep the full read.
    """
    plugin_ctx = _static_plugin_context(ctx)
    return plugin_ctx is not None and can_handle_rendered_cards(plugin_ctx)


# network — calls plugin.run() with HTTP fetch
def _invoke_static_plugin(
    ctx: StaticSourceContext,
    plugin: Any,
    *,
    network_bookings: dict[str, int] | None = None,
) -> list[dict[str, Any]]:
    """Run the plugin with its network callables timed.

    ponytail: measurement only. The plugin fast path did its own fetching and parsing
    inside `plugin.run()` and booked neither, so 603 of 2,316 static sources were 85%
    unattributed in the 2026-10-07 replay (59 of 163 minutes invisible). Every plugin's
    network goes through `fetch_text` or `fetch_html_cached`, so wrapping those two
    attributes yields an honest split without touching any plugin: network time reaches
    `listing_fetch_ms`, and the remainder of the invocation is the plugin's parsing.
    """
    from src.jobs.adapters import html_parsers
    from src.jobs.adapters.static_listing_flow import record_listing_read_validators

    fetch_text = ctx.run_deps.fetch_text
    fetch_html_cached = ctx.html_fetcher.fetch_html_cached
    if network_bookings is not None:
        fetch_text = _booked_fetch_text(ctx, fetch_text, network_bookings)
        fetch_html_cached = _booked_fetch_html_cached(ctx, fetch_html_cached, network_bookings)
    captured: dict[str, dict[str, str]] = {}
    fetch_html_cached = _capturing_fetch_html_cached(ctx, fetch_html_cached, captured)

    jobs = list(
        plugin.run(
            fetch_text=fetch_text,
            timeout_s=ctx.run_deps.timeout_s,
            retries=ctx.run_deps.retries,
            backoff_s=ctx.run_deps.backoff_s,
            heartbeat_callback=ctx.run_deps.heartbeat_callback,
            pages=ctx.pages,
            source_row=ctx.source,
            parse_jobpostings_from_html=html_parsers.parse_jobpostings_from_html,
            fetch_html_cached=fetch_html_cached,
            maybe_fetch_kojima_job_listing_html=html_parsers.maybe_fetch_kojima_job_listing_html,
            try_playwright=ctx.guarded_try_playwright(),
        )
    )
    record_listing_read_validators(ctx, captured)
    return jobs


def _book_network_elapsed(bookings: dict[str, int], started: float) -> None:
    bookings["ms"] = int(bookings.get("ms") or 0) + int((time.perf_counter() - started) * 1000)


def _booked_fetch_text(
    ctx: StaticSourceContext,
    fetch_text: Any,
    bookings: dict[str, int],
) -> Any:
    def _wrapped(url: str, timeout_s: int, *args: Any, **kwargs: Any) -> Any:
        started = time.perf_counter()
        try:
            return fetch_text(url, timeout_s, *args, **kwargs)
        finally:
            _book_network_elapsed(bookings, started)
            ctx.stats["listing_fetch_ms"] = int(ctx.stats.get("listing_fetch_ms") or 0) + int(
                (time.perf_counter() - started) * 1000
            )

    return _wrapped


def _booked_fetch_html_cached(
    ctx: StaticSourceContext,
    fetch_html_cached: Any,
    bookings: dict[str, int],
) -> Any:
    def _wrapped(*args: Any, **kwargs: Any) -> Any:
        started = time.perf_counter()
        try:
            return fetch_html_cached(*args, **kwargs)
        finally:
            _book_network_elapsed(bookings, started)
            ctx.stats["listing_fetch_ms"] = int(ctx.stats.get("listing_fetch_ms") or 0) + int(
                (time.perf_counter() - started) * 1000
            )

    return _wrapped


def _accepts_capture_kwarg(fetch: Any) -> bool:
    try:
        parameters = inspect.signature(fetch).parameters
    except (TypeError, ValueError):
        return False
    return "capture_headers" in parameters or any(
        parameter.kind is inspect.Parameter.VAR_KEYWORD for parameter in parameters.values()
    )


def _capturing_fetch_html_cached(
    ctx: StaticSourceContext, fetch_html_cached: Any, captured: dict[str, dict[str, str]]
) -> Any:
    """Record the validators a plugin's own listing GET response carried.

    Plugins read their listing through the cached fetch, so the response that
    produced the rows is the one that can seed revalidation -- the same rule the
    generic runner applies to its own listing fetches. Only configured pages are
    watched, and a cache hit saw no response this run, so it records nothing.
    """
    configured = {clean_text(page) for page in ctx.pages if clean_text(page)}
    if not configured or not _accepts_capture_kwarg(fetch_html_cached):
        return fetch_html_cached

    def _wrapped(url: str, *args: Any, **kwargs: Any) -> Any:
        key = clean_text(url)
        if key not in configured:
            return fetch_html_cached(url, *args, **kwargs)
        sink: dict[str, str] = {}
        result = fetch_html_cached(url, *args, capture_headers=sink, **kwargs)
        was_cached = isinstance(result, tuple) and len(result) > 1 and bool(result[1])
        if not was_cached and sink:
            captured[key] = dict(sink)
        return result

    return _wrapped


# mutation — copies measured fetch/pagination counts from plugin meta
def _apply_static_plugin_fetch_stats(ctx: StaticSourceContext, plugin_meta: dict[str, Any]) -> None:
    if "pagesFetched" in plugin_meta:
        ctx.stats["listing_pages_fetched"] = max(0, int(plugin_meta.get("pagesFetched") or 0))
    pages_not_fetched = max(0, int(plugin_meta.get("paginationPagesNotFetched") or 0))
    if "paginationPagesNotFetched" in plugin_meta:
        ctx.stats["pagination_pages_not_fetched"] = pages_not_fetched
    if pages_not_fetched > 0 or bool(plugin_meta.get("paginationTruncated")):
        ctx.entry_report["paginationTruncated"] = True
        if pages_not_fetched > 0:
            ctx.entry_report["paginationPagesNotFetched"] = pages_not_fetched
    if "totalReported" in plugin_meta:
        ctx.entry_report["totalReported"] = max(0, int(plugin_meta.get("totalReported") or 0))


# mutation — sets ctx.entry_report meta fields
def _apply_static_plugin_meta(ctx: StaticSourceContext, plugin_meta: dict[str, Any]) -> None:
    ctx.entry_report["classification"] = clean_text(plugin_meta.get("classification"))
    ctx.entry_report["browserFallbackRecommended"] = bool(
        plugin_meta.get("browserFallbackRecommended")
    )
    ctx.entry_report["extractorHint"] = clean_text(plugin_meta.get("extractorHint"))
    if plugin_meta.get("emptyConfirmed"):
        ctx.entry_report["emptyConfirmed"] = True
    ats_links = plugin_meta.get("atsLinks")
    if isinstance(ats_links, list):
        ctx.entry_report["atsLinks"] = [clean_text(v) for v in ats_links if clean_text(v)][:5]
    dead_listing_count = int(plugin_meta.get("deadListingPageCount") or 0)
    if dead_listing_count > 0:
        ctx.entry_report["deadListingPageCount"] = dead_listing_count
    dead_listing_examples = plugin_meta.get("deadListingPageExamples")
    if isinstance(dead_listing_examples, list) and dead_listing_examples:
        cleaned_examples = [clean_text(v) for v in dead_listing_examples if clean_text(v)][:5]
        ctx.dead_listing_page_examples[:] = cleaned_examples
        ctx.entry_report["deadListingPageExamples"] = cleaned_examples
    meta_error = clean_text(plugin_meta.get("error"))
    if meta_error and not ctx.entry_report.get("error"):
        ctx.entry_report["error"] = meta_error
    _apply_static_plugin_fetch_stats(ctx, plugin_meta)


# network + mutation — reclassifies empty listings
def _probe_empty_plugin_listing(ctx: StaticSourceContext, classification: str) -> str:
    if classification in {"dead_listing_page", "empty_confirmed"} or not ctx.pages:
        return classification
    probe_page = clean_text(ctx.pages[0])
    if not probe_page:
        return classification
    try:
        probe_html, _ = ctx.html_fetcher.fetch_html_cached(
            probe_page,
            remaining_budget_s=float(ctx.run_deps.timeout_s or 1),
        )
    except _EXPECTED_STATIC_LISTING_FETCH_FALLBACK_EXCEPTIONS as exc:
        if not _is_expected_static_listing_fetch_fallback(exc):
            raise
        probe_html = ""
    if not probe_html:
        return classification
    job_like, gate_reason = classify_job_page(
        probe_html,
        probe_page,
        profile=ctx.source if isinstance(ctx.source, dict) else None,
    )
    if job_like or gate_reason != "dead_listing_page":
        return classification
    ctx.entry_report.update(
        {
            "classification": "dead_listing_page",
            "browserFallbackRecommended": False,
            "browserEscalationEligible": False,
            "deadListingPageCount": max(1, int(ctx.entry_report.get("deadListingPageCount") or 0)),
        }
    )
    ctx.entry_report.pop("browserEscalationEligibilityReason", None)
    if len(ctx.dead_listing_page_examples) < 5:
        ctx.dead_listing_page_examples.append(f"{probe_page} | {ctx.company}")
    ctx.entry_report["deadListingPageExamples"] = ctx.dead_listing_page_examples
    return "dead_listing_page"


# mutation — sets errors/warnings on ctx.entry_report
def _record_empty_plugin_result(ctx: StaticSourceContext) -> None:
    classification = clean_text(ctx.entry_report.get("classification"))
    empty_confirmed = bool(ctx.entry_report.get("emptyConfirmed")) or (
        classification == "empty_confirmed"
    )
    browser_recommended = bool(ctx.entry_report.get("browserFallbackRecommended"))
    classification = _probe_empty_plugin_listing(ctx, classification)
    if int(ctx.entry_report.get("deadListingPageCount") or 0) > 0:
        classification = "dead_listing_page"
        ctx.entry_report["classification"] = classification
    # S7 (Konami 2026-09-12): consult the guard before every short-circuit —
    # the stale-detail demotion lives inside the guard, so the dead-listing
    # short-circuit used to shadow it for nav-only listings (the documented
    # trusted-empty + stale-link-404 shape). Promote first; fall through to the
    # unchanged dead-listing / empty-confirmed outcomes when it declines.
    # Fail-closed: without the demotable shape plus emptiness evidence the
    # guard returns False and every prior outcome is preserved byte-for-byte.
    # A live-200 read that proves its own emptiness (explicit no-openings
    # marker or a prior clean zero read) is an observed-empty board, not an
    # error — promotes to ok/0 so the availability drain can retire the
    # source's rows.
    if promote_clean_zero_kept(ctx):
        return
    if classification == "dead_listing_page":
        mark_dead_listing_failure(ctx.entry_report)
        return
    if empty_confirmed:
        return
    ctx.entry_report["status"] = "error"
    if not ctx.entry_report.get("error"):
        ctx.entry_report["error"] = "no jobs extracted from source pages"
    final_error = clean_text(ctx.entry_report.get("error"))
    stamp_static_deadline_kind(ctx.entry_report, final_error)
    ctx.entry_report["error"] = static_deadline_error_token(final_error)
    if browser_recommended:
        warn_page = clean_text(ctx.pages[0]) if ctx.pages else ""
        ctx.warnings.append(
            f"static:{ctx.source_name}:{warn_page}: {ctx.entry_report.get('error')}"
        )
    else:
        ctx.errors.append(f"static:{ctx.source_name}: {ctx.entry_report.get('error')}")


def _plugin_static_artifact_detail_result(
    ctx: StaticSourceContext, *, detail: str, title: str, source_budget_s: int
) -> dict[str, Any]:
    from src.jobs.adapters import static_detail_heuristics_entry

    try:
        result = static_detail_heuristics_entry.process_detail_link(
            detail=detail,
            detail_title=title,
            static_source_time_budget_s=source_budget_s,
            deadline_monotonic=float(ctx.source_deadline),
            fetch_html_cached=ctx.html_fetcher.fetch_html_cached,
            timeout_s=ctx.run_deps.timeout_s,
            detail_retries=ctx.run_deps.retries,
            company=ctx.company,
            source_name=ctx.source_name,
            source=ctx.source,
            ignored_link_titles=ctx.ignored_link_titles,
            default_path_tokens=ctx.runtime_config.default_path_tokens,
            default_query_keys=ctx.runtime_config.default_query_keys,
        )
    except _EXPECTED_STATIC_LISTING_FETCH_FALLBACK_EXCEPTIONS as exc:
        if not _is_expected_static_listing_fetch_fallback(exc):
            raise
        ctx.warnings.append(f"static:{ctx.source_name}:{detail}: artifact repair failed: {exc}")
        return {}
    ctx.stats["detail_pages_visited"] += 1
    ctx.stats["detail_fetch_ms"] += int(result.get("fetchMs") or 0)
    return result


def _append_repaired_plugin_rows(
    ctx: StaticSourceContext,
    target: list[dict[str, Any]],
    rows: list[Any],
    seen_links: set[str],
) -> int:
    appended = 0
    for raw_row in rows:
        if not isinstance(raw_row, dict) or _is_provisional_static_artifact_row(raw_row):
            continue
        if looks_like_static_parser_noise_title(clean_text(raw_row.get("title"))):
            continue
        row = dict(raw_row)
        link = normalize_url(row.get("jobLink"))
        if link:
            if link in seen_links:
                continue
            seen_links.add(link)
        row["adapter"] = "static"
        row["source"] = _source_label(ctx)
        row["studio"] = _source_studio(ctx)
        target.append(row)
        appended += 1
    return appended


def _repair_plugin_static_artifact_rows(
    ctx: StaticSourceContext, plugin_jobs: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    if not plugin_jobs:
        return plugin_jobs
    source_budget_s = int(
        getattr(ctx.runtime_config, "static_source_time_budget_s", 0)
        or max(5, int(ctx.run_deps.timeout_s or 5) * 2)
    )
    repaired: list[dict[str, Any]] = []
    seen_repaired_links: set[str] = set()
    for raw_row in plugin_jobs:
        if not isinstance(raw_row, dict):
            continue
        row = dict(raw_row)
        if not _is_provisional_static_artifact_row(row):
            _append_repaired_plugin_rows(ctx, repaired, [row], seen_repaired_links)
            continue
        link = normalize_url(row.get("jobLink"))
        title = clean_text(row.get("title"))
        if not link:
            continue
        detail_result = _plugin_static_artifact_detail_result(
            ctx, detail=link, title=title, source_budget_s=source_budget_s
        )
        if _append_repaired_plugin_rows(
            ctx, repaired, detail_result.get("rows") or [], seen_repaired_links
        ):
            continue
        nested_links = list(detail_result.get("nestedDetailLinks") or [])
        nested_capped = max(0, len(nested_links) - _PLUGIN_STATIC_ARTIFACT_NESTED_DETAIL_LIMIT)
        if nested_capped:
            ctx.stats["detail_candidates_capped"] = (
                int(ctx.stats.get("detail_candidates_capped") or 0) + nested_capped
            )
        for nested in nested_links[:_PLUGIN_STATIC_ARTIFACT_NESTED_DETAIL_LIMIT]:
            nested_link = normalize_url((nested or {}).get("url"))
            if not nested_link or nested_link == link:
                continue
            nested_result = _plugin_static_artifact_detail_result(
                ctx,
                detail=nested_link,
                title=clean_text((nested or {}).get("title")),
                source_budget_s=source_budget_s,
            )
            _append_repaired_plugin_rows(
                ctx, repaired, nested_result.get("rows") or [], seen_repaired_links
            )
    return repaired


# mutation — finalizes plugin job results on ctx
def _finalize_plugin_fast_path(
    ctx: StaticSourceContext,
    plugin_jobs: list[dict[str, Any]],
    plugin_meta: dict[str, Any] | None,
    *,
    plugin_name: str,
) -> None:
    original_plugin_count = len(plugin_jobs)
    plugin_jobs = _repair_plugin_static_artifact_rows(ctx, plugin_jobs)
    _apply_one_man_studio_cleanup(ctx, plugin_jobs)
    ctx.emit_heartbeat()
    ctx.jobs.extend(plugin_jobs)
    # Studio Gloam's dedicated bundle extractor and the Game Jobs board plugin
    # have already selected game-industry rows. Keep their confirmed craft roles
    # even where the common title vocabulary cannot classify them; every other
    # plugin still uses the shared feed filter.
    if plugin_name not in {"studiogloam", "gamejobs_work"}:
        drop_non_game_rows(ctx)
    drop_non_job_rows(ctx)
    ctx.entry_report["fetchedCount"] = len(ctx.pages)
    ctx.entry_report["keptCount"] = ctx.current_source_kept_count()
    rejected_static_artifacts = max(0, original_plugin_count - len(plugin_jobs))
    if rejected_static_artifacts:
        ctx.entry_report["staticArtifactRowsRejected"] = rejected_static_artifacts
    if plugin_meta is not None:
        _apply_static_plugin_meta(ctx, plugin_meta)
    if plugin_jobs:
        ctx.entry_report["status"] = "ok"
        ctx.entry_report["error"] = ""
        return
    if plugin_meta is None or (original_plugin_count and rejected_static_artifacts):
        ctx.entry_report["status"] = "error"
        if not ctx.entry_report.get("error"):
            ctx.entry_report["error"] = "no jobs extracted from source pages"
        return
    _record_empty_plugin_result(ctx)


# orchestration — plugin selection + invoke + finalize
def _run_plugin_fast_path(ctx: StaticSourceContext) -> bool:
    plugin_ctx = _static_plugin_context(ctx)
    if plugin_ctx is None:
        return False
    try:
        plugin, selection = default_registry.select(plugin_ctx)
        network_bookings: dict[str, int] = {"ms": 0}
        invoke_started = time.perf_counter()
        plugin_jobs = _invoke_static_plugin(ctx, plugin, network_bookings=network_bookings)
        # The remainder of the invocation is the plugin's own parsing work. Book it so
        # the fast path is attributed the same way the generic funnel is.
        plugin_total_ms = int((time.perf_counter() - invoke_started) * 1000)
        parse_ms = max(0, plugin_total_ms - int(network_bookings.get("ms") or 0))
        ctx.stats["candidate_extraction_ms"] = (
            int(ctx.stats.get("candidate_extraction_ms") or 0) + parse_ms
        )
        plugin_meta = ctx.source.get("_staticPluginMeta") if isinstance(ctx.source, dict) else None
        _finalize_plugin_fast_path(
            ctx,
            plugin_jobs,
            plugin_meta if isinstance(plugin_meta, dict) else None,
            plugin_name=selection.plugin_name,
        )
        _complete_source_without_generic_flow(ctx)
        return True
    except NoPluginFoundError:
        return False


# pure — error text classification
def _should_try_listing_browser_fallback(
    url: str,
    error_text: str,
    *,
    anti_bot_browser_retry: bool = False,
    source_state: dict[str, Any] | None = None,
) -> tuple[bool, str]:
    return browser_fallback_decision(
        url,
        error_text,
        anti_bot_browser_retry=anti_bot_browser_retry,
        source_state=source_state,
    )


# pure — reads ctx field
