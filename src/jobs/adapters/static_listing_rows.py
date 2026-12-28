"""Static listing parsed and rendered row assembly.

AI boundary owns: converting listing HTML into parsed rows and rendered card rows, adding detail
links, collecting listing candidates, and emitting listing-only meta.
AI boundary implement in: this leaf for row assembly; state helpers come from
``static_listing_state.py``. Seam: parser/detail helpers are resolved at call time so tests can
patch them.
"""

from __future__ import annotations

import re
import time
from dataclasses import dataclass
from html import unescape
from typing import Any
from urllib.parse import urlparse

from src.jobs.adapters.html_parsers import (
    strip_html_text,
)
from src.jobs.adapters.plugins.static._heuristics import detect_js_shell
from src.jobs.adapters.plugins.static._rendered_cards import extract_rendered_card_jobs
from src.jobs.adapters.plugins.static._runner import (
    looks_like_listing_role_title,
    static_listing_anchor_link,
    static_listing_job_row,
)
from src.jobs.adapters.plugins.static.embedded_json import extract_embedded_json_rows
from src.jobs.adapters.plugins.static.rendered_json import (
    describe_capture,
    extract_rendered_json_rows,
)
from src.jobs.adapters.static_detail_heuristics import (
    add_detail_link,
    is_probable_job_detail_url,
)
from src.jobs.adapters.static_listing_common import (
    _EXPECTED_STATIC_LISTING_FETCH_FALLBACK_EXCEPTIONS,
    StaticDetailCandidate,
    _is_expected_static_listing_fetch_fallback,
)
from src.jobs.adapters.static_listing_state import (
    _append_detail_candidate,
    _is_provisional_static_artifact_row,
    _needs_detail_location_resolution,
)
from src.jobs.adapters.static_runtime_support import (
    is_fetchable_http_url,
    remember_static_deadline_kind,
    safe_url_for_error,
    static_deadline_error_token,
)
from src.jobs.common.browser_fallback_policy import (
    claim_source_run_browser_fallback_attempt,
    source_run_browser_fallback_block_reason,
)
from src.jobs.common.config import (
    GUEST_JUNK_GUARD_ENABLED,
    PROVISIONAL_CARD_FALLBACK_ENABLED,
    STATIC_INLINE_DETAIL_FANOUT_ENABLED,
    STATIC_SHELL_DETAIL_SKIP_ENABLED,
)
from src.jobs.common.non_job_rows import looks_like_non_job_link
from src.jobs.common.origin_junk import is_junk_provenance_row
from src.jobs.page_gating import (
    looks_like_job_title_candidate,
    looks_like_static_parser_noise_title,
)
from src.jobs.text_utils import clean_text, normalize_url
from src.shared.http_batch import fetch_pages_batched
from src.shared.regex import find_urls_in_text

from .static_runtime import StaticSourceContext


def _source_studio(ctx: StaticSourceContext) -> str:
    return clean_text(ctx.source.get("studio")) or ctx.company or ctx.source_name


# pure — reads ctx field
def _source_label(ctx: StaticSourceContext) -> str:
    return clean_text(ctx.source.get("name")) or ctx.company or ctx.source_name


_LIST_ONLY_HEADING_TAG_RE = re.compile(r"(?is)<(h[2-4])[^>]*>(.*?)</\1>")
# Backreference end tag (mirrors the no-openings/probe strip patterns): pairs each
# start tag with its OWN end tag (no script/style cross-pairing) and tolerates
# loose end tags like ``</script >`` (CodeQL py/bad-tag-filter #121/#129).
_LIST_ONLY_SCRIPT_STYLE_RE = re.compile(r"(?is)<(script|style)\b[^>]*>.*?</\1\s*>")
_LIST_ONLY_MIN_JOB_LIKE_HEADINGS = 2
_LIST_ONLY_MAX_ANCHORED_ROWS = 50


# pure — heading scan
def _job_like_heading_titles(listing_html: str) -> list[str]:
    """Distinct job-title-looking headings from a block-structured listing."""
    titles: list[str] = []
    seen: set[str] = set()
    page_html = _LIST_ONLY_SCRIPT_STYLE_RE.sub(" ", listing_html or "")
    for match in _LIST_ONLY_HEADING_TAG_RE.finditer(page_html):
        title = clean_text(unescape(strip_html_text(match.group(2) or "")))
        key = title.casefold()
        if not title or key in seen:
            continue
        if not looks_like_listing_role_title(title):
            continue
        seen.add(key)
        titles.append(title)
    return titles


# mutation — appends generic list-only rows
def _append_block_title_fallback_rows(
    ctx: StaticSourceContext,
    listing_htmls: list[str],
    page_url: str,
) -> int:
    """Generic list-only recovery for block-structured listings with no detail links.

    When the listing page parses job-title-looking headings but exposes no per-role
    links (and the generic JSON-LD / rendered-card / detail-link paths found nothing),
    emit one query-anchored row per distinct job-like heading. This recovers boards
    like Upsurge's without a per-host plugin; ``static_listing_anchor_link`` keeps the
    rows distinct through URL normalization (see WP9 for why query anchors, not
    fragments).
    """
    titles: list[str] = []
    seen_titles: set[str] = set()
    for listing_html in listing_htmls:
        for title in _job_like_heading_titles(listing_html):
            key = title.casefold()
            if key in seen_titles:
                continue
            seen_titles.add(key)
            titles.append(title)
    if len(titles) < _LIST_ONLY_MIN_JOB_LIKE_HEADINGS:
        return 0
    source_id = clean_text(ctx.source.get("id")) or ctx.source_name
    studio = _source_studio(ctx)
    appended = 0
    for title in titles[:_LIST_ONLY_MAX_ANCHORED_ROWS]:
        link = static_listing_anchor_link(page_url, title)
        if not link or link in ctx.seen_links:
            continue
        ctx.seen_links.add(link)
        row = static_listing_job_row(
            source_id=source_id,
            link=link,
            title=title,
            company=studio,
        )
        row["source"] = _source_label(ctx)
        ctx.jobs.append(row)
        appended += 1
    return appended


# mutation — modifies in-place state
def _append_parsed_listing_rows(
    ctx: StaticSourceContext,
    listing_html: str,
    page_url: str,
    detail_links: list[StaticDetailCandidate],
    detail_seen: set[str],
) -> tuple[int, int]:
    emitted_count = 0
    provisional_count = 0
    from src.jobs.adapters import html_parsers

    parsed = html_parsers.parse_jobpostings_from_html(
        listing_html,
        base_url=page_url,
        fallback_company=ctx.company,
        fallback_source_id_prefix=f"static:{ctx.source_name}",
    )
    for row in parsed:
        link = normalize_url(row.get("jobLink"))
        if GUEST_JUNK_GUARD_ENABLED and is_junk_provenance_row(row, source=ctx.source):
            ctx.stats["junk_provenance_rows_dropped"] = (
                int(ctx.stats.get("junk_provenance_rows_dropped") or 0) + 1
            )
            continue
        if _is_provisional_static_artifact_row(row):
            provisional_count += 1
            if link:
                _append_detail_candidate(
                    detail_links,
                    detail_seen,
                    ctx.seen_links,
                    candidate_url=link,
                    anchor_text=clean_text(row.get("title")),
                    depth=0,
                    parent_url=page_url,
                    ctx=ctx,
                )
            continue
        if looks_like_non_job_link(link):
            continue
        if looks_like_static_parser_noise_title(clean_text(row.get("title"))):
            continue
        if not link or link in ctx.seen_links:
            continue
        ctx.seen_links.add(link)
        row["adapter"] = "static"
        row["studio"] = _source_studio(ctx)
        ctx.jobs.append(row)
        emitted_count += 1
    return emitted_count, provisional_count


# pure — reads ctx field
def _append_embedded_json_rows(
    ctx: StaticSourceContext,
    listing_html: str,
    page_url: str,
) -> int:
    """Lane 2.5: rows from JSON embedded in the listing, when anchors carry none.

    Emitted like the parsed listing rows (full rows, no detail fetch), and never into
    ``listing_htmls``: the fingerprint hashes that list, so a synthetic entry would
    change it.
    """
    emitted = 0
    for row in extract_embedded_json_rows(
        listing_html,
        board_url=page_url,
        fallback_company=ctx.company,
    ):
        link = normalize_url(row.get("jobLink"))
        if not link or link in ctx.seen_links or looks_like_non_job_link(link):
            continue
        if GUEST_JUNK_GUARD_ENABLED and is_junk_provenance_row(row, source=ctx.source):
            ctx.stats["junk_provenance_rows_dropped"] = (
                int(ctx.stats.get("junk_provenance_rows_dropped") or 0) + 1
            )
            continue
        if looks_like_static_parser_noise_title(clean_text(row.get("title"))):
            continue
        ctx.seen_links.add(link)
        row["adapter"] = "static"
        row["studio"] = _source_studio(ctx)
        ctx.jobs.append(row)
        emitted += 1
    if emitted:
        ctx.stats["embedded_json_rows_found"] = (
            int(ctx.stats.get("embedded_json_rows_found") or 0) + emitted
        )
    return emitted


def _detail_host_shell_skipped(ctx: StaticSourceContext, link: str) -> bool:
    """True when this detail's host already burned its 2 shell strikes."""
    host = (urlparse(link).hostname or "").lower()
    return ctx.detail_shell_strikes.get(host, 0) >= 2


# mutation — modifies in-place state
def _fetch_rendered_detail_rows(
    ctx: StaticSourceContext,
    link: str,
    title: str,
    source_budget_s: int,
    prefetched: _InlinePrefetch | None = None,
) -> list[Any]:
    from src.jobs.adapters import static_detail_heuristics_entry

    if not is_fetchable_http_url(link):
        ctx.stats["non_fetchable_detail_url_errors_skipped"] = (
            int(ctx.stats.get("non_fetchable_detail_url_errors_skipped") or 0) + 1
        )
        ctx.warnings.append(
            f"static:{ctx.source_name}:{safe_url_for_error(link)}: skipped non-fetchable URL"
        )
        return []

    # Bandai 2026-09-14 shell-skip: rendered-card verification fetches each
    # card's detail page; on JS-shell-CDN hosts (hrmos tenants) every fetch
    # returns a shell the parser can only reject, so 38 verifications burned
    # the whole source budget and killed the queued-candidate conversion with
    # it. After two verifications from one host produced "shell-shaped fetched
    # HTML AND zero parsed rows", skip the rest of that host's verifications
    # for this source's run — the caller's card-row fallback still emits the
    # rows, so output is unchanged while the budget goes to work that can pay.
    # Shell shape alone never strikes (the hrmos listing page carries Next.js
    # tokens yet is fully server-rendered); the pair is required.
    if STATIC_SHELL_DETAIL_SKIP_ENABLED and _detail_host_shell_skipped(ctx, link):
        ctx.stats["detail_shell_skipped"] = int(ctx.stats.get("detail_shell_skipped") or 0) + 1
        return []
    try:
        if prefetched is not None and prefetched.error is not None:
            # The prefetch already paid this page's attempt. Re-raise the same exception at the
            # row's turn so the accounting below and the caller's abort see the serial shape.
            raise prefetched.error
        detail_result = static_detail_heuristics_entry.process_detail_link(
            detail=link,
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
            prefetched_html=None if prefetched is None else prefetched.html,
            prefetched_cache_hit=False if prefetched is None else prefetched.cache_hit,
            prefetched_fetch_ms=None if prefetched is None else prefetched.fetch_ms,
        )
    except _EXPECTED_STATIC_LISTING_FETCH_FALLBACK_EXCEPTIONS as exc:
        if not _is_expected_static_listing_fetch_fallback(exc):
            raise
        # Count the attempt before re-raising: this rows flow re-verifies
        # rendered rows against their detail URLs, and the first failing detail
        # (e.g. Mundfish's HTTP 500 on /careers/…) otherwise aborts the source
        # with all-zero stats, so the taxonomy's details_broken signal can
        # never see the listing-live/details-dead evidence. The caller's
        # per-page catch turns the re-raise into the source's recorded error;
        # abort-on-first-failure semantics are unchanged.
        ctx.stats["detail_pages_visited"] += 1
        ctx.stats["detail_fetch_failed"] += 1
        raw_error = str(exc)
        remember_static_deadline_kind(ctx.entry_report, raw_error)
        ctx.errors.append(
            f"static:{ctx.source_name}:{safe_url_for_error(link)}: "
            f"{static_deadline_error_token(raw_error)}"
        )
        raise
    ctx.stats["detail_pages_visited"] += 1
    ctx.emit_source_progress(
        phase_key="static_detail_traversal",
        phase_label="Traversing detail pages",
        target_label=title or link or ctx.source_name,
        target_url=link,
    )
    ctx.stats["detail_fetch_ms"] += int(detail_result.get("fetchMs") or 0)
    rows = detail_result.get("rows") or []
    if STATIC_SHELL_DETAIL_SKIP_ENABLED and not rows and not detail_result.get("cacheHit"):
        # Strike predicate: the verification produced zero usable rows (post
        # noise-filter — the bandai trace shape had the shell parse to chrome
        # junk rows that were then rejected) AND the fetched HTML is
        # shell-shaped. The shell test is the discriminator: shell-shaped HTML
        # cannot carry server-rendered job content, so the fetch was futile by
        # construction. Classify the same document process_detail_link just
        # fetched (shared normalized-URL cache) — this read is free.
        request = ctx.html_fetcher.build_request(link)
        fetched_html = ""
        if request is not None:
            with ctx.html_fetcher._fetch_cache_lock:
                fetched_html = ctx.html_fetcher._fetch_cache.get(request.normalized_url, "")
        if fetched_html and detect_js_shell(fetched_html):
            host = (urlparse(link).hostname or "").lower()
            strikes = ctx.detail_shell_strikes.get(host, 0) + 1
            ctx.detail_shell_strikes[host] = strikes
            ctx.stats["detail_shell_strikes"] = int(ctx.stats.get("detail_shell_strikes") or 0) + 1
    return rows


# mutation — modifies in-place state
def _append_rendered_detail_rows(ctx: StaticSourceContext, rows: list[Any]) -> int:
    emitted_count = 0
    for emitted_row in rows:
        if not isinstance(emitted_row, dict):
            continue
        if looks_like_static_parser_noise_title(clean_text(emitted_row.get("title"))):
            continue
        if looks_like_non_job_link(normalize_url(emitted_row.get("jobLink"))):
            continue
        emitted_row["source"] = _source_label(ctx)
        emitted_row["studio"] = _source_studio(ctx)
        ctx.jobs.append(emitted_row)
        emitted_count += 1
    return emitted_count


_RENDERED_SKIP = "skip"
_RENDERED_EMIT = "emit"
_RENDERED_VERIFY = "verify"
_RENDERED_VERIFY_PROVISIONAL = "verify_provisional"
_RENDERED_QUEUE = "queue"


@dataclass(frozen=True)
class _RenderedRowPlan:
    action: str
    title: str = ""
    link: str = ""
    job_like: bool = False
    junk: bool = False


# pure — reads ctx field
def _plan_rendered_row(
    ctx: StaticSourceContext, raw_row: dict[str, Any]
) -> tuple[dict[str, Any], _RenderedRowPlan]:
    """The one place that decides what a rendered card row will do.

    Read twice: once by the concurrent prefetch to know which detail pages are about to be
    fetched, once by the row loop at the row's own turn. Both reads run this function, so the
    prefetch cannot disagree with the loop about *which* cards verify; and because the loop
    re-plans against the state it has reached, a prefetched page the loop then skips costs a
    request and nothing else. Returns the row copy the caller should emit, not the raw dict.
    """
    row = dict(raw_row)
    if clean_text(row.pop("_renderedCardMode", "")) == "fallback":
        return row, _RenderedRowPlan(_RENDERED_SKIP)
    if GUEST_JUNK_GUARD_ENABLED and is_junk_provenance_row(row, source=ctx.source):
        return row, _RenderedRowPlan(_RENDERED_SKIP, junk=True)
    row["adapter"] = "static"
    row["studio"] = _source_studio(ctx)
    row["source"] = _source_label(ctx)
    title = clean_text(row.get("title"))
    link = normalize_url(row.get("jobLink"))
    location_hint = clean_text(row.pop("_locationHint", ""))
    if looks_like_non_job_link(link) or looks_like_static_parser_noise_title(title):
        return row, _RenderedRowPlan(_RENDERED_SKIP)
    if _is_provisional_static_artifact_row(row):
        # Bandai 2026-09-14 fallback parity: the provisional demotion used
        # to be unconditional — queued as a detail candidate and nothing
        # else — so when the conversion stage died (the 38 sibling detail
        # verifications burning the source budget), the card's posting
        # died with it even though the card itself carried the evidence.
        # Verify inline against the card's own detail URL first; on empty
        # result, fall back to the card row exactly like the non-provisional
        # lane's `if row:` arm. Probable-detail URLs only (the traversal
        # candidate fan-out already bounds improbable URLs by cap); no
        # job-like gate — the bandai shape is non-job-like under the same
        # language-shape misclassification this fallback protects, and the
        # non-provisional lane already verifies non-job-like titles first.
        if (
            link
            and PROVISIONAL_CARD_FALLBACK_ENABLED
            and is_probable_job_detail_url(
                link,
                ctx.source,
                default_path_tokens=ctx.runtime_config.default_path_tokens,
                default_query_keys=ctx.runtime_config.default_query_keys,
            )
            and not _detail_host_shell_skipped(ctx, link)
        ):
            return row, _RenderedRowPlan(_RENDERED_VERIFY_PROVISIONAL, title, link)
        return row, _RenderedRowPlan(_RENDERED_QUEUE, title, link)
    if not link or link in ctx.seen_links:
        return row, _RenderedRowPlan(_RENDERED_SKIP)
    job_like = looks_like_job_title_candidate(title)
    needs_lookup = (not job_like) or _needs_detail_location_resolution(row, link, location_hint)
    if not needs_lookup:
        return row, _RenderedRowPlan(_RENDERED_EMIT, title, link, job_like=True)
    return row, _RenderedRowPlan(_RENDERED_VERIFY, title, link, job_like=job_like)


# mutation — modifies in-place state
def _append_rendered_row(
    ctx: StaticSourceContext,
    raw_row: dict[str, Any],
    source_budget_s: int,
    page_url: str,
    detail_links: list[StaticDetailCandidate],
    detail_seen: set[str],
    prefetch: dict[str, Any] | None = None,
) -> tuple[int, bool, int]:
    row, plan = _plan_rendered_row(ctx, raw_row)
    if plan.junk:
        ctx.stats["junk_provenance_rows_dropped"] = (
            int(ctx.stats.get("junk_provenance_rows_dropped") or 0) + 1
        )
        return 0, False, 0
    if plan.action == _RENDERED_SKIP:
        return 0, False, 0
    prefetched = (prefetch or {}).get(plan.link) if plan.link else None
    if plan.action == _RENDERED_QUEUE:
        # A demoted card without a URL still counts as a provisional row; it just has
        # nothing to queue.
        if plan.link:
            _append_detail_candidate(
                detail_links,
                detail_seen,
                ctx.seen_links,
                candidate_url=plan.link,
                anchor_text=plan.title,
                depth=0,
                parent_url=page_url,
                ctx=ctx,
            )
        return 0, False, 1
    if plan.action == _RENDERED_EMIT:
        ctx.seen_links.add(plan.link)
        ctx.jobs.append(row)
        return 1, True, 0
    if plan.action == _RENDERED_VERIFY_PROVISIONAL:
        # The listing-only rendered meta ("detailFetchRequired: False")
        # must not stamp over a page that just did detail work.
        ctx.stats["provisional_inline_verified"] = (
            int(ctx.stats.get("provisional_inline_verified") or 0) + 1
        )
        detail_rows = _fetch_rendered_detail_rows(
            ctx, plan.link, plan.title, source_budget_s, prefetched=prefetched
        )
        if detail_rows:
            ctx.seen_links.add(plan.link)
            return _append_rendered_detail_rows(ctx, detail_rows), True, 0
        ctx.stats["provisional_card_fallback_emitted"] = (
            int(ctx.stats.get("provisional_card_fallback_emitted") or 0) + 1
        )
        row["provisionalCardFallback"] = True
        ctx.seen_links.add(plan.link)
        ctx.jobs.append(row)
        return 1, False, 0
    emitted_rows = _fetch_rendered_detail_rows(
        ctx, plan.link, plan.title, source_budget_s, prefetched=prefetched
    )
    if emitted_rows:
        ctx.seen_links.add(plan.link)
        return _append_rendered_detail_rows(ctx, emitted_rows), plan.job_like, 0
    if row:
        ctx.jobs.append(row)
        return 1, False, 0
    return 0, False, 0


# mutation — modifies in-place state
def _rendered_json_capture(
    ctx: StaticSourceContext, page_url: str
) -> tuple[str, str, list[tuple[str, str]]]:
    """Run the capture seam under the source budget, or report why it did not run.

    Split out so the lane below reads as what it is -- a guarded emit -- rather than as budget
    arithmetic and browser plumbing with a row loop buried inside it.
    """
    capture = ctx.run_deps.try_playwright_json
    if not callable(capture):
        return "", "", []
    blocked = source_run_browser_fallback_block_reason(ctx.entry_report)
    if blocked:
        ctx.entry_report["browserFallbackSkippedReason"] = blocked
        return "", "", []
    if ctx.source_deadline and time.perf_counter() >= ctx.source_deadline:
        return "", "source budget exhausted before the rendered-json lane", []
    budget_s = max(3, min(int(ctx.run_deps.timeout_s or 0) or 25, 25))
    claim_source_run_browser_fallback_attempt(ctx.entry_report)
    try:
        html, error, payloads = capture(page_url, budget_s)
    except (OSError, RuntimeError, ValueError) as exc:
        return "", f"rendered json capture failed: {exc}", []
    return str(html or ""), str(error or ""), list(payloads or [])


def _append_rendered_json_rows(
    ctx: StaticSourceContext,
    page_url: str,
) -> int:
    """Lane 2.6: rows from the JSON a page's own app fetched while rendering.

    The last lane, run only when the anchors, the embedded JSON and the rendered card all
    found nothing. It is the most expensive per source -- a browser render that settles and
    intercepts responses -- so it earns its place only on a board whose openings are in an XHR
    and nowhere else: Feishu's board answers ``POST /api/v1/search/job_post/count`` and its
    rendered markup holds no job links at all.

    Rows go out through the same guards as every other lane, and the game's row filter still
    runs at the boundary, so a board's back-office roles are dropped here exactly as they
    would be on any other path.
    """
    _html, error, payloads = _rendered_json_capture(ctx, page_url)
    if payloads:
        ctx.stats["rendered_json_payloads_captured"] = int(
            ctx.stats.get("rendered_json_payloads_captured") or 0
        ) + len(payloads)
    if not payloads:
        if error:
            ctx.errors.append(f"rendered json capture failed for {page_url}: {error}")
        return 0
    emitted = 0
    for row in extract_rendered_json_rows(
        payloads,
        board_url=page_url,
        fallback_company=ctx.company,
    ):
        link = normalize_url(row.get("jobLink"))
        if not link or link in ctx.seen_links or looks_like_non_job_link(link):
            continue
        if GUEST_JUNK_GUARD_ENABLED and is_junk_provenance_row(row, source=ctx.source):
            ctx.stats["junk_provenance_rows_dropped"] = (
                int(ctx.stats.get("junk_provenance_rows_dropped") or 0) + 1
            )
            continue
        if looks_like_static_parser_noise_title(clean_text(row.get("title"))):
            continue
        ctx.seen_links.add(link)
        row["adapter"] = "static"
        row["studio"] = _source_studio(ctx)
        ctx.jobs.append(row)
        emitted += 1
    if emitted:
        ctx.stats["rendered_json_rows_found"] = (
            int(ctx.stats.get("rendered_json_rows_found") or 0) + emitted
        )
        ctx.warnings.append(
            f"rendered json rows from {describe_capture(payloads) or 'captured payloads'}"
        )
    return emitted


@dataclass(frozen=True)
class _InlinePrefetch:
    """One card's already-paid detail fetch, or the attempt that failed."""

    html: str = ""
    cache_hit: bool = False
    fetch_ms: int = 0
    error: BaseException | None = None


class _InlineDetailPrefetcher:
    """Pay for the detail pages the card loop is about to reach, one lane-window ahead.

    The loop calls :meth:`window` at each card before planning it, so the fetch can never run
    ahead of the cards the loop is about to consume. That is the difference between a bounded
    lookahead and an up-front page-wide prefetch: on a 350-card board whose source budget dies
    at card 40, the page-wide version paid for hundreds of pages the serial lane never reached
    (measured on the 2026-10-30 smoke: +54% requests, fewer pages visited), while this one
    pays at most ``lanes - 1`` beyond the card that died.

    A page the batch never got to is deliberately *not* recorded as a failure: the loop fetches
    it itself, so a budget death still surfaces as the serial lane's ``TimeoutError`` at the
    serial lane's card. A page the batch did run and that failed keeps its original exception
    and is re-raised by the row, preserving the serial abort and its accounting.
    """

    __slots__ = ("_ctx", "_rows", "_lanes", "_planned", "_abandoned", "prefetched")

    def __init__(self, ctx: StaticSourceContext, rendered_rows: list[Any], lanes: int) -> None:
        self._ctx = ctx
        self._rows = rendered_rows
        self._lanes = max(1, int(lanes))
        self._planned: set[str] = set()
        self._abandoned = False
        self.prefetched: dict[str, _InlinePrefetch] = {}

    def window(self, index: int) -> None:
        """Ensure the cards in ``[index, index + lanes)`` have their detail HTML paid for."""
        ctx = self._ctx
        if self._abandoned or ctx.remaining_budget_s() <= 0 or ctx.failure_budget_exhausted():
            return
        planned: list[tuple[str, str]] = []
        for raw_row in self._rows[index : index + self._lanes]:
            if not isinstance(raw_row, dict):
                continue
            _row, plan = _plan_rendered_row(ctx, raw_row)
            if plan.action not in (_RENDERED_VERIFY, _RENDERED_VERIFY_PROVISIONAL):
                continue
            if not plan.link or plan.link in self._planned:
                continue
            if _detail_host_shell_skipped(ctx, plan.link):
                continue
            self._planned.add(plan.link)
            planned.append((plan.link, plan.title))
        if not planned:
            return

        outcomes: dict[str, _InlinePrefetch] = {}

        def _fetch(
            job: dict[str, Any],
            url: str,
            timeout_s: int,
            *,
            outcomes: dict[str, _InlinePrefetch] = outcomes,
        ) -> str:
            del job, timeout_s
            started = time.perf_counter()
            try:
                html, cache_hit = ctx.html_fetcher.fetch_html_cached(
                    url,
                    remaining_budget_s=ctx.remaining_budget_s(),
                    retries_override=ctx.run_deps.retries,
                )
            except _EXPECTED_STATIC_LISTING_FETCH_FALLBACK_EXCEPTIONS as exc:
                # The shapes the batch turns into per-row failures; the row re-raises this
                # same object later, so its classification and message stay the serial's.
                outcomes[url] = _InlinePrefetch(error=exc)
                raise
            outcomes[url] = _InlinePrefetch(
                html=html,
                cache_hit=bool(cache_hit),
                fetch_ms=int((time.perf_counter() - started) * 1000),
            )
            return html

        try:
            results = fetch_pages_batched(
                ctx.run_deps.timeout_s,
                [{"url": url, "payload": title} for url, title in planned],
                sync_fetch=_fetch,
                total_concurrency=len(planned),
                per_host_concurrency=len(planned),
                deadline_monotonic=float(ctx.source_deadline),
            )
        except Exception:
            # A shape the batch refuses is the serial lane's to raise, at the row that reaches it.
            self._abandoned = True
            return
        failed = False
        for result in results:
            url = clean_text(result.get("url"))
            outcome = outcomes.get(url)
            if outcome is None:
                continue
            self.prefetched[url] = outcome
            if not result.get("ok"):
                failed = True
        if failed:
            # The serial lane aborts on the first failing card; do not prefetch past it.
            self._abandoned = True


def _inline_detail_prefetcher(
    ctx: StaticSourceContext, rendered_rows: list[Any]
) -> _InlineDetailPrefetcher | None:
    """The prefetcher, or None when the flag is off or the shape cannot overlap."""
    if not STATIC_INLINE_DETAIL_FANOUT_ENABLED:
        return None
    lanes = max(1, int(ctx.runtime_config.static_detail_concurrency or 1))
    if lanes < 2 or len(rendered_rows) < 2:
        return None
    return _InlineDetailPrefetcher(ctx, rendered_rows, lanes)


def _append_rendered_card_rows(
    ctx: StaticSourceContext,
    listing_html: str,
    page_url: str,
    source_budget_s: int,
    detail_links: list[StaticDetailCandidate],
    detail_seen: set[str],
) -> tuple[int, bool, int]:
    # The source clock is handed to the parse itself: a rendered-card parse is pure
    # CPU, so the per-row guard below cannot stop one oversized document.
    rendered_rows = extract_rendered_card_jobs(
        listing_html,
        page_url=page_url,
        company=ctx.company,
        source_id=clean_text(ctx.source.get("id")) or ctx.source_name,
        allow_any_anchor=True,
        deadline_monotonic=float(ctx.source_deadline),
    )
    if rendered_rows:
        # Stamp the board's visible card count before per-row verification:
        # a first-row detail failure aborts this loop, and the taxonomy's
        # details_broken signal needs the listing-live evidence (how many
        # job-like cards the live board showed) to classify the split.
        ctx.entry_report["listingJobsFound"] = int(
            ctx.entry_report.get("listingJobsFound") or 0
        ) + len(rendered_rows)
    emitted_count = 0
    has_job_like_title = False
    provisional_count = 0
    # The window is advanced from inside the loop, one card at a time, so the fan-out can
    # only ever be `lanes - 1` cards ahead of the row it is about to emit.
    prefetcher = _inline_detail_prefetcher(ctx, rendered_rows)
    for index, raw_row in enumerate(rendered_rows):
        # Budget guard (2026-10-23): per-row verification is the only network
        # work in this lane, and it had no checkpoint. Lanterns ran 588 s
        # against a 90 s budget because the guard inside process_detail_link
        # only fires on the *next* call — the loop kept starting another row.
        # Stopping here is coverage-neutral: the overshoot already ended the
        # source with whatever it had after the same budget.
        if ctx.remaining_budget_s() <= 0:
            ctx.stop_for_budget_exhaustion(target_url=page_url)
            break
        if prefetcher is not None:
            prefetcher.window(index)
        count, job_like, provisional = _append_rendered_row(
            ctx,
            raw_row,
            source_budget_s,
            page_url,
            detail_links,
            detail_seen,
            None if prefetcher is None else prefetcher.prefetched,
        )
        emitted_count += count
        has_job_like_title = has_job_like_title or (job_like and count > 0)
        provisional_count += provisional
    return emitted_count, has_job_like_title, provisional_count


# mutation — modifies in-place state
def _record_listing_only_rendered_meta(ctx: StaticSourceContext) -> None:
    ctx.source["_staticPluginMeta"] = {
        "detailFetchRequired": False,
        "detailTraversalMode": "listing_only",
    }
    ctx.emit_heartbeat()


# mutation — modifies in-place state
def _add_listing_detail_link(
    ctx: StaticSourceContext,
    detail_links: list[StaticDetailCandidate],
    detail_seen: set[str],
    candidate_url: str,
    anchor_text: str,
    enforce_heuristics: bool,
    page_url: str,
) -> None:
    dead_listing_count_before = int(ctx.link_rejections.get("dead_listing_page", 0))
    new_links: list[tuple[str, str]] = []
    add_detail_link(
        new_links,
        detail_seen,
        ctx.seen_links,
        ctx.link_rejections,
        candidate_url=candidate_url,
        anchor_text=anchor_text,
        enforce_heuristics=enforce_heuristics,
        page_url=page_url,
        source=ctx.source,
        default_path_tokens=ctx.runtime_config.default_path_tokens,
        default_query_keys=ctx.runtime_config.default_query_keys,
    )
    for detail_url, detail_title in new_links:
        detail_links.append(
            StaticDetailCandidate(
                url=detail_url,
                title=clean_text(detail_title),
                depth=0,
                parent_url=page_url,
            )
        )
    if (
        int(ctx.link_rejections.get("dead_listing_page", 0)) > dead_listing_count_before
        and len(ctx.dead_listing_page_examples) < 5
    ):
        ctx.dead_listing_page_examples.append(f"{candidate_url} | {ctx.company}")


# mutation — modifies in-place state
def _collect_listing_detail_links(
    ctx: StaticSourceContext,
    detail_links: list[StaticDetailCandidate],
    detail_seen: set[str],
    listing_html: str,
    page_url: str,
) -> None:
    pattern = (
        r'(?is)<(?:div|tr)[^>]*class=["\'][^"\']*job-listing-item[^"\']*["\']'
        r"[^>]*>(.*?)</(?:div|tr)>"
    )
    for row_match in re.finditer(pattern, listing_html):
        row_html = row_match.group(1) or ""
        link_match = re.search(r'(?is)<a[^>]+href=["\']([^"\']+)["\'][^>]*>(.*?)</a>', row_html)
        if not link_match:
            continue
        anchor_text = strip_html_text(re.sub(r"(?is)<[^>]+>", " ", link_match.group(2) or ""))
        _add_listing_detail_link(
            ctx,
            detail_links,
            detail_seen,
            clean_text(link_match.group(1)),
            anchor_text,
            False,
            page_url,
        )
    for match in re.finditer(r'(?is)<a[^>]+href=["\']([^"\']+)["\'][^>]*>(.*?)</a>', listing_html):
        anchor_text = strip_html_text(re.sub(r"(?is)<[^>]+>", " ", match.group(2) or ""))
        _add_listing_detail_link(
            ctx,
            detail_links,
            detail_seen,
            clean_text(match.group(1)),
            anchor_text,
            True,
            page_url,
        )
    for raw in find_urls_in_text(listing_html):
        _add_listing_detail_link(
            ctx,
            detail_links,
            detail_seen,
            clean_text(raw),
            "",
            True,
            page_url,
        )


# mutation — modifies in-place state
def _extract_listing_candidates(
    ctx: StaticSourceContext,
    *,
    page_url: str,
    source_budget_s: int,
    listing_htmls: list[str],
) -> tuple[int, list[StaticDetailCandidate], int]:
    detail_links: list[StaticDetailCandidate] = []
    detail_seen: set[str] = set()
    listing_jobs_found = 0
    provisional_rows_found = 0
    for listing_html in listing_htmls:
        ctx.emit_heartbeat()
        parsed_count, parsed_provisional = _append_parsed_listing_rows(
            ctx,
            listing_html,
            page_url,
            detail_links,
            detail_seen,
        )
        listing_jobs_found += parsed_count
        provisional_rows_found += parsed_provisional
        if listing_jobs_found == 0:
            # Lane 2.5: boards whose listings are embedded JSON rather than anchors.
            listing_jobs_found += _append_embedded_json_rows(ctx, listing_html, page_url)
        if listing_jobs_found == 0:
            rendered_count, has_job_like_title, rendered_provisional = _append_rendered_card_rows(
                ctx,
                listing_html,
                page_url,
                source_budget_s,
                detail_links,
                detail_seen,
            )
            listing_jobs_found += rendered_count
            provisional_rows_found += rendered_provisional
            if listing_jobs_found > 0 and has_job_like_title and provisional_rows_found == 0:
                # Provisional inline verifications performed detail fetches —
                # stamping listing_only over them would misreport the run.
                if not int(ctx.stats.get("provisional_inline_verified") or 0):
                    _record_listing_only_rendered_meta(ctx)
                continue
        _collect_listing_detail_links(
            ctx,
            detail_links,
            detail_seen,
            listing_html,
            page_url,
        )
    if (
        listing_jobs_found == 0
        and not detail_links
        and not provisional_rows_found
        and int(ctx.link_rejections.get("dead_listing_page", 0)) <= 0
    ):
        # Generic list-only fallback: block-structured listing with job-like headings
        # but no detail links (e.g. a server-rendered board with no per-role URLs).
        fallback_count = _append_block_title_fallback_rows(ctx, listing_htmls, page_url)
        if fallback_count:
            listing_jobs_found += fallback_count
            ctx.entry_report["classification"] = "ok_with_jobs"
            ctx.entry_report["extractorHint"] = "block_title_fallback"
    if listing_jobs_found == 0 and not detail_links:
        # Lane 2.6, last of all. The page produced no rows and left no detail link to
        # follow, so nothing cheaper remains: only a JSON payload the page fetched for itself
        # can still answer it. Placed after the detail-link collection and the block-title
        # fallback on purpose -- a board with anchors or a block-structured listing must never
        # pay for a settling browser render.
        listing_jobs_found += _append_rendered_json_rows(ctx, page_url)
    return listing_jobs_found, detail_links, provisional_rows_found
