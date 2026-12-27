"""Static listing fetch runner.

AI boundary owns: `StaticFetchRunner` — listing batch fetch, browser fallback, HTML preparation,
listing-page extraction, and detail traversal kickoff.
AI boundary implement in: this leaf for the runner; traversal/rows/flow/plugin helpers come from
sibling leaves. Seam: parser/fetch helpers are resolved at call time so tests can patch them.
"""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import sys
import time
from collections.abc import Callable
from typing import Any
from urllib.parse import urljoin, urlparse

from src.jobs.adapters.ats_signature_routing import detect_ats_signature, extract_ats_route
from src.jobs.adapters.plugins.static._heuristics import (
    detect_cookie_challenge_shell,
    detect_js_shell,
)
from src.jobs.adapters.static_cookie_retry import cookie_retry_allowed_for_url
from src.jobs.adapters.static_detail_heuristics import (
    choose_detail_traversal_mode,
    is_probable_job_detail_url,
    source_detail_concurrency_for,
    source_detail_limit_for,
    source_detail_retries_for,
)
from src.jobs.adapters.static_listing_common import (
    _EXPECTED_STATIC_LISTING_FETCH_FALLBACK_EXCEPTIONS,
    _EXTERNAL_DETAIL_FANOUT_LINK_CAP,
    StaticDetailCandidate,
    _cap_external_detail_fanout,
    _careers_landing_url,
    _effective_timeout_or_raise,
    _is_expected_static_listing_fetch_fallback,
)
from src.jobs.adapters.static_listing_flow import (
    _finish_generic_source,
    record_listing_read_validators,
)
from src.jobs.adapters.static_listing_pagination import (
    STATIC_PAGINATION_FOLLOW_TIME_BUDGET_S,
    card_lane_render_skip_enabled,
    pagination_anchors_for_html,
)
from src.jobs.adapters.static_listing_plugin import _should_try_listing_browser_fallback
from src.jobs.adapters.static_listing_rows import _extract_listing_candidates
from src.jobs.adapters.static_listing_state import StaticListingStageState, _source_detail_key
from src.jobs.adapters.static_listing_traversal import (
    StaticDetailTraversalPlan,
    _run_static_detail_traversal,
)
from src.jobs.adapters.static_runtime_support import (
    _MAX_STATIC_REDIRECT_HOPS,
    effective_timeout_for_remaining_budget,
    is_fetchable_http_url,
    is_terminal_static_redirect,
    static_source_budget_exhausted,
)
from src.jobs.common.browser_fallback_policy import (
    browser_fallback_block_reason,
    claim_source_run_browser_fallback_attempt,
    source_run_browser_fallback_block_reason,
)
from src.jobs.common.config import STATIC_ASSET_URL_FILTER_ENABLED
from src.jobs.common.fetch import fetch_with_retries
from src.jobs.common.http import HttpStatusError
from src.jobs.models import RequestConfig
from src.jobs.page_gating import filter_listable_pages, looks_like_asset_url
from src.jobs.text_utils import clean_text
from src.scrapers.domain_profiles import domain_profile_for_url
from src.shared.http_batch import fetch_pages_batched
from src.shared.json_shapes import as_json_object as _as_dict
from src.shared.utils import now_iso

from ..common import config as common_config
from .static_runtime import StaticSourceContext, drop_non_game_rows, drop_non_job_rows

# S6 (Big Moxi 2026-09-12): rendered-empty confirmation bounds. A Playwright
# render of a JS-shell listing that surfaced at most this many visible-text
# characters is a provably empty board read (no hidden text surface); the
# stamp feeds the guard's two_rendered_empty_confirmations evidence kind.
_RENDERED_EMPTY_MAX_VISIBLE_CHARS = 240


def _rendered_visible_text_len(html: str) -> int:
    from src.jobs.adapters.html_parsers import strip_html_text

    return len(clean_text(strip_html_text(html or "")))


def _stored_detail_tail(state_entry: dict[str, Any] | None) -> list[str]:
    raw = (state_entry or {}).get("lastDetailTail") if isinstance(state_entry, dict) else None
    if not isinstance(raw, list):
        return []
    out: list[str] = []
    seen: set[str] = set()
    for item in raw:
        url = clean_text(item)
        if url and url not in seen:
            seen.add(url)
            out.append(url)
    return out


def _merge_detail_candidates(
    tail_candidates: list[StaticDetailCandidate],
    detail_links: list[StaticDetailCandidate],
) -> list[StaticDetailCandidate]:
    combined = list(tail_candidates)
    seen = {candidate.url for candidate in combined}
    for candidate in detail_links:
        if candidate.url not in seen:
            seen.add(candidate.url)
            combined.append(candidate)
    return combined


def _split_deferred_detail_urls(
    deferred_candidates: list[StaticDetailCandidate],
    stored_tail_set: set[str],
) -> tuple[list[str], list[str]]:
    tail_remaining: list[str] = []
    page_deferred: list[str] = []
    for candidate in deferred_candidates:
        url = clean_text(candidate.url)
        if not url:
            continue
        if url in stored_tail_set:
            tail_remaining.append(url)
        else:
            page_deferred.append(url)
    return tail_remaining, page_deferred


def _accepts_request_keyword(fetch: Callable[..., Any]) -> bool:
    """Whether this seam can carry a request config, and with it a header sink.

    A test double or custom fetcher shaped as ``(url, timeout)`` cannot, so the
    caller keeps its two-argument call and simply learns no validators -- the same
    fail-open the retry helper uses for the capture sink it passes through.
    """
    try:
        parameters = inspect.signature(fetch).parameters
    except (TypeError, ValueError):
        return False
    return "request" in parameters or any(
        parameter.kind is inspect.Parameter.VAR_KEYWORD for parameter in parameters.values()
    )


class StaticFetchRunner:
    # pure helper
    def __init__(self, ctx: StaticSourceContext) -> None:
        self.ctx = ctx
        self.config = ctx.runtime_config
        self.deps = ctx.run_deps
        self.entry_report = ctx.entry_report
        self.pages = ctx.pages
        self.progress_state = ctx.progress_state
        self.source_name = ctx.source_name
        self.stats = ctx.stats
        self.cleaned_pages = [clean_text(page) for page in ctx.pages if clean_text(page)]
        self.listing_batch_size = max(
            1,
            min(
                self.config.static_detail_concurrency,
                len(self.cleaned_pages) if self.cleaned_pages else 1,
            ),
        )
        self.stage_state = StaticListingStageState()
        self.stop_source = False
        # Asset-URL filter (2026-09-15): documents must never enter as listing
        # pages. The sms.playstation.com seed row carried five webpack bundle
        # URLs in its pages list — each was fetched every pass, detected as a
        # JS shell, and escalated to the browser fallback (52 dead escalations
        # in the 2026-09-15 full pass). Fail-open: unset the env var to restore
        # fetch-as-registered.
        if STATIC_ASSET_URL_FILTER_ENABLED:
            asset_pages = [page for page in self.cleaned_pages if looks_like_asset_url(page)]
            if asset_pages:
                self.stats["asset_listing_pages_filtered"] = len(asset_pages)
                self.ctx.warnings.append(
                    f"static:{self.source_name}: filtered "
                    f"{len(asset_pages)} static-asset URL(s) from listing pages"
                )
                self.cleaned_pages = filter_listable_pages(self.cleaned_pages)
        self.anti_bot_browser_retry = bool(ctx.source.get("antiBotBrowserRetry"))
        # hrmos pagination (2026-09-14): listing pages discovered from
        # ?page=N anchors queue behind the registry pages and are followed
        # within the same run (kill-switch + cap live in
        # static_listing_pagination.py).
        self.pending_listing_pages: list[str] = []
        # Built from the (asset-filtered) cleaned pages; the filter block
        # above must not assign this earlier or mypy flags a no-redef.
        self.seen_listing_pages: set[str] = set(self.cleaned_pages)
        self.pagination_discovered_count = 0
        # Measured time slice for discovered pagination pages; replaces the
        # former fixed 6-page cap. Tests can lower the budget or patch
        # _pagination_now to exercise the cut-off.
        self.pagination_time_budget_s = float(STATIC_PAGINATION_FOLLOW_TIME_BUDGET_S)
        self.pagination_follow_started: float | None = None
        # A static board's own listing read is the same observation a probe makes:
        # the response says which copy of the page is being served. Capturing it
        # here seeds the validators on the first read, so the first expired window
        # can answer 304 instead of spending itself learning a tag it just fetched.
        # Only configured pages are watched -- pagination pages are discovered per
        # run and detail pages are never asked conditionally.
        self._configured_pages: frozenset[str] = frozenset(self.cleaned_pages)
        self._listing_read_validators: dict[str, dict[str, str]] = {}
        tail_state = self._detail_tail_state_entry()
        self._detail_tail_pending: list[str] = [
            url for url in _stored_detail_tail(tail_state) if is_fetchable_http_url(url)
        ]
        self._detail_tail_since = clean_text(tail_state.get("lastDetailTailSince"))
        listing_async_fetch = ctx.run_deps.listing_async_fetch
        self._listing_async_accepts_request = bool(
            listing_async_fetch is not None and _accepts_request_keyword(listing_async_fetch)
        )

    def _detail_tail_state_entry(self) -> dict[str, Any]:
        """Read the tail from the state row this source's metrics use."""
        rows = self.deps.source_state_rows
        if isinstance(rows, dict):
            for key in (_source_detail_key(self.ctx), self.source_name):
                entry = rows.get(key)
                if isinstance(entry, dict):
                    return entry
        return self.ctx.state_entry if isinstance(self.ctx.state_entry, dict) else {}

    def _sync_detail_tail_from_report(self) -> None:
        """Keep the remaining tail across listing pages in one source run."""
        raw = self.entry_report.get("detailTail")
        if not isinstance(raw, list):
            return
        urls: list[str] = []
        seen: set[str] = set()
        for item in raw:
            url = clean_text(item)
            if url and url not in seen:
                seen.add(url)
                urls.append(url)
        self._detail_tail_pending = urls
        self._detail_tail_since = clean_text(self.entry_report.get("detailTailSince"))

    # pure helper
    def run(self) -> None:
        registry_batch_start = 0
        while not self.stop_source:
            if registry_batch_start < len(self.cleaned_pages):
                batch_start = registry_batch_start
                # Stride by the batch, not by one: `_build_listing_batch` returns
                # `listing_batch_size` pages from `batch_start`, so a +1 stride
                # re-fetched every tail page once per step (a five-page board paid
                # fifteen page reads instead of five). The discovered-pagination
                # loop this replaced used the same stride the old `range` did.
                registry_batch_start += self.listing_batch_size
                target_url = clean_text(self.cleaned_pages[batch_start]) or self.source_name
                listing_batch_jobs = self._build_listing_batch(batch_start)
            elif self.pending_listing_pages:
                if self._pagination_time_budget_exhausted():
                    break
                target_url = self.pending_listing_pages[0]
                listing_batch_jobs = self._build_discovered_listing_batch()
            else:
                break
            if self.stop_source or not listing_batch_jobs:
                break
            if self._page_budget_exhausted(
                target_url, self.config.static_source_time_budget_s, 1.0
            ):
                break
            self._run_listing_batch(listing_batch_jobs)
            if self._failure_budget_exhausted(target_url):
                break
        self._record_pagination_tail()
        drop_non_game_rows(self.ctx)
        drop_non_job_rows(self.ctx)
        _finish_generic_source(self.ctx, self.stage_state)

    # pure helper
    def _build_discovered_listing_batch(self) -> list[dict[str, Any]]:
        if not self.pending_listing_pages:
            return []
        page_url = clean_text(self.pending_listing_pages[0])
        if not page_url:
            self.pending_listing_pages.pop(0)
            return []
        domain_profile = domain_profile_for_url(page_url)
        source_budget_s = int(
            domain_profile.get("static_source_time_budget_s")
            or self.config.static_source_time_budget_s
        )
        self.ctx.sync_source_deadline(source_budget_s)
        if self._page_budget_exhausted(page_url, source_budget_s, 1.0):
            # Leave the page queued so _record_pagination_tail counts it.
            self.stop_source = True
            return []
        self.pending_listing_pages.pop(0)
        return [
            {
                "url": page_url,
                "payload": {
                    "domainProfile": domain_profile,
                    "sourceBudgetS": source_budget_s,
                },
            }
        ]

    # pure helper
    def _build_listing_batch(self, batch_start: int) -> list[dict[str, Any]]:
        listing_batch_jobs: list[dict[str, Any]] = []
        page_batch = self.cleaned_pages[batch_start : batch_start + self.listing_batch_size]
        for page_url in page_batch:
            domain_profile = domain_profile_for_url(page_url)
            source_budget_s = int(
                domain_profile.get("static_source_time_budget_s")
                or self.config.static_source_time_budget_s
            )
            self.ctx.sync_source_deadline(source_budget_s)
            if self._page_budget_exhausted(page_url, source_budget_s, 1.0):
                self.stop_source = True
                break
            listing_batch_jobs.append(
                {
                    "url": page_url,
                    "payload": {
                        "domainProfile": domain_profile,
                        "sourceBudgetS": source_budget_s,
                    },
                }
            )
        return listing_batch_jobs

    # pure helper
    def _page_budget_exhausted(self, page_url, source_budget_s, reserve_s) -> bool:
        if not static_source_budget_exhausted(
            deadline_monotonic=float(self.ctx.source_deadline),
            reserve_s=reserve_s,
        ):
            return False
        self.ctx.stop_for_budget_exhaustion(target_url=page_url)
        return True

    def _failure_budget_exhausted(self, page_url: str) -> bool:
        if not self.ctx.failure_budget_exhausted():
            return False
        self.ctx.stop_for_failure_budget(target_url=page_url)
        self.stop_source = True
        return True

    # mutation — modifies in-place state
    def _note_batch_outcome(self, results: list[dict[str, Any]], started: float) -> None:
        """Charge this batch's failed share of the wall to the source's failure budget.

        Charging only *wholly* failed batches made the budget inert: real stalls come in
        mixed batches, so a source could burn minutes and accrue nothing. Phase 1's first
        arm proved that -- `on-1` recorded **0** budget rows across 499 failures.

        The charge is ``elapsed x failed / total``, which is the failed share of the batch's
        own clock, because the returned rows carry no per-page timing. A wholly failed batch
        therefore still pays its full elapsed time (the replay's assumption), while a live
        fanout pays only for its failing rows and can never be charged for work it delivered.
        """
        total = len(results)
        if not total:
            return
        failed = sum(1 for result in results if not bool(result.get("ok")))
        if not failed:
            return
        self.ctx.record_failed_attempt((time.perf_counter() - started) * failed / total)

    # network — makes HTTP requests
    def _fetch_listing_html_sync(
        self,
        url: str,
        *,
        effective_timeout_s: int,
        capture_headers: dict[str, str] | None = None,
    ) -> str:
        current_url = url
        for hop in range(_MAX_STATIC_REDIRECT_HOPS):
            hop_capture: dict[str, str] | None = {} if capture_headers is not None else None
            try:
                text = fetch_with_retries(
                    current_url,
                    self.deps.fetch_text,
                    timeout_s=effective_timeout_s,
                    retries=self.deps.retries if hop == 0 else 0,
                    backoff_s=self.deps.backoff_s,
                    capture_headers=hop_capture,
                )
                if capture_headers is not None and hop_capture:
                    capture_headers.update(hop_capture)
                return text
            except HttpStatusError as exc:
                if int(exc.code) not in {301, 302, 303, 307, 308}:
                    raise
                if urljoin(current_url, exc.location or "") == current_url and (
                    cookie_retry_allowed_for_url(current_url)
                ):
                    # S4: an allowlisted same-URL bounce is the geo/consent-cookie
                    # shape; the base lane cannot carry cookies, so finish the
                    # chain through the S4 cookie-jar lane (terminal errors keep
                    # the retry-exhausted marker so classification never changes).
                    request = self.ctx.html_fetcher.build_request(url, retries_override=0)
                    if request is not None:
                        retry_text, _visited, _cached = (
                            self.ctx.html_fetcher._cookie_jar_retry_fetch(request)
                        )
                        return retry_text
                    raise
                current_url = self.ctx.html_fetcher._safe_redirect_url(current_url, exc.location)
        raise RuntimeError(f"Static redirect chain exceeded for {url}")

    # network — makes HTTP requests
    def _listing_fetch_timeout(self, batch_job: dict[str, Any]) -> int:
        payload = _as_dict(batch_job.get("payload") if isinstance(batch_job, dict) else {})
        source_budget_s = int(
            payload.get("sourceBudgetS") or self.config.static_source_time_budget_s
        )
        self.ctx.sync_source_deadline(source_budget_s)
        return _effective_timeout_or_raise(
            timeout_s=self.deps.timeout_s,
            remaining_budget_s=self.ctx.remaining_budget_s(),
            source_budget_s=source_budget_s,
        )

    # mutation — modifies in-place state
    def _record_fetch_meta(
        self, url, started, timeout_s, fallback_used, fallback_error, fallback_succeeded
    ) -> None:
        self.stage_state.record_batch_meta(
            url,
            durationMs=int((time.perf_counter() - started) * 1000),
            timeoutS=timeout_s,
            cacheHit=False,
            browserFallbackUsed=fallback_used,
            browserFallbackSucceeded=fallback_succeeded,
            browserFallbackError=fallback_error,
        )

    # mutation — modifies in-place state
    def _note_listing_fetch_failure(self, err_str: str, attempted: bool, reason: str) -> None:
        if not attempted:
            if reason != "timeout":
                return
            self.stage_state.note_terminal_reason("listing_timeout", self.ctx)
            return
        blocked = "403" in err_str or (
            self.anti_bot_browser_retry
            and ("429" in err_str or "too many requests" in err_str.lower())
        )
        terminal_reason = "blocked_after_browser_fallback" if blocked else "browser_fallback_empty"
        self.stage_state.note_terminal_reason(terminal_reason, self.ctx)

    # mutation — modifies in-place state
    def _log_playwright_fallback(
        self, url: str, reason: str, html: str, budget_s: int, error: str
    ) -> None:
        print(
            f"[static] playwright_fallback_used url={url!r} reason={reason} "
            f"budget_s={budget_s} got_html={bool(html)} error={clean_text(error)!r}",
            file=sys.stderr,
            flush=True,
        )

    # pure — display helper
    def _listing_position_label(self) -> str:
        return f"Listing {self.progress_state['listingPagesVisited']}/{max(1, len(self.pages))}"

    # network — makes HTTP requests
    def _fetch_listing_job(self, batch_job: dict[str, Any], url: str, _timeout_s: int) -> str:
        del _timeout_s
        fetch_started = time.perf_counter()
        effective_timeout_s = self._listing_fetch_timeout(batch_job)
        html = ""
        browser_fallback_attempted = False
        browser_fallback_error = ""
        capture: dict[str, str] | None = {} if url in self._configured_pages else None
        try:
            html = self._fetch_listing_html_sync(
                url, effective_timeout_s=effective_timeout_s, capture_headers=capture
            )
        except _EXPECTED_STATIC_LISTING_FETCH_FALLBACK_EXCEPTIONS as exc:
            if not _is_expected_static_listing_fetch_fallback(exc):
                raise
            html, browser_fallback_attempted, browser_fallback_error = self._sync_browser_fallback(
                url, str(exc)
            )
        if capture is not None:
            self._capture_listing_read_validators(url, capture)
        self._record_fetch_meta(
            url,
            fetch_started,
            effective_timeout_s,
            browser_fallback_attempted,
            browser_fallback_error,
            bool(html and browser_fallback_attempted),
        )
        return html

    # pure — policy decision for one page's browser fallback
    def _browser_fallback_decision(self, url: str, err_str: str) -> tuple[bool, str]:
        blocked = source_run_browser_fallback_block_reason(self.entry_report)
        if blocked:
            return False, blocked
        return _should_try_listing_browser_fallback(
            url,
            err_str,
            anti_bot_browser_retry=self.anti_bot_browser_retry,
            source_state=self.ctx.state_entry,
        )

    # network — makes HTTP requests
    def _sync_browser_fallback(self, url: str, err_str: str) -> tuple[str, bool, str]:
        html = ""
        fallback_error = ""
        should_fallback, reason = self._browser_fallback_decision(url, err_str)
        if reason in {
            "dns_error",
            "ssl_certificate_error",
            "http_5xx",
            "json_api_url",
            "source_cooldown_active",
            "non_browser_fixable",
        }:
            self.entry_report["browserFallbackSkippedReason"] = reason
        try_playwright = self.deps.try_playwright
        browser_budget_s = 0
        if should_fallback and try_playwright is not None:
            browser_budget_s = effective_timeout_for_remaining_budget(
                timeout_s=self.deps.timeout_s,
                remaining_budget_s=self.ctx.remaining_budget_s(),
            )
        attempted = bool(try_playwright is not None and should_fallback and browser_budget_s > 0)
        if attempted:
            assert try_playwright is not None
            self.stage_state.increment_browser_fallbacks()
            claim_source_run_browser_fallback_attempt(self.entry_report)
            result = try_playwright(url, browser_budget_s)
            html, fallback_error = result
            if reason in {"403", "429", "timeout"}:
                self.entry_report["browserFallbackTrigger"] = reason
            if html:
                self.entry_report["browserFallbackUsed"] = True
            if fallback_error:
                self.entry_report["browserFallbackAttemptError"] = clean_text(fallback_error)
                fallback_cause = getattr(result, "lane_cause", "")
                if fallback_cause:
                    self.entry_report["browserFallbackLastError"] = fallback_cause
            self._log_playwright_fallback(url, reason, html, browser_budget_s, fallback_error)
        elif should_fallback:
            skipped_reason = (
                "browser_helper_unavailable"
                if try_playwright is None
                else "source_budget_exhausted"
            )
            self.entry_report["browserFallbackSkippedReason"] = skipped_reason
            print(
                f"[static] playwright_fallback_skipped url={url!r} reason={reason} "
                f"budget_s={browser_budget_s} skipped_reason={skipped_reason}",
                file=sys.stderr,
                flush=True,
            )
        if not html:
            self._note_listing_fetch_failure(err_str, attempted, reason)
            raise RuntimeError(err_str)
        return html, attempted, fallback_error

    # network — makes HTTP requests
    async def _fetch_listing_job_async(self, client, batch_job, url, _timeout_s):
        del _timeout_s
        fetch_started = time.perf_counter()
        effective_timeout_s = self._listing_fetch_timeout(batch_job)
        html = ""
        browser_fallback_attempted = False
        browser_fallback_error = ""
        capture: dict[str, str] | None = {} if url in self._configured_pages else None
        try:
            if self.deps.listing_async_fetch is None:
                html = await asyncio.to_thread(
                    self._fetch_listing_html_sync,
                    url,
                    effective_timeout_s=effective_timeout_s,
                    capture_headers=capture,
                )
            else:
                current_url = url
                html = ""
                s4_bounce_continue_used = False
                for _hop in range(_MAX_STATIC_REDIRECT_HOPS):
                    hop_capture = {} if capture is not None else None
                    try:
                        if self._listing_async_accepts_request:
                            html = await self.deps.listing_async_fetch(
                                client,
                                batch_job,
                                current_url,
                                effective_timeout_s,
                                request=RequestConfig(
                                    timeout_s=effective_timeout_s,
                                    capture_response_headers=hop_capture,
                                ),
                            )
                        else:
                            html = await self.deps.listing_async_fetch(
                                client,
                                batch_job,
                                current_url,
                                effective_timeout_s,
                            )
                        if capture is not None and hop_capture:
                            capture.update(hop_capture)
                        break
                    except HttpStatusError as exc:
                        if int(exc.code) not in {301, 302, 303, 307, 308}:
                            raise
                        if urljoin(current_url, exc.location or "") == current_url and (
                            cookie_retry_allowed_for_url(current_url)
                        ):
                            # S4: allowlisted same-URL bounce (geo/consent cookie).
                            # The shared batch client stores the bounce's
                            # Set-Cookie, so re-issuing the identical request
                            # carries it — _safe_redirect_url would raise the
                            # loop error on exactly this shape.
                            s4_bounce_continue_used = True
                            continue
                        current_url = self.ctx.html_fetcher._safe_redirect_url(
                            current_url, exc.location
                        )
                else:
                    raise RuntimeError(
                        f"Static redirect chain exceeded for {url}"
                        + (" (cookie-jar retry exhausted)" if s4_bounce_continue_used else "")
                    )
        except _EXPECTED_STATIC_LISTING_FETCH_FALLBACK_EXCEPTIONS as exc:
            if not _is_expected_static_listing_fetch_fallback(exc):
                raise
            html, browser_fallback_attempted, browser_fallback_error = await asyncio.to_thread(
                self._sync_browser_fallback, url, str(exc)
            )
        if capture is not None:
            self._capture_listing_read_validators(url, capture)
        self._record_fetch_meta(
            url,
            fetch_started,
            effective_timeout_s,
            browser_fallback_attempted,
            browser_fallback_error,
            bool(html and browser_fallback_attempted),
        )
        return html

    # mutation — records what a listing GET's own response published
    def _capture_listing_read_validators(self, page_url: str, captured: dict[str, str]) -> None:
        key = clean_text(page_url)
        if key not in self._configured_pages or not captured:
            return
        self._listing_read_validators[key] = dict(captured)

    # mutation — reports what the read observed; the report fields reach state
    def _apply_listing_read_validators(self) -> None:
        if not self._listing_read_validators:
            return
        record_listing_read_validators(self.ctx, self._listing_read_validators)

    # mutation — modifies in-place state
    def _on_listing_batch_progress(self, completed: int, total: int) -> None:
        completed_count = max(0, int(completed or 0))
        total_count = max(1, int(total or 0))
        self.ctx.emit_heartbeat()
        self.ctx.emit_source_progress(
            phase_key="static_listing_fetch",
            phase_label="Fetching listing pages",
            counts={"listingPagesFetched": completed_count},
            target_label=f"Listing fetch {completed_count}/{total_count}",
            wait_reason="listing_batch",
            event_level="muted",
            message=(
                f"Fetched {completed_count}/{total_count} listing page"
                f"{'' if total_count == 1 else 's'} for {self.source_name}."
            ),
        )

    # network — makes HTTP requests
    def _run_listing_batch(self, listing_batch_jobs: list[dict[str, Any]]) -> None:
        self.stage_state.clear_batch_meta()
        self.ctx.emit_source_progress(
            phase_key="static_listing_fetch",
            phase_label="Fetching listing pages",
            counts={"listingPagesFetched": 0},
            target_label=f"Listing fetch 0/{max(1, len(listing_batch_jobs))}",
            target_url=clean_text((listing_batch_jobs[0] or {}).get("url")),
            wait_reason="listing_batch",
            event_level="muted",
            message=(
                f"Fetching {max(1, len(listing_batch_jobs))} listing page"
                f"{'' if len(listing_batch_jobs) == 1 else 's'} for {self.source_name}."
            ),
        )
        batch_started = time.perf_counter()
        listing_results = fetch_pages_batched(
            self.deps.timeout_s,
            listing_batch_jobs,
            sync_fetch=self._fetch_listing_job,
            async_fetch=self._fetch_listing_job_async
            if self.deps.listing_async_fetch is not None
            else None,
            total_concurrency=max(1, len(listing_batch_jobs)),
            per_host_concurrency=common_config.DEFAULT_STATIC_FETCH_MAX_PER_DOMAIN,
            progress_callback=self._on_listing_batch_progress,
            deadline_monotonic=float(self.ctx.source_deadline),
        )
        self._note_batch_outcome(listing_results, batch_started)
        # All fetches in the batch have completed, so every capture is settled:
        # adopt them in report order, on the main thread, before results are read.
        self._apply_listing_read_validators()
        self.stats["listing_batch_count"] = int(self.stats.get("listing_batch_count") or 0) + 1
        for result in listing_results:
            self.ctx.emit_heartbeat()
            if self.stop_source:
                break
            if static_source_budget_exhausted(
                deadline_monotonic=float(self.ctx.source_deadline),
                reserve_s=0.0,
            ):
                self.stop_source = True
                break
            self._process_listing_result(result)

    # pure — extracts context from fetch result
    def _listing_result_context(self, result: dict[str, Any]) -> tuple[str, dict[str, Any], int]:
        page_url = clean_text(result.get("url"))
        payload = _as_dict(result.get("payload"))
        payload_domain_profile = _as_dict(payload.get("domainProfile"))
        domain_profile = payload_domain_profile or domain_profile_for_url(page_url)
        source_budget_s = int(
            payload.get("sourceBudgetS") or self.config.static_source_time_budget_s
        )
        self.ctx.sync_source_deadline(source_budget_s)
        # PS 2026-09-15: the detail flow anchors per-detail deadlines at
        # source_started + this budget, so it must receive the effective
        # budget (floor + pagination extension), not the payload's base —
        # with the extension active, a base-budget detail deadline is already
        # in the past and every card-row detail verification raises,
        # aborting the page's card loop after a dozen rows.
        return page_url, domain_profile, self.ctx.effective_source_budget_s()

    # mutation — modifies in-place state
    def _note_listing_failure(self, page_url: str, error: object) -> None:
        """Record a listing failure, ending the source when the board moved away."""
        failure_text = str(error or "")
        self.ctx.record_static_fetch_failure(target_url=page_url, exc=failure_text)
        if is_terminal_static_redirect(failure_text):
            # The board redirected to another site: this source is done. Reading
            # the redirect target's pages is what the Coldwood shape costs.
            self.stage_state.note_terminal_reason("redirect_site_gone", self.ctx)
            self.stop_source = True

    # orchestration — coordinates network + mutation
    def _process_listing_result(self, result: dict[str, Any]) -> None:
        page_url, domain_profile, source_budget_s = self._listing_result_context(result)
        if not page_url:
            return
        self.progress_state["listingPagesVisited"] += 1
        self.ctx.emit_source_progress(
            phase_key="static_listing_fetch",
            phase_label="Fetching listing pages",
            target_label=self._listing_position_label(),
            target_url=page_url,
            wait_reason="listing_batch",
            event_level="muted",
            message=(
                f"Fetching listing page {self.progress_state['listingPagesVisited']}/"
                f"{max(1, len(self.pages))} for {self.source_name}."
            ),
        )
        try:
            if not bool(result.get("ok")):
                self._record_failed_discovered_listing(page_url)
                self._note_listing_failure(page_url, result.get("error"))
                self.ctx.emit_heartbeat()
                return
            self.stats["listing_pages_fetched"] = (
                int(self.stats.get("listing_pages_fetched") or 0) + 1
            )
            if self._page_budget_exhausted(page_url, source_budget_s, 0.0):
                self.stop_source = True
                return
            listing_htmls = self._prepare_listing_htmls(page_url, result)
            detail_links, listing_jobs_found, provisional_rows_found = self._extract_listing_page(
                page_url, source_budget_s, listing_htmls
            )
            # hrmos pagination (2026-09-14): queue same-listing ?page=N anchors
            # before the fingerprint skip so a changed board still syncs its
            # full window; the queued pages are consumed by run() after the
            # registry pages and share the source budget.
            self._queue_discovered_pagination_pages(page_url, listing_htmls)

            detail_links = self._apply_listing_fingerprint(
                detail_links,
                listing_htmls,
                provisional_rows_found=provisional_rows_found,
            )
            if not detail_links and not self._detail_tail_pending:
                self.ctx.emit_heartbeat()
                return
            if self._page_budget_exhausted(page_url, source_budget_s, 1.0):
                self.stop_source = True
                return
            detail_plan = self._detail_plan(
                page_url,
                source_budget_s,
                domain_profile,
                detail_links,
                listing_jobs_found,
                provisional_rows_found,
            )
            if detail_plan is None:
                self.ctx.emit_heartbeat()
                return
            self._emit_detail_traversal_start(page_url, detail_plan.detail_links)
            self.stop_source = _run_static_detail_traversal(self.ctx, detail_plan)
            self._sync_detail_tail_from_report()
        except _EXPECTED_STATIC_LISTING_FETCH_FALLBACK_EXCEPTIONS as exc:
            if not _is_expected_static_listing_fetch_fallback(exc):
                raise
            self._note_listing_failure(page_url, exc)
            if self.ctx.current_source_kept_count() <= 0 and clean_text(
                self.stage_state.terminal_reason
            ) in {
                "blocked_after_browser_fallback",
                "browser_fallback_empty",
                "listing_timeout",
                "listing_timeout_after_browser_fallback",
            }:
                self.stop_source = True
            self.ctx.emit_heartbeat()

    # mutation — counts a failed discovered continuation page as not fetched
    def _record_failed_discovered_listing(self, page_url: str) -> None:
        if page_url in self._configured_pages:
            return
        # A discovered continuation page was popped before this fetch;
        # count it as not fetched instead of losing it.
        self.stats["pagination_pages_not_fetched"] = (
            int(self.stats.get("pagination_pages_not_fetched") or 0) + 1
        )
        self.entry_report["paginationTruncated"] = True

    # mutation — modifies in-place state
    def _queue_discovered_pagination_pages(self, page_url: str, listing_htmls: list[str]) -> None:
        discovered_before = self.pagination_discovered_count
        for listing_html in listing_htmls:
            for next_page in pagination_anchors_for_html(listing_html, page_url):
                if next_page in self.seen_listing_pages:
                    continue
                # Anchors are trusted as pagination, but an asset URL here is
                # a misparse — never fetch it as a document.
                if looks_like_asset_url(next_page):
                    continue
                self.seen_listing_pages.add(next_page)
                self.pending_listing_pages.append(next_page)
                self.pagination_discovered_count += 1
        # Adaptive budget (2026-09-15): every newly discovered continuation
        # page earns bounded extra budget seconds so a multi-page board fits
        # its per-source budget instead of truncating mid-universe.
        if self.pagination_discovered_count > discovered_before:
            self.ctx.extend_source_deadline_for_pagination(
                pages_discovered=self.pagination_discovered_count
            )
        if self.pending_listing_pages and self.pagination_follow_started is None:
            self.pagination_follow_started = self._pagination_now()

    # pure helper — clock seam for the measured pagination time budget
    def _pagination_now(self) -> float:
        return time.perf_counter()

    # pure helper
    def _pagination_time_budget_exhausted(self) -> bool:
        if self.pagination_follow_started is None:
            return False
        elapsed = self._pagination_now() - self.pagination_follow_started
        return elapsed >= max(0.0, float(self.pagination_time_budget_s))

    # mutation — records queued pagination pages the slice did not fetch
    def _record_pagination_tail(self) -> None:
        remaining = [clean_text(url) for url in self.pending_listing_pages if clean_text(url)]
        self.stats["pagination_pages_discovered"] = max(0, int(self.pagination_discovered_count))
        self.stats["pagination_pages_not_fetched"] = int(
            self.stats.get("pagination_pages_not_fetched") or 0
        ) + len(remaining)
        if remaining:
            self.entry_report["paginationTruncated"] = True
        self.entry_report["paginationPagesNotFetched"] = int(
            self.stats.get("pagination_pages_not_fetched") or 0
        )

    # mutation — modifies in-place state
    def _try_playwright_fallback(
        self,
        html: str,
        page_url: str,
        timeout_s: int,
        label: str,
        condition: bool,
    ) -> str:
        from src.jobs.adapters import html_parsers

        try_playwright = self.deps.try_playwright
        if try_playwright is None or not condition or not html:
            return html
        blocked = source_run_browser_fallback_block_reason(
            self.entry_report
        ) or browser_fallback_block_reason(page_url, source_state=self.ctx.state_entry)
        if blocked:
            self.entry_report["browserFallbackSkippedReason"] = blocked
            return html
        fallback_timeout_s = effective_timeout_for_remaining_budget(
            timeout_s=max(1, timeout_s),
            remaining_budget_s=self.ctx.remaining_budget_s(),
        )
        parsed_pre = html_parsers.parse_jobpostings_from_html(
            html,
            base_url=page_url,
            fallback_company=self.ctx.company,
            fallback_source_id_prefix=f"static:{self.source_name}",
        )
        if parsed_pre or fallback_timeout_s <= 0:
            return html
        try:
            card_lane_skip = card_lane_render_skip_enabled() and self._card_lane_parses_static_html(
                html, page_url
            )
        except Exception:  # the oracle must never break a listing pass
            card_lane_skip = False
        if card_lane_skip:
            # Board-variant oracle (PS Nuxt flip, 2026-09-15): a page can be a
            # JS-app shell for the generic parser while the rendered-card lane
            # extracts its rows from the same static document — escalating it
            # to Playwright gambles the whole page on a degraded render. The
            # static HTML is already harvestable by the lane that runs next;
            # keep it. Fail-open by design: any oracle error falls back to the
            # legacy render path.
            return html
        claim_source_run_browser_fallback_attempt(self.entry_report)
        result = try_playwright(page_url, fallback_timeout_s)
        html2, fallback_error = result
        self._log_playwright_fallback(page_url, label, html2, fallback_timeout_s, fallback_error)
        if fallback_error:
            self.entry_report["browserFallbackAttemptError"] = clean_text(fallback_error)
            fallback_cause = getattr(result, "lane_cause", "")
            if fallback_cause:
                self.entry_report["browserFallbackLastError"] = fallback_cause
        if html2:
            self.entry_report["browserFallbackUsed"] = True
            self.stage_state.increment_browser_fallbacks()
            # S6 (Big Moxi 2026-09-12): a render that provably mounted the app
            # (JS shell) without a challenge interstitial and surfaced near-
            # zero visible text is a rendered-empty confirmation. Two such
            # reads across passes become guard emptiness evidence (the guard
            # then promotes ok/0 with two_rendered_empty_confirmations).
            # Fail-closed: challenge interstitials are JS shells too — they
            # must never stamp; and a textful render means the board is not
            # provably empty (extraction trouble, not emptiness).
            if (
                detect_js_shell(html2)
                and not detect_cookie_challenge_shell(html2)
                and _rendered_visible_text_len(html2) <= _RENDERED_EMPTY_MAX_VISIBLE_CHARS
            ):
                self.stats["renderedEmptyConfirmedAt"] = now_iso()
            return html2
        return html

    # pure — HTML parsing only, no network
    def _card_lane_parses_static_html(self, html: str, page_url: str) -> bool:
        """True when the rendered-card lane extracts job rows from the static
        document — the same extractor the card-row flow runs next, with the
        same config (allow_any_anchor, real company/source id), so a skip
        here can never starve the downstream lane of rows it would have
        found. Pure parsing; no network. Any failure fails open (render-first
        escalation preserved).
        """
        try:
            from src.jobs.adapters.plugins.static._rendered_cards import (
                extract_rendered_card_jobs,
            )

            return bool(
                extract_rendered_card_jobs(
                    html,
                    page_url=page_url,
                    company=self.ctx.company,
                    source_id=clean_text(self.ctx.source.get("id")) or self.ctx.source_name,
                    allow_any_anchor=True,
                )
            )
        except Exception:  # malformed HTML must never break a listing pass
            return False

    def _prepare_listing_htmls(self, page_url: str, result: dict[str, Any]) -> list[str]:
        # ponytail: measurement only. The 2026-10-07 replay left 46% of static source
        # time unbooked: `_prepare_listing_htmls` runs three `_try_playwright_fallback`
        # passes (js_shell / jobs_path / empty_page), each re-parsing the listing and
        # possibly driving a render, and none of it reached `listingFetch`,
        # `candidateExtraction` or `detailFetch`. Book it so the next report attributes
        # it instead of leaving a hole. No behaviour change.
        prepare_started = time.perf_counter()
        try:
            return self._prepare_listing_htmls_timed(page_url, result)
        finally:
            self.stats["listing_prepare_ms"] = int(self.stats.get("listing_prepare_ms") or 0) + int(
                (time.perf_counter() - prepare_started) * 1000
            )

    def _prepare_listing_htmls_timed(self, page_url: str, result: dict[str, Any]) -> list[str]:
        from src.jobs.adapters import html_parsers

        listing_meta = self.stage_state.batch_meta.get(page_url) or {}
        self.stats["listing_fetch_ms"] += int(listing_meta.get("durationMs") or 0)
        self.stats["listing_browser_fallbacks"] = int(
            self.stats.get("listing_browser_fallbacks") or 0
        ) + int(bool(listing_meta.get("browserFallbackUsed")))
        if bool(listing_meta.get("cacheHit")):
            self.stats["fetch_cache_hits"] += 1
        effective_timeout_s = int(listing_meta.get("timeoutS") or self.deps.timeout_s)
        html = str(result.get("text") or "")
        html = self._try_playwright_fallback(
            html,
            page_url,
            effective_timeout_s,
            "js_shell",
            bool(html and detect_js_shell(html)),
        )
        listing_path = urlparse(page_url).path or ""
        html = self._try_playwright_fallback(
            html,
            page_url,
            effective_timeout_s,
            "jobs_path",
            bool(html and "/jobs" in listing_path),
        )
        if html:
            signature = detect_ats_signature(html)
            if signature is not None:
                route = self.entry_report.get("atsRoute")
                if not isinstance(route, dict):
                    route = extract_ats_route(
                        html,
                        page_url,
                        expected_adapter=signature.adapter,
                    )
                    if route is not None:
                        self.entry_report["atsRoute"] = route
                route_hint = (
                    f"; native route {route.get('adapter')}:{route.get('boardUrl')}"
                    if isinstance(route, dict)
                    else ""
                )
                self.ctx.warnings.append(
                    f"static:{self.source_name}:{page_url}: "
                    f"HTML contains {signature.adapter} signature — "
                    f"consider adapter reclassification{route_hint}"
                )
        html = self._try_playwright_fallback(
            html,
            page_url,
            effective_timeout_s,
            "empty_page",
            bool(html and _careers_landing_url(page_url)),
        )
        listing_htmls = [html]
        try:
            dynamic_listing_timeout_s = effective_timeout_for_remaining_budget(
                timeout_s=self.deps.timeout_s,
                remaining_budget_s=self.ctx.remaining_budget_s(),
            )
            if dynamic_listing_timeout_s > 0:
                dynamic_listing_html = html_parsers.maybe_fetch_kojima_job_listing_html(
                    page_url=page_url,
                    page_html=html,
                    timeout_s=dynamic_listing_timeout_s,
                    retries=self.deps.retries,
                    backoff_s=self.deps.backoff_s,
                )
                if dynamic_listing_html and dynamic_listing_html not in listing_htmls:
                    listing_htmls.append(dynamic_listing_html)
        except _EXPECTED_STATIC_LISTING_FETCH_FALLBACK_EXCEPTIONS as exc:
            if not _is_expected_static_listing_fetch_fallback(exc):
                raise
            self.ctx.errors.append(
                f"static:{self.source_name}:{page_url}: dynamic-listing-fetch failed: {exc}"
            )
        return listing_htmls

    # mutation — modifies in-place state
    def _extract_listing_page(self, page_url, source_budget_s, listing_htmls):
        extraction_started = time.perf_counter()
        self.ctx.emit_source_progress(
            phase_key="static_candidate_extraction",
            phase_label="Extracting candidates",
            target_label=self._listing_position_label(),
            target_url=page_url,
            wait_reason="parsing",
            event_level="muted",
            message=f"Extracting listing candidates for {self.source_name}.",
        )
        # ponytail: `_extract_listing_candidates` reaches `_append_rendered_card_rows`
        # -> `_fetch_rendered_detail_rows`, which performs a real HTTP detail fetch per
        # rendered card and already books it to `detail_fetch_ms`. Timing the whole call
        # as "extraction" therefore billed network wait under a CPU-sounding name: the
        # 2026-10-07 run reported candidateExtraction 24.8M ms vs listingFetch 3.1M ms,
        # which reads as "parsing is 8x the network" when in fact parsing is sub-ms and
        # the 24.8M ms was the inline detail fetches. Subtract the delta so the two
        # buckets are disjoint and `detailFetch` carries its true cost — which also
        # means the detail-limit heuristic in static_detail_heuristics_config (keyed on
        # last_detail_fetch_ms) sees the real number for the first time.
        detail_fetch_ms_before = int(self.stats.get("detail_fetch_ms") or 0)
        listing_jobs_found, detail_links, provisional_rows_found = _extract_listing_candidates(
            self.ctx,
            page_url=page_url,
            source_budget_s=source_budget_s,
            listing_htmls=listing_htmls,
        )
        self.stats["candidate_links_found"] += len(detail_links)
        inline_detail_ms = max(
            0,
            int(self.stats.get("detail_fetch_ms") or 0) - detail_fetch_ms_before,
        )
        self.stats["candidate_extraction_ms"] += max(
            0,
            int((time.perf_counter() - extraction_started) * 1000) - inline_detail_ms,
        )
        self.ctx.emit_source_progress(
            phase_key="static_candidate_extraction",
            phase_label="Candidates extracted",
            counts={"detailCandidates": len(detail_links), "listingJobsFound": listing_jobs_found},
            target_label=self._listing_position_label(),
            target_url=page_url,
            event_level="muted",
            message=(
                f"Found {len(detail_links)} detail candidate"
                f"{'' if len(detail_links) == 1 else 's'} for {self.source_name}."
            ),
        )
        return detail_links, listing_jobs_found, provisional_rows_found

    # mutation — modifies in-place state
    def _apply_listing_fingerprint(
        self,
        detail_links: list[StaticDetailCandidate],
        listing_htmls: list[str],
        *,
        provisional_rows_found: int,
    ) -> list[StaticDetailCandidate]:
        listing_fingerprint = hashlib.sha1("\n".join(listing_htmls).encode("utf-8")).hexdigest()
        previous_listing_fingerprint = clean_text(
            (self.ctx.state_entry or {}).get("lastListingFingerprint")
        )
        self.entry_report["listingFingerprint"] = listing_fingerprint
        self.entry_report["listingCheckedAt"] = now_iso()
        self.entry_report["listingChanged"] = bool(
            listing_fingerprint != previous_listing_fingerprint
        )
        if (
            previous_listing_fingerprint
            and listing_fingerprint == previous_listing_fingerprint
            and not self.deps.force_refresh_all
            and provisional_rows_found <= 0
            # Provisional inline verifications (2026-09-14) performed detail
            # fetches on this page — "detail skipped by fingerprint" would lie.
            and not int(self.ctx.stats.get("provisional_inline_verified") or 0)
        ):
            self.entry_report["cacheDecision"] = "listing_only"
            self.entry_report["cacheDecisionReason"] = "listing_fingerprint_unchanged"
            self.entry_report["detailSkippedByListingFingerprint"] = True
            self.stats["detail_skipped_by_listing_fingerprint"] += 1
            return []
        return detail_links

    # strategy factory — builds StaticDetailTraversalPlan
    def _detail_plan(
        self,
        page_url,
        source_budget_s,
        domain_profile,
        detail_links,
        listing_jobs_found,
        provisional_rows_found,
    ):
        source_key = _source_detail_key(self.ctx)
        stored_tail_urls = [url for url in self._detail_tail_pending if is_fetchable_http_url(url)]
        stored_tail_since = self._detail_tail_since
        stored_tail_set = set(stored_tail_urls)
        # Promote stored tail URLs to the front even when the changed listing
        # rediscovers them, and remove the duplicate discovered entry.
        tail_candidates = [
            StaticDetailCandidate(url=url, depth=0, parent_url=page_url) for url in stored_tail_urls
        ]
        detail_links = [
            candidate for candidate in detail_links if candidate.url not in stored_tail_set
        ]
        probable_detail_links = [
            candidate
            for candidate in detail_links
            if is_probable_job_detail_url(
                candidate.url,
                self.ctx.source,
                default_path_tokens=self.config.default_path_tokens,
                default_query_keys=self.config.default_query_keys,
            )
        ]
        plugin_meta = (
            self.ctx.source.get("_staticPluginMeta") if isinstance(self.ctx.source, dict) else None
        )
        mode = choose_detail_traversal_mode(
            page_url,
            runtime_config=self.config,
            profile=domain_profile,
            plugin_meta=plugin_meta,
            listing_jobs_found=listing_jobs_found,
            discovered_links=len(detail_links) + len(tail_candidates),
            probable_detail_candidates=len(probable_detail_links) + len(tail_candidates),
            source_key=source_key,
            source_state_rows=self.deps.source_state_rows,
        )
        source_has_listing_rows = self.ctx.current_source_kept_count() > 0
        if (
            detail_links
            and probable_detail_links
            and (source_has_listing_rows or self.config.uncapped_deep_static)
        ):
            detail_links = probable_detail_links
        combined_candidates = _merge_detail_candidates(tail_candidates, detail_links)
        if not combined_candidates:
            return None
        profile_external_cap = max(0, int(domain_profile.get("max_external_detail_links") or 0))
        combined_candidates = _cap_external_detail_fanout(
            self.ctx,
            page_url=page_url,
            detail_links=combined_candidates,
            cap=profile_external_cap or _EXTERNAL_DETAIL_FANOUT_LINK_CAP,
        )
        detail_limit = source_detail_limit_for(
            source_key,
            source_state_rows=self.deps.source_state_rows,
            discovered_links=len(combined_candidates),
            listing_jobs_found=listing_jobs_found,
            low_yield_detail_cap=self.config.low_yield_detail_cap,
            very_low_yield_detail_cap=self.config.very_low_yield_detail_cap,
            uncapped_deep_static=self.config.uncapped_deep_static,
        )
        profile_max_detail_links = max(0, int(domain_profile.get("max_detail_links") or 0))
        if profile_max_detail_links > 0:
            detail_limit = (
                min(detail_limit, profile_max_detail_links)
                if detail_limit
                else profile_max_detail_links
            )
        if mode == "listing_only" and provisional_rows_found > 0:
            mode = (
                "capped_detail"
                if detail_limit and detail_limit < len(detail_links)
                else "full_detail"
            )
        self.entry_report["detailTraversalMode"] = mode
        if mode == "listing_only":
            if not tail_candidates:
                return None
            candidates = tail_candidates
        else:
            candidates = combined_candidates
        if detail_limit and detail_limit < len(candidates):
            planned_links = candidates[:detail_limit]
            deferred_candidates = candidates[detail_limit:]
        else:
            planned_links = candidates
            deferred_candidates = []
        if mode == "listing_only":
            tail_remaining = deferred_candidates
            page_deferred = []
        else:
            tail_remaining, page_deferred = _split_deferred_detail_urls(
                deferred_candidates, stored_tail_set
            )
        if page_deferred:
            self.ctx.stats["detail_candidates_capped"] = int(
                self.ctx.stats.get("detail_candidates_capped") or 0
            ) + len(page_deferred)
        detail_links = planned_links
        return StaticDetailTraversalPlan(
            page_url=page_url,
            detail_links=detail_links,
            detail_concurrency=source_detail_concurrency_for(
                source_key,
                source_state_rows=self.deps.source_state_rows,
                static_detail_concurrency=self.deps.static_detail_concurrency,
            ),
            detail_retries=source_detail_retries_for(
                source_key,
                source_state_rows=self.deps.source_state_rows,
                base_retries=self.deps.retries,
                listing_jobs_found=listing_jobs_found,
                uncapped_deep_static=self.config.uncapped_deep_static,
            ),
            source_budget_s=source_budget_s,
            deferred_links=tail_remaining + page_deferred,
            stored_tail_urls=tuple(stored_tail_urls),
            stored_tail_since=stored_tail_since,
        )

    # mutation — modifies in-place state
    def _emit_detail_traversal_start(self, page_url, detail_links) -> None:
        self.ctx.emit_source_progress(
            phase_key="static_detail_traversal",
            phase_label="Traversing detail pages",
            counts={"detailCandidates": len(detail_links)},
            target_label=f"{len(detail_links)} detail page(s)",
            target_url=page_url,
            wait_reason="detail_batch",
            event_level="muted",
            message=(
                f"Traversing {len(detail_links)} detail page"
                f"{'' if len(detail_links) == 1 else 's'} for {self.source_name}."
            ),
        )
        self.ctx.emit_heartbeat()


# orchestration — coordinates network + mutation
