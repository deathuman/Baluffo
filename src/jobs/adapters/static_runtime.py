"""Static adapter runtime orchestration helpers.

AI boundary owns: static adapter run orchestration, fetch strategy selection, and result envelope handling.
AI boundary implement in: this file for static runtime flow; support utilities and plugin behavior stay in sibling leaves.
AI boundary search before contracts: static adapter entrypoint, static runtime support, and jobs_static tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused static runtime tests.
"""

from __future__ import annotations

import json
import time
from collections import Counter
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

from src.jobs.common.browser_fallback_policy import (
    browser_fallback_block_reason,
    claim_source_run_browser_fallback_attempt,
    source_run_browser_fallback_block_reason,
)
from src.jobs.common.non_job_rows import (
    classify_non_job_row,
    is_non_job_listing_page,
    repair_non_job_row,
)
from src.jobs.game_detection import looks_like_game_job
from src.jobs.models import RawJob
from src.jobs.state_incremental import get_incremental_cache_decision
from src.jobs.text_utils import clean_text
from src.shared.json_shapes import as_json_object as _as_dict

from ..common import config as common_config
from .static_runtime_support import (
    StaticHtmlFetcher,
    StaticSourceRuntimeConfig,
    build_static_entry_report,
    build_static_source_deadline,
    classify_static_fetch_exception,
    is_fetchable_http_url,
    is_terminal_static_redirect,
    pagination_budget_extension_s,
    remaining_static_source_budget_s,
    remember_static_deadline_kind,
    safe_url_for_error,
    stamp_static_deadline_kind,
    static_deadline_error_token,
)


def drop_non_game_rows(ctx: StaticSourceContext) -> int:
    """Apply the game row filter to the rows this source appended, in place.

    The filter is a product rule ("business and support roles are deliberately absent",
    ``src/jobs/game_detection.py``), not a per-lane courtesy. It used to run only on the
    detail-parse path, so listing lanes and host plugins could emit a studio's back-office
    roles straight into the feed -- measured at 4,214 of 6,887 static rows in the live feed
    failing it. One boundary call covers every lane that ends a static source.

    Title + company is the canonical input shape (the same call the JSON-feed parsers
    make). Returns the number of rows dropped; the dropped count stays in stats so
    "extracted only non-game rows" is distinguishable from "extracted nothing", and the
    caller finalises its counts afterwards.
    """
    start = int(ctx.kept_before)
    rows = ctx.jobs[start:]
    if not rows:
        return 0
    wanted = [
        row
        for row in rows
        if looks_like_game_job(
            row.get("title"),
            row.get("company"),
            url=row.get("jobLink") or row.get("url") or "",
            source=row.get("source") or "",
            sector=row.get("sector") or "",
        )
    ]
    dropped = len(rows) - len(wanted)
    if dropped:
        ctx.jobs[start:] = wanted
        ctx.stats["non_game_rows_dropped"] = (
            int(ctx.stats.get("non_game_rows_dropped") or 0) + dropped
        )
    return dropped


def drop_non_job_rows(ctx: StaticSourceContext) -> int:
    """Drop static non-job rows (site chrome, content, social, off-host media).

    This is the shared static-lane boundary: every lane that appends rows to
    ``ctx.jobs`` is filtered here once, using the row's URL path/page role and
    source identity.  Surviving Linktree/PDF rows get their fields repaired in
    the same pass.  The pass is idempotent.
    """
    start = int(ctx.kept_before)
    rows = ctx.jobs[start:]
    if not rows:
        return 0
    source_ref = clean_text(ctx.source.get("id")) or ctx.source_name
    kept: list[Any] = []
    dropped = 0
    groups: Counter[str] = Counter()
    for row in rows:
        if not isinstance(row, dict):
            kept.append(row)
            continue
        payload = dict(row)
        if not clean_text(payload.get("source")):
            payload["source"] = source_ref
        group = classify_non_job_row(payload, source=source_ref)
        if group:
            dropped += 1
            groups[group] += 1
            continue
        repaired = repair_non_job_row(payload)
        kept.append(repaired)
    ctx.jobs[start:] = kept
    if dropped:
        ctx.stats["non_job_rows_dropped"] = (
            int(ctx.stats.get("non_job_rows_dropped") or 0) + dropped
        )
        existing = ctx.stats.get("non_job_rows_dropped_by_group")
        merged = dict(existing) if isinstance(existing, dict) else {}
        for key, value in groups.items():
            merged[key] = int(merged.get(key) or 0) + int(value)
        ctx.stats["non_job_rows_dropped_by_group"] = merged
    return dropped


def _default_ignored_link_titles() -> set[str]:
    return {
        "apply",
        "apply now",
        "learn more",
        "read more",
        "details",
        "view",
        "view details",
        "view job",
    }


def _as_pages(value: object) -> list[str]:
    if not isinstance(value, list):
        return []
    return [clean_text(item) for item in value]


@dataclass(frozen=True)
class StaticRunDeps:
    fetch_text: Callable[[str, int], str]
    timeout_s: int
    retries: int
    backoff_s: float
    diagnostics_name: str = "static_studio_pages"
    heartbeat_callback: Callable[[], None] | None = None
    progress_callback: Callable[..., None] | None = None
    static_detail_concurrency: int = common_config.DEFAULT_STATIC_DETAIL_CONCURRENCY
    source_state_rows: dict[str, dict[str, Any]] | None = None
    # May accept an optional ``request`` keyword; callers pass one only when the
    # seam declares it, so a four-argument test double keeps working unchanged.
    listing_async_fetch: Callable[..., Awaitable[str]] | None = None
    try_playwright: Callable[[str, int], tuple[str, str]] | None = None
    # The rendered-JSON lane's browser seam: returns the HTML plus the JSON the page's own app
    # fetched. Separate from `try_playwright` because it settles the page and intercepts
    # responses, which costs real time -- it is the last lane to run and only when the
    # cheaper ones found nothing.
    try_playwright_json: Callable[[str, int], tuple[str, str, list[tuple[str, str]]]] | None = None
    force_refresh_all: bool = False


@dataclass
class StaticSourceContext:
    run_deps: StaticRunDeps
    runtime_config: StaticSourceRuntimeConfig
    html_fetcher: StaticHtmlFetcher
    source: dict[str, Any]
    source_name: str
    company: str
    pages: list[str]
    entry_report: dict[str, Any]
    state_entry: dict[str, Any]
    selected_source_count: int
    jobs: list[RawJob]
    warnings: list[str]
    errors: list[str]
    details: list[dict[str, Any]]
    # Late-bound, not a captured builtin: the origin must come from the same clock
    # the deadline arithmetic reads (`time.perf_counter` in `remaining_budget_s`).
    # Capturing the function at class-definition time made the start immune to a
    # patched `time.perf_counter`, so a test could script the budget's reads while
    # the origin stayed real and silently disabled the budget.
    source_started: float = field(default_factory=lambda: time.perf_counter())
    source_deadline: float = 0.0
    # Adaptive pagination budget (2026-09-15): the floor is the min of every
    # synced per-page/domain budget (byte-equivalent to the legacy min-of
    # deadlines), and discovered pagination pages earn a bounded extension on
    # top so multi-page boards fit their budget instead of truncating.
    pagination_budget_floor_s: int = 0
    pagination_budget_extension_s: int = 0
    # Time this source has spent in *failed* attempts. Deliberately not part of the
    # deadline arithmetic: the deadline says how much clock the source may have, while
    # this says how much of it may be spent failing before the source is abandoned.
    failure_elapsed_s: float = 0.0
    kept_before: int = 0
    progress_state: dict[str, Any] = field(
        default_factory=lambda: {
            "listingPagesVisited": 0,
            "lastProgressSignature": "",
        }
    )
    seen_links: set[str] = field(default_factory=set)
    dead_listing_page_examples: list[str] = field(default_factory=list)
    link_rejections: Counter[str] = field(default_factory=Counter)
    ignored_link_titles: set[str] = field(default_factory=_default_ignored_link_titles)
    # Bandai 2026-09-14: per-source-run shell-strike tally for the rendered-card
    # detail-verification lane (host → strikes). Two "shell-shaped fetched HTML
    # AND zero parsed rows" verifications from one host skip the rest of that
    # host's verifications for the remainder of this source's run; reset
    # naturally when the next pass builds a fresh context.
    detail_shell_strikes: dict[str, int] = field(default_factory=dict)

    def guarded_try_playwright(
        self,
    ) -> Callable[[str, int], tuple[str, str]] | None:
        """Wrap the browser helper with source cooldown and URL policy checks."""
        try_playwright = self.run_deps.try_playwright
        if try_playwright is None:
            return None

        def _guarded(url: str, timeout_s: int) -> tuple[str, str]:
            blocked = source_run_browser_fallback_block_reason(
                self.entry_report
            ) or browser_fallback_block_reason(url, source_state=self.state_entry)
            if blocked:
                self.entry_report["browserFallbackSkippedReason"] = blocked
                return "", f"browser fallback skipped ({blocked})"
            claim_source_run_browser_fallback_attempt(self.entry_report)
            result = try_playwright(url, timeout_s)
            html = result[0] if result else ""
            error = result[1] if result and len(result) > 1 else ""
            if html:
                self.entry_report["browserFallbackUsed"] = True
            if error:
                self.entry_report["browserFallbackAttemptError"] = clean_text(error)
            return result

        return _guarded

    def __post_init__(self) -> None:
        if not self.pagination_budget_floor_s:
            self.pagination_budget_floor_s = max(
                1, int(self.runtime_config.static_source_time_budget_s or 0)
            )
        if not self.source_deadline:
            self.source_deadline = build_static_source_deadline(
                source_started=self.source_started,
                source_budget_s=self.pagination_budget_floor_s,
            )
        self._sync_html_fetcher_deadline()
        if not self.kept_before:
            self.kept_before = len(self.jobs)

    @property
    def stats(self) -> dict[str, Any]:
        stats_value = self.entry_report.get("stats")
        if isinstance(stats_value, dict):
            return stats_value
        stats: dict[str, Any] = {}
        self.entry_report["stats"] = stats
        return stats

    @property
    def source_state_rows(self) -> dict[str, dict[str, Any]]:
        return (
            self.run_deps.source_state_rows
            if isinstance(self.run_deps.source_state_rows, dict)
            else {}
        )

    def emit_heartbeat(self) -> None:
        callback = self.run_deps.heartbeat_callback
        if callback is not None:
            callback()

    def emit_source_progress(
        self,
        *,
        phase_key: str,
        phase_label: str,
        counts: dict[str, Any] | None = None,
        target_label: str = "",
        target_url: str = "",
        wait_reason: str = "",
        event_level: str = "muted",
        message: str = "",
    ) -> None:
        if self.run_deps.progress_callback is None:
            return
        payload_counts = {
            "listingPages": len(self.pages),
            "listingPagesVisited": max(0, int(self.progress_state["listingPagesVisited"])),
            "candidateLinksFound": int(self.stats.get("candidate_links_found") or 0),
            "detailPagesVisited": int(self.stats.get("detail_pages_visited") or 0),
            "jobsEmitted": self.current_source_kept_count(),
        }
        if isinstance(counts, dict):
            payload_counts.update(counts)
        signature = json.dumps(
            {
                "phaseKey": str(phase_key or "").strip(),
                "phaseLabel": str(phase_label or "").strip(),
                "counts": payload_counts,
                "targetLabel": str(target_label or "").strip(),
                "targetUrl": str(target_url or "").strip(),
                "waitReason": str(wait_reason or "").strip(),
                "message": str(message or "").strip(),
            },
            ensure_ascii=False,
            sort_keys=True,
        )
        if signature == self.progress_state["lastProgressSignature"]:
            return
        self.progress_state["lastProgressSignature"] = signature
        self.run_deps.progress_callback(
            phase_key=phase_key,
            phase_label=phase_label,
            counts=payload_counts,
            target_label=target_label,
            target_url=target_url,
            wait_reason=wait_reason,
            event_level=event_level,
            message=message,
        )

    def sync_source_deadline(self, source_budget_s: int) -> float:
        # Legacy min-of-deadlines semantics, expressed as a floor: the
        # effective budget never rises above the smallest synced budget.
        self.pagination_budget_floor_s = min(
            int(self.pagination_budget_floor_s),
            max(1, int(source_budget_s or 0)),
        )
        self._rebuild_source_deadline()
        return float(self.source_deadline)

    def extend_source_deadline_for_pagination(self, *, pages_discovered: int) -> int:
        """Earn budget seconds for discovered pagination pages (bounded)."""

        self.pagination_budget_extension_s = pagination_budget_extension_s(
            pages_discovered=pages_discovered,
            base_budget_s=int(self.runtime_config.static_source_time_budget_s),
        )
        self._rebuild_source_deadline()
        return int(self.pagination_budget_extension_s)

    def effective_source_budget_s(self) -> int:
        return max(
            1,
            int(self.pagination_budget_floor_s) + int(self.pagination_budget_extension_s),
        )

    def _rebuild_source_deadline(self) -> None:
        self.source_deadline = build_static_source_deadline(
            source_started=self.source_started,
            source_budget_s=self.pagination_budget_floor_s,
        ) + float(max(0, int(self.pagination_budget_extension_s)))
        self._sync_html_fetcher_deadline()

    def _sync_html_fetcher_deadline(self) -> None:
        """Keep the shared fetcher's hard deadline aligned with this source context."""
        setter = getattr(self.html_fetcher, "set_source_deadline", None)
        if callable(setter):
            setter(self.source_deadline)

    def remaining_budget_s(self) -> float:
        return remaining_static_source_budget_s(deadline_monotonic=float(self.source_deadline))

    def current_source_kept_count(self) -> int:
        return max(0, len(self.jobs) - self.kept_before)

    def current_domain_gate_wait_stats(self) -> tuple[int, int]:
        reader = getattr(self.run_deps.fetch_text, "_baluffo_gate_wait_stats", None)
        if callable(reader):
            payload = reader(self.source_name)
            if isinstance(payload, dict):
                return (
                    int(payload.get("domainGateWaitMs") or 0),
                    int(payload.get("domainGateWaitCount") or 0),
                )
        return (
            int(self.stats.get("domain_gate_wait_ms") or 0),
            int(self.stats.get("domain_gate_wait_count") or 0),
        )

    def record_static_fetch_failure(self, *, target_url: str, exc: Exception | str) -> None:
        raw_msg = str(exc)
        if target_url and not is_fetchable_http_url(target_url):
            self.stats["non_fetchable_url_errors_skipped"] = (
                int(self.stats.get("non_fetchable_url_errors_skipped") or 0) + 1
            )
            self.warnings.append(
                f"static:{self.source_name}:{safe_url_for_error(target_url)}: "
                "skipped non-fetchable URL"
            )
            return
        deadline_kind = remember_static_deadline_kind(self.entry_report, raw_msg)
        msg = static_deadline_error_token(raw_msg)
        target = safe_url_for_error(target_url)
        classification, browser_recommended = classify_static_fetch_exception(
            exc,
            anti_bot_retry=bool(self.source.get("antiBotBrowserRetry")),
            target_url=target_url,
        )
        if deadline_kind:
            # A hard deadline is a timeout even though its text ("request deadline
            # exceeded") does not contain the classifier's timeout tokens. Keep
            # the same partial-source policy as budget exhaustion: record the
            # error and clock, but only finalization makes a zero-kept source
            # fail. A source that kept jobs stays an ok row with the cut visible.
            self.entry_report["classification"] = "timeout"
            # A hard deadline is a clock cut, not browser evidence.
            self.entry_report["browserFallbackRecommended"] = False
            self.entry_report["error"] = msg
            self.warnings.append(f"static:{self.source_name}:{target}: {msg}")
            return
        if "Unsafe static redirect" in msg:
            self.entry_report["status"] = "error"
            if is_terminal_static_redirect(msg):
                # The board moved off-site. Name it on the row so the reason survives
                # as a classification, not only as error text a rerun can overwrite.
                self.entry_report["classification"] = "site_changed"
                self.entry_report["browserFallbackRecommended"] = False
            self.entry_report["error"] = msg
            self.errors.append(f"static:{self.source_name}:{target}: {msg}")
            return
        if classification == "ssl_certificate_error":
            self.entry_report["status"] = "error"
            self.entry_report["classification"] = classification
            self.entry_report["browserFallbackRecommended"] = False
            self.entry_report["error"] = msg
            self.errors.append(f"static:{self.source_name}:{target}: {msg}")
            return
        if classification in {"anti_bot_or_challenge", "blocked_or_challenge", "timeout"}:
            self.entry_report["status"] = "error"
            self.entry_report["classification"] = classification
            self.entry_report["browserFallbackRecommended"] = browser_recommended
            self.entry_report["error"] = msg
            self.warnings.append(f"static:{self.source_name}:{target}: {msg}")
            return
        self.errors.append(f"static:{self.source_name}:{target}: {msg}")

    def record_failed_attempt(self, seconds: float) -> None:
        self.failure_elapsed_s += max(0.0, float(seconds))

    def failure_budget_s(self) -> int:
        return max(0, int(self.runtime_config.static_failure_budget_s or 0))

    def source_has_kept_jobs(self) -> bool:
        """True once this source has kept a job -- the only exemption from the budget.

        The budget exists for boards that only stall. Exempting a source the moment it
        keeps a job makes "no kept board is lost" structural: once there is something to
        lose, the normal path and the normal deadline govern the source again.

        A *detail page read* is deliberately not an exemption. The 2026-10-29 capture
        contains 24-27 error rows per slow arm that had read a detail page and still kept
        nothing; exempting them would have left ~40% of the failure tail in place while
        protecting no job in any of the four arms.
        """
        return bool(
            self.current_source_kept_count() or int(self.entry_report.get("keptCount") or 0)
        )

    def failure_budget_exhausted(self) -> bool:
        budget_s = self.failure_budget_s()
        if budget_s <= 0 or self.source_has_kept_jobs():
            return False
        return self.failure_elapsed_s >= float(budget_s)

    def stop_for_failure_budget(self, *, target_url: str) -> None:
        # A distinct message from `time budget exceeded`: one means the source ran out of
        # clock, the other that it spent its clock failing, and only the second says
        # retries were the cost. Consumers keying on the old string are unaffected.
        self.entry_report["classification"] = "timeout"
        self.entry_report["browserFallbackRecommended"] = False
        self.entry_report["status"] = "error"
        self.entry_report["error"] = f"failure budget exceeded ({self.failure_budget_s()}s)"
        self.warnings.append(f"static:{self.source_name}:{target_url}: failure_budget_exceeded")

    def stop_for_budget_exhaustion(self, *, target_url: str) -> None:
        self.entry_report["classification"] = "timeout"
        # Budget exhaustion is not browser evidence: a browser is slower than
        # the HTTP path, and 39 of the 89 rows flagged this way in
        # fetch_0ffd5ba6cb had already kept jobs. Queueing them inflated the
        # browser-fallback count without producing an attempt.
        self.entry_report["browserFallbackRecommended"] = False
        # Truthful budget: include the pagination extension so operators see
        # the budget the run actually had, not the base config number.
        self.entry_report["error"] = f"time budget exceeded ({self.effective_source_budget_s()}s)"
        stamp_static_deadline_kind(self.entry_report, str(self.entry_report["error"]))
        if self.current_source_kept_count() <= 0:
            self.entry_report["status"] = "error"
        self.warnings.append(f"static:{self.source_name}:{target_url}: time_budget_exceeded")


def build_static_source_context(
    *,
    run_deps: StaticRunDeps,
    runtime_config: StaticSourceRuntimeConfig,
    html_fetcher: StaticHtmlFetcher,
    source: dict[str, Any],
    selected_source_count: int,
    jobs: list[RawJob],
    warnings: list[str],
    errors: list[str],
    details: list[dict[str, Any]],
) -> StaticSourceContext:
    source_name = clean_text(source.get("name")) or "static_source"
    company = clean_text(source.get("company")) or source_name
    raw_pages = _as_pages(source.get("pages"))
    pages = [page for page in raw_pages if is_fetchable_http_url(page)]
    skipped_page_count = len(raw_pages) - len(pages)
    if skipped_page_count:
        warnings.append(
            f"static:{source_name}: skipped {skipped_page_count} non-fetchable page URL(s)"
        )
    source_url = clean_text(source.get("listing_url") or source.get("careersUrl"))
    if not source_url and pages:
        source_url = pages[0]
    source_host = ""
    if source_url:
        try:
            from urllib.parse import urlparse as _urlparse

            candidate = source_url if "://" in source_url else f"https://{source_url}"
            source_host = (_urlparse(candidate).hostname or "").lower().removeprefix("www.")
        except ValueError:
            source_host = ""
    if pages:
        filtered_pages = [
            page for page in pages if not is_non_job_listing_page(page, source_host=source_host)
        ]
        if len(filtered_pages) != len(pages):
            warnings.append(
                f"static:{source_name}: skipped {len(pages) - len(filtered_pages)} "
                "non-job listing page URL(s)"
            )
            pages = filtered_pages
    entry_report = build_static_entry_report(
        source=source,
        source_name=source_name,
        pages=pages,
        company=company,
    )
    entry_report["browserEscalationEnabled"] = bool(run_deps.try_playwright)
    cache_decision = get_incremental_cache_decision(
        source_name,
        run_deps.source_state_rows or {},
        adapter="static",
        force_refresh_all=run_deps.force_refresh_all,
    )
    entry_report["cacheDecision"] = clean_text(cache_decision.get("cacheDecision")) or "run_now"
    entry_report["cacheDecisionReason"] = (
        clean_text(cache_decision.get("cacheDecisionReason")) or "run_now"
    )
    state_entry = _as_dict((run_deps.source_state_rows or {}).get(source_name))
    return StaticSourceContext(
        run_deps=run_deps,
        runtime_config=runtime_config,
        html_fetcher=html_fetcher,
        source=source,
        source_name=source_name,
        company=company,
        pages=pages,
        entry_report=entry_report,
        state_entry=state_entry,
        selected_source_count=max(0, int(selected_source_count)),
        jobs=jobs,
        warnings=warnings,
        errors=errors,
        details=details,
    )
