"""Jobs pipeline source execution loop helpers.

AI boundary owns: concurrent per-source execution loop, browser fallback coordination, and source runner dispatch.
AI boundary implement in: this file for source loop mechanics; result normalization and progress reporting stay in sibling leaves.
AI boundary search before contracts: pipeline stage source execution, source result helpers, adapter runners, and pipeline tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused pipeline source-loop tests.
"""

from __future__ import annotations

import copy
import pathlib
import queue
import threading
import time
from collections.abc import Callable, Mapping
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass
from threading import BoundedSemaphore, Lock
from typing import Any, cast

from src.jobs.browser_fallback import (
    ENVIRONMENT_BLOCKED_ERROR_TEXT,
    REFUSAL_ERROR_TEXT,
    BrowserFallbackCircuitBreaker,
    BrowserFallbackResult,
    is_browser_fallback_environment_error,
)
from src.jobs.browser_fallback_pool import BrowserFallbackPool, browser_pool_enabled
from src.jobs.common import config as common_config
from src.jobs.models import CanonicalJob
from src.jobs.text_utils import clean_text
from src.shared.profile_utils import run_profiled, run_profiled_alloc

from .pipeline_runtime_summary import PipelineTaskRuntime
from .pipeline_source_progress import (
    emit_progress_line,
    fallback_error_report,
    mark_task_finished,
    mark_task_started,
)
from .pipeline_source_results import execute_loader
from .state_source_records import set_browser_fallback_state

# A refused fallback call is evidence the breaker is closed, not evidence it must stay
# closed for the rest of the run. The mid-run probe answers "can a fresh browser render
# now?" within a minute of the failure instead of after the 30-minute cooldown -- but no
# more than once a minute, so a browser that is genuinely gone is not relaunched for
# every source that asks for fallback.
_MIDRUN_BROWSER_PROBE_INTERVAL_SECONDS = 60
# One probe plus one bounded retry. A browser that cannot render twice in a row is an
# environment failure for this run, not demand worth spending on every browser source.
_BROWSER_PREFLIGHT_MAX_ATTEMPTS = 2


@dataclass(frozen=True)
class SourceExecutionStageConfig:
    max_workers: int
    timeout_s: int
    retries: int
    backoff_s: float
    static_detail_concurrency: int
    google_sheets_redirect_concurrency: int
    started_at: str
    show_progress: bool
    force_refresh_all: bool
    browser_fallback_cooldown_minutes: int
    browser_fallback_max_workers: int = common_config.DEFAULT_BROWSER_FALLBACK_MAX_WORKERS


class SourceCeilingExceeded(TimeoutError):
    """One source exceeded the fetch stage's last-resort wall-clock ceiling."""


def _run_with_source_ceiling(
    run: Callable[[], tuple[dict[str, Any], list[CanonicalJob]]],
    *,
    source_name: str,
    ceiling_s: float,
) -> tuple[dict[str, Any], list[CanonicalJob]]:
    """Run one source, abandoning it if it outlives the stage's wall-clock ceiling.

    Python cannot kill a thread wedged in a socket read, so the work runs on a
    daemon thread and the caller stops waiting at the deadline. Daemon ownership
    also means an abandoned source cannot keep the fetch process alive at exit.
    The caller records a timeout report, so the source still keeps its slot.
    """
    if ceiling_s <= 0:
        return run()
    outcome: queue.Queue[tuple[bool, Any]] = queue.Queue(maxsize=1)

    def _work() -> None:
        try:
            outcome.put((True, run()))
        except BaseException as exc:  # re-raised on the caller thread
            outcome.put((False, exc))

    threading.Thread(
        target=_work,
        name=f"fetch-source-{clean_text(source_name)[:40] or 'source'}",
        daemon=True,
    ).start()
    try:
        ok, payload = outcome.get(timeout=float(ceiling_s))
    except queue.Empty:
        raise SourceCeilingExceeded(
            f"per-source ceiling timeout: {ceiling_s:g}s exceeded"
        ) from None
    if not ok:
        raise payload
    return cast(tuple[dict[str, Any], list[CanonicalJob]], payload)


_HEAP_DIAGNOSTICS_ENV = "BALUFFO_FETCH_HEAP_DIAGNOSTICS"


def _heap_diagnostics_enabled() -> bool:
    import os

    return str(os.environ.get(_HEAP_DIAGNOSTICS_ENV) or "").strip().lower() in {
        "1",
        "true",
        "yes",
        "on",
    }


def _run_heap_sampler(stop, data_dir: Any, interval_s: float = 60.0) -> None:
    """Diagnostics-only: sample global tracemalloc stats to fetch-heap.jsonl.

    ponytail: gated behind BALUFFO_FETCH_HEAP_DIAGNOSTICS=1; distorts wall-clock
    (tracemalloc overhead) — diagnosis only, never a benchmark config.
    """
    import json as _json
    import tracemalloc

    if not tracemalloc.is_tracing():
        tracemalloc.start()
    out_dir = pathlib.Path(str(data_dir)) / "perf-profiles"
    out_dir.mkdir(parents=True, exist_ok=True)
    log = out_dir / "fetch-heap.jsonl"
    while not stop.is_set():
        current, peak = tracemalloc.get_traced_memory()
        top = []
        try:
            for stat in tracemalloc.take_snapshot().statistics("filename")[:25]:
                frame = stat.traceback[0] if stat.traceback else None
                top.append(
                    {
                        "frame": f"{frame.filename}:{frame.lineno}" if frame else "<unknown>",
                        "size_mib": round(stat.size / (1024 * 1024), 2),
                        "count": stat.count,
                    }
                )
        except Exception:
            pass
        try:
            with log.open("a", encoding="utf-8") as fh:
                fh.write(
                    _json.dumps(
                        {
                            "t": time.time(),
                            "current_mib": round(current / 1048576, 1),
                            "peak_mib": round(peak / 1048576, 1),
                            "top": top,
                        }
                    )
                    + "\n"
                )
        except OSError:
            pass
        stop.wait(interval_s)


def run_source_execution_stage(
    *,
    config,
    selected_loaders,
    fetch_text_limited,
    fetch_text_static_limited=None,
    static_listing_async_fetch=None,
    source_state_rows,
    redirect_resolver,
    task_runtime: PipelineTaskRuntime | None = None,
    task_rows,
    task_lock: Lock,
    thread_local,
    write_task_state,
    write_progress_report,
    canonical_rows: list[CanonicalJob],
    source_reports: list[dict[str, Any]],
    fetched_rows_writer: Any | None = None,
    runtime_payload: dict[str, Any] | None = None,
) -> None:
    heap_stop = None
    heap_thread = None
    if _heap_diagnostics_enabled() and fetched_rows_writer is not None:
        stop = threading.Event()
        heap_thread = threading.Thread(
            target=_run_heap_sampler,
            args=(stop, fetched_rows_writer.path.parent),
            name="fetch-heap-sampler",
            daemon=True,
        )
        heap_stop = stop
        heap_thread.start()
    if task_runtime is None:
        task_runtime = PipelineTaskRuntime(
            task_lock=task_lock,
            task_rows=task_rows,
            thread_local=thread_local,
            current_phase_key="",
            current_phase_label="",
            current_output_count=0,
            show_progress=bool(config.show_progress),
        )
    source_ceiling_s = common_config.fetch_source_ceiling_s()
    pool: BrowserFallbackPool | None = BrowserFallbackPool() if browser_pool_enabled() else None
    try:
        browser_fallback_guard, guarded_try_playwright = _browser_fallback_runtime(
            source_state_rows,
            cooldown_minutes=config.browser_fallback_cooldown_minutes,
            max_workers=config.max_workers,
            browser_fallback_max_workers=getattr(
                config,
                "browser_fallback_max_workers",
                common_config.DEFAULT_BROWSER_FALLBACK_MAX_WORKERS,
            ),
            pool=pool,
        )
        guarded_try_playwright_json = _browser_fallback_capture_runtime(
            browser_fallback_guard,
            max_workers=config.max_workers,
            browser_fallback_max_workers=getattr(
                config,
                "browser_fallback_max_workers",
                common_config.DEFAULT_BROWSER_FALLBACK_MAX_WORKERS,
            ),
            pool=pool,
        )
        preflight_blocked = False
        if (
            pool is not None
            and browser_fallback_guard is not None
            and (guarded_try_playwright is not None or guarded_try_playwright_json is not None)
        ):
            preflight_health, preflight_blocked, preflight_attempts = _run_browser_preflight(
                pool, browser_fallback_guard
            )
            if preflight_blocked:
                browser_fallback_guard.mark_environment_blocked()
                blocked_cause = clean_text(browser_fallback_guard.last_error)
                guarded_try_playwright = _environment_blocked_lane(blocked_cause)
                guarded_try_playwright_json = _environment_blocked_capture_lane(blocked_cause)
                pool.close()
                pool = None
                if runtime_payload is not None:
                    runtime_payload["browserFallbackEnvironmentBlocked"] = True
                    if preflight_health is not None:
                        runtime_payload["browserFallbackHealth"] = preflight_health
                stage = clean_text((preflight_health or {}).get("stage")) or "unknown"
                emit_progress_line(
                    "[jobs_fetcher] WARN browserFallbackEnvironmentBlocked=true "
                    f"attempts={preflight_attempts} stage={stage}"
                )
        if not preflight_blocked:
            guarded_try_playwright, guarded_try_playwright_json = _wire_mid_run_browser_recovery(
                pool,
                browser_fallback_guard,
                guarded_try_playwright,
                guarded_try_playwright_json,
            )
        _emit_browser_fallback_status(
            bool(config.show_progress),
            guarded_try_playwright,
            config,
            environment_blocked=preflight_blocked,
        )

        def execute_started(source_name, loader):
            return _execute_loader_started(
                source_name=source_name,
                loader=loader,
                config=config,
                fetch_text_limited=fetch_text_limited,
                fetch_text_static_limited=fetch_text_static_limited,
                static_listing_async_fetch=static_listing_async_fetch,
                source_state_rows=source_state_rows,
                redirect_resolver=redirect_resolver,
                task_runtime=task_runtime,
                task_rows=task_rows,
                task_lock=task_lock,
                thread_local=thread_local,
                write_task_state=write_task_state,
                write_progress_report=write_progress_report,
                guarded_try_playwright=guarded_try_playwright,
                guarded_try_playwright_json=guarded_try_playwright_json,
                source_ceiling_s=source_ceiling_s,
                show_progress=bool(config.show_progress),
            )

        write_progress_report(force=True)
        write_task_state(force=True)
        _run_selected_loaders(
            selected_loaders=selected_loaders,
            max_workers=config.max_workers,
            execute_loader_started=execute_started,
            canonical_rows=canonical_rows,
            source_reports=source_reports,
            fetched_rows_writer=fetched_rows_writer,
            source_state_rows=source_state_rows,
        )
        if pool is not None and bool(config.show_progress):
            metrics = pool.metrics.snapshot()
            emit_progress_line(
                "[jobs_fetcher] INFO browserPool "
                f"acquisitions={metrics['pool_acquisitions']} "
                f"startupMs={metrics['pool_startup_ms']} "
                f"relaunchCount={metrics['pool_relaunch_count']}"
            )
        browser_health = _browser_health_probe(pool, browser_fallback_guard)
        if browser_health is not None and runtime_payload is not None:
            runtime_payload["browserFallbackHealth"] = browser_health
        if runtime_payload is not None and browser_fallback_guard is not None:
            # Saturation visibility (2026-09-15): stamp the per-run fallback
            # demand accounting into the runtime payload so the fetch report
            # shows refused fallback demand instead of it surfacing only as
            # silent got_html=False escalation log lines.
            runtime_payload["browserFallbackDemand"] = {
                "attempts": int(browser_fallback_guard.demand_attempts),
                "refused": int(browser_fallback_guard.demand_refused),
                "pages": int(browser_fallback_guard.demand_pages),
                "servedWithHtml": int(browser_fallback_guard.demand_served_with_html),
                "servedEmpty": int(browser_fallback_guard.demand_served_empty),
                # `servedEmpty` alone was one bucket for two opposite findings: a browser
                # that could not launch, and a page that rendered with nothing in it. The
                # split is what makes the refused population readable -- 716 of 843 attempts
                # were refused in the v8 run and nothing said whether that was a closed
                # breaker or a missing browser.
                "servedEmptyEnvironment": int(
                    browser_fallback_guard.demand_served_empty_environment
                ),
                "servedEmptyPage": int(browser_fallback_guard.demand_served_empty_page),
            }
        _stamp_browser_fallback_cause(source_reports, browser_fallback_guard)
        if runtime_payload is not None:
            runtime_payload["browserFallbackEnvironmentBlockedSources"] = (
                _environment_blocked_source_count(source_reports)
            )
    finally:
        if heap_stop is not None:
            heap_stop.set()
        if pool is not None:
            pool.close()
    set_browser_fallback_state(source_state_rows, browser_fallback_guard.to_state_row())


def _browser_health_probe(
    pool: BrowserFallbackPool | None,
    guard: BrowserFallbackCircuitBreaker | None,
    *,
    force: bool = False,
) -> dict[str, Any] | None:
    """Probe the browser after an environment-level failure.

    The breaker's ``last_error`` is the normalized token the fallback policy
    needs, not the error that caused it. A launch/navigation probe after the run
    preserves that original finding and says whether a fresh browser can still
    launch and render, which is the difference between a broken environment and
    one bad page.

    ``force`` is for a probe triggered by an actual refusal. A cooldown resumed from
    source state can carry no ``last_error`` (legacy rows), and there the refusal itself
    is the evidence that the breaker is closed. The end-of-run probe keeps the evidence
    gate, so a healthy run never launches a browser just to check on it.
    """
    if pool is None or guard is None:
        return None
    if not force:
        has_environment_failure = int(guard.demand_served_empty_environment or 0) > 0
        if not has_environment_failure and not clean_text(guard.last_error):
            return None
    try:
        health = pool.health_probe()
    except (OSError, RuntimeError, ValueError) as exc:
        health = {
            "ok": False,
            "stage": "probe",
            "error": str(exc),
            "errorType": type(exc).__name__,
            "durationMs": 0,
        }
    if bool(health.get("ok")):
        record_recovered = getattr(guard, "record_health_probe_success", None)
        if callable(record_recovered):
            record_recovered()
    status = "ok=true" if bool(health.get("ok")) else "ok=false"
    stage = clean_text(health.get("stage")) or "unknown"
    error = clean_text(health.get("error"))
    last_stage = clean_text(health.get("lastFailureStage"))
    original_error = clean_text(health.get("lastNavigationError")) or clean_text(
        health.get("lastLaunchError")
    )
    original_error = " ".join(original_error.split())[:500]
    retained = [f"lastFailureStage={last_stage}"] if last_stage else []
    if original_error:
        retained.append(f"lastFailure={original_error!r}")
    emit_progress_line(
        f"[jobs_fetcher] INFO browserHealth {status} stage={stage} "
        f"durationMs={int(health.get('durationMs') or 0)}"
        + (f" error={error!r}" if error else "")
        + (" " + " ".join(retained) if retained else "")
    )
    return dict(health)


def _run_browser_preflight(
    pool: BrowserFallbackPool | None,
    guard: BrowserFallbackCircuitBreaker | None,
    *,
    max_attempts: int = _BROWSER_PREFLIGHT_MAX_ATTEMPTS,
) -> tuple[dict[str, Any] | None, bool, int]:
    """Probe the browser once before sources run, with one bounded retry.

    Returns ``(health, blocked, attempts)``. A run whose first probe cannot launch or
    render gets one fresh attempt; if that also fails, the run is environment-blocked
    and neither browser lane should touch the pool or breaker again. A successful probe
    clears a cooldown carried in from an earlier run.
    """
    if pool is None or guard is None:
        return None, False, 0
    attempts = 0
    health: dict[str, Any] | None = None
    for _ in range(max(1, int(max_attempts or 1))):
        attempts += 1
        try:
            health = _browser_health_probe(pool, guard, force=True)
        except Exception as exc:  # noqa: BLE001 - a failed probe must not abort the run
            health = {
                "ok": False,
                "stage": "preflight",
                "error": str(exc),
                "errorType": type(exc).__name__,
                "durationMs": 0,
            }
        if health is None:
            return None, False, attempts
        if bool(health.get("ok")):
            return health, False, attempts
    return health, health is not None and not bool(health.get("ok")), attempts


def _environment_blocked_lane(cause: str) -> Callable[[str, int], tuple[str, str]]:
    """A blocked lane that carries the preflight's captured cause on each result."""

    def _lane(_url: str, _timeout_s: int) -> tuple[str, str]:
        return BrowserFallbackResult(("", ENVIRONMENT_BLOCKED_ERROR_TEXT), cause)

    return _lane


def _environment_blocked_capture_lane(
    cause: str,
) -> Callable[[str, int], tuple[str, str, list[tuple[str, str]]]]:
    def _lane(_url: str, _timeout_s: int) -> tuple[str, str, list[tuple[str, str]]]:
        return BrowserFallbackResult(("", ENVIRONMENT_BLOCKED_ERROR_TEXT, []), cause)

    return _lane


class _MidRunBrowserProbe:
    """Reopen a closed breaker mid-run when a fresh browser proves it can render.

    The end-of-run probe helps the *next* run: a long fetch that loses the browser in
    its first minutes refuses every fallback call until the 30-minute cooldown expires,
    even when the failure was a transient launch error. This check is demand-triggered
    -- a refused call asks for it -- and rate-limited, because a probe is a browser
    launch, not a cheap HTTP request.
    """

    def __init__(
        self,
        pool: BrowserFallbackPool | None,
        guard: BrowserFallbackCircuitBreaker | None,
        *,
        interval_seconds: float = _MIDRUN_BROWSER_PROBE_INTERVAL_SECONDS,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._pool = pool
        self._guard = guard
        self._interval_seconds = max(0.0, float(interval_seconds))
        self._clock = clock
        self._lock = Lock()
        self._last_probe_at: float | None = None
        self.probe_count = 0
        self.last_health: dict[str, Any] | None = None

    def maybe_recover(self) -> bool:
        """Probe at most once per interval; return whether a retry can proceed.

        The lock is held across the probe on purpose: concurrent loaders can be refused
        in the same second and one successful launch is evidence for all of them, so
        they queue behind a single probe instead of launching a browser each. A failed
        probe leaves the cooldown untouched, which is what keeps a broken environment
        from costing one launch per refused source.
        """
        with self._lock:
            now = self._clock()
            if self._last_probe_at is not None:
                elapsed = now - self._last_probe_at
                if elapsed < self._interval_seconds:
                    return False
            self._last_probe_at = now
            self.probe_count += 1
            try:
                health = _browser_health_probe(self._pool, self._guard, force=True)
            except Exception:
                # A recovery check must never turn a refused call into a source error;
                # the refusal is already handled as an empty fallback result.
                return False
            self.last_health = health if isinstance(health, dict) else None
            recovered = bool(health and health.get("ok"))
            if recovered:
                emit_progress_line(
                    f"[jobs_fetcher] INFO browserMidRunRecovery ok=true probes={self.probe_count}"
                )
            return recovered


def _is_browser_fallback_refusal(error: str) -> bool:
    """Whether a fallback result is the breaker refusing the call, not a page failure."""
    return clean_text(error) == REFUSAL_ERROR_TEXT


def _with_mid_run_recovery(
    try_playwright: Callable[[str, int], tuple[str, str]],
    probe: _MidRunBrowserProbe,
) -> Callable[[str, int], tuple[str, str]]:
    """Retry a cooldown refusal once, and only after the browser proved it works.

    Only a refusal carries the cooldown marker; a page that failed on its own is
    returned unchanged. Retrying is what turns a successful probe into work -- without
    it the breaker would open but the call that discovered the recovery would still
    come back empty.
    """

    def _wrapped(url: str, timeout_s: int) -> tuple[str, str]:
        result = try_playwright(url, timeout_s)
        if not _is_browser_fallback_refusal(result[1]) or not probe.maybe_recover():
            return result
        return try_playwright(url, timeout_s)

    return _wrapped


def _with_mid_run_recovery_capture(
    try_capture: Callable[[str, int], tuple[str, str, list[tuple[str, str]]]],
    probe: _MidRunBrowserProbe,
) -> Callable[[str, int], tuple[str, str, list[tuple[str, str]]]]:
    """The capture lane's half of :func:`_with_mid_run_recovery`.

    The capture lane shares the breaker with the HTML lane, so it shares the recovery
    too: a run whose boards only need rendered JSON must not stay refused while the
    HTML lane's probe would already have opened the breaker.
    """

    def _wrapped(url: str, timeout_s: int) -> tuple[str, str, list[tuple[str, str]]]:
        result = try_capture(url, timeout_s)
        if not _is_browser_fallback_refusal(result[1]) or not probe.maybe_recover():
            return result
        return try_capture(url, timeout_s)

    return _wrapped


def _wire_mid_run_browser_recovery(
    pool: BrowserFallbackPool | None,
    guard: BrowserFallbackCircuitBreaker | None,
    guarded_try_playwright: Callable[[str, int], tuple[str, str]] | None,
    guarded_try_playwright_json: Callable[[str, int], tuple[str, str, list[tuple[str, str]]]]
    | None,
) -> tuple[
    Callable[[str, int], tuple[str, str]] | None,
    Callable[[str, int], tuple[str, str, list[tuple[str, str]]]] | None,
]:
    """Attach the shared recovery check to both fallback lanes.

    One probe object, one interval: the two lanes are the same browser and the same
    breaker, so a probe spent by either lane is evidence for both.
    """
    if pool is None or guard is None:
        return guarded_try_playwright, guarded_try_playwright_json
    probe = _MidRunBrowserProbe(pool, guard)
    if guarded_try_playwright is not None:
        guarded_try_playwright = _with_mid_run_recovery(guarded_try_playwright, probe)
    if guarded_try_playwright_json is not None:
        guarded_try_playwright_json = _with_mid_run_recovery_capture(
            guarded_try_playwright_json, probe
        )
    return guarded_try_playwright, guarded_try_playwright_json


def _stamp_browser_fallback_cause(
    source_reports: list[dict[str, Any]] | None,
    guard: BrowserFallbackCircuitBreaker | None,
) -> None:
    """Put the run's breaker cause on every row that asked for browser fallback.

    A row that recommends fallback records a *need*; the run-level breaker records what
    actually happened to it. Neither was visible beside the other, so the 8 ashby boards that
    errored with "no jobs extracted from ashby board html" and `browserFallbackRecommended:
    true` looked like boards that were never given a chance. The fields are named ``Run*``
    because the cause is the run's, not the row's.

    A row whose own attempt came back empty is a different case: it has a per-row outcome and
    no cause, which is how the v8 replay's 988 of 1,032 refusals read as "cooldown active"
    with nothing explaining the cooldown. The lane that made the attempt writes the cause it
    recorded beside ``browserFallbackAttemptError``; this pass copies it to
    ``browserFallbackLastError`` only when that same error says the lane failed. A row that
    only *recommended* fallback and was never tried keeps no row-level cause -- it has no
    attempt to explain.

    The pass does not invent a row cause from the run's last failure. That value is last-wins,
    so it is not evidence about a different attempt; a row whose lane recorded no cause stays
    empty while `browserFallbackRunLastError` still describes the run.
    """
    if not source_reports or guard is None:
        return
    cause = clean_text(guard.last_error)
    refusal = clean_text(guard.last_refusal_reason)
    if not cause and not refusal:
        return
    for row in source_reports:
        if not isinstance(row, dict):
            continue
        attempted = _row_attempted_browser_fallback(row)
        if not attempted and not _row_recommends_browser_fallback(row):
            continue
        if cause:
            row["browserFallbackRunLastError"] = cause
        if attempted:
            attempt_error, attempt_cause = _row_browser_fallback_attempt(row)
            if attempt_cause and is_browser_fallback_environment_error(attempt_error):
                row["browserFallbackLastError"] = attempt_cause
        if refusal:
            row["browserFallbackRunRefusalReason"] = refusal


def _row_attempted_browser_fallback(row: Mapping[str, Any]) -> bool:
    """Whether a report row actually asked the browser lane for a page.

    The breaker counts a refusal as an attempt, so a refused row is in this set -- which is
    the point: it tried and got an error, and that error deserves a cause. Like the
    recommendation flag, the attempt can be written on the row's **detail** during the fetch
    and only hoisted later, so both levels are read.
    """
    if bool(row.get("browserFallbackAttempted")):
        return True
    for detail in row.get("details") or []:
        if isinstance(detail, dict) and bool(detail.get("browserFallbackAttempted")):
            return True
    return False


def _row_browser_fallback_attempt(row: Mapping[str, Any]) -> tuple[str, str]:
    """The row's fallback error and the cause recorded for that same attempt.

    The fields can be written on the row's **detail** during the fetch and hoisted later, so
    both levels are read. A served attempt records no error and returns ``("", "")``; it has
    no failure to explain. A lane failure and a page-empty finding both return their error,
    and the caller checks which one it is before using the cause.
    """
    error = clean_text(row.get("browserFallbackAttemptError"))
    if error:
        return error, clean_text(row.get("browserFallbackLastError"))
    for detail in row.get("details") or []:
        if not isinstance(detail, dict):
            continue
        error = clean_text(detail.get("browserFallbackAttemptError"))
        if error:
            return error, clean_text(detail.get("browserFallbackLastError"))
    return "", ""


def _row_recommends_browser_fallback(row: Mapping[str, Any]) -> bool:
    """Whether a report row asked for browser fallback, at the time this runs.

    The flag is written on the row's **detail** during the fetch and only hoisted to the top
    level later, by report normalization. Checking the top level alone stamped nothing: the v9
    replay had 95 rows recommending fallback and 0 carrying the run's cause, which is the
    false green this change was meant to remove.
    """
    if bool(row.get("browserFallbackRecommended")):
        return True
    for detail in row.get("details") or []:
        if isinstance(detail, dict) and bool(detail.get("browserFallbackRecommended")):
            return True
    return False


def _environment_blocked_source_count(source_reports: list[dict[str, Any]] | None) -> int:
    count = 0
    for row in source_reports or []:
        if not isinstance(row, dict):
            continue
        text = " ".join(
            clean_text(row.get(key))
            for key in (
                "browserFallbackAttemptError",
                "browserFallbackRunLastError",
                "error",
            )
        ).lower()
        if "environment blocked" in text:
            count += 1
    return count


TryPlaywrightFn = Callable[[str, int], tuple[str, str]]


def resolve_fetch_browser_fallback_helper() -> TryPlaywrightFn | None:
    try:
        from src.bridge.source_check_http import try_fetch_with_playwright

        return try_fetch_with_playwright
    except ImportError:
        return None


def _build_capped_try_playwright(
    try_playwright: TryPlaywrightFn,
    *,
    max_concurrent: int,
    pool: Any = None,
) -> TryPlaywrightFn:
    gate = BoundedSemaphore(max(1, int(max_concurrent or 1)))
    if pool is not None:
        try_playwright = pool.fetch

    def capped_try_playwright(url: str, timeout_s: int) -> tuple[str, str]:
        gate.acquire()
        try:
            return try_playwright(url, timeout_s)
        finally:
            gate.release()

    return capped_try_playwright


def _build_capped_try_playwright_capture(
    try_capture: Any,
    *,
    max_concurrent: int,
    pool: Any = None,
) -> Any:
    """Cap a capture callable the way :func:`_build_capped_try_playwright` caps an HTML one.

    The concurrency cap is shared policy, not an optimisation: a browser pool with one browser
    and twelve callers is how a fetch stage starves itself.
    """
    gate = BoundedSemaphore(max(1, int(max_concurrent or 1)))
    capture: Callable[[str, int], tuple[str, str, list[tuple[str, str]]]] = (
        pool.fetch_captured if pool is not None else try_capture
    )

    def capped_capture(url: str, timeout_s: int) -> tuple[str, str, list[tuple[str, str]]]:
        gate.acquire()
        try:
            return capture(url, timeout_s)
        finally:
            gate.release()

    return capped_capture


def _browser_fallback_runtime(
    source_state_rows: dict[str, dict[str, Any]] | None,
    *,
    cooldown_minutes: int,
    max_workers: int,
    browser_fallback_max_workers: int = common_config.DEFAULT_BROWSER_FALLBACK_MAX_WORKERS,
    pool: BrowserFallbackPool | None = None,
) -> tuple[BrowserFallbackCircuitBreaker, Callable[[str, int], tuple[str, str]] | None]:
    try_playwright = resolve_fetch_browser_fallback_helper()
    browser_fallback_guard = BrowserFallbackCircuitBreaker.from_state(
        source_state_rows,
        cooldown_minutes=cooldown_minutes,
    )
    if try_playwright is None:
        return browser_fallback_guard, None
    fallback_cap = int(browser_fallback_max_workers or 0)
    if browser_fallback_max_workers == 0:
        return browser_fallback_guard, None
    if fallback_cap < 0:
        fallback_cap = int(max_workers or 1)
    capped_try_playwright = _build_capped_try_playwright(
        try_playwright,
        max_concurrent=max(1, min(fallback_cap, int(max_workers or 1))),
        pool=pool,
    )
    return browser_fallback_guard, browser_fallback_guard.wrap(capped_try_playwright)


def _browser_fallback_capture_runtime(
    browser_fallback_guard: BrowserFallbackCircuitBreaker,
    *,
    max_workers: int,
    browser_fallback_max_workers: int = common_config.DEFAULT_BROWSER_FALLBACK_MAX_WORKERS,
    pool: BrowserFallbackPool | None = None,
) -> Callable[[str, int], tuple[str, str, list[tuple[str, str]]]] | None:
    """The guarded capture callable the rendered-JSON lane uses, or ``None``.

    Built beside the HTML fallback and gated by the *same* breaker, so the capture lane
    cannot spend browser time while the breaker is closed for an environment failure -- and
    so its demand lands in the same counters, which is the only way the two are comparable.
    ``browser_fallback_max_workers == 0`` disables fallback entirely, so it disables capture
    too.
    """
    if pool is None or int(browser_fallback_max_workers or 0) == 0:
        return None
    try:
        try_capture = getattr(pool, "fetch_captured", None)
    except Exception:  # pragma: no cover - a pool without capture support
        return None
    if not callable(try_capture):
        return None
    fallback_cap = int(browser_fallback_max_workers or 0)
    if fallback_cap < 0:
        fallback_cap = int(max_workers or 1)
    capped = _build_capped_try_playwright_capture(
        try_capture,
        max_concurrent=max(1, min(fallback_cap, int(max_workers or 1))),
        pool=pool,
    )
    return browser_fallback_guard.wrap_capture(capped)


def _emit_browser_fallback_status(
    show_progress: bool,
    guarded_try_playwright: Callable[[str, int], tuple[str, str]] | None,
    config: Any,
    *,
    environment_blocked: bool = False,
) -> None:
    if not show_progress:
        return
    if environment_blocked:
        emit_progress_line(
            "[jobs_fetcher] INFO browserFallbackEnabled=true browserFallbackEnvironmentBlocked=true"
        )
        return
    if guarded_try_playwright is not None:
        fallback_cap = int(
            getattr(
                config,
                "browser_fallback_max_workers",
                common_config.DEFAULT_BROWSER_FALLBACK_MAX_WORKERS,
            )
        )
        if fallback_cap < 0:
            fallback_cap = int(config.max_workers or 1)
        emit_progress_line(
            f"[jobs_fetcher] INFO browserFallbackEnabled=true browserFallbackCap={max(1, fallback_cap)}"
        )
        return
    emit_progress_line("[jobs_fetcher] INFO browserFallbackEnabled=false")


def _source_state_snapshot_for_worker(
    source_state_rows: Any,
    source_name: str,
) -> dict[str, Any]:
    """Detach one source worker from the shared source-state mapping.

    A shallow mapping copy isolates a late top-level assignment. The source's own
    row is deep copied because most adapters read it through ``.get`` and mutate
    nested counters in place; a shallow copy alone would still leak those writes.
    Other rows stay shared: the adapters read them but do not write them, and deep
    copying every row for every source would multiply a 2k-source state map.
    """
    if not isinstance(source_state_rows, dict):
        return {}
    snapshot = dict(source_state_rows)
    source_row = source_state_rows.get(source_name)
    if isinstance(source_row, dict):
        snapshot[source_name] = copy.deepcopy(source_row)
    return snapshot


def _execute_loader_started(
    *,
    source_name,
    loader,
    config,
    fetch_text_limited,
    fetch_text_static_limited,
    static_listing_async_fetch,
    source_state_rows,
    redirect_resolver,
    task_runtime: PipelineTaskRuntime,
    task_rows,
    task_lock: Lock,
    thread_local,
    write_task_state,
    write_progress_report,
    guarded_try_playwright,
    guarded_try_playwright_json=None,
    source_ceiling_s: float = 0.0,
    show_progress: bool,
) -> tuple[dict[str, Any], list[CanonicalJob]]:
    started_monotonic = time.perf_counter()
    mark_task_started(
        source_name=source_name,
        task_runtime=task_runtime,
        task_rows=task_rows,
        task_lock=task_lock,
        write_task_state=write_task_state,
        show_progress=show_progress,
    )

    # The worker must never receive the shared source-state mapping. A loader that
    # outlives the ceiling is left running on its daemon thread, so any state write
    # it makes after this point would land after the timeout report was chosen and
    # could make the timed-out source look fresh next run. Treat this as a read-only
    # snapshot: top-level writes go to the copy, and the source's own row is deep
    # copied so nested mutations are isolated too. Source-state persistence belongs
    # to finalization, which applies only the reports that actually completed.
    worker_source_state_rows = (
        _source_state_snapshot_for_worker(source_state_rows, source_name)
        if source_ceiling_s > 0
        else source_state_rows
    )

    def _invoke_run_profiled():
        return run_profiled(
            execute_loader,
            name=source_name,
            loader=loader,
            config=config,
            fetch_text_limited=fetch_text_limited,
            fetch_text_static_limited=fetch_text_static_limited,
            static_listing_async_fetch=static_listing_async_fetch,
            source_state_rows=worker_source_state_rows,
            redirect_resolver=redirect_resolver,
            task_runtime=task_runtime,
            task_rows=task_rows,
            task_lock=task_lock,
            thread_local=thread_local,
            write_task_state=write_task_state,
            guarded_try_playwright=guarded_try_playwright,
            guarded_try_playwright_json=guarded_try_playwright_json,
            profile_name=f"adapter_{source_name}",
        )

    try:
        # ponytail: alloc profiling wraps cprofile (outermost) so per-source
        # peak-RSS capture includes any overhead of the cprofile shim itself.
        report, canonical_batch = _run_with_source_ceiling(
            lambda: run_profiled_alloc(
                _invoke_run_profiled,
                profile_name=f"adapter_alloc_{source_name}",
                source_name=source_name,
            ),
            source_name=source_name,
            ceiling_s=source_ceiling_s,
        )
    except SourceCeilingExceeded as exc:
        # The abandoned worker keeps running on its daemon thread and its late
        # result is dropped. The row marker stops it from refreshing the finished
        # row; mark_task_finished below is what records the timeout for this slot.
        report = fallback_error_report(
            source_name,
            exc,
            classification="timeout",
            deadline_kind="source_ceiling",
            duration_ms=int(round((time.perf_counter() - started_monotonic) * 1000)),
        )
        canonical_batch = []
        with task_lock:
            row = task_rows.get(source_name)
            if isinstance(row, dict):
                row["_sourceCeilingExceeded"] = True
    except Exception as exc:  # a profiler/task-state failure stays in its slot
        report = fallback_error_report(source_name, exc)
        canonical_batch = []
    mark_task_finished(
        source_name=source_name,
        report=report,
        task_runtime=task_runtime,
        task_rows=task_rows,
        task_lock=task_lock,
        write_progress_report=write_progress_report,
        write_task_state=write_task_state,
        show_progress=show_progress,
    )
    return report, canonical_batch


_TRIM_EVERY_N_COMPLETIONS = 50
_trim_state = {"completed": 0}


def _trim_fetch_allocator() -> None:
    """Periodically gc + return freed arenas to the OS during the fetch stage.

    ponytail: finalize already trims via `_return_freed_memory_to_os`, but a
    2k-source cold fetch never trims mid-run — mixed-size transient allocations
    (bodies, parse trees) fragment glibc arenas and RSS high-water drifts ~hundreds
    of MiB even though the live set is flat. Trim cost is ms-scale every 50
    completions; no-op where malloc_trim is absent (non-glibc).
    """

    import gc as _gc

    _gc.collect()
    try:
        import ctypes

        malloc_trim = getattr(ctypes.CDLL(None), "malloc_trim", None)
        if malloc_trim is not None:
            malloc_trim(0)
    except (AttributeError, OSError, TypeError, ValueError):
        pass


def _append_loader_result(
    result: tuple[dict[str, Any], list[CanonicalJob]],
    *,
    canonical_rows: list[CanonicalJob],
    source_reports: list[dict[str, Any]],
    fetched_rows_writer: Any | None = None,
) -> None:
    report, canonical_batch = result
    # ponytail: stream fetched rows to sidecar instead of pinning 25k+ CanonicalJobs
    # through the whole ThreadPool window. Keep the legacy in-mem extend only
    # when the writer is absent (unit tests) or when sidecar allocation failed.
    if fetched_rows_writer is not None and canonical_batch:
        try:
            fetched_rows_writer.append_canonical_jobs(canonical_batch)
        except Exception:
            canonical_rows.extend(canonical_batch)
        # else: batch is now durable on disk — reference dies with the stack
        # frame, so fetch-window RSS stays at seeded-rows + in-flight batches.
    else:
        canonical_rows.extend(canonical_batch)
    source_reports.append(report)
    _trim_state["completed"] += 1
    if _trim_state["completed"] % _TRIM_EVERY_N_COMPLETIONS == 0:
        _trim_fetch_allocator()


_MAX_BUFFERED_APPEND_RESULTS_PER_WORKER = 16
_MIN_BUFFERED_APPEND_RESULTS = 256


def _expected_source_work_ms(source_name: str, source_state_rows: Any) -> int:
    """Last observed cost of one source. Only used to order submission."""
    if not isinstance(source_state_rows, dict):
        return 0
    entry = source_state_rows.get(source_name)
    if not isinstance(entry, dict):
        return 0
    duration_ms = int(entry.get("lastDurationMs") or 0)
    detail_pages = int(entry.get("lastDetailPagesVisited") or 0)
    return max(0, duration_ms + detail_pages * 25)


def _schedule_loader_indices(selected_loaders, source_state_rows) -> list[int]:
    """Canonical indices ordered longest-expected-work first.

    This is the submission order only. Appending stays on the canonical
    (selection) order, so which duplicate payload wins cannot change; the
    permutation just stops a long source from being picked up last. The
    2026-10-23 full run spent its final 4.4 min on two provider loaders
    (workday 277 s, gracklehq 250 s) that had been queued behind all 2,508
    static sources, with the rest of the pool idle.
    """
    return sorted(
        range(len(selected_loaders)),
        key=lambda index: (
            -_expected_source_work_ms(selected_loaders[index][0], source_state_rows),
            index,
        ),
    )


def _run_source_slot(
    execute_loader_started,
    source_name: str,
    loader: Any,
) -> tuple[dict[str, Any], list[CanonicalJob]]:
    """Run one source slot, converting any escaped failure into its own report row.

    ``_execute_loader_started`` already reports expected and unexpected loader errors,
    but it is only one function: a failure in the profiler wrapper, the task-state
    writer, or the executor's own call path would otherwise escape the future and end
    the run at that source. This is the last line of defence, and it sits after the run
    has already paid for every other board.
    """
    try:
        result = execute_loader_started(source_name, loader)
    except Exception as exc:  # one source's failure is not the run's
        return fallback_error_report(source_name, exc), []
    return cast(tuple[dict[str, Any], list[CanonicalJob]], result)


def _take_loader_result(
    future: Future,
    canonical_index: int,
    selected_loaders: Any,
) -> tuple[dict[str, Any], list[CanonicalJob]]:
    """Resolve one slot's future; an executor-level failure still yields its row.

    ``_run_source_slot`` already converts source failures; this catches the cases the
    future itself raises (a cancelled future, an executor error) so one slot can never
    end the stage. It is a separate function to keep the drain loop's branching flat.
    """
    try:
        result = future.result()
    except Exception as exc:
        source_name = selected_loaders[canonical_index][0]
        return fallback_error_report(source_name, exc), []
    return cast(tuple[dict[str, Any], list[CanonicalJob]], result)


def _run_selected_loaders(
    *,
    selected_loaders,
    max_workers: int,
    execute_loader_started,
    canonical_rows: list[CanonicalJob],
    source_reports: list[dict[str, Any]],
    fetched_rows_writer: Any | None = None,
    source_state_rows: Any | None = None,
) -> None:
    def append_result(result) -> None:
        _append_loader_result(
            result,
            canonical_rows=canonical_rows,
            source_reports=source_reports,
            fetched_rows_writer=fetched_rows_writer,
        )

    if max_workers <= 1 or len(selected_loaders) <= 1:
        for source_name, loader in selected_loaders:
            append_result(_run_source_slot(execute_loader_started, source_name, loader))
        return

    # ponytail: bound the live future set. Submitting all 2k loaders at once pins
    # every queued adapter/future in memory and can push the fetch container over
    # the 1.5 GiB cap before fetch finishes.
    #
    # The bound is a *ceiling on live futures*, not a batch barrier. Refill a slot
    # the moment any future resolves so idle workers pull from the backlog instead
    # of waiting for the slowest task in a batch. A fixed window that drains fully
    # before the next submit holds every other worker hostage to a straggler: a
    # single long source (observed: one google_sheets task running ~452s) stalled
    # the whole stage while 1857 sources sat queued.
    window = max(8, max_workers * 4)
    # Submission order is LPT (longest expected work first); append order stays
    # canonical. Holding a result until its canonical turn costs one buffer entry
    # per out-of-order source, so the buffer is capped: past the cap the lowest
    # buffered index is appended early, which is the only case where dedup order
    # can deviate from canonical (and it takes a multi-minute stall at a low
    # index to reach it).
    schedule = _schedule_loader_indices(selected_loaders, source_state_rows)
    max_buffered = max(
        _MIN_BUFFERED_APPEND_RESULTS,
        max_workers * _MAX_BUFFERED_APPEND_RESULTS_PER_WORKER,
    )
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        schedule_iter = iter(schedule)
        pending: set[Future] = set()
        index_of: dict[Future, int] = {}
        buffered: dict[int, tuple[dict[str, Any], list[CanonicalJob]]] = {}
        next_append = 0
        exhausted = False
        while not exhausted or pending:
            while not exhausted and len(pending) < window:
                try:
                    canonical_index = next(schedule_iter)
                except StopIteration:
                    exhausted = True
                    break
                source_name, loader = selected_loaders[canonical_index]
                future = executor.submit(
                    _run_source_slot, execute_loader_started, source_name, loader
                )
                pending.add(future)
                index_of[future] = canonical_index
            if not pending:
                break
            done, pending = wait(pending, return_when=FIRST_COMPLETED)
            for future in done:
                canonical_index = index_of.pop(future)
                result = _take_loader_result(future, canonical_index, selected_loaders)
                if canonical_index < next_append:
                    append_result(result)
                else:
                    buffered[canonical_index] = result
            # Canonical row order must be a property of the run, not of which loader
            # finished first: append in selection order -- the order the serial path
            # produces and a corpus replay must reproduce. Completion order made dedup
            # first-wins picks, so surviving payloads varied between two runs over the
            # same responses (measured: 5,541 vs 6,029 merges, 508 rows). Scheduling
            # reorders submission only, never this append index. Cost: one buffer entry
            # per out-of-order result, so a slow low-index source keeps its successors'
            # batches in memory (tens of MiB at this scale) until it resolves --
            # ordering only; no row is dropped and nothing is reordered.
            while next_append in buffered:
                append_result(buffered.pop(next_append))
                next_append += 1
            if len(buffered) > max_buffered:
                lowest = min(buffered)
                append_result(buffered.pop(lowest))
                next_append = lowest + 1
    for stale_index in sorted(buffered):
        append_result(buffered.pop(stale_index))
