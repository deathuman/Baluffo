"""Bounded drain of a saved browser-recovery queue inside a normal discovery run.

An audit artifact keeps a `browserRecoveryCandidates` list: pages its HTTP fetch could
not read (failed fetch, JS shell), which a rendered browser pass may still read. That
lane only ran behind `--gamedevmap-browser-recovery` / `--web-search-browser-recovery`,
so a scheduled run never touched the list and its rows stayed at zero forever.

This module owns the drain policy, and only the policy: a per-run cap, a per-page
timeout, a stop after N consecutive page failures, and a wall-clock budget. It hands
each chunk to the lane's own audit assembly, so a drained candidate is analysed,
validated and probed by the same code as any other candidate; a page with no openings
is filtered exactly as it is now. The policy is one rule for every lane, never a
per-source exception.

AI boundary owns: the drain policy (cap, timeout, failure stop, wall clock) and its counters.
AI boundary implement in: this file for the drain loop; lane fetch/probe behaviour stays in the lane.
AI boundary search before contracts: GameDevMap browser recovery runner and the discovery generation stage.
AI boundary verify: `python -m pytest tests/source_discovery/test_browser_queue_drain.py -q`.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from .browser_recovery import browser_recovery_processed_key
from .config import DEFAULT_DISCOVERY_CONFIG

DRAIN_STATUS_DISABLED = "disabled"
DRAIN_STATUS_QUEUE_EMPTY = "queue_empty"
DRAIN_STATUS_RAN = "ran"

DRAIN_STOP_QUEUE_EMPTY = "queue_empty"
DRAIN_STOP_PER_RUN_CAP = "per_run_cap"
DRAIN_STOP_CONSECUTIVE_FAILURES = "consecutive_failures"
DRAIN_STOP_WALL_CLOCK = "wall_clock"
DRAIN_STOP_NO_PROGRESS = "no_progress"


@dataclass(frozen=True)
class BrowserQueueDrainPolicy:
    per_run: int
    timeout_seconds: int
    concurrency: int
    batch_size: int
    max_consecutive_failures: int
    wall_clock_seconds: int

    @property
    def enabled(self) -> bool:
        return self.per_run > 0 and self.wall_clock_seconds > 0


def _config_int(
    config: dict[str, Any] | None,
    key: str,
    *,
    minimum: int,
) -> int:
    default = DEFAULT_DISCOVERY_CONFIG.get(key, minimum)
    source = config if isinstance(config, dict) else {}
    raw = source.get(key, default)
    try:
        value = int(raw)
    except (TypeError, ValueError, OverflowError):
        # OverflowError as well: `int(float('inf'))` raises it, and it is not a
        # ValueError, so a config value of `inf` must fall back, not crash.
        value = int(default or minimum)
    return max(minimum, value)


def resolve_browser_queue_drain_policy(
    config: dict[str, Any] | None,
) -> BrowserQueueDrainPolicy:
    """Read the drain policy; a missing key keeps the shipped default, 0 turns it off."""
    return BrowserQueueDrainPolicy(
        per_run=_config_int(config, "browserQueueDrainPerRun", minimum=0),
        timeout_seconds=_config_int(config, "browserQueueDrainTimeoutSeconds", minimum=1),
        concurrency=_config_int(config, "browserQueueDrainConcurrency", minimum=1),
        batch_size=_config_int(config, "browserQueueDrainBatchSize", minimum=1),
        max_consecutive_failures=_config_int(
            config, "browserQueueDrainMaxConsecutiveFailures", minimum=1
        ),
        wall_clock_seconds=_config_int(config, "browserQueueDrainWallClockSeconds", minimum=1),
    )


@dataclass
class BrowserQueueDrainChunk:
    """What one bounded chunk actually did, reported by the lane."""

    selected: list[dict[str, Any]] = field(default_factory=list)
    fetch_results: list[Any] = field(default_factory=list)
    probe_results: list[Any] = field(default_factory=list)
    recovered_rows: list[dict[str, Any]] = field(default_factory=list)


@dataclass
class BrowserQueueDrainResult:
    queue: str
    status: str = DRAIN_STATUS_DISABLED
    stop_reason: str = DRAIN_STATUS_DISABLED
    attempted: int = 0
    processed: int = 0
    pages_rendered: int = 0
    fetch_failures: int = 0
    probe_candidates: int = 0
    probe_failures: int = 0
    boards_found: int = 0
    hosted_profile_skipped: int = 0
    settled_guess_skipped: int = 0
    derived_path_verified: int = 0
    derived_path_dropped: int = 0
    elapsed_ms: int = 0
    recovered_rows: list[dict[str, Any]] = field(default_factory=list)

    @property
    def failing_share(self) -> float:
        if self.probe_candidates <= 0:
            return 0.0
        return round(self.probe_failures / self.probe_candidates, 4)

    def as_summary(self) -> dict[str, Any]:
        return {
            "queue": self.queue,
            "status": self.status,
            "stopReason": self.stop_reason,
            "attempted": self.attempted,
            "processed": self.processed,
            "pagesRendered": self.pages_rendered,
            "fetchFailures": self.fetch_failures,
            "probeCandidates": self.probe_candidates,
            "probeFailures": self.probe_failures,
            "failingShare": self.failing_share,
            "boardsFound": self.boards_found,
            "hostedProfileSkipped": self.hosted_profile_skipped,
            "settledGuessSkipped": self.settled_guess_skipped,
            "derivedPathVerified": self.derived_path_verified,
            "derivedPathDropped": self.derived_path_dropped,
            "elapsedMs": self.elapsed_ms,
        }


def _chunk_size(
    *,
    remaining: int,
    policy: BrowserQueueDrainPolicy,
    seconds_left: float,
) -> int:
    """Largest chunk whose worst case still fits the seconds left on the clock.

    One row costs two timed waits, not one: the rendered page fetch and then the
    probe of whatever board that page named. Sizing chunks for both keeps one
    chunk's overrun bounded when every page hangs.
    """
    per_row_cost = max(1, policy.timeout_seconds * 2)
    rounds = max(1, int(seconds_left // per_row_cost))
    return max(1, min(remaining, policy.batch_size, policy.concurrency * rounds))


def _fetch_outcomes(fetch_results: list[Any]) -> dict[str, tuple[str, str]]:
    outcomes: dict[str, tuple[str, str]] = {}
    for item in fetch_results:
        if not isinstance(item, (tuple, list)) or len(item) < 3:
            continue
        row, html, error = item[0], item[1], item[2]
        key = browser_recovery_processed_key(row) if isinstance(row, dict) else ""
        if key:
            outcomes[key] = (str(html or ""), str(error or ""))
    return outcomes


def _absorb_chunk(
    result: BrowserQueueDrainResult,
    chunk: BrowserQueueDrainChunk,
    policy: BrowserQueueDrainPolicy,
) -> str:
    """Count one chunk in queue order and return a stop reason, or "" to continue."""
    outcomes = _fetch_outcomes(chunk.fetch_results)
    consecutive = 0
    stop = ""
    for row in chunk.selected:
        key = browser_recovery_processed_key(row) if isinstance(row, dict) else ""
        if not key or key not in outcomes:
            # The lane did not report this row, so the drain must not claim it ran it.
            stop = DRAIN_STOP_NO_PROGRESS
            break
        html, error = outcomes[key]
        result.processed += 1
        if error or not html:
            result.fetch_failures += 1
            consecutive += 1
        else:
            result.pages_rendered += 1
            consecutive = 0
        if consecutive >= policy.max_consecutive_failures:
            stop = DRAIN_STOP_CONSECUTIVE_FAILURES
            break
    result.probe_candidates += len(chunk.probe_results)
    result.probe_failures += sum(
        1
        for item in chunk.probe_results
        if isinstance(item, (tuple, list)) and len(item) > 1 and not bool(item[1])
    )
    return stop


def drain_browser_queue(
    *,
    queue: str,
    policy: BrowserQueueDrainPolicy,
    run_chunk: Callable[[int], BrowserQueueDrainChunk],
    now: Callable[[], float] = time.perf_counter,
) -> BrowserQueueDrainResult:
    """Run bounded chunks of a lane's saved browser queue until a bound stops it."""
    result = BrowserQueueDrainResult(queue=queue)
    if not policy.enabled:
        return result

    started = now()
    result.status = DRAIN_STATUS_RAN
    result.stop_reason = DRAIN_STOP_PER_RUN_CAP
    per_row_worst_case = max(1, policy.timeout_seconds * 2)
    while result.processed < policy.per_run:
        seconds_left = float(policy.wall_clock_seconds) - (now() - started)
        if seconds_left < per_row_worst_case:
            # A chunk runs whole, so never start one whose own worst case (page fetch
            # plus probe) cannot fit: the budget then keeps at most that overrun.
            result.stop_reason = DRAIN_STOP_WALL_CLOCK
            break
        size = _chunk_size(
            remaining=policy.per_run - result.processed,
            policy=policy,
            seconds_left=seconds_left,
        )
        chunk = run_chunk(size)
        if not chunk.selected:
            result.stop_reason = DRAIN_STOP_QUEUE_EMPTY
            break
        result.attempted += len(chunk.selected)
        result.recovered_rows.extend(chunk.recovered_rows)
        result.boards_found = len(result.recovered_rows)
        stop = _absorb_chunk(result, chunk, policy)
        if stop:
            result.stop_reason = stop
            break
    result.elapsed_ms = max(0, int((now() - started) * 1000))
    if result.attempted == 0 and result.stop_reason == DRAIN_STOP_QUEUE_EMPTY:
        result.status = DRAIN_STATUS_QUEUE_EMPTY
    return result
