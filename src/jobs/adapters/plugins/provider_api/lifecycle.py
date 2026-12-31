"""Shared provider-board lifecycle helpers.

AI boundary owns: provider-board lifecycle metadata, source diagnostics, and run result helpers.
AI boundary implement in: this file for provider lifecycle shape; concrete fetch/parsing stays in runner/parser leaves.
AI boundary search before contracts: provider API runners, source error helpers, and provider lifecycle tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused provider lifecycle tests.
"""

from __future__ import annotations

import re
import threading
import time
from collections.abc import Callable, Mapping
from typing import Any

from src.jobs.state_incremental import get_incremental_cache_decision
from src.jobs.text_utils import clean_text, norm_text, normalize_url
from src.jobs.transport import (
    apply_conditional_revalidate_result,
    conditional_revalidate_url,
    probe_retirement_active,
)
from src.shared.utils import now_iso


def structured_source_identity(source: dict[str, Any], registry_adapter: str) -> tuple[str, str]:
    source_name = clean_text(source.get("name")) or f"{registry_adapter}_source"
    studio = clean_text(source.get("studio")) or source_name
    return source_name, studio


def provider_board_deadline(
    *, family_deadline: float | None, board_bound_s: float
) -> tuple[float, str, str, bool]:
    if family_deadline is None:
        return board_bound_s, "board_timeout", "", False
    remaining = family_deadline - time.monotonic()
    if remaining <= 0:
        return (
            0.0,
            "family_ceiling",
            "family safety ceiling timeout: timed out before board start",
            True,
        )
    if remaining < board_bound_s:
        return (
            remaining,
            "family_ceiling",
            f"family safety ceiling timeout: timed out after {remaining:.1f}s "
            "before the board finished",
            False,
        )
    return board_bound_s, "board_timeout", "", False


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


def provider_failed_board_count(details: list[dict[str, object]], errors: list[str]) -> int:
    """Count failed boards one board at a time, never one error string at a time."""
    if not details:
        return len(errors)
    return sum(
        1
        for detail in details
        if norm_text(detail.get("status")) == "error" or bool(detail.get("timedOut"))
    )


def provider_http_429_board_count(details: list[dict[str, object]], errors: list[str]) -> int:
    if not details:
        return sum(1 for error in errors if re.search(r"\b429\b", clean_text(error)))
    return sum(1 for detail in details if re.search(r"\b429\b", clean_text(detail.get("error"))))


def provider_family_status(details: list[dict[str, object]], errors: list[str]) -> str:
    """Family rollup while every board keeps its own outcome."""
    total = len(details)
    if total <= 1:
        return ""
    failed = provider_failed_board_count(details, errors)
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
    failed = provider_failed_board_count(details, errors)
    succeeded = sum(1 for detail in details if clean_text(detail.get("status")).lower() == "ok")
    http_429 = provider_http_429_board_count(details, errors)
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
    for diagnostics, then return the jobs with per-board diagnostics for failures.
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


# Measured wall time of one healthy provider board, in seconds, from
# `_out/live-dump-2026-12-23/data/fetch-report-history` Workable board rows
# (34 reports, 2,313 rows): p50 0.655 s, p95 28.504 s, p99 32.374 s, max 48.944 s.
# The per-board bound is derived from this measured maximum and the configured
# retry budget, never from a fresh arbitrary constant.
MEASURED_PROVIDER_BOARD_MAX_S = 48.944


class ProviderBoardTimeoutError(TimeoutError):
    """One provider board exceeded its own bound; sibling boards keep running."""

    def __init__(self, *, board_name: str, timeout_s: float, deadline_kind: str) -> None:
        self.board_name = board_name
        self.timeout_s = float(timeout_s)
        self.deadline_kind = deadline_kind
        super().__init__(
            f"provider board timeout: timed out after {self.timeout_s:.3f}s ({deadline_kind})"
        )


def derive_provider_board_timeout_s(
    *,
    retries: int,
    timeout_s: int,
    backoff_s: float = 0.0,
    source_state_rows: Mapping[str, Mapping[str, Any]] | None = None,
    source_names: list[str] | tuple[str, ...] = (),
) -> tuple[float, float]:
    """Return ``(board_bound_s, measured_max_s)`` for one board attempt budget.

    The bound is the measured per-board maximum (or a longer healthy board seen
    in state) multiplied by the number of attempts the configured retry budget
    allows, and never less than that retry budget's own wall time. A board that
    hits the bound is reported and retried on the next run.
    """
    measured_max_s = float(MEASURED_PROVIDER_BOARD_MAX_S)
    rows = source_state_rows if isinstance(source_state_rows, Mapping) else {}
    for name in source_names:
        entry = rows.get(name)
        if not isinstance(entry, Mapping):
            continue
        if norm_text(entry.get("lastStatus")) == "error":
            continue
        try:
            duration_s = float(entry.get("lastDurationMs") or 0) / 1000.0
        except (TypeError, ValueError):
            continue
        if duration_s > measured_max_s:
            measured_max_s = duration_s
    attempts = max(1, int(retries or 0) + 1)
    retry_wall_s = max(1.0, float(timeout_s or 0)) * attempts + max(
        0.0, float(backoff_s or 0)
    ) * max(0, int(retries or 0))
    return round(max(measured_max_s, retry_wall_s) * attempts, 3), measured_max_s


def resolve_provider_board_timeout_s(
    *,
    board_timeout_s: float | None,
    retries: int,
    timeout_s: int,
    backoff_s: float,
    source_state_rows: Mapping[str, Mapping[str, Any]] | None,
    source_names: list[str] | tuple[str, ...],
) -> float:
    """Explicit test/override bound, or the measured-and-retry derived one."""
    if board_timeout_s is not None:
        return max(0.001, float(board_timeout_s))
    bound_s, _measured_max_s = derive_provider_board_timeout_s(
        retries=retries,
        timeout_s=timeout_s,
        backoff_s=backoff_s,
        source_state_rows=source_state_rows,
        source_names=source_names,
    )
    return bound_s


def provider_family_deadline() -> tuple[float | None, float]:
    """Return ``(deadline_monotonic, ceiling_s)`` keeping a finish reserve.

    The family runner stops starting new boards just before the outer source
    ceiling, so it can still write every detail row and its diagnostics before
    the scheduler abandons the worker.
    """
    from src.jobs.common.config import fetch_source_ceiling_s

    ceiling_s = float(fetch_source_ceiling_s())
    if ceiling_s <= 0:
        return None, ceiling_s
    reserve_s = min(1.0, max(0.0, ceiling_s * 0.05))
    return time.monotonic() + max(0.001, ceiling_s - reserve_s), ceiling_s


def run_provider_board_with_timeout(
    fn: Callable[[], Any],
    *,
    board_name: str,
    timeout_s: float,
    deadline_kind: str = "board_timeout",
) -> Any:
    """Run one board in a daemon thread and stop waiting at ``timeout_s``.

    A wedged board's worker may stay blocked in an HTTP call; it is detached
    with daemon=True and its result is ignored, while the family loop moves to
    the next board. That is what keeps one slow board from losing its 69 peers.
    """
    if timeout_s <= 0:
        raise ProviderBoardTimeoutError(
            board_name=board_name, timeout_s=timeout_s, deadline_kind=deadline_kind
        )
    result: dict[str, Any] = {}

    def _run() -> None:
        try:
            result["value"] = fn()
        except BaseException as exc:  # pragma: no cover - re-raised on the caller thread
            result["error"] = exc
            result["traceback"] = exc.__traceback__

    worker = threading.Thread(
        target=_run,
        name=f"provider-board-{board_name}"[:60],
        daemon=True,
    )
    worker.start()
    worker.join(float(timeout_s))
    if worker.is_alive():
        raise ProviderBoardTimeoutError(
            board_name=board_name, timeout_s=timeout_s, deadline_kind=deadline_kind
        )
    if "error" in result:
        error = result["error"]
        traceback = result.get("traceback")
        if isinstance(error, BaseException) and traceback is not None:
            raise error.with_traceback(traceback)
        raise error
    return result.get("value")


def finalize_provider_board_report(
    entry_report: dict[str, Any],
    *,
    started_monotonic: float,
    timeout_ms: float,
    outcome: str = "",
) -> None:
    """Stamp finish time, duration and ok/failed/skipped/timed_out outcome."""
    duration_ms = max(0, int(round((time.perf_counter() - started_monotonic) * 1000)))
    entry_report["finishedAt"] = now_iso()
    entry_report["durationMs"] = duration_ms
    entry_report["boardTimeoutMs"] = max(0, int(round(float(timeout_ms))))
    if outcome:
        entry_report["outcome"] = outcome
        return
    status = norm_text(entry_report.get("status"))
    if status == "ok":
        entry_report["outcome"] = "ok"
    elif status == "excluded":
        entry_report["outcome"] = "skipped"
    elif entry_report.get("timedOut"):
        entry_report["outcome"] = "timed_out"
    else:
        entry_report["outcome"] = "failed"


def mark_provider_board_timeout(
    entry_report: dict[str, Any],
    *,
    adapter_name: str,
    source_name: str,
    bound_s: float,
    deadline_kind: str,
    timeout_s: float,
    started_monotonic: float | None,
    detail: str = "",
) -> None:
    """Write a timed-out board result that stays in the report and retries."""
    elapsed_ms = (
        max(0, int(round((time.perf_counter() - started_monotonic) * 1000)))
        if started_monotonic is not None
        else 0
    )
    if deadline_kind == "family_ceiling":
        reason = detail or "family safety ceiling timeout: timed out before board start"
    else:
        reason = detail or f"provider board timeout: timed out after {timeout_s:.1f}s"
    entry_report["status"] = "error"
    entry_report["error"] = f"{adapter_name}:{source_name}: {reason}"
    entry_report["timedOut"] = True
    entry_report["retryEligible"] = True
    entry_report["deadlineKind"] = deadline_kind
    entry_report["classification"] = "timeout"
    entry_report["outcome"] = "timed_out"
    entry_report["finishedAt"] = now_iso()
    entry_report["durationMs"] = elapsed_ms
    entry_report["boardTimeoutMs"] = max(0, int(round(float(bound_s) * 1000)))


def emit_provider_board_progress(
    progress_callback: Callable[..., Any] | None,
    *,
    adapter_name: str,
    board_name: str,
    board_url: str,
    board_index: int,
    board_total: int,
    completed: int,
    failed: int,
    timed_out: int,
    outcome: str = "",
) -> None:
    """Report one board start/finish without changing the work-item contract."""
    if not callable(progress_callback):
        return
    starting = not outcome
    counts: dict[str, Any] = {
        "total": board_total,
        "completed": completed,
        "failed": failed,
        "timedOut": timed_out,
    }
    if starting:
        phase_label = f"{adapter_name} board {board_index}/{board_total}"
        target_label = f"{board_name} ({board_index}/{board_total})"
    else:
        counts["outcome"] = outcome
        phase_label = f"{adapter_name} board {board_index}/{board_total}: {outcome}"
        target_label = f"{board_name}: {outcome} ({completed}/{board_total})"
    progress_callback(
        phase_key="provider_board",
        phase_label=phase_label,
        message="",
        event_level="muted",
        target_label=target_label,
        target_url=board_url,
        counts=counts,
    )
