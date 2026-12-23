"""Fetch lifecycle watch helpers extracted from ``TaskLaunchApi``.

All functions accept an explicit ``FetchLifecycleContext`` dependency
bundle.  The watch / heartbeat loop delegates to mirror helpers from
``task_launch_source_runs`` and ``task_launch_jobs_feed`` via callables
stored in the context (constructed by the coordinator).

No coordinator import.
"""

from __future__ import annotations

import sqlite3
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from src.bridge.task_abort_evidence import (
    ABORT_TERMINAL_REASON,
    repair_fetch_canceled_evidence,
    row_abort_requested,
)
from src.bridge.task_admission import (
    build_duplicate_start_payload,
    get_active_lifecycle_task_metadata,
)
from src.shared.fetch_report_progress import fetch_summary_is_failed, strip_final_output_aliases

FETCH_LAUNCH_FAILURE_REPORT_NAME = "jobs-fetch-report.launch-failure.json"

FETCH_LIFECYCLE_HEARTBEAT_MIN_INTERVAL_S = 30.0
FETCH_LIFECYCLE_RUNNING_SOURCE_NAME_LIMIT = 3
FETCH_LIFECYCLE_WATCH_RETRY_S = 2.0
_FETCH_WATCH_ERRORS = (RuntimeError, OSError, sqlite3.Error, TypeError, ValueError)

_FETCH_LIFECYCLE_PROGRESS_KEYS = {
    "active",
    "phaseKey",
    "phaseLabel",
    "phase",
    "label",
    "mode",
    "ratio",
    "percent",
    "updatedAt",
}

_FETCH_LIFECYCLE_COUNT_KEYS = {
    "sourceCount",
    "totalTasks",
    "queuedTasks",
    "runningTasks",
    "completedTasks",
    "resolvedSources",
    "outputCount",
    "rawKeptCount",
    "sourceKeptCount",
    "canonicalKept",
    "seededCanonicalCount",
    "outputBasis",
    "failedSources",
    "excludedSources",
    "executionElapsedMs",
    "completedSourcesPerMinute",
    "estimatedRemainingMs",
    "etaBasis",
    "activeAggregateSourceName",
    "activeAggregatePhaseLabel",
    "activeAggregateTargetLabel",
    "activeAggregateCompleted",
    "activeAggregateTotal",
    "activeAggregateRunning",
    "activeAggregateQueued",
    "activeAggregateError",
    "activeAggregateRatePerMinute",
    "activeAggregateEstimatedRemainingMs",
    "setupElapsedMs",
    "phaseElapsedMs",
    "sourceStateRows",
    "lifecycleRows",
    "seededOutputRows",
    "selectedSourceCount",
    "excludedSourceCount",
}

_FETCH_LIFECYCLE_SUMMARY_KEYS = {
    "outputs",
    "reportPath",
    "outputPath",
    "lightOutputPath",
    "csvPath",
    "outputCount",
    "rawKeptCount",
    "sourceKeptCount",
    "canonicalKept",
    "seededCanonicalCount",
    "dedupMerged",
    "mergedCount",
    "rawFetched",
    "rawFetchedCount",
    "inputCount",
    "outputBasis",
    "keptCount",
    "fetchedCount",
    "failedSources",
    "registryRetiredSourceCount",
    "registryRetiredStartupCount",
    "registryRetiredFinalizeCount",
    "totalSources",
    "sourceCount",
    "successfulSources",
    "excludedSources",
    "durationMs",
    "queued",
    "running",
    "ok",
    "error",
    "excluded",
    "status",
    "terminalReason",
}


@dataclass(frozen=True)
class FetchLifecycleContext:
    """Dependency bundle for fetch lifecycle watch helpers."""

    # Paths
    jobs_fetch_report: Path
    jobs_fetch_tasks: Path
    approval_state: Path
    # Callables
    now_iso: Callable[[], str]
    bridge_log: Callable[..., None]
    pid_is_running: Callable[[int], bool]
    normalize_fetch_report_contract: Callable[[dict[str, Any]], dict[str, Any]]
    load_json_object: Callable[[Path, Any], Any]
    load_runtime_evidence: Callable[[Path, Any], Any] | None
    save_json_atomic: Callable[[Path, Any], None]
    finish_lifecycle_run: Callable[..., dict[str, Any]]
    fail_lifecycle_run: Callable[..., dict[str, Any]]
    cancel_lifecycle_run: Callable[..., dict[str, Any]]
    heartbeat_lifecycle_run: Callable[..., dict[str, Any] | None]
    get_lifecycle_row: Callable[[str, str], dict[str, Any] | None]
    # Mirror helpers from task_launch_source_runs / task_launch_jobs_feed
    mirror_fetch_source_runs: Callable[[dict[str, Any]], bool]
    mirror_jobs_feed_rows: Callable[[dict[str, Any]], bool]
    run_data_quality_check: Callable[[str], Any] | None = None


# ── pure helpers ────────────────────────────────────────────────────


def _compact_fetch_lifecycle_counts(counts: dict[str, Any]) -> dict[str, Any]:
    compact = {key: counts.get(key) for key in _FETCH_LIFECYCLE_COUNT_KEYS if key in counts}
    running_names = counts.get("runningSourceNames")
    if isinstance(running_names, list):
        names = [str(item or "").strip() for item in running_names if str(item or "").strip()]
        if names:
            compact["runningSourceNames"] = names[:FETCH_LIFECYCLE_RUNNING_SOURCE_NAME_LIMIT]
            compact["runningSourceNamesTruncated"] = (
                bool(counts.get("runningSourceNamesTruncated"))
                or len(names) > FETCH_LIFECYCLE_RUNNING_SOURCE_NAME_LIMIT
            )
    # This heartbeat is an active surface: never forward a legacy final alias.
    strip_final_output_aliases(compact)
    return compact


def _compact_fetch_lifecycle_progress(progress: dict[str, Any]) -> dict[str, Any]:
    compact = {key: progress.get(key) for key in _FETCH_LIFECYCLE_PROGRESS_KEYS if key in progress}
    counts = progress.get("counts")
    if isinstance(counts, dict):
        compact["counts"] = _compact_fetch_lifecycle_counts(dict(counts))
    return compact


def _compact_fetch_lifecycle_summary(summary: dict[str, Any]) -> dict[str, Any]:
    compact: dict[str, Any] = {}
    for key in _FETCH_LIFECYCLE_SUMMARY_KEYS:
        if key not in summary:
            continue
        value = summary.get(key)
        if isinstance(value, dict) and key == "outputs":
            outputs = {
                str(output_key or "").strip(): output_value
                for output_key, output_value in value.items()
                if str(output_key or "").strip()
                and (output_value is None or isinstance(output_value, str | int | float | bool))
            }
            if outputs:
                compact[key] = outputs
            continue
        compact[key] = value
    # This heartbeat is an active surface: never forward a legacy final alias.
    strip_final_output_aliases(compact)
    return compact


# ── report shell ────────────────────────────────────────────────────


def fetch_launch_failure_path(report_path: Path) -> Path:
    return Path(report_path).with_name(FETCH_LAUNCH_FAILURE_REPORT_NAME)


def fetch_report_shell(
    ctx: FetchLifecycleContext,
    *,
    run_id: str,
    started_at: str,
    schema_version: int,
) -> dict[str, Any]:
    return {
        "runId": run_id,
        "schemaVersion": schema_version,
        "startedAt": started_at,
        "finishedAt": "",
        "runtime": {
            "lifecycle": {
                "owner": "fetch_report",
                "heartbeatAt": started_at,
            }
        },
        "summary": {"outputCount": 0, "failedSources": 0, "sourceCount": 0},
        "sources": [],
        "outputs": {"report": str(ctx.jobs_fetch_report)},
    }


# ── approval state ──────────────────────────────────────────────────


def reset_fetch_approval_state(ctx: FetchLifecycleContext) -> None:
    approval = ctx.load_json_object(ctx.approval_state, {"approvedSinceLastRun": 0})
    if not isinstance(approval, dict):
        approval = {"approvedSinceLastRun": 0}
    approval["approvedSinceLastRun"] = 0
    ctx.save_json_atomic(ctx.approval_state, approval)


# ── active / duplicate start ────────────────────────────────────────


def active_fetch_start_response(
    ctx: FetchLifecycleContext,
    *,
    get_lifecycle_current_runs: Callable[[], list[dict[str, Any]]],
) -> dict[str, Any] | None:
    active_metadata = get_active_lifecycle_task_metadata(
        "fetch",
        lifecycle_rows=list(get_lifecycle_current_runs() or []),
        pid_is_running=ctx.pid_is_running,
    )
    if not active_metadata:
        return None
    response = build_duplicate_start_payload("jobs_fetcher", "fetch", active_metadata)
    ctx.bridge_log(
        "info",
        "task_start_attached_existing",
        task="jobs_fetcher",
        taskType="fetch",
        runId=str(response.get("runId") or ""),
        pid=int(response.get("pid") or 0),
    )
    return response


# ── close / heartbeat / watch ───────────────────────────────────────


def _log_fetch_close_timing(
    ctx: FetchLifecycleContext,
    *,
    run_id: str,
    report: dict[str, Any],
    source_runs_ms: int,
    jobs_feed_ms: int | None,
    mirrors_ms: int,
    sources_mirrored: bool,
    feed_mirrored: bool | None = None,
) -> None:
    """Record how long the report-driven closeout mirrors took.

    The feed mirror runs only after the report is terminal, so its timing rules
    it out of (or into) the gap between the child's last finalize phase and
    feed_projection. Timing evidence must never break the closeout it measures.
    """
    fields: dict[str, Any] = {
        "runId": str(run_id or ""),
        "sourceRowCount": len(report.get("sources") or []),
        "sourceRunsMirrorMs": int(source_runs_ms),
        "sourceRunsMirrored": bool(sources_mirrored),
        # Elapsed from close entry through both mirrors; finish_lifecycle_run is
        # not included, so this is not named closeMs.
        "mirrorsMs": int(mirrors_ms),
    }
    if jobs_feed_ms is not None:
        fields["jobsFeedMirrorMs"] = int(jobs_feed_ms)
        fields["jobsFeedMirrored"] = bool(feed_mirrored)
    try:
        ctx.bridge_log("info", "jobs_fetch_lifecycle_close_timing", **fields)
    except (RuntimeError, OSError, TypeError, ValueError):
        return


def run_fetch_data_quality_check(
    callback: Callable[[str], Any] | None,
    *,
    run_id: str,
    lifecycle_row: dict[str, Any] | None = None,
    bridge_log: Callable[..., None] | None = None,
) -> Any:
    if not callable(callback):
        return None
    parent_type = str((lifecycle_row or {}).get("parentTaskType") or "").strip().lower()
    if parent_type == "pipeline":
        # The parent pipeline runs the single data-quality check for its run.
        return None
    try:
        return callback(str(run_id or ""))
    except Exception as exc:  # A completed fetch closeout must not fail on the check boundary.
        if callable(bridge_log):
            try:
                bridge_log(
                    "warning",
                    "jobs_fetch_data_quality_check_failed",
                    runId=str(run_id or ""),
                    error=str(exc),
                )
            except Exception:
                pass
        return None


def close_fetch_lifecycle_from_report(
    ctx: FetchLifecycleContext,
    *,
    run_id: str,
) -> bool:
    close_started = time.monotonic()
    reader = (
        ctx.load_runtime_evidence if callable(ctx.load_runtime_evidence) else ctx.load_json_object
    )
    report = ctx.normalize_fetch_report_contract(reader(ctx.jobs_fetch_report, {}))
    finished = str(report.get("finishedAt") or "").strip()
    if str(report.get("runId") or "").strip() != run_id or not finished:
        return False
    lifecycle_row = ctx.get_lifecycle_row(run_id, "fetch")
    if row_abort_requested(lifecycle_row):
        canceled_at = ctx.now_iso()
        repaired = repair_fetch_canceled_evidence(
            report_path=ctx.jobs_fetch_report,
            tasks_path=ctx.jobs_fetch_tasks,
            run_id=run_id,
            finished_at=canceled_at,
            load_json_object=ctx.load_json_object,
            save_json_atomic=ctx.save_json_atomic,
            normalize_report=ctx.normalize_fetch_report_contract,
            reason=str((lifecycle_row or {}).get("summary", {}).get("abortReason") or ""),
            overwrite_finished=True,
        )
        ctx.cancel_lifecycle_run(
            run_id,
            "fetch",
            finished_at=str(repaired.get("finishedAt") or canceled_at),
            terminal_reason=ABORT_TERMINAL_REASON,
            summary=dict(repaired.get("summary") or {}),
            progress=dict(repaired.get("taskProgress") or {}),
        )
        return True
    mirror_started = time.monotonic()
    sources_mirrored = ctx.mirror_fetch_source_runs(report)
    source_runs_ms = max(0, int((time.monotonic() - mirror_started) * 1000))
    summary = dict(report.get("summary") or {})
    terminal_progress = report.get("taskProgress")
    progress_kwargs = (
        {"progress": dict(terminal_progress)}
        if isinstance(terminal_progress, dict) and terminal_progress
        else {}
    )
    if fetch_summary_is_failed(summary):
        _log_fetch_close_timing(
            ctx,
            run_id=run_id,
            report=report,
            source_runs_ms=source_runs_ms,
            jobs_feed_ms=None,
            mirrors_ms=max(0, int((time.monotonic() - close_started) * 1000)),
            sources_mirrored=sources_mirrored,
        )
        ctx.fail_lifecycle_run(
            run_id,
            "fetch",
            finished_at=finished,
            terminal_reason="failed",
            summary=summary,
            **progress_kwargs,
        )
        return True
    feed_started = time.monotonic()
    feed_mirrored = ctx.mirror_jobs_feed_rows(report)
    jobs_feed_ms = max(0, int((time.monotonic() - feed_started) * 1000))
    _log_fetch_close_timing(
        ctx,
        run_id=run_id,
        report=report,
        source_runs_ms=source_runs_ms,
        jobs_feed_ms=jobs_feed_ms,
        mirrors_ms=max(0, int((time.monotonic() - close_started) * 1000)),
        sources_mirrored=sources_mirrored,
        feed_mirrored=feed_mirrored,
    )
    ctx.finish_lifecycle_run(
        run_id,
        "fetch",
        finished_at=finished,
        terminal_reason="completed",
        summary=summary,
        **progress_kwargs,
    )
    run_fetch_data_quality_check(
        ctx.run_data_quality_check,
        run_id=run_id,
        lifecycle_row=lifecycle_row,
        bridge_log=ctx.bridge_log,
    )
    return True


def heartbeat_fetch_lifecycle_from_tasks(
    ctx: FetchLifecycleContext,
    *,
    run_id: str,
    heartbeat_gate: dict[str, Any] | None = None,
    min_interval_s: float = FETCH_LIFECYCLE_HEARTBEAT_MIN_INTERVAL_S,
) -> None:
    if not callable(ctx.heartbeat_lifecycle_run):
        return
    reader = (
        ctx.load_runtime_evidence if callable(ctx.load_runtime_evidence) else ctx.load_json_object
    )
    tasks = reader(ctx.jobs_fetch_tasks, {})
    if not isinstance(tasks, dict):
        return
    if str(tasks.get("runId") or "").strip() != str(run_id or "").strip():
        return
    if str(tasks.get("finishedAt") or "").strip():
        return
    progress = tasks.get("taskProgress")
    summary = tasks.get("summary")
    progress_payload = (
        _compact_fetch_lifecycle_progress(dict(progress)) if isinstance(progress, dict) else {}
    )
    summary_payload = (
        _compact_fetch_lifecycle_summary(dict(summary)) if isinstance(summary, dict) else {}
    )
    phase = str(progress_payload.get("phaseKey") or progress_payload.get("phase") or "")
    stage = phase.strip() or "running"
    now_mono = time.monotonic()
    if heartbeat_gate is not None:
        last_stage = str(heartbeat_gate.get("stage") or "")
        last_mono = float(heartbeat_gate.get("monotonic") or 0.0)
        if last_stage == stage and (now_mono - last_mono) < max(1.0, float(min_interval_s or 0.0)):
            return
    ctx.heartbeat_lifecycle_run(
        run_id,
        "fetch",
        heartbeat_at=str(tasks.get("heartbeatAt") or ctx.now_iso()),
        stage=stage,
        progress=progress_payload or None,
        summary=summary_payload or None,
    )
    if heartbeat_gate is not None:
        heartbeat_gate["stage"] = stage
        heartbeat_gate["monotonic"] = now_mono


def _log_fetch_watch_retry(
    ctx: FetchLifecycleContext,
    *,
    run_id: str,
    stage: str,
    error: Exception,
) -> None:
    try:
        ctx.bridge_log(
            "warn",
            "task_lifecycle_watch_retry",
            taskType="fetch",
            runId=run_id,
            stage=stage,
            error=str(error),
            retryInMs=int(FETCH_LIFECYCLE_WATCH_RETRY_S * 1000),
        )
    except _FETCH_WATCH_ERRORS:
        return


_WATCHERS_LOCK = threading.Lock()
_ACTIVE_FETCH_WATCHERS: set[tuple[threading.Thread, threading.Event]] = set()


def _close_aborted_fetch_lifecycle(
    ctx: FetchLifecycleContext, *, run_id: str, lifecycle_row: dict[str, Any] | None
) -> None:
    finished_at = ctx.now_iso()
    repaired = repair_fetch_canceled_evidence(
        report_path=ctx.jobs_fetch_report,
        tasks_path=ctx.jobs_fetch_tasks,
        run_id=run_id,
        finished_at=finished_at,
        load_json_object=ctx.load_json_object,
        save_json_atomic=ctx.save_json_atomic,
        normalize_report=ctx.normalize_fetch_report_contract,
        reason=str((lifecycle_row or {}).get("summary", {}).get("abortReason") or ""),
        overwrite_finished=True,
    )
    ctx.cancel_lifecycle_run(
        run_id,
        "fetch",
        finished_at=str(repaired.get("finishedAt") or finished_at),
        terminal_reason=ABORT_TERMINAL_REASON,
        summary=dict(repaired.get("summary") or {}),
        progress=dict(repaired.get("taskProgress") or {}),
    )


def _watch_fetch_until_inactive(
    ctx: FetchLifecycleContext,
    *,
    run_id: str,
    pid: int,
    stop: threading.Event,
    heartbeat_gate: dict[str, Any],
) -> None:
    while not stop.is_set():
        stage = "watch"
        try:
            lifecycle_row = ctx.get_lifecycle_row(run_id, "fetch")
            stage = "closeout"
            if close_fetch_lifecycle_from_report(ctx, run_id=run_id):
                return
            if stop.is_set():
                return
            if ctx.pid_is_running(int(pid)):
                stage = "heartbeat"
                heartbeat_fetch_lifecycle_from_tasks(
                    ctx,
                    run_id=run_id,
                    heartbeat_gate=heartbeat_gate,
                )
                if stop.wait(2.0):
                    return
                continue
            if row_abort_requested(lifecycle_row):
                _close_aborted_fetch_lifecycle(ctx, run_id=run_id, lifecycle_row=lifecycle_row)
                return
            return
        except _FETCH_WATCH_ERRORS as exc:
            _log_fetch_watch_retry(ctx, run_id=run_id, stage=stage, error=exc)
            if stop.wait(FETCH_LIFECYCLE_WATCH_RETRY_S):
                return


def _watch_fetch_terminal_closeout(
    ctx: FetchLifecycleContext, *, run_id: str, stop: threading.Event
) -> None:
    while not stop.is_set():
        try:
            if close_fetch_lifecycle_from_report(ctx, run_id=run_id):
                return
            ctx.fail_lifecycle_run(
                run_id,
                "fetch",
                finished_at=ctx.now_iso(),
                terminal_reason="owner_inactive_without_terminal_report",
                summary={"error": "owner_inactive_without_terminal_report"},
            )
            return
        except _FETCH_WATCH_ERRORS as exc:
            _log_fetch_watch_retry(
                ctx,
                run_id=run_id,
                stage="terminal_closeout",
                error=exc,
            )
            if stop.wait(FETCH_LIFECYCLE_WATCH_RETRY_S):
                return


def watch_fetch_lifecycle(
    ctx: FetchLifecycleContext,
    *,
    run_id: str,
    pid: int,
    stop_event: threading.Event | None = None,
) -> None:
    heartbeat_gate: dict[str, Any] = {}
    stop = stop_event or threading.Event()
    _watch_fetch_until_inactive(
        ctx, run_id=run_id, pid=pid, stop=stop, heartbeat_gate=heartbeat_gate
    )
    if stop.is_set():
        return
    _watch_fetch_terminal_closeout(ctx, run_id=run_id, stop=stop)


def start_fetch_lifecycle_watch(
    ctx: FetchLifecycleContext,
    *,
    run_id: str,
    pid: int,
) -> None:
    stop_event = threading.Event()
    thread = threading.Thread(
        target=watch_fetch_lifecycle,
        kwargs={
            "ctx": ctx,
            "run_id": run_id,
            "pid": int(pid),
            "stop_event": stop_event,
        },
        name=f"fetch-lifecycle-watch-{run_id}",
        daemon=True,
    )
    with _WATCHERS_LOCK:
        _ACTIVE_FETCH_WATCHERS.add((thread, stop_event))
    thread.start()


def stop_fetch_lifecycle_watchers(timeout_s: float = 2.0) -> int:
    """Ask every live fetch lifecycle watcher thread to stop; return the still-alive count.

    Tests launch real fetch watcher threads against temporary data folders. A watcher
    kept a SQLite store open after the test ended, which blocked the temp-folder
    removal on Windows; stopping the thread lets its store close cleanly.
    """
    with _WATCHERS_LOCK:
        watchers = list(_ACTIVE_FETCH_WATCHERS)
    for _thread, stop_event in watchers:
        stop_event.set()
    deadline = time.monotonic() + max(0.0, float(timeout_s))
    for thread, _stop_event in watchers:
        thread.join(timeout=max(0.0, deadline - time.monotonic()))
    with _WATCHERS_LOCK:
        for item in watchers:
            if not item[0].is_alive():
                _ACTIVE_FETCH_WATCHERS.discard(item)
    return sum(1 for thread, _stop_event in watchers if thread.is_alive())


# ── launch failure ──────────────────────────────────────────────────


def write_fetch_launch_failure(
    ctx: FetchLifecycleContext,
    *,
    run_id: str,
    started_at: str,
    preset: str,
    spawn_args: list[str],
    error: str,
    report_shell: dict[str, Any],
    previous_report: dict[str, Any] | None = None,
) -> dict[str, Any]:
    finished_at = ctx.now_iso()
    failure_summary = {"error": error, "failedSources": 1, "outputCount": 0}
    ctx.fail_lifecycle_run(
        run_id,
        "fetch",
        finished_at=finished_at,
        terminal_reason="launch_failed",
        summary=failure_summary,
    )
    # A launch that never started owns no fetch evidence. Keep the failure in a
    # sidecar instead of stamping a one-source stub over the last good report,
    # which then drove Action Center health off a phantom run.
    ctx.save_json_atomic(
        fetch_launch_failure_path(ctx.jobs_fetch_report),
        ctx.normalize_fetch_report_contract(
            {
                **report_shell,
                "finishedAt": finished_at,
                "runtime": {
                    "lifecycle": {
                        "owner": "fetch_report",
                        "heartbeatAt": finished_at,
                    }
                },
                "summary": {**failure_summary, "sourceCount": 0},
                "sources": [
                    {
                        "name": "jobs_fetcher.py",
                        "status": "error",
                        "error": error,
                    }
                ],
            }
        ),
    )
    if isinstance(previous_report, dict) and previous_report:
        # The launch path claims the report slot with an empty shell before it
        # spawns; put the last good report back when the spawn never happened.
        ctx.save_json_atomic(ctx.jobs_fetch_report, previous_report)
    ctx.bridge_log(
        "error",
        "task_start_failed",
        runId=run_id,
        task="jobs_fetcher",
        preset=preset,
        error=error,
    )
    return {
        "started": False,
        "runId": run_id,
        "task": "jobs_fetcher",
        "preset": preset,
        "args": spawn_args,
        "startedAt": started_at,
        "error": error,
    }


__all__ = [
    "FETCH_LAUNCH_FAILURE_REPORT_NAME",
    "FetchLifecycleContext",
    "active_fetch_start_response",
    "close_fetch_lifecycle_from_report",
    "fetch_launch_failure_path",
    "fetch_report_shell",
    "fetch_summary_is_failed",
    "heartbeat_fetch_lifecycle_from_tasks",
    "reset_fetch_approval_state",
    "run_fetch_data_quality_check",
    "start_fetch_lifecycle_watch",
    "stop_fetch_lifecycle_watchers",
    "watch_fetch_lifecycle",
    "write_fetch_launch_failure",
]
