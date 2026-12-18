"""Jobs pipeline runtime artifact writers.

AI boundary owns: runtime report, active snapshot, and source-state write helpers for running jobs pipeline tasks.
AI boundary implement in: this file for runtime artifact writes; final artifact closeout stays in pipeline_finalize.
AI boundary search before contracts: bridge active task snapshot, shared JSON IO, fetcher runtime contracts, and pipeline runtime tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused pipeline runtime writer tests.
"""

from __future__ import annotations

import json
import threading
import time
from collections.abc import Callable
from typing import Any, Protocol, cast
from urllib.parse import urlparse

from src.bridge.active_task_snapshot import upsert_snapshot_rows
from src.bridge.fetch_report_summary import write_fetch_report_summary_artifact
from src.jobs.models import CanonicalJob
from src.jobs.pipeline_bootstrap import PipelinePaths
from src.jobs.text_utils import clean_text
from src.shared.json_shapes import as_json_object
from src.shared.live_task import (
    append_live_task_event,
    build_live_task_payload,
    build_live_task_progress_payload,
)
from src.shared.utils import now_iso

from .pipeline_runtime_summary import (
    PipelineTaskRuntime,
    build_active_pipeline_summary,
    build_active_source_rows,
    build_fetch_live_task_payload,
    build_fetch_task_progress_payload,
    snapshot_task_rows,
    update_fetch_runtime_phase,
    update_fetch_work_item_progress,
)

ACTIVE_FETCH_TASK_STATE_MIN_INTERVAL_S = 5.0
ACTIVE_FETCH_REPORT_MIN_INTERVAL_S = 5.0
# Telemetry must never park the pipeline. Both writers below hold a lock across
# artifact writes, so an unbounded acquire hands a stuck store write the power to
# freeze the run: the post-fetch handoff waited on ``report_lock`` for 194 minutes
# on 0.3.029 while the reporter sat inside a locked SQLite write.
PROGRESS_REPORT_LOCK_TIMEOUT_S = 5.0
TASK_STATE_LOCK_TIMEOUT_S = 5.0


class FetchTextLimited(Protocol):
    _baluffo_gate_wait_stats: Callable[[str], dict[str, int]]
    _baluffo_gate_wait_totals: Callable[[], dict[str, int]]

    def __call__(self, url: str, timeout: int) -> str: ...

    def for_source(self, source_name: str) -> Callable[[str, int], str]: ...


class FetchPrepProgressWriter:
    """Bounded writer for fetch setup phases before source rows exist."""

    def __init__(
        self,
        *,
        run_id: str,
        started_at: str,
        report_path: str,
        task_state_path: Any,
        active_snapshot_path: Any | None,
        normalize_task_state_payload: Callable[..., dict[str, Any]],
        write_text_if_changed: Callable[[Any, str], Any],
        min_interval_s: float = 0.75,
    ) -> None:
        self.run_id = clean_text(run_id)
        self.started_at = clean_text(started_at)
        self.report_path = clean_text(report_path)
        self.task_state_path = task_state_path
        self.active_snapshot_path = active_snapshot_path
        self.normalize_task_state_payload = normalize_task_state_payload
        self.write_text_if_changed = write_text_if_changed
        self.min_interval_s = max(0.0, float(min_interval_s or 0.0))
        self.started_mono = time.perf_counter()
        self.phase_started_mono = self.started_mono
        self.last_write_mono = 0.0
        self.last_phase_key = ""
        self.phase_timings_ms: dict[str, int] = {}
        self.phase_order: list[str] = []
        self.latest_counts: dict[str, Any] = {}

    def _record_previous_phase(self, now_mono: float) -> None:
        if not self.last_phase_key:
            return
        elapsed_ms = max(0, int((now_mono - self.phase_started_mono) * 1000))
        self.phase_timings_ms[self.last_phase_key] = (
            int(self.phase_timings_ms.get(self.last_phase_key) or 0) + elapsed_ms
        )

    def emit(
        self,
        phase_key: str,
        phase_label: str,
        *,
        counts: dict[str, Any] | None = None,
        force: bool = False,
    ) -> None:
        clean_phase_key = clean_text(phase_key)
        clean_phase_label = clean_text(phase_label) or clean_phase_key
        if not clean_phase_key:
            return
        now_mono = time.perf_counter()
        phase_changed = clean_phase_key != self.last_phase_key
        if (
            not force
            and not phase_changed
            and (now_mono - self.last_write_mono) < self.min_interval_s
        ):
            if isinstance(counts, dict):
                self.latest_counts = {
                    **dict(self.latest_counts),
                    **dict(counts),
                    "setupElapsedMs": max(0, int((now_mono - self.started_mono) * 1000)),
                    "phaseElapsedMs": max(
                        0,
                        int((now_mono - self.phase_started_mono) * 1000),
                    ),
                }
            return
        if phase_changed:
            self._record_previous_phase(now_mono)
            self.phase_started_mono = now_mono
            self.last_phase_key = clean_phase_key
            if clean_phase_key not in self.phase_order:
                self.phase_order.append(clean_phase_key)
        self.last_write_mono = now_mono
        merged_counts = {
            **dict(self.latest_counts),
            **(dict(counts) if isinstance(counts, dict) else {}),
            "setupElapsedMs": max(0, int((now_mono - self.started_mono) * 1000)),
            "phaseElapsedMs": max(0, int((now_mono - self.phase_started_mono) * 1000)),
        }
        self.latest_counts = dict(merged_counts)
        heartbeat_at = now_iso()
        progress = build_live_task_progress_payload(
            active=True,
            phase_key=clean_phase_key,
            phase_label=clean_phase_label,
            mode="indeterminate",
            ratio=0.0,
            counts=merged_counts,
            updated_at=heartbeat_at,
        )
        live_payload = build_live_task_payload(
            task_type="fetch",
            active=True,
            run_id=self.run_id,
            started_at=self.started_at,
            heartbeat_at=heartbeat_at,
            status="running",
            task_progress=progress,
            summary={"queued": 0, "running": 0, "ok": 0, "error": 0, "excluded": 0},
            work_items=[],
            recent_events=[
                {
                    "timestamp": heartbeat_at,
                    "level": "info",
                    "taskType": "fetch",
                    "runId": self.run_id,
                    "phaseKey": clean_phase_key,
                    "message": clean_phase_label,
                }
            ],
            outputs={"report": self.report_path},
        )
        payload = self.normalize_task_state_payload(
            live_payload,
            run_id=self.run_id,
            started_at=self.started_at,
            report_path=self.report_path,
        )
        # ponytail: compact JSON for 0.75 s polled task state — indent=2 pretty
        # costs ~3× alloc/encode CPU per tick for no functional gain.
        self.write_text_if_changed(
            self.task_state_path,
            json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
        )
        if self.active_snapshot_path is not None:
            upsert_snapshot_rows(self.active_snapshot_path, [payload], snapshot_at=heartbeat_at)

    def timing_payload(self) -> dict[str, Any]:
        now_mono = time.perf_counter()
        phase_timings = dict(self.phase_timings_ms)
        if self.last_phase_key:
            phase_timings[self.last_phase_key] = int(
                phase_timings.get(self.last_phase_key) or 0
            ) + max(0, int((now_mono - self.phase_started_mono) * 1000))
        return {
            "totalSetupMs": max(0, int((now_mono - self.started_mono) * 1000)),
            "phaseTimingsMs": phase_timings,
            "phaseOrder": list(self.phase_order),
            "counts": dict(self.latest_counts),
        }


class _FetchTextLimiter:
    def __init__(
        self,
        *,
        runtime: PipelineTaskRuntime,
        max_per_domain: int,
        fetch_text_impl: Callable[[str, int], str],
        write_task_state: Callable[..., None],
        gate_namespace: str,
        wait_reason_label: str,
        collect_wait_stats: bool,
    ) -> None:
        self.runtime = runtime
        self.max_per_domain = max_per_domain
        self.fetch_text_impl = fetch_text_impl
        self.write_task_state = write_task_state
        self.gate_namespace = gate_namespace
        self.wait_reason_label = wait_reason_label
        self.collect_wait_stats = collect_wait_stats
        # Every call books here whether or not the calling thread knows its source. The
        # per-source row used to be the only bucket, so a wait paid on a lane thread (which
        # never sees `thread_local.source_name`) was dropped outright -- the recorded figure
        # read ~16x under the gate's own measured wait on the 2026-10-30 population arms.
        self.wait_totals_ms = 0
        self.wait_totals_count = 0
        self.wait_unattributed_ms = 0
        self.wait_unattributed_count = 0
        self.wait_totals_lock = threading.Lock()

    def __call__(self, url: str, timeout: int) -> str:
        return self._call(url, timeout, self._current_source_name())

    def for_source(self, source_name: str) -> Callable[[str, int], str]:
        """A view of this limiter whose every call is stamped with one source.

        The static lanes fetch through a thread pool this process owns, and a
        `threading.local` does not cross a thread boundary, so their calls arrive with no
        source name. Binding at the per-source boundary is what attributes them without
        threading a context through the shared batch helper.
        """
        name = clean_text(source_name)
        if not name:
            return self
        return _SourceBoundFetchText(limiter=self, source_name=name)

    def _call(self, url: str, timeout: int, source_name: str) -> str:
        host, gate = self._domain_gate(url)
        current = clean_text(source_name)
        self._mark_waiting(current, host, url)
        # Bracket the admission only: the wait-reason write above is task-state IO, and
        # charging it to the gate is what made the recorded wait incomparable with a
        # proxy timing `acquire()`.
        wait_started = time.perf_counter()
        gate.acquire()
        wait_ms = int((time.perf_counter() - wait_started) * 1000)
        try:
            self._update_running_source(current, host, url, wait_ms)
            return self.fetch_text_impl(url, timeout)
        finally:
            gate.release()

    def _domain_gate(self, url: str) -> tuple[str, threading.BoundedSemaphore]:
        host = clean_text(urlparse(url).netloc).lower() or "_unknown"
        gate_key = f"{clean_text(self.gate_namespace) or 'default'}::{host}"
        with self.runtime.domain_lock:
            gate = self.runtime.domain_gates.get(gate_key)
            if gate is None:
                gate = threading.BoundedSemaphore(self.max_per_domain)
                self.runtime.domain_gates[gate_key] = gate
        return host, gate

    def _current_source_name(self) -> str:
        return clean_text(getattr(self.runtime.thread_local, "source_name", ""))

    def _mark_waiting(self, source_name: str, host: str, url: str) -> None:
        if not (source_name and source_name in self.runtime.task_rows and self.wait_reason_label):
            return
        update_fetch_work_item_progress(
            self.runtime,
            source_name,
            target_label=host,
            target_url=str(url or "").strip(),
            wait_reason=self.wait_reason_label,
        )
        self.write_task_state()

    def _record_gate_wait(self, source_name: str, wait_ms: int) -> None:
        """Book one call's wait; attribution decides the bucket, never whether it is booked.

        A zero-wait admission still counts: the count exists to be comparable with an
        external proxy's acquire count, and skipping fast admissions understated it.
        """
        if not self.collect_wait_stats:
            return
        waited = max(0, int(wait_ms))
        attributed = False
        with self.runtime.task_lock:
            row = self.runtime.task_rows.get(source_name) if source_name else None
            if isinstance(row, dict) and row.get("_sourceCeilingExceeded"):
                # The source was abandoned at the ceiling. A late call must not
                # move its terminal task row or the run's wait totals.
                return
            if isinstance(row, dict):
                row["_staticDomainGateWaitMs"] = (
                    int(row.get("_staticDomainGateWaitMs") or 0) + waited
                )
                row["_staticDomainGateWaitCount"] = (
                    int(row.get("_staticDomainGateWaitCount") or 0) + 1
                )
                attributed = True
        with self.wait_totals_lock:
            self.wait_totals_ms += waited
            self.wait_totals_count += 1
            if not attributed:
                self.wait_unattributed_ms += waited
                self.wait_unattributed_count += 1

    def _clear_wait_reason(self, source_name: str, host: str, url: str) -> None:
        if not self.wait_reason_label:
            return
        update_fetch_work_item_progress(
            self.runtime,
            source_name,
            target_label=host,
            target_url=str(url or "").strip(),
            wait_reason="",
        )

    def _append_slow_source_warning(
        self,
        source_name: str,
        row: dict[str, Any],
        now_mono: float,
    ) -> None:
        started_mono = float(row.get("_startedMonotonic") or 0.0)
        warned = bool(row.get("_slowWarned"))
        if not (self.runtime.show_progress and started_mono > 0 and not warned):
            return
        if (now_mono - started_mono) < 20.0:
            return
        row["_slowWarned"] = True
        running_for_ms = int((now_mono - started_mono) * 1000)
        self.runtime.recent_events = append_live_task_event(
            self.runtime.recent_events,
            {
                "timestamp": row["heartbeatAt"],
                "level": "warn",
                "taskType": "fetch",
                "runId": self.runtime.run_id,
                "workItemId": source_name,
                "phaseKey": str(as_json_object(row.get("progress")).get("phaseKey") or ""),
                "message": (f"Slow source: {source_name} still running after {running_for_ms}ms."),
            },
        )
        print(
            f"[jobs_fetcher] WARN source={source_name} runningForMs={running_for_ms}",
            flush=True,
        )

    def _write_source_heartbeat(self, source_name: str, host: str, url: str) -> None:
        with self.runtime.task_lock:
            row = self.runtime.task_rows[source_name]
            if row.get("status") != "running" or row.get("_sourceCeilingExceeded"):
                return
            row["heartbeatAt"] = now_iso()
            progress = as_json_object(row.get("progress"))
            progress["targetUrl"] = str(url or "").strip()
            progress["targetLabel"] = host
            if self.wait_reason_label:
                progress["waitReason"] = ""
            progress["updatedAt"] = row["heartbeatAt"]
            row["progress"] = progress
            self._append_slow_source_warning(source_name, row, time.perf_counter())

    def _update_running_source(self, source_name: str, host: str, url: str, wait_ms: int) -> None:
        self._record_gate_wait(source_name, wait_ms)
        if not (source_name and source_name in self.runtime.task_rows):
            return
        self._clear_wait_reason(source_name, host, url)
        now_mono = time.perf_counter()
        if (now_mono - float(self.runtime.last_heartbeat_write.get(source_name) or 0.0)) < 4.0:
            return
        self._write_source_heartbeat(source_name, host, url)
        self.runtime.last_heartbeat_write[source_name] = now_mono
        self.write_task_state()

    def _baluffo_gate_wait_stats(self, source_name: str) -> dict[str, int]:
        with self.runtime.task_lock:
            row = self.runtime.task_rows.get(clean_text(source_name))
            if not isinstance(row, dict):
                return {"domainGateWaitMs": 0, "domainGateWaitCount": 0}
            return {
                "domainGateWaitMs": int(row.get("_staticDomainGateWaitMs") or 0),
                "domainGateWaitCount": int(row.get("_staticDomainGateWaitCount") or 0),
            }

    def _baluffo_gate_wait_totals(self) -> dict[str, int]:
        with self.wait_totals_lock:
            return {
                "domainGateWaitMsTotal": int(self.wait_totals_ms),
                "domainGateWaitCountTotal": int(self.wait_totals_count),
                "domainGateWaitMsUnattributed": int(self.wait_unattributed_ms),
                "domainGateWaitCountUnattributed": int(self.wait_unattributed_count),
            }


class _SourceBoundFetchText:
    """``_FetchTextLimiter`` view stamped with one source for every call."""

    __slots__ = ("_limiter", "_source_name")

    def __init__(self, *, limiter: _FetchTextLimiter, source_name: str) -> None:
        self._limiter = limiter
        self._source_name = source_name

    def __call__(self, url: str, timeout: int) -> str:
        return self._limiter._call(url, timeout, self._source_name)

    def _baluffo_gate_wait_stats(self, source_name: str) -> dict[str, int]:
        return self._limiter._baluffo_gate_wait_stats(source_name)

    def _baluffo_gate_wait_totals(self) -> dict[str, int]:
        return self._limiter._baluffo_gate_wait_totals()

    def for_source(self, source_name: str) -> Callable[[str, int], str]:
        return self._limiter.for_source(source_name)


def initialize_task_runtime(
    selected_loaders: list[tuple[str, Any]],
    *,
    run_id: str = "",
    started_at: str = "",
    show_progress: bool = False,
) -> PipelineTaskRuntime:
    return PipelineTaskRuntime(
        run_id=str(run_id or ""),
        started_at=str(started_at or ""),
        task_rows={
            name: {
                "id": name,
                "name": name,
                "status": "queued",
                "startedAt": "",
                "finishedAt": "",
                "durationMs": 0,
                "heartbeatAt": "",
                "error": "",
                "progress": {},
            }
            for name, _ in selected_loaders
        },
        task_lock=threading.Lock(),
        last_task_write_monotonic=0.0,
        last_heartbeat_write={},
        thread_local=threading.local(),
        domain_lock=threading.Lock(),
        domain_gates={},
        recent_events=[],
        current_phase_key="selecting_sources",
        current_phase_label="Selecting sources",
        current_output_count=0,
        current_raw_fetched_count=0,
        show_progress=bool(show_progress),
        report_lock=threading.Lock(),
        last_report_write_monotonic=0.0,
        last_report_phase_key="",
        completed_source_reports={},
        completed_source_order=[],
        report_condition=threading.Condition(threading.Lock()),
        report_requested_generation=0,
        report_completed_generation=0,
        report_stop_requested=False,
        report_thread=None,
    )


def make_progress_report_dispatcher(
    *,
    runtime: PipelineTaskRuntime,
    write_progress_report: Callable[..., None],
    coalesce_seconds: float = ACTIVE_FETCH_REPORT_MIN_INTERVAL_S,
) -> tuple[Callable[..., None], Callable[[], None]]:
    def reporter_loop() -> None:
        while True:
            with runtime.report_condition:
                runtime.report_condition.wait_for(
                    lambda: (
                        runtime.report_stop_requested
                        or runtime.report_requested_generation
                        != runtime.report_completed_generation
                    )
                )
                if (
                    runtime.report_stop_requested
                    and runtime.report_requested_generation == runtime.report_completed_generation
                ):
                    return
                target_generation = runtime.report_requested_generation
                runtime.report_condition.wait(timeout=max(0.0, float(coalesce_seconds)))
                target_generation = runtime.report_requested_generation
            write_progress_report(force=False)
            with runtime.report_condition:
                runtime.report_completed_generation = max(
                    int(runtime.report_completed_generation or 0),
                    int(target_generation or 0),
                )
                if (
                    runtime.report_stop_requested
                    and runtime.report_requested_generation == runtime.report_completed_generation
                ):
                    return

    def request_progress_report(*, force: bool = False) -> None:
        if force:
            write_progress_report(force=True)
            return
        with runtime.report_condition:
            runtime.report_requested_generation = int(runtime.report_requested_generation or 0) + 1
            runtime.report_condition.notify_all()

    def stop_progress_reporter() -> None:
        thread = runtime.report_thread
        if thread is None:
            return
        with runtime.report_condition:
            runtime.report_stop_requested = True
            runtime.report_condition.notify_all()
        thread.join(timeout=5)
        runtime.report_thread = None

    runtime.report_thread = threading.Thread(
        target=reporter_loop,
        name=f"fetch-progress-reporter-{clean_text(runtime.run_id) or 'run'}",
        daemon=True,
    )
    runtime.report_thread.start()
    return request_progress_report, stop_progress_reporter


def write_progress_report(
    *,
    runtime: PipelineTaskRuntime,
    canonical_rows: list[CanonicalJob],
    runtime_payload: dict[str, Any],
    started_at: str,
    paths: PipelinePaths,
    schema_version: str,
    normalize_fetch_report_payload: Callable[[dict[str, Any]], dict[str, Any]],
    write_text_if_changed: Callable[[Any, str], Any],
    phase_key: str,
    phase_label: str,
    run_id: str = "",
    force: bool = False,
) -> None:
    def _write_locked() -> None:
        """Build and write the snapshot; the caller already holds ``report_lock``."""
        now_mono = time.perf_counter()
        current_phase = str(phase_key or "").strip()
        phase_changed = current_phase != runtime.last_report_phase_key
        if not force and not phase_changed and current_phase == "executing_sources":
            return
        if (
            not force
            and not phase_changed
            and (now_mono - runtime.last_report_write_monotonic)
            < ACTIVE_FETCH_REPORT_MIN_INTERVAL_S
        ):
            return
        runtime.last_report_write_monotonic = now_mono
        runtime.last_report_phase_key = current_phase
        update_fetch_runtime_phase(
            runtime,
            phase_key=phase_key,
            phase_label=phase_label,
            output_count=max(
                max(0, int(runtime.current_output_count or 0)),
                len(canonical_rows),
            ),
        )
        rows_snapshot = snapshot_task_rows(runtime.task_rows)
        active_source_rows = build_active_source_rows(runtime)
        progress_payload = normalize_fetch_report_payload(
            {
                "schemaVersion": schema_version,
                "runId": run_id,
                "startedAt": started_at,
                "finishedAt": "",
                "runtime": {
                    **dict(runtime_payload),
                    "lifecycle": {
                        "owner": "fetch_report",
                        "heartbeatAt": now_iso(),
                    },
                },
                "taskProgress": build_fetch_task_progress_payload(
                    phase_key=phase_key,
                    phase_label=phase_label,
                    task_rows=runtime.task_rows,
                    output_count=max(0, int(runtime.current_output_count or 0)),
                    seeded_output_count=getattr(runtime, "seeded_output_count", 0),
                    finished=False,
                    extra_counts=runtime.setup_progress_counts,
                ),
                "workItems": rows_snapshot,
                "recentEvents": list(runtime.recent_events),
                "summary": build_active_pipeline_summary(
                    runtime=runtime,
                    rows_snapshot=rows_snapshot,
                ),
                "sources": active_source_rows,
                "sourceFamilies": [],
                "outputs": {
                    "json": str(paths.json_path),
                    "lightJson": str(paths.light_json_path),
                    "report": str(paths.report_path),
                    "lifecycleState": str(paths.lifecycle_state_path),
                    # Correct for an active run, which has written nothing yet:
                    # a progress report must never claim it replaced the feed.
                    # Do not copy this literal into the failure payload — that
                    # one reports what the run actually wrote.
                    "changed": {"json": False, "lightJson": False},
                },
            }
        )
        # ponytail: compact hot progress report (5 s cadence + phaseChanges) — pretty
        # indent dominated the fetch alloc profile (json.dumps per tick).
        write_text_if_changed(
            paths.report_path,
            json.dumps(progress_payload, ensure_ascii=False, separators=(",", ":")),
        )

    lock = runtime.report_lock
    if not lock.acquire(timeout=PROGRESS_REPORT_LOCK_TIMEOUT_S):
        # A snapshot is advisory: skipping one costs a phase tick, while waiting
        # on it forever costs the run. The next tick republishes the same state.
        print(
            "[jobs_fetcher] WARN progress_report_lock_busy "
            f"timeoutS={PROGRESS_REPORT_LOCK_TIMEOUT_S}",
            flush=True,
        )
        return
    try:
        _write_locked()
    finally:
        lock.release()


class _TaskStateWriter:
    """Write the live task state at most once per interval, deferring one write.

    A throttled write used to be dropped outright. If the remaining sources
    finish in a burst and one long source then produces no further callbacks,
    the live view could sit on the pre-burst counts until that source ended.
    One coalesced write is deferred to the interval boundary; a terminal write
    closes the writer before the timer can publish active-looking state.
    """

    def __init__(
        self,
        *,
        runtime: PipelineTaskRuntime,
        run_id: str,
        started_at: str,
        report_path: str,
        task_state_path: Any,
        active_snapshot_path: Any | None,
        normalize_task_state_payload: Callable[..., dict[str, Any]],
        write_text_if_changed: Callable[[Any, str], Any],
        min_interval_s: float,
    ) -> None:
        self._runtime = runtime
        self._run_id = run_id
        self._started_at = started_at
        self._report_path = report_path
        self._task_state_path = task_state_path
        self._active_snapshot_path = active_snapshot_path
        self._normalize_task_state_payload = normalize_task_state_payload
        self._write_text_if_changed = write_text_if_changed
        self._min_interval_s = min_interval_s
        self._deferred_lock = threading.Lock()
        self._write_lock = threading.Lock()
        self._deferred_timer: threading.Timer | None = None
        self._closed = False

    def __call__(
        self,
        finished_at: str = "",
        *,
        force: bool = False,
        terminal_error_code: str = "",
        terminal_summary: dict[str, Any] | None = None,
        terminal_progress: dict[str, Any] | None = None,
    ) -> None:
        if finished_at:
            self._close()
        with self._write_lock:
            self._write_state(
                finished_at=finished_at,
                force=force,
                terminal_error_code=terminal_error_code,
                terminal_summary=terminal_summary,
                terminal_progress=terminal_progress,
            )

    def _write_state(
        self,
        *,
        finished_at: str,
        force: bool,
        terminal_error_code: str,
        terminal_summary: dict[str, Any] | None,
        terminal_progress: dict[str, Any] | None,
    ) -> None:
        lock = self._runtime.task_lock
        if finished_at:
            # The terminal write is the run's final state as the UI reads it, so
            # it waits instead of being skipped. Every inner write is bounded
            # (store lock timeout), so this wait is finite.
            lock.acquire()
        elif not lock.acquire(timeout=TASK_STATE_LOCK_TIMEOUT_S):
            print(
                f"[jobs_fetcher] WARN task_state_lock_busy timeoutS={TASK_STATE_LOCK_TIMEOUT_S}",
                flush=True,
            )
            return
        try:
            payload = self._build_payload_locked(
                finished_at=finished_at,
                force=force,
                terminal_error_code=terminal_error_code,
                terminal_summary=terminal_summary,
                terminal_progress=terminal_progress,
            )
        finally:
            lock.release()
        if payload is not None:
            self._write_payload(payload)

    def _close(self) -> None:
        with self._deferred_lock:
            self._closed = True
            timer = self._deferred_timer
            self._deferred_timer = None
        if timer is not None:
            timer.cancel()

    def _clear_deferred_write(self) -> None:
        with self._deferred_lock:
            timer = self._deferred_timer
            self._deferred_timer = None
        if timer is not None:
            timer.cancel()

    def _schedule_deferred_write(self, delay_s: float) -> None:
        with self._deferred_lock:
            if self._closed or self._deferred_timer is not None:
                return
            timer: threading.Timer

            def _run_deferred() -> None:
                with self._deferred_lock:
                    if self._closed or self._deferred_timer is not timer:
                        return
                    self._deferred_timer = None
                self(force=True)

            timer = threading.Timer(max(0.01, delay_s), _run_deferred)
            timer.daemon = True
            self._deferred_timer = timer
            timer.start()

    def _build_payload_locked(
        self,
        *,
        finished_at: str,
        force: bool,
        terminal_error_code: str,
        terminal_summary: dict[str, Any] | None,
        terminal_progress: dict[str, Any] | None,
    ) -> dict[str, Any] | None:
        """Snapshot live task state while the caller holds ``task_lock``."""
        if not finished_at and self._closed:
            return None
        now_mono = time.perf_counter()
        min_interval_s = max(0.0, float(self._min_interval_s or 0.0))
        elapsed_s = now_mono - self._runtime.last_task_write_monotonic
        if not force and not finished_at and elapsed_s < min_interval_s:
            self._schedule_deferred_write(min_interval_s - elapsed_s)
            return None
        self._clear_deferred_write()
        self._runtime.last_task_write_monotonic = now_mono
        return self._normalize_task_state_payload(
            build_fetch_live_task_payload(
                runtime=self._runtime,
                report_path=str(self._report_path),
                finished_at=finished_at,
                terminal_error_code=terminal_error_code,
                terminal_summary=terminal_summary,
                terminal_progress=terminal_progress,
            ),
            run_id=self._run_id,
            started_at=self._started_at,
            finished_at=finished_at,
            report_path=str(self._report_path),
        )

    def _write_payload(self, payload: dict[str, Any]) -> None:
        """Write task artifacts without ``task_lock``; ``_write_lock`` orders writers."""
        # ponytail: compact live task payload (5 s cadence) — see above.
        self._write_text_if_changed(
            self._task_state_path,
            json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
        )
        write_fetch_report_summary_artifact(
            self._report_path,
            payload,
            write_text_if_changed=self._write_text_if_changed,
            include_sources=False,
        )
        if self._active_snapshot_path is not None:
            upsert_snapshot_rows(
                self._active_snapshot_path,
                [payload],
                snapshot_at=str(payload.get("heartbeatAt") or now_iso() or ""),
            )


def make_task_state_writer(
    *,
    runtime: PipelineTaskRuntime,
    run_id: str,
    started_at: str,
    report_path: str,
    task_state_path: Any,
    active_snapshot_path: Any | None = None,
    normalize_task_state_payload: Callable[..., dict[str, Any]],
    write_text_if_changed: Callable[[Any, str], Any],
    min_interval_s: float = ACTIVE_FETCH_TASK_STATE_MIN_INTERVAL_S,
) -> Callable[..., None]:
    """Return the throttled task-state writer for one fetch run."""
    return _TaskStateWriter(
        runtime=runtime,
        run_id=run_id,
        started_at=started_at,
        report_path=report_path,
        task_state_path=task_state_path,
        active_snapshot_path=active_snapshot_path,
        normalize_task_state_payload=normalize_task_state_payload,
        write_text_if_changed=write_text_if_changed,
        min_interval_s=min_interval_s,
    )


def bind_fetch_text_to_source(fetch_text: Any, source_name: str) -> Any:
    """Stamp ``source_name`` on every call through a gate limiter, when it supports it.

    Callables that are not limiters (test doubles, a bare ``fetch_text``) pass through
    unchanged, so this is safe on any loader dependency.
    """
    binder = getattr(fetch_text, "for_source", None)
    return binder(source_name) if callable(binder) else fetch_text


def make_fetch_text_limited(
    *,
    runtime: PipelineTaskRuntime,
    max_per_domain: int,
    fetch_text_impl: Callable[[str, int], str],
    write_task_state: Callable[..., None],
    gate_namespace: str = "default",
    wait_reason_label: str = "",
    collect_wait_stats: bool = False,
) -> FetchTextLimited:
    return cast(
        FetchTextLimited,
        _FetchTextLimiter(
            runtime=runtime,
            max_per_domain=max_per_domain,
            fetch_text_impl=fetch_text_impl,
            write_task_state=write_task_state,
            gate_namespace=gate_namespace,
            wait_reason_label=wait_reason_label,
            collect_wait_stats=collect_wait_stats,
        ),
    )
