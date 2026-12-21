"""Background direct-link availability checks for bridge routes."""

from __future__ import annotations

import json
import logging
import threading
import time
import uuid
import weakref
from collections.abc import Callable, Iterator
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from src.jobs.common.datetime_utils import parse_datetime
from src.jobs.feed_reconciliation_lock import (
    read_finalize_pending,
    wait_for_finalize_pending_clear,
)
from src.pipeline_io import write_atomic_if_changed
from src.shared.json_io import read_json
from src.shared.utils import now_iso

LOGGER = logging.getLogger(__name__)

AVAILABILITY_SWEEP_TASK_TYPE = "availability_sweep"
SWEEP_PROGRESS_FILENAME = "jobs-availability-sweep-progress.json"
# Commit one check batch at a time so evidence, checkpoints, lifecycle and feed
# advance together. This is a transaction/resume granularity, not a work cap:
# every planned row runs in the same sweep, and a stop leaves at most the
# uncommitted batch for the next run (see docs/DATA_CONTRACT.md). Measured on
# the 40,000-row local rehearsal: 500 rows per batch reached 16,022 checked
# after 280 s (32 slow feed/checkpoint commits), while 4,000 rows per batch
# finished all 40,000 in 145.0 s (10 commits). The larger batch keeps commit
# overhead small and still bounds uncommitted work on a stop to one batch.
SWEEP_APPLY_BATCH_SIZE = 4000
# Mid-batch liveness heartbeat for the Operations row. The durable progress
# ledger still advances only on a committed batch; this only refreshes the
# task heartbeat and in-flight counts so a long live batch (4,000 checks at
# <=4 checks/s pacing concurrency is ~17 min) does not cross the frontend
# 10-minute stalled threshold or look abandoned.
SWEEP_PROGRESS_HEARTBEAT_INTERVAL_S = 30.0
# Shutdown join bound: one request timeout (12 s) plus margin so in-flight checks
# can finish and the last batch/progress write can land before the process exits.
SWEEP_SHUTDOWN_JOIN_TIMEOUT_S = 15.0
_SWEEP_SERVICES: weakref.WeakSet[JobAvailabilityService] = weakref.WeakSet()
_SWEEP_SERVICES_LOCK = threading.Lock()


class _SweepStopPending(RuntimeError):
    """A sweep batch stopped before commit because a finalize marker appeared."""


@dataclass
class _SweepRunState:
    completed: list[str]
    completed_set: set[str]
    pending: list[str]
    active: dict[Any, str]
    unflushed_ids: list[str]
    unflushed_results: list[dict[str, Any]]
    closed_count: int
    left_reason: str = ""


def close_availability_sweep_jobs(reason: str = "shutdown") -> list[dict[str, Any]]:
    """Ask every live availability sweep to stop and join briefly on shutdown."""
    with _SWEEP_SERVICES_LOCK:
        services = list(_SWEEP_SERVICES)
    results: list[dict[str, Any]] = []
    for service in services:
        try:
            results.append(service.shutdown_sweep(reason=reason))
        except Exception:  # Shutdown must not raise into the HTTP server finally block.
            LOGGER.exception("availability sweep shutdown hook failed")
    return results


if TYPE_CHECKING:
    from src.bridge.task_launch_jobs_feed import (
        JobsFeedContext,
        JobsFeedReconciliationSnapshot,
    )


# The jobs-feed reconciliation and lifecycle-state helpers are thin wrappers that import
# their owner on first call: together they pull the jobs adapter stack, which is a large
# share of what the packaged bridge executes before it can answer a request. Keeping the
# wrappers module-level (rather than importing inside each call site) is what lets callers
# and tests keep patching these names on this module.


def apply_direct_availability_evidence(
    entry: dict[str, Any], evidence: dict[str, Any]
) -> dict[str, Any]:
    from src.jobs.state_lifecycle import apply_direct_availability_evidence as implementation

    return implementation(entry, evidence)


def build_availability_history_payload(
    rows: dict[str, dict[str, Any]], *, finished_at: str, history_days: int | None = None
) -> dict[str, Any]:
    from src.jobs.state_lifecycle import build_availability_history_payload as implementation

    if history_days is None:
        return implementation(rows, finished_at=finished_at)
    return implementation(rows, finished_at=finished_at, history_days=history_days)


@contextmanager
def jobs_feed_reconciliation_transaction(
    data_dir: Path, *, operation: str = "", timeout_s: float | None = None
) -> Iterator[Any]:
    from src.bridge.task_launch_jobs_feed import (
        jobs_feed_reconciliation_transaction as implementation,
    )

    with implementation(data_dir, operation=operation, timeout_s=timeout_s):
        yield


def lifecycle_state_fingerprint(state_path: Path) -> tuple[int, int] | None:
    from src.jobs.state_lifecycle import lifecycle_state_fingerprint as implementation

    return implementation(state_path)


def read_job_lifecycle_state(state_path: Path) -> dict[str, dict[str, Any]]:
    from src.jobs.state_lifecycle import read_job_lifecycle_state as implementation

    return implementation(state_path)


def reconcile_jobs_feed_availability(
    ctx: JobsFeedContext, *, availability_id: str, entry: dict[str, Any]
) -> JobsFeedReconciliationSnapshot | None:
    from src.bridge.task_launch_jobs_feed import (
        reconcile_jobs_feed_availability as implementation,
    )

    return implementation(ctx, availability_id=availability_id, entry=entry)


def reconcile_jobs_feed_availability_batch(
    ctx: JobsFeedContext, *, entries: dict[str, dict[str, Any]]
) -> JobsFeedReconciliationSnapshot | None:
    from src.bridge.task_launch_jobs_feed import (
        reconcile_jobs_feed_availability_batch as implementation,
    )

    return implementation(ctx, entries=entries)


def rollback_jobs_feed_reconciliation(
    ctx: JobsFeedContext, snapshot: JobsFeedReconciliationSnapshot
) -> None:
    from src.bridge.task_launch_jobs_feed import (
        rollback_jobs_feed_reconciliation as implementation,
    )

    implementation(ctx, snapshot)


def write_job_lifecycle_state(state_path: Path, rows: dict[str, dict[str, Any]]) -> None:
    from src.jobs.state_lifecycle import write_job_lifecycle_state as implementation

    implementation(state_path, rows)


def refresh_priority_manifest_in_background(
    service: Any, *, on_error: Callable[[BaseException], None] | None = None
) -> threading.Thread:
    """Rebuild the availability priority manifest off the caller's thread.

    The rebuild serializes on the cross-process jobs-feed reconciliation lock, so
    running it inline on the pipeline-start request made the launch wait behind a
    feed publication. The Jobs page aborts that request at 18 s and used to report
    a failed start for a pipeline that was still starting. The manifest is
    advisory: readers rebuild it on demand when an identity is missing, so it
    does not need to gate the launch response.
    """

    def runner() -> None:
        try:
            service.prepare_priority_manifest()
        except Exception as exc:  # Background work must never escape to stderr.
            if on_error is not None:
                on_error(exc)

    thread = threading.Thread(
        target=runner,
        name="jobs-availability-priority-manifest",
        daemon=True,
    )
    thread.start()
    return thread


class JobAvailabilityService:
    def __init__(
        self,
        *,
        data_dir: Path,
        local_store_factory: Callable[[], Any],
        validator: Any | None = None,
        enforce_direct: bool = False,
        task_lifecycle: Any | None = None,
        bridge_log: Callable[..., Any] | None = None,
        apply_batch_size: int | None = None,
    ) -> None:
        self.data_dir = Path(data_dir)
        self.local_store_factory = local_store_factory
        self._validator = validator
        self.enforce_direct = bool(enforce_direct)
        self._task_lifecycle = task_lifecycle
        self._bridge_log = bridge_log
        self._sweep_apply_batch_size = (
            max(1, int(apply_batch_size))
            if apply_batch_size is not None
            else SWEEP_APPLY_BATCH_SIZE
        )

        self._lock = threading.RLock()
        # File-backed evidence application is serialized independently from
        # in-memory run bookkeeping so status/start remain responsive while a
        # worker waits on a reconciliation transaction.
        self._apply_lock = threading.Lock()
        self._runs: dict[str, dict[str, Any]] = {}
        self._active_by_availability_id: dict[str, str] = {}
        # Resolved canonical identity cache: availability_id -> stamp/entry so
        # repeated checks skip re-parsing the (routinely tens-of-megabytes)
        # lifecycle state file. Validated against the file stamp and evicted
        # FIFO; only canonical resolutions are cached.
        self._identity_cache: dict[str, dict[str, Any]] = {}
        self._identity_cache_limit = 256
        # Parsed lifecycle rows, reused while the artifact is unchanged. The
        # canonical state is routinely tens of megabytes of gzip JSON and the
        # startup catch-up admits up to ten targets at once, so without this
        # every worker parsed the whole file and the bridge's request threads
        # waited behind them.
        self._lifecycle_cache_lock = threading.Lock()
        self._lifecycle_cache_path: Path | None = None
        self._lifecycle_cache_stamp: tuple[int, int] | None = None
        self._lifecycle_cache_rows: dict[str, dict[str, Any]] = {}
        self._sweep_lock = threading.Lock()
        self._sweep_thread: threading.Thread | None = None
        self._sweep_stop_event = threading.Event()
        self._sweep_stop_reason = ""
        self._sweep_live_counts: dict[str, Any] = {}
        with _SWEEP_SERVICES_LOCK:
            _SWEEP_SERVICES.add(self)

    @property
    def validator(self) -> Any:
        # ``DirectLinkValidator`` drags in the adapter transport stack; the bridge
        # constructs this service during startup, before any check is requested.
        if self._validator is None:
            from src.jobs.availability_validator import DirectLinkValidator

            self._validator = DirectLinkValidator()
        return self._validator

    @validator.setter
    def validator(self, value: Any) -> None:
        self._validator = value

    @property
    def lifecycle_path(self) -> Path:
        return self.data_dir / "jobs-lifecycle-state.json"

    @property
    def history_path(self) -> Path:
        return self.data_dir / "jobs-availability-history.json"

    @property
    def custom_lifecycle_path(self) -> Path:
        return self.data_dir / "local-user-data" / "jobs-custom-availability-state.json"

    @property
    def priority_manifest_path(self) -> Path:
        return self.data_dir / "jobs-availability-priority.json"

    @property
    def sweep_progress_path(self) -> Path:
        return self.data_dir / SWEEP_PROGRESS_FILENAME

    def _lifecycle_rows(self, state_path: Path) -> dict[str, dict[str, Any]]:
        """Read lifecycle rows, reusing the last parse while the file is unchanged.

        Returns a fresh mapping so a caller may replace entries in what it reads
        (the evidence commit path does) without mutating the reused parse. The
        file's ``(mtime_ns, size)`` fingerprint invalidates the reuse, which is
        the same signal the identity cache already trusts.
        """
        stamp = lifecycle_state_fingerprint(state_path)
        with self._lifecycle_cache_lock:
            if (
                stamp is not None
                and state_path == self._lifecycle_cache_path
                and stamp == self._lifecycle_cache_stamp
            ):
                return dict(self._lifecycle_cache_rows)
        rows = read_job_lifecycle_state(state_path)
        with self._lifecycle_cache_lock:
            self._lifecycle_cache_path = state_path
            self._lifecycle_cache_stamp = stamp
            self._lifecycle_cache_rows = rows
        return dict(rows)

    def _bounded(self, row: dict[str, Any]) -> dict[str, Any]:
        result_raw = row.get("result")
        result = result_raw if isinstance(result_raw, dict) else {}
        return {
            "runId": str(row.get("runId") or ""),
            "availabilityId": str(row.get("availabilityId") or ""),
            "status": str(row.get("status") or ""),
            "startedAt": str(row.get("startedAt") or ""),
            "completedAt": str(row.get("completedAt") or ""),
            "result": {
                key: value
                for key, value in result.items()
                if key
                in {
                    "availabilityStatus",
                    "availabilityCheckedAt",
                    "availabilityEvidence",
                    "classification",
                    "enforced",
                    "applied",
                }
            },
        }

    def status(self, run_id: str) -> dict[str, Any]:
        with self._lock:
            row = self._runs.get(str(run_id or ""))
            if not row:
                return {"ok": False, "error": "availability_run_not_found"}
            return {"ok": True, **self._bounded(row)}

    def prepare_priority_manifest(self) -> dict[str, Any]:
        store = self.local_store_factory()
        builder = getattr(store, "build_availability_priority_manifest", None)
        if callable(builder):
            payload = builder()
        else:
            existing = read_json(self.priority_manifest_path, {})
            payload = existing if isinstance(existing, dict) else {"schemaVersion": 2, "rows": []}
        with jobs_feed_reconciliation_transaction(
            self.data_dir, operation="availability_priority_manifest"
        ):
            write_atomic_if_changed(
                self.priority_manifest_path,
                json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
            )
            custom_ids = {
                str(row.get("availabilityId") or "")
                for row in payload.get("rows") or []
                if isinstance(row, dict) and str(row.get("scope") or "") == "custom_saved"
            }
            existing_custom = self._lifecycle_rows(self.custom_lifecycle_path)
            retained_custom = {
                key: entry
                for key, entry in existing_custom.items()
                if str(entry.get("availabilityId") or key) in custom_ids
            }
            if retained_custom != existing_custom:
                write_job_lifecycle_state(self.custom_lifecycle_path, retained_custom)
        return dict(payload or {})

    def start_overdue_catchup(self, *, limit: int = 10) -> dict[str, Any]:
        lifecycle = self._lifecycle_rows(self.lifecycle_path)
        candidates = sorted(
            (
                entry
                for entry in lifecycle.values()
                if str(entry.get("availabilityStatus") or "") == "verification_overdue"
                and str(entry.get("availabilityId") or "")
                and str(entry.get("jobLink") or "")
            ),
            key=lambda entry: str(
                entry.get("availabilityCheckedAt") or entry.get("availabilityVerifiedAt") or ""
            ),
        )
        started = 0
        for entry in candidates[: max(0, min(50, int(limit)))]:
            if self.start({"availabilityId": entry.get("availabilityId")}).get("started"):
                started += 1
        return {"eligible": len(candidates), "started": started, "limit": int(limit)}

    def _wait_for_finalize_priority(self) -> None:
        """Let a finalized fetch publish before this advisory check commits."""
        if read_finalize_pending(self.data_dir) is None:
            return
        LOGGER.info("availability check yielding to pending fetch finalize")
        wait_for_finalize_pending_clear(self.data_dir, timeout_s=900.0)

    def _check_sweep_row(self, row: dict[str, Any]) -> dict[str, Any] | None:
        availability_id = str(row.get("availabilityId") or "").strip()
        if not availability_id:
            return None
        try:
            lifecycle_key, scope, state_path, entry = self._prepare_target(availability_id)
            resolved_id = str(entry.get("availabilityId") or availability_id)
            try:
                evidence = self.validator.check(str(entry.get("jobLink") or ""))
                if not isinstance(evidence, dict):
                    raise TypeError("availability_evidence_not_object")
            except Exception:
                LOGGER.warning(
                    "availability sweep check failed availabilityId=%s",
                    availability_id,
                    exc_info=True,
                )
                # A raised check is still accounted for as checked evidence:
                # never mark the row complete with no checkpoint/lifecycle row.
                evidence = {
                    "kind": "check_failed",
                    "confidence": "unknown",
                    "checkedAt": now_iso(),
                    "source": "direct_link",
                }
            return {
                "availabilityId": resolved_id,
                "lifecycleKey": lifecycle_key,
                "scope": scope,
                "statePath": state_path,
                "fallbackEntry": entry,
                "evidence": evidence,
            }
        except Exception as exc:  # A failed row must not stop the rest of the sweep.
            LOGGER.warning(
                "availability sweep check failed availabilityId=%s: %s", availability_id, exc
            )
            return None

    def _log_sweep_event(self, level: str, event: str, **fields: Any) -> None:
        if callable(self._bridge_log):
            try:
                self._bridge_log(level, event, **fields)
            except Exception:
                LOGGER.warning("availability sweep bridge log failed", exc_info=True)
        if level in {"warning", "warn", "error"}:
            LOGGER.warning("%s %s", event, fields)
        else:
            LOGGER.info("%s %s", event, fields)

    def _read_sweep_progress(self) -> dict[str, Any]:
        payload = read_json(self.sweep_progress_path, {})
        return payload if isinstance(payload, dict) else {}

    @staticmethod
    def _sweep_ids(values: Any) -> list[str]:
        if values is None or isinstance(values, (str, bytes, dict)):
            return []
        try:
            iterator = iter(values)
        except TypeError:
            return []
        result: list[str] = []
        seen: set[str] = set()
        for item in iterator:
            availability_id = str(item or "").strip()
            if availability_id and availability_id not in seen:
                seen.add(availability_id)
                result.append(availability_id)
        return result

    @staticmethod
    def _sweep_counts(
        planned: int, checked: int, closed: int, left: int, left_reason: str = ""
    ) -> dict[str, Any]:
        return {
            "plannedCount": max(0, int(planned)),
            "checkedCount": max(0, int(checked)),
            "closedCount": max(0, int(closed)),
            "leftCount": max(0, int(left)),
            "leftReason": str(left_reason or ""),
        }

    def _write_sweep_progress(
        self,
        *,
        state: str,
        run_id: str,
        pipeline_run_id: str,
        plan_created_at: str,
        wave_started_at: str,
        started_at: str,
        updated_at: str,
        finished_at: str,
        mode: str,
        counts: dict[str, Any],
        completed_ids: list[str],
        pending_ids: list[str],
    ) -> None:
        payload = {
            "schemaVersion": 1,
            "state": state,
            "runId": run_id,
            "pipelineRunId": pipeline_run_id,
            "planCreatedAt": plan_created_at,
            "waveStartedAt": wave_started_at,
            "startedAt": started_at,
            "updatedAt": updated_at,
            "finishedAt": finished_at,
            "mode": mode,
            **counts,
            "completedIds": list(completed_ids),
            "pendingIds": list(pending_ids),
        }
        write_atomic_if_changed(
            self.sweep_progress_path,
            json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
        )

    def _sweep_activity_payloads(
        self, counts: dict[str, Any], *, state: str, pipeline_run_id: str, mode: str
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        planned = int(counts.get("plannedCount") or 0)
        checked = int(counts.get("checkedCount") or 0)
        left_reason = str(counts.get("leftReason") or "")
        if state == "completed":
            ratio = 1.0
        elif planned > 0:
            ratio = max(0.0, min(1.0, checked / planned))
        else:
            ratio = 0.0
        progress_counts: dict[str, Any] = {
            "plannedCount": planned,
            "checkedCount": checked,
            "closedCount": int(counts.get("closedCount") or 0),
            "leftCount": int(counts.get("leftCount") or 0),
        }
        if left_reason:
            progress_counts["leftReason"] = left_reason
        progress = {
            "active": state == "running",
            "phaseKey": {
                "running": "availability_sweep",
                "completed": "completed",
                "stopped": "stopped",
                "failed": "failed",
            }.get(state, state),
            "phaseLabel": {
                "running": "Checking job availability",
                "completed": "Availability sweep complete",
                "stopped": "Availability sweep stopped",
                "failed": "Availability sweep failed",
            }.get(state, "Availability sweep"),
            "mode": "determinate",
            "ratio": round(ratio, 6),
            "updatedAt": now_iso(),
            "counts": progress_counts,
        }
        summary = {
            "stage": "availability_sweep",
            "status": state,
            "mode": mode,
            "pipelineRunId": pipeline_run_id,
            **counts,
        }
        return progress, summary

    def _start_sweep_activity(
        self,
        run_id: str,
        *,
        started_at: str,
        counts: dict[str, Any],
        pipeline_run_id: str,
        mode: str,
    ) -> None:
        if self._task_lifecycle is None:
            return
        progress, summary = self._sweep_activity_payloads(
            counts, state="running", pipeline_run_id=pipeline_run_id, mode=mode
        )
        try:
            self._task_lifecycle.start_run(
                run_id=run_id,
                task_type=AVAILABILITY_SWEEP_TASK_TYPE,
                started_at=started_at,
                stage="availability_sweep",
                owner_kind="bridge_thread",
                progress=progress,
                summary=summary,
            )
        except Exception:
            LOGGER.exception("availability sweep activity start failed")

    def _update_sweep_activity(
        self,
        run_id: str,
        *,
        counts: dict[str, Any],
        pipeline_run_id: str,
        mode: str,
    ) -> None:
        if self._task_lifecycle is None:
            return
        heartbeat = getattr(self._task_lifecycle, "heartbeat_run", None)
        if not callable(heartbeat):
            return
        progress, summary = self._sweep_activity_payloads(
            counts, state="running", pipeline_run_id=pipeline_run_id, mode=mode
        )
        try:
            heartbeat(run_id, AVAILABILITY_SWEEP_TASK_TYPE, progress=progress, summary=summary)
        except Exception:
            LOGGER.exception("availability sweep activity heartbeat failed")

    def _finish_sweep_activity(
        self,
        run_id: str,
        *,
        finished_at: str,
        counts: dict[str, Any],
        state: str,
        pipeline_run_id: str,
        mode: str,
    ) -> None:
        if self._task_lifecycle is None:
            return
        progress, summary = self._sweep_activity_payloads(
            counts, state=state, pipeline_run_id=pipeline_run_id, mode=mode
        )
        left_reason = str(counts.get("leftReason") or "")
        try:
            if state == "failed":
                self._task_lifecycle.fail_run(
                    run_id,
                    AVAILABILITY_SWEEP_TASK_TYPE,
                    finished_at=finished_at,
                    terminal_reason=left_reason or "apply_failed",
                    summary=summary,
                    progress=progress,
                )
            else:
                self._task_lifecycle.finish_run(
                    run_id,
                    AVAILABILITY_SWEEP_TASK_TYPE,
                    finished_at=finished_at,
                    terminal_reason=(
                        "completed"
                        if state == "completed"
                        else f"stopped_{left_reason or 'stopped'}"
                    ),
                    summary=summary,
                    progress=progress,
                )
        except Exception:
            LOGGER.exception("availability sweep activity finish failed")

    def _sweep_stop_requested_reason(self) -> str:
        if self._sweep_stop_event.is_set():
            return self._sweep_stop_reason or "shutdown"
        return ""

    def request_sweep_stop(self, reason: str = "shutdown") -> dict[str, Any]:
        clean_reason = str(reason or "shutdown").strip() or "shutdown"
        with self._sweep_lock:
            thread = self._sweep_thread
            running = thread is not None and thread.is_alive()
            if running and not self._sweep_stop_event.is_set():
                self._sweep_stop_reason = clean_reason
                self._sweep_stop_event.set()
        return {"stopping": running, "reason": clean_reason if running else ""}

    def shutdown_sweep(
        self, reason: str = "shutdown", timeout_s: float = SWEEP_SHUTDOWN_JOIN_TIMEOUT_S
    ) -> dict[str, Any]:
        stop = self.request_sweep_stop(reason=reason)
        with self._sweep_lock:
            thread = self._sweep_thread
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=max(0.0, float(timeout_s)))
        return {
            "stopping": bool(stop.get("stopping")),
            "reason": reason,
            "joined": bool(thread is None or not thread.is_alive()),
        }

    def resume_sweep_if_pending(self) -> dict[str, Any]:
        progress = self._read_sweep_progress()
        state = str(progress.get("state") or "")
        completed = self._sweep_ids(progress.get("completedIds"))
        pending = self._sweep_ids(progress.get("pendingIds"))
        if state not in {"in_progress", "stopped"} or not (completed or pending):
            return {
                "resumed": False,
                "planned": 0,
                "started": 0,
                "queued": 0,
                "checked": 0,
                "closed": 0,
                "left": 0,
                "leftReason": "",
            }
        if read_finalize_pending(self.data_dir) is not None:
            return {
                "resumed": False,
                "planned": len(completed) + len(pending),
                "started": 0,
                "queued": 0,
                "checked": len(completed),
                "closed": max(0, int(progress.get("closedCount") or 0)),
                "left": len(pending),
                "leftReason": "finalize_pending",
                "deferred": True,
                "reason": "finalize_pending",
            }
        result = self.start_sweep_from_plan()
        result["resumed"] = bool(
            result.get("resumed") or result.get("started") or result.get("reused")
        )
        return result

    def _mark_sweep_stop(self, state: _SweepRunState) -> None:
        if state.left_reason:
            return
        stop_reason = self._sweep_stop_requested_reason()
        if not stop_reason and read_finalize_pending(self.data_dir) is not None:
            stop_reason = "finalize_pending"
        if stop_reason:
            state.left_reason = stop_reason

    @staticmethod
    def _mark_sweep_completed(state: _SweepRunState, closed_delta: int) -> None:
        for availability_id in state.unflushed_ids:
            if availability_id not in state.completed_set:
                state.completed_set.add(availability_id)
                state.completed.append(availability_id)
        state.closed_count += max(0, int(closed_delta or 0))
        state.unflushed_ids = []
        state.unflushed_results = []

    def _fill_sweep_workers(
        self, state: _SweepRunState, *, pool: ThreadPoolExecutor, max_concurrent: int
    ) -> None:
        while state.pending and len(state.active) < max_concurrent:
            availability_id = state.pending.pop(0)
            future = pool.submit(self._check_sweep_row, {"availabilityId": availability_id})
            state.active[future] = availability_id

    @staticmethod
    def _wait_sweep_futures(state: _SweepRunState) -> set[Any]:
        if not state.active:
            return set()
        done, _ = wait(list(state.active), timeout=0.1, return_when=FIRST_COMPLETED)
        return done

    def _collect_sweep_done(self, state: _SweepRunState, done: set[Any]) -> None:
        for future in done:
            availability_id = state.active.pop(future)
            state.unflushed_ids.append(availability_id)
            try:
                result = future.result()
            except Exception:
                LOGGER.exception(
                    "availability sweep worker failed availabilityId=%s",
                    availability_id,
                )
                result = None
            if result is not None:
                state.unflushed_results.append(result)

    def _heartbeat_sweep_if_due(
        self,
        state: _SweepRunState,
        *,
        last_heartbeat: float,
        run_id: str,
        planned_count: int,
        pipeline_run_id: str,
        mode: str,
    ) -> float:
        now_mono = time.monotonic()
        if now_mono - last_heartbeat < SWEEP_PROGRESS_HEARTBEAT_INTERVAL_S:
            return last_heartbeat
        live_checked = min(planned_count, len(state.completed_set) + len(state.unflushed_ids))
        live_counts = self._sweep_counts(
            planned_count,
            live_checked,
            state.closed_count,
            planned_count - live_checked,
        )
        with self._sweep_lock:
            self._sweep_live_counts = dict(live_counts)
        self._update_sweep_activity(
            run_id,
            counts=live_counts,
            pipeline_run_id=pipeline_run_id,
            mode=mode,
        )
        return now_mono

    def _sweep_should_flush(self, state: _SweepRunState) -> bool:
        if not state.unflushed_ids:
            return False
        if len(state.unflushed_ids) >= self._sweep_apply_batch_size:
            return True
        return not state.active and not state.pending

    def _apply_open_sweep_batch(self, state: _SweepRunState) -> None:
        if read_finalize_pending(self.data_dir) is not None:
            state.left_reason = "finalize_pending"
            return
        try:
            _applied_count, closed_delta = self._apply_checked_evidence_batch(
                state.unflushed_results, stop_on_finalize_pending=True
            )
        except _SweepStopPending as exc:
            state.left_reason = str(exc) or "finalize_pending"
            return
        except Exception:
            LOGGER.exception("availability sweep batch apply failed")
            state.left_reason = "apply_failed"
            return
        self._mark_sweep_completed(state, closed_delta)

    def _persist_sweep_batch_progress(
        self,
        state: _SweepRunState,
        *,
        run_id: str,
        all_ids_order: list[str],
        planned_count: int,
        started_at: str,
        wave_started_at: str,
        plan_created_at: str,
        pipeline_run_id: str,
        mode: str,
    ) -> None:
        counts = self._sweep_counts(
            planned_count,
            len(state.completed_set),
            state.closed_count,
            planned_count - len(state.completed_set),
        )
        self._write_sweep_progress(
            state="in_progress",
            run_id=run_id,
            pipeline_run_id=pipeline_run_id,
            plan_created_at=plan_created_at,
            wave_started_at=wave_started_at,
            started_at=started_at,
            updated_at=now_iso(),
            finished_at="",
            mode=mode,
            counts=counts,
            completed_ids=state.completed,
            pending_ids=[aid for aid in all_ids_order if aid not in state.completed_set],
        )
        with self._sweep_lock:
            self._sweep_live_counts = dict(counts)
        self._update_sweep_activity(
            run_id,
            counts=counts,
            pipeline_run_id=pipeline_run_id,
            mode=mode,
        )

    def _handle_sweep_batch(
        self,
        state: _SweepRunState,
        *,
        run_id: str,
        all_ids_order: list[str],
        planned_count: int,
        started_at: str,
        wave_started_at: str,
        plan_created_at: str,
        pipeline_run_id: str,
        mode: str,
    ) -> None:
        if not self._sweep_should_flush(state) or state.left_reason:
            return
        self._apply_open_sweep_batch(state)
        if state.left_reason:
            return
        self._persist_sweep_batch_progress(
            state,
            run_id=run_id,
            all_ids_order=all_ids_order,
            planned_count=planned_count,
            started_at=started_at,
            wave_started_at=wave_started_at,
            plan_created_at=plan_created_at,
            pipeline_run_id=pipeline_run_id,
            mode=mode,
        )

    def _sweep_loop(
        self,
        state: _SweepRunState,
        *,
        pool: ThreadPoolExecutor,
        max_concurrent: int,
        run_id: str,
        all_ids_order: list[str],
        planned_count: int,
        started_at: str,
        wave_started_at: str,
        plan_created_at: str,
        pipeline_run_id: str,
        mode: str,
    ) -> None:
        last_heartbeat = time.monotonic()
        while True:
            self._mark_sweep_stop(state)
            if state.left_reason:
                if not state.active:
                    return
            else:
                self._fill_sweep_workers(state, pool=pool, max_concurrent=max_concurrent)
                if not state.active and not state.pending and not state.unflushed_ids:
                    return
            done = self._wait_sweep_futures(state)
            self._collect_sweep_done(state, done)
            last_heartbeat = self._heartbeat_sweep_if_due(
                state,
                last_heartbeat=last_heartbeat,
                run_id=run_id,
                planned_count=planned_count,
                pipeline_run_id=pipeline_run_id,
                mode=mode,
            )
            self._handle_sweep_batch(
                state,
                run_id=run_id,
                all_ids_order=all_ids_order,
                planned_count=planned_count,
                started_at=started_at,
                wave_started_at=wave_started_at,
                plan_created_at=plan_created_at,
                pipeline_run_id=pipeline_run_id,
                mode=mode,
            )

    def _flush_sweep_on_stop(self, state: _SweepRunState) -> None:
        blocked = {"finalize_pending", "apply_failed", "sweep_failed"}
        if not state.left_reason or not state.unflushed_ids or state.left_reason in blocked:
            return
        if read_finalize_pending(self.data_dir) is not None:
            state.left_reason = "finalize_pending"
            return
        try:
            _applied_count, closed_delta = self._apply_checked_evidence_batch(
                state.unflushed_results, stop_on_finalize_pending=True
            )
        except _SweepStopPending as exc:
            state.left_reason = str(exc) or "finalize_pending"
            return
        except Exception:
            LOGGER.exception("availability sweep stop flush failed")
            state.left_reason = "apply_failed"
            return
        self._mark_sweep_completed(state, closed_delta)

    def _run_sweep(
        self,
        *,
        run_id: str,
        all_ids_order: list[str],
        completed_ids: list[str],
        planned_count: int,
        closed_count: int,
        started_at: str,
        wave_started_at: str,
        plan_created_at: str,
        pipeline_run_id: str,
        mode: str,
        max_concurrent: int,
    ) -> None:
        started_monotonic = time.monotonic()
        state = _SweepRunState(
            completed=list(completed_ids),
            completed_set=set(completed_ids),
            pending=[aid for aid in all_ids_order if aid not in set(completed_ids)],
            active={},
            unflushed_ids=[],
            unflushed_results=[],
            closed_count=closed_count,
        )
        pool = ThreadPoolExecutor(
            max_workers=max_concurrent, thread_name_prefix="baluffo-availability-check"
        )
        try:
            try:
                self._sweep_loop(
                    state,
                    pool=pool,
                    max_concurrent=max_concurrent,
                    run_id=run_id,
                    all_ids_order=all_ids_order,
                    planned_count=planned_count,
                    started_at=started_at,
                    wave_started_at=wave_started_at,
                    plan_created_at=plan_created_at,
                    pipeline_run_id=pipeline_run_id,
                    mode=mode,
                )
                self._flush_sweep_on_stop(state)
            except Exception:
                LOGGER.exception("availability sweep failed")
                if not state.left_reason:
                    state.left_reason = "sweep_failed"
                for availability_id in list(state.active.values()):
                    if availability_id not in state.unflushed_ids:
                        state.unflushed_ids.append(availability_id)
        finally:
            pool.shutdown(wait=True, cancel_futures=False)
        left_reason = state.left_reason
        completed = state.completed
        completed_set = state.completed_set
        closed_count = state.closed_count
        final_state = "completed" if not left_reason else "stopped"
        activity_state = (
            "failed" if left_reason in {"apply_failed", "sweep_failed"} else final_state
        )
        left_ids = (
            []
            if final_state == "completed"
            else [aid for aid in all_ids_order if aid not in completed_set]
        )
        checked_count = len(completed_set)
        counts = self._sweep_counts(
            planned_count, checked_count, closed_count, len(left_ids), left_reason
        )
        finished_at = now_iso()
        try:
            self._write_sweep_progress(
                state=final_state,
                run_id=run_id,
                pipeline_run_id=pipeline_run_id,
                plan_created_at=plan_created_at,
                wave_started_at=wave_started_at,
                started_at=started_at,
                updated_at=finished_at,
                finished_at=finished_at,
                mode=mode,
                counts=counts,
                completed_ids=[] if final_state == "completed" else completed,
                pending_ids=left_ids,
            )
        except Exception:
            LOGGER.exception("availability sweep progress write failed")
        self._finish_sweep_activity(
            run_id,
            finished_at=finished_at,
            counts=counts,
            state=activity_state,
            pipeline_run_id=pipeline_run_id,
            mode=mode,
        )
        elapsed_ms = int(round((time.monotonic() - started_monotonic) * 1000))
        self._log_sweep_event(
            "warning" if activity_state == "failed" else "info",
            "availability_sweep_completed"
            if final_state == "completed"
            else "availability_sweep_stopped",
            runId=run_id,
            pipelineRunId=pipeline_run_id,
            mode=mode,
            plannedCount=counts["plannedCount"],
            checkedCount=counts["checkedCount"],
            closedCount=counts["closedCount"],
            leftCount=counts["leftCount"],
            leftReason=counts["leftReason"],
            elapsedMs=elapsed_ms,
        )
        with self._sweep_lock:
            self._sweep_live_counts = dict(counts)
            self._sweep_thread = None
            self._sweep_stop_event.clear()
            self._sweep_stop_reason = ""

    def start_sweep_from_plan(
        self, *, max_concurrent: int = 4, pipeline_run_id: str = ""
    ) -> dict[str, Any]:
        plan = read_json(self.data_dir / "jobs-availability-sweep-plan.json", {})
        plan_raw = plan if isinstance(plan, dict) else {}
        plan_rows = plan_raw.get("rows") or []
        plan_ids = self._sweep_ids(
            row.get("availabilityId") for row in plan_rows if isinstance(row, dict)
        )
        plan_created_at = str(plan_raw.get("createdAt") or "")
        plan_mode = str(plan_raw.get("mode") or ("enforced" if self.enforce_direct else "shadow"))
        prior = self._read_sweep_progress()
        prior_state = str(prior.get("state") or "")
        prior_completed = self._sweep_ids(prior.get("completedIds"))
        prior_pending = self._sweep_ids(prior.get("pendingIds"))
        resuming = prior_state in {"in_progress", "stopped"} and bool(
            prior_completed or prior_pending
        )
        if resuming:
            completed_ids = prior_completed
            completed_set = set(completed_ids)
            pending_ids = [aid for aid in prior_pending if aid not in completed_set]
            known = set(completed_ids) | set(pending_ids)
            for availability_id in plan_ids:
                if availability_id not in known:
                    pending_ids.append(availability_id)
                    known.add(availability_id)
            planned_count = len(completed_ids) + len(pending_ids)
            checked_count = len(completed_ids)
            closed_count = max(0, int(prior.get("closedCount") or 0))
            wave_started_at = str(prior.get("waveStartedAt") or prior.get("startedAt") or "")
            effective_plan_created_at = str(prior.get("planCreatedAt") or plan_created_at)
            effective_pipeline_run_id = pipeline_run_id or str(prior.get("pipelineRunId") or "")
            mode = str(prior.get("mode") or plan_mode)
        else:
            completed_ids = []
            pending_ids = list(plan_ids)
            planned_count = len(pending_ids)
            checked_count = 0
            closed_count = 0
            wave_started_at = ""
            effective_plan_created_at = plan_created_at
            effective_pipeline_run_id = pipeline_run_id
            mode = plan_mode
        if read_finalize_pending(self.data_dir) is not None:
            return {
                "planned": planned_count,
                "started": 0,
                "queued": 0,
                "checked": checked_count,
                "closed": closed_count,
                "left": len(pending_ids),
                "leftReason": "finalize_pending",
                "deferred": True,
                "reason": "finalize_pending",
                **({"resumed": True} if resuming else {}),
            }
        if planned_count == 0:
            return {
                "planned": 0,
                "started": 0,
                "queued": 0,
                "checked": 0,
                "closed": 0,
                "left": 0,
                "leftReason": "",
            }
        if resuming and not pending_ids:
            finished_at = now_iso()
            counts = self._sweep_counts(planned_count, len(completed_ids), closed_count, 0)
            try:
                self._write_sweep_progress(
                    state="completed",
                    run_id=str(prior.get("runId") or ""),
                    pipeline_run_id=effective_pipeline_run_id,
                    plan_created_at=effective_plan_created_at,
                    wave_started_at=wave_started_at or finished_at,
                    started_at=str(prior.get("startedAt") or finished_at),
                    updated_at=finished_at,
                    finished_at=finished_at,
                    mode=mode,
                    counts=counts,
                    completed_ids=[],
                    pending_ids=[],
                )
            except Exception:
                LOGGER.exception("availability sweep progress finalize failed")
            self._log_sweep_event(
                "info",
                "availability_sweep_completed",
                runId=str(prior.get("runId") or ""),
                pipelineRunId=effective_pipeline_run_id,
                mode=mode,
                plannedCount=counts["plannedCount"],
                checkedCount=counts["checkedCount"],
                closedCount=counts["closedCount"],
                leftCount=0,
                leftReason="",
                elapsedMs=0,
                resumed=True,
            )
            return {
                "planned": planned_count,
                "started": 0,
                "queued": 0,
                "checked": len(completed_ids),
                "closed": closed_count,
                "left": 0,
                "leftReason": "",
                "resumed": True,
            }
        concurrency = max(1, min(8, int(max_concurrent)))
        with self._sweep_lock:
            if self._sweep_thread is not None and self._sweep_thread.is_alive():
                live = dict(self._sweep_live_counts)
                left_count = len(pending_ids)
                if "leftCount" in live:
                    left_count = int(live["leftCount"])
                return {
                    "planned": int(live.get("plannedCount") or planned_count),
                    "started": 0,
                    "queued": 0,
                    "checked": int(live.get("checkedCount") or checked_count),
                    "closed": int(live.get("closedCount") or closed_count),
                    "left": left_count,
                    "leftReason": str(live.get("leftReason") or ""),
                    "reused": True,
                }
            run_id = f"sweep_{uuid.uuid4().hex[:16]}"
            started_at = now_iso()
            effective_wave_started_at = wave_started_at or started_at
            all_ids_order = self._sweep_ids([*completed_ids, *pending_ids])
            initial_counts = self._sweep_counts(
                planned_count, checked_count, closed_count, len(pending_ids)
            )
            self._write_sweep_progress(
                state="in_progress",
                run_id=run_id,
                pipeline_run_id=effective_pipeline_run_id,
                plan_created_at=effective_plan_created_at,
                wave_started_at=effective_wave_started_at,
                started_at=started_at,
                updated_at=started_at,
                finished_at="",
                mode=mode,
                counts=initial_counts,
                completed_ids=completed_ids,
                pending_ids=pending_ids,
            )
            self._sweep_stop_event.clear()
            self._sweep_stop_reason = ""
            self._sweep_live_counts = dict(initial_counts)
            self._start_sweep_activity(
                run_id,
                started_at=started_at,
                counts=initial_counts,
                pipeline_run_id=effective_pipeline_run_id,
                mode=mode,
            )
            self._log_sweep_event(
                "info",
                "availability_sweep_started",
                runId=run_id,
                pipelineRunId=effective_pipeline_run_id,
                plannedCount=planned_count,
                checkedCount=checked_count,
                closedCount=closed_count,
                leftCount=len(pending_ids),
                leftReason="",
                mode=mode,
                resumed=resuming,
            )
            thread = threading.Thread(
                target=self._run_sweep,
                kwargs={
                    "run_id": run_id,
                    "all_ids_order": all_ids_order,
                    "completed_ids": completed_ids,
                    "planned_count": planned_count,
                    "closed_count": closed_count,
                    "started_at": started_at,
                    "wave_started_at": effective_wave_started_at,
                    "plan_created_at": effective_plan_created_at,
                    "pipeline_run_id": effective_pipeline_run_id,
                    "mode": mode,
                    "max_concurrent": concurrency,
                },
                daemon=True,
                name="baluffo-availability-sweep",
            )
            self._sweep_thread = thread
            thread.start()
        return {
            "planned": planned_count,
            "started": len(pending_ids),
            "queued": 0,
            "checked": checked_count,
            "closed": closed_count,
            "left": len(pending_ids),
            "leftReason": "",
            **({"resumed": True} if resuming else {}),
        }

    def project_published_transitions(self) -> int:
        lifecycle = self._lifecycle_rows(self.lifecycle_path)
        entries = [dict(entry) for entry in lifecycle.values() if isinstance(entry, dict)]
        store = self.local_store_factory()
        batch_projector = getattr(store, "project_availability_transitions", None)
        if callable(batch_projector):
            return int(batch_projector(entries) or 0)
        projector = getattr(store, "project_availability_transition", None)
        if not callable(projector):
            return 0
        return sum(int(projector(entry) or 0) for entry in entries)

    def post_pipeline_publication(self, completion: dict[str, Any] | None = None) -> dict[str, Any]:
        projected = 0
        identity_migration_error = ""
        projection_error = ""
        identity_migration: dict[str, int] = {"rebound": 0, "unmonitored": 0}
        try:
            store = self.local_store_factory()
            migrator = getattr(store, "reconcile_repaired_availability_identities", None)
            if callable(migrator):
                result = migrator()
                if isinstance(result, dict):
                    identity_migration = {
                        "rebound": int(result.get("rebound") or 0),
                        "unmonitored": int(result.get("unmonitored") or 0),
                    }
        except (OSError, RuntimeError, TypeError, ValueError) as exc:
            identity_migration_error = type(exc).__name__
        try:
            projected = self.project_published_transitions()
        except (OSError, RuntimeError, TypeError, ValueError) as exc:
            projection_error = type(exc).__name__
        completion_run_id = str((completion or {}).get("runId") or "")
        sweep = self.start_sweep_from_plan(pipeline_run_id=completion_run_id)
        return {
            "runId": completion_run_id,
            "projected": projected,
            "identityMigration": identity_migration,
            **(
                {"identityMigrationError": identity_migration_error}
                if identity_migration_error
                else {}
            ),
            **({"projectionError": projection_error} if projection_error else {}),
            "sweep": sweep,
        }

    def _record_shadow_results(self, entries: list[tuple[str, dict[str, Any], str]]) -> None:
        if not entries:
            return
        path = self.data_dir / "jobs-availability-shadow-results.json"
        payload = read_json(path, {})
        rows = (payload.get("rows") or []) if isinstance(payload, dict) else []
        by_id = {
            str(row.get("availabilityId") or ""): dict(row)
            for row in rows
            if isinstance(row, dict) and str(row.get("availabilityId") or "")
        }
        for availability_id, evidence, completed_at in entries:
            if not availability_id:
                continue
            by_id[availability_id] = {
                "availabilityId": availability_id,
                "checkedAt": completed_at,
                "kind": str(evidence.get("kind") or ""),
                "confidence": str(evidence.get("confidence") or ""),
                **(
                    {"httpStatus": int(evidence["httpStatus"])}
                    if isinstance(evidence.get("httpStatus"), int)
                    else {}
                ),
            }
        safe_rows = sorted(
            by_id.values(), key=lambda row: str(row.get("checkedAt") or ""), reverse=True
        )
        write_atomic_if_changed(
            path,
            json.dumps(
                {
                    "schemaVersion": 1,
                    "updatedAt": entries[-1][2],
                    "rows": safe_rows,
                },
                ensure_ascii=False,
                separators=(",", ":"),
            ),
        )

    def _record_shadow_result(
        self, availability_id: str, evidence: dict[str, Any], completed_at: str
    ) -> None:
        self._record_shadow_results([(availability_id, evidence, completed_at)])

    def _record_direct_checkpoints(self, entries: list[tuple[str, dict[str, Any], str]]) -> None:
        if not entries:
            return
        path = self.data_dir / "jobs-availability-direct-checkpoints.json"
        with jobs_feed_reconciliation_transaction(
            self.data_dir, operation="availability_checkpoint"
        ):
            payload = read_json(path, {})
            rows = (payload.get("rows") or []) if isinstance(payload, dict) else []
            by_id = {
                str(row.get("availabilityId") or ""): dict(row)
                for row in rows
                if isinstance(row, dict) and str(row.get("availabilityId") or "")
            }
            for availability_id, evidence, completed_at in entries:
                checked_at = str(evidence.get("checkedAt") or completed_at)
                previous = by_id.get(availability_id) or {}
                previous_at = str(previous.get("checkedAt") or "")
                checked_dt = parse_datetime(checked_at)
                previous_dt = parse_datetime(previous_at)
                if (checked_dt and previous_dt and checked_dt < previous_dt) or (
                    not checked_dt and not previous_dt and checked_at < previous_at
                ):
                    continue
                by_id[availability_id] = {
                    "availabilityId": availability_id,
                    "checkedAt": checked_at,
                    "kind": str(evidence.get("kind") or ""),
                    "confidence": str(evidence.get("confidence") or ""),
                }
            safe_rows = sorted(
                by_id.values(), key=lambda row: str(row.get("checkedAt") or ""), reverse=True
            )
            write_atomic_if_changed(
                path,
                json.dumps(
                    {
                        "schemaVersion": 1,
                        "updatedAt": entries[-1][2],
                        "rows": safe_rows,
                    },
                    ensure_ascii=False,
                    separators=(",", ":"),
                ),
            )

    def _record_direct_checkpoint(
        self, availability_id: str, evidence: dict[str, Any], completed_at: str
    ) -> None:
        self._record_direct_checkpoints([(availability_id, evidence, completed_at)])

    @staticmethod
    def _custom_manifest_entry(
        manifest: dict[str, Any], availability_id: str
    ) -> dict[str, Any] | None:
        rows = manifest.get("rows") if isinstance(manifest, dict) else []
        return next(
            (
                dict(row)
                for row in (rows if isinstance(rows, list) else [])
                if isinstance(row, dict)
                and str(row.get("availabilityId") or "") == availability_id
                and str(row.get("scope") or "") == "custom_saved"
            ),
            None,
        )

    def _prepare_target(self, availability_id: str) -> tuple[str, str, Path, dict[str, Any]]:
        """Resolve the lifecycle target inside the worker thread.

        Lifecycle artifacts can be large (the canonical state is routinely tens
        of megabytes), so this lookup must not block the bridge POST route and
        must not re-parse the file for repeated checks of the same identity.
        """
        state_path = self.lifecycle_path
        cached = self._identity_cache.get(availability_id)
        if cached and str(cached.get("scope") or "") == "canonical":
            stamp = lifecycle_state_fingerprint(state_path)
            if stamp is not None and stamp == cached.get("stamp"):
                return (
                    str(cached.get("lifecycleKey") or ""),
                    "canonical",
                    state_path,
                    dict(cached.get("entry") or {}),
                )
        lifecycle = self._lifecycle_rows(state_path)
        match = next(
            (
                (key, entry)
                for key, entry in lifecycle.items()
                if str(entry.get("availabilityId") or "") == availability_id
            ),
            None,
        )
        if match:
            lifecycle_key, entry = match
            scope = "canonical"
            resolution = {
                "lifecycleKey": str(lifecycle_key),
                "scope": "canonical",
                "entry": dict(entry),
                "stamp": lifecycle_state_fingerprint(state_path),
            }
            with self._lock:
                if len(self._identity_cache) >= self._identity_cache_limit:
                    for stale_id in list(self._identity_cache)[: -self._identity_cache_limit]:
                        self._identity_cache.pop(stale_id, None)
                self._identity_cache[availability_id] = resolution
        else:
            # Cheap manifest-file read first; only rebuild the manifest via the
            # reconciliation transaction when the identity is genuinely absent.
            manifest = read_json(self.priority_manifest_path, {})
            custom = self._custom_manifest_entry(
                manifest if isinstance(manifest, dict) else {}, availability_id
            )
            if not custom:
                try:
                    custom = self._custom_manifest_entry(
                        self.prepare_priority_manifest(), availability_id
                    )
                except (OSError, RuntimeError, TypeError, ValueError):
                    custom = None
            if not custom:
                raise ValueError("availability_id_not_found")
            scope = "custom_saved"
            state_path = self.custom_lifecycle_path
            lifecycle_key = availability_id
            private_lifecycle = self._lifecycle_rows(state_path)
            entry = dict(private_lifecycle.get(lifecycle_key) or {})
            entry.update(
                {
                    "availabilityId": availability_id,
                    "availabilityStatus": str(entry.get("availabilityStatus") or "available"),
                    "status": str(entry.get("status") or "active"),
                    "jobLink": str(custom.get("jobLink") or ""),
                    "source": "custom_saved",
                }
            )
        if not str(entry.get("jobLink") or "").strip():
            raise ValueError("public_job_link_required")
        return lifecycle_key, scope, state_path, entry

    def start(self, payload: dict[str, Any] | None) -> dict[str, Any]:
        availability_id = str((payload or {}).get("availabilityId") or "").strip()
        if not availability_id:
            return {"started": False, "error": "availability_id_required"}
        with self._lock:
            active_run_id = self._active_by_availability_id.get(availability_id, "")
            active_row = self._runs.get(active_run_id) if active_run_id else None
            if active_row and str(active_row.get("status") or "") == "running":
                return {
                    "started": True,
                    "runId": active_run_id,
                    "availabilityId": availability_id,
                    "reused": True,
                }
            run_id = f"availability_{uuid.uuid4().hex[:16]}"
            row = {
                "runId": run_id,
                "availabilityId": availability_id,
                "status": "running",
                "startedAt": now_iso(),
                "completedAt": "",
                "result": {},
            }
            self._runs[run_id] = row
            self._active_by_availability_id[availability_id] = run_id
            if len(self._runs) > 200:
                for stale_id in list(self._runs)[:-200]:
                    self._runs.pop(stale_id, None)
        threading.Thread(
            target=self._run,
            args=(run_id, availability_id),
            daemon=True,
            name=f"baluffo-availability-{run_id[-8:]}",
        ).start()
        return {"started": True, "runId": run_id, "availabilityId": availability_id}

    @staticmethod
    def _evidence_is_stale(entry: dict[str, Any], evidence: dict[str, Any]) -> bool:
        current_at = parse_datetime(entry.get("availabilityCheckedAt"))
        evidence_at = parse_datetime(evidence.get("checkedAt"))
        return bool(current_at and evidence_at and evidence_at < current_at)

    def _jobs_feed_context(self) -> JobsFeedContext:
        from src.bridge.task_launch_jobs_feed import JobsFeedContext

        def _save_json_atomic(path: Path, payload: Any) -> None:
            write_atomic_if_changed(
                path, json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
            )

        return JobsFeedContext(
            data_dir=self.data_dir,
            jobs_fetch_report=self.data_dir / "jobs-fetch-report.json",
            now_iso=now_iso,
            bridge_log=lambda *_args, **_kwargs: None,
            save_json_atomic=_save_json_atomic,
        )

    def _rewrite_feeds(
        self, availability_id: str, entry: dict[str, Any]
    ) -> tuple[JobsFeedContext, JobsFeedReconciliationSnapshot]:
        from src.bridge.task_launch_jobs_feed import JobsFeedReconciliationSnapshot

        context = self._jobs_feed_context()
        snapshot = reconcile_jobs_feed_availability(
            context, availability_id=availability_id, entry=entry
        )
        if not isinstance(snapshot, JobsFeedReconciliationSnapshot):
            raise RuntimeError("jobs feed availability reconciliation failed")
        return context, snapshot

    def _rewrite_feeds_batch(
        self, entries: dict[str, dict[str, Any]]
    ) -> tuple[JobsFeedContext, JobsFeedReconciliationSnapshot]:
        from src.bridge.task_launch_jobs_feed import JobsFeedReconciliationSnapshot

        context = self._jobs_feed_context()
        snapshot = reconcile_jobs_feed_availability_batch(context, entries=entries)
        if not isinstance(snapshot, JobsFeedReconciliationSnapshot):
            raise RuntimeError("jobs feed availability reconciliation failed")
        return context, snapshot

    def _project_saved(self, entry: dict[str, Any]) -> None:
        try:
            store = self.local_store_factory()
        except (OSError, RuntimeError, TypeError, ValueError):
            return
        projector = getattr(store, "project_availability_transition", None)
        if callable(projector):
            projector(entry)

    def _restore_profile_reports_for_live(
        self, availability_id: str, evidence: dict[str, Any]
    ) -> None:
        if not (
            str(evidence.get("kind") or "") == "direct_live"
            and str(evidence.get("confidence") or "") == "definitive"
        ):
            return
        try:
            store = self.local_store_factory()
        except (OSError, RuntimeError, TypeError, ValueError):
            return
        restore = getattr(store, "restore_reported_jobs_for_live", None)
        if callable(restore):
            restore(
                availability_id,
                checked_at=str(evidence.get("checkedAt") or now_iso()),
            )

    def _commit_direct_evidence(
        self,
        *,
        lifecycle_key: str,
        scope: str,
        state_path: Path,
        fallback_entry: dict[str, Any],
        evidence: dict[str, Any],
    ) -> tuple[dict[str, Any], bool]:
        completed_at = now_iso()
        with jobs_feed_reconciliation_transaction(self.data_dir, operation="availability_commit"):
            if scope == "custom_saved" and not self._custom_manifest_entry(
                read_json(self.priority_manifest_path, {}),
                str(fallback_entry.get("availabilityId") or ""),
            ):
                return fallback_entry, False
            latest = self._lifecycle_rows(state_path)
            current_entry = dict(latest.get(lifecycle_key) or fallback_entry)
            if self._evidence_is_stale(current_entry, evidence):
                return current_entry, False
            next_entry = apply_direct_availability_evidence(current_entry, evidence)
            feed_reconciliation = None
            try:
                if scope == "canonical":
                    feed_reconciliation = self._rewrite_feeds(
                        str(next_entry.get("availabilityId") or ""), next_entry
                    )
                latest[lifecycle_key] = next_entry
                write_job_lifecycle_state(state_path, latest)
            except (OSError, RuntimeError, TypeError, ValueError):
                if feed_reconciliation is not None:
                    rollback_jobs_feed_reconciliation(*feed_reconciliation)
                raise

        # The lifecycle write is the authoritative commit. History is a derived
        # projection and used to be rebuilt and rewritten while the cross-process
        # feed lock was held; on a large runtime database that work could keep
        # fetch finalization waiting for the lock. Refresh it after the commit
        # and never turn a derived-history failure into a transition rollback.
        if scope == "canonical":
            try:
                history = build_availability_history_payload(latest, finished_at=completed_at)
                write_atomic_if_changed(
                    self.history_path,
                    json.dumps(history, ensure_ascii=False, separators=(",", ":")),
                )
            except (OSError, RuntimeError, TypeError, ValueError) as exc:
                LOGGER.warning("availability history refresh failed: %s", exc)
        if (
            feed_reconciliation is not None
            and feed_reconciliation[0] is not None
            and str(getattr(feed_reconciliation[1], "mode", "")) == "sqlite"
        ):
            from src.bridge.task_launch_jobs_feed import cleanup_jobs_feed_generations

            cleanup_jobs_feed_generations(feed_reconciliation[0], keep_generations=2)
        return next_entry, True

    def _apply_checked_evidence(
        self,
        *,
        lifecycle_key: str,
        scope: str,
        state_path: Path,
        current_entry: dict[str, Any],
        evidence: dict[str, Any],
    ) -> tuple[dict[str, Any], bool]:
        self._wait_for_finalize_priority()
        stale_evidence = self._evidence_is_stale(current_entry, evidence)
        self._record_direct_checkpoint(
            str(current_entry.get("availabilityId") or ""), evidence, now_iso()
        )
        if not self.enforce_direct:
            self._record_shadow_result(
                str(current_entry.get("availabilityId") or ""), evidence, now_iso()
            )
            return current_entry, False
        if stale_evidence:
            return current_entry, False
        return self._commit_direct_evidence(
            lifecycle_key=lifecycle_key,
            scope=scope,
            state_path=state_path,
            fallback_entry=current_entry,
            evidence=evidence,
        )

    def _stage_sweep_result(
        self,
        item: dict[str, Any],
        latest_by_path: dict[Path, dict[str, dict[str, Any]]],
        canonical_entries: dict[str, dict[str, Any]],
    ) -> tuple[str, dict[str, Any], dict[str, Any], bool] | None:
        availability_id = str(item["availabilityId"])
        scope = str(item["scope"])
        if scope == "custom_saved" and not self._custom_manifest_entry(
            read_json(self.priority_manifest_path, {}), availability_id
        ):
            return None
        state_path = item["statePath"]
        latest = latest_by_path.get(state_path)
        if latest is None:
            latest = self._lifecycle_rows(state_path)
            latest_by_path[state_path] = latest
        lifecycle_key = str(item["lifecycleKey"])
        current_entry = dict(latest.get(lifecycle_key) or item["fallbackEntry"])
        evidence = item["evidence"]
        if self._evidence_is_stale(current_entry, evidence):
            return None
        previous_closed = (
            str(current_entry.get("availabilityStatus") or "available").strip().lower()
            == "unavailable"
        )
        next_entry = apply_direct_availability_evidence(current_entry, evidence)
        latest[lifecycle_key] = next_entry
        next_closed = (
            str(next_entry.get("availabilityStatus") or "available").strip().lower()
            == "unavailable"
        )
        newly_closed = next_closed and not previous_closed
        applied_id = str(next_entry.get("availabilityId") or availability_id)
        if scope == "canonical":
            canonical_entries[applied_id] = next_entry
        return applied_id, next_entry, evidence, newly_closed

    def _commit_sweep_batch(
        self,
        results: list[dict[str, Any]],
        latest_by_path: dict[Path, dict[str, dict[str, Any]]],
        canonical_entries: dict[str, dict[str, Any]],
        dirty_paths: set[Path],
    ) -> tuple[
        list[tuple[str, dict[str, Any], dict[str, Any], bool]],
        tuple[JobsFeedContext, JobsFeedReconciliationSnapshot] | None,
    ]:
        applied_items: list[tuple[str, dict[str, Any], dict[str, Any], bool]] = []
        feed_reconciliation = None
        with jobs_feed_reconciliation_transaction(self.data_dir, operation="availability_commit"):
            for item in results:
                staged = self._stage_sweep_result(item, latest_by_path, canonical_entries)
                if staged is None:
                    continue
                applied_items.append(staged)
                dirty_paths.add(item["statePath"])
            if canonical_entries:
                feed_reconciliation = self._rewrite_feeds_batch(canonical_entries)
            try:
                for state_path in dirty_paths:
                    write_job_lifecycle_state(state_path, latest_by_path[state_path])
            except (OSError, RuntimeError, TypeError, ValueError):
                if feed_reconciliation is not None:
                    rollback_jobs_feed_reconciliation(*feed_reconciliation)
                raise
        return applied_items, feed_reconciliation

    def _refresh_batch_history(self, latest: dict[str, dict[str, Any]], completed_at: str) -> None:
        try:
            history = build_availability_history_payload(latest, finished_at=completed_at)
            write_atomic_if_changed(
                self.history_path,
                json.dumps(history, ensure_ascii=False, separators=(",", ":")),
            )
        except (OSError, RuntimeError, TypeError, ValueError) as exc:
            LOGGER.warning("availability history refresh failed: %s", exc)

    @staticmethod
    def _cleanup_batch_feed(
        feed_reconciliation: tuple[JobsFeedContext, JobsFeedReconciliationSnapshot] | None,
    ) -> None:
        if (
            feed_reconciliation is None
            or feed_reconciliation[0] is None
            or str(getattr(feed_reconciliation[1], "mode", "")) != "sqlite"
        ):
            return
        from src.bridge.task_launch_jobs_feed import cleanup_jobs_feed_generations

        cleanup_jobs_feed_generations(feed_reconciliation[0], keep_generations=2)

    def _apply_checked_evidence_batch(
        self, results: list[dict[str, Any]], *, stop_on_finalize_pending: bool = False
    ) -> tuple[int, int]:
        if not results:
            return 0, 0
        completed_at = now_iso()
        checkpoint_items = [
            (
                str(item["fallbackEntry"].get("availabilityId") or item["availabilityId"]),
                item["evidence"],
                completed_at,
            )
            for item in results
        ]
        with self._apply_lock:
            if stop_on_finalize_pending:
                if read_finalize_pending(self.data_dir) is not None:
                    raise _SweepStopPending("finalize_pending")
            else:
                self._wait_for_finalize_priority()
            self._record_direct_checkpoints(checkpoint_items)
            if not self.enforce_direct:
                self._record_shadow_results(checkpoint_items)
                return 0, 0
            latest_by_path: dict[Path, dict[str, dict[str, Any]]] = {}
            canonical_entries: dict[str, dict[str, Any]] = {}
            dirty_paths: set[Path] = set()
            applied_items, feed_reconciliation = self._commit_sweep_batch(
                results, latest_by_path, canonical_entries, dirty_paths
            )
            if self.lifecycle_path in dirty_paths:
                self._refresh_batch_history(
                    latest_by_path.get(self.lifecycle_path) or {}, completed_at
                )
            self._cleanup_batch_feed(feed_reconciliation)
            for availability_id, next_entry, evidence, _newly_closed in applied_items:
                self._project_saved(next_entry)
                self._restore_profile_reports_for_live(availability_id, evidence)
            closed_count = sum(1 for item in applied_items if item[3])
            return len(applied_items), closed_count

    def _run(
        self,
        run_id: str,
        availability_id: str,
    ) -> None:
        lifecycle_key = ""
        scope = "canonical"
        state_path = self.lifecycle_path
        initial_entry: dict[str, Any] = {}
        try:
            lifecycle_key, scope, state_path, initial_entry = self._prepare_target(availability_id)
            # `_prepare_target` already captured the authoritative target. Do not
            # re-read the large lifecycle artifact while holding the service lock;
            # duplicate admission and status reads must stay prompt.
            entry = dict(initial_entry)
            availability_id = str(entry.get("availabilityId") or availability_id)
            evidence = self.validator.check(str(entry.get("jobLink") or ""))
            # Re-read the lifecycle state only when it changed since the
            # authoritative prepare capture; otherwise reuse the entry to avoid
            # a second parse of the large artifact while not holding the lock.
            current_entry = dict(entry)
            cached_stamp = (self._identity_cache.get(availability_id) or {}).get("stamp")
            if cached_stamp is None or lifecycle_state_fingerprint(state_path) != cached_stamp:
                latest = self._lifecycle_rows(state_path)
                current_entry = dict(latest.get(lifecycle_key) or entry)
            with self._apply_lock:
                next_entry, applied = self._apply_checked_evidence(
                    lifecycle_key=lifecycle_key,
                    scope=scope,
                    state_path=state_path,
                    current_entry=current_entry,
                    evidence=evidence,
                )
            if applied:
                self._project_saved(next_entry)
                self._restore_profile_reports_for_live(availability_id, evidence)
            completed_at = now_iso()
            result = {
                "availabilityStatus": str(next_entry.get("availabilityStatus") or ""),
                "availabilityCheckedAt": str(evidence.get("checkedAt") or completed_at),
                "availabilityEvidence": dict(evidence),
                "classification": str(evidence.get("kind") or ""),
                "enforced": self.enforce_direct,
                "applied": applied,
            }
            status = "succeeded"
        except Exception:  # Keep the run terminal and release duplicate-admission state.
            completed_at = now_iso()
            result = {
                "availabilityStatus": "",
                "availabilityCheckedAt": completed_at,
                "availabilityEvidence": {
                    "kind": "check_failed",
                    "confidence": "unknown",
                    "checkedAt": completed_at,
                    "source": "direct_link",
                },
                "applied": False,
            }
            status = "failed"
        with self._lock:
            row = self._runs.get(run_id, {})
            row.update({"status": status, "completedAt": completed_at, "result": result})
            self._runs[run_id] = row
            if self._active_by_availability_id.get(availability_id) == run_id:
                self._active_by_availability_id.pop(availability_id, None)
