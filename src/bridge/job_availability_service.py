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
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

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
NON_GAME_CLEANUP_TASK_TYPE = "non_game_cleanup"
FEED_CHANGE_DATA_QUALITY_TIMEOUT_S = 30.0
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
# Closure commits get dead rows out of the feed early. The first closure is
# committed immediately (only ready results, never waiting for in-flight
# checks); a closure-free first batch still commits at 250 rows. Later closure
# batches are coalesced so early commits cannot turn into one feed rewrite per
# row: at least 30 s apart, and either 250 ready rows or 120 s since the last
# commit. The 4,000-row batch stays the bulk transaction/resume bound.
SWEEP_FIRST_COMMIT_ROWS = 250
SWEEP_CLOSURE_COMMIT_ROWS = 250
SWEEP_CLOSURE_COMMIT_MIN_INTERVAL_S = 30.0
SWEEP_CLOSURE_COMMIT_MAX_INTERVAL_S = 120.0
# Auto concurrency starts at the 0.3.106 default and steps up by 2 after each
# 60 s window (at least 20 checks) while throughput gains >=10% and bridge
# health holds. The first failed step drops back one step and freezes the
# sweep's ceiling with the measured reason. Explicit max_concurrent values
# stay fixed for tests and operators.
SWEEP_CONCURRENCY_START = 4
SWEEP_CONCURRENCY_STEP = 2
SWEEP_CONCURRENCY_CEILING = 16
SWEEP_RAMP_WINDOW_S = 60.0
SWEEP_RATE_WINDOW_S = 60.0
SWEEP_RAMP_MIN_CHECKS = 20
SWEEP_RAMP_MIN_GAIN = 0.10
SWEEP_ADMIN_P95_LIMIT_MS = 1000.0
SWEEP_CPU_LIMIT = 0.70
SWEEP_FAILURE_RISE_LIMIT = 0.02
_SWEEP_ADMIN_ROUTES = (
    "/ops/task-state",
    "/ops/dashboard-health",
    "/ops/fetch-kpis",
    "/ops/health",
)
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
    commit_count: int = 0
    last_commit_monotonic: float = 0.0
    concurrency_limit: int = SWEEP_CONCURRENCY_START
    concurrency_ceiling: int = SWEEP_CONCURRENCY_START
    concurrency_limited_by: str = ""
    auto_concurrency: bool = False
    window_started_monotonic: float = 0.0
    window_checks: int = 0
    window_cpu_started: float = 0.0
    window_timing: dict[str, Any] = field(default_factory=dict)
    rate_window_started_at: str = ""
    rate_window_started_monotonic: float = 0.0
    rate_window_checked_at_start: int = 0
    last_window_rate: float = 0.0
    baseline_failure_rate: float = 0.0
    window_baseline_set: bool = False
    prev_accept_stalls: int = 0
    prev_admin_errors: int = 0
    check_failed_count: int = 0
    started_monotonic: float = 0.0
    host_summary: dict[str, Any] = field(default_factory=dict)
    phase_totals: dict[str, float] = field(default_factory=dict)
    targets: dict[str, tuple[str, str, Path, dict[str, Any]]] = field(default_factory=dict)
    commit_pool: Any = None
    commit_future: Any = None
    commit_ids: list[str] = field(default_factory=list)
    commit_trigger: str = ""
    commit_previous_checked: int = 0
    commit_previous_monotonic: float = 0.0


def _default_sweep_health_probe() -> dict[str, Any]:
    """Read existing bridge route/accept telemetry for the concurrency gate."""

    try:
        from src.bridge.performance_profile import snapshot_performance_profile

        profile = snapshot_performance_profile()
    except Exception:
        return {"adminP95Ms": None, "adminErrorCount": 0, "acceptStallCount": 0, "adminSamples": 0}
    routes = (profile.get("routeTimings") or {}).get("routes") or []
    p95_values: list[float] = []
    admin_errors = 0
    admin_samples = 0
    for row in routes:
        if not isinstance(row, dict):
            continue
        label = str(row.get("label") or "")
        if not label.startswith("GET "):
            continue
        path = label[4:].split("?", 1)[0].strip().rstrip("/") or "/"
        if not any(path == route or path.startswith(route + "/") for route in _SWEEP_ADMIN_ROUTES):
            continue
        count = int(row.get("count") or 0)
        if count <= 0:
            continue
        admin_samples += count
        p95_values.append(float(row.get("p95Ms") or 0.0))
        admin_errors += int(row.get("errorCount") or 0)
    accept = profile.get("acceptMetrics") or {}
    return {
        "adminP95Ms": max(p95_values) if p95_values else None,
        "adminErrorCount": admin_errors,
        "acceptStallCount": int(accept.get("stallCount") or 0),
        "adminSamples": admin_samples,
    }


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
    from src.jobs.lifecycle_removal_owner import apply_direct_transition

    return apply_direct_transition(entry, evidence)


def build_availability_history_payload(
    rows: dict[str, dict[str, Any]], *, finished_at: str, history_days: int | None = None
) -> dict[str, Any]:
    from src.jobs.state_lifecycle_availability import (
        build_availability_history_payload as implementation,
    )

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
    from src.jobs.state_lifecycle_normalization import lifecycle_state_fingerprint as implementation

    return implementation(state_path)


def read_job_lifecycle_state(state_path: Path) -> dict[str, dict[str, Any]]:
    from src.jobs.state_lifecycle_normalization import read_job_lifecycle_state as implementation

    return implementation(state_path)


def reconcile_jobs_feed_availability(
    ctx: JobsFeedContext, *, availability_id: str, entry: dict[str, Any]
) -> JobsFeedReconciliationSnapshot | None:
    from src.bridge.task_launch_jobs_feed import (
        reconcile_jobs_feed_availability as implementation,
    )

    return implementation(ctx, availability_id=availability_id, entry=entry)


def reconcile_jobs_feed_availability_batch(
    ctx: JobsFeedContext, *, entries: dict[str, dict[str, Any]], defer_export: bool = False
) -> JobsFeedReconciliationSnapshot | None:
    from src.bridge.task_launch_jobs_feed import (
        reconcile_jobs_feed_availability_batch as implementation,
    )

    return implementation(ctx, entries=entries, defer_export=defer_export)


def flush_scheduled_jobs_feed_export(data_dir: Path, *, timeout_s: float = 60.0) -> bool:
    from src.bridge.task_launch_jobs_feed import flush_scheduled_jobs_feed_export as implementation

    return implementation(data_dir, timeout_s=timeout_s)


def rollback_jobs_feed_reconciliation(
    ctx: JobsFeedContext, snapshot: JobsFeedReconciliationSnapshot
) -> None:
    from src.bridge.task_launch_jobs_feed import (
        rollback_jobs_feed_reconciliation as implementation,
    )

    implementation(ctx, snapshot)


def write_job_lifecycle_state(state_path: Path, rows: dict[str, dict[str, Any]]) -> None:
    from src.jobs.state_lifecycle_normalization import write_job_lifecycle_state as implementation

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
        sweep_health_probe: Callable[[], dict[str, Any]] | None = None,
        sweep_clock: Callable[[], float] | None = None,
        sweep_cpu_clock: Callable[[], float] | None = None,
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
        self._sweep_health_probe = sweep_health_probe
        self._sweep_clock = sweep_clock or time.monotonic
        self._sweep_cpu_clock = sweep_cpu_clock or time.process_time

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
        self._checkpoint_cache_lock = threading.Lock()
        self._checkpoint_cache_path: Path | None = None
        self._checkpoint_cache_stamp: tuple[int, int] | None = None
        self._checkpoint_cache_rows: dict[str, dict[str, Any]] = {}
        self._history_cache_lock = threading.Lock()
        self._history_cache_stamp: tuple[int, int] | None = None
        self._history_cache_payload: dict[str, Any] | None = None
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

    def _write_lifecycle_rows(
        self,
        state_path: Path,
        rows: dict[str, dict[str, Any]],
        *,
        tombstones: dict[str, dict[str, Any]] | None = None,
        tombstone_path: Path | None = None,
        previous_tombstones: dict[str, dict[str, Any]] | None = None,
        updated_at: str = "",
    ) -> None:
        from src.jobs.lifecycle_removal_owner import commit_lifecycle_and_tombstones

        commit_lifecycle_and_tombstones(
            lifecycle_path=state_path,
            lifecycle_rows=rows,
            tombstones=tombstones,
            tombstone_path=tombstone_path,
            previous_tombstones=previous_tombstones,
            updated_at=updated_at or now_iso(),
            lifecycle_writer=self._persist_lifecycle_rows,
        )

    def _persist_lifecycle_rows(self, state_path: Path, rows: dict[str, dict[str, Any]]) -> None:
        write_job_lifecycle_state(state_path, rows)
        stamp = lifecycle_state_fingerprint(state_path)
        with self._lifecycle_cache_lock:
            self._lifecycle_cache_path = state_path
            self._lifecycle_cache_stamp = stamp
            self._lifecycle_cache_rows = dict(rows)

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
        clean_run_id = str(run_id or "").strip()
        with self._lock:
            row = self._runs.get(clean_run_id)
            if row:
                return {"ok": True, **self._bounded(row)}
        return self._sweep_status(clean_run_id)

    def _sweep_status(self, run_id: str) -> dict[str, Any]:
        progress = self._read_sweep_progress()
        progress_run_id = str(progress.get("runId") or "").strip()
        matches_sweep = bool(progress_run_id) and (
            run_id == progress_run_id or run_id == AVAILABILITY_SWEEP_TASK_TYPE
        )
        if not run_id or not matches_sweep:
            return {"ok": False, "error": "availability_run_not_found"}
        state = str(progress.get("state") or "").strip()
        counts = self._sweep_counts(
            int(progress.get("plannedCount") or 0),
            int(progress.get("checkedCount") or 0),
            int(progress.get("closedCount") or 0),
            int(progress.get("leftCount") or 0),
            str(progress.get("leftReason") or ""),
        )
        with self._sweep_lock:
            live = dict(self._sweep_live_counts) if state == "in_progress" else {}
        for key in ("plannedCount", "checkedCount", "closedCount", "leftCount", "leftReason"):
            if key in live:
                counts[key] = live[key]
        return {
            "ok": True,
            "runId": progress_run_id,
            "taskType": AVAILABILITY_SWEEP_TASK_TYPE,
            "state": state,
            "status": {
                "in_progress": "running",
                "completed": "succeeded",
            }.get(state, state or "unknown"),
            "active": state == "in_progress",
            **counts,
            "pipelineRunId": str(progress.get("pipelineRunId") or ""),
            "mode": str(progress.get("mode") or ""),
            "startedAt": str(progress.get("startedAt") or ""),
            "updatedAt": str(progress.get("updatedAt") or ""),
            "finishedAt": str(progress.get("finishedAt") or ""),
        }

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
                self._write_lifecycle_rows(self.custom_lifecycle_path, retained_custom)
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

    def _build_sweep_targets(
        self, all_ids_order: list[str]
    ) -> dict[str, tuple[str, str, Path, dict[str, Any]]]:
        """Resolve canonical sweep ids once from one lifecycle read.

        Workers used to copy and scan the whole (~40k-row) lifecycle map for
        every check because the 256-entry identity cache misses on every new
        sweep id. The commit path still reloads the latest lifecycle state and
        enforces staleness per batch, so this map is only the worker's capture
        of the target and job link.
        """

        needed = set(all_ids_order)
        targets: dict[str, tuple[str, str, Path, dict[str, Any]]] = {}
        if not needed:
            return targets
        state_path = self.lifecycle_path
        for lifecycle_key, entry in self._lifecycle_rows(state_path).items():
            if not isinstance(entry, dict):
                continue
            availability_id = str(entry.get("availabilityId") or "").strip()
            if not availability_id or availability_id not in needed or availability_id in targets:
                continue
            targets[availability_id] = (str(lifecycle_key), "canonical", state_path, entry)
        missing = needed - set(targets)
        if missing:
            manifest_raw = read_json(self.priority_manifest_path, {})
            manifest = manifest_raw if isinstance(manifest_raw, dict) else {}
            custom_candidates = [
                (str(row.get("availabilityId") or "").strip(), row)
                for row in (manifest.get("rows") or [])
                if isinstance(row, dict)
                and str(row.get("scope") or "") == "custom_saved"
                and str(row.get("availabilityId") or "").strip() in missing
            ]
            if custom_candidates:
                custom_state_path = self.custom_lifecycle_path
                custom_rows = self._lifecycle_rows(custom_state_path)
                for availability_id, row in custom_candidates:
                    if availability_id in targets:
                        continue
                    job_link = str(row.get("jobLink") or "").strip()
                    if not job_link:
                        continue
                    entry = dict(custom_rows.get(availability_id) or {})
                    entry.update(
                        {
                            "availabilityId": availability_id,
                            "availabilityStatus": str(
                                entry.get("availabilityStatus") or "available"
                            ),
                            "status": str(entry.get("status") or "active"),
                            "jobLink": job_link,
                            "source": "custom_saved",
                        }
                    )
                    targets[availability_id] = (
                        availability_id,
                        "custom_saved",
                        custom_state_path,
                        entry,
                    )
        return targets

    def _sweep_check_failed_result(
        self,
        availability_id: str,
        *,
        lifecycle_key: str = "",
        scope: str = "",
        state_path: Path | None = None,
        fallback_entry: dict[str, Any] | None = None,
        prepare_ms: float = 0.0,
    ) -> dict[str, Any]:
        entry = dict(fallback_entry or {})
        entry.setdefault("availabilityId", availability_id)
        return {
            "availabilityId": str(entry.get("availabilityId") or availability_id),
            "lifecycleKey": lifecycle_key,
            "scope": scope,
            "statePath": state_path or self.lifecycle_path,
            "fallbackEntry": entry,
            "evidence": {
                "kind": "check_failed",
                "confidence": "unknown",
                "checkedAt": now_iso(),
                "source": "direct_link",
            },
            "closesRow": False,
            "checkFailed": True,
            "prepareMs": prepare_ms,
        }

    def _check_sweep_row(self, row: dict[str, Any]) -> dict[str, Any] | None:
        availability_id = str(row.get("availabilityId") or "").strip()
        if not availability_id:
            return None
        prepare_started = time.perf_counter()
        try:
            target = row.get("target")
            if isinstance(target, tuple) and len(target) == 4:
                lifecycle_key, scope, state_path, target_entry = target
                entry = dict(target_entry)
            else:
                lifecycle_key, scope, state_path, entry = self._prepare_target(availability_id)
            prepare_ms = (time.perf_counter() - prepare_started) * 1000.0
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
            closes_row = False
            if self.enforce_direct:
                try:
                    previous_closed = (
                        str(entry.get("availabilityStatus") or "available").strip().lower()
                        == "unavailable"
                    )
                    next_entry = apply_direct_availability_evidence(entry, evidence)
                    next_closed = (
                        str(next_entry.get("availabilityStatus") or "available").strip().lower()
                        == "unavailable"
                    )
                    closes_row = next_closed and not previous_closed
                except Exception:
                    closes_row = (
                        str(evidence.get("kind") or "") == "direct_closed"
                        and str(evidence.get("confidence") or "") == "definitive"
                        and str(entry.get("availabilityStatus") or "available").strip().lower()
                        != "unavailable"
                    )
            return {
                "availabilityId": resolved_id,
                "lifecycleKey": lifecycle_key,
                "scope": scope,
                "statePath": state_path,
                "fallbackEntry": entry,
                "evidence": evidence,
                "closesRow": bool(closes_row),
                "checkFailed": str(evidence.get("kind") or "") == "check_failed",
                "prepareMs": prepare_ms,
            }
        except Exception as exc:  # A failed row must not stop the rest of the sweep.
            LOGGER.warning(
                "availability sweep check failed availabilityId=%s: %s", availability_id, exc
            )
            return self._sweep_check_failed_result(
                availability_id,
                prepare_ms=(time.perf_counter() - prepare_started) * 1000.0,
            )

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
    def _sweep_host_summary(rows: Any) -> dict[str, Any]:
        counts: dict[str, int] = {}
        for row in rows if isinstance(rows, list) else []:
            if not isinstance(row, dict):
                continue
            host = (urlsplit(str(row.get("jobLink") or "").strip()).hostname or "").lower()
            if host:
                counts[host] = counts.get(host, 0) + 1
        total = sum(counts.values())
        if not counts:
            return {"distinctHosts": 0, "topHost": "", "topHostCount": 0, "topHostShare": 0.0}
        top_host, top_count = max(counts.items(), key=lambda item: (item[1], item[0]))
        return {
            "distinctHosts": len(counts),
            "topHost": top_host,
            "topHostCount": top_count,
            "topHostShare": round(top_count / total, 4) if total else 0.0,
        }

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

    def _sweep_rate_window_counts(
        self, state: _SweepRunState, checked_count: int
    ) -> dict[str, Any]:
        now_mono = self._sweep_clock()
        elapsed = max(0.0, now_mono - state.rate_window_started_monotonic)
        if elapsed >= SWEEP_RATE_WINDOW_S and checked_count > state.rate_window_checked_at_start:
            state.rate_window_started_monotonic = now_mono
            state.rate_window_started_at = now_iso()
            state.rate_window_checked_at_start = checked_count
        if not state.rate_window_started_at:
            state.rate_window_started_at = now_iso()
        return {
            "windowStartedAt": state.rate_window_started_at,
            "windowCheckedCount": max(0, checked_count - state.rate_window_checked_at_start),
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
        for key in ("windowStartedAt", "windowCheckedCount"):
            if key in counts:
                progress_counts[key] = counts[key]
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
                parent_run_id=pipeline_run_id,
                parent_task_type="pipeline" if pipeline_run_id else "",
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
    def _mark_sweep_completed_ids(
        state: _SweepRunState, availability_ids: list[str], closed_delta: int
    ) -> None:
        for availability_id in availability_ids:
            if availability_id not in state.completed_set:
                state.completed_set.add(availability_id)
                state.completed.append(availability_id)
        state.closed_count += max(0, int(closed_delta or 0))

    @staticmethod
    def _mark_sweep_completed(state: _SweepRunState, closed_delta: int) -> None:
        JobAvailabilityService._mark_sweep_completed_ids(state, state.unflushed_ids, closed_delta)
        state.unflushed_ids = []
        state.unflushed_results = []

    def _fill_sweep_workers(
        self, state: _SweepRunState, *, pool: ThreadPoolExecutor, max_concurrent: int
    ) -> None:
        limit = max(1, min(state.concurrency_ceiling, int(max_concurrent)))
        while state.pending and len(state.active) < limit:
            availability_id = state.pending.pop(0)
            token: dict[str, Any] = {"availabilityId": availability_id}
            target = state.targets.get(availability_id)
            if target is not None:
                token["target"] = target
            future = pool.submit(self._check_sweep_row, token)
            state.active[future] = availability_id

    def _validator_timing_snapshot(self) -> dict[str, Any]:
        snapshot = getattr(self.validator, "timingSnapshot", None)
        if not callable(snapshot):
            return {}
        try:
            value = snapshot()
        except Exception:
            return {}
        return value if isinstance(value, dict) else {}

    @staticmethod
    def _failures_by_host_delta(
        start: dict[str, Any], end: dict[str, Any]
    ) -> dict[str, dict[str, int]]:
        start_raw = start.get("failuresByHost")
        end_raw = end.get("failuresByHost")
        start_map = start_raw if isinstance(start_raw, dict) else {}
        end_map = end_raw if isinstance(end_raw, dict) else {}
        delta: dict[str, dict[str, int]] = {}
        for host in sorted({str(key) for key in start_map} | {str(key) for key in end_map}):
            start_counts = start_map.get(host)
            end_counts = end_map.get(host)
            start_row = start_counts if isinstance(start_counts, dict) else {}
            end_row = end_counts if isinstance(end_counts, dict) else {}
            timeouts = max(
                0,
                int(end_row.get("timeoutCount") or 0) - int(start_row.get("timeoutCount") or 0),
            )
            errors = max(
                0,
                int(end_row.get("errorCount") or 0) - int(start_row.get("errorCount") or 0),
            )
            if timeouts or errors:
                delta[host] = {"timeoutCount": timeouts, "errorCount": errors}
        return delta

    def _sweep_health_snapshot(self) -> dict[str, Any]:
        if callable(self._sweep_health_probe):
            try:
                probe = self._sweep_health_probe()
            except Exception:
                return {}
            return probe if isinstance(probe, dict) else {}
        return _default_sweep_health_probe()

    def _sweep_window_metrics(
        self, state: _SweepRunState, *, elapsed: float, checks: int
    ) -> dict[str, Any]:
        timing = dict(self._validator_timing_snapshot())
        timing["checkFailedCount"] = int(state.check_failed_count)
        failures = 0
        for key in ("timeoutCount", "errorCount", "checkFailedCount"):
            failures += max(0, int(timing.get(key) or 0) - int(state.window_timing.get(key) or 0))
        failure_rate = failures / checks
        probe = self._sweep_health_snapshot()
        admin_p95_raw = probe.get("adminP95Ms")
        admin_p95 = float(admin_p95_raw) if isinstance(admin_p95_raw, (int, float)) else None
        admin_errors = int(probe.get("adminErrorCount") or 0)
        accept_stalls = int(probe.get("acceptStallCount") or 0)
        admin_samples = int(probe.get("adminSamples") or 0)
        cpu_override = probe.get("cpuFraction")
        if isinstance(cpu_override, (int, float)):
            cpu_fraction = float(cpu_override)
        else:
            cpu_fraction = max(0.0, (self._sweep_cpu_clock() - state.window_cpu_started) / elapsed)
        failure_reason = self._sweep_health_failure_reason(
            state,
            failure_rate=failure_rate,
            admin_p95=admin_p95,
            admin_errors=admin_errors,
            accept_stalls=accept_stalls,
            cpu_fraction=cpu_fraction,
        )
        return {
            "timing": timing,
            "failureRate": failure_rate,
            "adminP95Ms": admin_p95,
            "adminSamples": admin_samples,
            "acceptStalls": accept_stalls,
            "adminErrors": admin_errors,
            "cpuFraction": cpu_fraction,
            "failureReason": failure_reason,
        }

    @staticmethod
    def _sweep_health_failure_reason(
        state: _SweepRunState,
        *,
        failure_rate: float,
        admin_p95: float | None,
        admin_errors: int,
        accept_stalls: int,
        cpu_fraction: float,
    ) -> str:
        admin_degraded = (
            (admin_p95 is not None and admin_p95 > SWEEP_ADMIN_P95_LIMIT_MS)
            or accept_stalls > state.prev_accept_stalls
            or admin_errors > state.prev_admin_errors
        )
        if admin_degraded:
            return "adminHealth"
        if state.window_baseline_set and (
            failure_rate > state.baseline_failure_rate + SWEEP_FAILURE_RISE_LIMIT
        ):
            return "timeoutRate"
        if cpu_fraction >= SWEEP_CPU_LIMIT:
            return "cpu"
        return ""

    @staticmethod
    def _raise_sweep_concurrency_limit(state: _SweepRunState) -> bool:
        if state.concurrency_limit >= state.concurrency_ceiling:
            return False
        state.concurrency_limit = min(
            state.concurrency_ceiling,
            state.concurrency_limit + SWEEP_CONCURRENCY_STEP,
        )
        return True

    def _advance_sweep_concurrency_window(
        self,
        state: _SweepRunState,
        *,
        rate: float,
        failure_rate: float,
        failure_reason: str,
    ) -> tuple[bool, int]:
        previous_limit = state.concurrency_limit
        if failure_reason:
            state.concurrency_limit = max(
                SWEEP_CONCURRENCY_START,
                state.concurrency_limit - SWEEP_CONCURRENCY_STEP,
            )
            state.concurrency_limited_by = failure_reason
            state.concurrency_ceiling = state.concurrency_limit
            return True, previous_limit
        if not state.window_baseline_set:
            state.baseline_failure_rate = failure_rate
            state.window_baseline_set = True
            state.last_window_rate = rate
            return self._raise_sweep_concurrency_limit(state), previous_limit
        gain = rate / state.last_window_rate if state.last_window_rate > 0 else 0.0
        if gain < 1.0 + SWEEP_RAMP_MIN_GAIN:
            state.concurrency_limit = max(
                SWEEP_CONCURRENCY_START,
                state.concurrency_limit - SWEEP_CONCURRENCY_STEP,
            )
            state.concurrency_limited_by = "throughputPlateau"
            state.concurrency_ceiling = state.concurrency_limit
            return True, previous_limit
        state.last_window_rate = rate
        return self._raise_sweep_concurrency_limit(state), previous_limit

    def _maybe_adapt_sweep_concurrency(self, state: _SweepRunState) -> None:
        if not state.auto_concurrency or state.concurrency_limited_by:
            return
        now = self._sweep_clock()
        elapsed = max(0.0, now - state.window_started_monotonic)
        if elapsed < SWEEP_RAMP_WINDOW_S or state.window_checks < SWEEP_RAMP_MIN_CHECKS:
            return
        checks = max(1, state.window_checks)
        rate = checks / elapsed
        metrics = self._sweep_window_metrics(state, elapsed=elapsed, checks=checks)
        changed, previous_limit = self._advance_sweep_concurrency_window(
            state,
            rate=rate,
            failure_rate=float(metrics["failureRate"]),
            failure_reason=str(metrics["failureReason"]),
        )
        state.prev_accept_stalls = int(metrics["acceptStalls"])
        state.prev_admin_errors = int(metrics["adminErrors"])
        state.window_started_monotonic = now
        state.window_checks = 0
        state.window_cpu_started = self._sweep_cpu_clock()
        state.window_timing = dict(metrics["timing"])
        at_pool_ceiling = (
            not state.concurrency_limited_by
            and state.concurrency_limit >= state.concurrency_ceiling
        )
        if changed or state.concurrency_limited_by or at_pool_ceiling:
            self._log_sweep_event(
                "info",
                "availability_sweep_concurrency",
                concurrency=state.concurrency_limit,
                previousConcurrency=previous_limit,
                checksPerSec=round(rate, 3),
                windowChecks=checks,
                failureRate=round(float(metrics["failureRate"]), 4),
                timeoutRate=round(float(metrics["failureRate"]), 4),
                adminP95Ms=metrics["adminP95Ms"],
                adminSamples=metrics["adminSamples"],
                acceptStalls=metrics["acceptStalls"],
                cpuFraction=round(float(metrics["cpuFraction"]), 4),
                limitReason=state.concurrency_limited_by,
                poolCeilingReached=at_pool_ceiling,
            )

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
            state.window_checks += 1
            try:
                result = future.result()
            except Exception:
                LOGGER.exception(
                    "availability sweep worker failed availabilityId=%s",
                    availability_id,
                )
                result = None
            if result is None:
                result = self._sweep_check_failed_result(availability_id)
            state.unflushed_results.append(result)
            state.phase_totals["prepareMs"] = state.phase_totals.get("prepareMs", 0.0) + float(
                result.get("prepareMs") or 0.0
            )
            if result.get("checkFailed"):
                state.check_failed_count += 1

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
        now_mono = self._sweep_clock()
        if now_mono - last_heartbeat < SWEEP_PROGRESS_HEARTBEAT_INTERVAL_S:
            return last_heartbeat
        live_checked = min(planned_count, len(state.completed_set) + len(state.unflushed_ids))
        live_counts = self._sweep_counts(
            planned_count,
            live_checked,
            state.closed_count,
            planned_count - live_checked,
        )
        live_counts.update(self._sweep_rate_window_counts(state, live_checked))
        with self._sweep_lock:
            self._sweep_live_counts = dict(live_counts)
        self._update_sweep_activity(
            run_id,
            counts=live_counts,
            pipeline_run_id=pipeline_run_id,
            mode=mode,
        )
        return now_mono

    def _sweep_flush_decision(self, state: _SweepRunState) -> str:
        if not state.unflushed_ids:
            return ""
        if len(state.unflushed_ids) >= self._sweep_apply_batch_size:
            return "batch"
        if not state.active and not state.pending:
            return "pool_end"
        has_closure = any(bool(item.get("closesRow")) for item in state.unflushed_results)
        if state.commit_count <= 0:
            if has_closure:
                return "first_closure"
            first_rows = min(self._sweep_apply_batch_size, SWEEP_FIRST_COMMIT_ROWS)
            if len(state.unflushed_ids) >= first_rows:
                return "first_batch"
            return ""
        if has_closure:
            now = self._sweep_clock()
            since = (
                max(0.0, now - state.last_commit_monotonic)
                if state.last_commit_monotonic > 0
                else float("inf")
            )
            if since >= SWEEP_CLOSURE_COMMIT_MIN_INTERVAL_S:
                closure_rows = min(self._sweep_apply_batch_size, SWEEP_CLOSURE_COMMIT_ROWS)
                if (
                    len(state.unflushed_ids) >= closure_rows
                    or since >= SWEEP_CLOSURE_COMMIT_MAX_INTERVAL_S
                ):
                    return "closure"
        return ""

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
        counts.update(self._sweep_rate_window_counts(state, len(state.completed_set)))
        with self._sweep_lock:
            self._sweep_live_counts = dict(counts)
        self._update_sweep_activity(
            run_id,
            counts=counts,
            pipeline_run_id=pipeline_run_id,
            mode=mode,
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

    def _start_sweep_commit(
        self, state: _SweepRunState, trigger: str, *, data_quality_run_id: str = ""
    ) -> None:
        limit = max(1, int(self._sweep_apply_batch_size))
        state.commit_ids = list(state.unflushed_ids[:limit])
        batch_results = list(state.unflushed_results[:limit])
        state.unflushed_ids = state.unflushed_ids[limit:]
        state.unflushed_results = state.unflushed_results[limit:]
        state.commit_trigger = trigger
        state.commit_previous_checked = len(state.completed_set)
        state.commit_previous_monotonic = state.last_commit_monotonic or state.started_monotonic

        def run_commit() -> tuple[int, int, int, dict[str, float]] | None:
            timings: dict[str, float] = {}
            try:
                applied_count, closed_delta, deleted_rows = self._apply_checked_evidence_batch(
                    batch_results,
                    stop_on_finalize_pending=True,
                    timings=timings,
                    data_quality_run_id=data_quality_run_id,
                )
            except _SweepStopPending:
                raise
            return int(applied_count), int(closed_delta), int(deleted_rows), timings

        state.commit_future = state.commit_pool.submit(run_commit)

    def _finish_sweep_commit(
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
        future = state.commit_future
        if future is None or not future.done():
            return
        state.commit_future = None
        batch_ids = state.commit_ids
        trigger = state.commit_trigger
        previous_checked_count = state.commit_previous_checked
        previous_commit_monotonic = state.commit_previous_monotonic
        state.commit_ids = []
        state.commit_trigger = ""
        try:
            applied = future.result()
        except _SweepStopPending as exc:
            state.left_reason = str(exc) or "finalize_pending"
            return
        except Exception:
            LOGGER.exception("availability sweep batch apply failed")
            state.left_reason = "apply_failed"
            return
        if applied is None:
            return
        applied_count, closed_delta, deleted_rows, commit_timings = applied
        for key, value in commit_timings.items():
            state.phase_totals[key] = state.phase_totals.get(key, 0.0) + float(value)
        self._mark_sweep_completed_ids(state, batch_ids, closed_delta)
        now_mono = self._sweep_clock()
        interval_s = (
            max(0.001, now_mono - previous_commit_monotonic) if previous_commit_monotonic else 0.0
        )
        delta_checked = len(state.completed_set) - previous_checked_count
        rolling_rate = round(delta_checked / interval_s, 3) if interval_s > 0 else None
        state.commit_count += 1
        state.last_commit_monotonic = now_mono
        progress_started = time.perf_counter()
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
        progress_ms = (time.perf_counter() - progress_started) * 1000.0
        state.phase_totals["progressWriteMs"] = (
            state.phase_totals.get("progressWriteMs", 0.0) + progress_ms
        )
        validator_now = self._validator_timing_snapshot()
        self._log_sweep_event(
            "info",
            "availability_sweep_batch_committed",
            runId=run_id,
            trigger=trigger,
            rows=applied_count,
            closedDelta=closed_delta,
            deletedRows=deleted_rows,
            checkedCount=len(state.completed_set),
            closedCount=state.closed_count,
            leftCount=max(0, planned_count - len(state.completed_set)),
            concurrency=state.concurrency_limit,
            rollingChecksPerSec=rolling_rate,
            timeoutCount=int(validator_now.get("timeoutCount") or 0),
            errorCount=int(validator_now.get("errorCount") or 0),
            failuresByHost=dict(validator_now.get("failuresByHost") or {}),
            schedulerIdleMs=round(state.phase_totals.get("schedulerIdleMs", 0.0), 1),
            hostSummary=dict(state.host_summary),
            commitTotalMs=round(commit_timings.get("commitTotalMs", 0.0), 1),
            commitMs=round(commit_timings.get("commitMs", 0.0), 1),
            checkpointMs=round(commit_timings.get("checkpointMs", 0.0), 1),
            feedRewriteMs=round(commit_timings.get("feedRewriteMs", 0.0), 1),
            lifecycleWriteMs=round(commit_timings.get("lifecycleWriteMs", 0.0), 1),
            historyMs=round(commit_timings.get("historyMs", 0.0), 1),
            cleanupMs=round(commit_timings.get("cleanupMs", 0.0), 1),
            projectMs=round(commit_timings.get("projectMs", 0.0), 1),
            progressWriteMs=round(progress_ms, 1),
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
        if state.left_reason or state.commit_future is not None:
            return
        trigger = self._sweep_flush_decision(state)
        if not trigger:
            return
        self._start_sweep_commit(
            state,
            trigger,
            data_quality_run_id=f"{run_id}_commit_{state.commit_count + 1}",
        )

    def _sweep_loop(
        self,
        state: _SweepRunState,
        *,
        pool: ThreadPoolExecutor,
        run_id: str,
        all_ids_order: list[str],
        planned_count: int,
        started_at: str,
        wave_started_at: str,
        plan_created_at: str,
        pipeline_run_id: str,
        mode: str,
    ) -> None:
        last_heartbeat = self._sweep_clock()

        def finish_commit() -> None:
            self._finish_sweep_commit(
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

        while True:
            finish_commit()
            self._mark_sweep_stop(state)
            if state.left_reason:
                if not state.active and state.commit_future is None:
                    return
            else:
                self._fill_sweep_workers(state, pool=pool, max_concurrent=state.concurrency_limit)
                if (
                    not state.active
                    and not state.pending
                    and not state.unflushed_ids
                    and state.commit_future is None
                ):
                    return
            wait_started = time.perf_counter()
            if state.active:
                done = self._wait_sweep_futures(state)
            else:
                done = set()
                if state.commit_future is not None:
                    wait([state.commit_future], timeout=0.1, return_when=FIRST_COMPLETED)
            if not done:
                state.phase_totals["schedulerIdleMs"] = state.phase_totals.get(
                    "schedulerIdleMs", 0.0
                ) + max(0.0, (time.perf_counter() - wait_started) * 1000.0)
            self._collect_sweep_done(state, done)
            last_heartbeat = self._heartbeat_sweep_if_due(
                state,
                last_heartbeat=last_heartbeat,
                run_id=run_id,
                planned_count=planned_count,
                pipeline_run_id=pipeline_run_id,
                mode=mode,
            )
            finish_commit()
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
            if not state.left_reason:
                self._maybe_adapt_sweep_concurrency(state)

    def _flush_sweep_on_stop(self, state: _SweepRunState, *, run_id: str = "") -> None:
        blocked = {"finalize_pending", "apply_failed", "sweep_failed"}
        if not state.left_reason or not state.unflushed_ids or state.left_reason in blocked:
            return
        if read_finalize_pending(self.data_dir) is not None:
            state.left_reason = "finalize_pending"
            return
        commit_timings: dict[str, float] = {}
        try:
            _applied_count, closed_delta, _deleted_rows = self._apply_checked_evidence_batch(
                state.unflushed_results,
                stop_on_finalize_pending=True,
                timings=commit_timings,
                data_quality_run_id=f"{run_id}_flush" if run_id else "",
            )
        except _SweepStopPending as exc:
            state.left_reason = str(exc) or "finalize_pending"
            return
        except Exception:
            LOGGER.exception("availability sweep stop flush failed")
            state.left_reason = "apply_failed"
            return
        for key, value in commit_timings.items():
            state.phase_totals[key] = state.phase_totals.get(key, 0.0) + float(value)
        self._mark_sweep_completed(state, closed_delta)

    def _flush_sweep_exports(self) -> None:
        try:
            if not flush_scheduled_jobs_feed_export(self.data_dir):
                LOGGER.warning("availability sweep feed export flush timed out")
        except Exception:
            LOGGER.exception("availability sweep feed export flush failed")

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
        concurrency_ceiling: int,
        auto_concurrency: bool,
        host_summary: dict[str, Any] | None = None,
    ) -> None:
        started_perf = time.perf_counter()
        started_monotonic = self._sweep_clock()
        validator_start = self._validator_timing_snapshot()
        state = _SweepRunState(
            completed=list(completed_ids),
            completed_set=set(completed_ids),
            pending=[aid for aid in all_ids_order if aid not in set(completed_ids)],
            active={},
            unflushed_ids=[],
            unflushed_results=[],
            closed_count=closed_count,
        )
        state.concurrency_limit = max(1, int(max_concurrent))
        state.concurrency_ceiling = max(state.concurrency_limit, int(concurrency_ceiling))
        state.auto_concurrency = bool(auto_concurrency)
        state.started_monotonic = started_monotonic
        state.host_summary = dict(host_summary or {})
        state.commit_count = 1 if completed_ids else 0
        state.last_commit_monotonic = started_monotonic if completed_ids else 0.0
        state.window_started_monotonic = started_monotonic
        state.window_cpu_started = self._sweep_cpu_clock()
        state.rate_window_started_monotonic = started_monotonic
        state.rate_window_started_at = started_at or now_iso()
        state.rate_window_checked_at_start = len(completed_ids)
        initial_probe = self._sweep_health_snapshot()
        state.prev_accept_stalls = int(initial_probe.get("acceptStallCount") or 0)
        state.prev_admin_errors = int(initial_probe.get("adminErrorCount") or 0)
        build_started = time.perf_counter()
        try:
            state.targets = self._build_sweep_targets(all_ids_order)
        except Exception:
            LOGGER.exception("availability sweep target map build failed")
            state.targets = {}
        state.phase_totals["targetMapMs"] = (time.perf_counter() - build_started) * 1000.0
        pool = ThreadPoolExecutor(
            max_workers=state.concurrency_ceiling,
            thread_name_prefix="baluffo-availability-check",
        )
        commit_pool = ThreadPoolExecutor(
            max_workers=1,
            thread_name_prefix="baluffo-availability-commit",
        )
        state.commit_pool = commit_pool
        try:
            try:
                self._sweep_loop(
                    state,
                    pool=pool,
                    run_id=run_id,
                    all_ids_order=all_ids_order,
                    planned_count=planned_count,
                    started_at=started_at,
                    wave_started_at=wave_started_at,
                    plan_created_at=plan_created_at,
                    pipeline_run_id=pipeline_run_id,
                    mode=mode,
                )
                self._flush_sweep_on_stop(state, run_id=run_id)
            except Exception:
                LOGGER.exception("availability sweep failed")
                if not state.left_reason:
                    state.left_reason = "sweep_failed"
                for availability_id in list(state.active.values()):
                    if availability_id not in state.unflushed_ids:
                        state.unflushed_ids.append(availability_id)
        finally:
            pool.shutdown(wait=True, cancel_futures=False)
            commit_pool.shutdown(wait=True, cancel_futures=False)
        self._flush_sweep_exports()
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
        elapsed_ms = int(round((time.perf_counter() - started_perf) * 1000))
        validator_end = self._validator_timing_snapshot()

        def _vt(key: str) -> float:
            return max(
                0.0,
                float(validator_end.get(key) or 0.0) - float(validator_start.get(key) or 0.0),
            )

        new_checked = max(0, len(completed_set) - len(completed_ids))
        checks_per_sec = round(new_checked / max(0.001, elapsed_ms / 1000.0), 3)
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
            checksPerSec=checks_per_sec,
            concurrency=state.concurrency_limit,
            concurrencyCeiling=state.concurrency_ceiling,
            concurrencyLimitReason=state.concurrency_limited_by,
            commitCount=state.commit_count,
            targetMapMs=round(state.phase_totals.get("targetMapMs", 0.0), 1),
            prepareMs=round(state.phase_totals.get("prepareMs", 0.0), 1),
            checkpointMs=round(state.phase_totals.get("checkpointMs", 0.0), 1),
            commitMs=round(state.phase_totals.get("commitTotalMs", 0.0), 1),
            feedRewriteMs=round(state.phase_totals.get("feedRewriteMs", 0.0), 1),
            lifecycleWriteMs=round(state.phase_totals.get("lifecycleWriteMs", 0.0), 1),
            historyMs=round(state.phase_totals.get("historyMs", 0.0), 1),
            cleanupMs=round(state.phase_totals.get("cleanupMs", 0.0), 1),
            progressWriteMs=round(state.phase_totals.get("progressWriteMs", 0.0), 1),
            schedulerIdleMs=round(state.phase_totals.get("schedulerIdleMs", 0.0), 1),
            projectMs=round(state.phase_totals.get("projectMs", 0.0), 1),
            validatorChecks=int(_vt("checks")),
            dnsCalls=int(_vt("dnsCalls")),
            dnsMs=round(_vt("dnsMs"), 1),
            paceWaitMs=round(_vt("paceWaitMs"), 1),
            transportMs=round(_vt("transportMs"), 1),
            parseMs=round(_vt("parseMs"), 1),
            redirectHops=int(_vt("redirectHops")),
            timeoutCount=int(_vt("timeoutCount")),
            errorCount=int(_vt("errorCount")),
            failuresByHost=self._failures_by_host_delta(validator_start, validator_end),
            checkFailedCount=state.check_failed_count,
            hostSummary=dict(host_summary or {}),
        )
        with self._sweep_lock:
            self._sweep_live_counts = dict(counts)
            self._sweep_thread = None
            self._sweep_stop_event.clear()
            self._sweep_stop_reason = ""
        # A sweep that yields to a pending finalize must not republish the feed.
        # The fetch finalize writes the fresh JSON feed before the pipeline feed
        # projection runs; cleaning the still-published old SQLite generation
        # here would export those old rows over the fresh feed and discard the
        # fetch result. The pipeline post-publish cleanup owns that pass instead.
        if left_reason == "finalize_pending" or read_finalize_pending(self.data_dir) is not None:
            self._log_sweep_event(
                "info",
                "availability_sweep_non_game_cleanup_skipped",
                runId=run_id,
                reason="finalize_pending",
            )
        else:
            try:
                cleanup = self._run_non_game_feed_cleanup(trigger="availability_sweep")
                self._log_sweep_event(
                    "info" if cleanup.get("ok") else "warning",
                    "availability_sweep_non_game_cleanup",
                    runId=run_id,
                    mode=cleanup.get("mode") or mode,
                    rowCount=int(cleanup.get("rowCount") or 0),
                    safe=int(cleanup.get("safe") or 0),
                    doubtful=int(cleanup.get("doubtful") or 0),
                    gameDevHeld=int(cleanup.get("gameDevHeld") or 0),
                    removed=int(cleanup.get("removed") or 0),
                    leftovers=int(cleanup.get("leftovers") or 0),
                    error=str(cleanup.get("error") or ""),
                )
            except Exception:
                LOGGER.exception("availability sweep non-game cleanup failed")

    @staticmethod
    def _sweep_concurrency_settings(max_concurrent: int | None) -> tuple[int, int, bool]:
        if max_concurrent is None:
            return (
                min(SWEEP_CONCURRENCY_START, SWEEP_CONCURRENCY_CEILING),
                max(SWEEP_CONCURRENCY_START, SWEEP_CONCURRENCY_CEILING),
                True,
            )
        fixed = max(1, min(SWEEP_CONCURRENCY_CEILING, int(max_concurrent)))
        return fixed, fixed, False

    def _sweep_start_state(
        self,
        *,
        prior: dict[str, Any],
        plan_ids: list[str],
        plan_created_at: str,
        pipeline_run_id: str,
        plan_mode: str,
    ) -> dict[str, Any]:
        prior_state = str(prior.get("state") or "")
        prior_completed = self._sweep_ids(prior.get("completedIds"))
        prior_pending = self._sweep_ids(prior.get("pendingIds"))
        prior_plan_created_at = str(prior.get("planCreatedAt") or "")
        prior_ids = set(prior_completed) | set(prior_pending)
        matches_plan = (
            bool(plan_created_at)
            and prior_plan_created_at == plan_created_at
            and prior_ids == set(plan_ids)
        )
        resuming = (
            prior_state in {"in_progress", "stopped"}
            and bool(prior_completed or prior_pending)
            and matches_plan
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
            effective_plan_created_at = plan_created_at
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
        return {
            "resuming": resuming,
            "completed_ids": completed_ids,
            "pending_ids": pending_ids,
            "planned_count": planned_count,
            "checked_count": checked_count,
            "closed_count": closed_count,
            "wave_started_at": wave_started_at,
            "effective_plan_created_at": effective_plan_created_at,
            "effective_pipeline_run_id": effective_pipeline_run_id,
            "mode": mode,
        }

    def start_sweep_from_plan(
        self, *, max_concurrent: int | None = None, pipeline_run_id: str = ""
    ) -> dict[str, Any]:
        plan = read_json(self.data_dir / "jobs-availability-sweep-plan.json", {})
        plan_raw = plan if isinstance(plan, dict) else {}
        plan_rows = plan_raw.get("rows") or []
        plan_ids = self._sweep_ids(
            row.get("availabilityId") for row in plan_rows if isinstance(row, dict)
        )
        plan_created_at = str(plan_raw.get("createdAt") or "")
        plan_mode = str(plan_raw.get("mode") or ("enforced" if self.enforce_direct else "shadow"))
        host_summary = self._sweep_host_summary(plan_rows)
        start_concurrency, concurrency_ceiling, auto_concurrency = self._sweep_concurrency_settings(
            max_concurrent
        )
        prior = self._read_sweep_progress()
        start_state = self._sweep_start_state(
            prior=prior,
            plan_ids=plan_ids,
            plan_created_at=plan_created_at,
            pipeline_run_id=pipeline_run_id,
            plan_mode=plan_mode,
        )
        resuming = bool(start_state["resuming"])
        completed_ids = list(start_state["completed_ids"])
        pending_ids = list(start_state["pending_ids"])
        planned_count = int(start_state["planned_count"])
        checked_count = int(start_state["checked_count"])
        closed_count = int(start_state["closed_count"])
        wave_started_at = str(start_state["wave_started_at"])
        effective_plan_created_at = str(start_state["effective_plan_created_at"])
        effective_pipeline_run_id = str(start_state["effective_pipeline_run_id"])
        mode = str(start_state["mode"])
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
                concurrency=start_concurrency,
                autoConcurrency=auto_concurrency,
                hostSummary=host_summary,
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
                    "max_concurrent": start_concurrency,
                    "concurrency_ceiling": concurrency_ceiling,
                    "auto_concurrency": auto_concurrency,
                    "host_summary": host_summary,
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
        non_game_cleanup = self._run_non_game_feed_cleanup(trigger="pipeline_publish")
        completion_run_id = str((completion or {}).get("runId") or "")
        sweep = self.start_sweep_from_plan(pipeline_run_id=completion_run_id)
        return {
            "runId": completion_run_id,
            "projected": projected,
            "nonGameCleanup": non_game_cleanup,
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
            stamp = lifecycle_state_fingerprint(path)
            with self._checkpoint_cache_lock:
                if (
                    stamp is not None
                    and path == self._checkpoint_cache_path
                    and stamp == self._checkpoint_cache_stamp
                ):
                    by_id = {key: dict(row) for key, row in self._checkpoint_cache_rows.items()}
                else:
                    by_id = {}
            if not by_id:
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
            next_stamp = lifecycle_state_fingerprint(path)
            with self._checkpoint_cache_lock:
                self._checkpoint_cache_path = path
                self._checkpoint_cache_stamp = next_stamp
                self._checkpoint_cache_rows = by_id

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

        bridge_log = self._bridge_log if callable(self._bridge_log) else (lambda *a, **k: None)
        return JobsFeedContext(
            data_dir=self.data_dir,
            jobs_fetch_report=self.data_dir / "jobs-fetch-report.json",
            now_iso=now_iso,
            bridge_log=bridge_log,
            save_json_atomic=_save_json_atomic,
        )

    @staticmethod
    def _sweep_feed_deleted_rows(
        feed_reconciliation: tuple[JobsFeedContext, JobsFeedReconciliationSnapshot] | None,
    ) -> int:
        if feed_reconciliation is None:
            return 0
        return int(getattr(feed_reconciliation[1], "deleted_rows", 0) or 0)

    def _run_sweep_feed_data_quality_if_changed(
        self,
        feed_reconciliation: tuple[JobsFeedContext, JobsFeedReconciliationSnapshot] | None,
        *,
        data_quality_run_id: str,
    ) -> None:
        if feed_reconciliation is None:
            return
        snapshot = feed_reconciliation[1]
        if not bool(getattr(snapshot, "feed_changed", False)):
            return
        self._run_feed_data_quality_after_feed_change(
            source_run_id=data_quality_run_id or f"availability_sweep_{uuid.uuid4().hex[:12]}",
            source_task_type=AVAILABILITY_SWEEP_TASK_TYPE,
        )

    def _run_feed_data_quality_after_feed_change(
        self, *, source_run_id: str, source_task_type: str
    ) -> dict[str, Any] | None:
        """Refresh data quality and publish integrity after a row-changing publish."""
        from src.bridge.data_quality_service import DataQualityService

        def _save_json_atomic(path: Path, payload: Any) -> None:
            write_atomic_if_changed(
                path, json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
            )

        bridge_log = self._bridge_log if callable(self._bridge_log) else (lambda *_a, **_k: None)
        try:
            result = DataQualityService(
                feed_path=self.data_dir / "jobs-unified.json",
                lifecycle=self._task_lifecycle,
                now_iso=now_iso,
                bridge_log=bridge_log,
                timeout_s=FEED_CHANGE_DATA_QUALITY_TIMEOUT_S,
                save_json_atomic=_save_json_atomic,
            ).run(
                run_id=source_run_id,
                task_type=source_task_type,
                timeout_s=FEED_CHANGE_DATA_QUALITY_TIMEOUT_S,
            )
        except Exception as exc:
            self._log_sweep_event(
                "warning",
                "jobs_feed_publish_data_quality_failed",
                sourceRunId=source_run_id,
                sourceTaskType=source_task_type,
                error=str(exc),
            )
            return None
        integrity = result.get("feedPublishIntegrity")
        integrity_fields = integrity if isinstance(integrity, dict) else {}
        self._log_sweep_event(
            "info",
            "jobs_feed_publish_data_quality_completed",
            sourceRunId=source_run_id,
            sourceTaskType=source_task_type,
            status=str(result.get("status") or ""),
            totalRows=int(result.get("totalRows") or 0),
            activityRecorded=bool(result.get("activityRecorded")),
            generation=str(integrity_fields.get("generation") or ""),
            feedPublishIntegrityOk=bool(integrity_fields.get("ok")),
        )
        return result

    def _run_non_game_feed_cleanup(self, *, trigger: str) -> dict[str, Any]:
        """Run the dry run, then apply the shared non-game cleanup.

        The dry-run partition is reported first; the apply pass then drops only
        the safe rows from feed and SQLite together. Failures are returned, never
        raised, so a pipeline publish or sweep keeps going and retries next time.
        """
        from src.bridge.task_launch_jobs_feed import run_non_game_feed_cleanup

        try:
            context = self._jobs_feed_context()
            dry_run = run_non_game_feed_cleanup(context, dry_run=True, trigger=trigger)
            applied = run_non_game_feed_cleanup(context, dry_run=False, trigger=trigger)
        except Exception as exc:  # Cleanup must never fail a pipeline or sweep.
            LOGGER.exception("non-game feed cleanup failed trigger=%s", trigger)
            return {
                "ok": False,
                "trigger": trigger,
                "error": str(exc),
                "safe": 0,
                "doubtful": 0,
                "gameDevHeld": 0,
                "removed": 0,
                "leftovers": 0,
            }
        removed = int(applied.get("removed") or 0)
        result = {
            "ok": bool(applied.get("ok")),
            "trigger": trigger,
            "mode": applied.get("mode") or dry_run.get("mode") or "",
            "rowCount": int(dry_run.get("rowCount") or 0),
            "safe": int(dry_run.get("safe") or 0),
            "doubtful": int(dry_run.get("doubtful") or 0),
            "gameDevHeld": int(dry_run.get("gameDevHeld") or 0),
            "removed": removed,
            "kept": int(applied.get("kept") or 0),
            "leftovers": int(applied.get("leftovers") or 0),
            "dryRun": dry_run,
            "applied": applied,
            "error": str(applied.get("error") or ""),
        }
        if result["ok"] and removed > 0:
            cleanup_run_id = str(
                applied.get("runId") or f"non_game_cleanup_{uuid.uuid4().hex[:12]}"
            )
            self._run_feed_data_quality_after_feed_change(
                source_run_id=cleanup_run_id,
                source_task_type=NON_GAME_CLEANUP_TASK_TYPE,
            )
        return result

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
        snapshot = reconcile_jobs_feed_availability_batch(
            context, entries=entries, defer_export=True
        )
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
                self._commit_staged_lifecycle(
                    state_path=state_path,
                    rows=latest,
                    scope=scope,
                    availability_ids={str(next_entry.get("availabilityId") or "")} - {""},
                    feed_reconciliation=feed_reconciliation,
                    updated_at=completed_at,
                )
            except (OSError, RuntimeError, TypeError, ValueError):
                if feed_reconciliation is not None:
                    try:
                        flush_scheduled_jobs_feed_export(self.data_dir, timeout_s=10.0)
                    except Exception:
                        pass
                    rollback_jobs_feed_reconciliation(*feed_reconciliation)
                raise

        self._assert_feed_publish_integrity_after_commit(feed_reconciliation)
        # The lifecycle write is the authoritative commit. History is a derived
        # projection and used to be rebuilt and rewritten while the cross-process
        # feed lock was held; on a large runtime database that work could keep
        # fetch finalization waiting for the lock. Refresh it after the commit
        # and never turn a derived-history failure into a transition rollback.
        if scope == "canonical":
            self._refresh_batch_history(latest, completed_at, changed_entries=[next_entry])
        if (
            feed_reconciliation is not None
            and feed_reconciliation[0] is not None
            and str(getattr(feed_reconciliation[1], "mode", "")) == "sqlite"
        ):
            from src.bridge.task_launch_jobs_feed import cleanup_jobs_feed_generations

            cleanup_jobs_feed_generations(feed_reconciliation[0], keep_generations=2)
        return next_entry, True

    def _commit_staged_lifecycle(
        self,
        *,
        state_path: Path,
        rows: dict[str, dict[str, Any]],
        scope: str,
        availability_ids: set[str],
        feed_reconciliation: tuple[JobsFeedContext, JobsFeedReconciliationSnapshot] | None,
        updated_at: str,
    ) -> None:
        from src.jobs.availability_tombstones import read_availability_tombstones
        from src.jobs.lifecycle_removal_owner import sync_tombstones_with_lifecycle

        tombstone_path: Path | None = None
        tombstones: dict[str, dict[str, Any]] | None = None
        if scope == "canonical":
            tombstone_path = self.data_dir / "jobs-availability-tombstones.json"
            snapshot = feed_reconciliation[1] if feed_reconciliation is not None else None
            staged = getattr(snapshot, "tombstones", None)
            tombstones = (
                dict(staged)
                if isinstance(staged, dict)
                else read_availability_tombstones(tombstone_path)
            )
            tombstones = sync_tombstones_with_lifecycle(
                tombstones,
                lifecycle_rows=rows,
                availability_ids=availability_ids,
            )
        self._write_lifecycle_rows(
            state_path,
            rows,
            tombstones=tombstones,
            tombstone_path=tombstone_path,
            updated_at=updated_at,
        )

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
        previous_entries: dict[str, tuple[Path, str, dict[str, Any]]] | None = None,
    ) -> tuple[str, dict[str, Any], dict[str, Any], bool] | None:
        availability_id = str(item["availabilityId"])
        scope = str(item["scope"])
        if scope not in {"canonical", "custom_saved"}:
            return None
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
        applied_id = str(next_entry.get("availabilityId") or availability_id)
        if previous_entries is not None:
            previous_entries[applied_id] = (state_path, lifecycle_key, dict(current_entry))
        next_closed = (
            str(next_entry.get("availabilityStatus") or "available").strip().lower()
            == "unavailable"
        )
        newly_closed = next_closed and not previous_closed
        if scope == "canonical":
            canonical_entries[applied_id] = next_entry
        return applied_id, next_entry, evidence, newly_closed

    @staticmethod
    def _discard_skipped_sweep_entries(
        feed_reconciliation: tuple[JobsFeedContext, JobsFeedReconciliationSnapshot] | None,
        previous_entries: dict[str, tuple[Path, str, dict[str, Any]]],
        latest_by_path: dict[Path, dict[str, dict[str, Any]]],
        canonical_entries: dict[str, dict[str, Any]],
        applied_items: list[tuple[str, dict[str, Any], dict[str, Any], bool]],
    ) -> list[tuple[str, dict[str, Any], dict[str, Any], bool]]:
        if feed_reconciliation is None:
            return applied_items
        skipped = dict(getattr(feed_reconciliation[1], "skipped", {}) or {})
        if not skipped:
            return applied_items
        for availability_id in skipped:
            previous = previous_entries.get(availability_id)
            if previous is not None:
                state_path, lifecycle_key, prior_entry = previous
                latest_by_path[state_path][lifecycle_key] = prior_entry
            canonical_entries.pop(availability_id, None)
        return [item for item in applied_items if item[0] not in skipped]

    def _rollback_sweep_feed(
        self,
        feed_reconciliation: tuple[JobsFeedContext, JobsFeedReconciliationSnapshot] | None,
    ) -> None:
        if feed_reconciliation is None:
            return
        try:
            flush_scheduled_jobs_feed_export(self.data_dir, timeout_s=10.0)
        except Exception:
            pass
        rollback_jobs_feed_reconciliation(*feed_reconciliation)

    @staticmethod
    def _assert_feed_publish_integrity_after_commit(
        feed_reconciliation: tuple[JobsFeedContext, JobsFeedReconciliationSnapshot] | None,
    ) -> None:
        """Run the full publish check only after lifecycle and tombstones commit."""
        if feed_reconciliation is None:
            return
        context = feed_reconciliation[0]
        if context is None:
            return
        from src.bridge.task_launch_jobs_feed import _assert_jobs_feed_publish_integrity

        _assert_jobs_feed_publish_integrity(context, None)

    def _flush_sweep_feed_export(
        self,
        feed_reconciliation: tuple[JobsFeedContext, JobsFeedReconciliationSnapshot] | None,
        timings: dict[str, float] | None,
    ) -> None:
        if feed_reconciliation is None:
            return
        export_started = time.perf_counter()
        if not flush_scheduled_jobs_feed_export(self.data_dir):
            LOGGER.warning("availability sweep feed export flush timed out")
        if timings is not None:
            timings["feedExportFlushMs"] = (
                timings.get("feedExportFlushMs", 0.0)
                + (time.perf_counter() - export_started) * 1000.0
            )
        self._assert_feed_publish_integrity_after_commit(feed_reconciliation)

    def _commit_sweep_batch(
        self,
        results: list[dict[str, Any]],
        latest_by_path: dict[Path, dict[str, dict[str, Any]]],
        canonical_entries: dict[str, dict[str, Any]],
        dirty_paths: set[Path],
        *,
        timings: dict[str, float] | None = None,
    ) -> tuple[
        list[tuple[str, dict[str, Any], dict[str, Any], bool]],
        tuple[JobsFeedContext, JobsFeedReconciliationSnapshot] | None,
    ]:
        applied_items: list[tuple[str, dict[str, Any], dict[str, Any], bool]] = []
        previous_entries: dict[str, tuple[Path, str, dict[str, Any]]] = {}
        feed_reconciliation = None
        with jobs_feed_reconciliation_transaction(self.data_dir, operation="availability_commit"):
            for item in results:
                staged = self._stage_sweep_result(
                    item, latest_by_path, canonical_entries, previous_entries
                )
                if staged is None:
                    continue
                applied_items.append(staged)
                dirty_paths.add(item["statePath"])
            if canonical_entries:
                feed_started = time.perf_counter()
                feed_reconciliation = self._rewrite_feeds_batch(canonical_entries)
                if timings is not None:
                    timings["feedRewriteMs"] = (
                        timings.get("feedRewriteMs", 0.0)
                        + (time.perf_counter() - feed_started) * 1000.0
                    )
                applied_items = self._discard_skipped_sweep_entries(
                    feed_reconciliation,
                    previous_entries,
                    latest_by_path,
                    canonical_entries,
                    applied_items,
                )
            lifecycle_started = time.perf_counter()
            try:
                ordered_paths = sorted(
                    dirty_paths, key=lambda path: (path != self.lifecycle_path, str(path))
                )
                for state_path in ordered_paths:
                    scope = "canonical" if state_path == self.lifecycle_path else "custom_saved"
                    self._commit_staged_lifecycle(
                        state_path=state_path,
                        rows=latest_by_path[state_path],
                        scope=scope,
                        availability_ids=set(canonical_entries),
                        feed_reconciliation=feed_reconciliation,
                        updated_at=now_iso(),
                    )
            except (OSError, RuntimeError, TypeError, ValueError):
                self._rollback_sweep_feed(feed_reconciliation)
                raise
            if timings is not None:
                timings["lifecycleWriteMs"] = (
                    timings.get("lifecycleWriteMs", 0.0)
                    + (time.perf_counter() - lifecycle_started) * 1000.0
                )
        self._flush_sweep_feed_export(feed_reconciliation, timings)
        return applied_items, feed_reconciliation

    def _cached_history_payload(self) -> dict[str, Any] | None:
        stamp = lifecycle_state_fingerprint(self.history_path)
        if stamp is None:
            return None
        with self._history_cache_lock:
            if stamp == self._history_cache_stamp and self._history_cache_payload is not None:
                return self._history_cache_payload
        try:
            existing = read_json(self.history_path, None)
        except Exception:
            return None
        if not isinstance(existing, dict) or not isinstance(existing.get("rows"), list):
            return None
        with self._history_cache_lock:
            self._history_cache_stamp = stamp
            self._history_cache_payload = existing
        return existing

    def _store_history_cache(self, history: dict[str, Any]) -> None:
        stamp = lifecycle_state_fingerprint(self.history_path)
        with self._history_cache_lock:
            self._history_cache_stamp = stamp
            self._history_cache_payload = history

    def _refresh_batch_history(
        self,
        latest: dict[str, dict[str, Any]],
        completed_at: str,
        *,
        changed_entries: list[dict[str, Any]] | None = None,
    ) -> None:
        try:
            cached = self._cached_history_payload() if changed_entries is not None else None
            history: dict[str, Any] | None = None
            if cached is not None and changed_entries is not None:
                history_days = max(1, int(cached.get("historyDays") or 30))
                changed = {
                    str(entry.get("availabilityId") or ""): entry
                    for entry in changed_entries
                    if str(entry.get("availabilityId") or "")
                }
                now_dt = parse_datetime(completed_at)
                merged_rows: list[dict[str, Any]] = []
                for row in cached.get("rows") or []:
                    if not isinstance(row, dict):
                        continue
                    availability_id = str(row.get("availabilityId") or "")
                    if availability_id in changed:
                        continue
                    changed_at = str(
                        row.get("availabilityUnavailableAt")
                        or row.get("availabilityCheckedAt")
                        or ""
                    )
                    changed_dt = parse_datetime(changed_at)
                    if (
                        now_dt
                        and changed_dt
                        and (now_dt - changed_dt).total_seconds() > history_days * 86400
                    ):
                        continue
                    merged_rows.append(row)
                refreshed = build_availability_history_payload(
                    changed, finished_at=completed_at, history_days=history_days
                )
                merged_rows.extend(refreshed.get("rows") or [])
                merged_rows.sort(
                    key=lambda row: str(
                        row.get("availabilityUnavailableAt")
                        or row.get("availabilityCheckedAt")
                        or ""
                    ),
                    reverse=True,
                )
                history = {
                    "schemaVersion": refreshed.get("schemaVersion"),
                    "updatedAt": completed_at,
                    "historyDays": history_days,
                    "rows": merged_rows,
                }
            if history is None:
                history = build_availability_history_payload(latest, finished_at=completed_at)
            write_atomic_if_changed(
                self.history_path,
                json.dumps(history, ensure_ascii=False, separators=(",", ":")),
            )
            self._store_history_cache(history)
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
        self,
        results: list[dict[str, Any]],
        *,
        stop_on_finalize_pending: bool = False,
        timings: dict[str, float] | None = None,
        data_quality_run_id: str = "",
    ) -> tuple[int, int, int]:
        if not results:
            return 0, 0, 0
        completed_at = now_iso()
        checkpoint_items = [
            (
                str(item["fallbackEntry"].get("availabilityId") or item["availabilityId"]),
                item["evidence"],
                completed_at,
            )
            for item in results
        ]
        started_all = time.perf_counter()

        def _add_timing(key: str, started: float) -> None:
            if timings is not None:
                timings[key] = timings.get(key, 0.0) + (time.perf_counter() - started) * 1000.0

        try:
            with self._apply_lock:
                if stop_on_finalize_pending:
                    if read_finalize_pending(self.data_dir) is not None:
                        raise _SweepStopPending("finalize_pending")
                else:
                    self._wait_for_finalize_priority()
                checkpoint_started = time.perf_counter()
                self._record_direct_checkpoints(checkpoint_items)
                _add_timing("checkpointMs", checkpoint_started)
                if not self.enforce_direct:
                    self._record_shadow_results(checkpoint_items)
                    return 0, 0, 0
                latest_by_path: dict[Path, dict[str, dict[str, Any]]] = {}
                canonical_entries: dict[str, dict[str, Any]] = {}
                dirty_paths: set[Path] = set()
                commit_started = time.perf_counter()
                applied_items, feed_reconciliation = self._commit_sweep_batch(
                    results,
                    latest_by_path,
                    canonical_entries,
                    dirty_paths,
                    timings=timings,
                )
                _add_timing("commitMs", commit_started)
                if self.lifecycle_path in dirty_paths:
                    history_started = time.perf_counter()
                    self._refresh_batch_history(
                        latest_by_path.get(self.lifecycle_path) or {},
                        completed_at,
                        changed_entries=list(canonical_entries.values()),
                    )
                    _add_timing("historyMs", history_started)
                cleanup_started = time.perf_counter()
                self._cleanup_batch_feed(feed_reconciliation)
                _add_timing("cleanupMs", cleanup_started)
                project_started = time.perf_counter()
                for availability_id, next_entry, evidence, _newly_closed in applied_items:
                    self._project_saved(next_entry)
                    self._restore_profile_reports_for_live(availability_id, evidence)
                _add_timing("projectMs", project_started)
                closed_count = sum(1 for item in applied_items if item[3])
            self._run_sweep_feed_data_quality_if_changed(
                feed_reconciliation, data_quality_run_id=data_quality_run_id
            )
            return (
                len(applied_items),
                closed_count,
                self._sweep_feed_deleted_rows(feed_reconciliation),
            )
        finally:
            if timings is not None:
                timings["commitTotalMs"] = (
                    timings.get("commitTotalMs", 0.0) + (time.perf_counter() - started_all) * 1000.0
                )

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
