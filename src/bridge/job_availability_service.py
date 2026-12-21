"""Background direct-link availability checks for bridge routes."""

from __future__ import annotations

import json
import logging
import threading
import uuid
from collections.abc import Callable, Iterator
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import contextmanager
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
    ) -> None:
        self.data_dir = Path(data_dir)
        self.local_store_factory = local_store_factory
        self._validator = validator
        self.enforce_direct = bool(enforce_direct)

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
        self._sweep_wakeup = threading.Event()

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
            evidence = self.validator.check(str(entry.get("jobLink") or ""))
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

    def _run_sweep_batch(self, rows: list[dict[str, Any]], *, max_concurrent: int) -> None:
        pending = list(rows)
        results: list[dict[str, Any]] = []
        active: dict[Any, Any] = {}
        try:
            with ThreadPoolExecutor(
                max_workers=max_concurrent, thread_name_prefix="baluffo-availability-check"
            ) as pool:
                while pending or active:
                    if pending and read_finalize_pending(self.data_dir) is not None:
                        self._sweep_wakeup.wait(0.2)
                        self._sweep_wakeup.clear()
                        continue
                    while pending and len(active) < max_concurrent:
                        row = pending.pop(0)
                        active[pool.submit(self._check_sweep_row, row)] = row
                    if active:
                        done, _ = wait(active, timeout=0.1, return_when=FIRST_COMPLETED)
                        for future in done:
                            active.pop(future, None)
                            try:
                                result = future.result()
                            except Exception:
                                result = None
                            if result is not None:
                                results.append(result)
            if results:
                try:
                    self._apply_checked_evidence_batch(results)
                except Exception:
                    LOGGER.exception("availability sweep batch apply failed")
        finally:
            with self._sweep_lock:
                self._sweep_thread = None

    def start_sweep_from_plan(
        self, *, limit: int | None = None, max_concurrent: int = 4
    ) -> dict[str, Any]:
        plan = read_json(self.data_dir / "jobs-availability-sweep-plan.json", {})
        plan_raw = plan if isinstance(plan, dict) else {}
        rows = plan_raw.get("rows") or []
        safe_rows = [dict(row) for row in rows if isinstance(row, dict)]
        safe_limit = len(safe_rows) if limit is None else max(0, min(1000, int(limit)))
        if read_finalize_pending(self.data_dir) is not None:
            return {
                "planned": len(safe_rows),
                "started": 0,
                "queued": 0,
                "limit": safe_limit,
                "deferred": True,
                "reason": "finalize_pending",
            }
        selected = safe_rows[:safe_limit]
        concurrency = max(1, min(8, int(max_concurrent)))
        with self._sweep_lock:
            if self._sweep_thread is not None and self._sweep_thread.is_alive():
                return {
                    "planned": len(safe_rows),
                    "started": 0,
                    "queued": 0,
                    "limit": safe_limit,
                    "reused": True,
                }
            if selected:
                self._sweep_thread = threading.Thread(
                    target=self._run_sweep_batch,
                    args=(selected,),
                    kwargs={"max_concurrent": concurrency},
                    daemon=True,
                    name="baluffo-availability-sweep",
                )
                self._sweep_thread.start()
        return {
            "planned": len(safe_rows),
            "started": len(selected),
            "queued": 0,
            "limit": safe_limit,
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
        sweep = self.start_sweep_from_plan()
        return {
            "runId": str((completion or {}).get("runId") or ""),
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
        safe_rows = [dict(row) for row in rows if isinstance(row, dict)]
        for availability_id, evidence, completed_at in entries:
            safe_rows.append(
                {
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
            )
        write_atomic_if_changed(
            path,
            json.dumps(
                {
                    "schemaVersion": 1,
                    "updatedAt": entries[-1][2],
                    "rows": safe_rows[-500:],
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
            )[:20_000]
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

    def _rewrite_feeds(
        self, availability_id: str, entry: dict[str, Any]
    ) -> tuple[JobsFeedContext, JobsFeedReconciliationSnapshot]:
        from src.bridge.task_launch_jobs_feed import (
            JobsFeedContext,
            JobsFeedReconciliationSnapshot,
        )

        def _save_json_atomic(path: Path, payload: Any) -> None:
            write_atomic_if_changed(
                path, json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
            )

        context = JobsFeedContext(
            data_dir=self.data_dir,
            jobs_fetch_report=self.data_dir / "jobs-fetch-report.json",
            now_iso=now_iso,
            bridge_log=lambda *_args, **_kwargs: None,
            save_json_atomic=_save_json_atomic,
        )
        snapshot = reconcile_jobs_feed_availability(
            context, availability_id=availability_id, entry=entry
        )
        if not isinstance(snapshot, JobsFeedReconciliationSnapshot):
            raise RuntimeError("jobs feed availability reconciliation failed")
        return context, snapshot

    def _rewrite_feeds_batch(
        self, entries: dict[str, dict[str, Any]]
    ) -> tuple[JobsFeedContext, JobsFeedReconciliationSnapshot]:
        from src.bridge.task_launch_jobs_feed import (
            JobsFeedContext,
            JobsFeedReconciliationSnapshot,
            reconcile_jobs_feed_availability_batch,
        )

        def _save_json_atomic(path: Path, payload: Any) -> None:
            write_atomic_if_changed(
                path, json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
            )

        context = JobsFeedContext(
            data_dir=self.data_dir,
            jobs_fetch_report=self.data_dir / "jobs-fetch-report.json",
            now_iso=now_iso,
            bridge_log=lambda *_args, **_kwargs: None,
            save_json_atomic=_save_json_atomic,
        )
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
    ) -> tuple[str, dict[str, Any], dict[str, Any]] | None:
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
        next_entry = apply_direct_availability_evidence(current_entry, evidence)
        latest[lifecycle_key] = next_entry
        applied_id = str(next_entry.get("availabilityId") or availability_id)
        if scope == "canonical":
            canonical_entries[applied_id] = next_entry
        return applied_id, next_entry, evidence

    def _commit_sweep_batch(
        self,
        results: list[dict[str, Any]],
        latest_by_path: dict[Path, dict[str, dict[str, Any]]],
        canonical_entries: dict[str, dict[str, Any]],
        dirty_paths: set[Path],
    ) -> tuple[
        list[tuple[str, dict[str, Any], dict[str, Any]]],
        tuple[JobsFeedContext, JobsFeedReconciliationSnapshot] | None,
    ]:
        applied_items: list[tuple[str, dict[str, Any], dict[str, Any]]] = []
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

    def _apply_checked_evidence_batch(self, results: list[dict[str, Any]]) -> int:
        if not results:
            return 0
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
            self._wait_for_finalize_priority()
            self._record_direct_checkpoints(checkpoint_items)
            if not self.enforce_direct:
                self._record_shadow_results(checkpoint_items)
                return 0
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
            for availability_id, next_entry, evidence in applied_items:
                self._project_saved(next_entry)
                self._restore_profile_reports_for_live(availability_id, evidence)
            return len(applied_items)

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
        self._sweep_wakeup.set()
