"""Run the post-publish jobs data-quality check and record it in Operations.

The service reads the published feed on a bounded daemon thread, writes the
latest result to the sidecar read by the Ops API, and records one Operations
activity row per source pipeline/fetch run. Check failures and timeouts become
failed results and failed activity rows instead of disappearing silently.
"""

from __future__ import annotations

import inspect
import json
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from src.jobs.data_quality_check import (
    DATA_QUALITY_ISSUE_KEYS,
    DATA_QUALITY_LATEST_FILENAME,
    DATA_QUALITY_MAX_EXAMPLES,
    DATA_QUALITY_SCHEMA_VERSION,
    DATA_QUALITY_THRESHOLDS,
    check_published_jobs_feed,
    failed_data_quality_result,
    partial_data_quality_result,
)
from src.jobs.text_utils import clean_text
from src.shared.utils import coerce_non_negative_int

TASK_TYPE = "data_quality"
DATA_QUALITY_CHECK_TIMEOUT_S = 120.0
_EXPECTED_ERRORS = (OSError, RuntimeError, TypeError, ValueError)
_EXISTING_ROW_STATUSES = frozenset({"succeeded", "failed", "canceled", "orphaned"})
_RUN_LOCK = threading.Lock()


def data_quality_activity_run_id(source_run_id: str) -> str:
    cleaned = clean_text(source_run_id)
    return f"data_quality_{cleaned}" if cleaned else "data_quality_unspecified"


def _safe_float(value: Any) -> float:
    try:
        return round(float(value or 0.0), 2)
    except (TypeError, ValueError, OverflowError):
        return 0.0


def _normalize_examples(value: Any) -> dict[str, list[dict[str, str]]]:
    raw = value if isinstance(value, dict) else {}
    normalized: dict[str, list[dict[str, str]]] = {}
    for key in DATA_QUALITY_ISSUE_KEYS:
        items = raw.get(key)
        normalized[key] = [
            {
                "title": clean_text(item.get("title")),
                "company": clean_text(item.get("company")),
                "value": clean_text(item.get("value")),
            }
            for item in (items if isinstance(items, list) else [])[:DATA_QUALITY_MAX_EXAMPLES]
            if isinstance(item, dict)
        ]
    return normalized


def _default_save_json_atomic(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f"{path.name}.tmp")
    tmp_path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
    tmp_path.replace(path)


class DataQualityService:
    """Own the published-feed check, latest sidecar, and activity recording."""

    def __init__(
        self,
        *,
        feed_path: Path | str,
        lifecycle: Any = None,
        now_iso: Callable[[], str],
        bridge_log: Callable[..., None] | None = None,
        timeout_s: float = DATA_QUALITY_CHECK_TIMEOUT_S,
        save_json_atomic: Callable[[Path, Any], None] | None = None,
        latest_result_path: Path | str | None = None,
        check_fn: Callable[..., dict[str, Any]] | None = None,
    ) -> None:
        self._feed_path = Path(feed_path)
        self._latest_result_path = (
            Path(latest_result_path)
            if latest_result_path is not None
            else self._feed_path.with_name(DATA_QUALITY_LATEST_FILENAME)
        )
        self._lifecycle = lifecycle
        self._now_iso = now_iso
        self._bridge_log = bridge_log
        self._timeout_s = max(0.01, float(timeout_s))
        self._save_json_atomic = save_json_atomic or _default_save_json_atomic
        self._check_fn = check_fn or check_published_jobs_feed

    def _log(self, level: str, event: str, **fields: Any) -> None:
        if not callable(self._bridge_log):
            return
        try:
            self._bridge_log(level, event, **fields)
        except _EXPECTED_ERRORS:
            return

    def _existing_result(
        self,
        summary: Any,
        *,
        source_run_id: str,
        source_task_type: str,
    ) -> dict[str, Any]:
        raw = summary if isinstance(summary, dict) else {}
        raw_counts_value = raw.get("counts")
        raw_counts: dict[str, Any] = raw_counts_value if isinstance(raw_counts_value, dict) else {}
        raw_percentages_value = raw.get("percentages")
        raw_percentages: dict[str, Any] = (
            raw_percentages_value if isinstance(raw_percentages_value, dict) else {}
        )
        thresholds = dict(DATA_QUALITY_THRESHOLDS)
        raw_thresholds = raw.get("thresholds")
        if isinstance(raw_thresholds, dict):
            for key, value in raw_thresholds.items():
                if isinstance(value, (int, float)) and not isinstance(value, bool):
                    thresholds[str(key)] = value
        return {
            "schemaVersion": DATA_QUALITY_SCHEMA_VERSION,
            "status": clean_text(raw.get("status")).lower() or "failed",
            "statusReason": clean_text(raw.get("statusReason")),
            "checkedAt": clean_text(raw.get("checkedAt")),
            "runId": clean_text(raw.get("sourceRunId")) or source_run_id,
            "sourceTaskType": clean_text(raw.get("sourceTaskType")) or source_task_type,
            "totalRows": coerce_non_negative_int(raw.get("totalRows")),
            "emptyFeed": bool(raw.get("emptyFeed")),
            "counts": {
                key: coerce_non_negative_int(raw_counts.get(key)) for key in DATA_QUALITY_ISSUE_KEYS
            },
            "percentages": {
                key: _safe_float(raw_percentages.get(key)) for key in DATA_QUALITY_ISSUE_KEYS
            },
            "examples": _normalize_examples(raw.get("examples")),
            "thresholds": thresholds,
            "errorCode": clean_text(raw.get("errorCode")),
            "error": clean_text(raw.get("error")),
            "partial": bool(raw.get("partial")),
            "durationMs": coerce_non_negative_int(raw.get("durationMs")),
            "activityRecorded": False,
            "deduplicated": True,
        }

    def _existing_summary(
        self,
        activity_run_id: str,
        *,
        source_run_id: str,
        source_task_type: str,
    ) -> dict[str, Any] | None:
        if self._lifecycle is None:
            return None
        rows_fn = getattr(self._lifecycle, "rows", None)
        if not callable(rows_fn):
            return None
        try:
            rows = rows_fn()
        except Exception:
            return None
        for row in rows or []:
            if not isinstance(row, dict):
                continue
            task_type = clean_text(row.get("taskType") or row.get("type")).lower()
            run_id = clean_text(row.get("runId") or row.get("id"))
            status = clean_text(row.get("status") or row.get("lifecycleStatus")).lower()
            if task_type != TASK_TYPE or run_id != activity_run_id:
                continue
            if status not in _EXISTING_ROW_STATUSES:
                continue
            return self._existing_result(
                row.get("summary"),
                source_run_id=source_run_id,
                source_task_type=source_task_type,
            )
        return None

    def _start_activity(
        self,
        *,
        activity_run_id: str,
        source_run_id: str,
        source_task_type: str,
        started_at: str,
    ) -> bool:
        if self._lifecycle is None:
            return False
        start_fn = getattr(self._lifecycle, "start_run", None)
        if not callable(start_fn):
            return False
        summary = {
            "stage": "data_quality",
            "status": "running",
            "statusReason": "data quality check is running",
            "sourceRunId": source_run_id,
            "sourceTaskType": source_task_type,
            "totalRows": 0,
            "emptyFeed": False,
            "counts": {key: 0 for key in DATA_QUALITY_ISSUE_KEYS},
            "percentages": {key: 0.0 for key in DATA_QUALITY_ISSUE_KEYS},
            "examples": {key: [] for key in DATA_QUALITY_ISSUE_KEYS},
            "thresholds": dict(DATA_QUALITY_THRESHOLDS),
            "errorCode": "",
            "error": "",
            "checkedAt": started_at,
        }
        progress = {
            "active": True,
            "phaseKey": "checking",
            "phaseLabel": "Checking data quality",
            "mode": "indeterminate",
            "updatedAt": started_at,
        }
        try:
            start_fn(
                run_id=activity_run_id,
                task_type=TASK_TYPE,
                started_at=started_at,
                stage="data_quality",
                owner_kind="bridge_thread",
                progress=progress,
                summary=summary,
                hold_compaction=False,
            )
            return True
        except Exception as exc:
            self._log(
                "warning",
                "data_quality_activity_start_failed",
                runId=activity_run_id,
                sourceRunId=source_run_id,
                error=str(exc),
            )
            return False

    def _activity_summary(
        self,
        result: dict[str, Any],
        *,
        source_run_id: str,
        source_task_type: str,
        duration_ms: int,
    ) -> dict[str, Any]:
        return {
            "stage": "data_quality",
            "status": clean_text(result.get("status")),
            "statusReason": clean_text(result.get("statusReason")),
            "sourceRunId": source_run_id,
            "sourceTaskType": source_task_type,
            "totalRows": int(result.get("totalRows") or 0),
            "emptyFeed": bool(result.get("emptyFeed")),
            "counts": dict(result.get("counts") or {}),
            "percentages": dict(result.get("percentages") or {}),
            "examples": _normalize_examples(result.get("examples")),
            "thresholds": dict(result.get("thresholds") or DATA_QUALITY_THRESHOLDS),
            "errorCode": clean_text(result.get("errorCode")),
            "error": clean_text(result.get("error")),
            "partial": bool(result.get("partial")),
            "checkedAt": clean_text(result.get("checkedAt")),
            "durationMs": duration_ms,
        }

    def _record_activity(
        self,
        *,
        activity_run_id: str,
        source_run_id: str,
        source_task_type: str,
        result: dict[str, Any],
        duration_ms: int,
        finished_at: str,
    ) -> bool:
        if self._lifecycle is None:
            return False
        status = clean_text(result.get("status")).lower()
        failed_activity = status in {"bad", "failed"}
        error_code = clean_text(result.get("errorCode"))
        if status == "clean":
            terminal_reason = "completed"
        elif status == "warnings":
            terminal_reason = "completed_with_warnings"
        elif status == "bad":
            terminal_reason = "data_quality_bad"
        else:
            terminal_reason = error_code or "data_quality_failed"
        phase_key = (
            "timeout"
            if error_code == "check_timeout"
            else ("failed" if failed_activity else "completed")
        )
        phase_label = (
            "Data quality check timed out with partial counts"
            if error_code == "check_timeout"
            else {
                "clean": "Data quality check clean",
                "warnings": "Data quality check completed with warnings",
                "bad": "Data quality check found bad data",
                "failed": "Data quality check failed",
            }.get(status, "Data quality check completed")
        )
        summary = self._activity_summary(
            result,
            source_run_id=source_run_id,
            source_task_type=source_task_type,
            duration_ms=duration_ms,
        )
        progress = {
            "active": False,
            "phaseKey": phase_key,
            "phaseLabel": phase_label,
            "mode": "indeterminate",
            "counts": {
                **dict(result.get("counts") or {}),
                "totalRows": int(result.get("totalRows") or 0),
            },
            "updatedAt": finished_at,
        }
        end_fn = getattr(self._lifecycle, "fail_run" if failed_activity else "finish_run", None)
        if not callable(end_fn):
            return False
        try:
            end_fn(
                activity_run_id,
                TASK_TYPE,
                finished_at=finished_at,
                terminal_reason=terminal_reason,
                summary=summary,
                progress=progress,
            )
            return True
        except Exception as exc:
            self._log(
                "warning",
                "data_quality_activity_write_failed",
                runId=activity_run_id,
                sourceRunId=source_run_id,
                error=str(exc),
            )
            return False

    def _check_accepts_progress(self) -> bool:
        try:
            parameters = inspect.signature(self._check_fn).parameters.values()
        except (TypeError, ValueError):
            return False
        return any(
            parameter.name == "progress" or parameter.kind is inspect.Parameter.VAR_KEYWORD
            for parameter in parameters
        )

    def _run_check(
        self,
        *,
        checked_at: str,
        source_run_id: str,
        source_task_type: str,
        timeout_s: float,
    ) -> dict[str, Any]:
        done = threading.Event()
        holder: dict[str, Any] = {}
        progress_lock = threading.Lock()
        progress_state: dict[str, Any] = {"processedRows": 0, "counts": {}}

        def on_progress(processed_rows: int, counts: dict[str, int]) -> None:
            with progress_lock:
                progress_state["processedRows"] = max(0, int(processed_rows))
                progress_state["counts"] = dict(counts)

        def worker() -> None:
            try:
                kwargs: dict[str, Any] = {
                    "checked_at": checked_at,
                    "run_id": source_run_id,
                    "source_task_type": source_task_type,
                }
                if self._check_accepts_progress():
                    kwargs["progress"] = on_progress
                holder["result"] = self._check_fn(self._feed_path, **kwargs)
            except Exception as exc:  # A check crash must surface as a failed result.
                holder["error"] = exc
            finally:
                done.set()

        thread = threading.Thread(
            target=worker,
            name=f"data-quality-check-{source_run_id or 'run'}",
            daemon=True,
        )
        thread.start()
        if not done.wait(timeout_s):
            with progress_lock:
                processed_rows = int(progress_state.get("processedRows") or 0)
                counts = dict(progress_state.get("counts") or {})
            return partial_data_quality_result(
                checked_at=checked_at,
                run_id=source_run_id,
                source_task_type=source_task_type,
                counts=counts,
                processed_rows=processed_rows,
                timeout_s=timeout_s,
            )
        error = holder.get("error")
        if error is not None:
            return failed_data_quality_result(
                checked_at=checked_at,
                run_id=source_run_id,
                source_task_type=source_task_type,
                error_code="check_exception",
                error=str(error) or type(error).__name__,
            )
        result = holder.get("result")
        if not isinstance(result, dict):
            return failed_data_quality_result(
                checked_at=checked_at,
                run_id=source_run_id,
                source_task_type=source_task_type,
                error_code="check_exception",
                error="data quality check returned no result",
            )
        return dict(result)

    def _attach_feed_publish_integrity(self, result: dict[str, Any], *, source_run_id: str) -> None:
        from src.jobs.feed_publish_integrity import (
            FEED_PUBLISH_MISMATCH_CODE,
            FEED_PUBLISH_MISMATCH_EVENT,
            check_jobs_feed_publish_integrity,
        )

        integrity = check_jobs_feed_publish_integrity(
            data_dir=self._feed_path.parent,
            feed_path=self._feed_path,
        )
        result["feedPublishIntegrity"] = integrity.summary()
        if not integrity.mismatch:
            return
        self._log(
            "warning",
            FEED_PUBLISH_MISMATCH_EVENT,
            runId=source_run_id,
            **integrity.details(),
        )
        status = clean_text(result.get("status")).lower()
        if status not in {"clean", "warnings"}:
            return
        reason = integrity.message()
        existing_reason = clean_text(result.get("statusReason"))
        if reason and reason not in existing_reason:
            result["statusReason"] = f"{existing_reason}; {reason}" if existing_reason else reason
        if status == "clean":
            result["status"] = "warnings"
        if not clean_text(result.get("errorCode")):
            result["errorCode"] = FEED_PUBLISH_MISMATCH_CODE

    def _write_latest(self, payload: dict[str, Any]) -> bool:
        try:
            self._save_json_atomic(self._latest_result_path, payload)
            return True
        except Exception as exc:  # A derived sidecar must not fail the completed run.
            self._log(
                "warning",
                "data_quality_latest_write_failed",
                path=str(self._latest_result_path),
                error=str(exc),
            )
            return False

    def run(
        self,
        *,
        run_id: str = "",
        task_type: str = "pipeline",
        timeout_s: float | None = None,
    ) -> dict[str, Any]:
        # Serialize runs so an older check cannot overwrite the latest sidecar
        # after a newer publish's check has already written it.
        with _RUN_LOCK:
            return self._run_serialized(run_id=run_id, task_type=task_type, timeout_s=timeout_s)

    def _run_serialized(
        self,
        *,
        run_id: str = "",
        task_type: str = "pipeline",
        timeout_s: float | None = None,
    ) -> dict[str, Any]:
        source_run_id = clean_text(run_id)
        source_task_type = clean_text(task_type).lower() or "pipeline"
        activity_run_id = data_quality_activity_run_id(source_run_id)
        existing = self._existing_summary(
            activity_run_id, source_run_id=source_run_id, source_task_type=source_task_type
        )
        if existing is not None:
            return existing

        started_monotonic = time.monotonic()
        started_at = str(self._now_iso() or "")
        activity_started = self._start_activity(
            activity_run_id=activity_run_id,
            source_run_id=source_run_id,
            source_task_type=source_task_type,
            started_at=started_at,
        )
        resolved_timeout = max(0.01, float(self._timeout_s if timeout_s is None else timeout_s))
        result = self._run_check(
            checked_at=started_at,
            source_run_id=source_run_id,
            source_task_type=source_task_type,
            timeout_s=resolved_timeout,
        )
        duration_ms = max(0, int(round((time.monotonic() - started_monotonic) * 1000)))
        result["checkedAt"] = clean_text(result.get("checkedAt")) or started_at
        result["runId"] = clean_text(result.get("runId")) or source_run_id
        result["sourceTaskType"] = clean_text(result.get("sourceTaskType")) or source_task_type
        result["durationMs"] = duration_ms
        self._attach_feed_publish_integrity(result, source_run_id=source_run_id)
        finished_at = str(self._now_iso() or started_at)
        activity_recorded = False
        if activity_started:
            activity_recorded = self._record_activity(
                activity_run_id=activity_run_id,
                source_run_id=source_run_id,
                source_task_type=source_task_type,
                result=result,
                duration_ms=duration_ms,
                finished_at=finished_at,
            )
        result["activityRecorded"] = activity_recorded
        self._write_latest(result)
        return result


__all__ = [
    "DATA_QUALITY_CHECK_TIMEOUT_S",
    "TASK_TYPE",
    "DataQualityService",
    "data_quality_activity_run_id",
]
