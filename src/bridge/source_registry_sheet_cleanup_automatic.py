"""Run the sheet cleanup once at bridge startup and record it in activity.

The admin route stays the manual trigger. This startup path uses the shared
cleanup core with expected counts read from the live rows, makes one bounded
attempt, and never lets an error escape into the startup chain. It records one
Operations Activity row when rows changed, and one failed row when the attempt
fails or times out so the failure is visible in Operations. A no-op or a skipped
non-JSON authority writes nothing.
"""

from __future__ import annotations

import threading
import time
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from src.bridge.report_normalizer import safe_int
from src.bridge.source_registry_sheet_cleanup import cleanup_sheet_metadata_automatic

TASK_TYPE = "registry_sheet_cleanup"
AUTONOMOUS_CLEANUP_TIMEOUT_S = 15.0
AUTONOMOUS_CLEANUP_LOCK_TIMEOUT_S = 10.0
_COUNT_KEYS = (
    "activeSheetRows",
    "pendingSheetRows",
    "changedRows",
    "duplicateUrlFixesSkipped",
    "unresolvedUrlFixesSkipped",
)


def _now_iso() -> str:
    return datetime.now(UTC).isoformat()


def _safe_int(value: Any) -> int:
    return safe_int(value, 0, 0, 1_000_000_000)


def _counts_summary(receipt: dict[str, Any]) -> dict[str, int]:
    sheet_rows = receipt.get("sheetRows")
    rows = sheet_rows if isinstance(sheet_rows, dict) else {}
    skipped = receipt.get("skippedCounts")
    skip_map = skipped if isinstance(skipped, dict) else {}
    return {
        "activeSheetRows": _safe_int(rows.get("active")),
        "pendingSheetRows": _safe_int(rows.get("pending")),
        "changedRows": _safe_int(receipt.get("changedCount")),
        "duplicateUrlFixesSkipped": _safe_int(skip_map.get("duplicateUrlFix")),
        "unresolvedUrlFixesSkipped": _safe_int(skip_map.get("unresolvedUrlFix")),
    }


def _payload(
    *,
    ok: bool,
    status: str,
    counts: dict[str, int],
    backup_path: str = "",
    activity_recorded: bool = False,
    error_code: str = "",
    error: str = "",
) -> dict[str, Any]:
    return {
        "ok": ok,
        "status": status,
        "changed": status == "applied",
        **counts,
        "changedCount": counts.get("changedRows", 0),
        "backupPath": backup_path,
        "activityRecorded": activity_recorded,
        "errorCode": error_code,
        "error": error,
    }


def _empty_counts() -> dict[str, int]:
    return {key: 0 for key in _COUNT_KEYS}


def _failure_payload(
    error_code: str,
    error: str,
    *,
    status: str = "failed",
    backup_path: str = "",
    activity_recorded: bool = False,
) -> dict[str, Any]:
    return _payload(
        ok=False,
        status=status,
        counts=_empty_counts(),
        backup_path=backup_path,
        activity_recorded=activity_recorded,
        error_code=error_code,
        error=error,
    )


def _new_run_id() -> str:
    return f"sheet_cleanup_{uuid.uuid4().hex[:12]}"


def _record_activity(
    lifecycle: Any,
    *,
    counts: dict[str, int],
    backup_path: str,
    started_at: str,
    finished_at: str,
    failed: bool = False,
    error_code: str = "",
    error: str = "",
    run_id: str = "",
) -> bool:
    if lifecycle is None:
        return False
    run_id = run_id or _new_run_id()
    summary = {
        "stage": "sheet_cleanup",
        **counts,
        "backupPath": backup_path,
    }
    if failed:
        summary["errorCode"] = error_code
        summary["error"] = error
    phase_key = (
        "completed" if not failed else "timeout" if error_code == "cleanup_timeout" else "failed"
    )
    progress = {
        "active": False,
        "phaseKey": phase_key,
        "phaseLabel": "Sheet cleanup",
        "mode": "indeterminate",
        "counts": dict(counts),
        "updatedAt": finished_at,
    }
    running_progress = {
        **progress,
        "active": True,
        "phaseKey": "running",
        "updatedAt": started_at,
    }
    try:
        lifecycle.start_run(
            run_id=run_id,
            task_type=TASK_TYPE,
            started_at=started_at,
            stage="sheet_cleanup",
            owner_kind="bridge_thread",
            progress=running_progress,
            summary=summary,
            hold_compaction=False,
        )
        if failed:
            lifecycle.fail_run(
                run_id,
                TASK_TYPE,
                finished_at=finished_at,
                terminal_reason=error_code or "failed",
                summary=summary,
                progress=progress,
            )
        else:
            lifecycle.finish_run(
                run_id,
                TASK_TYPE,
                finished_at=finished_at,
                terminal_reason="completed",
                summary=summary,
                progress=progress,
            )
        return True
    except Exception:
        fail_run = getattr(lifecycle, "fail_run", None)
        if callable(fail_run):
            try:
                fail_run(
                    run_id,
                    TASK_TYPE,
                    terminal_reason="activity_record_failed",
                    summary={**summary, "error": "activity write failed"},
                    progress=progress,
                )
            except Exception:
                pass
        return False


def _repair_late_activity(
    lifecycle: Any,
    *,
    run_id: str,
    receipt: dict[str, Any],
    finished_at: str,
) -> bool:
    repair = getattr(lifecycle, "repair_terminal_run", None)
    if not callable(repair):
        return False
    counts = _counts_summary(receipt)
    summary = {
        "stage": "sheet_cleanup",
        **counts,
        "backupPath": str(receipt.get("backupPath") or ""),
        "completedAfterTimeout": True,
        "errorCode": "",
        "error": "",
    }
    progress = {
        "active": False,
        "phaseKey": "completed",
        "phaseLabel": "Sheet cleanup",
        "mode": "indeterminate",
        "counts": dict(counts),
        "updatedAt": finished_at,
    }
    repair(
        run_id,
        TASK_TYPE,
        status="succeeded",
        finished_at=finished_at,
        terminal_reason="completed",
        summary=summary,
        progress=progress,
        repair_reason="cleanup_completed_after_startup_timeout",
    )
    return True


class _ActivityGate:
    def __init__(self, lifecycle: Any, started_at: str, now_iso: Callable[[], str]) -> None:
        self._lifecycle = lifecycle
        self._started_at = started_at
        self._now_iso = now_iso
        self._lock = threading.Lock()
        self._timed_out = False
        self._claimed = False
        self._timeout_run_id = ""
        self._late_repaired = False
        self._late_receipt: dict[str, Any] | None = None

    def mark_timed_out(self) -> None:
        with self._lock:
            self._timed_out = True

    def _repair_pending_late_receipt(self) -> bool:
        with self._lock:
            receipt = self._late_receipt
            if (
                receipt is None
                or self._late_repaired
                or not self._timeout_run_id
                or not callable(getattr(self._lifecycle, "repair_terminal_run", None))
            ):
                return False
            self._late_repaired = True
            self._late_receipt = None
            run_id = self._timeout_run_id
        try:
            return _repair_late_activity(
                self._lifecycle,
                run_id=run_id,
                receipt=receipt,
                finished_at=str(self._now_iso() or ""),
            )
        except Exception:
            return False

    def record_success(self, receipt: dict[str, Any]) -> bool:
        if self._lifecycle is None:
            return False
        with self._lock:
            if not self._claimed and not self._timed_out:
                self._claimed = True
                run_id = ""
                late = False
            elif (
                self._timed_out
                and not self._late_repaired
                and callable(getattr(self._lifecycle, "repair_terminal_run", None))
            ):
                if self._timeout_run_id:
                    self._late_repaired = True
                    run_id = self._timeout_run_id
                else:
                    self._late_receipt = dict(receipt)
                    return False
                late = True
            else:
                return False
        try:
            finished_at = str(self._now_iso() or "")
            if late:
                return _repair_late_activity(
                    self._lifecycle,
                    run_id=run_id,
                    receipt=receipt,
                    finished_at=finished_at,
                )
            return _record_activity(
                self._lifecycle,
                counts=_counts_summary(receipt),
                backup_path=str(receipt.get("backupPath") or ""),
                started_at=self._started_at,
                finished_at=finished_at,
                run_id=run_id,
            )
        except Exception:
            return False

    def record_failure(
        self,
        *,
        error_code: str,
        error: str,
        backup_path: str,
        timeout_claim: bool = False,
    ) -> bool:
        if self._lifecycle is None:
            return False
        with self._lock:
            if self._claimed:
                return False
            if self._timed_out and not timeout_claim:
                return False
            self._claimed = True
            run_id = _new_run_id()
            if timeout_claim:
                self._timeout_run_id = run_id
        try:
            recorded = _record_activity(
                self._lifecycle,
                counts=_empty_counts(),
                backup_path=backup_path,
                started_at=self._started_at,
                finished_at=str(self._now_iso() or ""),
                failed=True,
                error_code=error_code,
                error=error,
                run_id=run_id,
            )
        except Exception:
            return False
        if recorded and timeout_claim:
            self._repair_pending_late_receipt()
        return recorded


def _attempt_cleanup(
    resolved: Path,
    *,
    lock_timeout: float,
    deadline: float,
    gate: _ActivityGate,
    result: dict[str, Any],
) -> None:
    try:
        status, receipt = cleanup_sheet_metadata_automatic(
            resolved,
            lock_timeout_s=lock_timeout,
            deadline_monotonic=deadline,
        )
        if status == 0:
            changed = bool(receipt.get("changed"))
            activity_recorded = gate.record_success(receipt) if changed else False
            result.update(
                _payload(
                    ok=True,
                    status="applied" if changed else "noop",
                    counts=_counts_summary(receipt),
                    backup_path=str(receipt.get("backupPath") or ""),
                    activity_recorded=activity_recorded,
                )
            )
        elif str(receipt.get("errorCode") or "") == "unsupported_authority":
            result.update(
                _payload(
                    ok=True,
                    status="skipped",
                    counts=_empty_counts(),
                    error_code="unsupported_authority",
                    error=str(receipt.get("error") or ""),
                )
            )
        else:
            error_code = str(receipt.get("errorCode") or "automatic_cleanup_failed")
            error = str(receipt.get("error") or "")
            backup_path = str(receipt.get("backupPath") or "")
            activity_recorded = gate.record_failure(
                error_code=error_code,
                error=error,
                backup_path=backup_path,
            )
            result.update(
                _failure_payload(
                    error_code,
                    error,
                    status="timeout" if error_code == "cleanup_timeout" else "failed",
                    backup_path=backup_path,
                    activity_recorded=activity_recorded,
                )
            )
    except Exception as exc:  # A startup helper must not raise into startup.
        error = str(exc)
        activity_recorded = gate.record_failure(
            error_code="automatic_cleanup_failed",
            error=error,
            backup_path="",
        )
        result.update(
            _failure_payload(
                "automatic_cleanup_failed",
                error,
                activity_recorded=activity_recorded,
            )
        )


def run_automatic_sheet_cleanup(
    data_dir: Path | str,
    *,
    lifecycle: Any = None,
    now_iso: Callable[[], str] = _now_iso,
    timeout_s: float = AUTONOMOUS_CLEANUP_TIMEOUT_S,
    lock_timeout_s: float = AUTONOMOUS_CLEANUP_LOCK_TIMEOUT_S,
) -> dict[str, Any]:
    """Run one bounded cleanup attempt and return a startup metric summary."""
    resolved = Path(data_dir).expanduser().resolve()
    started_at = str(now_iso() or "")
    result: dict[str, Any] = {}
    done = threading.Event()
    resolved_timeout = max(0.0, float(timeout_s))
    lock_timeout = max(0.01, min(float(lock_timeout_s), max(resolved_timeout, 0.01)))
    deadline = time.monotonic() + resolved_timeout
    gate = _ActivityGate(lifecycle, started_at, now_iso)

    def worker() -> None:
        try:
            _attempt_cleanup(
                resolved,
                lock_timeout=lock_timeout,
                deadline=deadline,
                gate=gate,
                result=result,
            )
        finally:
            done.set()

    thread = threading.Thread(
        target=worker,
        name="baluffo-sheet-cleanup",
        daemon=True,
    )
    thread.start()
    if not done.wait(timeout=resolved_timeout):
        error = f"sheet cleanup did not finish within {resolved_timeout:.1f}s"
        gate.mark_timed_out()
        activity_recorded = gate.record_failure(
            error_code="cleanup_timeout",
            error=error,
            backup_path="",
            timeout_claim=True,
        )
        return _failure_payload(
            "cleanup_timeout",
            error,
            status="timeout",
            activity_recorded=activity_recorded,
        )
    return dict(result)
