"""Run the sheet cleanup once at bridge startup and record it in activity.

The admin route stays the manual trigger. This startup path uses the shared
cleanup core with expected counts read from the live rows, makes one bounded
attempt, and never lets an error escape into the startup chain. It records one
Operations Activity row only when rows actually changed; a no-op or a skipped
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
) -> dict[str, Any]:
    return _payload(
        ok=False,
        status=status,
        counts=_empty_counts(),
        backup_path=backup_path,
        error_code=error_code,
        error=error,
    )


def _record_activity(
    lifecycle: Any,
    receipt: dict[str, Any],
    *,
    started_at: str,
    finished_at: str,
) -> bool:
    if lifecycle is None:
        return False
    counts = _counts_summary(receipt)
    run_id = f"sheet_cleanup_{uuid.uuid4().hex[:12]}"
    summary = {
        "stage": "sheet_cleanup",
        **counts,
        "backupPath": str(receipt.get("backupPath") or ""),
    }
    progress = {
        "active": False,
        "phaseKey": "completed",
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

    def attempt() -> None:
        try:
            status, receipt = cleanup_sheet_metadata_automatic(
                resolved,
                lock_timeout_s=lock_timeout,
                deadline_monotonic=deadline,
            )
            if status == 0:
                changed = bool(receipt.get("changed"))
                activity_recorded = False
                if changed and lifecycle is not None:
                    try:
                        activity_recorded = _record_activity(
                            lifecycle,
                            receipt,
                            started_at=started_at,
                            finished_at=str(now_iso() or ""),
                        )
                    except Exception:
                        activity_recorded = False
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
                result.update(
                    _failure_payload(
                        error_code,
                        str(receipt.get("error") or ""),
                        status="timeout" if error_code == "cleanup_timeout" else "failed",
                        backup_path=str(receipt.get("backupPath") or ""),
                    )
                )
        except Exception as exc:  # A startup helper must not raise into startup.
            result.update(_failure_payload("automatic_cleanup_failed", str(exc)))
        finally:
            done.set()

    worker = threading.Thread(
        target=attempt,
        name="baluffo-sheet-cleanup",
        daemon=True,
    )
    worker.start()
    if not done.wait(timeout=resolved_timeout):
        return _failure_payload(
            "cleanup_timeout",
            f"sheet cleanup did not finish within {resolved_timeout:.1f}s",
            status="timeout",
        )
    return dict(result)
