"""Bounded startup auto-re-probe for the audited past-jobs weak static pages.

The startup seed sync already retires the dead weak pages and merges duplicate
chains.  This follow-up runs automatically after the migrations, inside
``run_seed_sync``, on the fixed 41-row audit target set.  It uses the card
extractor with the browser fallback, spends a small bounded budget per startup,
skips rows probed recently, and records every outcome, action and reason in a
runtime state file in the data directory.

AI boundary owns: startup auto-reprobe target selection, limits, action rules, and
runtime state recording for the audited weak static pending pages.
AI boundary search before contracts: pending cleanup classification, pending
reprobe decision rules, seed sync migration helpers, and startup Operations metrics.
AI boundary verify: focused auto-reprobe and seed sync startup tests plus repo guardrails.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from pathlib import Path
from typing import Any

from src import source_registry_pending_cleanup as pending_cleanup
from src.bridge import source_registry_seed_sync as seed_sync
from src.bridge.registry_tombstones import add_tombstone
from src.shared.utils import now_iso as _now_iso
from src.shared.utils import parse_iso
from src.source_discovery.pending_reprobe import (
    DECISION_APPROVE,
    apply_probe_result,
    decide,
)
from src.source_registry import (
    REGISTRY_CORRUPT_READ_STATUSES,
    load_json_array_with_status,
    load_json_object,
    save_json_atomic,
)
from src.source_registry_auto_approval import row_has_weak_signal
from src.source_registry_io import source_registry_bucket_paths
from src.source_registry_io_save import capture_registry_writes
from src.source_registry_pending_cleanup import (
    WEAK_STATIC_REPROBE_IDS,
    default_browser_probe,
    http_status_from_error,
)
from src.source_registry_state import (
    REGISTRY_REASON_DISCOVERY_AUTO_APPROVE,
    transition_registry_to_active,
)
from src.source_registry_write_lock import source_registry_write_lock

AUTO_REPROBE_STATE_FILENAME = "source-registry-pending-reprobe-state.json"
AUTO_REPROBE_SCHEMA_VERSION = 1
AUTO_REPROBE_MIGRATION_ID = "pending_weak_auto_reprobe_v1"
REPROBE_ACTOR = "registry_pending_reprobe"
MAX_REPROBE_TARGETS_PER_STARTUP = 8
REPROBE_TIME_BUDGET_S = 10.0
REPROBE_TIMEOUT_S = 3
REPROBE_RECENT_HOURS = 24.0
REPROBE_REASON_FRESH_JOBS = "fresh_jobs"
REPROBE_REASON_ZERO_JOBS = "fresh_probe_zero_jobs"
REPROBE_REASON_DEAD_BLOCKED = "fresh_probe_dead_or_blocked"
REPROBE_REASON_PROBE_FAILED = "probe_failed"
REPROBE_REASON_STORAGE_FAILED = "storage_write_failed"
_DEAD_BLOCKED_STATUSES = frozenset({403, 404, 410, 421, 451})
_ACTUAL_OUTCOMES = frozenset({"jobs_found", "zero_jobs", "dead_or_blocked", "failed"})
_BUCKETS = ("active", "pending", "rejected")


def _tombstone_path(data_dir: Path) -> Path:
    return data_dir / seed_sync.TOMBSTONES_FILENAME


def _load_registry_state(
    data_dir: Path,
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, dict[str, Any]]]:
    metadata_cache: dict[str, tuple[dict[str, Any], str]] = {}
    storage_caches: dict[str, dict[str, Any]] = {}
    state: dict[str, list[dict[str, Any]]] = {}
    for bucket, path in zip(_BUCKETS, source_registry_bucket_paths(data_dir), strict=True):
        cache = storage_caches.setdefault(str(path.resolve()), {})
        rows, status = load_json_array_with_status(
            path,
            [],
            metadata_cache=metadata_cache,
            storage_cache=cache,
        )
        if status in REGISTRY_CORRUPT_READ_STATUSES:
            raise ValueError(f"{path.name} is {status}")
        state[bucket] = [dict(row) for row in rows]
    return state, seed_sync._load_tombstones(data_dir)


def auto_reprobe_state_path(data_dir: Path | str) -> Path:
    """Path of the startup auto-reprobe runtime state file."""
    return Path(data_dir).expanduser().resolve() / AUTO_REPROBE_STATE_FILENAME


def load_auto_reprobe_state(data_dir: Path | str) -> dict[str, Any]:
    """Load the persisted auto-reprobe runtime state, or an empty shape."""
    raw = load_json_object(auto_reprobe_state_path(data_dir), {})
    if not isinstance(raw, dict):
        return {}
    targets = raw.get("targets")
    return {
        **raw,
        "targets": {
            str(key): dict(value)
            for key, value in (targets.items() if isinstance(targets, dict) else [])
            if isinstance(value, dict)
        },
    }


def _coerce_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError, OverflowError):
        return default


def _row_id(row: Mapping[str, Any]) -> str:
    return str(row.get("id") or row.get("sourceId") or "").strip()


def _row_url(row: Mapping[str, Any]) -> str:
    return str(row.get("listing_url") or row.get("careersUrl") or row.get("url") or "").strip()


def _row_stamps(row: Mapping[str, Any]) -> list[str]:
    stamps = [
        str(row.get(key) or "").strip()
        for key in ("reprobeEvidenceAt", "lastProbedAt")
        if str(row.get(key) or "").strip()
    ]
    evidence = row.get("probeEvidence")
    if isinstance(evidence, Mapping):
        stamps.extend(
            str(evidence.get(key) or "").strip()
            for key in ("lastAttemptAt", "probedAt", "lastProbedAt")
            if str(evidence.get(key) or "").strip()
        )
    return stamps


def _parse_dt(stamp: str) -> datetime | None:
    return parse_iso(str(stamp or "").strip()) if str(stamp or "").strip() else None


def _is_recent(stamps: Sequence[str], *, now_dt: datetime | None, recent_hours: float) -> str:
    if now_dt is None or recent_hours <= 0:
        return ""
    window_s = float(recent_hours) * 3600.0
    for stamp in stamps:
        then = _parse_dt(stamp)
        if then is None:
            continue
        if (now_dt - then).total_seconds() < window_s:
            return stamp
    return ""


def _row_order_key(row: Mapping[str, Any]) -> tuple[int, float, str]:
    for stamp in _row_stamps(row):
        then = _parse_dt(stamp)
        if then is not None:
            return (1, then.timestamp(), _row_id(row))
    return (0, 0.0, _row_id(row))


def _base_result(
    row_id: str,
    url: str,
    *,
    probed_at: str,
    outcome: str,
    action: str,
    reason: str,
    jobs: int = 0,
    method: str = "",
    error: str = "",
    http_status: int | None = None,
) -> dict[str, Any]:
    return {
        "id": row_id,
        "url": url,
        "probedAt": probed_at,
        "outcome": outcome,
        "action": action,
        "reason": reason,
        "jobs": max(0, _coerce_int(jobs)),
        "method": str(method or ""),
        "error": str(error or ""),
        "httpStatus": http_status,
    }


def _skipped_result(
    row_id: str,
    row: Mapping[str, Any],
    *,
    probed_at: str,
    reason: str,
    outcome: str = "skipped",
    action: str = "none",
    error: str = "",
) -> dict[str, Any]:
    return _base_result(
        row_id,
        _row_url(row),
        probed_at=probed_at,
        outcome=outcome,
        action=action,
        reason=reason,
        error=error,
    )


def _coerce_http_status(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    text = str(value).strip()
    if not text:
        return None
    code = _coerce_int(text, -1)
    return code if 100 <= code <= 599 else None


def _classify_probe(
    row: Mapping[str, Any], raw: Mapping[str, Any], *, probed_at: str, timeout_s: int
) -> tuple[dict[str, Any], dict[str, Any]]:
    row_id = _row_id(row)
    url = _row_url(row)
    decision = str(raw.get("decision") or "").strip().lower()
    jobs = max(0, _coerce_int(raw.get("jobs")))
    method = str(raw.get("method") or "")
    error = str(raw.get("error") or "")
    http_status = _coerce_http_status(raw.get("httpStatus"))
    if http_status is None and error:
        http_status = http_status_from_error(error)
    probe_payload = {
        "jobs": jobs,
        "method": method,
        "httpStatus": http_status,
        "error": error,
        "timeoutS": timeout_s,
    }
    if decision == "keep" and jobs > 0:
        result = _base_result(
            row_id,
            url,
            probed_at=probed_at,
            outcome="jobs_found",
            action="pending_decision",
            reason=REPROBE_REASON_FRESH_JOBS,
            jobs=jobs,
            method=method,
            http_status=http_status or 200,
        )
        return result, probe_payload
    if decision == "empty_healthy":
        result = _base_result(
            row_id,
            url,
            probed_at=probed_at,
            outcome="zero_jobs",
            action="retired",
            reason=REPROBE_REASON_ZERO_JOBS,
            jobs=0,
            method=method,
            http_status=http_status or 200,
        )
        return result, probe_payload
    if decision == "failed" and http_status in _DEAD_BLOCKED_STATUSES:
        result = _base_result(
            row_id,
            url,
            probed_at=probed_at,
            outcome="dead_or_blocked",
            action="retired",
            reason=REPROBE_REASON_DEAD_BLOCKED,
            jobs=0,
            method=method,
            error=error,
            http_status=http_status,
        )
        return result, probe_payload
    result = _base_result(
        row_id,
        url,
        probed_at=probed_at,
        outcome="failed",
        action="kept_pending",
        reason=REPROBE_REASON_PROBE_FAILED,
        jobs=0,
        method=method,
        error=error or "unclear probe result",
        http_status=http_status,
    )
    return result, probe_payload


def _probe_pending_targets(
    pending_targets: Sequence[Mapping[str, Any]],
    *,
    runtime_targets: Mapping[str, Mapping[str, Any]],
    now_iso: str,
    now_dt: datetime | None,
    max_targets: int,
    time_budget_s: float,
    timeout_s: int,
    recent_hours: float,
    fetch_html: Callable[[str, int], str] | None,
    try_browser: Callable[[str, int], tuple[str, str]] | None,
    browser_fallback: bool,
    clock: Callable[[], float],
) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]], int]:
    browser = try_browser
    if browser is None and browser_fallback:
        browser = default_browser_probe
    attempted = 0
    results: list[dict[str, Any]] = []
    payloads: dict[str, dict[str, Any]] = {}
    started = float(clock())
    deadline = started + max(0.0, float(time_budget_s))
    for row in sorted(pending_targets, key=_row_order_key):
        row_id = _row_id(row)
        previous = runtime_targets.get(row_id) or {}
        stamps = _row_stamps(row)
        if str(previous.get("probedAt") or "").strip():
            stamps.insert(0, str(previous.get("probedAt") or "").strip())
        recent_stamp = _is_recent(stamps, now_dt=now_dt, recent_hours=recent_hours)
        if recent_stamp:
            results.append(
                _skipped_result(row_id, row, probed_at=recent_stamp, reason="probed_recently")
            )
            continue
        if attempted >= max_targets:
            results.append(_skipped_result(row_id, row, probed_at=now_iso, reason="target_limit"))
            continue
        remaining = deadline - float(clock())
        if remaining <= 0:
            results.append(_skipped_result(row_id, row, probed_at=now_iso, reason="time_budget"))
            continue
        probe_timeout = max(1, min(int(timeout_s), int(remaining)))
        raw = pending_cleanup.reprobe_weak_static_page(
            row,
            fetch_html=fetch_html,
            try_browser=browser,
            timeout_s=probe_timeout,
        )
        attempted += 1
        result, payload = _classify_probe(row, raw, probed_at=now_iso, timeout_s=probe_timeout)
        results.append(result)
        payloads[row_id] = payload
    return results, payloads, attempted


def _pending_index(rows: Sequence[Mapping[str, Any]], row_id: str) -> int | None:
    for index, row in enumerate(rows):
        if _row_id(row) == row_id:
            return index
    return None


def _bucket_or_tombstone_reason(
    row_id: str,
    state: Mapping[str, Sequence[Mapping[str, Any]]],
    tombstones: Mapping[str, Any],
) -> str:
    if _pending_index(state.get("pending", ()), row_id) is not None:
        return "pending"
    if _pending_index(state.get("active", ()), row_id) is not None:
        return "already_active"
    if _pending_index(state.get("rejected", ()), row_id) is not None:
        return "already_rejected"
    if row_id in tombstones:
        return "already_tombstoned"
    return "not_found"


def _non_pending_results(
    target_ids: Sequence[str],
    *,
    pending_ids: set[str],
    state: Mapping[str, Sequence[Mapping[str, Any]]],
    tombstones: Mapping[str, Any],
    now_iso: str,
) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []
    for row_id in sorted(set(target_ids) - pending_ids):
        reason = _bucket_or_tombstone_reason(row_id, state, tombstones)
        results.append(
            _base_result(
                row_id,
                "",
                probed_at=now_iso,
                outcome="not_pending",
                action="none",
                reason=reason,
            )
        )
    return results


def _fresh_pending_row(
    row: Mapping[str, Any], payload: Mapping[str, Any], *, probed_at: str
) -> dict[str, Any]:
    jobs = max(0, _coerce_int(payload.get("jobs")))
    weak = row_has_weak_signal(dict(row))
    probe_row = {
        "lastProbeCountReason": "card_extractor_jobs_found",
        "lastProbeCountConfidence": "high",
        "lastReliableJobsFound": jobs,
        "lastProbeSampleUrls": [_row_url(row)],
        "lastProbeWeakSignal": weak,
    }
    return apply_probe_result(row, (probe_row, True, jobs, "", 0), at=probed_at)


def _retire_pending_row(
    row: Mapping[str, Any],
    *,
    result: Mapping[str, Any],
    tombstones: dict[str, dict[str, Any]],
    now_iso: str,
    http_status: int | None,
) -> dict[str, dict[str, Any]]:
    row_id = _row_id(row)
    updated_tombstones = add_tombstone(
        dict(row),
        deleted_at=now_iso,
        deleted_by=REPROBE_ACTOR,
        reason=str(result.get("reason") or ""),
        bucket="pending",
        tombstones=tombstones,
    )
    record = updated_tombstones[row_id]
    record["coveredBySourceId"] = ""
    record["migrationId"] = AUTO_REPROBE_MIGRATION_ID
    record["reprobeEvidence"] = {
        "probedAt": str(result.get("probedAt") or now_iso),
        "outcome": str(result.get("outcome") or ""),
        "jobs": _coerce_int(result.get("jobs")),
        "method": str(result.get("method") or ""),
        "httpStatus": http_status,
    }
    return updated_tombstones


def _apply_one_keep_result(
    row_id: str,
    row: Mapping[str, Any],
    pending: list[dict[str, Any]],
    index: int,
    *,
    payload: Mapping[str, Any],
    result: dict[str, Any],
    state: dict[str, list[dict[str, Any]]],
    probed_at: str,
) -> str:
    updated = _fresh_pending_row(row, payload, probed_at=probed_at)
    decision = decide(updated, active_rows=state["active"], pending_rows=state["pending"])
    result["jobs"] = _coerce_int(payload.get("jobs"))
    result["method"] = str(payload.get("method") or "")
    result["httpStatus"] = _coerce_http_status(payload.get("httpStatus")) or 200
    if decision.action == DECISION_APPROVE:
        active_row = transition_registry_to_active(
            updated,
            reason=REGISTRY_REASON_DISCOVERY_AUTO_APPROVE,
            actor=REPROBE_ACTOR,
            at=probed_at,
        )
        active_row["promotionReason"] = "fresh_reprobe_jobs_found"
        pending.pop(index)
        state["active"].append(active_row)
        result.update(action="approved", reason=decision.reason or REPROBE_REASON_FRESH_JOBS)
        return "approved"
    pending[index] = updated
    result.update(action="kept_pending", reason=decision.reason or "weak_signal")
    return "updated_pending"


def _apply_probe_results(
    state: dict[str, list[dict[str, Any]]],
    tombstones: dict[str, dict[str, Any]],
    results: list[dict[str, Any]],
    payloads: Mapping[str, Mapping[str, Any]],
    *,
    now_iso: str,
) -> dict[str, Any]:
    approved_ids: list[str] = []
    updated_pending_ids: list[str] = []
    retired_entries: list[dict[str, Any]] = []
    tombstoned_ids: list[str] = []
    pending = state["pending"]
    for result in results:
        outcome = str(result.get("outcome") or "")
        if outcome not in {"jobs_found", "zero_jobs", "dead_or_blocked"}:
            continue
        row_id = str(result.get("id") or "")
        index = _pending_index(pending, row_id)
        if index is None:
            result.update(
                outcome="not_pending",
                action="none",
                reason=_bucket_or_tombstone_reason(row_id, state, tombstones),
            )
            continue
        row = pending[index]
        if outcome == "jobs_found":
            kind = _apply_one_keep_result(
                row_id,
                row,
                pending,
                index,
                payload=payloads.get(row_id) or {},
                result=result,
                state=state,
                probed_at=now_iso,
            )
            (approved_ids if kind == "approved" else updated_pending_ids).append(row_id)
            continue
        tombstones = _retire_pending_row(
            row,
            result=result,
            tombstones=tombstones,
            now_iso=now_iso,
            http_status=_coerce_http_status(result.get("httpStatus")),
        )
        pending.pop(index)
        tombstoned_ids.append(row_id)
        retired_entries.append(
            {
                "id": row_id,
                "bucket": "pending",
                "coveredBySourceId": "",
                "reason": str(result.get("reason") or ""),
            }
        )
    return {
        "tombstones": tombstones,
        "approvedIds": approved_ids,
        "updatedPendingIds": updated_pending_ids,
        "retiredEntries": retired_entries,
        "tombstonedIds": tombstoned_ids,
    }


def _persist_registry_state(
    data_dir: Path,
    state: dict[str, list[dict[str, Any]]],
    tombstones: dict[str, dict[str, Any]],
    retired_entries: Sequence[Mapping[str, Any]],
    tombstoned_ids: Sequence[str],
) -> tuple[bool, str, str, list[str]]:
    backup_dir = seed_sync._backup_storage(data_dir)
    captured_writes: dict[str, Any] = {}
    try:
        with capture_registry_writes() as captured:
            captured_writes = captured
            seed_sync.save_json_atomic(_tombstone_path(data_dir), tombstones)
            active, pending, rejected = source_registry_bucket_paths(data_dir)
            seed_sync.save_registry_state_atomic(active, pending, rejected, state)
    except (EOFError, KeyError, OSError, RuntimeError, TypeError, ValueError) as exc:
        seed_sync._restore_storage(data_dir, backup_dir)
        return False, str(backup_dir), f"cannot save registry state: {exc}", []
    plan = {
        "retiredRows": [dict(entry) for entry in retired_entries],
        "mergedRows": [],
        "tombstonedIds": list(tombstoned_ids),
    }
    try:
        problems = seed_sync._verify_written_state(
            data_dir,
            state,
            tombstones,
            plan,
            captured_writes=captured_writes,
        )
    except (EOFError, KeyError, OSError, TypeError, ValueError) as exc:
        seed_sync._restore_storage(data_dir, backup_dir)
        return False, str(backup_dir), f"cannot verify registry state: {exc}", [str(exc)]
    if problems:
        seed_sync._restore_storage(data_dir, backup_dir)
        return False, str(backup_dir), "; ".join(problems), problems
    return True, str(backup_dir), "", []


def _revert_results_after_write_failure(results: Sequence[dict[str, Any]], error: str) -> None:
    for result in results:
        if result.get("outcome") in {
            "jobs_found",
            "zero_jobs",
            "dead_or_blocked",
        } and result.get("action") in {
            "approved",
            "retired",
            "kept_pending",
            "pending_decision",
        }:
            result["action"] = "none"
            result["reason"] = REPROBE_REASON_STORAGE_FAILED
            result["error"] = error


def _count_results(results: Sequence[Mapping[str, Any]]) -> dict[str, int]:
    counts = {
        "targets": len(results),
        "probed": 0,
        "approved": 0,
        "retired": 0,
        "keptPending": 0,
        "updatedPending": 0,
        "failed": 0,
        "skippedRecent": 0,
        "skippedLimit": 0,
        "skippedTime": 0,
        "notPending": 0,
    }
    action_keys = {
        "approved": "approved",
        "retired": "retired",
        "kept_pending": "keptPending",
    }
    skip_keys = {
        "probed_recently": "skippedRecent",
        "target_limit": "skippedLimit",
        "time_budget": "skippedTime",
    }
    for result in results:
        outcome = str(result.get("outcome") or "")
        action = str(result.get("action") or "")
        reason = str(result.get("reason") or "")
        if outcome in _ACTUAL_OUTCOMES:
            counts["probed"] += 1
        action_key = action_keys.get(action)
        if action_key:
            counts[action_key] += 1
        if action == "kept_pending" and outcome == "jobs_found":
            counts["updatedPending"] += 1
        if outcome == "failed":
            counts["failed"] += 1
        skip_key = skip_keys.get(reason)
        if skip_key:
            counts[skip_key] += 1
        elif outcome == "not_pending":
            counts["notPending"] += 1
    return counts


def _runtime_targets(previous: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    raw = previous.get("targets")
    if not isinstance(raw, Mapping):
        return {}
    return {str(key): dict(value) for key, value in raw.items() if isinstance(value, Mapping)}


def _update_runtime_targets(
    runtime_targets: Mapping[str, Mapping[str, Any]],
    results: Sequence[Mapping[str, Any]],
) -> dict[str, dict[str, Any]]:
    targets = {str(key): dict(value) for key, value in runtime_targets.items()}
    for result in results:
        outcome = str(result.get("outcome") or "")
        if outcome not in _ACTUAL_OUTCOMES:
            continue
        row_id = str(result.get("id") or "")
        if not row_id:
            continue
        targets[row_id] = {
            "probedAt": str(result.get("probedAt") or ""),
            "outcome": outcome,
            "action": str(result.get("action") or ""),
            "reason": str(result.get("reason") or ""),
            "jobs": _coerce_int(result.get("jobs")),
            "method": str(result.get("method") or ""),
            "error": str(result.get("error") or ""),
            "httpStatus": _coerce_http_status(result.get("httpStatus")),
        }
    return targets


def _save_runtime_state(
    data_dir: Path,
    *,
    previous: Mapping[str, Any],
    results: list[dict[str, Any]],
    summary: dict[str, Any],
    limits: Mapping[str, Any],
    now_iso: str,
) -> tuple[bool, str, str]:
    state_payload = {
        "schemaVersion": AUTO_REPROBE_SCHEMA_VERSION,
        "updatedAt": now_iso,
        "limits": dict(limits),
        "lastRun": summary,
        "targets": _update_runtime_targets(_runtime_targets(previous), results),
    }
    try:
        save_json_atomic(auto_reprobe_state_path(data_dir), state_payload)
    except (EOFError, OSError, TypeError, ValueError) as exc:
        return False, "runtime_state_save_failed", f"cannot save reprobe runtime state: {exc}"
    return True, "", ""


def _run_locked_registry_update(
    data_dir: Path,
    results: list[dict[str, Any]],
    payloads: Mapping[str, Mapping[str, Any]],
    *,
    now_iso: str,
    lock_timeout_s: float,
) -> dict[str, Any]:
    with source_registry_write_lock(data_dir, timeout_s=max(0.01, float(lock_timeout_s))):
        state, tombstones = _load_registry_state(data_dir)
        applied = _apply_probe_results(state, tombstones, results, payloads, now_iso=now_iso)
        changed_count = (
            len(applied["approvedIds"])
            + len(applied["updatedPendingIds"])
            + len(applied["retiredEntries"])
        )
        if not changed_count:
            return {
                **applied,
                "written": False,
                "changedCount": 0,
                "backupPath": "",
                "verification": None,
                "errorCode": "",
                "error": "",
                "problems": [],
            }
        ok, backup_path, error, problems = _persist_registry_state(
            data_dir,
            state,
            applied["tombstones"],
            applied["retiredEntries"],
            applied["tombstonedIds"],
        )
        if not ok:
            _revert_results_after_write_failure(results, error)
        return {
            **applied,
            "written": ok,
            "changedCount": changed_count if ok else 0,
            "backupPath": backup_path,
            "verification": {"ok": True} if ok else {"ok": False, "problems": problems},
            "errorCode": "" if ok else "reprobe_write_failed",
            "error": error,
            "problems": problems,
        }


def _resolve_limits(
    max_targets: int | None,
    time_budget_s: float | None,
    timeout_s: int | None,
    recent_hours: float | None,
) -> tuple[int, float, int, float]:
    resolved_max = MAX_REPROBE_TARGETS_PER_STARTUP if max_targets is None else max_targets
    resolved_budget = REPROBE_TIME_BUDGET_S if time_budget_s is None else time_budget_s
    resolved_timeout = REPROBE_TIMEOUT_S if timeout_s is None else timeout_s
    resolved_recent = REPROBE_RECENT_HOURS if recent_hours is None else recent_hours
    return (
        max(0, _coerce_int(resolved_max)),
        max(0.0, float(resolved_budget)),
        max(1, _coerce_int(resolved_timeout, 1)),
        max(0.0, float(resolved_recent)),
    )


def _summary_payload(
    *,
    results: list[dict[str, Any]],
    counts: Mapping[str, int],
    changed: bool,
    applied: Mapping[str, Any],
    ok: bool,
    error_code: str,
    error: str,
    state_path: Path,
    backup_path: str,
    verification: Any,
) -> dict[str, Any]:
    # Fresh evidence is settled, not backlog: only rows deferred by the
    # per-run count or time slice are still waiting for a later run.
    waiting = max(0, int(counts["skippedLimit"]) + int(counts["skippedTime"]))
    done_this_run = max(0, int(counts["probed"]))
    estimated_runs = (
        0
        if waiting <= 0
        else (max(1, (waiting + done_this_run - 1) // done_this_run) if done_this_run else None)
    )
    return {
        "ok": ok,
        "status": "failed" if not ok else ("applied" if changed else "noop"),
        "migrationId": AUTO_REPROBE_MIGRATION_ID,
        "waiting": waiting,
        "doneThisRun": done_this_run,
        "estimatedRunsToClear": estimated_runs,
        "backlog": {
            "waiting": waiting,
            "doneThisRun": done_this_run,
            "estimatedRunsToClear": estimated_runs,
        },
        "changed": bool(changed and ok),
        "changedCount": int(applied.get("changedCount") or 0) if ok else 0,
        "targetCount": counts["targets"],
        "probedCount": counts["probed"],
        "approvedCount": counts["approved"],
        "retiredCount": counts["retired"],
        "keptPendingCount": counts["keptPending"],
        "updatedPendingCount": counts["updatedPending"],
        "failedCount": counts["failed"],
        "skippedRecentCount": counts["skippedRecent"],
        "skippedLimitCount": counts["skippedLimit"],
        "skippedTimeCount": counts["skippedTime"],
        "notPendingCount": counts["notPending"],
        "counts": dict(counts),
        "results": results,
        "addedActiveRows": list(applied.get("approvedIds") or []),
        "approvedRows": list(applied.get("approvedIds") or []),
        "updatedPendingRows": list(applied.get("updatedPendingIds") or []),
        "retiredRows": list(applied.get("retiredEntries") or []),
        "tombstonedIds": list(applied.get("tombstonedIds") or []),
        "backupPath": backup_path,
        "verification": verification,
        "statePath": str(state_path),
        "errorCode": error_code,
        "error": error,
    }


def run_pending_auto_reprobe(
    data_dir: Path | str,
    *,
    now_iso_fn: Callable[[], str] = _now_iso,
    fetch_html: Callable[[str, int], str] | None = None,
    try_browser: Callable[[str, int], tuple[str, str]] | None = None,
    browser_fallback: bool = True,
    clock: Callable[[], float] | None = None,
    max_targets: int | None = None,
    time_budget_s: float | None = None,
    timeout_s: int | None = None,
    recent_hours: float | None = None,
    target_ids: Sequence[str] | None = None,
    lock_timeout_s: float = seed_sync.DEFAULT_LOCK_TIMEOUT_S,
) -> dict[str, Any]:
    """Re-probe pending weak static targets once, bounded, and record every result."""
    data_dir_path = Path(data_dir).expanduser().resolve()
    state_path = auto_reprobe_state_path(data_dir_path)
    try:
        authority = str(seed_sync._read_authority_mode(data_dir_path) or "").lower()
    except (OSError, RuntimeError, TypeError, ValueError) as exc:
        return _summary_payload(
            results=[],
            counts=_count_results([]),
            changed=False,
            applied={},
            ok=False,
            error_code="authority_read_failed",
            error=f"cannot read storage authority: {exc}",
            state_path=state_path,
            backup_path="",
            verification=None,
        )
    if authority != "json":
        summary = _summary_payload(
            results=[],
            counts=_count_results([]),
            changed=False,
            applied={},
            ok=True,
            error_code="unsupported_authority",
            error=f"pending auto-reprobe is retired on {authority!r} sourceRegistry authority",
            state_path=state_path,
            backup_path="",
            verification=None,
        )
        summary["status"] = "skipped"
        return summary
    now_iso = str(now_iso_fn() or "")
    now_dt = _parse_dt(now_iso)
    resolved_max, resolved_budget, resolved_timeout, resolved_recent = _resolve_limits(
        max_targets, time_budget_s, timeout_s, recent_hours
    )
    clock_fn = clock or time.monotonic
    targets = (
        tuple(target_ids) if target_ids is not None else tuple(sorted(WEAK_STATIC_REPROBE_IDS))
    )
    limits = {
        "maxTargets": resolved_max,
        "timeBudgetSeconds": resolved_budget,
        "timeoutSeconds": resolved_timeout,
        "recentHours": resolved_recent,
    }
    previous = load_auto_reprobe_state(data_dir_path)
    runtime_targets = _runtime_targets(previous)
    try:
        state, tombstones = _load_registry_state(data_dir_path)
    except (EOFError, KeyError, OSError, TypeError, ValueError) as exc:
        return _summary_payload(
            results=[],
            counts=_count_results([]),
            changed=False,
            applied={},
            ok=False,
            error_code="reprobe_read_failed",
            error=f"cannot read registry state: {exc}",
            state_path=state_path,
            backup_path="",
            verification=None,
        )
    target_set = set(targets)
    target_present = any(
        _row_id(row) in target_set
        for bucket in ("active", "pending", "rejected")
        for row in state.get(bucket, [])
    ) or any(row_id in tombstones for row_id in target_set)
    if not target_present:
        return _summary_payload(
            results=[],
            counts=_count_results([]),
            changed=False,
            applied={},
            ok=True,
            error_code="",
            error="",
            state_path=state_path,
            backup_path="",
            verification=None,
        )
    pending_targets = [row for row in state.get("pending", []) if _row_id(row) in target_set]
    pending_ids = {_row_id(row) for row in pending_targets}
    probe_results, payloads, _attempted = _probe_pending_targets(
        pending_targets,
        runtime_targets=runtime_targets,
        now_iso=now_iso,
        now_dt=now_dt,
        max_targets=resolved_max,
        time_budget_s=resolved_budget,
        timeout_s=resolved_timeout,
        recent_hours=resolved_recent,
        fetch_html=fetch_html,
        try_browser=try_browser,
        browser_fallback=browser_fallback,
        clock=clock_fn,
    )
    results = [
        *probe_results,
        *_non_pending_results(
            targets,
            pending_ids=pending_ids,
            state=state,
            tombstones=tombstones,
            now_iso=now_iso,
        ),
    ]
    needs_registry = any(
        result.get("outcome") in {"jobs_found", "zero_jobs", "dead_or_blocked"}
        for result in results
    )
    applied: dict[str, Any] = {
        "approvedIds": [],
        "updatedPendingIds": [],
        "retiredEntries": [],
        "tombstonedIds": [],
        "changedCount": 0,
        "backupPath": "",
        "verification": None,
        "errorCode": "",
        "error": "",
    }
    if needs_registry:
        try:
            applied = _run_locked_registry_update(
                data_dir_path,
                results,
                payloads,
                now_iso=now_iso,
                lock_timeout_s=lock_timeout_s,
            )
        except (OSError, RuntimeError, TypeError, ValueError) as exc:
            _revert_results_after_write_failure(results, str(exc))
            applied.update(
                changedCount=0,
                errorCode="reprobe_write_failed",
                error=str(exc),
            )
    ok = not applied.get("errorCode")
    counts = _count_results(results)
    changed = bool(applied.get("changedCount") and ok)
    summary = _summary_payload(
        results=results,
        counts=counts,
        changed=changed,
        applied=applied,
        ok=ok,
        error_code=str(applied.get("errorCode") or ""),
        error=str(applied.get("error") or ""),
        state_path=state_path,
        backup_path=str(applied.get("backupPath") or ""),
        verification=applied.get("verification"),
    )
    save_ok, save_code, save_error = _save_runtime_state(
        data_dir_path,
        previous=previous,
        results=results,
        summary=summary,
        limits=limits,
        now_iso=now_iso,
    )
    if not save_ok:
        summary.update(ok=False, errorCode=save_code, error=save_error)
        if not summary.get("changed"):
            summary["status"] = "failed"
    return summary


__all__ = [
    "AUTO_REPROBE_MIGRATION_ID",
    "AUTO_REPROBE_SCHEMA_VERSION",
    "AUTO_REPROBE_STATE_FILENAME",
    "MAX_REPROBE_TARGETS_PER_STARTUP",
    "REPROBE_ACTOR",
    "REPROBE_RECENT_HOURS",
    "REPROBE_TIME_BUDGET_S",
    "REPROBE_TIMEOUT_S",
    "auto_reprobe_state_path",
    "load_auto_reprobe_state",
    "run_pending_auto_reprobe",
]
