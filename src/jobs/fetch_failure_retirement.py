"""Shared fetch-failure retirement rule and entrypoint for pipeline and tooling.

Owns the single definition of a stuck static source and the shared transition,
authority, backup, and read-back path used by pipeline startup, fetch-time
finalization, and the park_static_failures.py tool.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from src.jobs.common.datetime_utils import parse_datetime
from src.jobs.common.http import HttpStatusError
from src.jobs.common.registry import redundant_static_source_ids
from src.jobs.common.registry_defaults import REDUNDANT_STATIC_IF_PROVIDER
from src.jobs.provider_board_probe import probe_provider_board
from src.jobs.state_source_records import (
    source_state_key_for_registry_row,
    static_circuit_breaker_policy,
)
from src.jobs.text_utils import clean_text
from src.shared.utils import now_iso as utc_now_iso
from src.source_registry_authority_apply import (
    apply_registry_retirement_delta_to_authority,
    load_registry_read_view,
)
from src.source_registry_identity import source_identity
from src.source_registry_pending_pool import pending_pool_counts
from src.source_registry_state import (
    REGISTRY_REASON_FETCH_FAILURE_RETIRE,
    RETIRE_TERMINAL_HTTP_STATUSES,
    is_hidden_from_default,
    transition_fetch_failure_retire,
)
from src.storage.baluffo_store import DEFAULT_DB_NAME
from src.storage.sqlite_backup import copy_sqlite_database

__all__ = [
    "FETCH_FAILURE_RETIREMENT_MIN_QUARANTINE_MINUTES",
    "STATIC_RETIRE_CONTROL_URL",
    "ZERO_KEPT_RETIREMENT_THRESHOLD",
    "apply_retirement_candidates",
    "backup_registry_retirement_files",
    "mark_retirement_backup_applied",
    "build_fetch_failure_retirement_summary",
    "fetch_failure_retirement_policy",
    "filter_retirement_candidates_by_final_probe",
    "merge_registry_retirement_summaries",
    "probe_static_listing",
    "registry_view_counts",
    "retire_stuck_static_sources",
    "select_fetch_failure_retirement_candidates",
    "select_stuck_static_retirement_candidates",
]

_STATIC_SOURCE_PREFIX = "static_source::"
# A source retires only after at least a day of failure quarantine has been served
# and the source fails again. Static rows serve that day inside their long open
# quarantine; provider boards keep their 3-failure/180-minute breaker cycles and
# accumulate the same day in ``failureStreakStartedAt`` across runs. Both then use
# the same threshold+1 retirement path.
FETCH_FAILURE_RETIREMENT_MIN_QUARANTINE_MINUTES = 24 * 60
# A source that never kept a job and has returned zero jobs for 24 consecutive runs
# (the live audit population) retires without waiting for the normal 7-failure path.
ZERO_KEPT_RETIREMENT_THRESHOLD = 24
# A known-good board fetched before any static final-probe decision. If it fails,
# the probe transport is down and no static page may be called dead this run.
STATIC_RETIRE_CONTROL_URL = "https://job-boards.greenhouse.io/2k"
_STATIC_PROBE_URL_FIELDS = ("listing_url", "careersUrl", "currentUrl", "board_url", "url")


def fetch_failure_retirement_policy(
    source_name: str, *, failures: int, cooldown_minutes: int
) -> dict[str, int]:
    """Effective circuit policy plus the retirement threshold it implies (0 = never)."""
    threshold, cooldown = static_circuit_breaker_policy(
        source_name, failures=failures, cooldown_minutes=cooldown_minutes
    )
    is_static = str(source_name or "").startswith(_STATIC_SOURCE_PREFIX)
    long_quarantine = cooldown >= FETCH_FAILURE_RETIREMENT_MIN_QUARANTINE_MINUTES
    eligible = threshold > 0 and cooldown > 0 and (long_quarantine or not is_static)
    return {
        "circuitBreakerThreshold": threshold,
        "circuitBreakerCooldownMinutes": cooldown,
        "retirementThreshold": threshold + 1 if eligible else 0,
    }


def registry_view_counts(view: Mapping[str, Any]) -> dict[str, Any]:
    pending = [row for row in view.get("pending") or [] if isinstance(row, Mapping)]
    hidden_pending = sum(
        1
        for row in pending
        if bool(row.get("hiddenFromDefault"))
        or clean_text(row.get("candidateState")).lower() == "hidden"
    )
    pending_pool = pending_pool_counts(pending)
    return {
        "activeSourceCount": len(
            [row for row in view.get("active") or [] if isinstance(row, Mapping)]
        ),
        "pendingCount": len(pending),
        "hiddenPendingCount": hidden_pending,
        "pendingParkedCount": int(pending_pool["pendingParkedCount"]),
        "pendingReviewBacklogCount": int(pending_pool["pendingReviewBacklogCount"]),
        "pendingParkedByReason": dict(pending_pool["pendingParkedByReason"]),
        "pendingReviewBacklogByReason": dict(pending_pool["pendingReviewBacklogByReason"]),
        "rejectedCount": len(
            [row for row in view.get("rejected") or [] if isinstance(row, Mapping)]
        ),
    }


def _state_entry_rank(item: tuple[str, Mapping[str, Any]]) -> tuple[float, int, str]:
    key, entry = item
    timestamps = [
        parsed
        for field in ("lastFailureAt", "lastRunAt", "lastCheckedAt")
        if (parsed := parse_datetime(entry.get(field))) is not None
    ]
    return (
        max(timestamps).timestamp() if timestamps else float("-inf"),
        int(entry.get("consecutiveFailures") or 0),
        key,
    )


def _failed_retirement_filter(failed_source_ids: set[str] | None) -> set[str] | None:
    if failed_source_ids is None:
        return None
    return {clean_text(value) for value in failed_source_ids if clean_text(value)}


def _source_id_state_entries(
    state_rows: Mapping[str, Mapping[str, Any]],
) -> dict[str, list[tuple[str, Mapping[str, Any]]]]:
    entries: dict[str, list[tuple[str, Mapping[str, Any]]]] = {}
    for key, value in state_rows.items():
        if not isinstance(value, Mapping):
            continue
        entry_source_id = clean_text(value.get("sourceId"))
        if entry_source_id:
            entries.setdefault(entry_source_id, []).append((key, value))
    return entries


def _resolve_retirement_state_entry(
    row: Mapping[str, Any],
    state_rows: Mapping[str, Mapping[str, Any]],
    source_id_entries: Mapping[str, list[tuple[str, Mapping[str, Any]]]],
    active_name_counts: Counter[str],
    *,
    source_id: str,
    primary_key: str,
) -> tuple[str, Mapping[str, Any] | None, str]:
    primary_entry = state_rows.get(primary_key)
    if isinstance(primary_entry, Mapping):
        primary_source_id = clean_text(primary_entry.get("sourceId"))
        if not primary_source_id or primary_source_id == source_id:
            return primary_key, primary_entry, "primary"
    source_id_matches = source_id_entries.get(source_id) or []
    if source_id_matches:
        state_key, entry = max(source_id_matches, key=_state_entry_rank)
        return state_key, entry, "source_id"
    name = clean_text(row.get("name"))
    if name and active_name_counts[name] == 1:
        name_entry = state_rows.get(name)
        if isinstance(name_entry, Mapping):
            return name, name_entry, "unique_name"
    id_entry = state_rows.get(source_id)
    if isinstance(id_entry, Mapping):
        return source_id, id_entry, "source_id_key"
    return primary_key, None, "primary"


def _retirement_policy_source_name(
    adapter: str, source_id: str, primary_key: str, state_key: str
) -> str:
    if primary_key.startswith(_STATIC_SOURCE_PREFIX):
        return primary_key
    if adapter == "static" or source_id.startswith("static:"):
        return f"{_STATIC_SOURCE_PREFIX}{source_id}"
    return state_key


def _quarantine_not_served(prior_entry: Any, now_dt: datetime) -> bool:
    if not isinstance(prior_entry, Mapping):
        return False
    prior_quarantine = parse_datetime(prior_entry.get("quarantinedUntilAt"))
    return prior_quarantine is not None and prior_quarantine > now_dt


def _quarantine_open_skip_reason(
    entry: Mapping[str, Any],
    *,
    now_dt: datetime,
    minimum_minutes: int,
    allow_expired_quarantine: bool = False,
) -> str:
    quarantine_until = parse_datetime(entry.get("quarantinedUntilAt"))
    if quarantine_until is None or (not allow_expired_quarantine and quarantine_until <= now_dt):
        return "quarantine_not_open"
    if minimum_minutes <= 0:
        return ""
    quarantine_started = parse_datetime(entry.get("lastFailureAt"))
    if quarantine_started is None:
        return "quarantine_started_at_missing"
    if now_dt - quarantine_started < timedelta(minutes=minimum_minutes):
        return "quarantine_open_under_minimum"
    return ""


def _is_single_403_or_429_failure(entry: Mapping[str, Any], failure_count: int) -> bool:
    if failure_count > 1:
        return False
    error = clean_text(entry.get("lastError")).lower()
    return any(token in error for token in ("403", "forbidden", "429", "too many requests"))


def _provider_failure_duration_skip_reason(entry: Mapping[str, Any], now_dt: datetime) -> str:
    started = parse_datetime(entry.get("failureStreakStartedAt"))
    if started is None:
        return "failure_streak_started_at_missing"
    if now_dt - started < timedelta(minutes=FETCH_FAILURE_RETIREMENT_MIN_QUARANTINE_MINUTES):
        return "failure_duration_under_minimum"
    return ""


def _quarantine_skip_reason(
    entry: Mapping[str, Any],
    *,
    now_dt: datetime,
    is_static: bool,
    require_open_quarantine_minutes: int,
    allow_expired_quarantine: bool,
) -> str:
    if not is_static:
        return _provider_failure_duration_skip_reason(entry, now_dt)
    if require_open_quarantine_minutes <= 0:
        return ""
    return _quarantine_open_skip_reason(
        entry,
        now_dt=now_dt,
        minimum_minutes=require_open_quarantine_minutes,
        allow_expired_quarantine=allow_expired_quarantine,
    )


def _retirement_skip_reason(
    *,
    policy: Mapping[str, int],
    failure_count: int,
    source_id: str,
    failed_filter: set[str] | None,
    require_quarantine_served: bool,
    require_open_quarantine_minutes: int,
    allow_expired_quarantine: bool = False,
    prior_state_rows: Mapping[str, Mapping[str, Any]] | None,
    state_key: str,
    entry: Mapping[str, Any],
    now_dt: datetime,
    zero_kept_retirement: bool = False,
    is_static: bool = True,
) -> str:
    if _is_single_403_or_429_failure(entry, failure_count):
        return "single_403_or_429"
    if zero_kept_retirement:
        return ""
    if policy["retirementThreshold"] <= 0:
        return "quarantine_below_retirement_policy"
    if failure_count < policy["retirementThreshold"]:
        return "below_retirement_threshold"
    if failed_filter is not None and source_id not in failed_filter:
        return "not_failed_this_run"
    if require_quarantine_served and prior_state_rows is not None:
        if _quarantine_not_served(prior_state_rows.get(state_key), now_dt):
            return "quarantine_not_served"
    return _quarantine_skip_reason(
        entry,
        now_dt=now_dt,
        is_static=is_static,
        require_open_quarantine_minutes=require_open_quarantine_minutes,
        allow_expired_quarantine=allow_expired_quarantine,
    )


def _retirement_candidate(
    row: Mapping[str, Any],
    *,
    source_id: str,
    adapter: str,
    state_key: str,
    state_key_source: str,
    entry: Mapping[str, Any],
    failure_count: int,
    policy: Mapping[str, int],
    zero_kept_retirement: bool = False,
    now_dt: datetime | None = None,
) -> dict[str, Any]:
    name = clean_text(row.get("name"))
    streak_started = parse_datetime(entry.get("failureStreakStartedAt"))
    failure_duration_minutes = (
        max(0, int((now_dt - streak_started).total_seconds() // 60))
        if now_dt is not None and streak_started is not None
        else 0
    )
    return {
        "row": dict(row),
        "sourceId": source_id,
        "sourceName": name,
        "adapter": adapter,
        "stateKey": state_key,
        "stateKeySource": state_key_source,
        "evidence": {
            "sourceId": source_id,
            "sourceName": name,
            "adapter": adapter,
            "sourceStateKey": state_key,
            "sourceStateKeySource": state_key_source,
            "consecutiveFailures": failure_count,
            "consecutiveZeroKept": int(entry.get("consecutiveZeroKept") or 0),
            "zeroKeptRetirementThreshold": ZERO_KEPT_RETIREMENT_THRESHOLD,
            "retirementSignal": (
                "zero_kept_chronic" if zero_kept_retirement else "consecutive_failures"
            ),
            "lastNonEmptyAt": clean_text(entry.get("lastNonEmptyAt")),
            "retirementThreshold": policy["retirementThreshold"],
            "circuitBreakerThreshold": policy["circuitBreakerThreshold"],
            "circuitBreakerCooldownMinutes": policy["circuitBreakerCooldownMinutes"],
            "minimumQuarantineMinutes": FETCH_FAILURE_RETIREMENT_MIN_QUARANTINE_MINUTES,
            "lastStatus": clean_text(entry.get("lastStatus")),
            "lastFailureAt": clean_text(entry.get("lastFailureAt")),
            "failureStreakStartedAt": clean_text(entry.get("failureStreakStartedAt")),
            "failureDurationMinutes": failure_duration_minutes,
            "quarantinedUntilAt": clean_text(entry.get("quarantinedUntilAt")),
            "lastError": clean_text(entry.get("lastError"))[:500],
        },
    }


def _active_name_counts(active_rows: Sequence[Mapping[str, Any]]) -> Counter[str]:
    return Counter(
        clean_text(row.get("name"))
        for row in active_rows
        if isinstance(row, Mapping) and clean_text(row.get("name"))
    )


def select_fetch_failure_retirement_candidates(
    active_rows: Sequence[Mapping[str, Any]],
    state_rows: Mapping[str, Mapping[str, Any]],
    *,
    failures: int,
    cooldown_minutes: int,
    failed_source_ids: set[str] | None = None,
    require_quarantine_served: bool = False,
    require_open_quarantine_minutes: int = 0,
    static_only: bool = False,
    prefiltered_static_source_ids: set[str] | None = None,
    prior_state_rows: Mapping[str, Mapping[str, Any]] | None = None,
    now_iso: str = "",
) -> tuple[list[dict[str, Any]], dict[str, str]]:
    """Active rows past a long quarantine, with their evidence and skip reasons.

    ``state_rows`` holds the source-state entries after the run. A static row's
    failure count normally lives under ``static_source::<id>``, but a row fetched
    inside a provider family can live under its display name or an entry carrying
    its ``sourceId``. Resolve those keys without guessing across duplicate names.
    Provider boards keep the short breaker cycle and must also show a failure
    streak of at least one day across runs before they qualify for a final probe.
    """
    candidates: list[dict[str, Any]] = []
    skipped: dict[str, str] = {}
    failed_filter = _failed_retirement_filter(failed_source_ids)
    prefiltered_ids = {
        clean_text(value) for value in (prefiltered_static_source_ids or set()) if clean_text(value)
    }
    active_name_counts = _active_name_counts(active_rows)
    source_id_entries = _source_id_state_entries(state_rows)
    now_dt = parse_datetime(now_iso) or datetime.now(UTC)
    for row in active_rows:
        if not isinstance(row, Mapping):
            continue
        source_id = clean_text(row.get("id"))
        if not source_id:
            continue
        raw_adapter = clean_text(row.get("adapter")).lower()
        adapter = raw_adapter or "static"
        primary_key = source_state_key_for_registry_row(row)
        is_static = (
            raw_adapter == "static"
            or source_id.startswith("static:")
            or primary_key.startswith(_STATIC_SOURCE_PREFIX)
        )
        if static_only and not is_static:
            skipped[source_id] = "not_static"
            continue
        state_key, entry, state_key_source = _resolve_retirement_state_entry(
            row,
            state_rows,
            source_id_entries,
            active_name_counts,
            source_id=source_id,
            primary_key=primary_key,
        )
        if not isinstance(entry, Mapping):
            skipped[source_id] = "no_state_row"
            continue
        failure_count = int(entry.get("consecutiveFailures") or 0)
        policy_source_name = _retirement_policy_source_name(
            adapter, source_id, primary_key, state_key
        )
        policy = fetch_failure_retirement_policy(
            policy_source_name, failures=failures, cooldown_minutes=cooldown_minutes
        )
        zero_kept_retirement = (
            is_static
            and not clean_text(entry.get("lastNonEmptyAt"))
            and int(entry.get("consecutiveZeroKept") or 0) >= ZERO_KEPT_RETIREMENT_THRESHOLD
        )
        skip_reason = _retirement_skip_reason(
            policy=policy,
            failure_count=failure_count,
            source_id=source_id,
            failed_filter=failed_filter,
            require_quarantine_served=require_quarantine_served,
            require_open_quarantine_minutes=require_open_quarantine_minutes,
            allow_expired_quarantine=is_static and source_id in prefiltered_ids,
            prior_state_rows=prior_state_rows,
            state_key=state_key,
            entry=entry,
            now_dt=now_dt,
            zero_kept_retirement=zero_kept_retirement,
            is_static=is_static,
        )
        if skip_reason:
            skipped[source_id] = skip_reason
            continue
        candidates.append(
            _retirement_candidate(
                row,
                source_id=source_id,
                adapter=adapter,
                state_key=state_key,
                state_key_source=state_key_source,
                entry=entry,
                failure_count=failure_count,
                policy=policy,
                zero_kept_retirement=zero_kept_retirement,
                now_dt=now_dt,
            )
        )
    return candidates, skipped


def _static_probe_url(row: Mapping[str, Any]) -> str:
    for field in _STATIC_PROBE_URL_FIELDS:
        value = clean_text(row.get(field))
        if value.startswith(("http://", "https://")):
            return value
    pages = row.get("pages")
    if isinstance(pages, Sequence):
        for page in pages:
            value = clean_text(page)
            if value.startswith(("http://", "https://")):
                return value
    return ""


def _probe_static_target(
    fetch_text: Callable[[str, int], str], url: str, timeout_s: int
) -> dict[str, Any]:
    try:
        fetch_text(url, int(timeout_s))
        return {
            "kind": "listing",
            "url": url,
            "ok": True,
            "terminalFailure": False,
            "status": 0,
            "error": "",
        }
    except HttpStatusError as exc:
        status = int(getattr(exc, "code", 0) or 0)
        return {
            "kind": "listing",
            "url": url,
            "ok": False,
            "terminalFailure": status in RETIRE_TERMINAL_HTTP_STATUSES,
            "status": status,
            "error": clean_text(str(exc))[:300],
        }
    except Exception as exc:
        return {
            "kind": "listing",
            "url": url,
            "ok": False,
            "terminalFailure": False,
            "status": 0,
            "error": clean_text(str(exc))[:300],
        }


def probe_static_listing(
    row: Mapping[str, Any],
    fetch_text: Callable[[str, int], str],
    *,
    timeout_s: int,
    control: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Fetch one static listing once; only an answered 404/410 is terminal."""
    url = _static_probe_url(row)
    if not url:
        return {
            "mode": "static",
            "complete": False,
            "answered": False,
            "terminal": False,
            "probedAt": utc_now_iso(),
            "control": dict(control or {}),
            "targets": [],
            "error": "static source has no listing URL",
        }
    target = _probe_static_target(fetch_text, url, int(timeout_s))
    return {
        "mode": "static",
        "complete": True,
        "answered": bool(target["ok"]),
        "terminal": bool(target["terminalFailure"]),
        "probedAt": utc_now_iso(),
        "control": dict(control or {}),
        "targets": [target],
        "error": clean_text(target.get("error"))[:800],
    }


def _static_control_probe(fetch_text: Callable[[str, int], str], timeout_s: int) -> dict[str, Any]:
    try:
        fetch_text(STATIC_RETIRE_CONTROL_URL, int(timeout_s))
        return {"url": STATIC_RETIRE_CONTROL_URL, "ok": True, "error": ""}
    except Exception as exc:
        return {
            "url": STATIC_RETIRE_CONTROL_URL,
            "ok": False,
            "error": clean_text(str(exc))[:300],
        }


def _retirement_evidence(
    candidate: Mapping[str, Any], probe: dict[str, Any], *, is_static: bool
) -> dict[str, Any]:
    evidence = dict(candidate.get("evidence") or {})
    if not clean_text(evidence.get("retirementCause")):
        evidence["retirementCause"] = (
            clean_text(evidence.get("retirementSignal")) or "consecutive_failures"
        )
    if not is_static:
        evidence["retirementCause"] = "consecutive_failures"
    evidence["finalProbe"] = probe
    return evidence


def filter_retirement_candidates_by_final_probe(
    candidates: Sequence[Mapping[str, Any]],
    skipped: Mapping[str, str],
    *,
    probe_fetch_text: Callable[[str, int], str] | None,
    probe_timeout_s: int,
) -> tuple[list[dict[str, Any]], dict[str, str]]:
    """Probe each candidate once before retiring; static probes need a live control."""
    kept: list[dict[str, Any]] = []
    next_skipped = dict(skipped)
    static_control: dict[str, Any] | None = None
    control_checked = False
    for candidate in candidates:
        adapter = clean_text(candidate.get("adapter")).lower()
        source_id = clean_text(candidate.get("sourceId"))
        is_static = adapter == "static" or source_id.startswith("static:")
        if probe_fetch_text is None:
            next_skipped[source_id] = "final_probe_unavailable"
            continue
        row = candidate.get("row")
        row_map = row if isinstance(row, Mapping) else {}
        if is_static:
            if not control_checked:
                control_checked = True
                static_control = _static_control_probe(probe_fetch_text, probe_timeout_s)
            if not static_control or not static_control.get("ok"):
                next_skipped[source_id] = "final_probe_control_failed"
                continue
            probe = probe_static_listing(
                row_map,
                probe_fetch_text,
                timeout_s=probe_timeout_s,
                control=static_control,
            )
        else:
            probe = probe_provider_board(row_map, probe_fetch_text, timeout_s=probe_timeout_s)
        if not probe.get("complete"):
            next_skipped[source_id] = "final_probe_no_url"
            continue
        if probe.get("answered"):
            next_skipped[source_id] = "final_probe_answered"
            continue
        if not probe.get("terminal"):
            next_skipped[source_id] = "final_probe_transient"
            continue
        evidence = _retirement_evidence(candidate, probe, is_static=is_static)
        kept.append({**candidate, "evidence": evidence})
    return kept, next_skipped


def select_stuck_static_retirement_candidates(
    active_rows: Sequence[Mapping[str, Any]],
    state_rows: Mapping[str, Mapping[str, Any]],
    *,
    failures: int,
    cooldown_minutes: int,
    now_iso: str = "",
) -> tuple[list[dict[str, Any]], dict[str, str]]:
    """Select active static rows stuck in failure quarantine for at least 24h.

    Rows prefiltered by ``REDUNDANT_STATIC_IF_PROVIDER`` are never fetched again, so
    their quarantine can lapse before the next run. They still use the same retirement
    policy and quarantine age rule; only the expired-quarantine stop is relaxed for them.
    """
    active_dicts = [dict(row) for row in active_rows if isinstance(row, Mapping)]
    prefiltered_ids = redundant_static_source_ids(active_dicts, REDUNDANT_STATIC_IF_PROVIDER)
    return select_fetch_failure_retirement_candidates(
        active_rows,
        state_rows,
        failures=failures,
        cooldown_minutes=cooldown_minutes,
        static_only=True,
        prefiltered_static_source_ids=prefiltered_ids,
        require_open_quarantine_minutes=FETCH_FAILURE_RETIREMENT_MIN_QUARANTINE_MINUTES,
        now_iso=now_iso,
    )


def backup_registry_retirement_files(
    *,
    state_path: Path | None,
    active_path: Path,
    pending_path: Path,
    rejected_path: Path,
    backup_dir: Path,
    stamp_source: str = "",
) -> Path:
    """Back up retirement inputs (state, registry exports, SQLite DB) + manifest."""
    backup_dir = Path(backup_dir)
    backup_dir.mkdir(parents=True, exist_ok=True)
    stamp_dt = parse_datetime(stamp_source) or datetime.now(UTC)
    stamp = stamp_dt.strftime("%Y%m%dT%H%M%SZ")
    copied: list[dict[str, Any]] = []

    def file_sha256(path: Path) -> str:
        digest = hashlib.sha256()
        with path.open("rb") as handle:
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(chunk)
        return digest.hexdigest()

    def copy_if_exists(label: str, candidate: Path | None) -> None:
        if candidate is None or not candidate.exists():
            return
        destination = backup_dir / f"{stamp}-{candidate.name}"
        shutil.copy2(candidate, destination)
        copied.append(
            {
                "label": label,
                "source": str(candidate),
                "backup": str(destination),
                "sha256": file_sha256(destination),
                "bytes": int(destination.stat().st_size),
            }
        )

    file_pairs: list[tuple[str, Path]] = [
        ("registry_active", active_path),
        ("registry_pending", pending_path),
        ("registry_rejected", rejected_path),
        ("registry_tombstones", active_path.with_name("source-registry-tombstones.json")),
    ]
    if state_path is not None:
        file_pairs.insert(0, ("state", state_path))
    for label, path in file_pairs:
        copy_if_exists(label, path)
        copy_if_exists(f"{label}_gzip", Path(str(path) + ".gz"))
    data_dir = active_path.resolve().parent
    sqlite_info: dict[str, Any] = {}
    db_source = data_dir / DEFAULT_DB_NAME
    if db_source.is_file():
        db_backup = backup_dir / f"{stamp}-{DEFAULT_DB_NAME}"
        quick_check = copy_sqlite_database(db_source, db_backup)
        sqlite_entry = {
            "label": "sqlite_registry_db",
            "source": str(db_source),
            "backup": str(db_backup),
            "sha256": file_sha256(db_backup),
            "bytes": int(db_backup.stat().st_size),
            "quickCheck": quick_check,
        }
        copied.append(sqlite_entry)
        sqlite_info = {
            "source": str(db_source),
            "backup": str(db_backup),
            "quickCheck": quick_check,
            "sha256": sqlite_entry["sha256"],
        }
    manifest = backup_dir / f"registry-retirement-backup.{stamp}.json"
    manifest.write_text(
        json.dumps(
            {
                "createdAt": stamp_dt.isoformat(),
                "statePath": str(state_path) if state_path is not None else "",
                "activePath": str(active_path),
                "pendingPath": str(pending_path),
                "rejectedPath": str(rejected_path),
                "files": copied,
                "sqlite": sqlite_info,
                "applied": False,
                "appliedAt": "",
            },
            indent=2,
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    return manifest


def mark_retirement_backup_applied(manifest_path: Path | str, *, applied_at: str = "") -> bool:
    """Record that the change guarded by this pre-change backup was applied."""
    path = Path(manifest_path)
    try:
        manifest = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return False
    if not isinstance(manifest, dict):
        return False
    manifest["applied"] = True
    manifest["appliedAt"] = clean_text(applied_at) or utc_now_iso()
    temp_path = path.with_name(f"{path.name}.tmp")
    try:
        temp_path.write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")
        os.replace(temp_path, path)
    except OSError:
        temp_path.unlink(missing_ok=True)
        return False
    return True


def apply_retirement_candidates(
    *,
    candidates: Sequence[Mapping[str, Any]],
    active_path: Path,
    pending_path: Path,
    rejected_path: Path,
    retired_by: str,
    retired_at: str,
    reason: str = REGISTRY_REASON_FETCH_FAILURE_RETIRE,
    source_state_payload: Mapping[str, Any] | None = None,
    snapshot: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Transition candidates and publish the retirement delta to the authority."""
    retired_rows = [
        transition_fetch_failure_retire(
            dict(candidate["row"]),
            retired_by=retired_by,
            at=retired_at,
            evidence=candidate["evidence"],
        )
        for candidate in candidates
    ]
    delta_kwargs: dict[str, Any] = {}
    if snapshot:
        delta_kwargs = {
            "current_state": snapshot.get("current"),
            "current_tombstones": snapshot.get("tombstones"),
            "current_state_signature": snapshot.get("signature"),
            "current_generation": snapshot.get("generation"),
            "current_storage_snapshot": snapshot.get("storage_snapshot"),
            "current_metadata_cache": snapshot.get("metadata_cache"),
            "current_source_state_payload": snapshot.get("source_state_payload"),
        }
        if snapshot.get("source_state_payload") is not None:
            source_state_payload = snapshot.get("source_state_payload")
    next_state, result, authority = apply_registry_retirement_delta_to_authority(
        active_path=active_path,
        pending_path=pending_path,
        rejected_path=rejected_path,
        retired_rows=retired_rows,
        reason=reason,
        source_state_payload=source_state_payload,
        **delta_kwargs,
    )
    return {
        "retiredRows": retired_rows,
        "nextState": next_state,
        "result": result,
        "authority": authority,
    }


def build_fetch_failure_retirement_summary(
    *,
    candidates: Sequence[Mapping[str, Any]],
    skipped: Mapping[str, str],
    before: Mapping[str, int],
    failures: int,
    cooldown_minutes: int,
) -> dict[str, Any]:
    policy = fetch_failure_retirement_policy(
        _STATIC_SOURCE_PREFIX,
        failures=failures,
        cooldown_minutes=cooldown_minutes,
    )
    return {
        "policy": {
            "reason": REGISTRY_REASON_FETCH_FAILURE_RETIRE,
            "minimumQuarantineMinutes": FETCH_FAILURE_RETIREMENT_MIN_QUARANTINE_MINUTES,
            "zeroKeptRetirementThreshold": ZERO_KEPT_RETIREMENT_THRESHOLD,
            **policy,
        },
        "requested": len(candidates),
        "retired": 0,
        "skippedReasons": dict(sorted(Counter(skipped.values()).items())),
        "before": dict(before),
        "after": dict(before),
        "authority": "unchanged",
        "retiredSourceIds": [],
        "evidenceSample": [dict(candidate["evidence"]) for candidate in candidates[:10]],
    }


def _readback_error(
    *,
    readback_view: Mapping[str, Any],
    retired_ids: Sequence[str],
    retired_at: str,
    retired_by: str,
    expected_retired: int,
) -> str:
    active_ids = {
        clean_text(row.get("id"))
        for row in readback_view.get("active") or []
        if isinstance(row, Mapping)
    }
    pending_by_id: dict[str, dict[str, Any]] = {
        clean_text(row.get("id")): dict(row)
        for row in readback_view.get("pending") or []
        if isinstance(row, Mapping)
    }
    retired_id_set = {source_id for source_id in retired_ids if source_id}
    still_active = sorted(retired_id_set & active_ids)
    missing_pending: list[str] = []
    bad_pending: list[str] = []
    for source_id in sorted(retired_id_set):
        row = pending_by_id.get(source_id)
        if row is None:
            missing_pending.append(source_id)
            continue
        if not (
            is_hidden_from_default(row)
            and str(row.get("pendingReason") or "") == REGISTRY_REASON_FETCH_FAILURE_RETIRE
            and str(row.get("retiredReason") or "") == REGISTRY_REASON_FETCH_FAILURE_RETIRE
            and str(row.get("retiredAt") or "") == retired_at
            and str(row.get("retiredBy") or "") == retired_by
            and isinstance(row.get("retirementEvidence"), dict)
        ):
            bad_pending.append(source_id)
    if (
        int(expected_retired) != len(retired_id_set)
        or still_active
        or missing_pending
        or bad_pending
    ):
        return (
            "read-back mismatch: "
            f"retired={expected_retired} still_active={still_active[:3]} "
            f"missing_pending={missing_pending[:3]} bad_pending={bad_pending[:3]}"
        )
    return ""


def _validate_retirement_apply_request(
    *,
    apply: bool,
    require_expect_count: bool,
    expect_count: int | None,
    candidates: Sequence[Mapping[str, Any]],
) -> None:
    if not apply:
        return
    if require_expect_count and expect_count is None:
        raise ValueError("--apply requires --expect-count <n>")
    if expect_count is not None and int(expect_count) != len(candidates):
        raise ValueError(
            f"plan size {len(candidates)} does not match --expect-count {expect_count}"
        )


def retire_stuck_static_sources(
    *,
    active_path: Path,
    pending_path: Path,
    rejected_path: Path,
    state_path: Path | None = None,
    source_state_rows: Mapping[str, Mapping[str, Any]] | None = None,
    failures: int,
    cooldown_minutes: int,
    now_iso: str = "",
    apply: bool = False,
    expect_count: int | None = None,
    require_expect_count: bool = False,
    retired_by: str = "jobs_pipeline_startup",
    reason: str = REGISTRY_REASON_FETCH_FAILURE_RETIRE,
    backup_dir: Path | None = None,
    applied_state_out: dict[str, Any] | None = None,
    probe_fetch_text: Callable[[str, int], str] | None = None,
    probe_timeout_s: int = 15,
) -> dict[str, Any]:
    """Shared start-of-run/tool entrypoint for stuck static-source retirement.

    With ``apply=False`` it only plans. With ``apply=True`` it backs up the
    retirement inputs when ``backup_dir`` is set, transitions active rows to
    hidden pending through the registry authority, and verifies the read-back.
    When the pipeline supplies ``probe_fetch_text``, every candidate first passes
    a live control probe and a target probe; a page that still answers is kept.
    """
    if source_state_rows is None:
        raise ValueError("source_state_rows is required")
    retired_at = clean_text(now_iso) or utc_now_iso()
    active_path = Path(active_path)
    pending_path = Path(pending_path)
    rejected_path = Path(rejected_path)
    source_state_payload = {"sources": source_state_rows}
    snapshot: dict[str, Any] = {}
    view_before, authority_before = load_registry_read_view(
        active_path=active_path,
        pending_path=pending_path,
        rejected_path=rejected_path,
        source_state_payload=source_state_payload,
        snapshot_out=snapshot,
    )
    active_rows = [dict(row) for row in view_before.get("active") or [] if isinstance(row, Mapping)]
    candidates, skipped = select_stuck_static_retirement_candidates(
        active_rows,
        source_state_rows,
        failures=failures,
        cooldown_minutes=cooldown_minutes,
        now_iso=retired_at,
    )
    if probe_fetch_text is not None:
        candidates, skipped = filter_retirement_candidates_by_final_probe(
            candidates,
            skipped,
            probe_fetch_text=probe_fetch_text,
            probe_timeout_s=probe_timeout_s,
        )
    before = registry_view_counts(view_before)
    summary = build_fetch_failure_retirement_summary(
        candidates=candidates,
        skipped=skipped,
        before=before,
        failures=failures,
        cooldown_minutes=cooldown_minutes,
    )
    result_payload: dict[str, Any] = {
        "summary": summary,
        "candidates": candidates,
        "skipped": skipped,
        "backupPath": "",
        "authorityBefore": authority_before,
        "authorityAfter": authority_before,
        "applied": False,
    }
    _validate_retirement_apply_request(
        apply=apply,
        require_expect_count=require_expect_count,
        expect_count=expect_count,
        candidates=candidates,
    )
    if not apply or not candidates:
        return result_payload
    backup_path = ""
    if backup_dir is not None:
        backup_path = str(
            backup_registry_retirement_files(
                state_path=Path(state_path) if state_path is not None else None,
                active_path=active_path,
                pending_path=pending_path,
                rejected_path=rejected_path,
                backup_dir=Path(backup_dir),
                stamp_source=retired_at,
            )
        )
    applied = apply_retirement_candidates(
        candidates=candidates,
        active_path=active_path,
        pending_path=pending_path,
        rejected_path=rejected_path,
        retired_by=retired_by,
        retired_at=retired_at,
        reason=reason,
        source_state_payload=source_state_payload,
        snapshot=snapshot,
    )
    result = applied["result"]
    matched_identities = {clean_text(identity) for identity in result.get("matchedSourceIds") or []}
    retired_source_ids = [
        clean_text(candidate["sourceId"])
        for candidate in candidates
        if source_identity(candidate["row"]) in matched_identities
    ]
    readback_view = applied["nextState"]
    authority_after = applied["authority"]
    if applied_state_out is not None:
        applied_state_out["state"] = readback_view
    summary["retired"] = int(result.get("retired") or 0)
    summary["retiredSourceIds"] = retired_source_ids
    summary["after"] = registry_view_counts(readback_view)
    summary["authority"] = applied["authority"]
    if backup_path:
        summary["backupManifest"] = backup_path
    missing = [clean_text(source_id) for source_id in result.get("missingActiveIds") or []]
    if missing:
        summary["missingActiveIds"] = missing
    readback_error = _readback_error(
        readback_view=readback_view,
        retired_ids=retired_source_ids,
        retired_at=retired_at,
        retired_by=retired_by,
        expected_retired=len(candidates),
    )
    if readback_error:
        summary["readbackError"] = readback_error
    if backup_path and not readback_error and int(summary.get("retired") or 0) > 0:
        mark_retirement_backup_applied(backup_path, applied_at=retired_at)
    result_payload.update(
        {
            "backupPath": backup_path,
            "authorityAfter": authority_after,
            "applied": True,
        }
    )
    return result_payload


def _merged_retired_source_ids(
    startup_summary: Mapping[str, Any], finalize_summary: Mapping[str, Any]
) -> list[str]:
    combined: list[str] = []
    seen: set[str] = set()
    for source_summary in (startup_summary, finalize_summary):
        for source_id in source_summary.get("retiredSourceIds") or []:
            cleaned = clean_text(source_id)
            if cleaned and cleaned not in seen:
                seen.add(cleaned)
                combined.append(cleaned)
    return combined


def _merged_skip_reasons(
    startup_summary: Mapping[str, Any], finalize_summary: Mapping[str, Any]
) -> dict[str, int]:
    skipped_counts: Counter[str] = Counter()
    for source_summary in (startup_summary, finalize_summary):
        for reason, count in (source_summary.get("skippedReasons") or {}).items():
            skipped_counts[str(reason)] += int(count or 0)
    return dict(sorted(skipped_counts.items()))


def _merged_evidence_sample(
    startup_summary: Mapping[str, Any], finalize_summary: Mapping[str, Any]
) -> list[Any]:
    evidence: list[Any] = []
    for source_summary in (startup_summary, finalize_summary):
        evidence.extend(source_summary.get("evidenceSample") or [])
    return evidence[:10]


def _merged_after_summary(
    startup_summary: Mapping[str, Any],
    finalize_summary: Mapping[str, Any],
    *,
    startup_retired: int,
    finalize_retired: int,
) -> Any:
    if (
        finalize_summary.get("error")
        and startup_retired
        and not finalize_retired
        and isinstance(startup_summary.get("after"), Mapping)
    ):
        return startup_summary.get("after") or {}
    return finalize_summary.get("after") or startup_summary.get("after") or {}


def _merged_authority(
    startup_summary: Mapping[str, Any],
    finalize_summary: Mapping[str, Any],
    *,
    startup_retired: int,
    finalize_retired: int,
) -> str:
    finalize_authority = finalize_summary.get("authority")
    startup_authority = startup_summary.get("authority")
    if finalize_retired or not startup_retired:
        return str(finalize_authority or startup_authority or "unchanged")
    if str(finalize_authority or "unchanged") == "unchanged":
        return str(startup_authority or "unchanged")
    return str(finalize_authority or startup_authority or "unchanged")


def _attach_merge_diagnostics(
    merged: dict[str, Any],
    startup_summary: Mapping[str, Any],
    finalize_summary: Mapping[str, Any],
) -> None:
    for key in (
        "error",
        "registryViewError",
        "readbackError",
        "missingActiveIds",
        "backupManifest",
        "refreshError",
    ):
        if key in finalize_summary:
            merged[key] = finalize_summary[key]
        elif key in startup_summary:
            merged[key] = startup_summary[key]


def merge_registry_retirement_summaries(
    startup_retirement: Mapping[str, Any] | None,
    finalize_retirement: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Combine start-of-run and fetch-time retirement summaries for the report."""
    finalize_summary = dict(finalize_retirement or {})
    if not startup_retirement:
        return finalize_summary
    startup_summary = dict(startup_retirement)
    startup_retired = int(startup_summary.get("retired") or 0)
    finalize_retired = int(finalize_summary.get("retired") or 0)
    before = startup_summary.get("before") or finalize_summary.get("before") or {}
    after = _merged_after_summary(
        startup_summary,
        finalize_summary,
        startup_retired=startup_retired,
        finalize_retired=finalize_retired,
    )
    merged: dict[str, Any] = {
        "policy": finalize_summary.get("policy") or startup_summary.get("policy") or {},
        "requested": int(startup_summary.get("requested") or 0)
        + int(finalize_summary.get("requested") or 0),
        "retired": startup_retired + finalize_retired,
        "retiredSourceIds": _merged_retired_source_ids(startup_summary, finalize_summary),
        "skippedReasons": _merged_skip_reasons(startup_summary, finalize_summary),
        "before": dict(before) if isinstance(before, Mapping) else {},
        "after": dict(after) if isinstance(after, Mapping) else {},
        "authority": _merged_authority(
            startup_summary,
            finalize_summary,
            startup_retired=startup_retired,
            finalize_retired=finalize_retired,
        ),
        "evidenceSample": _merged_evidence_sample(startup_summary, finalize_summary),
        "startup": startup_summary,
        "finalize": finalize_summary,
    }
    _attach_merge_diagnostics(merged, startup_summary, finalize_summary)
    return merged
