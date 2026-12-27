"""Rotating probe budget for speculative provider-pattern rows.

A speculative pattern row scores 14 and sits below the probe threshold by design.
The budget spends a bounded number of probes per run on those rows, least recently
attempted first, so the pool rotates instead of the same rows being refused every run.

The attempt log is a small JSON file beside the other discovery artifacts. It stores
only ``lastAttemptAt`` and an attempt count per source identity. It is not registry
state and it never approves or demotes a source.

AI boundary owns: pattern budget selection order and the bounded attempt log.
AI boundary implement in: this leaf; probe routing stays in orchestrator_generation.py.
AI boundary search before contracts: discovery config thresholds, orchestrator
generation routing, and discovery report summary fields.
AI boundary verify: ``python -m pytest tests/source_discovery/test_pattern_probe_budget.py``.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from src.source_registry import save_json_atomic, source_identity

from .probe_failure_memory import memory_retention_days

PATTERN_PROBE_STATE_FILENAME = "source-discovery-pattern-probe-state.json"
PATTERN_PROBE_STATE_SCHEMA_VERSION = 1
_MAX_ATTEMPT_ENTRIES = 20_000
_MISSING_AGE = "9999"


def state_path(data_dir: Path) -> Path:
    """Attempt-log location for a data dir."""
    return Path(data_dir) / PATTERN_PROBE_STATE_FILENAME


def _parse_ts(value: Any) -> datetime | None:
    text = str(value or "").strip()
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


def load_attempts(path: Path) -> dict[str, dict[str, Any]]:
    """Read the attempt log. A missing or malformed file means no attempts yet."""
    try:
        payload = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    rows = payload.get("rows") if isinstance(payload, dict) else None
    if not isinstance(rows, dict):
        return {}
    return {
        str(key): dict(value)
        for key, value in rows.items()
        if str(key).strip() and isinstance(value, dict)
    }


def _last_attempt_at(
    row: dict[str, Any],
    *,
    identity: str,
    attempts: dict[str, dict[str, Any]],
    prior_by_id: dict[str, dict[str, Any]],
) -> str:
    prior = prior_by_id.get(identity) or {}
    values = [
        (attempts.get(identity) or {}).get("lastAttemptAt"),
        prior.get("lastProbedAt"),
        row.get("lastProbedAt"),
    ]
    return max((str(value) for value in values if str(value or "").strip()), default="")


def _first_seen_at(
    row: dict[str, Any],
    *,
    identity: str,
    prior_by_id: dict[str, dict[str, Any]],
) -> str:
    prior = prior_by_id.get(identity) or {}
    for value in (
        prior.get("discoveredAt"),
        prior.get("firstDeferredAt"),
        prior.get("firstSeenAt"),
        row.get("discoveredAt"),
        row.get("firstDeferredAt"),
        row.get("firstSeenAt"),
    ):
        text = str(value or "").strip()
        if text:
            return text
    return _MISSING_AGE


def unattempted_count(rows: list[dict[str, Any]], attempts: dict[str, dict[str, Any]]) -> int:
    """Rows with no recorded attempt yet: the backlog still waiting to clear."""
    return sum(1 for row in rows if source_identity(row) not in attempts)


def oldest_waiting_at(
    rows: list[dict[str, Any]],
    *,
    attempts: dict[str, dict[str, Any]],
    prior_by_id: dict[str, dict[str, Any]],
) -> str:
    """Oldest first-seen stamp among rows still unattempted ("" when unknown)."""
    stamps: list[str] = []
    for row in rows:
        identity = source_identity(row)
        if identity in attempts:
            continue
        stamp = _first_seen_at(row, identity=identity, prior_by_id=prior_by_id)
        if stamp and stamp != _MISSING_AGE:
            stamps.append(stamp)
    if not stamps:
        return ""
    parsed = [(parsed_ts, stamp) for stamp in stamps if (parsed_ts := _parse_ts(stamp))]
    if parsed:
        return min(parsed, key=lambda item: item[0])[1]
    return min(stamps)


def oldest_deferred_at(
    rows: list[dict[str, Any]],
    *,
    attempts: dict[str, dict[str, Any]],
    prior_by_id: dict[str, dict[str, Any]],
) -> str:
    """Oldest rotation stamp among leftover rows: last attempt, else first seen."""
    stamps: list[str] = []
    for row in rows:
        identity = source_identity(row)
        stamp = _last_attempt_at(
            row,
            identity=identity,
            attempts=attempts,
            prior_by_id=prior_by_id,
        ) or _first_seen_at(row, identity=identity, prior_by_id=prior_by_id)
        if stamp and stamp != _MISSING_AGE:
            stamps.append(stamp)
    if not stamps:
        return ""
    parsed = [(parsed_ts, stamp) for stamp in stamps if (parsed_ts := _parse_ts(stamp))]
    if parsed:
        return min(parsed, key=lambda item: item[0])[1]
    return min(stamps)


def select_rows(
    rows: list[dict[str, Any]],
    *,
    limit: int,
    attempts: dict[str, dict[str, Any]],
    prior_by_id: dict[str, dict[str, Any]],
) -> list[dict[str, Any]]:
    """Pick up to ``limit`` rows: never attempted first, then oldest candidate.

    The input order is the candidate discovery order; it is the fallback age
    order when no first-seen timestamp exists yet.
    """
    if limit <= 0:
        return []
    indexed = list(enumerate(rows))
    indexed.sort(
        key=lambda item: (
            _last_attempt_at(
                item[1],
                identity=source_identity(item[1]),
                attempts=attempts,
                prior_by_id=prior_by_id,
            ),
            _first_seen_at(
                item[1],
                identity=source_identity(item[1]),
                prior_by_id=prior_by_id,
            ),
            item[0],
        )
    )
    return [row for _, row in indexed[:limit]]


def record_attempts(path: Path, rows: list[dict[str, Any]], *, at: str) -> None:
    """Record one attempt for each picked row and prune the log."""
    if not rows:
        return
    attempts = load_attempts(path)
    for row in rows:
        identity = source_identity(row)
        if not identity:
            continue
        previous = attempts.get(identity) or {}
        attempts[identity] = {
            "lastAttemptAt": at,
            "attempts": int(previous.get("attempts") or 0) + 1,
        }

    cutoff = _parse_ts(at)
    if cutoff is not None:
        cutoff -= timedelta(days=memory_retention_days())
        attempts = {
            key: value
            for key, value in attempts.items()
            if (_parse_ts(value.get("lastAttemptAt")) or cutoff) >= cutoff
        }
    if len(attempts) > _MAX_ATTEMPT_ENTRIES:
        newest = sorted(
            attempts.items(),
            key=lambda item: str(item[1].get("lastAttemptAt") or ""),
            reverse=True,
        )[:_MAX_ATTEMPT_ENTRIES]
        attempts = dict(newest)

    save_json_atomic(
        Path(path),
        {
            "schemaVersion": PATTERN_PROBE_STATE_SCHEMA_VERSION,
            "updatedAt": at,
            "rows": attempts,
        },
    )
