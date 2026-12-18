"""One-time registry data fixes for astragon twins and Critical Reflex routing.

Startup runs this after the Riot/11 Bit cutover migration. It removes the
duplicate apex astragon seed row in favor of the canonical www row, moves
Critical Reflex from the generic static page to its BambooHR board, records
tombstones for both retired rows, and writes a migration marker after a
verified backup-first write. Once applied it is a no-op.
"""

from __future__ import annotations

import copy
import sqlite3
from collections.abc import Callable
from pathlib import Path
from typing import Any

from src.bridge import source_registry_seed_sync as seed_sync
from src.bridge.registry_tombstones import add_tombstone
from src.source_registry import (
    REGISTRY_CORRUPT_READ_STATUSES,
    load_json_array_with_status,
    save_json_atomic,
)
from src.source_registry_io import save_registry_state_atomic, source_registry_bucket_paths
from src.source_registry_write_lock import (
    SourceRegistryWriteLockTimeout,
    source_registry_write_lock,
)

MIGRATION_ID = "astragon_dedupe_and_critical_reflex_bamboohr_v1"

ASTAGON_WWW_ID = "static:listing_url:https://www.astragon.com/company/vacancies"
ASTAGON_APEX_ID = "static:listing_url:https://astragon.com/company/vacancies"
CRITICAL_REFLEX_BAMBOOHR_ID = "bamboohr:listing_url:https://criticalreflex.bamboohr.com/careers"
CRITICAL_REFLEX_STATIC_ID = "static:listing_url:https://criticalreflex.com/jobs"

ASTAGON_WWW_ROW: dict[str, Any] = {
    "name": "astragon Development (Team17) (GameDevMap)",
    "studio": "astragon Development (Team17)",
    "company": "astragon Development (Team17)",
    "adapter": "static",
    "pages": ["https://www.astragon.com/company/vacancies"],
    "listing_url": "https://www.astragon.com/company/vacancies",
    "nlPriority": False,
    "discoveryMethod": "gamedevmap",
    "discoveryStage": "generic_static",
    "careersUrl": "https://www.astragon.com/company/vacancies",
    "evidenceSource": "gamedevmap",
    "evidenceTypes": [
        "gamedevmap_careers_url",
        "gamedevmap_directory",
        "gamedevmap_category",
        "gamedevmap_ai_reviewed",
        "gamedevmap_homepage_fetch",
    ],
    "evidenceScore": 40,
    "weakSignal": False,
    "enabledByDefault": True,
    "sourceDirectory": "gamedevmap",
    "sourceDirectoryUrl": "https://www.gamedevmap.com/index.php",
    "sourceDirectoryEntryUrl": (
        "https://www.gamedevmap.com/index.php?query=astragon+Development+"
        "%28Team17%29&exact=1&type=Developer+and+Publisher&country=Germany"
        "&state=North+Rhine-Westphalia&city=Dusseldorf"
    ),
    "sourceDirectoryCategories": ["Developer and Publisher"],
    "sourceDirectoryLocation": "Dusseldorf, North Rhine-Westphalia, Germany",
    "sourceDirectoryDuplicateCount": 1,
    "sourceDirectoryCity": "Dusseldorf",
    "sourceDirectoryState": "North Rhine-Westphalia",
    "sourceDirectoryCountry": "Germany",
    "sourceDirectoryAiResponse": "Correct (Manual Review)",
    "sourceDirectoryComments": "Verified as gaming site by Gemini.",
    "id": ASTAGON_WWW_ID,
    "score": 24,
    "reasons": ["evidence_signal", "live_jobs_detected"],
    "sampleCount": 4,
    "jobsFound": 4,
    "confidence": "medium",
    "discoveredAt": "2026-04-26T19:53:28.514169+00:00",
    "lastProbedAt": "2026-04-26T19:53:28.514169+00:00",
    "deferred": True,
    "candidateState": "live",
    "rankScore": 51,
    "rankReasons": ["medium_confidence", "jobs_found_bonus", "evidence_rank_bonus"],
    "promotionLane": "manual_review",
    "approvedAt": "2026-04-26T19:53:28.514169+00:00",
    "approvedBy": "registry_migration_v2",
    "liveAt": "2026-04-26T19:53:28.514169+00:00",
    "quarantinedAt": "",
    "quarantineReason": "",
    "deferCount": 1,
    "firstDeferredAt": "2026-04-26T20:23:21.020522+00:00",
    "lastDeferredAt": "2026-04-26T20:23:21.020522+00:00",
    "probeStatus": "ok",
    "probeDurationMs": 89,
    "prevalidatedDiscovery": True,
    "gamedevmapAuditValidated": True,
    "deferReason": "adapter_cap",
    "dropStage": "deferred_by_cap",
    "dropReason": "adapter_cap",
    "registryState": "active",
    "pendingReason": "",
    "stateChangedAt": "2026-04-26T20:23:21.870094+00:00",
    "stateChangedBy": "discovery_auto_approve",
    "lastPromotedAt": "2026-04-26T20:23:21.870094+00:00",
    "lastDemotedAt": "",
    "promotionReason": "cap_deferred_jobs_found",
}

CRITICAL_REFLEX_BAMBOOHR_ROW: dict[str, Any] = {
    "name": "Critical Reflex (BambooHR)",
    "studio": "Critical Reflex",
    "company": "Critical Reflex",
    "adapter": "bamboohr",
    "pages": ["https://criticalreflex.bamboohr.com/careers"],
    "listing_url": "https://criticalreflex.bamboohr.com/careers",
    "nlPriority": False,
    "discoveryMethod": "gamedevmap",
    "discoveryStage": "web_provider",
    "careersUrl": "https://criticalreflex.bamboohr.com/careers",
    "evidenceSource": "gamedevmap",
    "evidenceTypes": [
        "gamedevmap_careers_url",
        "gamedevmap_directory",
        "gamedevmap_category",
        "gamedevmap_ai_reviewed",
        "gamedevmap_homepage_fetch",
    ],
    "evidenceScore": 40,
    "weakSignal": False,
    "enabledByDefault": True,
    "sourceDirectory": "gamedevmap",
    "sourceDirectoryUrl": "https://www.gamedevmap.com/index.php",
    "sourceDirectoryEntryUrl": (
        "https://www.gamedevmap.com/index.php?query=Critical+Reflex&exact=1"
        "&type=Publisher&country=Cyprus&state=Nicosia&city=Nicosia"
    ),
    "sourceDirectoryCategories": ["Publisher"],
    "sourceDirectoryLocation": "Nicosia, Cyprus",
    "sourceDirectoryDuplicateCount": 1,
    "sourceDirectoryCity": "Nicosia",
    "sourceDirectoryState": "Nicosia",
    "sourceDirectoryCountry": "Cyprus",
    "sourceDirectoryAiResponse": "Correct (Gaming)",
    "sourceDirectoryComments": "Verified as gaming site by Gemini.",
    "id": CRITICAL_REFLEX_BAMBOOHR_ID,
    "score": 23,
    "reasons": ["evidence_signal", "live_jobs_detected"],
    "sampleCount": 3,
    "jobsFound": 3,
    "confidence": "medium",
    "discoveredAt": "2026-04-26T19:55:05.722898+00:00",
    "lastProbedAt": "2026-04-26T19:55:05.722898+00:00",
    "deferred": True,
    "candidateState": "live",
    "rankScore": 47,
    "rankReasons": ["medium_confidence", "jobs_found_bonus", "evidence_rank_bonus"],
    "promotionLane": "manual_review",
    "approvedAt": "2026-04-26T19:55:05.722898+00:00",
    "approvedBy": "registry_migration_v2",
    "liveAt": "2026-04-26T19:55:05.722898+00:00",
    "quarantinedAt": "",
    "quarantineReason": "",
    "deferCount": 1,
    "firstDeferredAt": "2026-04-26T20:23:21.020522+00:00",
    "lastDeferredAt": "2026-04-26T20:23:21.020522+00:00",
    "probeStatus": "ok",
    "probeDurationMs": 173,
    "prevalidatedDiscovery": True,
    "gamedevmapAuditValidated": True,
    "deferReason": "adapter_cap",
    "dropStage": "deferred_by_cap",
    "dropReason": "adapter_cap",
    "registryState": "active",
    "pendingReason": "",
    "stateChangedAt": "2026-04-26T20:23:21.870094+00:00",
    "stateChangedBy": "discovery_auto_approve",
    "lastPromotedAt": "2026-04-26T20:23:21.870094+00:00",
    "lastDemotedAt": "",
    "promotionReason": "cap_deferred_jobs_found",
}

CANONICAL_ACTIVE_ROWS: tuple[dict[str, Any], ...] = (
    ASTAGON_WWW_ROW,
    CRITICAL_REFLEX_BAMBOOHR_ROW,
)
CANONICAL_BY_ID: dict[str, dict[str, Any]] = {str(row["id"]): row for row in CANONICAL_ACTIVE_ROWS}
RETIRED_ROWS: dict[str, dict[str, str]] = {
    ASTAGON_APEX_ID: {
        "coveredBySourceId": ASTAGON_WWW_ID,
        "reason": "duplicate astragon listing covered by canonical www row",
    },
    CRITICAL_REFLEX_STATIC_ID: {
        "coveredBySourceId": CRITICAL_REFLEX_BAMBOOHR_ID,
        "reason": "Critical Reflex moved to its BambooHR board",
    },
}

_IDENTITY_FIELDS = ("id", "name", "studio", "company", "listing_url", "careersUrl", "api_url")
_DOMAIN_TOKENS = ("astragon.com", "criticalreflex.com", "criticalreflex.bamboohr.com")


def _failure_receipt(
    code: str,
    error: str,
    *,
    backup_path: str = "",
    status: str = "failed",
    **extra: Any,
) -> dict[str, Any]:
    receipt = {
        "ok": False,
        "status": status,
        "migrationId": MIGRATION_ID,
        "changed": False,
        "changedCount": 0,
        "addedActiveRows": [],
        "updatedActiveRows": [],
        "removedInactiveRows": [],
        "retiredRows": [],
        "tombstonedIds": [],
        "backupPath": backup_path,
        "verification": None,
        "errorCode": code,
        "error": error,
    }
    receipt.update(extra)
    return receipt


def _empty_plan() -> dict[str, Any]:
    return {
        "changedCount": 0,
        "addedActiveRows": [],
        "updatedActiveRows": [],
        "removedInactiveRows": [],
        "retiredRows": [],
        "tombstonedIds": [],
        "conflicts": [],
    }


def _success_receipt(
    plan: dict[str, Any], *, applied: bool, backup_dir: Path | None = None
) -> dict[str, Any]:
    return {
        "ok": True,
        "status": "applied" if applied else "noop",
        "migrationId": MIGRATION_ID,
        "changed": bool(applied and plan["changedCount"]),
        "changedCount": int(plan["changedCount"]) if applied else 0,
        "addedActiveRows": plan["addedActiveRows"] if applied else [],
        "updatedActiveRows": plan["updatedActiveRows"] if applied else [],
        "removedInactiveRows": plan["removedInactiveRows"] if applied else [],
        "retiredRows": plan["retiredRows"] if applied else [],
        "tombstonedIds": plan["tombstonedIds"] if applied else [],
        "backupPath": str(backup_dir) if backup_dir else "",
        "verification": {"ok": True} if applied else None,
        "errorCode": "",
        "error": "",
    }


def _migration_applied(data_dir: Path) -> bool:
    applied = seed_sync._load_marker(data_dir).get("appliedMigrations")
    return isinstance(applied, dict) and MIGRATION_ID in applied


def _write_marker(data_dir: Path, *, now_iso: str, backup_dir: Path) -> None:
    marker = seed_sync._load_marker(data_dir)
    applied = marker.get("appliedMigrations")
    migrations = dict(applied) if isinstance(applied, dict) else {}
    migrations[MIGRATION_ID] = {"appliedAt": now_iso, "backupPath": str(backup_dir)}
    save_json_atomic(
        seed_sync._marker_path(data_dir),
        {**marker, "schemaVersion": 1, "appliedMigrations": migrations},
    )
    verified = seed_sync._load_marker(data_dir).get("appliedMigrations")
    if not isinstance(verified, dict) or MIGRATION_ID not in verified:
        raise ValueError("migration marker was not persisted")


def _load_state(
    data_dir: Path,
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, str]]:
    active, pending, rejected = source_registry_bucket_paths(data_dir)
    state: dict[str, list[dict[str, Any]]] = {}
    statuses: dict[str, str] = {}
    for bucket, path in zip(seed_sync._BUCKETS, (active, pending, rejected), strict=True):
        rows, status = load_json_array_with_status(path, [])
        if status in REGISTRY_CORRUPT_READ_STATUSES:
            raise ValueError(f"{path.name} is {status}")
        statuses[bucket] = status
        state[bucket] = [dict(row) for row in rows]
    return state, statuses


def _needs_canonical_update(row: dict[str, Any], canonical: dict[str, Any]) -> bool:
    for field in ("adapter", "slug", "api_url", "listing_url", "careersUrl"):
        expected = str(canonical.get(field) or "").strip()
        if expected and str(row.get(field) or "").strip() != expected:
            return True
    expected_pages = canonical.get("pages")
    if isinstance(expected_pages, list) and expected_pages:
        return list(row.get("pages") or []) != expected_pages
    return False


def _merge_canonical_row(row: dict[str, Any], canonical: dict[str, Any]) -> dict[str, Any]:
    merged = copy.deepcopy(row)
    for field in (
        "name",
        "studio",
        "company",
        "adapter",
        "slug",
        "api_url",
        "listing_url",
        "careersUrl",
        "board_url",
        "pages",
        "discoveryStage",
    ):
        if field in canonical:
            merged[field] = copy.deepcopy(canonical[field])
    return merged


def _retire_rows(
    next_state: dict[str, list[dict[str, Any]]], plan: dict[str, Any]
) -> dict[str, tuple[str, dict[str, Any]]]:
    removed_by_id: dict[str, tuple[str, dict[str, Any]]] = {}
    for bucket in seed_sync._BUCKETS:
        kept: list[dict[str, Any]] = []
        for row in next_state[bucket]:
            row_id = str(row.get("id") or "").strip()
            if row_id not in RETIRED_ROWS:
                kept.append(row)
                continue
            retired = RETIRED_ROWS[row_id]
            plan["retiredRows"].append(
                {
                    "id": row_id,
                    "bucket": bucket,
                    "coveredBySourceId": retired["coveredBySourceId"],
                    "reason": retired["reason"],
                }
            )
            removed_by_id.setdefault(row_id, (bucket, row))
        next_state[bucket] = kept
    return removed_by_id


def _blocked_canonical_ids(
    state: dict[str, list[dict[str, Any]]], tombstones: dict[str, dict[str, Any]]
) -> set[str]:
    blocked = {
        str(row.get("id") or "").strip()
        for bucket in ("pending", "rejected")
        for row in state[bucket]
        if str(row.get("id") or "").strip() in CANONICAL_BY_ID
    }
    blocked.update(row_id for row_id in tombstones if row_id in CANONICAL_BY_ID)
    return blocked


def _merge_canonical_active(
    active_rows: list[dict[str, Any]],
    blocked_canonical_ids: set[str],
    removed_by_id: dict[str, tuple[str, dict[str, Any]]],
    plan: dict[str, Any],
) -> list[dict[str, Any]]:
    seen_canonical: set[str] = set()
    planned_active: list[dict[str, Any]] = []
    for row in active_rows:
        row_id = str(row.get("id") or "").strip()
        canonical = CANONICAL_BY_ID.get(row_id)
        if canonical is None or row_id in blocked_canonical_ids:
            planned_active.append(row)
            continue
        if row_id in seen_canonical:
            plan["removedInactiveRows"].append({"id": row_id, "bucket": "active"})
            continue
        seen_canonical.add(row_id)
        if not _needs_canonical_update(row, canonical):
            planned_active.append(row)
            continue
        planned_active.append(_merge_canonical_row(row, canonical))
        plan["updatedActiveRows"].append(row_id)
    ensured_ids = {
        RETIRED_ROWS[row_id]["coveredBySourceId"]
        for row_id in removed_by_id
        if row_id in RETIRED_ROWS
    }
    for canonical in CANONICAL_ACTIVE_ROWS:
        row_id = str(canonical["id"])
        if row_id not in ensured_ids or row_id in seen_canonical or row_id in blocked_canonical_ids:
            continue
        seen_canonical.add(row_id)
        planned_active.append(copy.deepcopy(canonical))
        plan["addedActiveRows"].append(row_id)
    return planned_active


def _add_retirement_tombstones(
    removed_by_id: dict[str, tuple[str, dict[str, Any]]],
    next_tombstones: dict[str, dict[str, Any]],
    plan: dict[str, Any],
    *,
    now_iso: str,
) -> dict[str, dict[str, Any]]:
    for row_id, (bucket, row) in removed_by_id.items():
        if row_id in next_tombstones:
            continue
        info = RETIRED_ROWS[row_id]
        next_tombstones = add_tombstone(
            row,
            deleted_at=now_iso,
            deleted_by=seed_sync.DELETED_BY,
            reason=info["reason"],
            bucket=bucket,
            tombstones=next_tombstones,
        )
        record = next_tombstones[row_id]
        record["coveredBySourceId"] = info["coveredBySourceId"]
        record["migrationId"] = MIGRATION_ID
        plan["tombstonedIds"].append(row_id)
    return next_tombstones


def _is_conflicting_identity(row: dict[str, Any]) -> bool:
    parts: list[str] = []
    for field in _IDENTITY_FIELDS:
        parts.append(str(row.get(field) or "").strip().lower())
    pages = row.get("pages")
    if isinstance(pages, list):
        parts.extend(str(page or "").strip().lower() for page in pages)
    text = " ".join(parts)
    return any(token in text for token in _DOMAIN_TOKENS)


def _collect_conflicts(state: dict[str, list[dict[str, Any]]], plan: dict[str, Any]) -> None:
    for bucket in seed_sync._BUCKETS:
        for row in state[bucket]:
            row_id = str(row.get("id") or "").strip()
            if row_id in CANONICAL_BY_ID:
                continue
            if _is_conflicting_identity(row):
                plan["conflicts"].append({"id": row_id, "bucket": bucket})


def _plan_migration(
    state: dict[str, list[dict[str, Any]]],
    tombstones: dict[str, dict[str, Any]],
    *,
    now_iso: str,
) -> tuple[
    dict[str, list[dict[str, Any]]],
    dict[str, dict[str, Any]],
    dict[str, Any],
]:
    next_state = {bucket: copy.deepcopy(rows) for bucket, rows in state.items()}
    next_tombstones = copy.deepcopy(tombstones)
    plan = _empty_plan()
    removed_by_id = _retire_rows(next_state, plan)
    blocked = _blocked_canonical_ids(next_state, tombstones)
    next_state["active"] = _merge_canonical_active(
        next_state["active"], blocked, removed_by_id, plan
    )
    next_tombstones = _add_retirement_tombstones(
        removed_by_id, next_tombstones, plan, now_iso=now_iso
    )
    _collect_conflicts(next_state, plan)
    plan["changedCount"] = (
        len(plan["addedActiveRows"])
        + len(plan["updatedActiveRows"])
        + len(plan["removedInactiveRows"])
        + len(plan["retiredRows"])
    )
    return next_state, next_tombstones, plan


def _verify_written_state(
    data_dir: Path,
    expected_state: dict[str, list[dict[str, Any]]],
    expected_tombstones: dict[str, dict[str, Any]],
    plan: dict[str, Any],
) -> list[str]:
    actual_state, _statuses = _load_state(data_dir)
    actual_tombstones = seed_sync._load_tombstones(data_dir)
    problems = seed_sync._verify_state_rows(expected_state, actual_state)
    problems.extend(seed_sync._verify_retired_rows(actual_state, actual_tombstones, plan))
    problems.extend(
        seed_sync._verify_tombstone_fields(actual_tombstones, expected_tombstones, plan)
    )
    return problems[:20]


def _prepare_plan(
    data_dir: Path, *, now_iso: str
) -> tuple[
    tuple[
        dict[str, list[dict[str, Any]]],
        dict[str, dict[str, Any]],
        dict[str, Any],
    ]
    | None,
    dict[str, Any] | None,
]:
    try:
        state, statuses = _load_state(data_dir)
    except (EOFError, KeyError, OSError, TypeError, ValueError) as exc:
        return None, _failure_receipt("read_failed", f"cannot read registry state: {exc}")
    if all(status == "absent" for status in statuses.values()):
        return None, _success_receipt(_empty_plan(), applied=False)
    try:
        tombstones = seed_sync._load_tombstones(data_dir)
    except (OSError, TypeError, ValueError) as exc:
        return None, _failure_receipt("read_failed", f"cannot read tombstones: {exc}")
    try:
        next_state, next_tombstones, plan = _plan_migration(state, tombstones, now_iso=now_iso)
    except (KeyError, TypeError, ValueError) as exc:
        return None, _failure_receipt("plan_failed", f"cannot build data fix plan: {exc}")
    if plan["conflicts"]:
        return None, _failure_receipt(
            "unexpected_conflicting_rows",
            "unexpected astragon or Critical Reflex rows remain",
            conflicts=plan["conflicts"][:20],
        )
    if not plan["changedCount"]:
        return None, _success_receipt(plan, applied=False)
    return (next_state, next_tombstones, plan), None


def _apply_plan(
    data_dir: Path,
    next_state: dict[str, list[dict[str, Any]]],
    next_tombstones: dict[str, dict[str, Any]],
    plan: dict[str, Any],
    *,
    now_iso: str,
) -> dict[str, Any]:
    try:
        backup_dir = seed_sync._backup_storage(data_dir)
    except OSError as exc:
        return _failure_receipt("backup_failed", f"cannot back up registry storage: {exc}")
    try:
        save_json_atomic(seed_sync._tombstone_path(data_dir), next_tombstones)
        active, pending, rejected = source_registry_bucket_paths(data_dir)
        save_registry_state_atomic(active, pending, rejected, next_state)
    except (EOFError, KeyError, OSError, RuntimeError, TypeError, ValueError) as exc:
        seed_sync._restore_storage(data_dir, backup_dir)
        return _failure_receipt(
            "save_failed",
            f"cannot save registry state: {exc}",
            backup_path=str(backup_dir),
        )
    try:
        problems = _verify_written_state(data_dir, next_state, next_tombstones, plan)
    except (EOFError, KeyError, OSError, TypeError, ValueError) as exc:
        seed_sync._restore_storage(data_dir, backup_dir)
        return _failure_receipt(
            "verification_failed",
            f"cannot verify registry state: {exc}",
            backup_path=str(backup_dir),
            verification={"ok": False, "problems": [str(exc)]},
        )
    if problems:
        seed_sync._restore_storage(data_dir, backup_dir)
        return _failure_receipt(
            "verification_failed",
            "; ".join(problems),
            backup_path=str(backup_dir),
            verification={"ok": False, "problems": problems},
        )
    try:
        _write_marker(data_dir, now_iso=now_iso, backup_dir=backup_dir)
    except (EOFError, OSError, TypeError, ValueError) as exc:
        seed_sync._restore_storage(data_dir, backup_dir)
        return _failure_receipt(
            "marker_failed",
            f"cannot record migration marker: {exc}",
            backup_path=str(backup_dir),
        )
    return _success_receipt(plan, applied=True, backup_dir=backup_dir)


def _run_locked(data_dir: Path, *, now_iso: str, lock_timeout_s: float) -> dict[str, Any]:
    try:
        with source_registry_write_lock(data_dir, timeout_s=max(0.01, float(lock_timeout_s))):
            if _migration_applied(data_dir):
                return _success_receipt(_empty_plan(), applied=False)
            prepared, early_receipt = _prepare_plan(data_dir, now_iso=now_iso)
            if early_receipt is not None:
                return early_receipt
            assert prepared is not None
            next_state, next_tombstones, plan = prepared
            return _apply_plan(
                data_dir,
                next_state,
                next_tombstones,
                plan,
                now_iso=now_iso,
            )
    except SourceRegistryWriteLockTimeout as exc:
        return _failure_receipt("lock_timeout", str(exc), status="timeout")
    except (OSError, RuntimeError, sqlite3.Error, TypeError, ValueError) as exc:
        return _failure_receipt("migration_failed", f"cannot run data fixes sync: {exc}")


def _skip_for_authority(data_dir: Path) -> dict[str, Any] | None:
    try:
        authority = seed_sync._read_authority_mode(data_dir)
    except (OSError, RuntimeError, sqlite3.Error, TypeError, ValueError) as exc:
        return _failure_receipt("authority_read_failed", f"cannot read storage authority: {exc}")
    if authority == "json":
        return None
    receipt = _success_receipt(_empty_plan(), applied=False)
    receipt.update(
        {
            "status": "skipped",
            "errorCode": "unsupported_authority",
            "error": (
                f"unsupported storage authority {authority!r}; "
                "data fixes write the JSON registry only"
            ),
        }
    )
    return receipt


def _registry_absent(data_dir: Path) -> bool:
    try:
        _state, statuses = _load_state(data_dir)
    except (EOFError, KeyError, OSError, TypeError, ValueError):
        return False
    return all(status == "absent" for status in statuses.values())


def run_data_fixes_sync(
    data_dir: Path | str,
    *,
    now_iso_fn: Callable[[], str] = seed_sync._now_iso,
    lock_timeout_s: float = seed_sync.DEFAULT_LOCK_TIMEOUT_S,
) -> dict[str, Any]:
    """Apply the astragon/Critical Reflex data fixes to a JSON registry."""
    resolved = Path(data_dir).expanduser().resolve()
    if not resolved.is_dir():
        return _failure_receipt("data_dir_missing", f"data dir does not exist: {resolved}")
    authority_receipt = _skip_for_authority(resolved)
    if authority_receipt is not None:
        return authority_receipt
    try:
        now_iso = str(now_iso_fn() or "")
    except (OSError, RuntimeError, TypeError, ValueError) as exc:
        return _failure_receipt("clock_failed", f"cannot read current time: {exc}")
    if not _migration_applied(resolved) and _registry_absent(resolved):
        return _success_receipt(_empty_plan(), applied=False)
    return _run_locked(resolved, now_iso=now_iso, lock_timeout_s=lock_timeout_s)
