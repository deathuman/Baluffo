"""One-time startup registry migrations for provider cutovers and data fixes.

Riot Games moves to its native Greenhouse board; 11 Bit Studios keeps its
Recruitee row with repaired display fields and retires the dead static rows.
Astragon's duplicate apex row retires in favor of its www row, and Critical
Reflex moves to its BambooHR board. The bridge startup hook runs these on the
JSON runtime registry so an update needs no host command. Each migration is
backup-first, verifies the read-back, restores on failure, and is a no-op once
its canonical rows and tombstones are in place.

AI boundary owns: JSON registry seed-sync and data-fix migrations.
AI boundary search before contracts: registry tombstones, seed sync tests, and startup hook.
AI boundary verify: focused seed sync tests, repo guardrails, and release preflight.
"""

from __future__ import annotations

import copy
import os
import shutil
import sqlite3
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from src.bridge.registry_tombstones import add_tombstone, normalize_tombstones
from src.source_registry import (
    REGISTRY_CORRUPT_READ_STATUSES,
    load_json_array_with_status,
    load_json_object,
    save_json_atomic,
    source_identity,
)
from src.source_registry_authority_apply import (
    read_source_registry_authority_mode as _read_authority_mode,
)
from src.source_registry_io import (
    registry_storage_files,
    save_registry_state_atomic,
    source_registry_bucket_paths,
)
from src.source_registry_io_journal import _json_journal_path_for
from src.source_registry_io_load import _load_json_object_from_storage_checked
from src.source_registry_io_paths import (
    _json_storage_candidates,
    _registry_metadata_path_for,
    callable_accepts_kwarg,
)
from src.source_registry_io_save import capture_registry_writes
from src.source_registry_pending_cleanup import (
    MIGRATION_ID as PENDING_CLEANUP_MIGRATION_ID,
)
from src.source_registry_pending_cleanup import (
    build_pending_cleanup_plan,
)
from src.source_registry_write_lock import (
    SourceRegistryWriteLockTimeout,
    source_registry_write_lock,
)

MIGRATION_ID = "riot_games_greenhouse_and_11bit_recruitee_v1"
TOMBSTONES_FILENAME = "source-registry-tombstones.json"
MARKER_FILENAME = "source-registry-seed-sync.json"
BACKUP_PREFIX = "source-registry-seed-sync-backup-"
DEFAULT_LOCK_TIMEOUT_S = 10.0
DELETED_BY = "registry_seed_sync"

RIOT_GREENHOUSE_ID = "greenhouse:slug:riotgames"
BIT11_RECRUITEE_ID = "recruitee:api_url:https://11bitstudios.recruitee.com/api/offers/"

CANONICAL_ACTIVE_ROWS: tuple[dict[str, Any], ...] = (
    {
        "name": "Riot Games (Greenhouse)",
        "studio": "Riot Games",
        "company": "Riot Games",
        "adapter": "greenhouse",
        "slug": "riotgames",
        "api_url": "https://boards-api.greenhouse.io/v1/boards/riotgames/jobs?content=true",
        "nlPriority": False,
        "discoveryMethod": "seed",
        "discoveryStage": "curated_seed",
        "careersUrl": "https://job-boards.greenhouse.io/riotgames",
        "evidenceScore": 46,
        "evidenceTypes": ["web_provider_url", "seed_curated"],
        "evidenceSource": "url",
        "sourceDirectoryEntryUrl": "https://job-boards.greenhouse.io/riotgames",
        "weakSignal": False,
        "id": RIOT_GREENHOUSE_ID,
        "discoveredAt": "2026-12-18T12:00:00+00:00",
        "score": 36,
        "reasons": ["evidence_signal", "live_jobs_detected"],
        "sampleCount": 192,
        "jobsFound": 192,
        "confidence": "high",
        "lastProbedAt": "2026-12-18T12:00:00+00:00",
        "deferred": False,
        "candidateState": "live",
        "rankScore": 61,
        "rankReasons": [
            "high_confidence",
            "jobs_found_bonus",
            "evidence_rank_bonus",
            "structured_batch_family",
            "existing_registry_match",
        ],
        "promotionLane": "structured_batch",
        "approvedAt": "2026-12-18T12:00:00+00:00",
        "approvedBy": DELETED_BY,
        "liveAt": "2026-12-18T12:00:00+00:00",
        "quarantinedAt": "",
        "quarantineReason": "",
        "deferCount": 0,
        "firstDeferredAt": "",
        "lastDeferredAt": "",
        "registryState": "active",
        "pendingReason": "",
        "stateChangedAt": "2026-12-18T12:00:00+00:00",
        "stateChangedBy": DELETED_BY,
        "lastPromotedAt": "2026-12-18T12:00:00+00:00",
        "lastDemotedAt": "",
        "enabledByDefault": True,
        "promotionReason": "structured_batch_family",
    },
    {
        "name": "11 Bit Studios (Recruitee)",
        "studio": "11 Bit Studios",
        "company": "11 Bit Studios",
        "adapter": "recruitee",
        "subdomain": "11bitstudios",
        "api_url": "https://11bitstudios.recruitee.com/api/offers/",
        "nlPriority": False,
        "discoveryMethod": "seed",
        "discoveryStage": "curated_seed",
        "careersUrl": "https://11bitstudios.recruitee.com/",
        "evidenceScore": 46,
        "evidenceTypes": ["web_provider_url", "seed_curated"],
        "evidenceSource": "url",
        "sourceDirectoryEntryUrl": "https://11bitstudios.recruitee.com/",
        "weakSignal": False,
        "id": BIT11_RECRUITEE_ID,
        "discoveredAt": "2026-12-18T12:00:00+00:00",
        "score": 48,
        "reasons": ["evidence_signal", "live_jobs_detected"],
        "sampleCount": 7,
        "jobsFound": 7,
        "confidence": "high",
        "lastProbedAt": "2026-12-18T12:00:00+00:00",
        "deferred": False,
        "candidateState": "live",
        "rankScore": 67,
        "rankReasons": [
            "high_confidence",
            "jobs_found_bonus",
            "evidence_rank_bonus",
            "structured_family",
            "existing_registry_match",
        ],
        "promotionLane": "manual_review",
        "approvedAt": "2026-12-18T12:00:00+00:00",
        "approvedBy": DELETED_BY,
        "liveAt": "2026-12-18T12:00:00+00:00",
        "quarantinedAt": "",
        "quarantineReason": "",
        "deferCount": 0,
        "firstDeferredAt": "",
        "lastDeferredAt": "",
        "registryState": "active",
        "pendingReason": "",
        "stateChangedAt": "2026-12-18T12:00:00+00:00",
        "stateChangedBy": DELETED_BY,
        "lastPromotedAt": "2026-12-18T12:00:00+00:00",
        "lastDemotedAt": "",
        "enabledByDefault": True,
        "promotionReason": "manual_review_only",
    },
)

RETIRED_ROWS: dict[str, dict[str, str]] = {
    "static:listing_url:https://www.riotgames.com/en/work-with-us": {
        "reason": "provider_cutover_covered_by_greenhouse",
        "coveredBySourceId": RIOT_GREENHOUSE_ID,
    },
    "static:listing_url:https://www.riotgames.com/en/work-with-us/jobs": {
        "reason": "provider_cutover_covered_by_greenhouse",
        "coveredBySourceId": RIOT_GREENHOUSE_ID,
    },
    "static:listing_url:https://www.riotgames.com/work-with-us": {
        "reason": "provider_cutover_covered_by_greenhouse",
        "coveredBySourceId": RIOT_GREENHOUSE_ID,
    },
    "static:listing_url:https://11bitstudios.com/jobs/": {
        "reason": "provider_cutover_covered_by_recruitee",
        "coveredBySourceId": BIT11_RECRUITEE_ID,
    },
    "static:listing_url:https://careers.11bitstudios.com": {
        "reason": "provider_cutover_covered_by_recruitee",
        "coveredBySourceId": BIT11_RECRUITEE_ID,
    },
}

CANONICAL_BY_ID = {str(row["id"]): row for row in CANONICAL_ACTIVE_ROWS}
_IDENTITY_FIELDS = (
    "id",
    "name",
    "studio",
    "company",
    "api_url",
    "careersUrl",
    "listing_url",
    "board_url",
    "sourceDirectoryEntryUrl",
    "slug",
    "subdomain",
)
_STUDIO_NAMES = frozenset({"riot games", "11 bit studios", "11bit studios"})
_DOMAIN_TOKENS = ("riotgames.com", "11bitstudios.com", "11bitstudios.recruitee.com")
_BUCKETS = ("active", "pending", "rejected")

DATA_FIXES_MIGRATION_ID = "astragon_dedupe_and_critical_reflex_bamboohr_v1"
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

DATA_FIXES_CANONICAL_ACTIVE_ROWS: tuple[dict[str, Any], ...] = (
    ASTAGON_WWW_ROW,
    CRITICAL_REFLEX_BAMBOOHR_ROW,
)
DATA_FIXES_CANONICAL_BY_ID: dict[str, dict[str, Any]] = {
    str(row["id"]): row for row in DATA_FIXES_CANONICAL_ACTIVE_ROWS
}
DATA_FIXES_RETIRED_ROWS: dict[str, dict[str, str]] = {
    ASTAGON_APEX_ID: {
        "coveredBySourceId": ASTAGON_WWW_ID,
        "reason": "duplicate astragon listing covered by canonical www row",
    },
    CRITICAL_REFLEX_STATIC_ID: {
        "coveredBySourceId": CRITICAL_REFLEX_BAMBOOHR_ID,
        "reason": "Critical Reflex moved to its BambooHR board",
    },
}
_DATA_FIXES_IDENTITY_FIELDS = (
    "id",
    "name",
    "studio",
    "company",
    "listing_url",
    "careersUrl",
    "api_url",
)
_DATA_FIXES_DOMAIN_TOKENS = (
    "astragon.com",
    "criticalreflex.com",
    "criticalreflex.bamboohr.com",
)
_DATA_FIXES_MERGE_FIELDS = (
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
)


def _now_iso() -> str:
    return datetime.now(UTC).isoformat()


def _runtime_bucket_present(path: Path) -> bool:
    if any(candidate.is_file() for candidate in _json_storage_candidates(path)):
        return True
    return _json_journal_path_for(path).is_file()


def _load_state(
    data_dir: Path,
    *,
    metadata_cache: dict[str, tuple[dict[str, Any], str]] | None = None,
    storage_caches: dict[str, dict[str, Any]] | None = None,
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, str]]:
    state: dict[str, list[dict[str, Any]]] = {}
    statuses: dict[str, str] = {}
    for bucket, path in zip(_BUCKETS, source_registry_bucket_paths(data_dir), strict=True):
        if not _runtime_bucket_present(path):
            statuses[bucket] = "absent"
            state[bucket] = []
            continue
        if metadata_cache is not None and storage_caches is not None:
            cache = storage_caches.setdefault(str(path.resolve()), {})
            try:
                rows, status = load_json_array_with_status(
                    path,
                    [],
                    metadata_cache=metadata_cache,
                    storage_cache=cache,
                )
            except TypeError:
                rows, status = load_json_array_with_status(path, [])
        else:
            rows, status = load_json_array_with_status(path, [])
        if status in REGISTRY_CORRUPT_READ_STATUSES:
            raise ValueError(f"{path.name} is {status}")
        statuses[bucket] = status
        state[bucket] = [dict(row) for row in rows]
    return state, statuses


def _seed_sync_storage_signature(data_dir: Path) -> tuple[tuple[str, int, int], ...]:
    active, pending, rejected = source_registry_bucket_paths(data_dir)
    candidates: list[Path] = []
    for base in (active, pending, rejected):
        candidates.extend(_json_storage_candidates(base))
        candidates.append(_json_journal_path_for(base))
    metadata_path = _registry_metadata_path_for(active)
    if metadata_path is not None:
        candidates.extend(_json_storage_candidates(metadata_path))
    candidates.extend((_tombstone_path(data_dir), _marker_path(data_dir)))
    signature: list[tuple[str, int, int]] = []
    for path in dict.fromkeys(candidates):
        try:
            stat = path.stat()
        except OSError:
            continue
        signature.append((str(path), stat.st_mtime_ns, stat.st_size))
    signature.sort()
    return tuple(signature)


def _storage_snapshot_for(
    data_dir: Path, storage_caches: dict[str, dict[str, Any]] | None
) -> dict[str, dict[str, Any]] | None:
    if not storage_caches:
        return None
    active, pending, rejected = source_registry_bucket_paths(data_dir)
    snapshot: dict[str, dict[str, Any]] = {}
    for bucket, path in zip(_BUCKETS, (active, pending, rejected), strict=True):
        cache = storage_caches.get(str(path.resolve()))
        if cache is not None:
            snapshot[bucket] = cache
    return snapshot or None


def _tombstone_path(data_dir: Path) -> Path:
    return data_dir / TOMBSTONES_FILENAME


def _marker_path(data_dir: Path) -> Path:
    return data_dir / MARKER_FILENAME


def _load_marker(data_dir: Path) -> dict[str, Any]:
    path = _marker_path(data_dir)
    if not path.is_file():
        return {}
    payload = load_json_object(path, {})
    return payload if isinstance(payload, dict) else {}


def _migration_applied(data_dir: Path, migration_id: str = MIGRATION_ID) -> bool:
    applied = _load_marker(data_dir).get("appliedMigrations")
    return isinstance(applied, dict) and migration_id in applied


def _normalize_tombstones_payload(payload: Any) -> dict[str, dict[str, Any]]:
    if isinstance(payload, dict):
        return normalize_tombstones(payload)
    if isinstance(payload, list):
        return normalize_tombstones(
            {
                source_identity(row): row
                for row in payload
                if isinstance(row, dict) and source_identity(row)
            }
        )
    return {}


def _load_tombstones(data_dir: Path) -> dict[str, dict[str, Any]]:
    path = _tombstone_path(data_dir)
    payload, status = _load_json_object_from_storage_checked(path, {})
    if status in REGISTRY_CORRUPT_READ_STATUSES:
        raise ValueError(f"{path.name} is {status}")
    return _normalize_tombstones_payload(payload)


def _provider_needs_canonical_update(row: dict[str, Any], canonical: dict[str, Any]) -> bool:
    if canonical.get("adapter") == "recruitee":
        studio = str(row.get("studio") or "").strip().lower()
        name = str(row.get("name") or "").strip().lower()
        careers = str(row.get("careersUrl") or "").strip().rstrip("/").lower()
        return (
            not studio
            or ".recruitee.com" in studio
            or ".recruitee.com" in name
            or not str(row.get("company") or "").strip()
            or not str(row.get("subdomain") or "").strip()
            or str(row.get("api_url") or "").strip() != str(canonical.get("api_url") or "")
            or careers.endswith("/api/offers")
        )
    for field in ("name", "studio", "company", "adapter", "slug", "api_url", "careersUrl"):
        canonical_value = str(canonical.get(field) or "").strip()
        if not canonical_value:
            continue
        row_value = str(row.get(field) or "").strip()
        if not row_value:
            return True
        if field in ("adapter", "slug", "api_url") and row_value != canonical_value:
            return True
    return False


def _data_fixes_needs_canonical_update(row: dict[str, Any], canonical: dict[str, Any]) -> bool:
    for field in ("adapter", "slug", "api_url", "listing_url", "careersUrl"):
        expected = str(canonical.get(field) or "").strip()
        if expected and str(row.get(field) or "").strip() != expected:
            return True
    expected_pages = canonical.get("pages")
    if isinstance(expected_pages, list) and expected_pages:
        return list(row.get("pages") or []) != expected_pages
    return False


def _merge_provider_canonical_row(row: dict[str, Any], canonical: dict[str, Any]) -> dict[str, Any]:
    merged = copy.deepcopy(row)
    merged.update(copy.deepcopy(canonical))
    return merged


def _merge_data_fixes_canonical_row(
    row: dict[str, Any], canonical: dict[str, Any]
) -> dict[str, Any]:
    merged = copy.deepcopy(row)
    for field in _DATA_FIXES_MERGE_FIELDS:
        if field in canonical:
            merged[field] = copy.deepcopy(canonical[field])
    return merged


def _is_conflicting_identity(row: dict[str, Any], spec: dict[str, Any]) -> bool:
    parts = [str(row.get(field) or "").strip().lower() for field in spec["identity_fields"]]
    if spec.get("conflict_include_pages"):
        pages = row.get("pages")
        if isinstance(pages, list):
            parts.extend(str(page or "").strip().lower() for page in pages)
    studio_names = spec.get("conflict_studio_names") or frozenset()
    for value in parts:
        if value in studio_names:
            return True
        if any(token in value for token in spec["conflict_domains"]):
            return True
    return False


def _failure_receipt(
    code: str,
    error: str,
    *,
    backup_path: str = "",
    status: str = "failed",
    migration_id: str = MIGRATION_ID,
    **extra: Any,
) -> dict[str, Any]:
    receipt = {
        "ok": False,
        "status": status,
        "migrationId": migration_id,
        "changed": False,
        "changedCount": 0,
        "addedActiveRows": [],
        "updatedActiveRows": [],
        "removedInactiveRows": [],
        "retiredRows": [],
        "mergedRows": [],
        "mergedChainCount": 0,
        "pendingCleanup": None,
        "tombstonedIds": [],
        "backupPath": backup_path,
        "verification": None,
        "errorCode": code,
        "error": error,
    }
    receipt.update(extra)
    return receipt


def _success_receipt(
    plan: dict[str, Any],
    *,
    applied: bool,
    backup_dir: Path | None = None,
    migration_id: str = MIGRATION_ID,
) -> dict[str, Any]:
    return {
        "ok": True,
        "status": "applied" if applied else "noop",
        "migrationId": migration_id,
        "changed": bool(applied and plan["changedCount"]),
        "changedCount": int(plan["changedCount"]) if applied else 0,
        "addedActiveRows": plan["addedActiveRows"] if applied else [],
        "updatedActiveRows": plan["updatedActiveRows"] if applied else [],
        "removedInactiveRows": plan["removedInactiveRows"] if applied else [],
        "retiredRows": plan["retiredRows"] if applied else [],
        "mergedRows": plan.get("mergedRows", []) if applied else [],
        "mergedChainCount": int(plan.get("mergedChainCount", 0)) if applied else 0,
        "pendingCleanup": plan.get("pendingCleanup") if applied else None,
        "tombstonedIds": plan["tombstonedIds"] if applied else [],
        "backupPath": str(backup_dir) if backup_dir else "",
        "verification": {"ok": True} if applied else None,
        "errorCode": "",
        "error": "",
    }


def _empty_plan() -> dict[str, Any]:
    return {
        "changedCount": 0,
        "addedActiveRows": [],
        "updatedActiveRows": [],
        "removedInactiveRows": [],
        "retiredRows": [],
        "mergedRows": [],
        "mergedChainCount": 0,
        "pendingCleanup": None,
        "tombstonedIds": [],
        "conflicts": [],
    }


def _retire_legacy_rows(
    next_state: dict[str, list[dict[str, Any]]],
    plan: dict[str, Any],
    spec: dict[str, Any],
) -> dict[str, tuple[str, dict[str, Any]]]:
    removed_by_id: dict[str, tuple[str, dict[str, Any]]] = {}
    retired_rows = spec["retired_rows"]
    for bucket in _BUCKETS:
        kept: list[dict[str, Any]] = []
        for row in next_state[bucket]:
            row_id = str(row.get("id") or "").strip()
            if row_id not in retired_rows:
                kept.append(row)
                continue
            retired = retired_rows[row_id]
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
    state: dict[str, list[dict[str, Any]]],
    tombstones: dict[str, dict[str, Any]],
    spec: dict[str, Any],
) -> set[str]:
    canonical_by_id = spec["canonical_by_id"]
    blocked = {
        str(row.get("id") or "").strip()
        for bucket in ("pending", "rejected")
        for row in state[bucket]
        if str(row.get("id") or "").strip() in canonical_by_id
    }
    blocked.update(row_id for row_id in tombstones if row_id in canonical_by_id)
    return blocked


def _merge_canonical_active(
    active_rows: list[dict[str, Any]],
    blocked_canonical_ids: set[str],
    plan: dict[str, Any],
    spec: dict[str, Any],
) -> tuple[list[dict[str, Any]], set[str]]:
    canonical_by_id = spec["canonical_by_id"]
    seen_canonical: set[str] = set()
    planned_active: list[dict[str, Any]] = []
    for row in active_rows:
        row_id = str(row.get("id") or "").strip()
        canonical = canonical_by_id.get(row_id)
        if canonical is None or row_id in blocked_canonical_ids:
            planned_active.append(row)
            continue
        if row_id in seen_canonical:
            plan["removedInactiveRows"].append({"id": row_id, "bucket": "active"})
            continue
        seen_canonical.add(row_id)
        if not spec["needs_canonical_update"](row, canonical):
            planned_active.append(row)
            continue
        planned_active.append(spec["merge_canonical_row"](row, canonical))
        plan["updatedActiveRows"].append(row_id)
    return planned_active, seen_canonical


def _append_missing_canonical_rows(
    planned_active: list[dict[str, Any]],
    seen_canonical: set[str],
    blocked_canonical_ids: set[str],
    plan: dict[str, Any],
    spec: dict[str, Any],
    removed_by_id: dict[str, tuple[str, dict[str, Any]]],
) -> None:
    retired_rows = spec["retired_rows"]
    ensured_ids = {
        retired_rows[row_id]["coveredBySourceId"]
        for row_id in removed_by_id
        if row_id in retired_rows
    }
    for canonical in spec["canonical_active_rows"]:
        row_id = str(canonical["id"])
        if row_id in seen_canonical or row_id in blocked_canonical_ids:
            continue
        if not spec["add_canonical_unconditionally"] and row_id not in ensured_ids:
            continue
        seen_canonical.add(row_id)
        planned_active.append(copy.deepcopy(canonical))
        plan["addedActiveRows"].append(row_id)


def _add_retirement_tombstones(
    removed_by_id: dict[str, tuple[str, dict[str, Any]]],
    next_tombstones: dict[str, dict[str, Any]],
    plan: dict[str, Any],
    *,
    now_iso: str,
    spec: dict[str, Any],
) -> dict[str, dict[str, Any]]:
    retired_rows = spec["retired_rows"]
    for row_id, (bucket, row) in removed_by_id.items():
        if row_id in next_tombstones:
            continue
        info = retired_rows[row_id]
        next_tombstones = add_tombstone(
            row,
            deleted_at=now_iso,
            deleted_by=DELETED_BY,
            reason=info["reason"],
            bucket=bucket,
            tombstones=next_tombstones,
        )
        record = next_tombstones[row_id]
        record["coveredBySourceId"] = info["coveredBySourceId"]
        record["migrationId"] = spec["migration_id"]
        plan["tombstonedIds"].append(row_id)
    return next_tombstones


def _collect_conflicts(
    state: dict[str, list[dict[str, Any]]], plan: dict[str, Any], spec: dict[str, Any]
) -> None:
    canonical_by_id = spec["canonical_by_id"]
    for bucket in _BUCKETS:
        for row in state[bucket]:
            row_id = str(row.get("id") or "").strip()
            if row_id in canonical_by_id:
                continue
            if _is_conflicting_identity(row, spec):
                plan["conflicts"].append({"id": row_id, "bucket": bucket})


def _plan_pending_cleanup_removals(
    next_state: dict[str, list[dict[str, Any]]],
    next_tombstones: dict[str, dict[str, Any]],
    plan: dict[str, Any],
    *,
    now_iso: str,
    spec: dict[str, Any],
) -> dict[str, dict[str, Any]]:
    cleanup = build_pending_cleanup_plan(next_state, weak_probes=None)
    retire_entries = {entry["id"]: entry for entry in cleanup["retireRows"]}
    merge_entries = {entry["id"]: entry for entry in cleanup["mergeRows"]}
    if not retire_entries and not merge_entries:
        return next_tombstones
    plan["pendingCleanup"] = cleanup["counts"]
    plan["mergedChainCount"] = len(
        {
            str(entry.get("chainKey") or "")
            for entry in merge_entries.values()
            if str(entry.get("chainKey") or "")
        }
    )
    for bucket in _BUCKETS:
        kept: list[dict[str, Any]] = []
        for row in next_state[bucket]:
            row_id = str(row.get("id") or "").strip()
            retire_entry = retire_entries.get(row_id)
            merge_entry = merge_entries.get(row_id)
            if retire_entry is None and merge_entry is None:
                kept.append(row)
                continue
            if retire_entry is not None:
                entry: dict[str, Any] = retire_entry
                kind = "retire"
            else:
                assert merge_entry is not None
                entry = merge_entry
                kind = "merge"
            next_tombstones = add_tombstone(
                row,
                deleted_at=now_iso,
                deleted_by=DELETED_BY,
                reason=entry["reason"],
                bucket=bucket,
                tombstones=next_tombstones,
            )
            record = next_tombstones[row_id]
            record["coveredBySourceId"] = str(entry.get("coveredBySourceId") or "")
            record["migrationId"] = spec["migration_id"]
            plan["tombstonedIds"].append(row_id)
            if kind == "retire":
                plan["retiredRows"].append(
                    {
                        "id": row_id,
                        "bucket": bucket,
                        "coveredBySourceId": "",
                        "reason": entry["reason"],
                    }
                )
            else:
                plan["mergedRows"].append(
                    {
                        "id": row_id,
                        "bucket": bucket,
                        "coveredBySourceId": entry["coveredBySourceId"],
                        "chainKey": entry["chainKey"],
                        "reason": entry["reason"],
                    }
                )
        next_state[bucket] = kept
    return next_tombstones


def _plan_migration(
    state: dict[str, list[dict[str, Any]]],
    tombstones: dict[str, dict[str, Any]],
    *,
    now_iso: str,
    spec: dict[str, Any],
) -> tuple[
    dict[str, list[dict[str, Any]]],
    dict[str, dict[str, Any]],
    dict[str, Any],
]:
    next_state = {bucket: copy.deepcopy(rows) for bucket, rows in state.items()}
    next_tombstones = copy.deepcopy(tombstones)
    plan = _empty_plan()
    removed_by_id = _retire_legacy_rows(next_state, plan, spec)
    blocked_canonical_ids = _blocked_canonical_ids(next_state, tombstones, spec)
    planned_active, seen_canonical = _merge_canonical_active(
        next_state["active"], blocked_canonical_ids, plan, spec
    )
    _append_missing_canonical_rows(
        planned_active, seen_canonical, blocked_canonical_ids, plan, spec, removed_by_id
    )
    next_state["active"] = planned_active
    next_tombstones = _add_retirement_tombstones(
        removed_by_id, next_tombstones, plan, now_iso=now_iso, spec=spec
    )
    pending_cleanup_hook = spec.get("plan_pending_cleanup")
    if callable(pending_cleanup_hook):
        next_tombstones = pending_cleanup_hook(
            next_state, next_tombstones, plan, now_iso=now_iso, spec=spec
        )
    _collect_conflicts(next_state, plan, spec)
    plan["changedCount"] = (
        len(plan["addedActiveRows"])
        + len(plan["updatedActiveRows"])
        + len(plan["removedInactiveRows"])
        + len(plan["retiredRows"])
        + len(plan["mergedRows"])
    )
    return next_state, next_tombstones, plan


def _storage_files(data_dir: Path) -> list[Path]:
    files = list(registry_storage_files(data_dir))
    tombstone_path = _tombstone_path(data_dir)
    for candidate in _json_storage_candidates(tombstone_path):
        if candidate.is_file():
            files.append(candidate)
    journal_path = _json_journal_path_for(tombstone_path)
    if journal_path.is_file():
        files.append(journal_path)
    marker_path = _marker_path(data_dir)
    if marker_path.is_file():
        files.append(marker_path)
    return list(dict.fromkeys(files))


def _backup_storage(data_dir: Path) -> Path:
    files = _storage_files(data_dir)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    backup_dir = data_dir / f"{BACKUP_PREFIX}{stamp}-{os.getpid()}-{uuid.uuid4().hex[:8]}"
    backup_dir.mkdir(parents=True, exist_ok=False)
    for path in files:
        shutil.copy2(path, backup_dir / path.name)
    return backup_dir


def _restore_storage(data_dir: Path, backup_dir: Path) -> None:
    for path in _storage_files(data_dir):
        path.unlink(missing_ok=True)
    for path in sorted(backup_dir.iterdir()):
        if path.is_file():
            shutil.copy2(path, data_dir / path.name)


def _verify_state_rows(
    expected_state: dict[str, list[dict[str, Any]]],
    actual_state: dict[str, list[dict[str, Any]]],
) -> list[str]:
    problems: list[str] = []
    for bucket in _BUCKETS:
        expected_rows = expected_state.get(bucket, [])
        actual_rows = actual_state.get(bucket, [])
        if actual_rows == expected_rows:
            continue
        expected_ids = [str(row.get("id") or "") for row in expected_rows]
        actual_ids = [str(row.get("id") or "") for row in actual_rows]
        if expected_ids != actual_ids:
            problems.append(f"{bucket} row ids changed")
            continue
        for expected, actual in zip(expected_rows, actual_rows, strict=True):
            if expected != actual:
                row_id = str(expected.get("id") or "")
                problems.append(f"{bucket} row {row_id} does not match planned state")
    return problems


def _verify_retired_rows(
    actual_state: dict[str, list[dict[str, Any]]],
    actual_tombstones: dict[str, dict[str, Any]],
    plan: dict[str, Any],
) -> list[str]:
    problems: list[str] = []
    for entry in [*plan["retiredRows"], *plan.get("mergedRows", [])]:
        row_id = str(entry.get("id") or "")
        if any(
            str(row.get("id") or "") == row_id
            for bucket in _BUCKETS
            for row in actual_state.get(bucket, [])
        ):
            problems.append(f"retired row {row_id} is still present")
        if row_id not in actual_tombstones:
            problems.append(f"retired row {row_id} has no tombstone")
    merged_canonical_ids = {
        str(entry.get("coveredBySourceId") or "").strip()
        for entry in plan.get("mergedRows", [])
        if str(entry.get("coveredBySourceId") or "").strip()
    }
    present_ids = {
        str(row.get("id") or "").strip()
        for bucket in _BUCKETS
        for row in actual_state.get(bucket, [])
    }
    for canonical_id in sorted(merged_canonical_ids):
        if canonical_id in actual_tombstones or canonical_id not in present_ids:
            problems.append(f"merged canonical row {canonical_id} is not live")
    return problems


def _verify_tombstone_fields(
    actual_tombstones: dict[str, dict[str, Any]],
    expected_tombstones: dict[str, dict[str, Any]],
    plan: dict[str, Any],
) -> list[str]:
    problems: list[str] = []
    for row_id in plan["tombstonedIds"]:
        actual = actual_tombstones.get(row_id) or {}
        expected = expected_tombstones.get(row_id) or {}
        for field in ("reason", "coveredBySourceId", "migrationId", "deletedBy", "bucket"):
            if actual.get(field) != expected.get(field):
                problems.append(f"tombstone {row_id} {field} does not match planned value")
    return problems


def _verify_written_state(
    data_dir: Path,
    expected_state: dict[str, list[dict[str, Any]]],
    expected_tombstones: dict[str, dict[str, Any]],
    plan: dict[str, Any],
    captured_writes: dict[str, Any] | None = None,
) -> list[str]:
    actual_state: dict[str, list[dict[str, Any]]] | None = None
    actual_tombstones: dict[str, dict[str, Any]] | None = None
    if captured_writes:
        active, pending, rejected = source_registry_bucket_paths(data_dir)
        state_keys = {
            bucket: str(path.resolve())
            for bucket, path in zip(_BUCKETS, (active, pending, rejected), strict=True)
        }
        tombstone_key = str(_tombstone_path(data_dir).resolve())
        if (
            all(key in captured_writes for key in state_keys.values())
            and tombstone_key in captured_writes
        ):
            actual_state = {
                bucket: [dict(row) for row in captured_writes[key] if isinstance(row, dict)]
                for bucket, key in state_keys.items()
            }
            actual_tombstones = _normalize_tombstones_payload(captured_writes[tombstone_key])
    if actual_state is None or actual_tombstones is None:
        actual_state, _statuses = _load_state(data_dir)
        actual_tombstones = _load_tombstones(data_dir)
    problems = _verify_state_rows(expected_state, actual_state)
    problems.extend(_verify_retired_rows(actual_state, actual_tombstones, plan))
    problems.extend(_verify_tombstone_fields(actual_tombstones, expected_tombstones, plan))
    return problems[:20]


PROVIDER_CUTOVER_SPEC: dict[str, Any] = {
    "migration_id": MIGRATION_ID,
    "canonical_active_rows": CANONICAL_ACTIVE_ROWS,
    "canonical_by_id": CANONICAL_BY_ID,
    "retired_rows": RETIRED_ROWS,
    "needs_canonical_update": _provider_needs_canonical_update,
    "merge_canonical_row": _merge_provider_canonical_row,
    "identity_fields": _IDENTITY_FIELDS,
    "conflict_studio_names": _STUDIO_NAMES,
    "conflict_domains": _DOMAIN_TOKENS,
    "conflict_include_pages": False,
    "add_canonical_unconditionally": True,
    "conflict_error": "unexpected Riot Games or 11 Bit Studios rows remain",
    "authority_label": "seed sync",
    "run_error": "cannot run seed sync",
}
DATA_FIXES_SPEC: dict[str, Any] = {
    "migration_id": DATA_FIXES_MIGRATION_ID,
    "canonical_active_rows": DATA_FIXES_CANONICAL_ACTIVE_ROWS,
    "canonical_by_id": DATA_FIXES_CANONICAL_BY_ID,
    "retired_rows": DATA_FIXES_RETIRED_ROWS,
    "needs_canonical_update": _data_fixes_needs_canonical_update,
    "merge_canonical_row": _merge_data_fixes_canonical_row,
    "identity_fields": _DATA_FIXES_IDENTITY_FIELDS,
    "conflict_studio_names": frozenset(),
    "conflict_domains": _DATA_FIXES_DOMAIN_TOKENS,
    "conflict_include_pages": True,
    "add_canonical_unconditionally": False,
    "conflict_error": "unexpected astragon or Critical Reflex rows remain",
    "authority_label": "data fixes",
    "run_error": "cannot run data fixes sync",
}
PENDING_CLEANUP_SPEC: dict[str, Any] = {
    "migration_id": PENDING_CLEANUP_MIGRATION_ID,
    "canonical_active_rows": (),
    "canonical_by_id": {},
    "retired_rows": {},
    "needs_canonical_update": lambda row, canonical: False,
    "merge_canonical_row": lambda row, canonical: row,
    "identity_fields": (),
    "conflict_studio_names": frozenset(),
    "conflict_domains": (),
    "conflict_include_pages": False,
    "add_canonical_unconditionally": False,
    "conflict_error": "unexpected pending cleanup rows remain",
    "authority_label": "pending cleanup",
    "run_error": "cannot run pending cleanup sync",
    "plan_pending_cleanup": _plan_pending_cleanup_removals,
}


def _write_marker(
    data_dir: Path, *, now_iso: str, backup_dir: Path, migration_id: str = MIGRATION_ID
) -> None:
    marker = _load_marker(data_dir)
    applied = marker.get("appliedMigrations")
    migrations = dict(applied) if isinstance(applied, dict) else {}
    migrations[migration_id] = {"appliedAt": now_iso, "backupPath": str(backup_dir)}
    save_json_atomic(
        _marker_path(data_dir), {**marker, "schemaVersion": 1, "appliedMigrations": migrations}
    )
    verified = _load_marker(data_dir).get("appliedMigrations")
    if not isinstance(verified, dict) or migration_id not in verified:
        raise ValueError("migration marker was not persisted")


def _record_marker(data_dir: Path, *, now_iso: str, backup_dir: Path, spec: dict[str, Any]) -> None:
    migration_id = spec["migration_id"]
    if migration_id == MIGRATION_ID:
        _write_marker(data_dir, now_iso=now_iso, backup_dir=backup_dir)
    else:
        _write_marker(data_dir, now_iso=now_iso, backup_dir=backup_dir, migration_id=migration_id)


MigrationStep = tuple[
    dict[str, Any],
    dict[str, list[dict[str, Any]]],
    dict[str, dict[str, Any]],
    dict[str, Any],
]


def _plan_sequence(
    pending_specs: list[dict[str, Any]],
    state: dict[str, list[dict[str, Any]]],
    tombstones: dict[str, dict[str, Any]],
    *,
    now_iso: str,
) -> tuple[list[MigrationStep] | None, dict[str, Any] | None]:
    sequence: list[MigrationStep] = []
    current_state = state
    current_tombstones = tombstones
    for spec in pending_specs:
        try:
            next_state, next_tombstones, plan = _plan_migration(
                current_state, current_tombstones, now_iso=now_iso, spec=spec
            )
        except (KeyError, TypeError, ValueError) as exc:
            return None, _failure_receipt(
                "plan_failed",
                f"cannot build migration plan: {exc}",
                migration_id=spec["migration_id"],
            )
        if plan["conflicts"]:
            return None, _failure_receipt(
                "unexpected_conflicting_rows",
                spec["conflict_error"],
                migration_id=spec["migration_id"],
                conflicts=plan["conflicts"][:20],
            )
        if plan["changedCount"]:
            sequence.append((spec, next_state, next_tombstones, plan))
            current_state = next_state
            current_tombstones = next_tombstones
    return sequence, None


def _prepare_sequence(
    data_dir: Path,
    specs: list[dict[str, Any]],
    *,
    now_iso: str,
    metadata_cache: dict[str, tuple[dict[str, Any], str]] | None = None,
    storage_caches: dict[str, dict[str, Any]] | None = None,
) -> tuple[list[MigrationStep] | None, dict[str, Any] | None]:
    first_id = specs[0]["migration_id"]
    pending_specs = [
        spec for spec in specs if not _migration_applied(data_dir, spec["migration_id"])
    ]
    if not pending_specs:
        return None, _success_receipt(_empty_plan(), applied=False, migration_id=first_id)
    try:
        state, statuses = _load_state(
            data_dir, metadata_cache=metadata_cache, storage_caches=storage_caches
        )
    except (EOFError, KeyError, OSError, TypeError, ValueError) as exc:
        return None, _failure_receipt(
            "read_failed",
            f"cannot read registry state: {exc}",
            migration_id=pending_specs[0]["migration_id"],
        )
    if all(status == "absent" for status in statuses.values()):
        return None, _success_receipt(_empty_plan(), applied=False, migration_id=first_id)
    try:
        tombstones = _load_tombstones(data_dir)
    except (OSError, TypeError, ValueError) as exc:
        return None, _failure_receipt(
            "read_failed",
            f"cannot read tombstones: {exc}",
            migration_id=pending_specs[0]["migration_id"],
        )
    sequence, early_receipt = _plan_sequence(pending_specs, state, tombstones, now_iso=now_iso)
    if early_receipt is not None:
        return None, early_receipt
    if not sequence:
        return None, _success_receipt(_empty_plan(), applied=False, migration_id=first_id)
    return sequence, None


def _apply_attempt(
    data_dir: Path,
    next_state: dict[str, list[dict[str, Any]]],
    next_tombstones: dict[str, dict[str, Any]],
    plan: dict[str, Any],
    *,
    now_iso: str,
    metadata_cache: dict[str, tuple[dict[str, Any], str]] | None = None,
    storage_snapshot: dict[str, dict[str, Any]] | None = None,
    spec: dict[str, Any] | None = None,
) -> dict[str, Any]:
    migration_spec = spec or PROVIDER_CUTOVER_SPEC
    migration_id = migration_spec["migration_id"]
    try:
        backup_dir = _backup_storage(data_dir)
    except OSError as exc:
        return _failure_receipt(
            "backup_failed",
            f"cannot back up registry storage: {exc}",
            migration_id=migration_id,
        )
    captured_writes: dict[str, Any] = {}
    try:
        with capture_registry_writes() as captured:
            captured_writes = captured
            save_json_atomic(_tombstone_path(data_dir), next_tombstones)
            active, pending, rejected = source_registry_bucket_paths(data_dir)
            save_kwargs: dict[str, Any] = {}
            if storage_snapshot is not None and callable_accepts_kwarg(
                save_registry_state_atomic, "storage_snapshot"
            ):
                save_kwargs["storage_snapshot"] = storage_snapshot
            if metadata_cache is not None and callable_accepts_kwarg(
                save_registry_state_atomic, "metadata_cache"
            ):
                save_kwargs["metadata_cache"] = metadata_cache
            save_registry_state_atomic(active, pending, rejected, next_state, **save_kwargs)
    except (EOFError, KeyError, OSError, RuntimeError, TypeError, ValueError) as exc:
        _restore_storage(data_dir, backup_dir)
        return _failure_receipt(
            "save_failed",
            f"cannot save registry state: {exc}",
            backup_path=str(backup_dir),
            migration_id=migration_id,
        )
    try:
        problems = _verify_written_state(
            data_dir,
            next_state,
            next_tombstones,
            plan,
            captured_writes=captured_writes,
        )
    except (EOFError, KeyError, OSError, TypeError, ValueError) as exc:
        _restore_storage(data_dir, backup_dir)
        return _failure_receipt(
            "verification_failed",
            f"cannot verify registry state: {exc}",
            backup_path=str(backup_dir),
            verification={"ok": False, "problems": [str(exc)]},
            migration_id=migration_id,
        )
    if problems:
        _restore_storage(data_dir, backup_dir)
        return _failure_receipt(
            "verification_failed",
            "; ".join(problems),
            backup_path=str(backup_dir),
            verification={"ok": False, "problems": problems},
            migration_id=migration_id,
        )
    try:
        _record_marker(data_dir, now_iso=now_iso, backup_dir=backup_dir, spec=migration_spec)
    except (EOFError, OSError, TypeError, ValueError) as exc:
        _restore_storage(data_dir, backup_dir)
        return _failure_receipt(
            "marker_failed",
            f"cannot record migration marker: {exc}",
            backup_path=str(backup_dir),
            migration_id=migration_id,
        )
    return _success_receipt(plan, applied=True, backup_dir=backup_dir, migration_id=migration_id)


def _apply_sequence(
    data_dir: Path,
    sequence: list[MigrationStep],
    *,
    now_iso: str,
    metadata_cache: dict[str, tuple[dict[str, Any], str]] | None = None,
    storage_caches: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    storage_snapshot = (
        _storage_snapshot_for(data_dir, storage_caches) if len(sequence) == 1 else None
    )
    receipts: list[dict[str, Any]] = []
    for spec, next_state, next_tombstones, plan in sequence:
        receipt = _apply_attempt(
            data_dir,
            next_state,
            next_tombstones,
            plan,
            now_iso=now_iso,
            metadata_cache=metadata_cache,
            storage_snapshot=storage_snapshot,
            spec=spec,
        )
        if receipt.get("ok") is not True:
            return receipt
        receipts.append(receipt)
    merged = receipts[0]
    for receipt in receipts[1:]:
        merged = _merge_applied_receipts(merged, receipt)
    return merged


def _apply_sequence_under_lock(
    data_dir: Path,
    *,
    now_iso: str,
    lock_timeout_s: float,
    specs: list[dict[str, Any]],
    prepared_sequence: list[MigrationStep] | None = None,
    prepared_signature: tuple[tuple[str, int, int], ...] | None = None,
    metadata_cache: dict[str, tuple[dict[str, Any], str]] | None = None,
    storage_caches: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    first_id = specs[0]["migration_id"]
    try:
        with source_registry_write_lock(data_dir, timeout_s=max(0.01, float(lock_timeout_s))):
            if (
                prepared_sequence is not None
                and prepared_signature is not None
                and _seed_sync_storage_signature(data_dir) == prepared_signature
            ):
                sequence = prepared_sequence
                attempt_metadata_cache = metadata_cache
                attempt_storage_caches = storage_caches
            else:
                attempt_metadata_cache = {}
                attempt_storage_caches = {}
                sequence_inside, early_receipt = _prepare_sequence(
                    data_dir,
                    specs,
                    now_iso=now_iso,
                    metadata_cache=attempt_metadata_cache,
                    storage_caches=attempt_storage_caches,
                )
                if early_receipt is not None:
                    return early_receipt
                assert sequence_inside is not None
                sequence = sequence_inside
            return _apply_sequence(
                data_dir,
                sequence,
                now_iso=now_iso,
                metadata_cache=attempt_metadata_cache,
                storage_caches=attempt_storage_caches,
            )
    except SourceRegistryWriteLockTimeout as exc:
        return _failure_receipt("lock_timeout", str(exc), status="timeout", migration_id=first_id)
    except (OSError, RuntimeError, sqlite3.Error, TypeError, ValueError) as exc:
        return _failure_receipt(
            "migration_failed", f"{specs[0]['run_error']}: {exc}", migration_id=first_id
        )


def _run_migration_sequence(
    data_dir: Path | str,
    specs: list[dict[str, Any]],
    *,
    now_iso_fn: Callable[[], str] = _now_iso,
    lock_timeout_s: float = DEFAULT_LOCK_TIMEOUT_S,
) -> dict[str, Any]:
    first = specs[0]
    first_id = first["migration_id"]
    resolved = Path(data_dir).expanduser().resolve()
    if not resolved.is_dir():
        return _failure_receipt(
            "data_dir_missing", f"data dir does not exist: {resolved}", migration_id=first_id
        )
    try:
        authority = _read_authority_mode(resolved)
    except (OSError, RuntimeError, sqlite3.Error, TypeError, ValueError) as exc:
        return _failure_receipt(
            "authority_read_failed", f"cannot read storage authority: {exc}", migration_id=first_id
        )
    if authority != "json":
        receipt = _success_receipt(_empty_plan(), applied=False, migration_id=first_id)
        receipt.update(
            {
                "status": "skipped",
                "errorCode": "unsupported_authority",
                "error": (
                    f"unsupported storage authority {authority!r}; "
                    f"{first['authority_label']} write the JSON registry only"
                ),
            }
        )
        return receipt
    try:
        now_iso = str(now_iso_fn() or "")
    except (OSError, RuntimeError, TypeError, ValueError) as exc:
        return _failure_receipt(
            "clock_failed", f"cannot read current time: {exc}", migration_id=first_id
        )
    metadata_cache: dict[str, tuple[dict[str, Any], str]] = {}
    storage_caches: dict[str, dict[str, Any]] = {}
    signature_before = _seed_sync_storage_signature(resolved)
    prepared_sequence, early_receipt = _prepare_sequence(
        resolved,
        specs,
        now_iso=now_iso,
        metadata_cache=metadata_cache,
        storage_caches=storage_caches,
    )
    if early_receipt is not None:
        return early_receipt
    prepared_signature = (
        signature_before if signature_before == _seed_sync_storage_signature(resolved) else None
    )
    return _apply_sequence_under_lock(
        resolved,
        now_iso=now_iso,
        lock_timeout_s=lock_timeout_s,
        specs=specs,
        prepared_sequence=prepared_sequence,
        prepared_signature=prepared_signature,
        metadata_cache=metadata_cache,
        storage_caches=storage_caches,
    )


def _merge_applied_receipts(primary: dict[str, Any], secondary: dict[str, Any]) -> dict[str, Any]:
    merged = dict(primary)
    merged["migrationId"] = secondary["migrationId"]
    merged["migrationIds"] = [primary["migrationId"], secondary["migrationId"]]
    merged["changed"] = True
    merged["changedCount"] = int(primary["changedCount"]) + int(secondary["changedCount"])
    for key in (
        "addedActiveRows",
        "updatedActiveRows",
        "removedInactiveRows",
        "retiredRows",
        "mergedRows",
        "tombstonedIds",
    ):
        merged[key] = list(primary.get(key, [])) + list(secondary.get(key, []))
    merged["mergedChainCount"] = int(primary.get("mergedChainCount", 0)) + int(
        secondary.get("mergedChainCount", 0)
    )
    merged["pendingCleanup"] = secondary.get("pendingCleanup") or primary.get("pendingCleanup")
    merged["backupPaths"] = [primary["backupPath"], secondary["backupPath"]]
    merged["backupPath"] = secondary["backupPath"]
    merged["verification"] = {"ok": True}
    merged["errorCode"] = ""
    merged["error"] = ""
    return merged


def run_data_fixes_sync(
    data_dir: Path | str,
    *,
    now_iso_fn: Callable[[], str] = _now_iso,
    lock_timeout_s: float = DEFAULT_LOCK_TIMEOUT_S,
) -> dict[str, Any]:
    """Apply the astragon/Critical Reflex data fixes to a JSON registry."""
    return _run_migration_sequence(
        data_dir, [DATA_FIXES_SPEC], now_iso_fn=now_iso_fn, lock_timeout_s=lock_timeout_s
    )


def _run_startup_auto_reprobe(
    data_dir: Path | str, *, now_iso_fn: Callable[[], str] = _now_iso
) -> dict[str, Any]:
    try:
        from src.bridge import source_registry_pending_auto_reprobe as auto_reprobe

        return auto_reprobe.run_pending_auto_reprobe(data_dir, now_iso_fn=now_iso_fn)
    except Exception as exc:  # startup cleanup must never fail the whole seed sync
        return {
            "ok": False,
            "status": "failed",
            "migrationId": "pending_weak_auto_reprobe_v1",
            "changed": False,
            "changedCount": 0,
            "probedCount": 0,
            "approvedCount": 0,
            "retiredCount": 0,
            "keptPendingCount": 0,
            "failedCount": 0,
            "skippedRecentCount": 0,
            "skippedLimitCount": 0,
            "skippedTimeCount": 0,
            "results": [],
            "addedActiveRows": [],
            "approvedRows": [],
            "updatedPendingRows": [],
            "retiredRows": [],
            "tombstonedIds": [],
            "backupPath": "",
            "verification": None,
            "statePath": "",
            "errorCode": "pending_auto_reprobe_failed",
            "error": str(exc),
        }


def _merge_auto_reprobe_receipt(
    receipt: dict[str, Any], auto_reprobe: dict[str, Any]
) -> dict[str, Any]:
    if not auto_reprobe.get("changed"):
        return receipt
    receipt["status"] = "applied"
    receipt["changed"] = True
    receipt["changedCount"] = int(receipt.get("changedCount") or 0) + int(
        auto_reprobe.get("changedCount") or 0
    )
    for key in (
        "addedActiveRows",
        "approvedRows",
        "updatedPendingRows",
        "retiredRows",
        "tombstonedIds",
    ):
        receipt[key] = list(receipt.get(key) or []) + list(auto_reprobe.get(key) or [])
    backup_path = str(auto_reprobe.get("backupPath") or "")
    if backup_path:
        backup_paths = list(receipt.get("backupPaths") or [])
        previous_backup = str(receipt.get("backupPath") or "")
        if previous_backup:
            backup_paths.append(previous_backup)
        backup_paths.append(backup_path)
        receipt["backupPaths"] = backup_paths
        receipt["backupPath"] = backup_path
    receipt["verification"] = {"ok": True}
    return receipt


def run_seed_sync(
    data_dir: Path | str,
    *,
    now_iso_fn: Callable[[], str] = _now_iso,
    lock_timeout_s: float = DEFAULT_LOCK_TIMEOUT_S,
) -> dict[str, Any]:
    """Run startup registry migrations, then the bounded pending target re-probe."""
    receipt = _run_migration_sequence(
        data_dir,
        [PROVIDER_CUTOVER_SPEC, DATA_FIXES_SPEC, PENDING_CLEANUP_SPEC],
        now_iso_fn=now_iso_fn,
        lock_timeout_s=lock_timeout_s,
    )
    if receipt.get("ok") is True and receipt.get("status") in {"applied", "noop"}:
        auto_reprobe = _run_startup_auto_reprobe(data_dir, now_iso_fn=now_iso_fn)
        receipt["autoReprobe"] = auto_reprobe
        if auto_reprobe.get("changed"):
            _merge_auto_reprobe_receipt(receipt, auto_reprobe)
    return receipt
