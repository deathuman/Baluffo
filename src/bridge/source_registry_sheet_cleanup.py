"""Shared dead-sheet metadata cleanup and verified URL repair.

The offline CLI in ``tools/source_registry_sheet_cleanup.py``, the admin
bridge route ``POST /registry/sheet-cleanup``, and the startup path all share
this core so the plan, backup, write, read-back verification, and restore
behavior cannot drift apart. The startup path computes live counts and can
pass a monotonic deadline that blocks a late write.

Safety contract:
- Dry run by default; ``apply=True`` is required to write.
- Apply requires exact expected active/pending sheet-row counts.
- The write is backed up first and restored on any save or verification error.
- Every row keeps its id, bucket, status and (unless a verified URL fix applies)
  its URLs. A URL fix that would duplicate an existing or shared board is
  reported and skipped. A second run is a no-op.
"""

from __future__ import annotations

import os
import shutil
import sqlite3
import time
import uuid
from contextlib import nullcontext
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from src.bridge.source_registry_sheet_cleanup_repoint import (
    build_repoint_index,
    find_repoint_duplicate_in_index,
)
from src.source_registry import REGISTRY_CORRUPT_READ_STATUSES, load_json_array_with_status
from src.source_registry_authority_apply import (
    read_source_registry_authority_mode as _read_authority_mode,
)
from src.source_registry_io import (
    registry_storage_files,
    save_registry_state_atomic,
    source_registry_bucket_paths,
)
from src.source_registry_io_paths import callable_accepts_kwarg
from src.source_registry_io_save import capture_registry_writes
from src.source_registry_write_lock import (
    SourceRegistryWriteLockTimeout,
    source_registry_write_lock,
)

DEAD_SHEET_NAME = "game_studios_sheet"
DEAD_SHEET_ID = "1nHKWmwElNhap2It0jY7QHaRIdWojhaKt6Mll4UBOTT4"
PLAIN_EVIDENCE_SOURCE = "url"
SHEET_EVIDENCE_SOURCES = frozenset({DEAD_SHEET_NAME, "sheet_directory"})
LEGACY_EVIDENCE_TYPE_MAP = {"provider_url": "web_provider_url"}
SHEET_DISCOVERY_METHOD = "seed"
SHEET_DISCOVERY_STAGE = "curated_seed"
SHEET_EVIDENCE_TYPE = "seed_curated"
EXACT_SHEET_TOKENS = frozenset({"sheet_directory", "sheet_row"})
SHEET_EVIDENCE_PREFIX = "sheet_roles_open_"
PROVENANCE_FIELDS = ("discoveryMethod", "discoveryStage", "evidenceTypes")
BACKUP_PREFIX = "source-registry-sheet-cleanup-backup-"

METADATA_DROP_FIELDS = ("sourceDirectory", "sourceDirectoryUrl")
URL_FIELD_KEYS = ("careersUrl", "listing_url")
OPTIONAL_URL_KEYS = ("sourceDirectoryEntryUrl",)
REGISTRY_URL_KEYS = (*URL_FIELD_KEYS, *OPTIONAL_URL_KEYS, "api_url", "board_url", "url", "pages")

# Verified live targets without login on 2026-12-16. IDs stay unchanged.
URL_FIXES: dict[str, str] = {
    "static:listing_url:https://offroadgames.co/join-us.html": (
        "https://careers.legodigitalplay.com/jobs"
    ),
    "static:listing_url:https://careers.rebellion.com/#vacancies": (
        "https://apply.workable.com/rebellion/"
    ),
    "static:listing_url:https://maglab.com.tr/career/": "https://www.maglab.com.tr/careers",
    "static:listing_url:https://www.zenimaxonline.com/careers": (
        "https://careers.zenimax.com/us/en/zenimax-online-careers"
    ),
    "static:listing_url:https://www.applovin.com/jobs/": "https://www.applovin.com/en/careers",
    "smartrecruiters:company_id:heartmachine": "https://www.heartmachine.com/careers",
}
UNRESOLVED_URL_FIXES: dict[str, str] = {
    "static:listing_url:https://www.robotsquid.com/careers": (
        "HTTPS certificate expired on both robotsquid.com and www.robotsquid.com on "
        "2026-12-16; HTTP redirects to the broken HTTPS site. Leave unchanged or retire."
    ),
}


def _load_state(
    data_dir: Path,
    *,
    metadata_cache: dict[str, tuple[dict[str, Any], str]] | None = None,
    storage_caches: dict[str, dict[str, Any]] | None = None,
) -> dict[str, list[dict[str, Any]]]:
    state: dict[str, list[dict[str, Any]]] = {}
    effective_metadata_cache = metadata_cache if metadata_cache is not None else {}
    for bucket, path in zip(
        ("active", "pending", "rejected"),
        source_registry_bucket_paths(data_dir),
        strict=True,
    ):
        load_kwargs: dict[str, Any] = {"metadata_cache": effective_metadata_cache}
        if storage_caches is not None:
            load_kwargs["storage_cache"] = storage_caches.setdefault(str(path.resolve()), {})
        rows, status = load_json_array_with_status(path, [], **load_kwargs)
        if status in REGISTRY_CORRUPT_READ_STATUSES or (
            bucket != "rejected" and status not in {"ok", "journal"}
        ):
            raise ValueError(f"{path.name} is {status}")
        state[bucket] = [dict(row) for row in rows]
    return state


def _storage_snapshot_for(
    data_dir: Path, storage_caches: dict[str, dict[str, Any]] | None
) -> dict[str, dict[str, Any]] | None:
    if not storage_caches:
        return None
    snapshot: dict[str, dict[str, Any]] = {}
    for bucket, path in zip(
        ("active", "pending", "rejected"),
        source_registry_bucket_paths(data_dir),
        strict=True,
    ):
        cache = storage_caches.get(str(path.resolve()))
        if cache is not None:
            snapshot[bucket] = cache
    return snapshot or None


def _norm_url(value: Any) -> str:
    return str(value or "").strip().rstrip("/").lower()


def _row_id_url(source_id: str) -> str:
    marker = ":listing_url:"
    if marker in source_id:
        return source_id.split(marker, 1)[1].strip()
    return ""


def _repointable_urls(row: dict[str, Any], *, target: str) -> set[str]:
    """Return old URLs a fix may repoint, never including the target itself."""
    values = {_norm_url(row.get(key)) for key in URL_FIELD_KEYS}
    values.add(_norm_url(_row_id_url(str(row.get("id") or ""))))
    values.discard(_norm_url(target))
    values.discard("")
    return values


def _row_url_snapshot(row: dict[str, Any]) -> dict[str, Any]:
    snapshot: dict[str, Any] = {}
    for key in REGISTRY_URL_KEYS:
        if key not in row:
            continue
        value = row.get(key)
        snapshot[key] = list(value) if isinstance(value, list) else value
    return snapshot


def _is_sheet_row(row: dict[str, Any]) -> bool:
    if str(row.get("sourceDirectory") or "").strip() in SHEET_EVIDENCE_SOURCES:
        return True
    if DEAD_SHEET_ID in str(row.get("sourceDirectoryUrl") or ""):
        return True
    if str(row.get("evidenceSource") or "").strip() in SHEET_EVIDENCE_SOURCES:
        return True
    return bool(_sheet_provenance_paths(row))


def _is_sheet_token(value: Any) -> bool:
    token = str(value or "").strip().lower()
    return token in EXACT_SHEET_TOKENS or token.startswith(SHEET_EVIDENCE_PREFIX)


def _canonical_evidence_type(value: Any) -> Any:
    if not isinstance(value, str):
        return value
    return LEGACY_EVIDENCE_TYPE_MAP.get(value.strip().lower(), value)


def _clean_evidence_types(value: Any) -> tuple[Any, bool]:
    if not isinstance(value, list):
        return value, False
    cleaned: list[Any] = []
    changed = False
    removed_sheet = False
    for item in value:
        if _is_sheet_token(item):
            removed_sheet = True
            changed = True
            continue
        mapped = _canonical_evidence_type(item)
        if mapped != item:
            changed = True
        if mapped in cleaned:
            changed = True
            continue
        cleaned.append(mapped)
    if not changed:
        return value, False
    if removed_sheet and SHEET_EVIDENCE_TYPE not in cleaned:
        cleaned.append(SHEET_EVIDENCE_TYPE)
    return cleaned, True


def _sheet_provenance_paths(row: dict[str, Any]) -> list[str]:
    paths: list[str] = []
    if _is_sheet_token(row.get("discoveryMethod")):
        paths.append("discoveryMethod")
    if _is_sheet_token(row.get("discoveryStage")):
        paths.append("discoveryStage")
    evidence_types = row.get("evidenceTypes")
    if isinstance(evidence_types, list):
        for index, item in enumerate(evidence_types):
            if _is_sheet_token(item):
                paths.append(f"evidenceTypes[{index}]")
    return paths


def _has_sheet_labels(row: dict[str, Any]) -> bool:
    if str(row.get("sourceDirectory") or "").strip() == "sheet_directory":
        return True
    if str(row.get("evidenceSource") or "").strip() == "sheet_directory":
        return True
    if _sheet_provenance_paths(row):
        return True
    return "(sheet)" in str(row.get("name") or "").lower()


def _dead_sheet_paths(row: dict[str, Any]) -> list[str]:
    paths: list[str] = []

    def walk(value: Any, path: str) -> None:
        if isinstance(value, dict):
            for key, item in value.items():
                walk(item, f"{path}.{key}" if path else str(key))
        elif isinstance(value, list):
            for item in value:
                walk(item, f"{path}[]")
        elif isinstance(value, str) and (DEAD_SHEET_NAME in value or DEAD_SHEET_ID in value):
            paths.append(path)

    walk(row, "")
    return sorted(set(paths))


def _clean_metadata(row: dict[str, Any]) -> None:
    for field in METADATA_DROP_FIELDS:
        row.pop(field, None)
    if str(row.get("evidenceSource") or "").strip() in SHEET_EVIDENCE_SOURCES:
        row["evidenceSource"] = PLAIN_EVIDENCE_SOURCE
    for field, value in (
        ("discoveryMethod", SHEET_DISCOVERY_METHOD),
        ("discoveryStage", SHEET_DISCOVERY_STAGE),
    ):
        if _is_sheet_token(row.get(field)):
            row[field] = value
    evidence_types, evidence_changed = _clean_evidence_types(row.get("evidenceTypes"))
    if evidence_changed:
        row["evidenceTypes"] = evidence_types


def _apply_url_fix(row: dict[str, Any], target: str) -> None:
    old_values = _repointable_urls(row, target=target)
    if not any(key in row for key in URL_FIELD_KEYS):
        raise ValueError(f"row {row.get('id')} has no careersUrl/listing_url field")
    for key in URL_FIELD_KEYS:
        if key in row:
            row[key] = target
    for key in OPTIONAL_URL_KEYS:
        if key in row and _norm_url(row.get(key)) in old_values:
            row[key] = target
    pages = row.get("pages")
    if isinstance(pages, list):
        mapped: list[Any] = []
        for item in pages:
            replacement = (
                target if isinstance(item, str) and _norm_url(item) in old_values else item
            )
            if replacement not in mapped:
                mapped.append(replacement)
        row["pages"] = mapped


def _changed_fields(before: dict[str, Any], after: dict[str, Any]) -> list[str]:
    keys = set(before) | set(after)
    return sorted(
        key for key in keys if key not in before or key not in after or before[key] != after[key]
    )


def _validated_row_id(bucket: str, source_row: Any) -> str:
    if not isinstance(source_row, dict):
        raise ValueError(f"non-object row in {bucket}")
    row_id = str(source_row.get("id") or "").strip()
    if not row_id:
        raise ValueError(f"row without id in {bucket}")
    return row_id


def _duplicate_url_targets(
    state: dict[str, list[dict[str, Any]]],
) -> dict[str, dict[str, str]]:
    active_rows = [row for row in state.get("active", []) if isinstance(row, dict)]
    pending_rows = [row for row in state.get("pending", []) if isinstance(row, dict)]
    fix_rows: list[tuple[str, dict[str, Any], str]] = []
    for row in [*active_rows, *pending_rows]:
        row_id = str(row.get("id") or "").strip()
        target = URL_FIXES.get(row_id)
        if row_id and target:
            fix_rows.append((row_id, row, target))
    if not fix_rows:
        return {}
    index = build_repoint_index(active_rows=active_rows, pending_rows=pending_rows)
    duplicates: dict[str, dict[str, str]] = {}
    for row_id, row, target in fix_rows:
        duplicate = find_repoint_duplicate_in_index(row, target, index)
        if duplicate is not None:
            duplicates[row_id] = duplicate
    return duplicates


def _plan_row(
    bucket: str,
    source_row: dict[str, Any],
    row_id: str,
    duplicates: dict[str, dict[str, str]],
) -> dict[str, Any]:
    before = source_row
    row_is_sheet = _is_sheet_row(source_row)
    selected = bucket != "rejected" and row_is_sheet
    row = source_row
    if selected:
        row = dict(source_row)
        _clean_metadata(row)
    fix_target = URL_FIXES.get(row_id)
    unresolved_reason = UNRESOLVED_URL_FIXES.get(row_id)
    duplicate = duplicates.get(row_id) if bucket != "rejected" else None
    if bucket != "rejected" and fix_target and duplicate is None:
        if row is source_row:
            row = dict(source_row)
        _apply_url_fix(row, fix_target)
    fields_changed = _changed_fields(before, row)
    remaining_dead = (
        sorted(set(_dead_sheet_paths(row) + _sheet_provenance_paths(row))) if selected else []
    )
    return {
        "before": before,
        "row": row,
        "row_is_sheet": row_is_sheet,
        "selected": selected,
        "fix_target": fix_target,
        "unresolved_reason": unresolved_reason,
        "duplicate": duplicate,
        "fields_changed": fields_changed,
        "remaining_dead": remaining_dead,
    }


def _row_skip(
    bucket: str, row_id: str, row_plan: dict[str, Any]
) -> tuple[str, dict[str, Any] | None]:
    base = {"id": row_id, "bucket": bucket}
    if bucket == "rejected":
        if row_plan["row_is_sheet"] or row_plan["fix_target"] or row_plan["unresolved_reason"]:
            return "rejectedBucket", {**base, "reason": "rejected_bucket"}
        return "notSheetRow", None
    if row_plan["unresolved_reason"]:
        return "unresolvedUrlFix", {
            **base,
            "reason": "unresolved_url_fix",
            "urlFixTarget": row_plan["fix_target"],
            "detail": row_plan["unresolved_reason"],
        }
    duplicate = row_plan["duplicate"]
    if duplicate:
        return "duplicateUrlFix", {
            **base,
            "reason": "duplicate_url_target",
            "urlFixTarget": row_plan["fix_target"],
            "matchedSourceId": duplicate["matchedSourceId"],
            "matchedState": duplicate["matchedState"],
        }
    if row_plan["fields_changed"]:
        return "", None
    if row_plan["selected"] or row_plan["fix_target"] or _has_sheet_labels(row_plan["row"]):
        return "alreadyClean", {**base, "reason": "already_clean"}
    return "notSheetRow", None


def _url_fix_result(bucket: str, row_id: str, row_plan: dict[str, Any]) -> dict[str, Any]:
    target = URL_FIXES[row_id]
    item: dict[str, Any] = {"id": row_id, "newUrl": target}
    if bucket == "rejected":
        item["status"] = "skipped_rejected"
    elif row_plan["duplicate"]:
        duplicate = row_plan["duplicate"]
        item["status"] = "skipped_duplicate"
        item["matchedSourceId"] = duplicate["matchedSourceId"]
        item["matchedState"] = duplicate["matchedState"]
    elif _row_url_snapshot(row_plan["before"]) != _row_url_snapshot(row_plan["row"]):
        item["status"] = "planned"
    else:
        item["status"] = "already_applied"
    return item


def _raise_on_deadline(deadline_monotonic: float | None, message: str) -> None:
    if _deadline_passed(deadline_monotonic):
        raise TimeoutError(message)


def _plan_state(
    state: dict[str, list[dict[str, Any]]],
    *,
    deadline_monotonic: float | None = None,
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, Any]]:
    _raise_on_deadline(deadline_monotonic, "sheet cleanup deadline passed before planning")
    duplicates = _duplicate_url_targets(state)
    _raise_on_deadline(deadline_monotonic, "sheet cleanup deadline passed after repoint check")
    planned: dict[str, list[dict[str, Any]]] = {"active": [], "pending": [], "rejected": []}
    sheet_counts = {"active": 0, "pending": 0}
    changes: list[dict[str, Any]] = []
    skips: list[dict[str, Any]] = []
    skip_counts = {
        "notSheetRow": 0,
        "alreadyClean": 0,
        "rejectedBucket": 0,
        "unresolvedUrlFix": 0,
        "duplicateUrlFix": 0,
    }
    residual: list[dict[str, Any]] = []
    selected_ids: set[str] = set()
    fixed_ids: set[str] = set()
    url_fix_results: dict[str, dict[str, Any]] = {}
    for bucket in ("active", "pending", "rejected"):
        for row_index, source_row in enumerate(state.get(bucket, [])):
            if row_index % 64 == 0:
                _raise_on_deadline(
                    deadline_monotonic, "sheet cleanup deadline passed while planning"
                )
            row_id = _validated_row_id(bucket, source_row)
            row_plan = _plan_row(bucket, source_row, row_id, duplicates)
            planned[bucket].append(row_plan["row"])
            if row_plan["selected"]:
                sheet_counts[bucket] += 1
                selected_ids.add(row_id)
            if bucket != "rejected" and row_plan["fix_target"] and not row_plan["duplicate"]:
                fixed_ids.add(row_id)
            if row_plan["fields_changed"]:
                changes.append(
                    {
                        "id": row_id,
                        "bucket": bucket,
                        "fieldsChanged": row_plan["fields_changed"],
                        "urlFixTarget": row_plan["fix_target"],
                    }
                )
            skip_key, skip_entry = _row_skip(bucket, row_id, row_plan)
            if skip_entry is not None:
                skip_counts[skip_key] += 1
                skips.append(skip_entry)
            if row_plan["remaining_dead"]:
                residual.append({"id": row_id, "paths": row_plan["remaining_dead"]})
            if row_id in URL_FIXES:
                url_fix_results[row_id] = _url_fix_result(bucket, row_id, row_plan)
    url_fixes = [
        url_fix_results.get(source_id, {"id": source_id, "newUrl": target, "status": "missing"})
        for source_id, target in URL_FIXES.items()
    ]
    skip_counts["total"] = sum(skip_counts.values())
    plan = {
        "sheetRows": {
            "active": sheet_counts["active"],
            "pending": sheet_counts["pending"],
            "total": sheet_counts["active"] + sheet_counts["pending"],
        },
        "urlFixes": url_fixes,
        "perRowChanges": changes,
        "skippedRows": skips,
        "skippedCounts": skip_counts,
        "residualDeadSheetRefs": residual,
        "selectedIds": sorted(selected_ids),
        "fixedIds": sorted(fixed_ids),
    }
    return planned, plan


def _backup_storage(data_dir: Path) -> Path:
    files = registry_storage_files(data_dir)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    backup_dir = data_dir / f"{BACKUP_PREFIX}{stamp}-{os.getpid()}-{uuid.uuid4().hex[:8]}"
    backup_dir.mkdir(parents=True, exist_ok=False)
    for path in files:
        shutil.copy2(path, backup_dir / path.name)
    return backup_dir


def _restore_storage(data_dir: Path, backup_dir: Path) -> None:
    for path in registry_storage_files(data_dir):
        path.unlink(missing_ok=True)
    for path in sorted(backup_dir.iterdir()):
        if path.is_file():
            shutil.copy2(path, data_dir / path.name)


def _allowed_change_fields(selected: bool, fixed: bool) -> set[str]:
    allowed: set[str] = set()
    if selected:
        allowed |= set(METADATA_DROP_FIELDS) | {"evidenceSource"} | set(PROVENANCE_FIELDS)
    if fixed:
        allowed |= set(REGISTRY_URL_KEYS)
    return allowed


def _selected_row_problems(
    row_id: str, before: dict[str, Any], after: dict[str, Any], *, fixed: bool
) -> list[str]:
    expected = dict(before)
    _clean_metadata(expected)
    problems: list[str] = []
    if "sourceDirectory" in after or "sourceDirectoryUrl" in after:
        problems.append(f"{row_id} still carries sourceDirectory metadata")
    for field in ("evidenceSource", *PROVENANCE_FIELDS):
        if (field in expected) != (field in after) or after.get(field) != expected.get(field):
            problems.append(f"{row_id} {field} does not match the cleaned value")
    remaining = _dead_sheet_paths(after)
    if remaining:
        problems.append(f"{row_id} still has dead sheet refs: {remaining}")
    if not fixed and _row_url_snapshot(before) != _row_url_snapshot(after):
        problems.append(f"{row_id} URL changed without a verified fix")
    return problems


def _fixed_row_problems(row_id: str, before: dict[str, Any], after: dict[str, Any]) -> list[str]:
    problems: list[str] = []
    target = URL_FIXES[row_id]
    old_urls = _repointable_urls(before, target=target)
    for key in URL_FIELD_KEYS:
        if key in before and after.get(key) != target:
            problems.append(f"{row_id} {key} is not {target}")
    for key in OPTIONAL_URL_KEYS:
        if key in before and _norm_url(before.get(key)) in old_urls and after.get(key) != target:
            problems.append(f"{row_id} {key} is not {target}")
    pages = after.get("pages")
    if isinstance(pages, list) and any(
        isinstance(item, str) and _norm_url(item) in old_urls for item in pages
    ):
        problems.append(f"{row_id} pages still carries the old URL")
    return problems


def _verify_row_pair(
    row_id: str,
    before: dict[str, Any],
    after: dict[str, Any],
    selected_ids: set[str],
    fix_ids: set[str],
) -> list[str]:
    problems: list[str] = []
    if before.get("registryState") != after.get("registryState"):
        problems.append(f"{row_id} registryState changed")
    selected = row_id in selected_ids
    fixed = row_id in fix_ids
    if not selected and not fixed:
        if before != after:
            problems.append(f"{row_id} non-target row changed")
        return problems
    allowed = _allowed_change_fields(selected, fixed)
    unexpected = set(_changed_fields(before, after)) - allowed
    if unexpected:
        problems.append(f"{row_id} unexpected fields changed: {sorted(unexpected)}")
    if selected:
        problems.extend(_selected_row_problems(row_id, before, after, fixed=fixed))
    if fixed:
        problems.extend(_fixed_row_problems(row_id, before, after))
    return problems


def _verify_bucket_rows(
    bucket: str,
    before_rows: dict[str, dict[str, Any]],
    after_rows: dict[str, dict[str, Any]],
    selected_ids: set[str],
    fix_ids: set[str],
) -> list[str]:
    if set(before_rows) != set(after_rows):
        return [f"{bucket} id set changed"]
    problems: list[str] = []
    for row_id, before in before_rows.items():
        problems.extend(_verify_row_pair(row_id, before, after_rows[row_id], selected_ids, fix_ids))
    return problems


def _verify_state(
    before_state: dict[str, list[dict[str, Any]]],
    after_state: dict[str, list[dict[str, Any]]],
    plan: dict[str, Any] | None = None,
) -> list[str]:
    if plan is None:
        _, plan = _plan_state(before_state)
    problems: list[str] = []
    before_counts = {bucket: len(rows) for bucket, rows in before_state.items()}
    after_counts = {bucket: len(rows) for bucket, rows in after_state.items()}
    if before_counts != after_counts:
        problems.append("bucket row counts changed")
    for bucket in ("active", "pending"):
        before_ids = [str(row.get("id") or "") for row in before_state[bucket]]
        after_ids = [str(row.get("id") or "") for row in after_state[bucket]]
        if before_ids != after_ids:
            problems.append(f"{bucket} row ids/order changed")
    selected_ids = set(plan.get("selectedIds") or [])
    fix_ids = set(plan.get("fixedIds") or [])
    for bucket in ("active", "pending", "rejected"):
        before_rows = {str(row.get("id") or ""): row for row in before_state[bucket]}
        after_rows = {str(row.get("id") or ""): row for row in after_state[bucket]}
        problems.extend(_verify_bucket_rows(bucket, before_rows, after_rows, selected_ids, fix_ids))
    return problems


def _receipt(
    *,
    data_dir: Path,
    authority: str,
    applied: bool,
    plan: dict[str, Any],
    backup_dir: Path | None,
    verification: dict[str, Any] | None,
) -> dict[str, Any]:
    changed_count = len(plan["perRowChanges"])
    url_fixes = [
        {
            **item,
            "status": (
                "changed"
                if applied
                else "would_change"
                if item["status"] == "planned"
                else item["status"]
            ),
        }
        if item["status"] == "planned"
        else item
        for item in plan["urlFixes"]
    ]
    return {
        "ok": True,
        "applied": applied,
        "dryRun": not applied,
        "changedCount": changed_count,
        "changed": bool(applied and changed_count),
        "dataDir": str(data_dir),
        "authorityMode": authority,
        "sheetRows": plan["sheetRows"],
        "urlFixes": url_fixes,
        "perRowChanges": plan["perRowChanges"],
        "skippedRows": plan["skippedRows"],
        "skippedCounts": plan["skippedCounts"],
        "backupPath": str(backup_dir) if backup_dir else None,
        "verification": verification,
        "errorCode": None,
    }


def _error_receipt(
    code: str,
    error: str,
    *,
    backup_dir: Path | None = None,
    **extra: Any,
) -> dict[str, Any]:
    return {
        "ok": False,
        "errorCode": code,
        "error": error,
        "changedCount": 0,
        "perRowChanges": [],
        "skippedRows": [],
        "skippedCounts": {},
        "backupPath": str(backup_dir) if backup_dir else None,
        **extra,
    }


def _check_expected(
    plan_sheet_rows: dict[str, int],
    expect_active: int | None,
    expect_pending: int | None,
) -> tuple[bool, dict[str, Any]]:
    expected = {
        "active": expect_active,
        "pending": expect_pending,
        "total": (
            expect_active + expect_pending
            if expect_active is not None and expect_pending is not None
            else None
        ),
    }
    matched = (expect_active is None or expect_active == plan_sheet_rows["active"]) and (
        expect_pending is None or expect_pending == plan_sheet_rows["pending"]
    )
    return matched, expected


def _validate_cleanup_request(
    data_dir: Path,
    *,
    apply: bool,
    expect_active_sheet_rows: int | None,
    expect_pending_sheet_rows: int | None,
) -> tuple[int, dict[str, Any]] | None:
    if not data_dir.is_dir():
        return 2, _error_receipt("data_dir_missing", f"data dir does not exist: {data_dir}")
    if apply and (expect_active_sheet_rows is None or expect_pending_sheet_rows is None):
        return 2, _error_receipt(
            "expected_counts_required",
            "--apply requires --expect-active-sheet-rows and --expect-pending-sheet-rows",
        )
    return None


def _authority_or_error(data_dir: Path) -> tuple[str, dict[str, Any] | None]:
    try:
        authority = _read_authority_mode(data_dir)
    except (OSError, RuntimeError, sqlite3.Error, TypeError, ValueError) as exc:
        return "", _error_receipt("authority_read_failed", f"cannot read storage authority: {exc}")
    if authority != "json":
        return "", _error_receipt(
            "unsupported_authority",
            f"unsupported storage authority {authority!r}; this tool writes the JSON registry only",
        )
    return authority, None


def _state_or_error(
    data_dir: Path,
    *,
    metadata_cache: dict[str, tuple[dict[str, Any], str]] | None = None,
    storage_caches: dict[str, dict[str, Any]] | None = None,
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, Any] | None]:
    try:
        return (
            _load_state(
                data_dir,
                metadata_cache=metadata_cache,
                storage_caches=storage_caches,
            ),
            None,
        )
    except (EOFError, KeyError, OSError, TypeError, ValueError) as exc:
        return {}, _error_receipt("read_failed", f"cannot read registry state: {exc}")


def _plan_or_error(
    before_state: dict[str, list[dict[str, Any]]],
    *,
    deadline_monotonic: float | None = None,
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, Any], dict[str, Any] | None]:
    try:
        planned_state, plan = _plan_state(before_state, deadline_monotonic=deadline_monotonic)
    except TimeoutError:
        return (
            {},
            {},
            _error_receipt("cleanup_timeout", "sheet cleanup deadline passed while planning"),
        )
    except (KeyError, TypeError, ValueError) as exc:
        return {}, {}, _error_receipt("plan_failed", f"cannot build plan: {exc}")
    residual = plan.get("residualDeadSheetRefs") or []
    if residual:
        return (
            {},
            plan,
            _error_receipt(
                "residual_dead_sheet_refs",
                "selected rows still carry dead sheet references after cleanup",
                residualDeadSheetRefs=residual[:20],
            ),
        )
    return planned_state, plan, None


def _deadline_passed(deadline_monotonic: float | None) -> bool:
    return deadline_monotonic is not None and time.monotonic() >= deadline_monotonic


def _cleanup_save_kwargs(
    metadata_cache: dict[str, tuple[dict[str, Any], str]] | None,
    storage_snapshot: dict[str, dict[str, Any]] | None,
) -> dict[str, Any]:
    kwargs: dict[str, Any] = {}
    if storage_snapshot is not None and callable_accepts_kwarg(
        save_registry_state_atomic, "storage_snapshot"
    ):
        kwargs["storage_snapshot"] = storage_snapshot
    if metadata_cache is not None and callable_accepts_kwarg(
        save_registry_state_atomic, "metadata_cache"
    ):
        kwargs["metadata_cache"] = metadata_cache
    return kwargs


def _captured_cleanup_readback(
    data_dir: Path, captured_writes: dict[str, Any]
) -> dict[str, list[dict[str, Any]]]:
    active, pending, rejected = source_registry_bucket_paths(data_dir)
    state_keys = {
        bucket: str(path.resolve())
        for bucket, path in zip(
            ("active", "pending", "rejected"),
            (active, pending, rejected),
            strict=True,
        )
    }
    if all(key in captured_writes for key in state_keys.values()):
        return {
            bucket: [dict(row) for row in captured_writes[key] if isinstance(row, dict)]
            for bucket, key in state_keys.items()
        }
    return _load_state(data_dir)


def _apply_and_verify(
    *,
    data_dir: Path,
    authority: str,
    before_state: dict[str, list[dict[str, Any]]],
    planned_state: dict[str, list[dict[str, Any]]],
    plan: dict[str, Any],
    deadline_monotonic: float | None = None,
    metadata_cache: dict[str, tuple[dict[str, Any], str]] | None = None,
    storage_snapshot: dict[str, dict[str, Any]] | None = None,
) -> tuple[int, dict[str, Any]]:
    if _deadline_passed(deadline_monotonic):
        return 1, _error_receipt("cleanup_timeout", "sheet cleanup deadline passed")
    try:
        backup_dir = _backup_storage(data_dir)
    except OSError as exc:
        return 1, _error_receipt("backup_failed", f"cannot back up registry storage: {exc}")
    if _deadline_passed(deadline_monotonic):
        return 1, _error_receipt(
            "cleanup_timeout",
            "sheet cleanup deadline passed before save",
            backup_dir=backup_dir,
        )
    captured_writes: dict[str, Any] = {}
    try:
        active, pending, rejected = source_registry_bucket_paths(data_dir)
        save_kwargs = _cleanup_save_kwargs(metadata_cache, storage_snapshot)
        with capture_registry_writes() as captured:
            captured_writes = captured
            save_registry_state_atomic(active, pending, rejected, planned_state, **save_kwargs)
        after_state = _captured_cleanup_readback(data_dir, captured_writes)
    except (EOFError, KeyError, OSError, RuntimeError, TypeError, ValueError) as exc:
        _restore_storage(data_dir, backup_dir)
        return 1, _error_receipt(
            "save_failed",
            f"cannot save registry state: {exc}",
            backup_dir=backup_dir,
        )
    try:
        problems = _verify_state(before_state, after_state, plan=plan)
    except (KeyError, TypeError, ValueError) as exc:
        _restore_storage(data_dir, backup_dir)
        return 1, _error_receipt(
            "verification_failed",
            f"cannot verify registry state: {exc}",
            backup_dir=backup_dir,
        )
    if problems:
        _restore_storage(data_dir, backup_dir)
        return 1, _error_receipt(
            "verification_failed",
            "; ".join(problems),
            backup_dir=backup_dir,
            verification={"ok": False, "problems": problems[:20]},
        )
    # A save that finished and verified cleanly is kept even if it crossed the
    # deadline: restoring it would throw away the completed cleanup and make
    # every later startup repeat the same slow work.
    return 0, _receipt(
        data_dir=data_dir,
        authority=authority,
        applied=True,
        plan=plan,
        backup_dir=backup_dir,
        verification={"ok": True},
    )


def _run_cleanup(
    data_dir: Path,
    *,
    apply: bool,
    expect_active_sheet_rows: int | None,
    expect_pending_sheet_rows: int | None,
    deadline_monotonic: float | None = None,
) -> tuple[int, dict[str, Any]]:
    if _deadline_passed(deadline_monotonic):
        return 1, _error_receipt("cleanup_timeout", "sheet cleanup deadline passed")
    authority, authority_error = _authority_or_error(data_dir)
    if authority_error is not None:
        return 1, authority_error
    metadata_cache: dict[str, tuple[dict[str, Any], str]] = {}
    storage_caches: dict[str, dict[str, Any]] = {}
    before_state, state_error = _state_or_error(
        data_dir,
        metadata_cache=metadata_cache,
        storage_caches=storage_caches,
    )
    if state_error is not None:
        return 1, state_error
    planned_state, plan, plan_error = _plan_or_error(before_state)
    if plan_error is not None:
        return 1, plan_error
    matched, expected = _check_expected(
        plan["sheetRows"],
        expect_active_sheet_rows,
        expect_pending_sheet_rows,
    )
    if not matched:
        return 2, _error_receipt(
            "expected_counts_mismatch",
            "sheet-row counts do not match the expected counts",
            actualSheetRows=plan["sheetRows"],
            expectedSheetRows=expected,
        )
    if not apply or not plan["perRowChanges"]:
        return 0, _receipt(
            data_dir=data_dir,
            authority=authority,
            applied=apply,
            plan=plan,
            backup_dir=None,
            verification=None,
        )
    return _apply_and_verify(
        data_dir=data_dir,
        authority=authority,
        before_state=before_state,
        planned_state=planned_state,
        plan=plan,
        deadline_monotonic=deadline_monotonic,
        metadata_cache=metadata_cache,
        storage_snapshot=_storage_snapshot_for(data_dir, storage_caches),
    )


def cleanup_sheet_metadata(
    data_dir: Path,
    *,
    apply: bool,
    expect_active_sheet_rows: int | None = None,
    expect_pending_sheet_rows: int | None = None,
) -> tuple[int, dict[str, Any]]:
    data_dir = Path(data_dir).expanduser().resolve()
    request_error = _validate_cleanup_request(
        data_dir,
        apply=apply,
        expect_active_sheet_rows=expect_active_sheet_rows,
        expect_pending_sheet_rows=expect_pending_sheet_rows,
    )
    if request_error is not None:
        return request_error
    lock = source_registry_write_lock(data_dir) if apply else nullcontext()
    with lock:
        return _run_cleanup(
            data_dir,
            apply=apply,
            expect_active_sheet_rows=expect_active_sheet_rows,
            expect_pending_sheet_rows=expect_pending_sheet_rows,
        )


def _cleanup_timeout_receipt(
    message: str = "sheet cleanup deadline passed",
) -> tuple[int, dict[str, Any]]:
    return 1, _error_receipt("cleanup_timeout", message)


def _remaining_lock_timeout(
    lock_timeout_s: float, deadline_monotonic: float | None
) -> float | None:
    if deadline_monotonic is None:
        return float(lock_timeout_s)
    remaining = deadline_monotonic - time.monotonic()
    if remaining <= 0:
        return None
    return min(float(lock_timeout_s), max(0.01, remaining))


def _storage_signature(data_dir: Path) -> tuple[tuple[str, int, int], ...]:
    signature: list[tuple[str, int, int]] = []
    for path in registry_storage_files(data_dir):
        try:
            stat = path.stat()
        except OSError:
            continue
        signature.append((path.name, int(stat.st_size), int(stat.st_mtime_ns)))
    return tuple(sorted(signature))


def _matched_prepared_plan(
    data_dir: Path,
    *,
    before_signature: tuple[tuple[str, int, int], ...] | None,
    before_state: dict[str, list[dict[str, Any]]] | None,
    planned_state: dict[str, list[dict[str, Any]]] | None,
    plan: dict[str, Any] | None,
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, list[dict[str, Any]]], dict[str, Any]] | None:
    if (
        before_signature is None
        or before_state is None
        or planned_state is None
        or plan is None
        or _storage_signature(data_dir) != before_signature
    ):
        return None
    return before_state, planned_state, plan


def _apply_prepared_cleanup(
    data_dir: Path,
    *,
    authority: str,
    before_state: dict[str, list[dict[str, Any]]],
    planned_state: dict[str, list[dict[str, Any]]],
    plan: dict[str, Any],
    deadline_monotonic: float | None,
    metadata_cache: dict[str, tuple[dict[str, Any], str]] | None = None,
    storage_snapshot: dict[str, dict[str, Any]] | None = None,
) -> tuple[int, dict[str, Any]]:
    if not plan.get("perRowChanges"):
        return 0, _receipt(
            data_dir=data_dir,
            authority=authority,
            applied=False,
            plan=plan,
            backup_dir=None,
            verification=None,
        )
    return _apply_and_verify(
        data_dir=data_dir,
        authority=authority,
        before_state=before_state,
        planned_state=planned_state,
        plan=plan,
        deadline_monotonic=deadline_monotonic,
        metadata_cache=metadata_cache,
        storage_snapshot=storage_snapshot,
    )


def _prepare_live_cleanup_outside_lock(
    data_dir: Path,
    *,
    deadline_monotonic: float | None,
) -> tuple[
    dict[str, Any] | None,
    tuple[int, dict[str, Any]] | None,
]:
    """Reload and replan after a concurrent change, without holding the lock."""
    if _deadline_passed(deadline_monotonic):
        return None, _cleanup_timeout_receipt()
    before_signature = _storage_signature(data_dir)
    metadata_cache: dict[str, tuple[dict[str, Any], str]] = {}
    storage_caches: dict[str, dict[str, Any]] = {}
    before_state, state_error = _state_or_error(
        data_dir,
        metadata_cache=metadata_cache,
        storage_caches=storage_caches,
    )
    if state_error is not None:
        return None, (1, state_error)
    planned_state, plan, plan_error = _plan_or_error(
        before_state, deadline_monotonic=deadline_monotonic
    )
    if plan_error is not None:
        return None, (1, plan_error)
    if _deadline_passed(deadline_monotonic):
        return None, _cleanup_timeout_receipt("sheet cleanup deadline passed before apply")
    return (
        {
            "before_signature": before_signature,
            "before_state": before_state,
            "planned_state": planned_state,
            "plan": plan,
            "metadata_cache": metadata_cache,
            "storage_snapshot": _storage_snapshot_for(data_dir, storage_caches),
        },
        None,
    )


def _apply_live_cleanup(
    data_dir: Path,
    *,
    lock_timeout_s: float,
    deadline_monotonic: float | None,
    before_signature: tuple[tuple[str, int, int], ...] | None = None,
    before_state: dict[str, list[dict[str, Any]]] | None = None,
    planned_state: dict[str, list[dict[str, Any]]] | None = None,
    plan: dict[str, Any] | None = None,
    metadata_cache: dict[str, tuple[dict[str, Any], str]] | None = None,
    storage_snapshot: dict[str, dict[str, Any]] | None = None,
) -> tuple[int, dict[str, Any]]:
    for _attempt in range(3):
        if _deadline_passed(deadline_monotonic):
            return _cleanup_timeout_receipt()
        effective_lock_timeout = _remaining_lock_timeout(lock_timeout_s, deadline_monotonic)
        if effective_lock_timeout is None:
            return _cleanup_timeout_receipt()
        try:
            with source_registry_write_lock(data_dir, timeout_s=effective_lock_timeout):
                if _deadline_passed(deadline_monotonic):
                    return _cleanup_timeout_receipt()
                authority, authority_error = _authority_or_error(data_dir)
                if authority_error is not None:
                    return 1, authority_error
                prepared = _matched_prepared_plan(
                    data_dir,
                    before_signature=before_signature,
                    before_state=before_state,
                    planned_state=planned_state,
                    plan=plan,
                )
                if prepared is not None:
                    matched_before, matched_planned, matched_plan = prepared
                    return _apply_prepared_cleanup(
                        data_dir,
                        authority=authority,
                        before_state=matched_before,
                        planned_state=matched_planned,
                        plan=matched_plan,
                        deadline_monotonic=deadline_monotonic,
                        metadata_cache=metadata_cache,
                        storage_snapshot=storage_snapshot,
                    )
        except SourceRegistryWriteLockTimeout as exc:
            return 1, _error_receipt("lock_timeout", str(exc))
        except (OSError, RuntimeError, sqlite3.Error, TypeError, ValueError) as exc:
            return 1, _error_receipt("automatic_cleanup_failed", f"cannot run cleanup: {exc}")
        reloaded, reload_error = _prepare_live_cleanup_outside_lock(
            data_dir,
            deadline_monotonic=deadline_monotonic,
        )
        if reload_error is not None:
            return reload_error
        assert reloaded is not None
        before_signature = reloaded["before_signature"]
        before_state = reloaded["before_state"]
        planned_state = reloaded["planned_state"]
        plan = reloaded["plan"]
        metadata_cache = reloaded["metadata_cache"]
        storage_snapshot = reloaded["storage_snapshot"]
    return 1, _error_receipt(
        "concurrent_change",
        "registry kept changing during automatic sheet cleanup",
    )


def cleanup_sheet_metadata_automatic(
    data_dir: Path,
    *,
    lock_timeout_s: float = 15.0,
    deadline_monotonic: float | None = None,
) -> tuple[int, dict[str, Any]]:
    """Run the cleanup with expected counts computed from the live rows.

    The state is loaded and planned once. A no-op returns before the write lock
    is created. When rows need changes, the write lock reuses that plan if the
    storage signature is unchanged, otherwise it releases the lock, reloads and
    rebuilds the plan, and retries so a concurrent write cannot be overwritten.
    """
    data_dir = Path(data_dir).expanduser().resolve()
    if _deadline_passed(deadline_monotonic):
        return _cleanup_timeout_receipt()
    request_error = _validate_cleanup_request(
        data_dir,
        apply=False,
        expect_active_sheet_rows=None,
        expect_pending_sheet_rows=None,
    )
    if request_error is not None:
        return request_error
    authority, authority_error = _authority_or_error(data_dir)
    if authority_error is not None:
        return 1, authority_error
    before_signature = _storage_signature(data_dir)
    metadata_cache: dict[str, tuple[dict[str, Any], str]] = {}
    storage_caches: dict[str, dict[str, Any]] = {}
    before_state, state_error = _state_or_error(
        data_dir,
        metadata_cache=metadata_cache,
        storage_caches=storage_caches,
    )
    if state_error is not None:
        return 1, state_error
    if _deadline_passed(deadline_monotonic):
        return _cleanup_timeout_receipt("sheet cleanup deadline passed after load")
    planned_state, plan, plan_error = _plan_or_error(
        before_state, deadline_monotonic=deadline_monotonic
    )
    if plan_error is not None:
        return 1, plan_error
    if _deadline_passed(deadline_monotonic):
        return _cleanup_timeout_receipt("sheet cleanup deadline passed after planning")
    if not plan.get("perRowChanges"):
        return 0, _receipt(
            data_dir=data_dir,
            authority=authority,
            applied=False,
            plan=plan,
            backup_dir=None,
            verification=None,
        )
    return _apply_live_cleanup(
        data_dir,
        lock_timeout_s=lock_timeout_s,
        deadline_monotonic=deadline_monotonic,
        before_signature=before_signature,
        before_state=before_state,
        planned_state=planned_state,
        plan=plan,
        metadata_cache=metadata_cache,
        storage_snapshot=_storage_snapshot_for(data_dir, storage_caches),
    )
