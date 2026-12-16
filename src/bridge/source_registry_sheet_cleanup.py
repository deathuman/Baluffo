"""Shared dead-sheet metadata cleanup and verified URL repair.

The offline CLI in ``tools/source_registry_sheet_cleanup.py`` and the admin
bridge route ``POST /registry/sheet-cleanup`` both call
``cleanup_sheet_metadata`` so the plan, backup, write, read-back verification,
and restore behavior cannot drift apart.

Safety contract:
- Dry run by default; ``apply=True`` is required to write.
- Apply requires exact expected active/pending sheet-row counts.
- The write is backed up first and restored on any save or verification error.
- Every row keeps its id, bucket, status and (unless a verified URL fix applies)
  its URLs. Sheet discovery provenance is replaced with the existing
  curated-seed schema values. A second run is a no-op.
"""

from __future__ import annotations

import copy
import os
import shutil
import sqlite3
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from src.bridge.registry_service import RegistryPaths, RegistryService
from src.bridge.storage_health import get_storage_store
from src.source_registry import (
    REGISTRY_CORRUPT_READ_STATUSES,
    load_json_array_with_status,
)
from src.source_registry_write_lock import source_registry_write_lock
from src.storage.source_registry_runtime import source_registry_state_hash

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
STORAGE_NAMES = (
    "source-registry-active.json",
    "source-registry-active.json.gz",
    "source-registry-active.jsonl",
    "source-registry-pending.json",
    "source-registry-pending.json.gz",
    "source-registry-pending.jsonl",
    "source-registry-rejected.json",
    "source-registry-rejected.json.gz",
    "source-registry-rejected.jsonl",
    "source-registry-metadata.json",
    "source-registry-metadata.json.gz",
)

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


def _build_service(data_dir: Path) -> RegistryService:
    return RegistryService(
        paths=RegistryPaths(
            active=data_dir / "source-registry-active.json",
            pending=data_dir / "source-registry-pending.json",
            rejected=data_dir / "source-registry-rejected.json",
        ),
        default_active=[],
        normalize_manual_static=lambda row: row,
    )


def _read_authority_mode(data_dir: Path) -> str:
    """Read the source-registry authority without the fail-open JSON fallback."""
    modes = get_storage_store(data_dir).get_authority_modes()
    return str(modes.get("sourceRegistry") or "json").strip().lower()


def _load_bucket(path: Path) -> tuple[list[dict[str, Any]], str]:
    rows, status = load_json_array_with_status(path, [])
    if status in REGISTRY_CORRUPT_READ_STATUSES:
        raise ValueError(f"{path.name} is {status}")
    return [dict(row) for row in rows], status


def _load_state(data_dir: Path) -> tuple[dict[str, list[dict[str, Any]]], dict[str, str]]:
    active, active_status = _load_bucket(data_dir / "source-registry-active.json")
    pending, pending_status = _load_bucket(data_dir / "source-registry-pending.json")
    rejected, rejected_status = _load_bucket(data_dir / "source-registry-rejected.json")
    if active_status not in {"ok", "journal"}:
        raise ValueError(f"active registry read status is {active_status}")
    if pending_status not in {"ok", "journal"}:
        raise ValueError(f"pending registry read status is {pending_status}")
    if rejected_status in REGISTRY_CORRUPT_READ_STATUSES:
        raise ValueError(f"rejected registry read status is {rejected_status}")
    return (
        {"active": active, "pending": pending, "rejected": rejected},
        {
            "active": active_status,
            "pending": pending_status,
            "rejected": rejected_status,
        },
    )


def _norm_url(value: Any) -> str:
    return str(value or "").strip().rstrip("/").lower()


def _row_id_url(source_id: str) -> str:
    marker = ":listing_url:"
    if marker in source_id:
        return source_id.split(marker, 1)[1].strip()
    return ""


def _repointable_urls(row: dict[str, Any]) -> set[str]:
    values = {_norm_url(row.get(key)) for key in URL_FIELD_KEYS}
    values.add(_norm_url(_row_id_url(str(row.get("id") or ""))))
    values.discard("")
    return values


def _is_sheet_row(row: dict[str, Any]) -> bool:
    if str(row.get("sourceDirectory") or "").strip() == DEAD_SHEET_NAME:
        return True
    if DEAD_SHEET_ID in str(row.get("sourceDirectoryUrl") or ""):
        return True
    if str(row.get("evidenceSource") or "").strip() == DEAD_SHEET_NAME:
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


def _clean_discovery_provenance(row: dict[str, Any]) -> int:
    changed = 0
    if _is_sheet_token(row.get("discoveryMethod")):
        row["discoveryMethod"] = SHEET_DISCOVERY_METHOD
        changed += 1
    if _is_sheet_token(row.get("discoveryStage")):
        row["discoveryStage"] = SHEET_DISCOVERY_STAGE
        changed += 1
    evidence_types, evidence_changed = _clean_evidence_types(row.get("evidenceTypes"))
    if evidence_changed:
        row["evidenceTypes"] = evidence_types
        changed += 1
    return changed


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
    """True when a row still carries generic sheet labels.

    Cleaned rows keep their ``(Sheet)`` name, so a second run can report them
    as already clean. Discovery provenance values are cleaned to the existing
    curated-seed schema values instead of being kept.
    """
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
        elif isinstance(value, str):
            if DEAD_SHEET_NAME in value or DEAD_SHEET_ID in value:
                paths.append(path)

    walk(row, "")
    return sorted(set(paths))


def _clean_metadata(row: dict[str, Any]) -> int:
    changed = 0
    for field in METADATA_DROP_FIELDS:
        if field in row:
            row.pop(field, None)
            changed += 1
    if str(row.get("evidenceSource") or "").strip() in SHEET_EVIDENCE_SOURCES:
        row["evidenceSource"] = PLAIN_EVIDENCE_SOURCE
        changed += 1
    changed += _clean_discovery_provenance(row)
    return changed


def _apply_url_fix(row: dict[str, Any], target: str) -> None:
    old_values = _repointable_urls(row)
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
    changed: list[str] = []
    for key in sorted(keys):
        if key not in before or key not in after or before[key] != after[key]:
            changed.append(key)
    return changed


def _field_changes(
    before: dict[str, Any], after: dict[str, Any], fields: list[str]
) -> dict[str, dict[str, Any]]:
    return {
        field: {
            "before": copy.deepcopy(before.get(field)) if field in before else None,
            "after": copy.deepcopy(after.get(field)) if field in after else None,
        }
        for field in fields
    }


def _validated_row_id(bucket: str, source_row: Any) -> str:
    if not isinstance(source_row, dict):
        raise ValueError(f"non-object row in {bucket}")
    row_id = str(source_row.get("id") or "").strip()
    if not row_id:
        raise ValueError(f"row without id in {bucket}")
    return row_id


def _url_fix_context(bucket: str, row_id: str) -> tuple[str | None, str | None]:
    if bucket == "rejected":
        return None, None
    return URL_FIXES.get(row_id), UNRESOLVED_URL_FIXES.get(row_id)


def _plan_row(bucket: str, source_row: dict[str, Any], row_id: str) -> dict[str, Any]:
    before = copy.deepcopy(source_row)
    row = copy.deepcopy(source_row)
    row_is_sheet = _is_sheet_row(row)
    selected = bucket != "rejected" and row_is_sheet
    metadata_changed = 0
    if selected:
        metadata_changed = _clean_metadata(row)
    old_evidence = str(source_row.get("evidenceSource") or "").strip()
    fix_target, unresolved_reason = _url_fix_context(bucket, row_id)
    if fix_target:
        _apply_url_fix(row, fix_target)
    fields_changed = _changed_fields(before, row)
    remaining_dead: list[str] = []
    if selected:
        remaining_dead = sorted(set(_dead_sheet_paths(row) + _sheet_provenance_paths(row)))
    return {
        "before": before,
        "row": row,
        "row_is_sheet": row_is_sheet,
        "selected": selected,
        "metadata_changed": metadata_changed,
        "evidence_updated": bool(
            selected and old_evidence in SHEET_EVIDENCE_SOURCES and metadata_changed
        ),
        "fix_target": fix_target,
        "unresolved_reason": unresolved_reason,
        "fields_changed": fields_changed,
        "remaining_dead": remaining_dead,
    }


def _change_entry(bucket: str, row_id: str, row_plan: dict[str, Any]) -> dict[str, Any]:
    row = row_plan["row"]
    fields_changed = row_plan["fields_changed"]
    return {
        "id": row_id,
        "bucket": bucket,
        "registryState": row.get("registryState"),
        "metadataCleaned": bool(row_plan["selected"] and row_plan["metadata_changed"]),
        "urlFixTarget": row_plan["fix_target"],
        "fieldsChanged": fields_changed,
        "fieldChanges": _field_changes(row_plan["before"], row, fields_changed),
    }


def _row_skip(
    bucket: str, row_id: str, row_plan: dict[str, Any]
) -> tuple[str, dict[str, Any] | None]:
    row = row_plan["row"]
    base = {"id": row_id, "bucket": bucket, "registryState": row.get("registryState")}
    if bucket == "rejected":
        if row_plan["row_is_sheet"] or row_plan["fix_target"] or row_plan["unresolved_reason"]:
            return "rejectedBucket", {**base, "reason": "rejected_bucket"}
        return "notSheetRow", None
    unresolved_reason = row_plan["unresolved_reason"]
    if unresolved_reason:
        return "unresolvedUrlFix", {
            **base,
            "reason": "unresolved_url_fix",
            "detail": unresolved_reason,
            "urlFixSkipped": True,
            "metadataCleaned": bool(row_plan["selected"] and row_plan["metadata_changed"]),
        }
    if row_plan["fields_changed"]:
        return "", None
    if row_plan["selected"] or row_plan["fix_target"] or _has_sheet_labels(row):
        return "alreadyClean", {
            **base,
            "reason": "already_clean",
            "urlFixTarget": row_plan["fix_target"],
        }
    return "notSheetRow", None


class _PlanAccumulator:
    def __init__(self, before_counts: dict[str, int]) -> None:
        self.before_counts = before_counts
        self.planned: dict[str, list[dict[str, Any]]] = {
            "active": [],
            "pending": [],
            "rejected": [],
        }
        self.selected_counts = {"active": 0, "pending": 0}
        self.changed_counts = {"active": 0, "pending": 0, "rejected": 0}
        self.skipped_counts = {
            "notSheetRow": 0,
            "alreadyClean": 0,
            "rejectedBucket": 0,
            "unresolvedUrlFix": 0,
        }
        self.evidence_source_updates = 0
        self.per_row_changes: list[dict[str, Any]] = []
        self.skipped_rows: list[dict[str, Any]] = []
        self.url_fix_by_id: dict[str, dict[str, Any]] = {}
        self.residual_paths: list[dict[str, Any]] = []

    def add_row(self, bucket: str, source_row: Any) -> None:
        row_id = _validated_row_id(bucket, source_row)
        row_plan = _plan_row(bucket, source_row, row_id)
        self._record_selected(bucket, row_plan)
        self._record_change(bucket, row_id, row_plan)
        self._record_url_fix(bucket, row_id, row_plan)
        self._record_residual(row_id, row_plan)
        self._record_skip(bucket, row_id, row_plan)
        self.planned[bucket].append(row_plan["row"])

    def _record_selected(self, bucket: str, row_plan: dict[str, Any]) -> None:
        if row_plan["selected"]:
            self.selected_counts[bucket] += 1
        if row_plan["evidence_updated"]:
            self.evidence_source_updates += 1

    def _record_change(self, bucket: str, row_id: str, row_plan: dict[str, Any]) -> None:
        fields_changed = row_plan["fields_changed"]
        if not fields_changed:
            return
        self.changed_counts[bucket] += 1
        self.per_row_changes.append(_change_entry(bucket, row_id, row_plan))

    def _record_url_fix(self, bucket: str, row_id: str, row_plan: dict[str, Any]) -> None:
        target = row_plan["fix_target"]
        if not target:
            return
        row = row_plan["row"]
        self.url_fix_by_id[row_id] = {
            "id": row_id,
            "bucket": bucket,
            "registryState": row.get("registryState"),
            "newUrl": target,
            "changed": bool(row_plan["fields_changed"]),
            "fieldsChanged": row_plan["fields_changed"],
        }

    def _record_residual(self, row_id: str, row_plan: dict[str, Any]) -> None:
        remaining = row_plan["remaining_dead"]
        if remaining:
            self.residual_paths.append({"id": row_id, "paths": remaining})

    def _record_skip(self, bucket: str, row_id: str, row_plan: dict[str, Any]) -> None:
        skip_key, skip_entry = _row_skip(bucket, row_id, row_plan)
        if skip_entry is None:
            return
        self.skipped_counts[skip_key] += 1
        self.skipped_rows.append(skip_entry)

    def finish(self) -> tuple[dict[str, list[dict[str, Any]]], dict[str, Any]]:
        url_fixes: list[dict[str, Any]] = []
        for source_id, target in URL_FIXES.items():
            item = self.url_fix_by_id.get(source_id)
            if item is None:
                item = {
                    "id": source_id,
                    "newUrl": target,
                    "bucket": None,
                    "changed": False,
                    "fieldsChanged": [],
                    "missing": True,
                }
            url_fixes.append(item)
        skipped_counts = dict(self.skipped_counts)
        skipped_counts["total"] = sum(skipped_counts.values())
        plan = {
            "beforeCounts": self.before_counts,
            "sheetRows": {
                "active": self.selected_counts["active"],
                "pending": self.selected_counts["pending"],
                "total": self.selected_counts["active"] + self.selected_counts["pending"],
            },
            "changedRows": {
                "active": self.changed_counts["active"],
                "pending": self.changed_counts["pending"],
                "rejected": self.changed_counts["rejected"],
                "total": sum(self.changed_counts.values()),
            },
            "evidenceSourceUpdates": self.evidence_source_updates,
            "urlFixes": url_fixes,
            "unresolvedUrlFixes": [
                {"id": source_id, "reason": reason}
                for source_id, reason in UNRESOLVED_URL_FIXES.items()
            ],
            "residualDeadSheetRefs": self.residual_paths,
            "perRowChanges": self.per_row_changes,
            "skippedRows": self.skipped_rows,
            "skippedCounts": skipped_counts,
        }
        return self.planned, plan


def _plan_state(
    state: dict[str, list[dict[str, Any]]],
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, Any]]:
    accumulator = _PlanAccumulator({bucket: len(rows) for bucket, rows in state.items()})
    for bucket in ("active", "pending", "rejected"):
        for source_row in state.get(bucket, []):
            accumulator.add_row(bucket, source_row)
    return accumulator.finish()


def _storage_files(data_dir: Path) -> list[Path]:
    return [
        data_dir / name
        for name in STORAGE_NAMES
        if (data_dir / name).exists() and (data_dir / name).is_file()
    ]


def _backup_storage(data_dir: Path) -> tuple[Path, list[str]]:
    files = _storage_files(data_dir)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    backup_dir = data_dir / f"{BACKUP_PREFIX}{stamp}-{os.getpid()}-{uuid.uuid4().hex[:8]}"
    backup_dir.mkdir(parents=True, exist_ok=False)
    for path in files:
        shutil.copy2(path, backup_dir / path.name)
    return backup_dir, [path.name for path in files]


def _restore_storage(data_dir: Path, backup_dir: Path) -> None:
    for path in _storage_files(data_dir):
        path.unlink(missing_ok=True)
    for path in sorted(backup_dir.iterdir()):
        if path.is_file():
            shutil.copy2(path, data_dir / path.name)


def _row_url_snapshot(row: dict[str, Any]) -> dict[str, Any]:
    return {key: copy.deepcopy(row.get(key)) for key in REGISTRY_URL_KEYS if key in row}


def _verify_counts(
    before_state: dict[str, list[dict[str, Any]]],
    after_state: dict[str, list[dict[str, Any]]],
) -> list[str]:
    before_counts = {bucket: len(rows) for bucket, rows in before_state.items()}
    after_counts = {bucket: len(rows) for bucket, rows in after_state.items()}
    if before_counts != after_counts:
        return ["bucket row counts changed"]
    return []


def _verify_bucket_order(
    bucket: str,
    before_state: dict[str, list[dict[str, Any]]],
    after_state: dict[str, list[dict[str, Any]]],
) -> list[str]:
    before_ids = [str(row.get("id") or "") for row in before_state[bucket]]
    after_ids = [str(row.get("id") or "") for row in after_state[bucket]]
    if before_ids != after_ids:
        return [f"{bucket} row ids/order changed"]
    return []


def _selected_sheet_ids(
    before_state: dict[str, list[dict[str, Any]]],
) -> set[str]:
    selected: set[str] = set()
    for bucket in ("active", "pending"):
        for row in before_state[bucket]:
            if _is_sheet_row(row):
                selected.add(str(row.get("id") or ""))
    return selected


def _allowed_change_fields(selected: bool, fixed: bool) -> set[str]:
    allowed: set[str] = set()
    if selected:
        allowed |= set(METADATA_DROP_FIELDS) | {"evidenceSource"} | set(PROVENANCE_FIELDS)
    if fixed:
        allowed |= set(REGISTRY_URL_KEYS)
    return allowed


def _evidence_source_problems(
    row_id: str, before: dict[str, Any], after: dict[str, Any]
) -> list[str]:
    before_value = str(before.get("evidenceSource") or "").strip()
    after_value = after.get("evidenceSource")
    if after_value == before.get("evidenceSource"):
        if before_value in SHEET_EVIDENCE_SOURCES:
            return [f"{row_id} still names sheet provenance in evidenceSource"]
        return []
    if before_value not in SHEET_EVIDENCE_SOURCES:
        return [f"{row_id} changed a valid evidenceSource"]
    if after_value != PLAIN_EVIDENCE_SOURCE:
        return [f"{row_id} evidenceSource value is not plain"]
    return []


def _expected_provenance_fields(before: dict[str, Any]) -> dict[str, Any]:
    method = (
        SHEET_DISCOVERY_METHOD
        if _is_sheet_token(before.get("discoveryMethod"))
        else before.get("discoveryMethod")
    )
    stage = (
        SHEET_DISCOVERY_STAGE
        if _is_sheet_token(before.get("discoveryStage"))
        else before.get("discoveryStage")
    )
    evidence_types, _ = _clean_evidence_types(before.get("evidenceTypes"))
    return {
        "discoveryMethod": method,
        "discoveryStage": stage,
        "evidenceTypes": evidence_types,
    }


def _provenance_problems(row_id: str, before: dict[str, Any], after: dict[str, Any]) -> list[str]:
    problems: list[str] = []
    expected = _expected_provenance_fields(before)
    for field, value in expected.items():
        if (field in before) != (field in after) or after.get(field) != value:
            problems.append(f"{row_id} {field} does not match the cleaned schema value")
    return problems


def _selected_row_problems(
    row_id: str, before: dict[str, Any], after: dict[str, Any], *, fixed: bool
) -> list[str]:
    problems: list[str] = []
    if "sourceDirectory" in after or "sourceDirectoryUrl" in after:
        problems.append(f"{row_id} still carries sourceDirectory metadata")
    if str(after.get("evidenceSource") or "").strip() in SHEET_EVIDENCE_SOURCES:
        problems.append(f"{row_id} still names sheet provenance in evidenceSource")
    problems.extend(_evidence_source_problems(row_id, before, after))
    problems.extend(_provenance_problems(row_id, before, after))
    remaining = _dead_sheet_paths(after)
    if remaining:
        problems.append(f"{row_id} still has dead sheet refs: {remaining}")
    if not fixed and _row_url_snapshot(before) != _row_url_snapshot(after):
        problems.append(f"{row_id} URL changed without a verified fix")
    return problems


def _fixed_row_problems(row_id: str, before: dict[str, Any], after: dict[str, Any]) -> list[str]:
    problems: list[str] = []
    target = URL_FIXES[row_id]
    old_urls = _repointable_urls(before)
    for key in URL_FIELD_KEYS:
        if key in before and after.get(key) != target:
            problems.append(f"{row_id} {key} is not {target}")
    for key in OPTIONAL_URL_KEYS:
        if key in before and _norm_url(before.get(key)) in old_urls:
            if after.get(key) != target:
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
    changed = set(_changed_fields(before, after))
    unexpected = changed - allowed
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
        after = after_rows[row_id]
        problems.extend(_verify_row_pair(row_id, before, after, selected_ids, fix_ids))
    return problems


def _remaining_dead_refs(
    after_state: dict[str, list[dict[str, Any]]],
) -> list[dict[str, Any]]:
    remaining: list[dict[str, Any]] = []
    for bucket, rows in after_state.items():
        for row in rows:
            paths = _dead_sheet_paths(row)
            if paths:
                remaining.append({"id": row.get("id"), "bucket": bucket, "paths": paths})
    return remaining


def _remaining_provenance_refs(
    after_state: dict[str, list[dict[str, Any]]], selected_ids: set[str]
) -> list[dict[str, Any]]:
    remaining: list[dict[str, Any]] = []
    for bucket, rows in after_state.items():
        for row in rows:
            row_id = str(row.get("id") or "")
            if row_id not in selected_ids:
                continue
            paths = _sheet_provenance_paths(row)
            if paths:
                remaining.append({"id": row_id, "bucket": bucket, "paths": paths})
    return remaining


def _verify_state(
    before_state: dict[str, list[dict[str, Any]]],
    after_state: dict[str, list[dict[str, Any]]],
) -> tuple[list[str], dict[str, Any]]:
    problems: list[str] = []
    problems.extend(_verify_counts(before_state, after_state))
    for bucket in ("active", "pending"):
        problems.extend(_verify_bucket_order(bucket, before_state, after_state))
    selected_ids = _selected_sheet_ids(before_state)
    fix_ids = set(URL_FIXES)
    before_by_bucket = {
        bucket: {str(row.get("id") or ""): row for row in before_state[bucket]}
        for bucket in ("active", "pending", "rejected")
    }
    after_by_bucket = {
        bucket: {str(row.get("id") or ""): row for row in after_state[bucket]}
        for bucket in ("active", "pending", "rejected")
    }
    for bucket in ("active", "pending", "rejected"):
        problems.extend(
            _verify_bucket_rows(
                bucket,
                before_by_bucket[bucket],
                after_by_bucket[bucket],
                selected_ids,
                fix_ids,
            )
        )
    remaining_dead = _remaining_dead_refs(after_state)
    remaining_provenance = _remaining_provenance_refs(after_state, selected_ids)
    details = {
        "rowsPreserved": not any("row ids/order" in p or "id set" in p for p in problems),
        "statusesPreserved": not any("registryState" in p for p in problems),
        "urlsPreservedExceptFixes": not any(
            "URL changed" in p or "is not" in p or "pages still carries" in p for p in problems
        ),
        "deadSheetRefsRemaining": len(remaining_dead),
        "remainingDeadSheetRefs": remaining_dead[:20],
        "sheetProvenanceRefsRemaining": len(remaining_provenance),
        "remainingSheetProvenanceRefs": remaining_provenance[:20],
    }
    return problems, details


def _receipt(
    *,
    data_dir: Path,
    authority: str,
    applied: bool,
    changed: bool,
    before_state: dict[str, list[dict[str, Any]]],
    after_state: dict[str, list[dict[str, Any]]],
    plan: dict[str, Any],
    statuses: dict[str, str],
    expected: dict[str, Any] | None,
    backup_dir: Path | None,
    verification: dict[str, Any] | None,
) -> dict[str, Any]:
    changed_count = int(plan.get("changedRows", {}).get("total") or 0)
    backup_path = str(backup_dir) if backup_dir else None
    return {
        "ok": True,
        "applied": applied,
        "dryRun": not applied,
        "changed": changed,
        "wouldChange": bool(changed_count) and not applied,
        "changedCount": changed_count,
        "dataDir": str(data_dir),
        "authorityMode": authority,
        "readStatuses": statuses,
        "expectedSheetRows": expected,
        "beforeCounts": plan.get("beforeCounts"),
        "afterCounts": {bucket: len(rows) for bucket, rows in after_state.items()},
        "sheetRows": plan.get("sheetRows"),
        "changedRows": plan.get("changedRows"),
        "evidenceSourceUpdates": plan.get("evidenceSourceUpdates"),
        "urlFixes": plan.get("urlFixes"),
        "unresolvedUrlFixes": plan.get("unresolvedUrlFixes"),
        "residualDeadSheetRefs": plan.get("residualDeadSheetRefs"),
        "stateHashBefore": source_registry_state_hash(before_state),
        "stateHashAfter": source_registry_state_hash(after_state),
        "backupPath": backup_path,
        "verification": verification,
        "perRowChanges": plan.get("perRowChanges"),
        "skippedRows": plan.get("skippedRows"),
        "skippedCounts": plan.get("skippedCounts"),
        "errorCode": None,
    }


def _error_receipt(
    code: str,
    error: str,
    *,
    backup_dir: Path | None = None,
    **extra: Any,
) -> dict[str, Any]:
    backup_path = str(backup_dir) if backup_dir else None
    return {
        "ok": False,
        "errorCode": code,
        "error": error,
        "changedCount": 0,
        "perRowChanges": [],
        "skippedRows": [],
        "skippedCounts": {},
        "backupPath": backup_path,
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
    matched = True
    if expect_active is not None and expect_active != plan_sheet_rows["active"]:
        matched = False
    if expect_pending is not None and expect_pending != plan_sheet_rows["pending"]:
        matched = False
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
        return "", _error_receipt(
            "authority_read_failed",
            f"cannot read storage authority: {exc}",
        )
    if authority != "json":
        return "", _error_receipt(
            "unsupported_authority",
            f"unsupported storage authority {authority!r}; this tool writes the JSON registry only",
        )
    return authority, None


def _state_or_error(
    data_dir: Path,
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, str], dict[str, Any] | None]:
    try:
        state, statuses = _load_state(data_dir)
    except (EOFError, KeyError, OSError, TypeError, ValueError) as exc:
        return {}, {}, _error_receipt("read_failed", f"cannot read registry state: {exc}")
    return state, statuses, None


def _plan_or_error(
    before_state: dict[str, list[dict[str, Any]]],
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, Any], dict[str, Any] | None]:
    try:
        planned_state, plan = _plan_state(before_state)
    except (KeyError, TypeError, ValueError) as exc:
        return {}, {}, _error_receipt("plan_failed", f"cannot build plan: {exc}")
    if plan.get("residualDeadSheetRefs"):
        return (
            {},
            plan,
            _error_receipt(
                "residual_dead_sheet_refs",
                "selected rows still carry dead sheet references after cleanup",
                residualDeadSheetRefs=plan.get("residualDeadSheetRefs"),
            ),
        )
    return planned_state, plan, None


def _apply_and_verify(
    *,
    data_dir: Path,
    service: RegistryService,
    authority: str,
    before_state: dict[str, list[dict[str, Any]]],
    planned_state: dict[str, list[dict[str, Any]]],
    plan: dict[str, Any],
    statuses: dict[str, str],
    expected: dict[str, Any],
) -> tuple[int, dict[str, Any]]:
    try:
        backup_dir, backup_names = _backup_storage(data_dir)
    except OSError as exc:
        return 1, _error_receipt("backup_failed", f"cannot back up registry storage: {exc}")
    try:
        with source_registry_write_lock(data_dir):
            service._save_state(planned_state)
        after_state, _after_statuses = _load_state(data_dir)
    except (EOFError, KeyError, OSError, RuntimeError, TypeError, ValueError) as exc:
        _restore_storage(data_dir, backup_dir)
        return 1, _error_receipt(
            "save_failed",
            f"cannot save registry state: {exc}",
            backup_dir=backup_dir,
        )
    return _verify_and_restore(
        data_dir=data_dir,
        authority=authority,
        before_state=before_state,
        after_state=after_state,
        plan=plan,
        statuses=statuses,
        expected=expected,
        backup_dir=backup_dir,
        backup_names=backup_names,
    )


def _verify_and_restore(
    *,
    data_dir: Path,
    authority: str,
    before_state: dict[str, list[dict[str, Any]]],
    after_state: dict[str, list[dict[str, Any]]],
    plan: dict[str, Any],
    statuses: dict[str, str],
    expected: dict[str, Any],
    backup_dir: Path,
    backup_names: list[str],
) -> tuple[int, dict[str, Any]]:
    try:
        problems, verification = _verify_state(before_state, after_state)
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
            verification=verification,
        )
    verification["backupFiles"] = backup_names
    receipt = _receipt(
        data_dir=data_dir,
        authority=authority,
        applied=True,
        changed=True,
        before_state=before_state,
        after_state=after_state,
        plan=plan,
        statuses=statuses,
        expected=expected,
        backup_dir=backup_dir,
        verification=verification,
    )
    return 0, receipt


def _run_cleanup(
    data_dir: Path,
    *,
    apply: bool,
    expect_active_sheet_rows: int | None,
    expect_pending_sheet_rows: int | None,
) -> tuple[int, dict[str, Any]]:
    service = _build_service(data_dir)
    authority, authority_error = _authority_or_error(data_dir)
    if authority_error is not None:
        return 1, authority_error
    before_state, statuses, state_error = _state_or_error(data_dir)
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
    changed = bool(plan.get("changedRows", {}).get("total"))
    if not apply or not changed:
        receipt = _receipt(
            data_dir=data_dir,
            authority=authority,
            applied=apply,
            changed=False,
            before_state=before_state,
            after_state=before_state,
            plan=plan,
            statuses=statuses,
            expected=expected,
            backup_dir=None,
            verification=None,
        )
        return 0, receipt
    return _apply_and_verify(
        data_dir=data_dir,
        service=service,
        authority=authority,
        before_state=before_state,
        planned_state=planned_state,
        plan=plan,
        statuses=statuses,
        expected=expected,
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
    with source_registry_write_lock(data_dir):
        return _run_cleanup(
            data_dir,
            apply=apply,
            expect_active_sheet_rows=expect_active_sheet_rows,
            expect_pending_sheet_rows=expect_pending_sheet_rows,
        )
