#!/usr/bin/env python3
"""Backup import/export and admin helpers for the desktop local-data store."""

from __future__ import annotations

import json
import re
import shutil
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from src.jobs.common.contracts_source_policy_recommendations import (
    normalize_source_policy_recommendations_artifact,
)
from src.jobs.common.contracts_source_policy_review_state import (
    normalize_source_policy_review_state_artifact,
)
from src.shared.utils import int_or_default as _as_int
from src.shared.utils import now_iso

from .local_data_store_profiles import (
    get_current_user,
    load_profiles,
    profile_for_uid,
    require_current_user,
    save_profiles,
    save_session,
)
from .local_data_store_saved_jobs import (
    merge_saved_job,
    normalize_saved_job,
    touch_attachment_count,
)
from .local_data_store_shared import (
    LOCK,
    LocalDataPaths,
    _bytes_to_data_url,
    _data_url_to_bytes,
    _normalize_iso,
    _write_json,
    ensure_user_dirs,
    load_activity_rows,
    load_attachment_rows,
    load_saved_job_rows,
    save_activity_rows,
    save_attachment_rows,
    save_saved_job_rows,
)

SOURCE_POLICY_RECOMMENDATIONS_FILENAME = "source-policy-recommendations.json"
SOURCE_POLICY_REVIEW_STATE_FILENAME = "source-policy-review-state.json"
ADMIN_OVERVIEW_CACHE_TTL_S = 0.5
PRE_IMPORT_COPIES_DIRNAME = "saved-jobs-pre-import-copies"
PRE_IMPORT_KEEP_COUNT = 5
ADMIN_OVERVIEW_DETAILS = {"summary", "full"}
_ADMIN_OVERVIEW_CACHE: dict[tuple[str, str], tuple[float, dict[str, Any]]] = {}


def _admin_overview_detail(value: Any) -> str:
    detail = str(value or "full").strip().lower()
    if detail not in ADMIN_OVERVIEW_DETAILS:
        raise ValueError("Invalid admin overview detail. Expected 'summary' or 'full'.")
    return detail


def _admin_overview_cache_key(paths: LocalDataPaths, detail: str) -> tuple[str, str]:
    return (str(paths.root), detail)


def _copy_admin_overview(payload: dict[str, Any]) -> dict[str, Any]:
    return {
        "users": [dict(row) for row in payload.get("users") or []],
        "totals": dict(payload.get("totals") or {}),
        "detailLevel": str(payload.get("detailLevel") or ""),
        "attachmentSizeBasis": str(payload.get("attachmentSizeBasis") or ""),
    }


def _get_admin_overview_cache(paths: LocalDataPaths, detail: str) -> dict[str, Any] | None:
    cached = _ADMIN_OVERVIEW_CACHE.get(_admin_overview_cache_key(paths, detail))
    if not cached:
        return None
    cached_at, payload = cached
    if time.monotonic() - cached_at > ADMIN_OVERVIEW_CACHE_TTL_S:
        _ADMIN_OVERVIEW_CACHE.pop(_admin_overview_cache_key(paths, detail), None)
        return None
    return _copy_admin_overview(payload)


def _set_admin_overview_cache(paths: LocalDataPaths, detail: str, payload: dict[str, Any]) -> None:
    _ADMIN_OVERVIEW_CACHE[_admin_overview_cache_key(paths, detail)] = (
        time.monotonic(),
        _copy_admin_overview(payload),
    )


def _clear_admin_overview_cache(paths: LocalDataPaths | None = None) -> None:
    if paths is None:
        _ADMIN_OVERVIEW_CACHE.clear()
        return
    prefix = str(paths.root)
    for key in list(_ADMIN_OVERVIEW_CACHE):
        if key[0] == prefix:
            _ADMIN_OVERVIEW_CACHE.pop(key, None)


def _source_policy_artifact_paths(paths: LocalDataPaths) -> dict[str, Any]:
    data_dir = paths.root.parent
    return {
        "reviewState": data_dir / SOURCE_POLICY_REVIEW_STATE_FILENAME,
        "recommendations": data_dir / SOURCE_POLICY_RECOMMENDATIONS_FILENAME,
    }


def _load_json_object_for_backup(path: Any) -> tuple[dict[str, Any] | None, str]:
    artifact_path = path
    if not artifact_path.exists():
        return None, ""
    try:
        payload = json.loads(artifact_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None, "malformed"
    if not isinstance(payload, dict):
        return None, "malformed"
    return payload, ""


def _source_policy_pair_count(payload: Any, pairs_type: str) -> int:
    pairs = payload.get("pairs") if isinstance(payload, dict) else None
    if pairs_type == "dict":
        return len(pairs) if isinstance(pairs, dict) else 0
    return len(pairs) if isinstance(pairs, list) else 0


def _export_source_policy_artifacts(paths: LocalDataPaths) -> dict[str, Any]:
    artifact_paths = _source_policy_artifact_paths(paths)
    warnings: list[str] = []

    review_raw, review_warning = _load_json_object_for_backup(artifact_paths["reviewState"])
    if review_warning:
        warnings.append("sourcePolicy.reviewState malformed on disk; exported empty review state.")
    review_state = normalize_source_policy_review_state_artifact(review_raw or {})

    recommendations_raw, recommendations_warning = _load_json_object_for_backup(
        artifact_paths["recommendations"]
    )
    if recommendations_warning:
        warnings.append(
            "sourcePolicy.recommendations malformed on disk; exported empty recommendations."
        )
    recommendations = normalize_source_policy_recommendations_artifact(recommendations_raw or {})

    return {
        "reviewState": review_state,
        "recommendations": recommendations,
        "warnings": warnings,
    }


def _restore_source_policy_artifacts(
    paths: LocalDataPaths, source_policy: Any, warnings: list[str]
) -> tuple[bool, bool]:
    if not isinstance(source_policy, dict):
        return False, False

    artifact_paths = _source_policy_artifact_paths(paths)
    review_restored = False
    recommendations_restored = False

    if "reviewState" in source_policy:
        review_state = source_policy.get("reviewState")
        if isinstance(review_state, dict):
            _write_json(
                artifact_paths["reviewState"],
                normalize_source_policy_review_state_artifact(review_state),
            )
            review_restored = True
        else:
            warnings.append("Skipped malformed sourcePolicy.reviewState during import.")

    if "recommendations" in source_policy:
        recommendations = source_policy.get("recommendations")
        if isinstance(recommendations, dict):
            _write_json(
                artifact_paths["recommendations"],
                normalize_source_policy_recommendations_artifact(recommendations),
            )
            recommendations_restored = True
        else:
            warnings.append("Skipped malformed sourcePolicy.recommendations during import.")

    for warning in source_policy.get("warnings") or []:
        if isinstance(warning, str) and warning.strip():
            warnings.append(f"Imported backup warning: {warning.strip()}")

    return review_restored, recommendations_restored


def export_profile_data(
    paths: LocalDataPaths, uid: str, include_files: bool = True
) -> dict[str, Any]:
    require_current_user(paths, uid)
    with LOCK:
        saved_jobs = [
            normalize_saved_job(paths, uid, row) for row in load_saved_job_rows(paths, uid)
        ]
        attachments = []
        for row in load_attachment_rows(paths, uid):
            item = dict(row)
            item.pop("path", None)
            if include_files:
                file_path = paths.attachment_dir(uid) / str(row.get("path") or "")
                if file_path.exists():
                    item["blobDataUrl"] = _bytes_to_data_url(
                        str(row.get("type") or "application/octet-stream"),
                        file_path.read_bytes(),
                    )
            attachments.append(item)
        activity = load_activity_rows(paths, uid)
        source_policy = _export_source_policy_artifacts(paths)
        return {
            "version": 4,
            "schemaVersion": 4,
            "exportedAt": now_iso(),
            "includesFiles": bool(include_files),
            "counts": {
                "savedJobs": len(saved_jobs),
                "customJobs": sum(1 for row in saved_jobs if bool(row.get("isCustom"))),
                "historyEvents": len(activity),
                "attachments": len(attachments),
                "sourcePolicyReviewPairs": _source_policy_pair_count(
                    source_policy["reviewState"], "dict"
                ),
                "sourcePolicyRecommendationPairs": _source_policy_pair_count(
                    source_policy["recommendations"], "list"
                ),
            },
            "profile": profile_for_uid(paths, uid) or {"id": uid, "name": uid, "email": ""},
            "savedJobs": saved_jobs,
            "attachments": attachments,
            "activityLog": activity,
            "sourcePolicy": source_policy,
        }


def _import_saved_jobs(
    paths: LocalDataPaths,
    uid: str,
    payload: dict[str, Any],
    *,
    warnings: list[str],
) -> tuple[int, int, int]:
    created = 0
    updated = 0
    skipped_invalid = 0
    saved_map = {str(row.get("jobKey") or ""): row for row in load_saved_job_rows(paths, uid)}
    for row in payload.get("savedJobs") or []:
        if not isinstance(row, dict):
            skipped_invalid += 1
            warnings.append("Skipped malformed saved job (non-object row).")
            continue
        title = str(row.get("title") or "").strip()
        company = str(row.get("company") or "").strip()
        if not title or not company:
            skipped_invalid += 1
            warnings.append("Skipped malformed saved job (missing title/company).")
            continue
        normalized = normalize_saved_job(
            paths, uid, row, saved_map.get(str(row.get("jobKey") or ""))
        )
        if not normalized.get("jobKey"):
            skipped_invalid += 1
            warnings.append("Skipped malformed saved job (missing jobKey).")
            continue
        if normalized["jobKey"] in saved_map:
            saved_map[normalized["jobKey"]] = merge_saved_job(
                paths,
                uid,
                saved_map[normalized["jobKey"]],
                normalized,
            )
            updated += 1
        else:
            saved_map[normalized["jobKey"]] = normalized
            created += 1
    save_saved_job_rows(paths, uid, list(saved_map.values()))
    return created, updated, skipped_invalid


def _import_activity_rows(paths: LocalDataPaths, uid: str, payload: dict[str, Any]) -> int:
    activity_rows = load_activity_rows(paths, uid)
    seen_activity = {
        "|".join(
            [
                str(row.get("type") or ""),
                str(row.get("jobKey") or ""),
                str(row.get("createdAt") or ""),
                json.dumps(row.get("details") or {}, sort_keys=True, ensure_ascii=False),
            ]
        )
        for row in activity_rows
    }
    added = 0
    for row in payload.get("activityLog") or []:
        if not isinstance(row, dict):
            continue
        signature = "|".join(
            [
                str(row.get("type") or ""),
                str(row.get("jobKey") or ""),
                str(row.get("createdAt") or ""),
                json.dumps(row.get("details") or {}, sort_keys=True, ensure_ascii=False),
            ]
        )
        if signature in seen_activity:
            continue
        seen_activity.add(signature)
        activity_rows.append(
            {
                "id": f"log_{uuid.uuid4().hex[:10]}",
                "profileId": uid,
                "type": str(row.get("type") or "event"),
                "jobKey": str(row.get("jobKey") or ""),
                "title": str(row.get("title") or ""),
                "company": str(row.get("company") or ""),
                "createdAt": _normalize_iso(row.get("createdAt"), now_iso()),
                "details": dict(row.get("details") or {}),
            }
        )
        added += 1
    save_activity_rows(paths, uid, activity_rows)
    return added


def _import_attachment_rows(
    paths: LocalDataPaths,
    uid: str,
    payload: dict[str, Any],
    *,
    warnings: list[str],
) -> tuple[int, int]:
    attachment_rows = load_attachment_rows(paths, uid)
    seen_attachments = {
        "|".join(
            [
                str(row.get("jobKey") or ""),
                str(row.get("name") or "").lower(),
                str(int(row.get("size") or 0)),
                str(row.get("type") or "").lower(),
            ]
        )
        for row in attachment_rows
    }
    attachments_added = 0
    attachments_hydrated = 0
    for row in payload.get("attachments") or []:
        if not isinstance(row, dict):
            continue
        job_key = str(row.get("jobKey") or "").strip()
        if not job_key:
            warnings.append("Skipped attachment without jobKey.")
            continue
        signature = "|".join(
            [
                job_key,
                str(row.get("name") or "").lower(),
                str(int(row.get("size") or 0)),
                str(row.get("type") or "").lower(),
            ]
        )
        if signature in seen_attachments:
            continue
        seen_attachments.add(signature)
        attachment_id = str(row.get("id") or f"att_{uuid.uuid4().hex[:10]}")
        safe_name = (
            re.sub(r"[^A-Za-z0-9._-]+", "_", str(row.get("name") or "file")).strip("._") or "file"
        )
        file_name = ""
        blob_data_url = str(row.get("blobDataUrl") or "").strip()
        if blob_data_url:
            _, raw = _data_url_to_bytes(blob_data_url)
            file_path = paths.attachment_dir(uid) / f"{attachment_id}-{safe_name}"
            file_path.write_bytes(raw)
            file_name = file_path.name
            attachments_hydrated += 1
        attachment_rows.append(
            {
                "id": attachment_id,
                "profileId": uid,
                "jobKey": job_key,
                "name": str(row.get("name") or "file"),
                "type": str(row.get("type") or "application/octet-stream"),
                "size": int(row.get("size") or 0),
                "createdAt": _normalize_iso(row.get("createdAt"), now_iso()),
                "path": file_name,
            }
        )
        attachments_added += 1
    save_attachment_rows(paths, uid, attachment_rows)
    for job_key in {str(row.get("jobKey") or "") for row in attachment_rows}:
        if job_key:
            touch_attachment_count(paths, uid, job_key)
    return attachments_added, attachments_hydrated


def _pre_import_copies_root(paths: LocalDataPaths) -> Path:
    return paths.root.parent / PRE_IMPORT_COPIES_DIRNAME


def _pre_import_copy_id(uid: str, moment: datetime) -> str:
    stamp = moment.astimezone(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    safe_uid = re.sub(r"[^A-Za-z0-9._-]+", "_", str(uid or "profile")).strip("_.") or "profile"
    return f"pre-import-{stamp}-{safe_uid}"


def _count_attachment_files(paths: LocalDataPaths, uid: str) -> int:
    directory = paths.attachment_dir(uid)
    if not directory.is_dir():
        return 0
    return sum(1 for path in directory.iterdir() if path.is_file())


def preview_import_profile_data(
    paths: LocalDataPaths, uid: str, payload: dict[str, Any]
) -> dict[str, Any]:
    require_current_user(paths, uid)
    with LOCK:
        profile = profile_for_uid(paths, uid) or {}
        current_jobs = load_saved_job_rows(paths, uid)
        current_attachments = load_attachment_rows(paths, uid)
        incoming_jobs = payload.get("savedJobs")
        incoming_attachments = payload.get("attachments")
        incoming_job_rows = incoming_jobs if isinstance(incoming_jobs, list) else []
        incoming_attachment_rows = (
            incoming_attachments if isinstance(incoming_attachments, list) else []
        )
        incoming_files = sum(
            1
            for row in incoming_attachment_rows
            if isinstance(row, dict) and str(row.get("blobDataUrl") or "").strip()
        )
        profile_name = str(profile.get("name") or uid)
        current = {
            "savedJobs": len(current_jobs),
            "attachments": len(current_attachments),
            "attachmentFiles": _count_attachment_files(paths, uid),
        }
        incoming = {
            "savedJobs": len(incoming_job_rows),
            "attachments": len(incoming_attachment_rows),
            "attachmentFiles": incoming_files,
        }
        return {
            "uid": uid,
            "profileName": profile_name,
            "current": current,
            "incoming": incoming,
            "preImportCopyWillBeCreated": True,
            "keepCopies": PRE_IMPORT_KEEP_COUNT,
            "message": (
                f"Import into profile {profile_name}: current {current['savedJobs']} saved jobs "
                f"and {current['attachments']} attachments can be replaced or merged; "
                f"incoming {incoming['savedJobs']} saved jobs and {incoming['attachments']} "
                f"attachments. A timestamped copy will be saved first."
            ),
        }


def _prune_pre_import_copies(root: Path, uid: str, keep: int = PRE_IMPORT_KEEP_COUNT) -> None:
    if not root.is_dir():
        return
    copies: list[tuple[str, Path]] = []
    for child in root.iterdir():
        if not child.is_dir() or not (child / "manifest.json").is_file():
            continue
        try:
            payload = json.loads((child / "manifest.json").read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if str(payload.get("uid") or "") != uid:
            continue
        copies.append((str(payload.get("createdAt") or child.name), child))
    copies.sort(key=lambda item: (item[0], item[1].name), reverse=True)
    for _created_at, stale in copies[max(1, keep) :]:
        shutil.rmtree(stale, ignore_errors=True)


def create_pre_import_copy(
    paths: LocalDataPaths, uid: str, *, now: datetime | None = None
) -> dict[str, Any]:
    moment = now or datetime.now(UTC)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)
    created_at = moment.astimezone(UTC).isoformat().replace("+00:00", "Z")
    root = _pre_import_copies_root(paths)
    root.mkdir(parents=True, exist_ok=True)
    copy_id = _pre_import_copy_id(uid, moment)
    target = root / copy_id
    suffix = 1
    while target.exists():
        suffix += 1
        target = root / f"{copy_id}-{suffix}"
    target.mkdir(parents=True, exist_ok=False)
    copy_id = target.name
    user_dir = paths.user_dir(uid)
    activity_src = user_dir / "activity.json"
    files: list[str] = []
    fallback: list[Any] = []
    for name, source in (
        ("saved-jobs.json", paths.saved_jobs(uid)),
        ("attachments.json", paths.attachments(uid)),
        ("activity.json", activity_src),
    ):
        destination = target / name
        if source.exists():
            shutil.copy2(source, destination)
        else:
            _write_json(destination, fallback)
        files.append(name)
    attachment_source = paths.attachment_dir(uid)
    attachment_target = target / "attachment-files"
    if attachment_source.is_dir():
        shutil.copytree(attachment_source, attachment_target)
    else:
        attachment_target.mkdir(parents=True, exist_ok=True)
    if attachment_target.is_dir():
        for child in sorted(attachment_target.rglob("*")):
            if child.is_file():
                files.append(child.relative_to(target).as_posix())
    profile = profile_for_uid(paths, uid) or {}
    manifest = {
        "schemaVersion": 1,
        "backupId": copy_id,
        "createdAt": created_at,
        "uid": uid,
        "profileName": str(profile.get("name") or uid),
        "counts": {
            "savedJobs": len(load_saved_job_rows(paths, uid)),
            "attachments": len(load_attachment_rows(paths, uid)),
            "attachmentFiles": _count_attachment_files(paths, uid),
        },
        "files": files,
    }
    _write_json(target / "manifest.json", manifest)
    _prune_pre_import_copies(root, uid)
    return manifest


def list_pre_import_copies(paths: LocalDataPaths, uid: str = "") -> list[dict[str, Any]]:
    root = _pre_import_copies_root(paths)
    if not root.is_dir():
        return []
    wanted_uid = str(uid or "").strip()
    copies: list[dict[str, Any]] = []
    for child in root.iterdir():
        if not child.is_dir() or not (child / "manifest.json").is_file():
            continue
        try:
            payload = json.loads((child / "manifest.json").read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if wanted_uid and str(payload.get("uid") or "") != wanted_uid:
            continue
        copies.append(payload)
    copies.sort(key=lambda row: str(row.get("createdAt") or ""), reverse=True)
    return copies


def import_profile_data(paths: LocalDataPaths, uid: str, payload: dict[str, Any]) -> dict[str, Any]:
    require_current_user(paths, uid)
    warnings: list[str] = []
    with LOCK:
        pre_import_copy = create_pre_import_copy(paths, uid)
        _clear_admin_overview_cache(paths)
        ensure_user_dirs(paths, uid)
        created, updated, skipped_invalid = _import_saved_jobs(
            paths, uid, payload, warnings=warnings
        )
        history_added = _import_activity_rows(paths, uid, payload)
        attachments_added, attachments_hydrated = _import_attachment_rows(
            paths,
            uid,
            payload,
            warnings=warnings,
        )
        review_restored, recommendations_restored = _restore_source_policy_artifacts(
            paths, payload.get("sourcePolicy"), warnings
        )
    return {
        "created": created,
        "updated": updated,
        "skippedInvalid": skipped_invalid,
        "historyAdded": history_added,
        "attachmentsAdded": attachments_added,
        "attachmentsHydrated": attachments_hydrated,
        "sourcePolicyReviewRestored": review_restored,
        "sourcePolicyRecommendationsRestored": recommendations_restored,
        "preImportCopy": pre_import_copy,
        "warnings": warnings,
    }


def _attachment_size_for_admin_overview(
    paths: LocalDataPaths,
    uid: str,
    row: dict[str, Any],
    *,
    use_filesystem_size: bool,
) -> int:
    metadata_size = max(0, _as_int(row.get("size")))
    if not use_filesystem_size:
        return metadata_size
    stored_path = str(row.get("path") or "")
    if not stored_path:
        return metadata_size
    file_path = paths.attachment_dir(uid) / stored_path
    try:
        if file_path.exists():
            return max(0, int(file_path.stat().st_size))
    except OSError:
        return metadata_size
    return metadata_size


def get_admin_overview(paths: LocalDataPaths, detail: str = "full") -> dict[str, Any]:
    detail = _admin_overview_detail(detail)
    with LOCK:
        cached = _get_admin_overview_cache(paths, detail)
        if cached is not None:
            return cached
        use_filesystem_size = detail == "full"
        users = []
        seen_uids: set[str] = set()
        for user_dir in sorted(paths.users.iterdir()) if paths.users.exists() else []:
            if not user_dir.is_dir():
                continue
            uid = user_dir.name
            seen_uids.add(uid)
            profile = profile_for_uid(paths, uid) or {"name": uid, "email": ""}
            saved_jobs = load_saved_job_rows(paths, uid)
            attachments = load_attachment_rows(paths, uid)
            notes_bytes = sum(
                len(str(row.get("notes") or "").encode("utf-8")) for row in saved_jobs
            )
            attachments_bytes = 0
            for row in attachments:
                attachments_bytes += _attachment_size_for_admin_overview(
                    paths,
                    uid,
                    row,
                    use_filesystem_size=use_filesystem_size,
                )
            users.append(
                {
                    "uid": uid,
                    "name": str(profile.get("name") or uid),
                    "email": str(profile.get("email") or ""),
                    "savedJobsCount": len(saved_jobs),
                    "notesBytes": notes_bytes,
                    "attachmentsCount": len(attachments),
                    "attachmentsBytes": attachments_bytes,
                    "totalBytes": notes_bytes + attachments_bytes,
                }
            )
        for profile in load_profiles(paths):
            uid = str(profile.get("id") or "").strip()
            name = str(profile.get("name") or "").strip()
            if not uid or not name or uid in seen_uids:
                continue
            seen_uids.add(uid)
            users.append(
                {
                    "uid": uid,
                    "name": name,
                    "email": str(profile.get("email") or ""),
                    "savedJobsCount": 0,
                    "notesBytes": 0,
                    "attachmentsCount": 0,
                    "attachmentsBytes": 0,
                    "totalBytes": 0,
                    "profileShell": True,
                }
            )
        users.sort(key=lambda row: (-_as_int(row["totalBytes"]), str(row["name"])))
        totals = {
            "usersCount": len(users),
            "savedJobsCount": sum(_as_int(row["savedJobsCount"]) for row in users),
            "notesBytes": sum(_as_int(row["notesBytes"]) for row in users),
            "attachmentsCount": sum(_as_int(row["attachmentsCount"]) for row in users),
            "attachmentsBytes": sum(_as_int(row["attachmentsBytes"]) for row in users),
            "totalBytes": sum(_as_int(row["totalBytes"]) for row in users),
        }
        overview = {
            "users": users,
            "totals": totals,
            "detailLevel": detail,
            "attachmentSizeBasis": "filesystem" if use_filesystem_size else "metadata",
        }
        _set_admin_overview_cache(paths, detail, overview)
        return _copy_admin_overview(overview)


def wipe_account_admin(paths: LocalDataPaths, uid: str) -> None:
    target_uid = str(uid or "").strip()
    if not target_uid:
        raise ValueError("Missing account id.")
    with LOCK:
        _clear_admin_overview_cache(paths)
        save_profiles(
            paths,
            [row for row in load_profiles(paths) if str(row.get("id") or "") != target_uid],
        )
        shutil.rmtree(paths.user_dir(target_uid), ignore_errors=True)
        current = get_current_user(paths)
        if current and str(current.get("uid") or "") == target_uid:
            save_session(paths, "")
