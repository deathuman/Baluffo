#!/usr/bin/env python3
"""Thin compatibility facade for the file-backed local desktop data store.

AI boundary: this file owns `LocalDataStore` facade compatibility only.
AI boundary implement in: `src.local_data_store_*` and tracking leaves.
AI boundary search before contracts: `frontend/shared/local-data` callers.
AI boundary verify: local-data tests plus `npm run test:py`.
"""

from __future__ import annotations

from typing import Any

from src import local_data_store_attachments as local_data_store_attachments_mod
from src import local_data_store_availability as local_data_store_availability_mod
from src import local_data_store_backup as local_data_store_backup_mod
from src import local_data_store_profiles as local_data_store_profiles_mod
from src import local_data_store_saved_jobs as local_data_store_saved_jobs_mod
from src.local_data_store_shared import (
    LOCK,
    LocalDataPaths,
    _bytes_to_data_url,
    _data_url_to_bytes,
    _normalize_iso,
    _read_json,
    _write_atomic,
    _write_json,
    ensure_store_initialized,
    generate_job_key,
    normalize_sector_value,
    sanitize_job_url,
)
from src.local_data_store_tracking import (
    APPLICATION_STATUSES,
    can_transition_phase,
    normalize_application_status,
)


class LocalDataStore:
    def __init__(self, paths: LocalDataPaths) -> None:
        self.paths = paths
        ensure_store_initialized(paths)

    def sign_in(self, name: str) -> dict[str, Any]:
        return local_data_store_profiles_mod.sign_in(self.paths, name)

    def sign_out(self) -> None:
        local_data_store_profiles_mod.sign_out(self.paths)

    def get_current_user(self) -> dict[str, Any] | None:
        return local_data_store_profiles_mod.get_current_user(self.paths)

    def list_profiles(self) -> list[dict[str, Any]]:
        return local_data_store_profiles_mod.list_profiles(self.paths)

    def list_saved_jobs(self, uid: str) -> list[dict[str, Any]]:
        return local_data_store_saved_jobs_mod.list_saved_jobs(self.paths, uid)

    def get_saved_job_keys(self, uid: str) -> list[str]:
        return local_data_store_saved_jobs_mod.get_saved_job_keys(self.paths, uid)

    def save_job_for_user(
        self, uid: str, job: dict[str, Any], options: dict[str, Any] | None = None
    ) -> str:
        return local_data_store_saved_jobs_mod.save_job_for_user(self.paths, uid, job, options)

    def remove_saved_job_for_user(self, uid: str, job_key: str) -> None:
        local_data_store_saved_jobs_mod.remove_saved_job_for_user(self.paths, uid, job_key)

    def update_application_status(
        self, uid: str, job_key: str, status: str, options: dict[str, Any] | None = None
    ) -> None:
        local_data_store_saved_jobs_mod.update_application_status(
            self.paths, uid, job_key, status, options
        )

    def update_application_tracking(
        self,
        uid: str,
        job_key: str,
        tracking_update: dict[str, Any],
        options: dict[str, Any] | None = None,
    ) -> None:
        local_data_store_saved_jobs_mod.update_application_tracking(
            self.paths, uid, job_key, tracking_update, options
        )

    def update_job_notes(
        self,
        uid: str,
        job_key: str,
        notes: str,
        options: dict[str, Any] | None = None,
    ) -> None:
        local_data_store_saved_jobs_mod.update_job_notes(self.paths, uid, job_key, notes, options)

    def list_activity_for_user(self, uid: str, limit: int = 300) -> list[dict[str, Any]]:
        return local_data_store_saved_jobs_mod.list_activity_for_user(self.paths, uid, limit)

    def project_availability_transition(self, entry: dict[str, Any]) -> int:
        return local_data_store_availability_mod.project_availability_transition(self.paths, entry)

    def project_availability_transitions(self, entries: list[dict[str, Any]]) -> int:
        return local_data_store_availability_mod.project_availability_transitions(
            self.paths, entries
        )

    def reconcile_repaired_availability_identities(self) -> dict[str, int]:
        return local_data_store_availability_mod.reconcile_repaired_availability_identities(
            self.paths
        )

    def get_availability_attention(self, uid: str) -> dict[str, Any]:
        return local_data_store_availability_mod.availability_attention(self.paths, uid)

    def get_availability_overlay(self, uid: str) -> dict[str, Any]:
        return local_data_store_availability_mod.availability_overlay(self.paths, uid)

    def acknowledge_availability_attention(
        self, uid: str, *, transition_id: str = "", acknowledge_all: bool = False
    ) -> int:
        return local_data_store_availability_mod.acknowledge_availability(
            self.paths,
            uid,
            transition_id=transition_id,
            acknowledge_all=acknowledge_all,
        )

    def manage_availability_report(self, uid: str, job_key: str, *, action: str) -> dict[str, Any]:
        return local_data_store_availability_mod.manage_availability_report(
            self.paths, uid, job_key, action=action
        )

    def restore_reported_jobs_for_live(self, availability_id: str, *, checked_at: str) -> int:
        return local_data_store_availability_mod.restore_reported_jobs_for_live(
            self.paths, availability_id, checked_at=checked_at
        )

    def build_availability_priority_manifest(self) -> dict[str, Any]:
        return local_data_store_availability_mod.build_availability_priority_manifest(self.paths)

    def list_attachments_for_job(self, uid: str, job_key: str) -> list[dict[str, Any]]:
        return local_data_store_attachments_mod.list_attachments_for_job(self.paths, uid, job_key)

    def add_attachment_for_job(
        self, uid: str, job_key: str, file_meta: dict[str, Any], blob_data_url: str
    ) -> str:
        return local_data_store_attachments_mod.add_attachment_for_job(
            self.paths, uid, job_key, file_meta, blob_data_url
        )

    def get_attachment_blob(
        self, uid: str, job_key: str, attachment_id: str
    ) -> tuple[bytes, str, str]:
        return local_data_store_attachments_mod.get_attachment_blob(
            self.paths, uid, job_key, attachment_id
        )

    def delete_attachment_for_job(self, uid: str, job_key: str, attachment_id: str) -> None:
        local_data_store_attachments_mod.delete_attachment_for_job(
            self.paths, uid, job_key, attachment_id
        )

    def export_profile_data(self, uid: str, include_files: bool = True) -> dict[str, Any]:
        return local_data_store_backup_mod.export_profile_data(self.paths, uid, include_files)

    def preview_import_profile_data(self, uid: str, payload: dict[str, Any]) -> dict[str, Any]:
        return local_data_store_backup_mod.preview_import_profile_data(self.paths, uid, payload)

    def list_pre_import_copies(self, uid: str = "") -> list[dict[str, Any]]:
        return local_data_store_backup_mod.list_pre_import_copies(self.paths, uid)

    def import_profile_data(self, uid: str, payload: dict[str, Any]) -> dict[str, Any]:
        return local_data_store_backup_mod.import_profile_data(self.paths, uid, payload)

    def get_admin_overview(self, detail: str = "full") -> dict[str, Any]:
        return local_data_store_backup_mod.get_admin_overview(self.paths, detail=detail)

    def wipe_account_admin(self, uid: str) -> None:
        local_data_store_backup_mod.wipe_account_admin(self.paths, uid)


__all__ = [
    "APPLICATION_STATUSES",
    "LOCK",
    "LocalDataPaths",
    "LocalDataStore",
    "_bytes_to_data_url",
    "_data_url_to_bytes",
    "_normalize_iso",
    "_read_json",
    "_write_atomic",
    "_write_json",
    "can_transition_phase",
    "generate_job_key",
    "normalize_application_status",
    "normalize_sector_value",
    "sanitize_job_url",
]
