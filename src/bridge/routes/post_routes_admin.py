"""Admin POST route handlers.

AI boundary owns: admin POST route response wiring only.
AI boundary implement in: registry, source-policy, sync, pipeline, and task services.
AI boundary search before contracts: frontend builders, bridge route inventory, API docs.
AI boundary verify: `npm run lint:repo-guardrails` plus focused POST route tests.
"""

from __future__ import annotations

import base64
import binascii
from contextlib import nullcontext
from pathlib import Path
from typing import Any, Protocol

from src.bridge.registry_conflict_adjudication import start_registry_conflict_adjudication
from src.bridge.registry_conflicts import (
    SAFE_AUTO_DEMOTE_ACTION,
    SAFE_AUTO_DEMOTE_ACTIONS,
    SAFE_AUTO_DEMOTE_REASON,
    apply_registry_conflict_safe_demotions,
)
from src.bridge.registry_tombstones import (
    add_tombstone,
)
from src.bridge.routes.error_boundary import (
    run_route_boundary,
    safe_bridge_log,
    send_json_boundary,
)
from src.bridge.routes.response_writer import BridgeResponseWriter
from src.bridge.runtime_backup import RuntimeBackupError
from src.bridge.source_policy_migration_links import apply_source_policy_migration_link_action
from src.bridge.source_registry_sheet_cleanup import cleanup_sheet_metadata
from src.bridge.storage_health import storage_reclaim_hold_status
from src.bridge.storage_rebuild import copy_status_running
from src.jobs.common.contracts_dedup_review_state import (
    apply_dedup_review_action,
    read_dedup_review_state_artifact,
)
from src.jobs.common.contracts_registry_repair_review import (
    apply_registry_repair_review_action,
    read_registry_repair_review_artifact,
)
from src.jobs.common.contracts_source_policy_review_state import (
    apply_source_policy_review_action,
    read_source_policy_review_state_artifact,
)
from src.shared.json_shapes import (
    as_json_list,
    as_json_object,
    copy_json_object,
    json_object_rows,
)
from src.shared.utils import int_or_default
from src.source_registry import (
    REGISTRY_REASON_APPROVE,
    REGISTRY_REASON_DELETE,
    REGISTRY_REASON_FETCH_EMPTY_DEMOTE,
    REGISTRY_REASON_FETCH_FAILURE_DEMOTE,
    REGISTRY_REASON_REJECT,
    REGISTRY_REASON_RESTORE_REJECTED,
    REGISTRY_REASON_ROLLBACK,
    transition_registry_to_active,
    transition_registry_to_pending,
    transition_registry_to_rejected,
)
from src.source_registry_board_identity import find_board_duplicate
from src.source_registry_review import build_pending_review_index, pending_chain_rows
from src.source_registry_write_lock import source_registry_write_lock


class _AdminPostRouteApi(Protocol):
    APPROVAL_STATE_PATH: Path
    DEDUP_REVIEW_STATE_PATH: Path
    JOBS_FETCH_REPORT_PATH: Path
    REGISTRY_REPAIR_REVIEW_PATH: Path
    SOURCE_POLICY_REVIEW_STATE_PATH: Path

    def abort_task(self, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]: ...

    def abort_task_async(self, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]: ...

    def add_manual_source(self, url: str) -> dict[str, Any]: ...

    def bridge_log(self, level: str, event: str, **fields: Any) -> None: ...

    def compute_ops_health(self) -> dict[str, Any]: ...

    def get_discovery_config_payload(self) -> dict[str, Any]: ...

    def get_jobs_pipeline_schedule_payload(self) -> dict[str, Any]: ...

    def get_sync_status_payload(self) -> dict[str, Any]: ...

    def get_storage_rebuild_payload(self) -> dict[str, Any]: ...

    def load_alert_state(self) -> dict[str, Any]: ...

    def load_json_object(self, path: Path, default: Any) -> dict[str, Any]: ...

    def load_state(self) -> dict[str, list[dict[str, Any]]]: ...

    def load_tombstones(self) -> dict[str, Any]: ...

    def move_entries(
        self, rows: list[dict[str, Any]], ids: list[str]
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]: ...

    def normalize_source_url(self, url: str) -> str: ...

    def now_iso(self) -> str: ...

    def persist_state_and_auto_sync(
        self, state: dict[str, list[dict[str, Any]]], *, reason: str
    ) -> dict[str, list[dict[str, Any]]]: ...

    def save_alert_state(self, state: dict[str, Any]) -> None: ...

    def save_json_atomic(self, path: Path, payload: dict[str, Any]) -> None: ...

    def save_tombstones(self, tombstones: dict[str, Any]) -> dict[str, Any]: ...

    def set_sync_status(self, **fields: Any) -> None: ...

    def source_identity(self, row: dict[str, Any]) -> str: ...

    def source_url_fingerprint(self, row: dict[str, Any]) -> str: ...

    def start_fetcher_task(self, payload: dict[str, Any]) -> dict[str, Any]: ...

    def start_storage_diagnostic(self, mode: str) -> dict[str, Any]: ...

    def cancel_storage_diagnostic(self, run_id: str) -> dict[str, Any]: ...

    def start_storage_maintenance(self) -> dict[str, Any]: ...

    def cancel_storage_maintenance(self, run_id: str) -> dict[str, Any]: ...

    def start_storage_rebuild(self) -> dict[str, Any]: ...

    def cancel_storage_rebuild(self, run_id: str) -> dict[str, Any]: ...

    def start_storage_reclaim(
        self, *, auto: bool = False, rehearsal: bool = False
    ) -> dict[str, Any]: ...

    def cancel_storage_reclaim(self, run_id: str) -> dict[str, Any]: ...

    def rollback_storage_rebuild(self) -> dict[str, Any]: ...

    def start_storage_rebuild_backup_delete(
        self, *, confirm: bool = False, expected_backup_bytes: int | None = None
    ) -> dict[str, Any]: ...

    def start_jobs_bootstrap_task(self, payload: dict[str, Any]) -> dict[str, Any]: ...

    def start_jobs_pipeline_task(self, payload: dict[str, Any]) -> dict[str, Any]: ...

    def start_job_availability_check(self, payload: dict[str, Any]) -> dict[str, Any]: ...

    def start_sync_task(self, action: str, *, reason: str, automatic: bool) -> dict[str, Any]: ...

    def summarize_state(self, state: dict[str, list[dict[str, Any]]]) -> dict[str, Any]: ...

    def sync_config_status(self) -> dict[str, Any]: ...

    def sync_pull_sources(self) -> dict[str, Any]: ...

    def sync_push_sources(self, *, dry_run: bool = False) -> dict[str, Any]: ...

    def test_sync_config(self) -> dict[str, Any]: ...

    def trigger_discovery_task(
        self, *, payload: dict[str, Any], route_name: str
    ) -> tuple[int, dict[str, Any]]: ...

    def trigger_source_check(self, source_id: str) -> dict[str, Any]: ...

    def unique_sources(self, rows: list[dict[str, Any]]) -> list[dict[str, Any]]: ...

    def update_jobs_pipeline_schedule(self, payload: dict[str, Any]) -> dict[str, Any]: ...

    def update_saved_discovery_settings(self, payload: dict[str, Any]) -> dict[str, Any]: ...

    def update_saved_sync_settings(self, payload: dict[str, Any]) -> dict[str, Any]: ...


def _transition_registry_row(
    api: _AdminPostRouteApi,
    row: dict[str, Any],
    *,
    candidate_state: str,
    reason: str = "",
    approved_by: str = "",
    quarantine_reason: str = "",
) -> dict[str, Any]:
    if candidate_state == "live":
        return transition_registry_to_active(
            row,
            reason=reason or REGISTRY_REASON_APPROVE,
            actor=str(approved_by or reason or "registry_manual_approve"),
            at=str(getattr(api, "now_iso", lambda: "")() or ""),
        )
    if candidate_state == "validated":
        return transition_registry_to_pending(
            row,
            reason=reason or REGISTRY_REASON_ROLLBACK,
            actor=str(approved_by or reason or "registry_manual_restore"),
            at=str(getattr(api, "now_iso", lambda: "")() or ""),
        )
    if candidate_state == "quarantined":
        return transition_registry_to_rejected(
            row,
            reason=quarantine_reason or reason or REGISTRY_REASON_REJECT,
            actor=str(approved_by or reason or "registry_manual_reject"),
            at=str(getattr(api, "now_iso", lambda: "")() or ""),
        )
    return dict(row)


def _json_error(exc: Exception) -> dict[str, Any]:
    return {"ok": False, "error": str(exc)}


def _expected_sheet_count(data: dict[str, Any], key: str) -> int | None:
    value = data.get(key)
    if value is None:
        return None
    if isinstance(value, bool):
        raise ValueError(f"{key} must be a non-negative integer")
    if isinstance(value, int):
        count = value
    elif isinstance(value, str) and value.strip().lstrip("-").isdigit():
        count = int(value.strip())
    else:
        raise ValueError(f"{key} must be a non-negative integer")
    if count < 0:
        raise ValueError(f"{key} must be a non-negative integer")
    return count


def _approve_pending_ids(
    api: _AdminPostRouteApi,
    state: dict[str, list[dict[str, Any]]],
    ids: list[str],
    *,
    review: Any = None,
) -> tuple[dict[str, list[dict[str, Any]]], list[dict[str, Any]], list[dict[str, Any]]]:
    """Approve selected pending ids, keeping exact board duplicates pending."""
    moved, remaining = api.move_entries(state["pending"], ids)
    approvable: list[dict[str, Any]] = []
    duplicates: list[dict[str, Any]] = []
    active_board_rows: list[dict[str, Any]] | None = None
    review = review or build_pending_review_index(state)
    for row in moved:
        row_id = api.source_identity(row)
        blocked = review.annotations.get(row_id)
        # The review index already compared every pending row against active and
        # pending boards. Only a row missing from it needs the slower scan.
        if blocked is not None:
            if blocked.get("approvalBlocked"):
                duplicates.append(
                    {
                        "sourceId": row_id,
                        "matchedSourceId": str(blocked.get("exactDuplicateOfSourceId") or ""),
                        "matchedState": str(blocked.get("exactDuplicateOfState") or ""),
                        "reason": "duplicate_of_existing",
                    }
                )
                remaining.append(dict(row))
                continue
            approvable.append(row)
            continue
        if active_board_rows is None:
            active_board_rows = [dict(item) for item in state["active"]]
        matched, matched_state = find_board_duplicate(
            row,
            active_rows=active_board_rows,
        )
        if matched is not None:
            duplicates.append(
                {
                    "sourceId": row_id,
                    "matchedSourceId": api.source_identity(matched),
                    "matchedState": matched_state,
                    "reason": "duplicate_of_existing",
                }
            )
            remaining.append(dict(row))
            continue
        approvable.append(row)
        active_board_rows.append(row)
    moved = [
        _transition_registry_row(
            api,
            row,
            candidate_state="live",
            reason=REGISTRY_REASON_APPROVE,
            approved_by="registry_manual_approve",
        )
        for row in approvable
    ]
    state["pending"] = remaining
    state["active"] = api.unique_sources([*state["active"], *moved])
    state = api.persist_state_and_auto_sync(state, reason="registry_approve")
    approval = api.load_json_object(api.APPROVAL_STATE_PATH, {"approvedSinceLastRun": 0})
    approval["approvedSinceLastRun"] = int(approval.get("approvedSinceLastRun") or 0) + len(moved)
    api.save_json_atomic(api.APPROVAL_STATE_PATH, approval)
    return state, moved, duplicates


def _reject_pending_ids(
    api: _AdminPostRouteApi,
    state: dict[str, list[dict[str, Any]]],
    ids: list[str],
) -> tuple[dict[str, list[dict[str, Any]]], list[dict[str, Any]]]:
    """Reject selected pending ids and return the moved rows."""
    moved, remaining = api.move_entries(state["pending"], ids)
    state["pending"] = remaining
    moved = [
        _transition_registry_row(
            api,
            row,
            candidate_state="quarantined",
            reason=REGISTRY_REASON_REJECT,
            approved_by="registry_manual_reject",
            quarantine_reason=REGISTRY_REASON_REJECT,
        )
        for row in moved
    ]
    state["rejected"] = api.unique_sources([*state["rejected"], *moved])
    state = api.persist_state_and_auto_sync(state, reason=REGISTRY_REASON_REJECT)
    return state, moved


def _handle_source_policy_post(
    handler: BridgeResponseWriter,
    *,
    api: _AdminPostRouteApi,
    path: str,
    data: dict[str, Any],
) -> bool:
    if path == "/dedup/review-action":

        def _payload() -> dict[str, Any]:
            prior_review_state, warning = read_dedup_review_state_artifact(
                api.DEDUP_REVIEW_STATE_PATH
            )
            review_state, pair = apply_dedup_review_action(
                prior_artifact=prior_review_state,
                action_payload=data,
                updated_at=str(getattr(api, "now_iso", lambda: "")() or ""),
                default_updated_by="admin",
            )
            api.save_json_atomic(api.DEDUP_REVIEW_STATE_PATH, review_state)
            return {
                "ok": True,
                "pair": pair,
                "summary": review_state.get("summary", {}),
                "artifactPath": str(api.DEDUP_REVIEW_STATE_PATH),
                **({"warning": warning} if warning else {}),
            }

        send_json_boundary(
            handler,
            _payload,
            error_status=400,
            error_payload=lambda exc: {"ok": False, "error": str(exc)},
        )
        return True

    if path == "/source-policy/review-action":

        def _payload() -> dict[str, Any]:
            prior_review_state, warning = read_source_policy_review_state_artifact(
                api.SOURCE_POLICY_REVIEW_STATE_PATH
            )
            review_state, pair = apply_source_policy_review_action(
                prior_artifact=prior_review_state,
                action_payload=data,
                updated_at=str(getattr(api, "now_iso", lambda: "")() or ""),
                default_updated_by="admin",
            )
            api.save_json_atomic(api.SOURCE_POLICY_REVIEW_STATE_PATH, review_state)
            return {
                "ok": True,
                "pair": pair,
                "summary": review_state.get("summary", {}),
                "artifactPath": str(api.SOURCE_POLICY_REVIEW_STATE_PATH),
                **({"warning": warning} if warning else {}),
            }

        send_json_boundary(
            handler,
            _payload,
            error_status=400,
            error_payload=lambda exc: {"ok": False, "error": str(exc)},
        )
        return True

    if path == "/source-policy/migration-link-action":

        def _payload() -> dict[str, Any]:
            return apply_source_policy_migration_link_action(api, data)

        send_json_boundary(
            handler,
            _payload,
            error_status=400,
            error_payload=lambda exc: {"ok": False, "error": str(exc)},
        )
        return True

    return False


def _handle_registry_repair_post(
    handler: BridgeResponseWriter, *, api: _AdminPostRouteApi, path: str, data: dict[str, Any]
) -> bool:
    """Record one human decision about a registry-hygiene finding.

    This route only *records* a decision. It deliberately has no branch that
    writes, demotes, deletes, or repoints a registry row: applying an approved
    repair is a separate operator action through the sanctioned registry
    transition paths, and folding it in here would turn an approval record into
    an unattended mutation.
    """
    if path != "/registry/repair-review-action":
        return False

    def _payload() -> dict[str, Any]:
        prior_review_state, warning = read_registry_repair_review_artifact(
            api.REGISTRY_REPAIR_REVIEW_PATH
        )
        review_state, row = apply_registry_repair_review_action(
            prior_artifact=prior_review_state,
            action_payload=data,
            updated_at=str(getattr(api, "now_iso", lambda: "")() or ""),
            default_decided_by="admin",
        )
        api.save_json_atomic(api.REGISTRY_REPAIR_REVIEW_PATH, review_state)
        return {
            "ok": True,
            "row": row,
            "summary": review_state.get("summary", {}),
            "artifactPath": str(api.REGISTRY_REPAIR_REVIEW_PATH),
            # "recorded" is deliberate: the decision is stored, not executed.
            "applied": False,
            **({"warning": warning} if warning else {}),
        }

    send_json_boundary(
        handler,
        _payload,
        error_status=400,
        error_payload=lambda exc: {"ok": False, "error": str(exc)},
    )
    return True


def _handle_sheet_cleanup_post(
    handler: BridgeResponseWriter, *, api: _AdminPostRouteApi, data: dict[str, Any]
) -> None:
    """Run the shared dead-sheet cleanup, dry-run by default."""
    dry_run_value = data.get("dryRun", True)
    if not isinstance(dry_run_value, bool):
        handler.send_json(
            {
                "ok": False,
                "error": "dryRun must be a boolean",
                "errorCode": "invalid_dry_run",
            },
            status=400,
        )
        return
    try:
        expect_active = _expected_sheet_count(data, "expectActiveSheetRows")
        expect_pending = _expected_sheet_count(data, "expectPendingSheetRows")
    except ValueError as exc:
        handler.send_json(
            {
                "ok": False,
                "error": str(exc),
                "errorCode": "invalid_expected_counts",
            },
            status=400,
        )
        return
    data_dir = Path(api.APPROVAL_STATE_PATH).resolve().parent
    status, result = cleanup_sheet_metadata(
        data_dir,
        apply=not dry_run_value,
        expect_active_sheet_rows=expect_active,
        expect_pending_sheet_rows=expect_pending,
    )
    if status == 0:
        http_status = 200
    elif status == 2:
        http_status = 409 if result.get("errorCode") == "expected_counts_mismatch" else 400
    else:
        http_status = 409 if result.get("errorCode") == "unsupported_authority" else 500
    api.bridge_log(
        "info",
        "registry_sheet_cleanup",
        dryRun=dry_run_value,
        status=http_status,
        changedCount=result.get("changedCount"),
        errorCode=result.get("errorCode"),
        backupPath=result.get("backupPath"),
    )
    handler.send_json(result, status=http_status)


def _handle_review_post(
    handler: BridgeResponseWriter, *, api: _AdminPostRouteApi, path: str, data: dict[str, Any]
) -> bool:
    """Every route whose only effect is to *record* a human review decision.

    Grouped so ``handle_post`` dispatches one review concern rather than growing
    a branch per review artifact. The dedup pair review, source-policy pair
    review, and registry repair review only read and write review artifacts.
    The migration-link action is the exception: it reads and persists registry
    state itself, so it keeps its own ``load_state`` call.
    """
    return _handle_source_policy_post(
        handler, api=api, path=path, data=data
    ) or _handle_registry_repair_post(handler, api=api, path=path, data=data)


def _start_storage_rebuild_backup_delete_result(
    api: _AdminPostRouteApi, data: dict[str, Any]
) -> tuple[dict[str, Any], int]:
    raw_expected_bytes = data.get("expectedBackupBytes")
    expected_backup_bytes: int | None = None
    if raw_expected_bytes is not None and not isinstance(raw_expected_bytes, bool):
        expected_backup_bytes = int_or_default(raw_expected_bytes, 0) or None
    result = api.start_storage_rebuild_backup_delete(
        confirm=data.get("confirm") is True,
        expected_backup_bytes=expected_backup_bytes,
    )
    reason = str(result.get("reason") or "")
    if reason in {"confirmation-required", "expected-size-required"}:
        return result, 400
    if not bool(result.get("ok")):
        return result, 409
    return result, 202 if bool(result.get("started")) else 200


def _handle_ops_storage_copy_post(
    handler: BridgeResponseWriter,
    *,
    api: _AdminPostRouteApi,
    path: str,
    data: dict[str, Any],
) -> bool:
    """The routes that start, stop, or clean up a database copy.

    The rebuild and the reclaim share the copy, its cancel path and the retained
    backup lifecycle, so they dispatch together instead of each taking a branch
    in the ops handler.
    """
    if _storage_reclaim_start_refusal(handler, path=path, paths=RECLAIM_EXCLUSIVE_PATHS):
        return True

    if path == "/ops/storage-rebuild":
        result = api.start_storage_rebuild()
        handler.send_json(result, status=202 if bool(result.get("started")) else 200)
        return True

    if path == "/ops/storage-rebuild/cancel":
        run_id = str(data.get("runId") or "").strip()
        result = api.cancel_storage_rebuild(run_id)
        status = (
            409 if bool(result.get("stale")) else 202 if bool(result.get("cancelling")) else 200
        )
        handler.send_json(result, status=status)
        return True

    if path == "/ops/storage-rebuild/rollback":
        result = api.rollback_storage_rebuild()
        handler.send_json(result, status=200 if bool(result.get("ok")) else 409)
        return True

    if path == "/ops/storage-rebuild/backup-delete":
        result, status = _start_storage_rebuild_backup_delete_result(api, data)
        handler.send_json(result, status=status)
        return True

    if path == "/ops/storage-reclaim":
        # `{dryRun: true}` starts the background rehearsal on the same
        # single-flight: a real copy that validates staging, reports what a run
        # would cost, and is discarded without installing or deleting anything.
        result = api.start_storage_reclaim(
            auto=data.get("auto") is True, rehearsal=data.get("dryRun") is True
        )
        handler.send_json(result, status=202 if bool(result.get("started")) else 200)
        return True

    if path == "/ops/storage-reclaim/cancel":
        run_id = str(data.get("runId") or "").strip()
        result = api.cancel_storage_reclaim(run_id)
        status = (
            409 if bool(result.get("stale")) else 202 if bool(result.get("cancelling")) else 200
        )
        handler.send_json(result, status=status)
        return True

    return False


def _runtime_backup_restore_error_status(code: str) -> int:
    if code == "backup_busy":
        return 409
    if code == "backup_not_found":
        return 404
    if code in {
        "confirmation_required",
        "invalid_backup_id",
        "backup_invalid",
        "backup_checksum_mismatch",
        "backup_quick_check_failed",
    }:
        return 400
    return 500


def _send_runtime_backup_restore_error(
    handler: BridgeResponseWriter,
    *,
    api: _AdminPostRouteApi,
    exc: RuntimeBackupError,
    backup_id: str,
    log_event: str,
) -> None:
    status = _runtime_backup_restore_error_status(exc.code)
    api.bridge_log(
        "warning",
        log_event,
        backupId=backup_id,
        errorCode=exc.code,
        status=status,
    )
    handler.send_json(
        {"ok": False, "error": str(exc), "errorCode": exc.code, **exc.details},
        status=status,
    )


def _handle_runtime_backup_restore_post(
    handler: BridgeResponseWriter,
    *,
    api: _AdminPostRouteApi,
    data: dict[str, Any],
) -> None:
    if data.get("confirm") is not True:
        handler.send_json(
            {
                "ok": False,
                "error": "restore requires confirm: true",
                "errorCode": "confirmation_required",
            },
            status=400,
        )
        return
    raw_id = data.get("backupId")
    backup_id = raw_id.strip() if isinstance(raw_id, str) else ""
    if not backup_id:
        handler.send_json(
            {"ok": False, "error": "backupId is required", "errorCode": "invalid_backup_id"},
            status=400,
        )
        return
    restore_fn = getattr(api, "restore_runtime_backup", None)
    if not callable(restore_fn):
        handler.send_json(
            {
                "ok": False,
                "error": "runtime backup restore not available",
                "errorCode": "not_implemented",
            },
            status=501,
        )
        return
    try:
        result = restore_fn(backup_id, confirm=True)
    except RuntimeBackupError as exc:
        _send_runtime_backup_restore_error(
            handler,
            api=api,
            exc=exc,
            backup_id=backup_id,
            log_event="runtime_backup_restore_failed",
        )
        return
    except (OSError, RuntimeError, TypeError, ValueError) as exc:
        api.bridge_log(
            "warning",
            "runtime_backup_restore_failed",
            backupId=backup_id,
            errorCode="restore_failed",
            error=str(exc),
        )
        handler.send_json(
            {"ok": False, "error": str(exc), "errorCode": "restore_failed"}, status=500
        )
        return
    if not isinstance(result, dict):
        result = {}
    if not bool(result.get("ok")):
        code = str(result.get("errorCode") or "restore_failed")
        status = 501 if code == "not_implemented" else 409
        handler.send_json({**result, "ok": False, "errorCode": code}, status=status)
        return
    api.bridge_log(
        "info",
        "runtime_backup_restored",
        backupId=backup_id,
        fileCount=result.get("fileCount"),
        sqliteQuickCheck=result.get("sqliteQuickCheck"),
    )
    handler.send_json(result, status=200)


def _decode_restore_upload(data: dict[str, Any]) -> bytes:
    raw = data.get("archiveBase64")
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError("archiveBase64 is required")
    try:
        return base64.b64decode(raw, validate=True)
    except (binascii.Error, ValueError) as exc:
        raise ValueError("uploaded backup file is not valid base64") from exc


def _handle_runtime_backup_restore_upload_post(
    handler: BridgeResponseWriter,
    *,
    api: _AdminPostRouteApi,
    data: dict[str, Any],
) -> None:
    restore_fn = getattr(api, "restore_runtime_backup_upload", None)
    if not callable(restore_fn):
        handler.send_json(
            {
                "ok": False,
                "error": "runtime backup file restore not available",
                "errorCode": "not_implemented",
            },
            status=501,
        )
        return
    try:
        archive_bytes = _decode_restore_upload(data)
    except ValueError as exc:
        handler.send_json(
            {"ok": False, "error": str(exc), "errorCode": "backup_invalid"}, status=400
        )
        return
    confirm = data.get("confirm") is True
    file_name = str(data.get("fileName") or "uploaded-backup.zip")
    try:
        result = restore_fn(archive_bytes, confirm=confirm)
    except RuntimeBackupError as exc:
        _send_runtime_backup_restore_error(
            handler,
            api=api,
            exc=exc,
            backup_id=file_name,
            log_event="runtime_backup_upload_restore_failed",
        )
        return
    except (OSError, RuntimeError, TypeError, ValueError) as exc:
        api.bridge_log(
            "warning",
            "runtime_backup_upload_restore_failed",
            fileName=file_name,
            errorCode="restore_failed",
            error=str(exc),
        )
        handler.send_json(
            {"ok": False, "error": str(exc), "errorCode": "restore_failed"}, status=500
        )
        return
    if not isinstance(result, dict):
        result = {}
    if not bool(result.get("ok")):
        code = str(result.get("errorCode") or "restore_failed")
        status = 501 if code == "not_implemented" else 409
        handler.send_json({**result, "ok": False, "errorCode": code}, status=status)
        return
    if confirm:
        api.bridge_log(
            "info",
            "runtime_backup_restored_from_file",
            fileName=file_name,
            fileCount=result.get("fileCount"),
            sqliteQuickCheck=result.get("sqliteQuickCheck"),
        )
    handler.send_json(result, status=200)


def _handle_ops_admin_post(
    handler: BridgeResponseWriter,
    *,
    api: _AdminPostRouteApi,
    path: str,
    data: dict[str, Any],
) -> bool:
    if path == "/ops/backups/restore":
        _handle_runtime_backup_restore_post(handler, api=api, data=data)
        return True

    if path == "/ops/backups/restore-upload":
        _handle_runtime_backup_restore_upload_post(handler, api=api, data=data)
        return True

    if path == "/ops/storage-diagnostic":
        mode = "quick" if str(data.get("mode") or "").strip().lower() == "quick" else "exact"
        result = api.start_storage_diagnostic(mode)
        handler.send_json(result, status=202 if bool(result.get("started")) else 200)
        return True

    if path == "/ops/storage-diagnostic/cancel":
        run_id = str(data.get("runId") or "").strip()
        result = api.cancel_storage_diagnostic(run_id)
        status = (
            409 if bool(result.get("stale")) else 202 if bool(result.get("cancelling")) else 200
        )
        handler.send_json(result, status=status)
        return True

    if path == "/ops/storage-maintenance":
        result = api.start_storage_maintenance()
        handler.send_json(result, status=202 if bool(result.get("started")) else 200)
        return True

    if path == "/ops/storage-maintenance/cancel":
        run_id = str(data.get("runId") or "").strip()
        result = api.cancel_storage_maintenance(run_id)
        status = (
            409 if bool(result.get("stale")) else 202 if bool(result.get("cancelling")) else 200
        )
        handler.send_json(result, status=status)
        return True

    if _handle_ops_storage_copy_post(handler, api=api, path=path, data=data):
        return True

    if path == "/ops/alerts/ack":
        alert_id = str(data.get("id") or "").strip()
        if not alert_id:
            handler.send_json({"error": "Missing alert id"}, status=400)
            return True
        dashboard_health_fn = getattr(api, "compute_ops_dashboard_health", None)
        health = (
            dashboard_health_fn() if callable(dashboard_health_fn) else api.compute_ops_health()
        )
        active_alert = next(
            (
                row
                for row in json_object_rows(health.get("alerts"))
                if str(row.get("id") or "").strip() == alert_id
            ),
            None,
        )
        if active_alert is not None and not bool(active_alert.get("dismissible", True)):
            handler.send_json({"acked": alert_id, "ignored": True, "ok": True})
            return True
        # ponytail: serialize with the summary-poll alert cleanup (shared ops
        # lock) so a concurrent poll can't overwrite this acknowledgement.
        state_lock = getattr(api, "ops_state_lock", None)
        with state_lock if state_lock is not None else nullcontext():
            state_alert = api.load_alert_state()
            acked = copy_json_object(state_alert.get("acked"))
            acked[alert_id] = api.now_iso()
            api.save_alert_state({"acked": acked})
        handler.send_json({"acked": alert_id, "ok": True})
        return True

    return False


# Every route that starts a background task row. A reclaim copy holds these
# closed: a fetch that starts mid-copy makes the install `superseded` and burns
# the whole copy, which is exactly what the reclaim exists to avoid.
TASK_START_PATHS = frozenset(
    {
        "/discovery/check-source",
        "/sync/pull",
        "/sync/push",
        "/tasks/job-availability-check",
        "/tasks/run-discovery",
        "/tasks/run-fetcher",
        "/tasks/run-jobs-bootstrap",
        "/tasks/run-jobs-pipeline",
        "/tasks/run-sync-pull",
        "/tasks/run-sync-push",
    }
)


# The other copies share the files a reclaim is using: a manual rebuild would
# race the install, a rollback would swap the live database under the copy, and a
# backup delete would remove the copy the reclaim is about to remove itself. All
# three hold closed while a container reclaim runs.
RECLAIM_EXCLUSIVE_PATHS = frozenset(
    {
        "/ops/storage-rebuild",
        "/ops/storage-rebuild/rollback",
        "/ops/storage-rebuild/backup-delete",
    }
)


def _storage_reclaim_start_refusal(
    handler: BridgeResponseWriter, *, path: str, paths: frozenset[str] = TASK_START_PATHS
) -> bool:
    if path not in paths:
        return False
    hold = storage_reclaim_hold_status()
    if not bool(hold.get("active")):
        return False
    handler.send_json(
        {
            "ok": False,
            "started": False,
            "reason": "storage-reclaim-running",
            "storageReclaimHold": hold,
        },
        status=409,
    )
    return True


def _storage_rebuild_start_refusal(
    handler: BridgeResponseWriter, *, api: _AdminPostRouteApi, path: str
) -> bool:
    """Refuse a task start while a rebuild or reclaim copy owns the database.

    The copy installs only if no write committed since it began, so a task
    started mid-copy makes the install `superseded` and throws the whole copy
    away. Only task starts are held; the rebuild's own controls answer through
    the job.
    """
    if path not in TASK_START_PATHS:
        return False
    payload = api.get_storage_rebuild_payload()
    rebuild = payload.get("storageRebuild") if isinstance(payload, dict) else None
    if not copy_status_running(rebuild):
        return False
    handler.send_json(
        {
            "ok": False,
            "started": False,
            "reason": "storage-rebuild-running",
            "storageRebuild": rebuild,
        },
        status=409,
    )
    return True


def _handle_sync_post(
    handler: BridgeResponseWriter,
    *,
    api: _AdminPostRouteApi,
    path: str,
    data: dict[str, Any],
) -> bool:
    sync_action = path.removeprefix("/sync/")
    dry_run = sync_action == "push" and bool(data.get("dryRun"))
    # Pull and push are async-first: the default body starts the tracked sync
    # task instead of holding the request thread for the transfer. The push
    # preview must stay synchronous; scripted callers ask for inline.
    if not dry_run and not bool(data.get("inline")):

        def _start_sync() -> None:
            result = api.start_sync_task(
                sync_action, reason=f"manual_{sync_action}", automatic=False
            )
            handler.send_json(result, status=200 if bool(result.get("started")) else 409)

        run_route_boundary(
            handler,
            _start_sync,
            error_status=500,
            error_payload=lambda exc: {
                "started": False,
                "task": "source_sync",
                "action": sync_action,
                "error": str(exc),
            },
        )
        return True

    def _run_sync_action() -> dict[str, Any]:
        if sync_action == "pull":
            return api.sync_pull_sources()
        return api.sync_push_sources(dry_run=dry_run)

    def _error(exc: Exception) -> dict[str, Any]:
        api.set_sync_status(
            action="" if dry_run else sync_action,
            result="error",
            error=str(exc),
            pulled=False,
            pushed=False,
        )
        payload = {"ok": False, "error": str(exc), "config": api.sync_config_status()}
        if dry_run:
            payload["dryRun"] = True
        return payload

    send_json_boundary(
        handler,
        _run_sync_action,
        error_status=500,
        error_payload=_error,
    )
    return True


# Every route below reads the whole registry, mutates it, and writes the whole
# registry back. The discovery worker publishes its auto-approval through the
# same authority, so both sides must hold the registry write lock across the
# read and the write or the later whole-state write erases the other's row.
_REGISTRY_MUTATION_PATHS = frozenset(
    {
        "/source-policy/migration-link-action",
        "/sources/manual",
        "/discovery/check-source",
        "/registry/approve",
        "/registry/approve-chain",
        "/registry/reject",
        "/registry/reject-chain",
        "/registry/demote-active",
        "/registry/conflicts/auto-demote-safe",
        "/registry/restore-rejected",
        "/registry/delete",
    }
)


def handle_post(
    handler: BridgeResponseWriter, *, api: _AdminPostRouteApi, path: str, payload: Any
) -> bool:
    """Dispatch a POST, serializing registry read-modify-write mutations."""
    is_registry_mutation = path in _REGISTRY_MUTATION_PATHS
    operation_factory = getattr(api, "registry_operation", None) if is_registry_mutation else None
    operation = operation_factory() if callable(operation_factory) else nullcontext()
    lock = (
        source_registry_write_lock(Path(api.APPROVAL_STATE_PATH).resolve().parent)
        if is_registry_mutation
        else nullcontext()
    )
    with operation:
        with lock:
            return _dispatch_post(handler, api=api, path=path, payload=payload)


def _handle_registry_delete_post(
    handler: BridgeResponseWriter, *, api: _AdminPostRouteApi, data: dict[str, Any]
) -> bool:
    state = api.load_state()
    ids = as_json_list(data.get("ids"))
    if not ids:
        ids = as_json_list(data.get("selected"))
    urls = as_json_list(data.get("urls"))
    if not urls:
        urls = as_json_list(data.get("selectedUrls"))
    selected = {str(item).strip().lower() for item in ids if str(item).strip()}
    selected_urls = {
        api.normalize_source_url(str(item)) for item in urls if api.normalize_source_url(str(item))
    }
    if not selected and not selected_urls:
        handler.send_json({"deleted": 0, "summary": api.summarize_state(state)})
        return True
    tombstones = api.load_tombstones()
    deleted_count = 0

    def _is_selected_row(row: dict[str, Any]) -> bool:
        row_id = api.source_identity(row)
        row_url = api.source_url_fingerprint(row)
        return row_id in selected or bool(row_url and row_url in selected_urls)

    next_state: dict[str, list[dict[str, Any]]] = {"active": [], "pending": [], "rejected": []}
    for bucket in ("active", "pending", "rejected"):
        for row in list(state.get(bucket, [])):
            if not isinstance(row, dict):
                continue
            if _is_selected_row(row):
                deleted_count += 1
                tombstones = add_tombstone(
                    row,
                    deleted_at=str(getattr(api, "now_iso", lambda: "")() or ""),
                    deleted_by="registry_manual_delete",
                    reason=REGISTRY_REASON_DELETE,
                    bucket=bucket,
                    tombstones=tombstones,
                )
                continue
            next_state[bucket].append(row)
    api.save_tombstones(tombstones)
    state = api.persist_state_and_auto_sync(next_state, reason=REGISTRY_REASON_DELETE)
    handler.send_json({"deleted": deleted_count, "summary": api.summarize_state(state)})
    return True


def _dispatch_post(
    handler: BridgeResponseWriter, *, api: _AdminPostRouteApi, path: str, payload: Any
) -> bool:
    data = as_json_object(payload)

    if _storage_reclaim_start_refusal(handler, path=path):
        return True

    if _storage_rebuild_start_refusal(handler, api=api, path=path):
        return True

    if _handle_review_post(handler, api=api, path=path, data=data):
        return True

    if path == "/registry/sheet-cleanup":
        _handle_sheet_cleanup_post(handler, api=api, data=data)
        return True

    if _handle_ops_admin_post(handler, api=api, path=path, data=data):
        return True

    if path == "/sources/manual":
        result = api.add_manual_source(str(data.get("url") or ""))
        handler.send_json(result)
        return True

    if path == "/discovery/check-source":
        result = api.trigger_source_check(str(data.get("sourceId") or ""))
        status = 200 if bool(result.get("started")) else 400
        handler.send_json(result, status=status)
        return True

    if path == "/registry/conflicts/check-sources":
        result = start_registry_conflict_adjudication(api, data)
        status = 200 if bool(result.get("ok")) else 409
        handler.send_json(result, status=status)
        return True

    if path == "/registry/approve":
        state = api.load_state()
        ids = [str(item) for item in as_json_list(data.get("ids"))]
        # A selected row whose board is already active (or selected above) is a
        # duplicate, not a promotion. Keep it pending and say which row matched.
        state, moved, duplicates = _approve_pending_ids(api, state, ids)
        handler.send_json(
            {
                "approved": len(moved),
                "duplicateCount": len(duplicates),
                "duplicates": duplicates,
                "summary": api.summarize_state(state),
            }
        )
        return True

    if path == "/registry/approve-chain":
        state = api.load_state()
        chain_id = str(data.get("chainId") or "").strip()
        review = build_pending_review_index(state)
        rows, signal, exact_ids = pending_chain_rows(state, chain_id, review=review)
        if not rows:
            handler.send_json(
                {"ok": False, "error": "unknown_chain", "chainId": chain_id},
                status=400,
            )
            return True
        ids = [
            api.source_identity(row) for row in rows if api.source_identity(row) not in exact_ids
        ]
        chain_moved: list[dict[str, Any]] = []
        chain_duplicates: list[dict[str, Any]] = []
        if ids:
            state, chain_moved, chain_duplicates = _approve_pending_ids(
                api, state, ids, review=review
            )
        handler.send_json(
            {
                "approved": len(chain_moved),
                "chainId": chain_id,
                "chainSignal": signal,
                "chainMemberCount": len(rows),
                "skippedExactDuplicateCount": len(rows) - len(ids),
                "duplicateCount": len(chain_duplicates),
                "duplicates": chain_duplicates,
                "summary": api.summarize_state(state),
            }
        )
        return True

    if path == "/registry/reject":
        state = api.load_state()
        ids = [str(item) for item in as_json_list(data.get("ids"))]
        state, moved = _reject_pending_ids(api, state, ids)
        handler.send_json({"rejected": len(moved), "summary": api.summarize_state(state)})
        return True

    if path == "/registry/reject-chain":
        state = api.load_state()
        chain_id = str(data.get("chainId") or "").strip()
        review = build_pending_review_index(state)
        rows, signal, _exact_ids = pending_chain_rows(state, chain_id, review=review)
        if not rows:
            handler.send_json(
                {"ok": False, "error": "unknown_chain", "chainId": chain_id},
                status=400,
            )
            return True
        ids = [api.source_identity(row) for row in rows]
        state, chain_rejected = _reject_pending_ids(api, state, ids)
        handler.send_json(
            {
                "rejected": len(chain_rejected),
                "chainId": chain_id,
                "chainSignal": signal,
                "chainMemberCount": len(rows),
                "summary": api.summarize_state(state),
            }
        )
        return True

    if path == "/registry/demote-active":
        state = api.load_state()
        ids = as_json_list(data.get("ids"))
        selected = set(str(item) for item in ids)
        moved = []
        active_remaining = []
        demote_reason = (
            REGISTRY_REASON_FETCH_FAILURE_DEMOTE if selected else REGISTRY_REASON_FETCH_EMPTY_DEMOTE
        )
        for row in state["active"]:
            row_id = api.source_identity(row)
            jobs_found = max(0, int(row.get("jobsFound") or 0))
            if selected:
                if row_id in selected:
                    moved.append(
                        _transition_registry_row(
                            api,
                            row,
                            candidate_state="validated",
                            reason=demote_reason,
                            approved_by=demote_reason,
                        )
                    )
                else:
                    active_remaining.append(row)
            else:
                if jobs_found == 0:
                    moved.append(
                        _transition_registry_row(
                            api,
                            row,
                            candidate_state="validated",
                            reason=demote_reason,
                            approved_by=demote_reason,
                        )
                    )
                else:
                    active_remaining.append(row)
        state["active"] = active_remaining
        state["pending"] = api.unique_sources([*state["pending"], *moved])
        state = api.persist_state_and_auto_sync(state, reason=demote_reason)
        handler.send_json({"demoted": len(moved), "summary": api.summarize_state(state)})
        return True

    if path == "/registry/conflicts/auto-demote-safe":
        action = str(data.get("action") or SAFE_AUTO_DEMOTE_ACTION).strip()
        if action not in SAFE_AUTO_DEMOTE_ACTIONS:
            handler.send_json(
                {"ok": False, "error": "Unsupported safe automation action."}, status=400
            )
            return True

        loader = getattr(api, "load_registry_state_with_source_state", None)
        if callable(loader):
            state, source_state_payload = loader()
        else:
            state = api.load_state()
            source_state_path = Path(api.JOBS_FETCH_REPORT_PATH).with_name("jobs-source-state.json")
            source_state_payload = api.load_json_object(source_state_path, {})
        requested_ids = {
            str(item).strip() for item in as_json_list(data.get("ids")) if str(item).strip()
        }
        result = apply_registry_conflict_safe_demotions(
            state,
            source_state_payload,
            action=action,
            ids=sorted(requested_ids),
            now=str(getattr(api, "now_iso", lambda: "")() or ""),
        )
        state = result["state"]
        if result["demoted"]:
            state = api.persist_state_and_auto_sync(state, reason=SAFE_AUTO_DEMOTE_REASON)
        handler.send_json(
            {
                "ok": True,
                "demoted": result["demoted"],
                "skipped": result["skipped"],
                "applied": result["applied"],
                "skippedRows": result["skippedRows"],
                "summary": api.summarize_state(state),
            }
        )
        return True

    if path == "/registry/restore-rejected":
        state = api.load_state()
        ids = as_json_list(data.get("ids"))
        moved, remaining = api.move_entries(state["rejected"], [str(item) for item in ids])
        state["rejected"] = remaining
        moved = [
            _transition_registry_row(
                api,
                row,
                candidate_state="validated",
                reason=REGISTRY_REASON_RESTORE_REJECTED,
                approved_by="registry_restore_rejected",
            )
            for row in moved
        ]
        state["pending"] = api.unique_sources([*state["pending"], *moved])
        state = api.persist_state_and_auto_sync(state, reason=REGISTRY_REASON_RESTORE_REJECTED)
        handler.send_json({"restored": len(moved), "summary": api.summarize_state(state)})
        return True

    if path == "/registry/delete":
        return _handle_registry_delete_post(handler, api=api, data=data)

    if path == "/tasks/run-discovery":

        def _send_discovery() -> None:
            status_code, result = api.trigger_discovery_task(
                payload=data,
                route_name=path,
            )
            safe_bridge_log(
                api,
                "info",
                "discovery_launch_response_sent",
                route=path,
                status=int(status_code),
                started=bool(result.get("started")),
                runId=str(result.get("runId") or ""),
            )
            handler.send_json(result, status=status_code)

        def _error(exc: Exception) -> dict[str, Any]:
            safe_bridge_log(
                api,
                "error",
                "discovery_launch_response_write_failed",
                route=path,
                error=str(exc),
            )
            return {"started": False, "task": "discovery", "error": str(exc)}

        run_route_boundary(handler, _send_discovery, error_status=500, error_payload=_error)
        return True

    if path == "/tasks/run-jobs-pipeline":
        result = api.start_jobs_pipeline_task(data)
        status_code = 200 if bool(result.get("started")) else 409
        handler.send_json(result, status=status_code)
        return True

    if path == "/tasks/job-availability-check":
        result = api.start_job_availability_check(data)
        handler.send_json(result, status=200 if bool(result.get("started")) else 400)
        return True

    if path == "/tasks/jobs-pipeline-schedule":
        send_json_boundary(
            handler,
            lambda: api.update_jobs_pipeline_schedule(data),
            error_status=400,
            error_payload=lambda exc: {
                "ok": False,
                "error": str(exc),
                "savedConfig": api.get_jobs_pipeline_schedule_payload().get("savedConfig", {}),
            },
        )
        return True

    if path == "/tasks/abort":
        # Async variant: validate + flip the lifecycle row, then return 202 so
        # the request thread never blocks on process-kill + report-repair.
        status_code, result = api.abort_task_async(data)
        handler.send_json(result, status=int(status_code or 500))
        return True

    if path in {"/tasks/run-sync-pull", "/tasks/run-sync-push"}:
        sync_action = "pull" if path.endswith("-pull") else "push"

        def _payload() -> dict[str, Any]:
            result = api.start_sync_task(
                sync_action, reason=f"manual_{sync_action}", automatic=False
            )
            status_code = 200 if bool(result.get("started")) else 409
            return {"__status": status_code, "__payload": result}

        def _send() -> None:
            result = _payload()
            handler.send_json(result["__payload"], status=int(result["__status"]))

        run_route_boundary(
            handler,
            _send,
            error_status=500,
            error_payload=lambda exc: {
                "started": False,
                "task": "source_sync",
                "action": sync_action,
                "error": str(exc),
            },
        )
        return True

    if path == "/tasks/run-jobs-bootstrap":

        def _send() -> None:
            result = api.start_jobs_bootstrap_task(data)
            status_code = (
                409
                if bool(result.get("alreadyRunning")) or bool(result.get("alreadyCompleted"))
                else 200
            )
            handler.send_json(result, status=status_code)

        run_route_boundary(
            handler,
            _send,
            error_status=500,
            error_payload=lambda exc: {
                "started": False,
                "task": "jobs_bootstrap",
                "taskType": "fetch",
                "preset": "bootstrap_sheets",
                "coverageScope": "bootstrap_sheets",
                "error": str(exc),
            },
        )
        return True

    if path == "/tasks/run-fetcher":

        def _send() -> None:
            result = api.start_fetcher_task(data)
            status_code = 409 if bool(result.get("alreadyRunning")) else 200
            handler.send_json(result, status=status_code)

        run_route_boundary(
            handler,
            _send,
            error_status=500,
            error_payload=lambda exc: {
                "started": False,
                "task": "jobs_fetcher",
                "error": str(exc),
            },
        )
        return True

    if path == "/discovery/config":

        def _payload() -> dict[str, Any]:
            api.update_saved_discovery_settings(data)
            return api.get_discovery_config_payload()

        send_json_boundary(
            handler,
            _payload,
            error_status=400,
            error_payload=lambda exc: {
                "ok": False,
                "error": str(exc),
                "savedConfig": api.get_discovery_config_payload().get("savedConfig", {}),
            },
        )
        return True

    if path == "/sync/config":

        def _payload() -> dict[str, Any]:
            api.update_saved_sync_settings(data)
            return api.get_sync_status_payload()

        send_json_boundary(
            handler,
            _payload,
            error_status=400,
            error_payload=lambda exc: {
                "ok": False,
                "error": str(exc),
                "config": api.sync_config_status(),
            },
        )
        return True

    if path == "/sync/test":

        def _error(exc: Exception) -> dict[str, Any]:
            api.set_sync_status(
                action="test", result="error", error=str(exc), pulled=False, pushed=False
            )
            return {"ok": False, "error": str(exc), "config": api.sync_config_status()}

        send_json_boundary(
            handler,
            api.test_sync_config,
            error_status=500,
            error_payload=_error,
        )
        return True

    if path in {"/sync/pull", "/sync/push"}:
        return _handle_sync_post(handler, api=api, path=path, data=data)

    return False
