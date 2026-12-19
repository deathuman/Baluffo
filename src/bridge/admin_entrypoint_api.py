from __future__ import annotations

from pathlib import Path
from typing import Any

from src.bridge import bootstrap as bridge_bootstrap
from src.bridge import runtime_backup as runtime_backup_mod
from src.bridge import runtime_restore as runtime_restore_mod
from src.bridge import storage_diagnostic as storage_diagnostic_mod
from src.bridge import storage_health as storage_health_mod
from src.bridge import storage_rebuild as storage_rebuild_mod
from src.bridge import storage_reclaim as storage_reclaim_mod
from src.bridge import storage_task_rows
from src.bridge.api import BridgeApi


def _warm_desktop_update_artifact(service: Any) -> None:
    """Hash the downloaded artifact in the background, never on a request thread."""
    warm = getattr(service, "warm_downloaded_artifact", None)
    if not callable(warm):
        return
    try:
        warm()
    except (OSError, RuntimeError, TypeError, ValueError):
        return


def _runtime_restore_extra_busy(root_mod: Any) -> list[dict[str, str]]:
    reasons: list[dict[str, str]] = []
    get_pipeline = getattr(root_mod, "get_jobs_pipeline_status_payload", None)
    if callable(get_pipeline):
        pipeline = get_pipeline()
        if isinstance(pipeline, dict) and bool(pipeline.get("active")):
            reasons.append(
                {
                    "kind": "pipeline",
                    "taskType": "pipeline",
                    "runId": str(pipeline.get("runId") or ""),
                }
            )
    get_runs = getattr(root_mod, "get_lifecycle_current_runs", None)
    if callable(get_runs):
        for row in get_runs() or []:
            if not isinstance(row, dict):
                continue
            status = str(row.get("status") or "").strip().lower()
            if not bool(row.get("active")) and status not in {"queued", "running"}:
                continue
            reasons.append(
                {
                    "kind": "task",
                    "taskType": str(row.get("taskType") or row.get("type") or ""),
                    "runId": str(row.get("runId") or row.get("id") or ""),
                }
            )
    return reasons


def _restore_runtime_backup_for_root(
    root_mod: Any, data_dir: Path, backup_id: str, *, confirm: bool
) -> dict[str, Any]:
    result = runtime_restore_mod.restore_runtime_backup(
        data_dir,
        backup_id,
        confirm=confirm,
        extra_busy=lambda: _runtime_restore_extra_busy(root_mod),
    )
    storage_health_mod.close_storage_stores()
    return result


def _restore_runtime_backup_upload_for_root(
    root_mod: Any, data_dir: Path, archive_bytes: bytes, *, confirm: bool
) -> dict[str, Any]:
    if confirm:
        storage_health_mod.close_storage_stores()
    result = runtime_restore_mod.restore_runtime_backup_archive(
        data_dir,
        archive_bytes,
        confirm=confirm,
        extra_busy=lambda: _runtime_restore_extra_busy(root_mod),
    )
    if confirm:
        storage_health_mod.close_storage_stores()
    return result


def build_bridge_api(config: Any, *, root_mod: Any) -> BridgeApi:
    ops_api = root_mod._get_ops_api()
    # Storage jobs mirror their rows through this reference: it is the same
    # facade every other task type uses, so a rebuild or reclaim appears in
    # Admin Current Runs and in the desktop exit guard without new plumbing.
    storage_task_rows.set_task_lifecycle(root_mod._TASK_LIFECYCLE)
    desktop_update_service = root_mod._get_desktop_update_service()
    _warm_desktop_update_artifact(desktop_update_service)
    return bridge_bootstrap.build_bridge_api(
        config=config,
        registry=root_mod._get_registry_service(),
        sync=root_mod._get_sync_service(),
        pipeline=root_mod._get_pipeline_service(),
        discovery=root_mod._get_discovery_service(),
        availability=root_mod._get_job_availability_service(),
        normalize_fetch_report_contract=root_mod.normalize_fetch_report_contract,
        normalize_discovery_report_contract=root_mod.normalize_discovery_report_contract,
        discovery_report_path=root_mod.DISCOVERY_REPORT_PATH,
        discovery_candidates_path=root_mod.DISCOVERY_CANDIDATES_PATH,
        jobs_fetch_report_path=root_mod.JOBS_FETCH_REPORT_PATH,
        source_policy_recommendations_path=root_mod.SOURCE_POLICY_RECOMMENDATIONS_PATH,
        source_policy_review_state_path=root_mod.SOURCE_POLICY_REVIEW_STATE_PATH,
        dedup_review_state_path=root_mod.DEDUP_REVIEW_STATE_PATH,
        registry_repair_review_path=root_mod.REGISTRY_REPAIR_REVIEW_PATH,
        approval_state_path=root_mod.APPROVAL_STATE_PATH,
        discovery_log_path=root_mod.DISCOVERY_LOG_PATH,
        fetcher_log_path=root_mod.FETCHER_LOG_PATH,
        startup_metrics_path=root_mod.STARTUP_METRICS_PATH,
        desktop_update_state_path=root_mod.DESKTOP_UPDATE_STATE_PATH,
        desktop_session_activity_at=root_mod.bridge_runtime_state.DESKTOP_SESSION_ACTIVITY_AT,
        bridge_log=root_mod.bridge_log,
        now_iso=root_mod.now_iso,
        mark_desktop_session_activity=root_mod.mark_desktop_session_activity,
        get_desktop_session_payload=root_mod.get_desktop_session_payload,
        update_desktop_session_lifecycle=root_mod.update_desktop_session_lifecycle,
        note_desktop_page_boot=root_mod.note_desktop_page_boot,
        desktop_local_data_store=root_mod.desktop_local_data_store,
        append_startup_metric=root_mod.append_startup_metric,
        read_startup_metrics=root_mod.read_startup_metrics,
        get_update_status_payload=desktop_update_service.get_status_payload,
        check_for_update=desktop_update_service.check_for_update,
        download_update=desktop_update_service.download_update,
        install_update=desktop_update_service.request_install,
        repair_update=desktop_update_service.request_repair,
        persist_state_and_auto_sync=root_mod.persist_state_and_auto_sync,
        add_manual_source=root_mod.add_manual_source,
        trigger_source_check=root_mod.trigger_source_check,
        check_registry_conflicts=root_mod.check_registry_conflicts,
        load_registry_conflict_adjudication=root_mod.load_registry_conflict_adjudication,
        load_json_object=root_mod.load_json_object,
        save_json_atomic=root_mod.save_json_atomic,
        start_jobs_bootstrap_task=root_mod.start_jobs_bootstrap_task,
        start_fetcher_task=root_mod.start_fetcher_task,
        get_jobs_pipeline_schedule_payload=lambda: (
            root_mod.admin_entrypoint_services_mod.get_pipeline_schedule_service(
                root_mod=root_mod
            ).get_payload()
        ),
        update_jobs_pipeline_schedule=lambda payload: (
            root_mod.admin_entrypoint_services_mod.get_pipeline_schedule_service(
                root_mod=root_mod
            ).update_config(payload)
        ),
        abort_task=root_mod.admin_entrypoint_services_mod.get_task_abort_service(
            root_mod=root_mod
        ).abort_task,
        abort_task_async=root_mod.admin_entrypoint_services_mod.get_task_abort_service(
            root_mod=root_mod
        ).abort_task_async,
        start_sync_task=root_mod.start_sync_task,
        load_sync_runtime_state=root_mod.load_sync_runtime_state,
        get_discovery_config_payload=root_mod.get_discovery_config_payload,
        update_saved_discovery_settings=root_mod.update_saved_discovery_settings,
        compute_ops_health=root_mod.compute_ops_health,
        compute_ops_health_ready=ops_api.compute_ops_health_ready,
        compute_ops_dashboard_health=root_mod.compute_ops_dashboard_health,
        compute_ops_dashboard_health_summary=ops_api.compute_ops_dashboard_health_summary,
        compute_ops_fetch_kpis_summary=ops_api.compute_ops_fetch_kpis_summary,
        probe_browser_fallback_health=ops_api.probe_browser_fallback_health,
        get_storage_health_payload=lambda: storage_health_mod.get_storage_health_payload(
            Path(config.data_dir).resolve()
        ),
        get_storage_maintenance_preview=lambda: storage_health_mod.get_storage_maintenance_preview(
            Path(config.data_dir).resolve()
        ),
        start_storage_diagnostic=lambda mode: storage_diagnostic_mod.start_storage_diagnostic(
            Path(config.data_dir).resolve(), mode=mode
        ),
        get_storage_diagnostic_payload=lambda: (
            storage_diagnostic_mod.get_storage_diagnostic_payload(Path(config.data_dir).resolve())
        ),
        cancel_storage_diagnostic=lambda run_id: storage_diagnostic_mod.cancel_storage_diagnostic(
            Path(config.data_dir).resolve(), run_id
        ),
        start_storage_maintenance=lambda: storage_health_mod.start_storage_maintenance(
            Path(config.data_dir).resolve()
        ),
        cancel_storage_maintenance=lambda run_id: storage_health_mod.cancel_storage_maintenance(
            Path(config.data_dir).resolve(), run_id
        ),
        get_storage_rebuild_payload=lambda: storage_rebuild_mod.get_storage_rebuild_payload(
            Path(config.data_dir).resolve()
        ),
        list_runtime_backups=lambda: runtime_backup_mod.runtime_backups_payload(
            Path(config.data_dir).resolve()
        ),
        restore_runtime_backup=lambda backup_id, *, confirm=False: _restore_runtime_backup_for_root(
            root_mod, Path(config.data_dir).resolve(), backup_id, confirm=confirm
        ),
        restore_runtime_backup_upload=lambda archive_bytes, *, confirm=False: (
            _restore_runtime_backup_upload_for_root(
                root_mod,
                Path(config.data_dir).resolve(),
                archive_bytes,
                confirm=confirm,
            )
        ),
        prepare_runtime_backup_download=lambda backup_id="": (
            runtime_backup_mod.runtime_backup_download_info(
                Path(config.data_dir).resolve(), backup_id
            )
        ),
        get_storage_reclaim_payload=lambda *, refresh=False, scope="modal": (
            storage_reclaim_mod.get_storage_reclaim_payload(
                Path(config.data_dir).resolve(), refresh=refresh, scope=scope
            )
        ),
        start_storage_reclaim=lambda *, auto=False, rehearsal=False: (
            storage_reclaim_mod.start_storage_reclaim(
                Path(config.data_dir).resolve(),
                auto=auto,
                rehearsal=rehearsal,
                # The container holds task starts during the copy; desktop runs
                # inline and takes none.
                hold=not bool(getattr(config, "desktop_mode", False)),
            )
        ),
        cancel_storage_reclaim=lambda run_id: storage_reclaim_mod.cancel_storage_reclaim(
            Path(config.data_dir).resolve(), run_id
        ),
        start_storage_rebuild=lambda: storage_rebuild_mod.start_storage_rebuild(
            Path(config.data_dir).resolve()
        ),
        cancel_storage_rebuild=lambda run_id: storage_rebuild_mod.cancel_storage_rebuild(
            Path(config.data_dir).resolve(), run_id
        ),
        rollback_storage_rebuild=lambda: storage_rebuild_mod.rollback_storage_rebuild(
            Path(config.data_dir).resolve()
        ),
        start_storage_rebuild_backup_delete=lambda *, confirm=False, expected_backup_bytes=None: (
            storage_rebuild_mod.start_storage_rebuild_backup_delete(
                Path(config.data_dir).resolve(),
                confirm=confirm,
                expected_backup_bytes=expected_backup_bytes,
            )
        ),
        compute_fetcher_metrics=root_mod.compute_fetcher_metrics,
        get_projected_run_history=ops_api.get_projected_run_history,
        get_lifecycle_run_history_rows=ops_api.get_lifecycle_run_history_rows,
        get_lifecycle_current_runs=root_mod.get_lifecycle_current_runs,
        get_lifecycle_recent_runs=root_mod.get_lifecycle_recent_runs,
        get_task_live_payload=ops_api.get_task_live_payload,
        get_current_task_state_payload=ops_api.get_current_task_state_payload,
        get_current_task_state_summary_payload=ops_api.get_current_task_state_summary_payload,
        should_exit_for_owner_timeout=root_mod.owner_session_should_exit,
        load_alert_state=root_mod.load_alert_state,
        save_alert_state=root_mod.save_alert_state,
        ops_state_lock=root_mod.OPS_STATE_LOCK,
        app_version=root_mod.get_app_version(),
    )
