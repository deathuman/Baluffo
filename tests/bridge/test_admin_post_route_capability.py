from __future__ import annotations

from pathlib import Path
from typing import Any, cast

from src.bridge.routes.post_routes_admin import _AdminPostRouteApi, handle_post
from src.bridge.storage_health import clear_storage_reclaim_hold, set_storage_reclaim_hold
from tests.helpers.bridge_api import FakeHandler
from tests.helpers.inline_bridge_builders import (
    make_bridge_test_admin_ops_tab_counts_route_capability_48,
)


class MinimalAdminPostRouteApi:
    def __init__(self, root: Path) -> None:
        self.APPROVAL_STATE_PATH = root / "approval.json"
        self.DEDUP_REVIEW_STATE_PATH = root / "dedup-review-state.json"
        self.JOBS_FETCH_REPORT_PATH = root / "jobs-fetch-report.json"
        self.SOURCE_POLICY_REVIEW_STATE_PATH = root / "source-policy-review-state.json"
        self.state = {
            "active": [{"id": "active-1", "url": "https://active.test/jobs"}],
            "pending": [{"id": "pending-1", "url": "https://pending.test/jobs"}],
            "rejected": [{"id": "rejected-1", "url": "https://rejected.test/jobs"}],
        }
        self.saved_json: dict[Path, dict[str, Any]] = {}
        self.alert_state: dict[str, Any] = {"acked": {}}
        self.sync_status_updates: list[dict[str, Any]] = []
        self.tombstones: dict[str, Any] = {}
        self.load_state_calls = 0
        self.storage_rebuild: dict[str, Any] = {"status": "idle", "runId": ""}

    def abort_task(self, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        return 202, {"ok": True, "abortPayload": payload}

    def abort_task_async(self, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        return 202, {"ok": True, "abortPayload": payload, "async": True}

    def add_manual_source(self, url: str) -> dict[str, Any]:
        return {"ok": True, "url": url}

    def bridge_log(self, level: str, event: str, **fields: Any) -> None:
        del level, event, fields

    def compute_ops_health(self) -> dict[str, Any]:
        return {"alerts": [{"id": "alert-1", "severity": "warning"}]}

    def get_discovery_config_payload(self) -> dict[str, Any]:
        return {"ok": True, "savedConfig": {"enabled": True}}

    def get_jobs_pipeline_schedule_payload(self) -> dict[str, Any]:
        return {"ok": True, "savedConfig": {"enabled": False}}

    def get_sync_status_payload(self) -> dict[str, Any]:
        return {"ok": True, "config": {"enabled": True}}

    def load_alert_state(self) -> dict[str, Any]:
        return {"acked": dict(self.alert_state.get("acked", {}))}

    def load_json_object(self, path: Path, default: Any = None) -> dict[str, Any]:
        return dict(self.saved_json.get(path, default if isinstance(default, dict) else {}))

    def load_state(self) -> dict[str, list[dict[str, Any]]]:
        self.load_state_calls += 1
        return {key: [dict(row) for row in rows] for key, rows in self.state.items()}

    def load_tombstones(self) -> dict[str, Any]:
        return dict(self.tombstones)

    def move_entries(
        self, rows: list[dict[str, Any]], ids: list[str]
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        selected = set(ids)
        moved = [row for row in rows if self.source_identity(row) in selected]
        remaining = [row for row in rows if self.source_identity(row) not in selected]
        return moved, remaining

    def normalize_source_url(self, url: str) -> str:
        return str(url or "").strip().lower().rstrip("/")

    def now_iso(self) -> str:
        return "2026-06-19T10:00:00+00:00"

    def persist_state_and_auto_sync(
        self, state: dict[str, list[dict[str, Any]]], *, reason: str
    ) -> dict[str, list[dict[str, Any]]]:
        del reason
        self.state = {key: [dict(row) for row in rows] for key, rows in state.items()}
        return self.load_state()

    def save_alert_state(self, state: dict[str, Any]) -> None:
        self.alert_state = dict(state)

    def save_json_atomic(self, path: Path, payload: dict[str, Any]) -> None:
        self.saved_json[path] = dict(payload)

    def save_tombstones(self, tombstones: dict[str, Any]) -> None:
        self.tombstones = dict(tombstones)

    def set_sync_status(self, **fields: Any) -> None:
        self.sync_status_updates.append(fields)

    def source_identity(self, row: dict[str, Any]) -> str:
        return str(row.get("id") or "")

    def source_url_fingerprint(self, row: dict[str, Any]) -> str:
        return self.normalize_source_url(str(row.get("url") or ""))

    def start_fetcher_task(self, payload: dict[str, Any]) -> dict[str, Any]:
        return {"started": True, "payload": payload}

    def start_storage_diagnostic(self, mode: str = "exact") -> dict[str, Any]:
        return {"started": True, "storageDiagnostic": {"status": "running", "mode": mode}}

    def cancel_storage_diagnostic(self, run_id: str = "") -> dict[str, Any]:
        if run_id != "diag-current":
            return {
                "cancelling": False,
                "stale": True,
                "reason": "run-id-mismatch",
                "storageDiagnostic": {"status": "running", "runId": "diag-current"},
            }
        return {
            "cancelling": True,
            "stale": False,
            "requestedRunId": run_id,
            "storageDiagnostic": {"status": "cancelling", "runId": run_id},
        }

    def start_storage_maintenance(self) -> dict[str, Any]:
        return {"ok": True, "started": True, "alreadyRunning": False}

    def cancel_storage_maintenance(self, run_id: str = "") -> dict[str, Any]:
        if run_id != "retention-current":
            return {
                "ok": True,
                "requested": False,
                "cancelling": False,
                "stale": True,
                "reason": "run-id-mismatch",
                "runtimeRetention": {
                    "status": "running",
                    "running": True,
                    "runId": "retention-current",
                },
            }
        return {
            "ok": True,
            "requested": True,
            "cancelling": True,
            "stale": False,
            "requestedRunId": run_id,
            "runtimeRetention": {"status": "cancelling", "running": True, "runId": run_id},
        }

    def get_storage_rebuild_payload(self) -> dict[str, Any]:
        return {"ok": True, "storageRebuild": dict(self.storage_rebuild)}

    def start_storage_rebuild(self) -> dict[str, Any]:
        return {"ok": True, "started": True, "storageRebuild": {"status": "running"}}

    def rollback_storage_rebuild(self) -> dict[str, Any]:
        return {"ok": True, "restored": True, "storageRebuild": {"status": "rolled-back"}}

    def start_storage_rebuild_backup_delete(
        self, *, confirm: bool = False, expected_backup_bytes: int | None = None
    ) -> dict[str, Any]:
        if not confirm:
            return {"ok": False, "reason": "confirmation-required", "error": "confirm"}
        if not expected_backup_bytes:
            return {"ok": False, "reason": "expected-size-required", "error": "size"}
        return {
            "ok": True,
            "started": True,
            "alreadyRunning": False,
            "runId": "backup_delete_test",
            "reason": "",
            "storageRebuild": {},
        }

    def start_storage_reclaim(
        self, *, auto: bool = False, rehearsal: bool = False
    ) -> dict[str, Any]:
        if auto:
            return {"ok": True, "started": False, "reason": "cooldown", "storageReclaim": {}}
        mode = "rehearsal" if rehearsal else "reclaim"
        return {
            "ok": True,
            "started": True,
            "runId": f"{mode}-current",
            "storageReclaim": {"status": "running", "phase": "evaluating", "mode": mode},
        }

    def cancel_storage_reclaim(self, run_id: str = "") -> dict[str, Any]:
        if run_id != "reclaim-current":
            return {
                "ok": False,
                "cancelling": False,
                "stale": True,
                "reason": "run-id-mismatch",
                "storageReclaim": {"status": "running", "runId": "reclaim-current"},
            }
        return {
            "ok": True,
            "cancelling": True,
            "stale": False,
            "reason": "",
            "storageReclaim": {"status": "cancelling", "runId": run_id},
        }

    def start_jobs_bootstrap_task(self, payload: dict[str, Any]) -> dict[str, Any]:
        return {"started": True, "payload": payload}

    def start_jobs_pipeline_task(self, payload: dict[str, Any]) -> dict[str, Any]:
        return {"started": True, "payload": payload}

    def start_sync_task(self, action: str, *, reason: str, automatic: bool) -> dict[str, Any]:
        return {"started": True, "action": action, "reason": reason, "automatic": automatic}

    def summarize_state(self, state: dict[str, list[dict[str, Any]]]) -> dict[str, Any]:
        return make_bridge_test_admin_ops_tab_counts_route_capability_48(len, state)

    def sync_config_status(self) -> dict[str, Any]:
        return {"enabled": True}

    def sync_pull_sources(self) -> dict[str, Any]:
        return {"ok": True, "action": "pull"}

    def sync_push_sources(self) -> dict[str, Any]:
        return {"ok": True, "action": "push"}

    def test_sync_config(self) -> dict[str, Any]:
        return {"ok": True, "action": "test"}

    def trigger_discovery_task(
        self, *, payload: dict[str, Any], route_name: str
    ) -> tuple[int, dict[str, Any]]:
        return 202, {"started": True, "routeName": route_name, "payload": payload}

    def trigger_source_check(self, source_id: str) -> dict[str, Any]:
        return {"started": True, "sourceId": source_id}

    def unique_sources(self, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        seen: set[str] = set()
        result: list[dict[str, Any]] = []
        for row in rows:
            row_id = self.source_identity(row)
            if row_id in seen:
                continue
            seen.add(row_id)
            result.append(dict(row))
        return result

    def update_jobs_pipeline_schedule(self, payload: dict[str, Any]) -> dict[str, Any]:
        return {"ok": True, "savedConfig": payload}

    def update_saved_discovery_settings(self, payload: dict[str, Any]) -> None:
        self.saved_json[Path("discovery-config")] = dict(payload)

    def update_saved_sync_settings(self, payload: dict[str, Any]) -> None:
        self.saved_json[Path("sync-config")] = dict(payload)


def _post(api: MinimalAdminPostRouteApi, path: str, payload: dict[str, Any]) -> FakeHandler:
    handler = FakeHandler()
    assert (
        handle_post(handler, api=cast(_AdminPostRouteApi, api), path=path, payload=payload) is True
    )
    return handler


def test_admin_post_routes_accept_minimal_capability_object(tmp_path: Path) -> None:
    api = MinimalAdminPostRouteApi(tmp_path)

    manual = _post(api, "/sources/manual", {"url": "https://studio.test/jobs"})
    assert manual.sent[-1]["payload"]["url"] == "https://studio.test/jobs"

    source_check = _post(api, "/discovery/check-source", {"sourceId": "active-1"})
    assert source_check.sent[-1]["status"] == 200
    assert source_check.sent[-1]["payload"]["sourceId"] == "active-1"

    approved = _post(api, "/registry/approve", {"ids": ["pending-1"]})
    assert approved.sent[-1]["payload"]["approved"] == 1
    assert approved.sent[-1]["payload"]["summary"]["activeCount"] == 2

    pipeline = _post(api, "/tasks/run-jobs-pipeline", {"reason": "manual"})
    assert pipeline.sent[-1]["payload"]["started"] is True

    schedule = _post(api, "/tasks/jobs-pipeline-schedule", {"enabled": True})
    assert schedule.sent[-1]["payload"]["savedConfig"] == {"enabled": True}

    abort = _post(api, "/tasks/abort", {"taskType": "fetch", "runId": "fetch-1"})
    assert abort.sent[-1]["status"] == 202

    storage_diagnostic = _post(api, "/ops/storage-diagnostic", {})
    assert storage_diagnostic.sent[-1]["status"] == 202
    assert storage_diagnostic.sent[-1]["payload"]["started"] is True

    storage_quick = _post(api, "/ops/storage-diagnostic", {"mode": "quick"})
    assert storage_quick.sent[-1]["payload"]["storageDiagnostic"]["mode"] == "quick"

    storage_diagnostic_cancel = _post(
        api, "/ops/storage-diagnostic/cancel", {"runId": "diag-current"}
    )
    assert storage_diagnostic_cancel.sent[-1]["status"] == 202
    assert storage_diagnostic_cancel.sent[-1]["payload"]["cancelling"] is True
    assert storage_diagnostic_cancel.sent[-1]["payload"]["requestedRunId"] == "diag-current"
    stale_diagnostic = _post(api, "/ops/storage-diagnostic/cancel", {"runId": "diag-old"})
    assert stale_diagnostic.sent[-1]["status"] == 409
    assert stale_diagnostic.sent[-1]["payload"]["stale"] is True
    missing_diagnostic = _post(api, "/ops/storage-diagnostic/cancel", {})
    assert missing_diagnostic.sent[-1]["status"] == 409

    storage_maintenance = _post(api, "/ops/storage-maintenance", {})
    assert storage_maintenance.sent[-1]["status"] == 202
    assert storage_maintenance.sent[-1]["payload"]["started"] is True

    storage_maintenance_cancel = _post(
        api, "/ops/storage-maintenance/cancel", {"runId": "retention-current"}
    )
    assert storage_maintenance_cancel.sent[-1]["status"] == 202
    assert storage_maintenance_cancel.sent[-1]["payload"]["cancelling"] is True
    assert storage_maintenance_cancel.sent[-1]["payload"]["requestedRunId"] == "retention-current"
    stale_maintenance = _post(api, "/ops/storage-maintenance/cancel", {"runId": "retention-old"})
    assert stale_maintenance.sent[-1]["status"] == 409
    assert stale_maintenance.sent[-1]["payload"]["stale"] is True
    missing_maintenance = _post(api, "/ops/storage-maintenance/cancel", {})
    assert missing_maintenance.sent[-1]["status"] == 409

    missing_backup_delete = _post(api, "/ops/storage-rebuild/backup-delete", {})
    assert missing_backup_delete.sent[-1]["status"] == 400
    assert missing_backup_delete.sent[-1]["payload"]["reason"] == "confirmation-required"

    missing_backup_size = _post(api, "/ops/storage-rebuild/backup-delete", {"confirm": True})
    assert missing_backup_size.sent[-1]["status"] == 400
    assert missing_backup_size.sent[-1]["payload"]["reason"] == "expected-size-required"

    backup_delete = _post(
        api,
        "/ops/storage-rebuild/backup-delete",
        {"confirm": True, "expectedBackupBytes": 123},
    )
    assert backup_delete.sent[-1]["status"] == 202
    assert backup_delete.sent[-1]["payload"]["started"] is True
    assert backup_delete.sent[-1]["payload"]["runId"] == "backup_delete_test"

    reclaim = _post(api, "/ops/storage-reclaim", {})
    assert reclaim.sent[-1]["status"] == 202
    assert reclaim.sent[-1]["payload"]["runId"] == "reclaim-current"

    automatic_reclaim = _post(api, "/ops/storage-reclaim", {"auto": True})
    assert automatic_reclaim.sent[-1]["status"] == 200
    assert automatic_reclaim.sent[-1]["payload"]["reason"] == "cooldown"

    dry_run = _post(api, "/ops/storage-reclaim", {"dryRun": True})
    assert dry_run.sent[-1]["status"] == 202
    assert dry_run.sent[-1]["payload"]["started"] is True
    assert dry_run.sent[-1]["payload"]["storageReclaim"]["mode"] == "rehearsal"

    reclaim_cancel = _post(api, "/ops/storage-reclaim/cancel", {"runId": "reclaim-current"})
    assert reclaim_cancel.sent[-1]["status"] == 202
    assert reclaim_cancel.sent[-1]["payload"]["cancelling"] is True
    stale_reclaim = _post(api, "/ops/storage-reclaim/cancel", {"runId": "reclaim-old"})
    assert stale_reclaim.sent[-1]["status"] == 409
    assert stale_reclaim.sent[-1]["payload"]["stale"] is True
    missing_reclaim = _post(api, "/ops/storage-reclaim/cancel", {})
    assert missing_reclaim.sent[-1]["status"] == 409

    sync_task = _post(api, "/tasks/run-sync-pull", {})
    assert sync_task.sent[-1]["payload"]["action"] == "pull"

    bootstrap = _post(api, "/tasks/run-jobs-bootstrap", {})
    assert bootstrap.sent[-1]["payload"]["started"] is True

    fetcher = _post(api, "/tasks/run-fetcher", {"force": True})
    assert fetcher.sent[-1]["payload"]["started"] is True

    discovery_config = _post(api, "/discovery/config", {"enabled": True})
    assert discovery_config.sent[-1]["payload"]["savedConfig"]["enabled"] is True

    alert_ack = _post(api, "/ops/alerts/ack", {"id": "alert-1"})
    assert alert_ack.sent[-1]["payload"] == {"acked": "alert-1", "ok": True}
    assert api.alert_state["acked"]["alert-1"] == "2026-06-19T10:00:00+00:00"

    sync_config = _post(api, "/sync/config", {"enabled": False})
    assert sync_config.sent[-1]["payload"]["config"]["enabled"] is True

    sync_test = _post(api, "/sync/test", {})
    assert sync_test.sent[-1]["payload"]["action"] == "test"

    sync_pull = _post(api, "/sync/pull", {})
    assert sync_pull.sent[-1]["payload"]["action"] == "pull"


def test_task_starts_are_refused_while_a_reclaim_run_holds(tmp_path: Path) -> None:
    api = MinimalAdminPostRouteApi(tmp_path)
    try:
        set_storage_reclaim_hold("storage_reclaim_route")

        blocked = _post(api, "/tasks/run-fetcher", {})
        blocked_sync = _post(api, "/tasks/run-sync-pull", {})
        blocked_discovery = _post(api, "/discovery/check-source", {"sourceId": "x"})

        assert blocked.sent[-1]["status"] == 409
        assert blocked.sent[-1]["payload"]["reason"] == "storage-reclaim-running"
        assert blocked.sent[-1]["payload"]["storageReclaimHold"]["active"] is True
        assert blocked_sync.sent[-1]["status"] == 409
        assert blocked_discovery.sent[-1]["status"] == 409

        # A manual rebuild would supersede the copy; rollback and the retained-copy
        # delete share the same files.
        assert _post(api, "/ops/storage-rebuild", {}).sent[-1]["status"] == 409
        assert _post(api, "/ops/storage-rebuild/rollback", {}).sent[-1]["status"] == 409
        backup_delete_while_held = _post(
            api,
            "/ops/storage-rebuild/backup-delete",
            {"confirm": True, "expectedBackupBytes": 123},
        )
        assert backup_delete_while_held.sent[-1]["status"] == 409
        assert backup_delete_while_held.sent[-1]["payload"]["reason"] == ("storage-reclaim-running")
    finally:
        clear_storage_reclaim_hold("terminal")

    allowed = _post(api, "/tasks/run-fetcher", {})
    assert allowed.sent[-1]["status"] == 200
    allowed_rebuild = _post(api, "/ops/storage-rebuild", {})
    assert allowed_rebuild.sent[-1]["status"] == 202


def test_task_starts_are_refused_while_a_current_feed_rebuild_copies(tmp_path: Path) -> None:
    api = MinimalAdminPostRouteApi(tmp_path)
    api.storage_rebuild = {
        "status": "running",
        "phase": "copying",
        "runId": "current_feed_rebuild_1",
    }

    for path, payload in (
        ("/tasks/run-fetcher", {}),
        ("/tasks/run-jobs-bootstrap", {}),
        ("/tasks/run-jobs-pipeline", {}),
        ("/tasks/run-discovery", {}),
        ("/discovery/check-source", {"sourceId": "active-1"}),
        ("/tasks/run-sync-pull", {}),
        ("/tasks/run-sync-push", {}),
        ("/sync/pull", {}),
        ("/sync/push", {}),
        ("/tasks/job-availability-check", {}),
    ):
        blocked = _post(api, path, payload)
        assert blocked.sent[-1]["status"] == 409, path
        assert blocked.sent[-1]["payload"]["started"] is False, path
        assert blocked.sent[-1]["payload"]["reason"] == "storage-rebuild-running", path
        assert blocked.sent[-1]["payload"]["storageRebuild"]["runId"] == (
            "current_feed_rebuild_1"
        ), path

    # A copy being cancelled still owns its staging file and the install gate.
    api.storage_rebuild = {"status": "cancelling", "runId": "current_feed_rebuild_1"}
    assert _post(api, "/tasks/run-fetcher", {}).sent[-1]["status"] == 409

    # Only task starts are held: the rebuild's own controls answer through the job.
    api.storage_rebuild = {"status": "running", "runId": "current_feed_rebuild_1"}
    rebuild_start = _post(api, "/ops/storage-rebuild", {})
    assert rebuild_start.sent[-1]["status"] == 202

    api.storage_rebuild = {"status": "complete", "runId": "current_feed_rebuild_1"}
    allowed = _post(api, "/tasks/run-fetcher", {})
    assert allowed.sent[-1]["status"] == 200
    assert allowed.sent[-1]["payload"]["started"] is True


def test_review_posts_do_not_load_registry_state(tmp_path: Path) -> None:
    api = MinimalAdminPostRouteApi(tmp_path)

    for path in (
        "/source-policy/review-action",
        "/dedup/review-action",
    ):
        response = _post(api, path, {})
        assert response.sent[-1]["status"] == 400
        assert api.load_state_calls == 0, path

    # The removed repair-review route is unclaimed, so the server answers 404.
    removed_handler = FakeHandler()
    assert (
        handle_post(
            removed_handler,
            api=cast(_AdminPostRouteApi, api),
            path="/registry/repair-review-action",
            payload={},
        )
        is False
    )
    assert removed_handler.sent == []
    assert api.load_state_calls == 0

    migration = _post(
        api,
        "/source-policy/migration-link-action",
        {
            "action": "apply_migration_identity_link",
            "providerSourceId": "missing-provider",
            "staticSourceId": "missing-static",
        },
    )
    assert migration.sent[-1]["status"] == 400
    assert api.load_state_calls == 1

    fetcher = _post(api, "/tasks/run-fetcher", {"force": True})
    assert fetcher.sent[-1]["payload"]["started"] is True
    assert api.load_state_calls == 1

    approved = _post(api, "/registry/approve", {"ids": ["pending-1"]})
    assert approved.sent[-1]["payload"]["approved"] == 1
    assert api.load_state_calls >= 2
