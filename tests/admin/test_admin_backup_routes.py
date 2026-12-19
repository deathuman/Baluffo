"""Production bridge wiring for runtime backup listing and restore."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from src import admin_bridge
from src.bridge.routes.get_routes import handle_get
from src.bridge.routes.post_routes_admin import handle_post
from src.bridge.runtime_backup import create_runtime_backup
from src.bridge.storage_health import get_storage_store
from tests.helpers.bridge_api import FakeHandler

ADMIN_TOKEN = "wired-restore-token"


class _HeaderHandler(FakeHandler):
    def __init__(self, headers: dict[str, str] | None = None) -> None:
        super().__init__()
        self.headers = headers or {}


def test_bridge_api_wires_backup_listing_and_restore_route(
    admin_bridge_entrypoint_root: Path, monkeypatch: Any
) -> None:
    root = admin_bridge_entrypoint_root
    monkeypatch.setenv("BALUFFO_ADMIN_TOKEN", ADMIN_TOKEN)
    get_storage_store(root)
    (root / "source-registry-active.json").write_text(
        '[{"id":"r1","name":"Studio One"}]', encoding="utf-8"
    )
    (root / "jobs-pipeline-schedule-config.json").write_text('{"enabled":true}', encoding="utf-8")
    created = create_runtime_backup(
        root,
        trigger="startup",
        app_version="1.2.3",
        build_commit="abc123",
    )
    backup_id = str(created["backupId"])
    (root / "source-registry-active.json").write_text(
        '[{"id":"r1","name":"Live Mutated"}]', encoding="utf-8"
    )
    api = admin_bridge.build_bridge_api(admin_bridge.RUNTIME_CONFIG)

    handler = FakeHandler()
    assert handle_get(handler, api=api, path="/ops/backups", query={}) is True
    payload = handler.sent[-1]["payload"]
    assert handler.sent[-1]["status"] == 200
    assert payload["ok"] is True
    assert payload["count"] == 1
    assert payload["backups"][0]["backupId"] == backup_id
    assert payload["policy"]["dailyKeep"] == 7

    post_handler = _HeaderHandler({"Authorization": f"Bearer {ADMIN_TOKEN}"})
    assert (
        handle_post(
            post_handler,
            api=api,
            path="/ops/backups/restore",
            payload={"backupId": backup_id, "confirm": True},
        )
        is True
    )
    response = post_handler.sent[-1]
    assert response["status"] == 200
    assert response["payload"]["ok"] is True
    assert response["payload"]["sqliteQuickCheck"] == "ok"
    assert (root / "source-registry-active.json").read_text(encoding="utf-8") == (
        '[{"id":"r1","name":"Studio One"}]'
    )
