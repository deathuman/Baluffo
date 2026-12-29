"""Route-call helpers for bridge endpoint tests."""

from __future__ import annotations

from pathlib import Path
from typing import Any, cast

from src.bridge.routes.get_routes import handle_get
from tests.helpers.bridge_api import FakeDesktopLocalDataStore, FakeHandler, make_stub_bridge_api


def call_discovery_audit_artifacts_route(
    tmp_path: Path, query: dict[str, list[str]] | None = None
) -> dict[str, Any]:
    """Call GET /ops/discovery-audit-artifacts against a stub bridge API."""
    api = make_stub_bridge_api(tmp_path, FakeDesktopLocalDataStore())
    handler = FakeHandler()
    assert handle_get(
        handler,
        api=api,
        path="/ops/discovery-audit-artifacts",
        query=query or {},
    )
    assert handler.sent[-1]["status"] == 200
    return cast(dict[str, Any], handler.sent[-1]["payload"])
