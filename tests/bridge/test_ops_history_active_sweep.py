from pathlib import Path

from src.bridge.routes.get_routes import handle_get
from tests.helpers.bridge_api import FakeDesktopLocalDataStore, FakeHandler, make_stub_bridge_api


def test_ops_history_includes_active_sweep_row(tmp_path: Path) -> None:
    store = FakeDesktopLocalDataStore()
    api = make_stub_bridge_api(tmp_path, store)
    api.get_lifecycle_run_history_rows = lambda: [
        {"runId": "pipeline_1", "type": "pipeline", "finishedAt": "2026-12-22T09:40:00Z"},
        {
            "runId": "sweep_active_1",
            "type": "availability_sweep",
            "active": True,
            "finishedAt": "",
            "startedAt": "2026-12-22T10:00:00Z",
        },
    ]

    handler = FakeHandler()
    result = handle_get(handler, api=api, path="/ops/history", query={"limit": ["2"]})

    assert result is True
    assert handler.sent[-1]["status"] == 200
    payload = handler.sent[-1]["payload"]
    assert payload["count"] == 2
    assert [row["runId"] for row in payload["runs"]] == ["pipeline_1", "sweep_active_1"]
    assert payload["runs"][-1]["active"] is True
