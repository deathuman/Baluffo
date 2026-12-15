from __future__ import annotations

import json
import threading
from datetime import UTC, datetime, timedelta
from http.server import ThreadingHTTPServer
from pathlib import Path
from typing import Any, cast
from urllib.request import urlopen

from src.bridge.pipeline_control_files import write_pipeline_status
from src.container_gateway import _GatewayState, _make_gateway_handler


class _FakeBridgeProcess:
    def __init__(self, exit_code: int | None = None) -> None:
        self.exit_code = exit_code

    def poll(self) -> int | None:
        return self.exit_code


def _serve_gateway(tmp_path: Path):
    state = _GatewayState(
        data_dir=tmp_path / "data",
        static_root=Path(__file__).resolve().parents[1],
        internal_base_url="http://127.0.0.1:9",
        bridge_process=_FakeBridgeProcess(),
    )
    state.data_dir.mkdir(parents=True, exist_ok=True)
    handler_cls = _make_gateway_handler(state)
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler_cls)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, f"http://127.0.0.1:{server.server_address[1]}"


def _get_json(base_url: str, path: str) -> dict[str, Any]:
    with urlopen(f"{base_url}{path}", timeout=2) as response:
        assert response.status == 200
        return cast(dict[str, Any], json.loads(response.read().decode("utf-8")))


def test_gateway_pipeline_status_computes_stall_info_from_control_snapshot(
    tmp_path: Path,
) -> None:
    data_dir = tmp_path / "data"
    now = datetime.now(UTC)
    write_pipeline_status(
        data_dir,
        {
            "active": True,
            "runId": "pipeline_stalled",
            "stage": "fetch",
            "activeChildTaskType": "fetch",
            "heartbeatAt": (now - timedelta(minutes=5)).isoformat(),
            "activeChildren": [
                {
                    "taskType": "fetch",
                    "runId": "fetch_stalled",
                    "active": True,
                    "taskProgress": {"phaseKey": "scraping"},
                }
            ],
        },
        now_iso=now.isoformat(),
    )
    server, base_url = _serve_gateway(tmp_path)
    try:
        payload = _get_json(base_url, "/tasks/run-jobs-pipeline-status")
    finally:
        server.shutdown()
        server.server_close()

    assert payload["stallInfo"]["stalled"] is True
    assert payload["stallInfo"]["inChild"] == "fetch"
    assert payload["stallInfo"]["thresholdSeconds"] == 180.0
    assert "childQuiet" not in payload


def test_gateway_pipeline_status_computes_child_quiet_from_control_snapshot(
    tmp_path: Path,
) -> None:
    data_dir = tmp_path / "data"
    now = datetime.now(UTC)
    write_pipeline_status(
        data_dir,
        {
            "active": True,
            "runId": "pipeline_quiet",
            "stage": "discovery",
            "activeChildTaskType": "discovery",
            "heartbeatAt": now.isoformat(),
            "activeChildren": [
                {
                    "taskType": "discovery",
                    "runId": "discovery_quiet",
                    "active": True,
                    "taskProgress": {
                        "phaseKey": "probing_candidates",
                        "countsUpdatedAt": (now - timedelta(minutes=3)).isoformat(),
                    },
                }
            ],
        },
        now_iso=now.isoformat(),
    )
    server, base_url = _serve_gateway(tmp_path)
    try:
        payload = _get_json(base_url, "/tasks/run-jobs-pipeline-status")
    finally:
        server.shutdown()
        server.server_close()

    assert payload["childQuiet"]["quiet"] is True
    assert payload["childQuiet"]["inChild"] == "discovery"
    assert payload["childQuiet"]["phaseKey"] == "probing_candidates"
    assert "stallInfo" not in payload
