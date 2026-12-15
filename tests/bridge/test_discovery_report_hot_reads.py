from __future__ import annotations

import json
from pathlib import Path

from src.bridge.routes.get_routes import handle_get
from tests.bridge.test_discovery_service_hardening import _make_service
from tests.helpers.bridge_api import FakeDesktopLocalDataStore, FakeHandler, make_stub_bridge_api
from tests.helpers.mutation import append_and_return


def test_full_discovery_report_cache_skips_repeated_normalization(tmp_path: Path) -> None:
    api = make_stub_bridge_api(tmp_path, FakeDesktopLocalDataStore())
    api.DISCOVERY_REPORT_PATH.write_text(
        json.dumps(
            {
                "runId": "discovery_cache_1",
                "finishedAt": "2026-08-01T10:00:00Z",
                "summary": {"probedCandidateCount": 2},
                "candidates": [{"id": "candidate-1"}],
                "failures": [],
            }
        ),
        encoding="utf-8",
    )
    api.reconcile_terminal_discovery_report_from_state = lambda: None
    normalize_calls: list[dict[str, object]] = []
    api.normalize_discovery_report_contract = lambda payload: append_and_return(
        normalize_calls, dict(payload), dict(payload)
    )

    first_handler = FakeHandler()
    second_handler = FakeHandler()
    assert handle_get(first_handler, api=api, path="/discovery/report", query={}) is True
    assert handle_get(second_handler, api=api, path="/discovery/report", query={}) is True

    assert len(normalize_calls) == 1
    assert first_handler.bytes_sent[-1]["status"] == 200
    assert second_handler.bytes_sent[-1]["status"] == 200
    assert second_handler.bytes_sent[-1]["body"] == first_handler.bytes_sent[-1]["body"]


def test_reconcile_skips_full_report_normalization_when_counts_already_match(
    tmp_path: Path,
) -> None:
    report_path = tmp_path / "source-discovery-report.json"
    report_path.write_text(
        json.dumps(
            {
                "runId": "discovery_settled_1",
                "startedAt": "2026-08-01T09:00:00Z",
                "finishedAt": "2026-08-01T10:00:00Z",
                "summary": {},
                "runtime": {
                    "registryFinalization": {
                        "status": "completed",
                        "activeCount": 0,
                        "pendingCount": 0,
                        "rejectedCount": 0,
                    }
                },
                "candidates": [],
                "failures": [],
            }
        ),
        encoding="utf-8",
    )
    normalize_calls: list[dict[str, object]] = []
    service = _make_service(
        tmp_path,
        report_path=report_path,
        normalize_discovery_report_contract=lambda payload: append_and_return(
            normalize_calls, payload, payload
        ),
    )

    service.reconcile_terminal_discovery_report_from_state()

    assert normalize_calls == []


def test_reconcile_skips_full_report_normalization_while_run_is_active(
    tmp_path: Path,
) -> None:
    report_path = tmp_path / "source-discovery-report.json"
    report_path.write_text(
        json.dumps(
            {
                "runId": "discovery_active_1",
                "startedAt": "2026-08-01T09:00:00Z",
                "finishedAt": "",
                "summary": {"region": "scanning"},
                "candidates": [],
                "failures": [],
            }
        ),
        encoding="utf-8",
    )
    normalize_calls: list[dict[str, object]] = []
    service = _make_service(
        tmp_path,
        report_path=report_path,
        normalize_discovery_report_contract=lambda payload: append_and_return(
            normalize_calls, payload, payload
        ),
    )

    service.reconcile_terminal_discovery_report_from_state()

    assert normalize_calls == []
