import json
from pathlib import Path

from src.bridge.job_availability_service import JobAvailabilityService
from src.bridge.routes.get_routes import handle_get
from tests.helpers.bridge_api import FakeDesktopLocalDataStore, FakeHandler, make_stub_bridge_api


def _service_with_progress(tmp_path: Path, progress: dict[str, object]) -> JobAvailabilityService:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    service = JobAvailabilityService(
        data_dir=data_dir,
        local_store_factory=lambda: None,
        validator=object(),
    )
    (data_dir / "jobs-availability-sweep-progress.json").write_text(
        json.dumps(progress),
        encoding="utf-8",
    )
    return service


def test_job_availability_status_returns_active_sweep_state_and_counts(tmp_path: Path) -> None:
    service = _service_with_progress(
        tmp_path,
        {
            "schemaVersion": 1,
            "state": "in_progress",
            "runId": "sweep_active_1",
            "pipelineRunId": "pipeline_1",
            "mode": "enforced",
            "startedAt": "2026-12-22T10:00:00+00:00",
            "updatedAt": "2026-12-22T10:01:00+00:00",
            "finishedAt": "",
            "plannedCount": 39943,
            "checkedCount": 957,
            "closedCount": 12,
            "leftCount": 38986,
            "leftReason": "",
            "completedIds": [],
            "pendingIds": [],
        },
    )
    service._sweep_live_counts = {
        "plannedCount": 39943,
        "checkedCount": 958,
        "closedCount": 12,
        "leftCount": 38985,
        "leftReason": "",
    }

    payload = service.status("sweep_active_1")

    assert payload["ok"] is True
    assert payload["taskType"] == "availability_sweep"
    assert payload["state"] == "in_progress"
    assert payload["status"] == "running"
    assert payload["active"] is True
    assert payload["plannedCount"] == 39943
    assert payload["checkedCount"] == 958
    assert payload["closedCount"] == 12
    assert payload["leftCount"] == 38985
    assert payload["leftReason"] == ""
    assert payload["pipelineRunId"] == "pipeline_1"
    assert service.status("availability_sweep")["runId"] == "sweep_active_1"
    assert service.status("sweep_missing_1") == {
        "ok": False,
        "error": "availability_run_not_found",
    }


def test_job_availability_status_returns_terminal_sweep_state(tmp_path: Path) -> None:
    service = _service_with_progress(
        tmp_path,
        {
            "schemaVersion": 1,
            "state": "stopped",
            "runId": "sweep_stopped_1",
            "plannedCount": 400,
            "checkedCount": 100,
            "closedCount": 40,
            "leftCount": 300,
            "leftReason": "shutdown",
            "finishedAt": "2026-12-22T10:05:00+00:00",
        },
    )

    payload = service.status("sweep_stopped_1")

    assert payload["ok"] is True
    assert payload["state"] == "stopped"
    assert payload["status"] == "stopped"
    assert payload["active"] is False
    assert payload["leftCount"] == 300
    assert payload["leftReason"] == "shutdown"


def test_sweep_status_route_returns_200_for_active_sweep(tmp_path: Path) -> None:
    service = _service_with_progress(
        tmp_path,
        {
            "schemaVersion": 1,
            "state": "in_progress",
            "runId": "sweep_route_1",
            "plannedCount": 100,
            "checkedCount": 25,
            "closedCount": 5,
            "leftCount": 75,
            "leftReason": "",
        },
    )
    api = make_stub_bridge_api(tmp_path, FakeDesktopLocalDataStore())
    api.get_job_availability_check_status = service.status
    handler = FakeHandler()

    assert handle_get(
        handler,
        api=api,
        path="/tasks/job-availability-check-status",
        query={"runId": ["sweep_route_1"]},
    )

    assert handler.sent[-1]["status"] == 200
    assert handler.sent[-1]["payload"]["state"] == "in_progress"
    assert handler.sent[-1]["payload"]["checkedCount"] == 25
