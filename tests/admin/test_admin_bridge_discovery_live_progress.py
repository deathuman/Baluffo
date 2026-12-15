from pathlib import Path
from unittest import mock

import pytest

from src import admin_bridge
from tests.admin._runtime_helpers import (
    active_progress,
    current_task_payload,
    discovery_report,
    task_live_payload,
    task_row,
    task_state_entry,
)

pytestmark = pytest.mark.usefixtures("admin_bridge_entrypoint_root")


def test_quiet_discovery_task_state_heartbeat_keeps_owner_active() -> None:
    started_at = admin_bridge.now_iso()
    run_id = "discovery_quiet_live_1"
    admin_bridge.save_json_atomic(
        admin_bridge.TASK_LIFECYCLE_PATH,
        {"schemaVersion": 1, "updatedAt": "", "rows": []},
    )
    admin_bridge.save_json_atomic(
        admin_bridge.TASK_STATE_PATH,
        {
            "discovery": {
                **task_state_entry("discovery", run_id=run_id, started_at=started_at, pid=222),
                "heartbeatAt": started_at,
            },
        },
    )
    admin_bridge.save_json_atomic(
        admin_bridge.DISCOVERY_REPORT_PATH,
        {
            **discovery_report(
                run_id=run_id,
                started_at=started_at,
                task_progress={
                    **active_progress(
                        "scanning_sources",
                        "Scanning Gameprog directory",
                        {"generatedCandidates": 24, "stageIndex": 6, "stageTotal": 11},
                    ),
                    "updatedAt": "",
                    "targetLabel": "Scanning Gameprog directory",
                },
                summary={"generatedCandidateCount": 24, "stageIndex": 6, "stageTotal": 11},
            ),
            "runtime": {"lifecycle": {"owner": "discovery_report", "heartbeatAt": ""}},
        },
    )
    admin_bridge.start_lifecycle_run(
        run_id=run_id,
        task_type="discovery",
        started_at=started_at,
        owner_kind="process",
        owner_pid=222,
        progress={
            **active_progress(
                "scanning_sources",
                "Scanning Gameprog directory",
                {"generatedCandidates": 24, "stageIndex": 6, "stageTotal": 11},
            ),
            "updatedAt": started_at,
            "targetLabel": "Scanning Gameprog directory",
        },
        summary={"generatedCandidateCount": 24, "stageIndex": 6, "stageTotal": 11},
    )

    with mock.patch.object(admin_bridge, "pid_is_running", return_value=False):
        payload = current_task_payload()

    discovery_row = task_row(payload, "discovery")
    assert payload.get("count") == 1
    assert discovery_row.get("active") is True
    assert str(discovery_row.get("status") or "") == "running"
    assert str(discovery_row.get("runId") or "") == run_id


def test_discovery_live_payload_uses_stage_work_items_and_events() -> None:
    run_id = "discovery_stage_live_1"
    started_at = "2026-03-08T10:00:00.000Z"
    heartbeat_at = "2026-03-08T10:00:05.000Z"
    summary = {
        "foundEndpointCount": 4,
        "generatedCandidateCount": 12,
        "survivedDedupeCandidateCount": 8,
        "probedCandidateCount": 9,
        "queuedCandidateCount": 3,
        "stageIndex": 10,
        "stageTotal": 11,
        "completedStageCount": 9,
    }
    progress = active_progress(
        "probing_candidates",
        "Probing candidates",
        {
            "foundEndpoints": 4,
            "generatedCandidates": 12,
            "survivedDedupeCandidates": 8,
            "probedCandidates": 9,
            "queuedCandidates": 3,
            "stageIndex": 10,
            "stageTotal": 11,
            "completedStages": 9,
            "currentStageKey": "probe",
            "currentStageLabel": "Candidate probes",
        },
    )
    admin_bridge.save_json_atomic(
        admin_bridge.TASK_STATE_PATH,
        {
            "discovery": {
                **task_state_entry("discovery", run_id=run_id, started_at=started_at),
                "heartbeatAt": heartbeat_at,
            },
        },
    )
    admin_bridge.save_json_atomic(
        admin_bridge.DISCOVERY_REPORT_PATH,
        {
            **discovery_report(
                run_id=run_id,
                started_at=started_at,
                summary=summary,
                task_progress=progress,
            ),
            "failures": [
                {
                    "adapter": "gameprog",
                    "stage": "website_fetch",
                    "name": "https://codemount.studio",
                    "error": "[Errno 11001] getaddrinfo failed",
                }
            ],
            "runtime": {
                "lifecycle": {"heartbeatAt": heartbeat_at},
                "adapterTimings": [
                    {
                        "adapter": "games_jobs_direct",
                        "generatedCount": 4,
                        "failureCount": 1,
                        "probedCount": 9,
                        "healthyCount": 3,
                        "queuedCount": 3,
                        "durationMs": 9000,
                    }
                ],
            },
        },
    )
    admin_bridge.start_lifecycle_run(
        run_id=run_id,
        task_type="discovery",
        started_at=started_at,
        owner_kind="process",
        owner_pid=111,
        progress=progress,
        summary=summary,
    )

    payload = task_live_payload("discovery")

    progress = payload.get("taskProgress") or {}
    counts = progress.get("counts") or {}
    assert counts.get("generatedCandidates") == 12
    assert counts.get("stageIndex") == 10
    work_items = payload.get("workItems") or []
    assert work_items[0].get("id") == "probe"
    assert work_items[0].get("status") == "running"
    adapter_item = next(row for row in work_items if row.get("id") == "games_jobs_direct")
    assert adapter_item.get("status") == "ok"
    recent_events = payload.get("recentEvents") or []
    assert "generated 12" in str(recent_events[0].get("message") or "")
    assert "10/11 stages" in str(recent_events[0].get("message") or "")
    failure_event = next(
        row for row in recent_events if str(row.get("phaseKey") or "") == "website_fetch"
    )
    expected_message = (
        "Gameprog studio website fetch failed for https://codemount.studio: "
        "[Errno 11001] getaddrinfo failed"
    )
    assert str(failure_event.get("message") or "") == expected_message
    assert str(failure_event.get("target") or "") == "https://codemount.studio"


@pytest.mark.parametrize(
    ("phase", "completed", "total", "expected_message"),
    [
        (
            "homepage_fetch",
            553,
            1000,
            "GameDevMap active dry run: homepage fetch 553/1000 pages.",
        ),
        (
            "recovery_wave1_fetch",
            1275,
            1277,
            "GameDevMap active dry run: recovery wave 1 fetch 1275/1277 pages.",
        ),
    ],
)
def test_discovery_live_payload_reports_gamedevmap_dry_run_fetch_event(
    phase: str,
    completed: int,
    total: int,
    expected_message: str,
) -> None:
    run_id = "discovery_gamedevmap_progress_1"
    started_at = "2026-03-08T10:00:00.000Z"
    heartbeat_at = "2026-03-08T10:00:05.000Z"
    progress = active_progress(
        "scanning_sources",
        "Scanning GameDevMap directory",
        {
            "stageIndex": 7,
            "stageTotal": 11,
            "subtaskKey": "gamedevmap_active_audit",
            "subtaskLabel": "GameDevMap active audit",
            "activeAuditPhase": phase,
            "activeAuditCompletedUrls": 0,
            "activeAuditTotalUrls": 7524,
            "activeAuditBatch": 2,
            "activeAuditPhaseCompleted": completed,
            "activeAuditPhaseTotal": total,
        },
    )
    admin_bridge.save_json_atomic(
        admin_bridge.TASK_STATE_PATH,
        {
            "discovery": {
                **task_state_entry("discovery", run_id=run_id, started_at=started_at),
                "heartbeatAt": heartbeat_at,
            },
        },
    )
    admin_bridge.save_json_atomic(
        admin_bridge.DISCOVERY_REPORT_PATH,
        {
            **discovery_report(
                run_id=run_id,
                started_at=started_at,
                summary={"stageIndex": 7, "stageTotal": 11},
                task_progress=progress,
            ),
            "runtime": {"lifecycle": {"heartbeatAt": heartbeat_at}},
        },
    )
    admin_bridge.start_lifecycle_run(
        run_id=run_id,
        task_type="discovery",
        started_at=started_at,
        owner_kind="process",
        owner_pid=111,
        progress=progress,
        summary={"stageIndex": 7, "stageTotal": 11},
    )

    payload = task_live_payload("discovery")

    recent_events = payload.get("recentEvents") or []
    message = str(recent_events[0].get("message") or "")
    assert message == expected_message
    assert "active audit" not in message
    assert "0/7524 URLs" not in message


def test_discovery_live_payload_reports_gamedevmap_active_audit_event() -> None:
    run_id = "discovery_gamedevmap_progress_2"
    started_at = "2026-03-08T10:00:00.000Z"
    heartbeat_at = "2026-03-08T10:00:05.000Z"
    progress = active_progress(
        "scanning_sources",
        "Scanning GameDevMap directory",
        {
            "stageIndex": 7,
            "stageTotal": 11,
            "subtaskKey": "gamedevmap_active_audit",
            "subtaskLabel": "GameDevMap active audit",
            "activeAuditPhase": "batch_start",
            "activeAuditCompletedUrls": 2000,
            "activeAuditTotalUrls": 7524,
            "activeAuditBatch": 2,
        },
    )
    admin_bridge.save_json_atomic(
        admin_bridge.TASK_STATE_PATH,
        {
            "discovery": {
                **task_state_entry("discovery", run_id=run_id, started_at=started_at),
                "heartbeatAt": heartbeat_at,
            },
        },
    )
    admin_bridge.save_json_atomic(
        admin_bridge.DISCOVERY_REPORT_PATH,
        {
            **discovery_report(
                run_id=run_id,
                started_at=started_at,
                summary={"stageIndex": 7, "stageTotal": 11},
                task_progress=progress,
            ),
            "runtime": {"lifecycle": {"heartbeatAt": heartbeat_at}},
        },
    )
    admin_bridge.start_lifecycle_run(
        run_id=run_id,
        task_type="discovery",
        started_at=started_at,
        owner_kind="process",
        owner_pid=111,
        progress=progress,
        summary={"stageIndex": 7, "stageTotal": 11},
    )

    payload = task_live_payload("discovery")

    recent_events = payload.get("recentEvents") or []
    assert str(recent_events[0].get("message") or "") == (
        "GameDevMap active audit, batch 2: 2000/7524 URLs, batch start."
    )


def test_discovery_live_payload_uses_bounded_report_read(monkeypatch) -> None:
    run_id = "discovery_bounded_live_1"
    started_at = "2026-03-08T10:00:00.000Z"
    heartbeat_at = "2026-03-08T10:00:05.000Z"
    summary = {
        "generatedCandidateCount": 21,
        "probedCandidateCount": 14,
        "queuedCandidateCount": 6,
        "stageIndex": 8,
        "stageTotal": 11,
    }
    progress = active_progress(
        "probing_candidates",
        "Probing candidates",
        {"generatedCandidates": 21, "probedCandidates": 14, "queuedCandidates": 6},
    )
    admin_bridge.save_json_atomic(
        admin_bridge.TASK_STATE_PATH,
        {
            "discovery": {
                **task_state_entry("discovery", run_id=run_id, started_at=started_at),
                "heartbeatAt": heartbeat_at,
            },
        },
    )
    admin_bridge.save_json_atomic(
        admin_bridge.DISCOVERY_REPORT_PATH,
        {
            "runId": run_id,
            "startedAt": started_at,
            "finishedAt": "",
            "summary": summary,
            "runtime": {"lifecycle": {"heartbeatAt": heartbeat_at}},
            "taskProgress": progress,
            "outputs": {
                "report": str(admin_bridge.DISCOVERY_REPORT_PATH),
                "candidates": str(admin_bridge.DISCOVERY_CANDIDATES_PATH),
            },
            "failures": [
                {
                    "adapter": "gameprog",
                    "stage": "website_fetch",
                    "name": "https://codemount.studio",
                    "error": "[Errno 11001] getaddrinfo failed",
                },
                *[
                    {"adapter": "bulk", "error": "x" * 160, "name": f"https://e{i}.example"}
                    for i in range(6000)
                ],
            ],
            "candidates": [{"id": f"candidate-{index}"} for index in range(4000)],
        },
    )
    admin_bridge.start_lifecycle_run(
        run_id=run_id,
        task_type="discovery",
        started_at=started_at,
        owner_kind="process",
        owner_pid=111,
        progress=progress,
        summary=summary,
    )
    assert admin_bridge.DISCOVERY_REPORT_PATH.stat().st_size > 512 * 1024

    report_path = admin_bridge.DISCOVERY_REPORT_PATH.resolve()
    report_read_sizes: list[int] = []
    real_open = Path.open

    class _TrackedReportHandle:
        def __init__(self, inner):
            self._inner = inner

        def __enter__(self):
            self._inner.__enter__()
            return self

        def __exit__(self, *args):
            return self._inner.__exit__(*args)

        def read(self, size: int = -1):
            report_read_sizes.append(size)
            return self._inner.read(size)

        def __getattr__(self, name: str):
            return getattr(self._inner, name)

    def _tracked_open(path_self, *args, **kwargs):
        handle = real_open(path_self, *args, **kwargs)
        if path_self.resolve() == report_path:
            return _TrackedReportHandle(handle)
        return handle

    monkeypatch.setattr(Path, "open", _tracked_open)
    payload = task_live_payload("discovery")

    assert report_read_sizes
    assert all(0 < size <= 512 * 1024 for size in report_read_sizes)
    assert str(payload.get("runId") or "") == run_id
    assert str(payload.get("status") or "") == "running"
    counts = (payload.get("taskProgress") or {}).get("counts") or {}
    assert counts.get("generatedCandidates") == 21
    assert counts.get("probedCandidates") == 14
    assert counts.get("queuedCandidates") == 6
    recent_events = payload.get("recentEvents") or []
    failure_event = next(
        row for row in recent_events if str(row.get("phaseKey") or "") == "website_fetch"
    )
    assert str(failure_event.get("message") or "") == (
        "Gameprog studio website fetch failed for https://codemount.studio: "
        "[Errno 11001] getaddrinfo failed"
    )
    outputs = payload.get("outputs") or {}
    assert outputs.get("candidates") == str(admin_bridge.DISCOVERY_CANDIDATES_PATH)
