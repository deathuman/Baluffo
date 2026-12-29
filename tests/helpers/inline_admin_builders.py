"""Generated shared fixtures for duplicate inline test literals."""

from __future__ import annotations

from typing import Any


def make_admin__admin_bridge_live_payloads_shared_105(p0: Any) -> dict[Any, Any]:
    return {
        **p0("scanning_sources", "Scanning known careers pages", {"queuedCandidates": 3}),
        "mode": "indeterminate",
        "ratio": 0,
    }


def make_admin__admin_bridge_live_payloads_shared_320(p0: Any, p1: Any) -> dict[Any, Any]:
    return {
        "runId": p0,
        "startedAt": p1,
        "finishedAt": "",
        "heartbeatAt": p1,
        "taskProgress": {"active": True},
        "summary": {"queued": 0, "running": 1, "ok": 0, "error": 0},
        "tasks": [],
    }


def make_admin__admin_bridge_live_payloads_shared_77(p0: Any, p1: Any) -> dict[Any, Any]:
    return {
        "fetch": p0("fetch", run_id="fetch_1", started_at=p1),
        "discovery": p0("discovery", run_id="discovery_1", started_at=p1, pid=222),
    }


def make_admin_test_admin_bridge_discovery_live_progress_116(
    p0: Any, p1: Any, p2: Any, p3: Any
) -> dict[Any, Any]:
    return {**p0("discovery", run_id=p1, started_at=p2), "heartbeatAt": p3}


def make_admin_test_admin_bridge_discovery_live_progress_243(
    p0: Any, p1: Any, p2: Any, p3: Any, p4: Any
) -> dict[Any, Any]:
    return {
        **p0(
            run_id=p1, started_at=p2, summary={"stageIndex": 7, "stageTotal": 11}, task_progress=p3
        ),
        "runtime": {"lifecycle": {"heartbeatAt": p4}},
    }


def make_admin_test_admin_bridge_lifecycle_progress_115(p0: Any) -> dict[Any, Any]:
    return {
        **p0(
            "scanning_sources", "Scanning GameDevMap directory", {"stageIndex": 7, "stageTotal": 11}
        ),
        "mode": "indeterminate",
        "ratio": 0,
    }


def make_admin_test_admin_bridge_lifecycle_progress_35(p0: Any) -> dict[Any, Any]:
    return {
        **p0(
            "scanning_sources",
            "Scanning known careers pages",
            {"queuedCandidates": 3, "stageIndex": 7, "stageTotal": 11},
        ),
        "mode": "indeterminate",
        "ratio": 0,
    }


def make_admin_test_admin_bridge_lifecycle_progress_57(p0: Any) -> dict[Any, Any]:
    return {
        "active": True,
        "phaseKey": "starting",
        "phaseLabel": "Spawning discovery worker",
        "mode": "indeterminate",
        "ratio": 0,
        "counts": {},
        "updatedAt": p0,
    }


def make_admin_test_admin_bridge_migration_identity_links_242(p0: Any, p1: Any) -> dict[Any, Any]:
    return {"action": "clear_migration_identity_link", "providerSourceId": p0, "staticSourceId": p1}


def make_admin_test_admin_bridge_ops_registry_590(p0: Any) -> tuple[Any, ...]:
    return (p0 / "source-registry-tombstones.json.gz", p0 / "source-registry-tombstones.json")


def make_admin_test_admin_bridge_ops_registry_86() -> list[Any]:
    return [
        ("https://careers.codewizards.io/jobs", "codewizards"),
        ("https://careers.fingersoft.com/jobs", "fingersoft"),
    ]


def make_admin_test_admin_bridge_service_holder_157(p0: Any, p1: Any) -> tuple[Any, ...]:
    return (
        p0(p1.DISCOVERY_REPORT_PATH),
        p0(p1.DISCOVERY_CANDIDATES_PATH),
        p0(p1.PENDING_PATH),
        p0(p1.TOMBSTONES_PATH),
        p0(p1.DISCOVERY_LOG_PATH),
    )


def make_admin_test_admin_bridge_service_holder_88(p0: Any, p1: Any) -> tuple[Any, ...]:
    return (p0(p1.ACTIVE_PATH), p0(p1.PENDING_PATH), p0(p1.REJECTED_PATH))


def make_admin_test_admin_bridge_source_policy_actions_73(p0: Any, p1: Any) -> dict[Any, Any]:
    return {"action": "force_pause", "staticSourceId": p0, "providerSourceId": p1}


def make_admin_test_admin_bridge_task_live_summary_157(p0: Any, p1: Any, p2: Any) -> dict[Any, Any]:
    return {
        "taskType": "fetch",
        "runId": p0,
        "startedAt": p1,
        "status": "running",
        "active": True,
        "taskProgress": p2,
        "workItems": [],
        "recentEvents": [],
    }


def make_admin_test_admin_bridge_task_live_summary_508(
    p0: Any, p1: Any, p2: Any, p3: Any, p4: Any, p5: Any
) -> dict[Any, Any]:
    return {
        "taskType": "fetch",
        "runId": p0,
        "startedAt": p1,
        "status": "failed",
        "active": False,
        "finishedAt": p2,
        "heartbeatAt": p3,
        "summary": p4,
        "taskProgress": p5,
    }


def make_admin_test_ops_api_lifecycle_cache_510(p0: Any, p1: Any, p2: Any) -> dict[Any, Any]:
    return {
        **p0._deps.__dict__,
        "get_registry_summary_payload": p1.Mock(side_effect=p2("programmer bug")),
    }
