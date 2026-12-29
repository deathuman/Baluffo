"""Generated shared fixtures for duplicate inline test literals."""

from __future__ import annotations

from typing import Any


def make_bridge_test_admin_ops_tab_counts_route_capability_48(p0: Any, p1: Any) -> dict[Any, Any]:
    return {
        "activeCount": p0(p1.get("active", [])),
        "pendingCount": p0(p1.get("pending", [])),
        "rejectedCount": p0(p1.get("rejected", [])),
    }


def make_bridge_test_auto_approval_routing_conflicts_49(p0: Any, p1: Any) -> dict[Any, Any]:
    return {**p0, "careersUrl": "https://b.example/migrated", "jobsFound": 9, "lastProbedAt": p1}


def make_bridge_test_auto_approval_routing_conflicts_71(p0: Any) -> dict[Any, Any]:
    return {
        "identity": "b",
        "field": "careersUrl",
        "authorityValue": p0["careersUrl"],
        "runValue": "https://b.example/migrated",
    }


def make_bridge_test_auto_approval_routing_conflicts_86(p0: Any, p1: Any) -> dict[Any, Any]:
    return {**p0, "jobsFound": 9, "lastProbedAt": p1}


def make_bridge_test_browser_fallback_queue_diagnostics_75(p0: Any) -> list[Any]:
    return [
        p0("static:parser", classification="parse_error"),
        p0("static:timeout", classification="timeout"),
    ]


def make_bridge_test_container_runtime_143(p0: Any) -> dict[Any, Any]:
    return {
        "id": f"job-{p0}",
        "title": f"Role {p0}",
        "company": "Studio",
        "description": "not in light startup output",
    }


def make_bridge_test_discovery_lifecycle_stall_469(p0: Any, p1: Any, p2: Any) -> dict[Any, Any]:
    return {
        "runId": p0,
        "taskType": p1,
        "status": "running",
        "ownerKind": "process",
        "ownerPid": 123,
        "startedAt": p2,
        "heartbeatAt": p2,
    }


def make_bridge_test_discovery_publish_registry_view_53(p0: Any) -> dict[Any, Any]:
    return {
        "active": p0 / "source-registry-active.json",
        "pending": p0 / "source-registry-pending.json",
        "rejected": p0 / "source-registry-rejected.json",
    }


def make_bridge_test_discovery_registry_count_rule_241(p0: Any) -> tuple[Any, ...]:
    return (p0["activeCount"], p0["pendingCount"], p0["rejectedCount"])


def make_bridge_test_discovery_registry_count_rule_exact(p0: Any) -> tuple[Any, ...]:
    return (p0["activeCount"], p0["pendingCount"], p0["rejectedCount"])


def make_bridge_test_discovery_service_710(p0: Any, p1: Any) -> dict[Any, Any]:
    return {
        "active": p0(p1["active"]),
        "pending": p0(p1["pending"]),
        "rejected": p0(p1["rejected"]),
    }


def make_bridge_test_finalize_alias_lifecycle_167(p0: Any) -> list[Any]:
    return [p0("availability_live_1", index=1), p0("availability_live_2", index=2)]


def make_bridge_test_finalize_pending_sweep_cleanup_54(p0: Any, p1: Any, p2: Any) -> dict[Any, Any]:
    return {**p0(f"availability_{p1}"), "id": f"job-{p1}", "jobLink": p2}


def make_bridge_test_job_availability_sweep_486() -> tuple[Any, ...]:
    return (4, "adminHealth")


def make_bridge_test_job_availability_sweep_99(p0: Any, p1: Any, p2: Any) -> dict[Any, Any]:
    return {
        "status": "active",
        "availabilityId": p0,
        "availabilityStatus": "available",
        "availabilityVerifiedAt": "2026-07-01T10:00:00+00:00",
        "title": f"Live Role {p1}",
        "company": "Studio",
        "jobLink": p2,
        "source": "fixture",
    }


def make_bridge_test_job_availability_sweep_accounting_39(p0: Any) -> dict[Any, Any]:
    return {
        "status": "active",
        "availabilityId": f"availability_{p0}",
        "availabilityStatus": "available",
        "availabilityVerifiedAt": "2026-07-01T10:00:00+00:00",
        "title": f"Role {p0}",
        "company": "Studio",
        "jobLink": f"https://accounting.example/jobs/{p0}",
        "source": "fixture",
    }


def make_bridge_test_job_availability_sweep_accounting_52(p0: Any, p1: Any) -> dict[Any, Any]:
    return {
        **p0(f"availability_{p1}"),
        "id": f"job-{p1}",
        "jobLink": f"https://accounting.example/jobs/{p1}",
    }


def make_bridge_test_log_routes_tail_10() -> list[Any]:
    return [
        ("discovery-tail", "DISCOVERY_LOG_PATH", "/discovery/log"),
        ("fetcher-tail", "FETCHER_LOG_PATH", "/fetcher/log"),
    ]


def make_bridge_test_pending_merge_probe_status_20(p0: Any) -> dict[Any, Any]:
    return {**p0, "jobsFound": 5, "lastProbedAt": "2026-07-01T09:00:00+00:00"}


def make_bridge_test_pipeline_service_abort_waits_39() -> tuple[Any, ...]:
    return (200, {"started": True, "runId": "discovery_1", "startedAt": "2026-05-06T18:00:05Z"})


def make_bridge_test_placed_row_conflict_audit_127() -> list[Any]:
    return [
        ("active-row", "name"),
        ("active-row", "careersUrl"),
        ("rejected-row", "name"),
        ("rejected-row", "careersUrl"),
    ]


def make_bridge_test_placed_row_conflict_audit_54(p0: Any, p1: Any, p2: Any) -> dict[Any, Any]:
    return {"active": [p0(p1)], "pending": [], "rejected": [p0(p2)]}


def make_bridge_test_registry_conflict_demotion_provenance_96(p0: Any, p1: Any) -> dict[Any, Any]:
    return {
        "id": p0,
        "familyKey": "static studio",
        "action": "auto_demote_static_normalized_url_alias",
        "winnerId": p1,
    }


def make_bridge_test_registry_conflicts_independent_providers_149(p0: Any) -> list[Any]:
    return [
        p0("siei", "100001"),
        p0("siei", "100002"),
        p0("pdi", "200001"),
        p0("naughtydog", "300001"),
        p0("haven", "400001"),
    ]


def make_bridge_test_registry_load_dedup_333(p0: Any, p1: Any) -> dict[Any, Any]:
    return {
        "active": p0(p1["active"], []),
        "pending": p0(p1["pending"], []),
        "rejected": p0(p1["rejected"], []),
    }


def make_bridge_test_registry_load_dedup_561(p0: Any, p1: Any) -> dict[Any, Any]:
    return {
        "activeCount": p0(p1["active"]),
        "pendingCount": p0(p1["pending"]),
        "rejectedCount": p0(p1["rejected"]),
    }


def make_bridge_test_registry_pending_review_101(p0: Any, p1: Any) -> set[Any]:
    return {p0["id"], p1["id"]}


def make_bridge_test_registry_pending_review_323(p0: Any, p1: Any) -> tuple[Any, ...]:
    return (p0, p1)


def make_bridge_test_registry_pending_review_356(p0: Any, p1: Any, p2: Any) -> dict[Any, Any]:
    return {"active": [], "pending": [p0(p1), p0(p2)], "rejected": []}


def make_bridge_test_registry_service_38(p0: Any) -> dict[Any, Any]:
    return {
        "id": p0,
        "name": "Guerrilla Games",
        "adapter": "greenhouse",
        "slug": "guerrilla-games",
        "registryState": "active",
        "stateChangedAt": "2026-05-01T00:00:00+00:00",
        "stateChangedBy": "test",
    }


def make_bridge_test_registry_service_47(p0: Any) -> dict[Any, Any]:
    return {
        **p0,
        "registryState": "pending",
        "pendingReason": "discovery_candidate",
        "stateChangedAt": "2026-05-02T00:00:00+00:00",
    }


def make_bridge_test_storage_rebuild_33(p0: Any) -> dict[Any, Any]:
    return {
        "id": p0,
        "title": f"Job {p0}",
        "company": "Studio",
        "city": "Amsterdam",
        "country": "Netherlands",
        "workType": "Hybrid",
        "contractType": "Full-time",
        "jobLink": f"https://example.test/jobs/{p0}",
        "source": "Example",
        "sourceJobId": f"job-{p0}",
        "status": "active",
        "firstSeenAt": "2026-05-12T10:00:00Z",
        "lastSeenAt": "2026-05-12T10:00:00Z",
        "sourceBundle": [
            {"sourceName": "Example", "sourceId": "example", "sourceJobId": f"job-{p0}"}
        ],
    }


def make_bridge_test_storage_rebuild_copy_hold_43() -> dict[Any, Any]:
    return {
        "requiredBytes": 1,
        "measuredRequiredBytes": 1,
        "freeBytes": 10 * 1024 * 1024 * 1024,
        "relievedBytes": 0,
        "artifactsRemoved": 0,
        "databaseBytes": 1024,
        "enough": True,
    }


def make_bridge_test_storage_reclaim_344(p0: Any, p1: Any, p2: Any, p3: Any) -> dict[Any, Any]:
    return {
        "verdict": "bloat",
        "ratio": 0.2,
        "reclaimable": 2 * p0,
        "databaseBytes": 10 * p0,
        "freelistBytes": 0,
        "currentGenerationEstimatedBytes": 40 * p1,
        "historicalGenerationEstimatedBytes": 2 * p0,
        "historicalGenerationCount": 2,
        "estimatedReclaimableBytes": 2 * p0,
        "reclaimableBasis": "payload-sample+freelist",
        "candidateGenerationCount": 0,
        "capReached": False,
        "blockers": p2(p3),
        "cooldownRemainingHours": 0.0,
    }


def make_bridge_test_storage_reclaim_auto_arm_75(p0: Any, p1: Any) -> dict[Any, Any]:
    return {
        "status": "complete",
        "mode": "rehearsal",
        "runId": "rehearsal-arm",
        "finishedAt": p0(2),
        "autoArm": p1(),
    }


def make_bridge_test_sync_service_687() -> dict[Any, Any]:
    return {
        "snapshotFormat": "sharded-v3",
        "shardCount": 2,
        "changedShardCount": 1,
        "shardsPushedBytes": 2048,
        "manifestSizeBytes": 512,
        "shardCapBytes": 10 * 1024 * 1024,
        "shardHashes": {"shard-path": "sha"},
    }


def make_bridge_test_task_launch_source_runs_128(p0: Any) -> dict[Any, Any]:
    return {
        "name": f"Studio {p0}",
        "status": "ok",
        "adapter": "static",
        "fetchStrategy": "http",
        "keptCount": p0,
    }
