"""Generated shared fixtures for duplicate inline test literals."""

from __future__ import annotations

from typing import Any


def make_source_discovery__helpers_111(p0: Any, p1: Any) -> dict[Any, Any]:
    return {
        "activeAuditPath": p0(p1 / "web-audit.json"),
        "activeAuditTtlMinutes": 0,
        "activeAuditRecoveryEnabled": False,
    }


def make_source_discovery_test_active_audit_runtime_batch_77(
    p0: Any, p1: Any, p2: Any, p3: Any, p4: Any
) -> list[Any]:
    return [*p0, *p1, *p2, *p3, *p4]


def make_source_discovery_test_container_audit_paths_35(p0: Any) -> dict[Any, Any]:
    return {"activeAuditPath": p0, "activeAuditTtlMinutes": 60}


def make_source_discovery_test_directory_adapter_templates_381(p0: Any, p1: Any) -> tuple[Any, ...]:
    return (p0(p1["fetchConcurrency"]), p0(p1["perHostConcurrency"]))


def make_source_discovery_test_directory_audit_report_visibility_346(
    p0: Any, p1: Any, p2: Any
) -> dict[Any, Any]:
    return {
        p0: "x,x,x,x\nx,Studio,Hiring Location,Roles open,Link\nx,Example Studio,Remote,yes,https://boards.greenhouse.io/examplestudio\n",
        p1: p2.dumps({"jobs": [{}, {}]}),
    }


def make_source_discovery_test_directory_audit_report_visibility_40(
    p0: Any, p1: Any
) -> dict[Any, Any]:
    return {
        "enabled": True,
        "activeAuditPath": p0(p1),
        "activeAuditTtlMinutes": 60,
        "teamsUrl": "https://gameprog.it/teams.json",
        "websiteOnlyFallback": False,
        "maxStudios": 1,
    }


def make_source_discovery_test_directory_audit_report_visibility_88(
    p0: Any, p1: Any
) -> dict[Any, Any]:
    return {
        "enabled": True,
        "activeAuditPath": p0(p1),
        "activeAuditTtlMinutes": 60,
        "teamsUrl": "https://gameprog.it/teams.json",
        "maxStudios": 0,
    }


def make_source_discovery_test_directory_page_recovery_81(p0: Any) -> dict[Any, Any]:
    return {
        "adapter": "gameprog",
        "discoveryMethod": "gameprog",
        "name": "Studio",
        "studio": "Studio",
        "url": p0.page_url,
        "sourceDirectoryEntryUrl": p0.page_url,
        "reason": "no_careers_evidence",
        "reasonDetail": "js_shell",
    }


def make_source_discovery_test_gameprog_directory_audit_344(p0: Any, p1: Any) -> dict[Any, Any]:
    return {
        "enabled": True,
        "activeAuditRecoveryEnabled": True,
        "activeAuditPath": p0(p1),
        "activeAuditTtlMinutes": 60,
        "teamsUrl": "https://gameprog.it/teams.json",
        "websiteOnlyFallback": True,
        "maxStudios": 1,
    }


def make_source_discovery_test_gameprog_directory_audit_39(p0: Any, p1: Any) -> dict[Any, Any]:
    return {
        "enabled": True,
        "activeAuditPath": p0(p1),
        "activeAuditTtlMinutes": 60,
        "teamsUrl": "https://gameprog.it/teams.json",
        "websiteOnlyFallback": True,
        "maxStudios": 1,
    }


def make_source_discovery_test_page_fetch_lifecycle_sidecar_504(p0: Any, p1: Any) -> dict[Any, Any]:
    return {"activeAuditPath": p0(p1), "activeAuditTtlMinutes": 60}


def make_source_discovery_test_probe_short_tenant_validation_5() -> tuple[Any, ...]:
    return (True, "")


def make_source_discovery_test_provider_migration_refresh_84(p0: Any) -> tuple[Any, ...]:
    return (
        p0 / "source-discovery-report.json",
        p0 / "source-discovery-candidates.json",
        p0 / "source-registry-pending.json",
    )


def make_source_discovery_test_recovery_url_budget_34(p0: Any, p1: Any) -> dict[Any, Any]:
    return {
        "activeAuditRecoveryEnabled": True,
        "activeAuditRecoveryUrlLimit": 1,
        "activeAuditPath": p0(p1),
        "activeAuditTtlMinutes": 60,
    }


def make_source_discovery_test_recovery_url_budget_48(p0: Any, p1: Any) -> dict[Any, Any]:
    return {
        "activeAuditRecoveryEnabled": True,
        "activeAuditRecoveryUrlLimit": 2,
        "activeAuditPath": p0(p1),
        "activeAuditTtlMinutes": 60,
    }


def make_source_discovery_test_run_discovery_flow_deferrals_363(p0: Any) -> dict[Any, Any]:
    return {**p0, "sheetDirectory": {"sheetId": "sheet_test", "gid": "1"}}


def make_source_discovery_test_run_discovery_flow_deferrals_69() -> tuple[Any, ...]:
    return ([], [], [])


def make_storage_test_baluffo_store_table_sizes_cache_104(p0: Any) -> list[Any]:
    return [
        p0(status="ok", complete=True, captured_at="2026-11-20T10:00:00Z"),
        p0(status="ok", complete=True, captured_at="2026-11-20T10:05:00Z"),
    ]


def make_storage_test_baluffo_store_table_sizes_cache_135(p0: Any) -> list[Any]:
    return [
        p0(status="ok", complete=True, captured_at="2026-11-20T10:00:00Z"),
        p0(status="ok", complete=True, captured_at="2026-11-20T10:05:00Z"),
        p0(status="ok", complete=True, captured_at="2026-11-20T10:10:00Z"),
    ]


def make_storage_test_db_storage_diagnostic_49() -> list[Any]:
    return [
        ("gen-current", "job-a", 0, '{"title":"A"}', "2026-11-09T10:00:00Z"),
        ("gen-current", "job-b", 0, '{"title":"B"}', "2026-11-09T10:01:00Z"),
        ("gen-old", "job-c", 0, '{"title":"C"}', "2026-11-08T10:00:00Z"),
    ]


def make_storage_test_job_runtime_preview_12(p0: Any) -> dict[Any, Any]:
    return {
        "id": p0,
        "title": f"Job {p0}",
        "company": "Studio",
        "city": "Amsterdam",
        "country": "Netherlands",
        "jobLink": f"https://example.test/jobs/{p0}",
        "source": "Example",
        "sourceJobId": f"job-{p0}",
        "status": "active",
        "firstSeenAt": "2026-11-11T10:00:00Z",
        "lastSeenAt": "2026-11-11T10:00:00Z",
        "sourceBundle": [],
    }


def make_tools_test_corpus_birth_verification_327(p0: Any) -> dict[Any, Any]:
    return {
        "eligible": False,
        "accepted": False,
        "blocking": [
            {
                "reason": "redirect_pool",
                "detail": "redirect candidates the record never requested",
                "knob": p0.KNOB_REDIRECT_POOL,
            }
        ],
        "knobs": [p0.KNOB_REDIRECT_POOL],
        "notes": [],
    }


def make_tools_test_coverage_drain_attribution_index_80(p0: Any, p1: Any) -> dict[Any, Any]:
    return {
        "source": "greenhouse_boards",
        "jobLink": p0,
        "sourceBundle": [
            {"adapter": "greenhouse", "jobLink": p0, "source": "greenhouse_boards", "studio": p1}
        ],
    }
