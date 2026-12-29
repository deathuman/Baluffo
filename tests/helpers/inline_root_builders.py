"""Generated shared fixtures for duplicate inline test literals."""

from __future__ import annotations

from typing import Any


def make_desktop_app_test_browser_instance_conflicts_196(p0: Any, p1: Any) -> dict[Any, Any]:
    return {
        "pid": 999,
        "createdAt": "2026-03-12T14:00:00+00:00",
        "launcherToken": "abc",
        "exePath": "C:/stale/Baluffo.exe",
        "sessionRoot": p0(p1),
        "state": "launching",
    }


def make_desktop_app_test_completion_attention_session_state_64(p0: Any) -> dict[Any, Any]:
    return {
        "mode": "chromium-app",
        "browserName": "msedge",
        "browserPath": "C:/Edge/msedge.exe",
        "browserPid": 303,
        "process": p0,
        "windowPid": 303,
        "windowHwnd": 1001,
        "windowTitle": "Baluffo",
    }


def make_desktop_app_test_config_and_ports_519(p0: Any, p1: Any, p2: Any) -> dict[Any, Any]:
    return {"LOCALAPPDATA": p0(p1), "USERNAME": "tester", "XDG_DATA_HOME": p0(p2)}


def make_desktop_app_test_linux_proc_port_detection_235(p0: Any, p1: Any) -> list[Any]:
    return [p0(p1("0100007F:1F90", "0A", 63684)), p0(p1("0100007F:2328", "0A", 77777))]


def make_helpers_discovery_runtime_88() -> tuple[Any, ...]:
    return (
        ("sheetDirectory", "sheet-directory-discovery-audit.json"),
        ("webSearch", "web-search-discovery-audit.json"),
        ("gamesmap", "gamesmap-discovery-audit.json"),
        ("gameprog", "gameprog-discovery-audit.json"),
    )


def make_helpers_git_data_sync_module_167(
    p0: Any, p1: Any, p2: Any, p3: Any, p4: Any
) -> dict[Any, Any]:
    return {"sha": p0, "tree": p1, "parents": p2, "message": p3(p4)}


def make_helpers_git_data_sync_module_89(p0: Any, p1: Any, p2: Any, p3: Any) -> dict[Any, Any]:
    return {
        "path": p0,
        "mode": "100644",
        "type": "blob",
        "sha": p1,
        "size": p2(p3.blobs.get(p1, b"")),
    }


def make_helpers_handoff_files_26(p0: Any, p1: Any, p2: Any, p3: Any) -> dict[Any, Any]:
    return {"launcherPid": p0(p1), "launcherToken": p2(p3)}


def make_helpers_job_fixtures_52(p0: Any, p1: Any, p2: Any, p3: Any, p4: Any) -> dict[Any, Any]:
    return {"adapter": p0, "studio": p1, "providerUrl": p2, "details": p3, "partialErrors": p4}


def make_helpers_startup_retirement_43(p0: Any, p1: Any, p2: Any, p3: Any) -> dict[Any, Any]:
    return {
        "id": p0,
        "name": p1,
        "adapter": p2,
        "studio": p1.split(" (")[0],
        "slug": p3,
        "api_url": f"https://boards-api.greenhouse.io/v1/boards/{p3}/jobs?content=true",
        "careersUrl": f"https://boards.greenhouse.io/{p3}",
        "enabledByDefault": True,
        "registryState": "active",
    }


def make_test_ai_env_check_memory_vault_46() -> dict[Any, Any]:
    return {
        ("rev-parse", "--is-inside-work-tree"): "true\n",
        ("status", "--porcelain"): "",
        ("rev-list", "--count", "origin/main..HEAD"): "0\n",
    }


def make_test_build_ship_bundle_213(p0: Any, p1: Any) -> dict[Any, Any]:
    return {
        "BALUFFO_SYNC_BUILD_APP_ID": "123456",
        "BALUFFO_SYNC_BUILD_INSTALLATION_ID": "999999",
        "BALUFFO_SYNC_BUILD_REPO": "owner/repo",
        "BALUFFO_SYNC_BUILD_PRIVATE_KEY_PATH": p0(p1),
    }


def make_test_checkpoint_tags_63(p0: Any, p1: Any) -> dict[Any, Any]:
    return {"last-known-good": p0, "rollback-2026-11-25": p1, "rollback-2026-11-30": p0}


def make_test_checkpoint_tags_76(p0: Any) -> dict[Any, Any]:
    return {"last-known-good": p0, "rollback-2026-11-30": p0}


def make_test_container_version_gate_commit_time_93() -> tuple[Any, ...]:
    return (
        "check_ship_bundle_embedded_version",
        "check_portable_zip_embedded_version",
        "check_desktop_update_manifest_version",
    )


def make_test_desktop_update_appimage_install_149(p0: Any, p1: Any) -> list[Any]:
    return [p0.name, p1.name]


def make_test_desktop_update_artifact_digest_176(p0: Any, p1: Any) -> dict[Any, Any]:
    return {
        "version": "0.3.022",
        "portable_artifact": {
            "url": "https://example.com/releases/baluffo-portable-0.3.022.zip",
            "sha256": p0.sha256(p1).hexdigest(),
        },
    }


def make_test_desktop_update_download_22(p0: Any, p1: Any, p2: Any) -> dict[Any, Any]:
    return {
        "schema_version": 2,
        "key_id": "desktop-ed25519-test",
        "channel": "stable",
        "version": "1.5.0",
        "published_at": "2026-04-15T12:00:00Z",
        "release_notes_url": "https://example.com/release",
        "min_desktop_updater_version": "2.0.0",
        "min_supported_current_version": "0.1.0",
        "data_schema_version": "2",
        "rollback_allowed": True,
        "portable_artifact": {
            "url": "https://example.com/baluffo-portable-1.5.0.zip",
            "sha256": p0.compute_sha256(p1),
            "size_bytes": p2(p1.stat().st_size),
        },
        "migration_plan": [],
        "signature": "ignored-for-test",
    }


def make_test_desktop_update_download_exception_ratchet_17() -> dict[Any, Any]:
    return {
        "version": "1.4.0",
        "portable_artifact": {
            "url": "https://example.com/baluffo-portable-1.4.0.zip",
            "sha256": "a" * 64,
            "size_bytes": 123,
        },
    }


def make_test_desktop_update_install_40(p0: Any, p1: Any, p2: Any) -> dict[Any, Any]:
    return {
        **p0.default_status_payload(current_version="0.1.0"),
        "availability": "available",
        "updateAvailable": True,
        "downloadState": "downloaded",
        "downloadedZipPath": p1(p2),
    }


def make_test_desktop_update_manifest_status_42(p0: Any) -> dict[Any, Any]:
    return {
        "version": "0.1.31",
        "channel": p0.DESKTOP_UPDATE_CHANNEL,
        "min_desktop_updater_version": "1.0.0",
        "min_supported_current_version": "0.1.0",
    }


def make_test_desktop_update_manifest_status_9(p0: Any) -> dict[Any, Any]:
    return {
        "version": "0.1.3",
        "channel": p0.DESKTOP_UPDATE_CHANNEL,
        "min_desktop_updater_version": "1.0.0",
        "min_supported_current_version": "0.1.0",
    }


def make_test_desktop_update_state_handoff_136(p0: Any) -> dict[Any, Any]:
    return {
        "current_version": "0.1.0",
        "previous_version": "",
        "last_update_status": "ready",
        "last_error_code": "",
        "updated_at": p0.iso_now(),
    }


def make_test_desktop_update_status_payload_45(p0: Any, p1: Any, p2: Any) -> dict[Any, Any]:
    return {
        **p0.default_status_payload(current_version="0.1.0"),
        "installState": "failed",
        "installStage": "rollback_failed",
        "lastError": "install_restore_failed: install is locked",
        "rollbackPath": p1(p2.rollback_root / "1.4.0-20260414-120000"),
        "rollbackVerified": False,
    }


def make_test_desktop_updater_248(p0: Any, p1: Any, p2: Any, p3: Any) -> dict[Any, Any]:
    return {
        **p0.default_status_payload(current_version="0.1.0"),
        "installState": "verifying",
        "installStage": "verifying",
        "downloadState": "downloaded",
        "downloadedZipPath": p1(p2),
        "rollbackPath": p1(p3),
        "targetVersion": "1.4.0",
    }


def make_test_fetch_failure_retirement_single_failure_9(p0: Any, p1: Any) -> dict[Any, Any]:
    return {
        "id": f"static:listing_url:{p0}",
        "name": p1,
        "adapter": "static",
        "studio": p1,
        "listing_url": p0,
        "careersUrl": p0,
        "enabledByDefault": True,
        "registryState": "active",
        "hiddenFromDefault": False,
    }


def make_test_health_84(p0: Any) -> dict[Any, Any]:
    return {"quarantinedUntilAt": p0.QUARANTINED_UNTIL, "consecutiveFailures": 3}


def make_test_job_availability_identity_212(p0: Any) -> dict[Any, Any]:
    return {
        "title": f"Role {p0}",
        "company": "Synthetic Studio",
        "source": "synthetic",
        "sourceJobId": f"job-{p0}",
        "jobLink": f"https://jobs.example/opening/{p0}",
    }


def make_test_job_availability_identity_residual_19(p0: Any, p1: Any) -> dict[Any, Any]:
    return {
        "title": "Technical Artist",
        "company": "Studio",
        "jobLink": p0,
        "source": "google_sheets",
        "sourceJobId": "sheet-298",
        "availabilityId": p1,
    }


def make_test_jobs_dedup_evidence_google_sheets_23(p0: Any) -> list[Any]:
    return [
        p0("sheet-row-1", "https://studio.example/jobs/1"),
        p0("sheet-row-2", "https://studio.example/jobs/2"),
    ]


def make_test_jobs_dedup_posting_evidence_targeting_26(p0: Any, p1: Any, p2: Any) -> dict[Any, Any]:
    return {
        "source": "smartrecruiters_sources",
        "sourceJobId": p0,
        "jobLink": p1,
        "postedAt": p2,
        "adapter": "smartrecruiters",
    }


def make_test_jobs_dedup_smartrecruiters_same_body_gate_109(p0: Any) -> dict[Any, Any]:
    return {
        "title": "Senior Technical Animator",
        "company": "People can Fly Studio",
        "source": "smartrecruiters_sources",
        "sourceJobId": "smartrecruiters:PeopleCanFly:744000168566939",
        "jobLink": p0,
        "sourceBundle": [
            {
                "source": "smartrecruiters_sources",
                "sourceJobId": "smartrecruiters:PeopleCanFly:744000168566939",
                "jobLink": p0,
                "adapter": "smartrecruiters",
                "bodyHash": "6425857643b0",
            }
        ],
    }


def make_test_jobs_dynamic_static_suppression_117(p0: Any) -> list[Any]:
    return ["greenhouse_boards", p0]


def make_test_jobs_dynamic_static_suppression_132(p0: Any) -> dict[Any, Any]:
    return {
        "id": p0,
        "adapter": "static",
        "name": "Static Studio",
        "pages": ["https://studio.example/jobs"],
    }


def make_test_jobs_dynamic_static_suppression_149(p0: Any, p1: Any) -> list[Any]:
    return [p0, p1]


def make_test_jobs_dynamic_static_suppression_20(p0: Any) -> dict[Any, Any]:
    return {
        "lastAdapter": "greenhouse",
        "providerCoverageStatus": "validated_provider",
        "providerCoverageConsecutiveSuccesses": 2,
        "providerCoverageLatestKeptCount": 3,
        "migrationSourceIdentity": p0,
    }
