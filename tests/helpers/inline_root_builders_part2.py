"""Generated shared fixtures for duplicate inline test literals."""

from __future__ import annotations

from typing import Any


def make_test_jobs_dynamic_static_suppression_231(p0: Any, p1: Any, p2: Any) -> list[Any]:
    return [("greenhouse_boards", p0), (p1, p2)]


def make_test_jobs_dynamic_static_suppression_78(p0: Any, p1: Any, p2: Any) -> list[Any]:
    return [("greenhouse_boards", p0), (p1, p2)]


def make_test_jobs_fetcher_google_sheets_category_links_113(p0: Any) -> dict[Any, Any]:
    return {
        "sourceJobId": "sheet-1",
        "title": "Influencer-marketing",
        "company": "Example Games",
        "city": "Remote",
        "country": "Unknown",
        "workType": "Remote",
        "contractType": "Full-time",
        "jobLink": p0,
        "sector": "Game",
    }


def make_test_jobs_fetcher_google_sheets_category_links_174(p0: Any) -> dict[Any, Any]:
    return {"id": 12345, "title": "Influencer Manager", "absolute_url": p0}


def make_test_jobs_fetcher_google_sheets_category_links_193(p0: Any) -> dict[Any, Any]:
    return {
        "sourceJobId": "sheet-1",
        "title": "Influencer-marketing",
        "company": "Example Games",
        "jobLink": p0,
        "sector": "Game",
    }


def make_test_jobs_fetcher_pipeline_social_incremental_220() -> tuple[Any, ...]:
    return (
        [
            {
                "title": "Technical Artist",
                "company": "Nebula Games",
                "jobLink": "https://jobs.nebula.dev/ta",
                "sourceJobId": "reddit:gamedev:abc123",
                "source": "social_reddit",
            }
        ],
        0,
    )


def make_test_jobs_fetcher_pipeline_social_incremental_75(p0: Any, p1: Any) -> dict[Any, Any]:
    return {
        "lastAdapter": "social",
        "lastStatus": "ok",
        "lastSuccessAt": (p0 - p1.timedelta(minutes=5)).isoformat(),
        "lastKeptCount": 2,
        "nextEligibleCheckAt": (p0 + p1.timedelta(minutes=20)).isoformat(),
        "cacheDecision": "skip_fresh",
        "cacheDecisionReason": "within_freshness_window",
    }


def make_test_jobs_redundant_static_proposals_240(
    p0: Any, p1: Any, p2: Any, p3: Any
) -> dict[Any, Any]:
    return {
        "schemaVersion": p0.SCHEMA_VERSION,
        "sources": {
            p1: {
                "lastAdapter": "greenhouse",
                "providerCoverageStatus": "validated_provider",
                "providerCoverageConsecutiveSuccesses": 2,
                "providerCoverageLatestKeptCount": 3,
                "migrationSourceIdentity": p2,
            },
            p3: {"lastKeptCount": 2},
        },
    }


def make_test_jobs_redundant_static_proposals_258(p0: Any, p1: Any, p2: Any) -> list[Any]:
    return [("greenhouse_boards", p0), (p1, p2)]


def make_test_jobs_row_copy_on_write_37() -> dict[Any, Any]:
    return {
        "id": "row-1",
        "title": "Senior ゲーム Engineer",
        "company": "Studio Ltd.",
        "city": "東京",
        "country": "Japan",
        "jobLink": "https://example.com/jobs/row-1",
        "description": "A description long enough to be worth copying: " + "x" * 500,
        "source": "static_source::demo",
        "sourceJobId": "demo-1",
        "availabilityId": "avail-1",
        "availabilityEvidence": {"checked": ["2026-10-10"], "code": 200},
        "sourceBundle": [{"source": "static_source::demo", "url": "https://example.com/a"}],
        "locations": [{"city": "東京", "country": "Japan"}],
    }


def make_test_jobs_smartrecruiters_live_base_130(p0: Any) -> dict[Any, Any]:
    return {
        "title": "Senior Technical Animator",
        "company": "People can Fly Studio",
        "city": "Montréal",
        "country": "CA",
        "workType": "Remote",
        "contractType": "Full-time",
        "jobLink": p0,
        "sector": "Game",
        "profession": "technical-animator",
        "sourceJobId": "smartrecruiters:PeopleCanFly:744000149558319",
        "postedAt": "2026-09-15T10:02:22.685Z",
        "active": True,
    }


def make_test_jobs_source_policy_review_state_154(p0: Any, p1: Any) -> dict[Any, Any]:
    return {"action": "force_pause", "staticSourceId": p0, "providerSourceId": p1}


def make_test_jobs_source_policy_review_state_166(p0: Any, p1: Any) -> dict[Any, Any]:
    return {"action": "clear_override", "staticSourceId": p0, "providerSourceId": p1}


def make_test_local_data_store_157(p0: Any) -> dict[Any, Any]:
    return {
        "savedJobs": 2,
        "customJobs": 1,
        "historyEvents": p0,
        "attachments": 2,
        "sourcePolicyReviewPairs": 0,
        "sourcePolicyRecommendationPairs": 0,
    }


def make_test_no_openings_evidence_12() -> tuple[Any, ...]:
    return (False, "no_openings")


def make_test_pipeline_execution_contract_wiring_113() -> tuple[Any, ...]:
    return (200, {"started": True, "startedAt": "2026-03-22T12:00:00Z"})


def make_test_pipeline_execution_report_wait_185(p0: Any, p1: Any) -> dict[Any, Any]:
    return {"active": True, "phaseKey": "executing_sources", "counts": {"completedTasks": p0(p1)}}


def make_test_pipeline_execution_worker_lifecycle_47(p0: Any, p1: Any, p2: Any) -> dict[Any, Any]:
    return {
        **p0,
        "taskProgress": {
            "active": True,
            "phaseKey": "executing_sources",
            "counts": {"completedTasks": p1(p2)},
        },
    }


def make_test_pipeline_execution_worker_lifecycle_96() -> tuple[Any, ...]:
    return (200, {"started": True, "runId": "discovery_1", "startedAt": "2026-03-22T12:00:00Z"})


def make_test_pipeline_runtime_active_fetch_pressure_281(p0: Any, p1: Any) -> dict[Any, Any]:
    return {
        "id": f"source_{p0}",
        "name": f"Studio {p0}",
        "status": "ok",
        "startedAt": "2026-04-19T00:00:00Z",
        "finishedAt": "2026-04-19T00:01:00Z",
        "heartbeatAt": "2026-04-19T00:01:00Z",
        "durationMs": 60000,
        "error": "",
        "_startedMonotonic": p1,
    }


def make_test_provider_board_retirement_192(p0: Any) -> dict[Any, Any]:
    return {"output_dir": p0, "pending_registry_path": p0 / "source-registry-pending.json"}


def make_test_repo_health_split_fidelity_346(p0: Any, p1: Any, p2: Any) -> list[Any]:
    return ["verify_split_fidelity.py", "original.py", "--snapshot", p0(p1), "--leaves", p0(p2)]


def make_test_runtime_launcher_829(p0: Any, p1: Any) -> dict[Any, Any]:
    return {"BALUFFO_STARTUP_PROBE": "1", "BALUFFO_DATA_DIR": p0(p1)}


def make_test_runtime_launcher_jobs_row_quarantine_203(p0: Any) -> tuple[Any, ...]:
    return (p0 / "jobs-unified.json", p0 / "jobs-unified-light.json", p0 / "jobs-unified.csv")


def make_test_runtime_launcher_jobs_row_quarantine_293(p0: Any) -> tuple[Any, ...]:
    return (p0 / "jobs-unified.json", p0 / "jobs-unified-light.json", p0 / "jobs-unified.csv")


def make_test_ship_update_manager_126(p0: Any) -> dict[Any, Any]:
    return {
        "current_version": "9.9.9",
        "previous_version": "8.8.8",
        "last_update_status": "ready",
        "last_error_code": "",
        "updated_at": p0.iso_now(),
    }


def make_test_source_registry_duplicate_url_guardrail_57(p0: Any) -> list[Any]:
    return [
        p0("static:listing_url:https://a4vr.com/jobs", "https://a4vr.com/jobs"),
        p0("static:listing_url:https://www.a4vr.com/jobs/", "https://www.a4vr.com/jobs/"),
    ]


def make_test_source_sync_308(p0: Any) -> dict[Any, Any]:
    return {
        "keyDerivation": p0.KEY_DERIVATION_MACHINE,
        "keySalt": p0._base64url_encode(b"unit-test-salt-999"),
        "privateKeyPemEnc": "ciphertext",
        "privateKeyPem": "",
    }


def make_test_source_sync_438(p0: Any, p1: Any) -> list[Any]:
    return [
        p0(201, {"token": "inst_token", "expires_at": "2099-03-10T10:00:00Z"}),
        p0(200, {"sha": "abc123", "content": p1}),
    ]


def make_test_source_sync_616(p0: Any, p1: Any) -> list[Any]:
    return [
        p0(201, {"token": "inst_token", "expires_at": "2099-03-10T10:00:00Z"}),
        p1(
            url="https://api.github.com/repos/owner/repo/contents/baluffo/source-sync/manifest.json?ref=main",
            code=404,
            msg="Not Found",
            hdrs={},
            fp=None,
        ),
        p1(
            url="https://api.github.com/repos/owner/repo/contents/baluffo/source-sync.json?ref=main",
            code=404,
            msg="Not Found",
            hdrs={},
            fp=None,
        ),
    ]


def make_test_source_sync_681(p0: Any, p1: Any, p2: Any) -> list[Any]:
    return [
        p0(201, {"token": "inst_token", "expires_at": "2099-03-10T10:00:00Z"}),
        p1(
            url="https://api.github.com/repos/owner/repo/contents/baluffo/source-sync/manifest.json?ref=main",
            code=404,
            msg="Not Found",
            hdrs={},
            fp=None,
        ),
        p0(200, {"sha": "s1", "content": p2}),
    ]


def make_test_source_sync_push_churn_170(p0: Any, p1: Any, p2: Any) -> list[Any]:
    return [
        p0(201, {"token": "inst_token", "expires_at": "2099-03-10T10:00:00Z"}),
        p1(
            url="https://api.github.com/repos/owner/repo/contents/baluffo/source-sync/manifest.json?ref=main",
            code=404,
            msg="Not Found",
            hdrs={},
            fp=None,
        ),
        p0(200, {"sha": "s1", "content": p2}),
        p1(
            url="https://api.github.com/repos/owner/repo/contents/baluffo/source-sync/manifest.json?ref=main",
            code=404,
            msg="Not Found",
            hdrs={},
            fp=None,
        ),
        p0(200, {"sha": "s1", "content": p2}),
    ]


def make_test_source_sync_sharded_push_72(p0: Any) -> dict[Any, Any]:
    return {
        "schemaVersion": 2,
        "generatedAt": "2026-05-12T10:00:00+00:00",
        "source": {"name": "admin_bridge"},
        "active": p0,
        "pending": [],
    }


def make_test_source_sync_sharded_push_source_row(p0: Any) -> dict[Any, Any]:
    return {
        "id": f"static:listing_url:https://studio-{p0}.example/jobs",
        "adapter": "static",
        "listing_url": f"https://studio-{p0}.example/jobs",
        "name": f"Studio {p0}",
    }
