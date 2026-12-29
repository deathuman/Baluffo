"""Generated shared fixtures for duplicate inline test literals."""

from __future__ import annotations

from typing import Any


def make_jobs_adapters_parsers_test_location_45(p0: Any) -> tuple[Any, ...]:
    return (p0["expectedCity"], p0["expectedCountry"], p0["expectedWorkType"])


def make_jobs_adapters_plugins_static_test_gamejobs_work_141(p0: Any, p1: Any) -> dict[Any, Any]:
    return {"https://gamejobs.work/jobs.rss": p0, "https://gamejobs.work/": p1}


def make_jobs_static_test_provisional_card_fallback_41(p0: Any) -> dict[Any, Any]:
    return {
        "name": p0,
        "company": p0,
        "studio": "Bandai Namco Studios",
        "pages": ["https://www.bandainamcostudios.com/recruit/career"],
        "id": "static:listing_url:https://www.bandainamcostudios.com/recruit/career",
    }


def make_jobs_static_test_registry_repair_review_62(p0: Any) -> dict[Any, Any]:
    return {
        "id": p0,
        "registryState": "active",
        "listing_url": "https://gone.example/careers",
        "pages": ["https://gone.example/careers"],
    }


def make_jobs_static_test_rendered_cards_extraction_213() -> set[Any]:
    return {"https://www.tetherstudios.com/job/tech", "https://www.tetherstudios.com/job/art"}


def make_jobs_static_test_static_browser_fallback_rules_38() -> tuple[Any, ...]:
    return (
        "Request failed with 500",
        "HTTPError: 502",
        "upstream returned 503",
        "HTTP response 500",
        "upstream: 503",
        "Error 500",
    )


def make_jobs_static_test_static_fetch_fallback_exceptions_39() -> tuple[Any, ...]:
    return ("ssl_certificate_error", False)


def make_jobs_static_test_static_listing_exception_ratchet_29(p0: Any, p1: Any) -> dict[Any, Any]:
    return {"name": p0, "company": p0, "pages": p1}


def make_jobs_static_test_static_pagination_budget_extension_103(
    p0: Any, p1: Any, p2: Any
) -> dict[Any, Any]:
    return {
        p0: p1(1, job_ids=["0001"], extra_pages=[2, 3]),
        f"{p0}?page=2": p2(),
        f"{p0}?page=3": p2(),
        f"{p0}/00001": "<html><body>Engineer 1 detail</body></html>",
    }


def make_jobs_static_test_static_pagination_follow_122(p0: Any) -> list[Any]:
    return [f"{p0}?page=2", f"{p0}?page=3"]


def make_jobs_static_test_static_read_validator_seed_124(p0: Any, p1: Any) -> dict[Any, Any]:
    return {
        "name": p0,
        "studio": p0,
        "company": p0,
        "adapter": "static",
        "pages": p1,
        "id": f"static:listing_url:{p1[0]}",
    }


def make_jobs_static_test_static_read_validator_seed_308(
    p0: Any, p1: Any, p2: Any
) -> dict[Any, Any]:
    return {p0[0]: {"etag": p1, "lastModified": ""}, p0[1]: {"etag": p2, "lastModified": ""}}


def make_jobs_static_test_static_rows_detail_error_accounting_197(p0: Any) -> dict[Any, Any]:
    return {
        "title": f"Senior Game Designer {p0}",
        "jobLink": f"https://mundfish.com/careers/role-{p0}",
        "_locationHint": "Kyiv",
    }


def make_jobs_static_test_static_rows_detail_error_accounting_408() -> list[Any]:
    return [
        ("request deadline exceeded (15s)", "request_cap"),
        ("total batch deadline exceeded (2s)", "batch_deadline"),
    ]


def make_jobs_static_test_static_zero_kept_guard_623() -> tuple[Any, ...]:
    return ("<html><body>careers</body></html>", False)


def make_jobs_test_failure_class_109(p0: Any) -> list[Any]:
    return [{"status": "error", "httpStatus": 404, "error": "HTTP 404"}, *p0]


def make_jobs_test_no_jobs_recheck_33(p0: Any) -> dict[Any, Any]:
    return {"lastStatus": "ok", "lastKeptCount": 0, "nextCheckAt": p0()}


def make_jobs_test_per_board_results_231(p0: Any, p1: Any, p2: Any) -> list[Any]:
    return [
        p0(p1, kept=2),
        {
            **p0(p2, status="excluded", kept=0),
            "error": "circuit_breaker_active",
            "exclusionReason": "cache_circuit_breaker_active",
        },
    ]


def make_jobs_test_pipeline_finalize_retirement_coverage_23(p0: Any) -> dict[Any, Any]:
    return {
        "id": p0,
        "name": "Dead (GameDevMap)",
        "adapter": "static",
        "studio": "Dead",
        "listing_url": "https://dead.example/careers",
        "careersUrl": "https://dead.example/careers",
        "enabledByDefault": True,
        "registryState": "active",
    }


def make_jobs_test_pipeline_finalize_retirement_coverage_38(p0: Any) -> dict[Any, Any]:
    return {
        "name": p0,
        "lastStatus": "error",
        "consecutiveFailures": 7,
        "lastError": "HTTP 404",
        "lastFailureAt": "2026-06-21T09:30:00+00:00",
        "quarantinedUntilAt": "2026-06-28T09:30:00+00:00",
    }


def make_jobs_test_pipeline_finalize_retirement_coverage_47(p0: Any) -> dict[Any, Any]:
    return {
        "name": p0,
        "adapter": "static",
        "status": "error",
        "error": "HTTP 404",
        "keptCount": 0,
        "fetchedCount": 0,
    }


def make_jobs_test_provider_posted_dates_92(p0: Any, p1: Any, p2: Any) -> tuple[Any, ...]:
    return (p0, p1, p2)


def make_jobs_test_provider_reclassification_rules_173(p0: Any) -> dict[Any, Any]:
    return {
        "name": "studio-static",
        "studio": "Studio",
        "adapter": "static",
        "pages": [p0["url"]],
        "enabledByDefault": True,
    }


def make_jobs_test_source_coverage_family_errors_23(p0: Any) -> list[Any]:
    return [p0("bamboohr:good", "Good (bamboohr)"), p0("bamboohr:bad", "Bad (bamboohr)")]


def make_jobs_test_source_coverage_report_190(p0: Any) -> list[Any]:
    return [
        p0("greenhouse:slug:first", "Jobs (Greenhouse)", "first"),
        p0("greenhouse:slug:second", "Jobs (Greenhouse)", "second"),
    ]


def make_packaged_desktop_test_rehearsal_browser_job_33(p0: Any) -> tuple[Any, ...]:
    return (
        {"browserName": "chrome", "browserPath": "C:/Chrome/chrome.exe"},
        {p0.desktop_app_mod.PREFERRED_BROWSER_PATH_ENV: "C:/Chrome/chrome.exe"},
    )


def make_packaged_desktop_test_rehearsal_completion_315(
    p0: Any, p1: Any, p2: Any, p3: Any
) -> list[Any]:
    return ["--exe-path", p0(p1), "--report-path", p0(p2), "--artifacts-dir", p0(p3)]


def make_packaged_desktop_test_rehearsal_orphan_reclaim_41(
    p0: Any, p1: Any, p2: Any, p3: Any, p4: Any, p5: Any
) -> list[Any]:
    return [(p0, p1, p2), (p3, p4, p5)]


def make_packaged_desktop_test_rehearsal_sync_37(p0: Any) -> dict[Any, Any]:
    return {
        "schemaVersion": p0.SYNC_SCHEMA_VERSION,
        "generatedAt": "2026-04-19T12:00:00+00:00",
        "source": {"name": "packaged_sync_rehearsal"},
        "active": [],
        "pending": [],
        "rejected": [],
    }


def make_packaged_desktop_test_runtime_probe_classification_24(
    p0: Any, p1: Any, p2: Any, p3: Any
) -> list[Any]:
    return [
        "--exe-path",
        p0(p1),
        "--report-path",
        p0(p2),
        "--artifacts-dir",
        p0(p3),
        "--startup-probe",
        "--profile-only",
    ]


def make_packaged_desktop_test_runtime_reports_226(p0: Any) -> dict[Any, Any]:
    return {"health": {"ok": True}, "session": {"ok": True, "user": None}, "startupMetrics": p0}


def make_packaged_desktop_test_runtime_reports_449(p0: Any) -> dict[Any, Any]:
    return {"health": {"ok": True}, "session": {"ok": True}, "startupMetrics": p0}


def make_packaged_desktop_test_startup_jobs_report_gate_check_168(p0: Any) -> dict[Any, Any]:
    return {"ok": True, "failure": None, "scenarios": [], "startupMetrics": p0}
