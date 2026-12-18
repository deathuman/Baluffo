"""Dead listing pages must report one error status in registry and health views."""

from __future__ import annotations

from src.bridge.registry_conflicts_row_source_state import _fetch_report_source_state_row
from src.jobs.adapters.static_listing_flow import _finish_generic_source
from src.jobs.adapters.static_listing_plugin import _record_empty_plugin_result
from src.jobs.adapters.static_listing_state import StaticListingStageState
from src.jobs.common.contracts_source_health import _source_health_row
from src.jobs.state_source_records import derive_source_health_fields
from tests.jobs_static.test_static_zero_kept_guard import _make_static_context


def test_dead_listing_plugin_reports_error_status() -> None:
    ctx = _make_static_context()
    ctx.entry_report["classification"] = "dead_listing_page"
    ctx.entry_report["deadListingPageCount"] = 1

    _record_empty_plugin_result(ctx)

    report = ctx.entry_report
    assert report["status"] == "error"
    assert report["error"] == "dead listing page"
    assert report["classification"] == "dead_listing_page"


def test_dead_listing_generic_flow_reports_error_status() -> None:
    ctx = _make_static_context()
    ctx.entry_report["classification"] = "dead_listing_page"
    ctx.link_rejections["dead_listing_page"] = 2

    _finish_generic_source(ctx, StaticListingStageState())

    report = ctx.entry_report
    assert report["status"] == "error"
    assert report["error"] == "dead listing page"
    assert report["classification"] == "dead_listing_page"


def test_dead_listing_status_matches_registry_and_health() -> None:
    detail = {
        "name": "Beatshapers (GameDevMap)",
        "adapter": "static",
        "status": "error",
        "keptCount": 0,
        "classification": "dead_listing_page",
        "error": "dead listing page",
        "failureBucket": "needs_review",
    }
    health_row = _source_health_row({**detail, "lastStatus": "error"})
    registry_row = _fetch_report_source_state_row(detail, detail, {})
    derived = derive_source_health_fields(
        {
            "lastStatus": "error",
            "lastError": "dead listing page",
            "lastFailureBucket": "needs_review",
            "lastKeptCount": 0,
            "consecutiveFailures": 1,
        }
    )

    assert health_row["status"] == "error"
    assert health_row["health"] == "broken"
    assert health_row["healthReason"] == "dead listing page"
    assert registry_row["lastStatus"] == "error"
    assert registry_row["health"] == "broken"
    assert registry_row["healthReason"] == "dead listing page"
    assert derived["lastStatus"] == "error"
    assert derived["health"] == "broken"
    assert derived["healthReason"] == "dead listing page"


def test_dead_listing_stale_healthy_fields_are_canonicalized_across_views() -> None:
    stale = {
        "name": "Stale Dead Listing",
        "adapter": "static",
        "status": "ok",
        "lastStatus": "ok",
        "keptCount": 0,
        "lastKeptCount": 5,
        "classification": "dead_listing_page",
        "error": "dead listing page",
        "health": "healthy",
        "healthReason": "last fetch kept jobs",
    }
    health_row = _source_health_row(dict(stale))
    registry_row = _fetch_report_source_state_row(dict(stale), dict(stale), {})
    derived = derive_source_health_fields(dict(stale))

    for view in (health_row, registry_row, derived):
        assert view["lastStatus"] == "error"
        assert view["health"] == "broken"
        assert view["healthReason"] == "dead listing page"
        assert view["lastKeptCount"] == 0
    assert health_row["status"] == "error"
    assert registry_row["lastStatus"] == "error"
