"""Coverage reconciliation and provider sourceId propagation in the fetch report."""

from __future__ import annotations

from typing import Any

from src.bridge.fetch_report_summary import compact_fetch_report_summary_payload
from src.bridge.report_normalizer import normalize_fetch_report_contract
from src.jobs.common.contracts_fetch_report import (
    normalize_fetch_report_payload,
    normalize_source_coverage_payload,
)
from src.jobs.reporting_summary import build_source_coverage


def _static_row(source_id: str, url: str, name: str) -> dict[str, Any]:
    return {
        "id": source_id,
        "name": name,
        "adapter": "static",
        "studio": name.split(" (")[0],
        "listing_url": url,
        "careersUrl": url,
        "enabledByDefault": True,
        "registryState": "active",
    }


def _provider_row(source_id: str, name: str, slug: str) -> dict[str, Any]:
    return {
        "id": source_id,
        "name": name,
        "adapter": "greenhouse",
        "studio": name.split(" (")[0],
        "slug": slug,
        "api_url": f"https://boards-api.greenhouse.io/v1/boards/{slug}/jobs?content=true",
        "careersUrl": f"https://boards.greenhouse.io/{slug}",
        "enabledByDefault": True,
        "registryState": "active",
    }


def _coverage_fixture() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    ok_id = "static:listing_url:https://ok.example/careers"
    dead_id = "static:listing_url:https://dead.example/careers"
    empty_id = "static:listing_url:https://empty.example/careers"
    dup1_id = "static:listing_url:https://dup.example/careers"
    dup2_id = "static:listing_url:https://dup.example/careers?ref=copy"
    redundant_static_id = "static:listing_url:https://bandainamcoent.com/careers"
    active = [
        _static_row(ok_id, "https://ok.example/careers", "OK (GameDevMap)"),
        _static_row(dead_id, "https://dead.example/careers", "Dead (GameDevMap)"),
        _static_row(empty_id, "https://empty.example/careers", "Empty (GameDevMap)"),
        _static_row(dup1_id, "https://dup.example/careers", "Dup One (GameDevMap)"),
        _static_row(dup2_id, "https://dup.example/careers?ref=copy", "Dup Two (GameDevMap)"),
        _static_row(
            redundant_static_id,
            "https://bandainamcoent.com/careers",
            "Bandai Namco (GameDevMap)",
        ),
        _provider_row(
            "greenhouse:slug:bandainamco",
            "Bandai Namco (Greenhouse)",
            "bandainamco",
        ),
        _provider_row("greenhouse:slug:good", "Good (Greenhouse)", "good"),
        _provider_row("greenhouse:slug:bad", "Bad (Greenhouse)", "bad"),
        _provider_row("greenhouse:slug:fresh", "Fresh (Greenhouse)", "fresh"),
        _provider_row(
            "greenhouse:slug:examplestudio",
            "Example Studio GmbH (Greenhouse)",
            "examplestudio",
        ),
    ]
    report_rows: list[dict[str, Any]] = [
        {
            "name": f"static_source::{ok_id}",
            "adapter": "static",
            "status": "ok",
            "fetchedCount": 2,
            "keptCount": 1,
        },
        {
            "name": f"static_source::{dead_id}",
            "adapter": "static",
            "status": "excluded",
            "exclusionReason": "circuit_breaker_active_until:2026-12-19T00:00:00+00:00",
        },
        {
            "name": f"static_source::{empty_id}",
            "adapter": "static",
            "status": "excluded",
            "exclusionReason": "cache_static_empty_fresh",
            "cacheDecisionReason": "static_empty_fresh",
        },
        {
            "name": f"static_source::{dup1_id}",
            "adapter": "static",
            "status": "ok",
            "fetchedCount": 1,
        },
        {
            "name": "greenhouse_boards",
            "adapter": "greenhouse",
            "status": "ok",
            "details": [
                {
                    "name": "Bandai Namco (Greenhouse)",
                    "sourceId": "greenhouse:slug:bandainamco",
                    "status": "ok",
                    "fetchedCount": 3,
                },
                {
                    "name": "Good (Greenhouse)",
                    "sourceId": "greenhouse:slug:good",
                    "status": "ok",
                    "fetchedCount": 1,
                },
                {
                    "name": "Bad (Greenhouse)",
                    "sourceId": "greenhouse:slug:bad",
                    "status": "error",
                    "error": "HTTP 500",
                },
                {
                    "name": "Fresh (Greenhouse)",
                    "sourceId": "greenhouse:slug:fresh",
                    "status": "excluded",
                    "error": "within_freshness_window",
                },
            ],
        },
    ]
    return active, report_rows


def test_coverage_reconciles_active_rows_with_grouped_skip_reasons() -> None:
    active, report_rows = _coverage_fixture()
    coverage = build_source_coverage(active, report_rows)
    assert coverage["scope"] == "active_registry_read_view"
    assert coverage["activeSourceCount"] == 11
    assert coverage["fetchedOk"] == 4
    assert coverage["failed"] == 1
    assert coverage["skippedByPolicy"] == 3
    assert coverage["preFiltered"] == 3
    assert coverage["accountedSourceCount"] == 11
    assert coverage["reconciled"] is True
    assert coverage["skipReasons"] == {
        "circuit_breaker": 1,
        "provider_freshness": 1,
        "static_empty_fresh": 1,
    }
    assert coverage["preFilterReasons"] == {
        "duplicate_url": 1,
        "placeholder": 1,
        "redundant_static_if_provider": 1,
    }
    assert coverage["byAdapter"]["static"] == {
        "active": 6,
        "fetchedOk": 2,
        "failed": 0,
        "skippedByPolicy": 2,
        "preFiltered": 2,
    }
    assert coverage["byAdapter"]["greenhouse"] == {
        "active": 5,
        "fetchedOk": 2,
        "failed": 1,
        "skippedByPolicy": 1,
        "preFiltered": 1,
    }
    assert "unaccountedSourceIds" not in coverage


def test_coverage_falls_back_to_unique_detail_names_when_source_id_is_missing() -> None:
    active, report_rows = _coverage_fixture()
    for row in report_rows:
        for detail in row.get("details") or []:
            detail.pop("sourceId", None)
    coverage = build_source_coverage(active, report_rows)
    assert coverage["activeSourceCount"] == 11
    assert coverage["fetchedOk"] == 4
    assert coverage["failed"] == 1
    assert coverage["skippedByPolicy"] == 3
    assert coverage["preFiltered"] == 3
    assert coverage["reconciled"] is True


def test_coverage_matches_duplicate_provider_names_by_source_id() -> None:
    active = [
        _provider_row("greenhouse:slug:first", "Jobs (Greenhouse)", "first"),
        _provider_row("greenhouse:slug:second", "Jobs (Greenhouse)", "second"),
    ]
    report_rows = [
        {
            "name": "greenhouse_boards",
            "adapter": "greenhouse",
            "status": "ok",
            "details": [
                {
                    "name": "Jobs (Greenhouse)",
                    "sourceId": "greenhouse:slug:first",
                    "status": "error",
                    "error": "HTTP 500",
                },
                {
                    "name": "Jobs (Greenhouse)",
                    "sourceId": "greenhouse:slug:second",
                    "status": "ok",
                    "fetchedCount": 2,
                },
            ],
        }
    ]
    coverage = build_source_coverage(active, report_rows)
    assert coverage["activeSourceCount"] == 2
    assert coverage["fetchedOk"] == 1
    assert coverage["failed"] == 1
    assert coverage["reconciled"] is True


def test_static_top_level_outcome_wins_over_a_fallback_lane_detail() -> None:
    dead_id = "static:listing_url:https://ok.example/careers"
    active = [_static_row(dead_id, "https://ok.example/careers", "OK (GameDevMap)")]
    report_rows: list[dict[str, Any]] = [
        {
            "name": "scrapy_static_sources",
            "adapter": "scrapy_static",
            "status": "error",
            "details": [
                {
                    "name": "OK (GameDevMap)",
                    "sourceId": dead_id,
                    "status": "error",
                    "error": "crawl failed",
                }
            ],
        },
        {
            "name": f"static_source::{dead_id}",
            "adapter": "static",
            "status": "ok",
            "fetchedCount": 2,
            "keptCount": 1,
        },
    ]
    coverage = build_source_coverage(active, report_rows)
    assert coverage["fetchedOk"] == 1
    assert coverage["failed"] == 0
    assert coverage["reconciled"] is True


def test_coverage_does_not_guess_an_ambiguous_detail_name() -> None:
    active = [
        _provider_row("greenhouse:slug:first", "Jobs (Greenhouse)", "first"),
        _provider_row("greenhouse:slug:second", "Jobs (Greenhouse)", "second"),
    ]
    report_rows = [
        {
            "name": "greenhouse_boards",
            "adapter": "greenhouse",
            "status": "ok",
            "details": [{"name": "Jobs (Greenhouse)", "status": "ok", "fetchedCount": 2}],
        }
    ]
    coverage = build_source_coverage(active, report_rows)
    assert coverage["fetchedOk"] == 0
    assert coverage["preFiltered"] == 2
    assert coverage["reconciled"] is True


def test_coverage_normalization_preserves_a_registry_read_error() -> None:
    coverage = normalize_source_coverage_payload(
        {
            "scope": "active_registry_read_view",
            "activeSourceCount": 0,
            "accountedSourceCount": 0,
            "reconciled": False,
            "error": "registry read failed",
        }
    )
    assert coverage["reconciled"] is False
    assert coverage["error"] == "registry read failed"


def test_report_normalizers_preserve_coverage_and_retirement_fields() -> None:
    active, report_rows = _coverage_fixture()
    coverage = build_source_coverage(active, report_rows)
    retirement = {
        "requested": 1,
        "retired": 1,
        "before": {"activeSourceCount": 11},
        "after": {"activeSourceCount": 10},
        "retiredSourceIds": ["static:listing_url:https://dead.example/careers"],
    }
    payload: dict[str, Any] = {
        "schemaVersion": 2,
        "status": "completed",
        "runId": "fetch_coverage_test",
        "startedAt": "2026-12-15T20:00:00+00:00",
        "finishedAt": "2026-12-15T20:10:00+00:00",
        "summary": {
            "successfulSources": 2,
            "failedSources": 1,
            "excludedSources": 1,
            "coverageScope": coverage["scope"],
            "coverageActiveSourceCount": coverage["activeSourceCount"],
            "coverageFetchedOk": coverage["fetchedOk"],
            "coverageFailed": coverage["failed"],
            "coverageSkippedByPolicy": coverage["skippedByPolicy"],
            "coveragePreFiltered": coverage["preFiltered"],
            "coverageReconciled": coverage["reconciled"],
            "coverageSkipReasons": coverage["skipReasons"],
            "coveragePreFilterReasons": coverage["preFilterReasons"],
        },
        "sources": report_rows,
        "sourceCoverage": coverage,
        "registryRetirement": retirement,
    }
    normalized = normalize_fetch_report_payload(payload)
    assert normalized["sourceCoverage"]["activeSourceCount"] == 11
    assert normalized["sourceCoverage"]["skipReasons"] == coverage["skipReasons"]
    assert normalized["registryRetirement"]["retiredSourceIds"] == retirement["retiredSourceIds"]
    assert normalized["summary"]["successfulSources"] == 3
    assert normalized["summary"]["failedSources"] == 0
    assert normalized["summary"]["excludedSources"] == 2
    assert normalized["summary"]["coverageActiveSourceCount"] == 11
    assert normalized["sources"][0]["name"].startswith("static_source::")

    bridge_normalized = normalize_fetch_report_contract(normalized)
    assert bridge_normalized["sourceCoverage"]["reconciled"] is True
    assert bridge_normalized["registryRetirement"]["retired"] == 1
    assert bridge_normalized["summary"]["successfulSources"] == 3

    sidecar = compact_fetch_report_summary_payload(bridge_normalized)
    assert sidecar["sourceCoverage"]["activeSourceCount"] == 11
    assert sidecar["registryRetirement"]["retired"] == 1
    assert sidecar["summary"]["coverageActiveSourceCount"] == 11
    assert sidecar["summary"]["coverageSkipReasons"] == coverage["skipReasons"]
