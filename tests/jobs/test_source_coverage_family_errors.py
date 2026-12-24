"""Source coverage labels for errored provider families and per-board details."""

from __future__ import annotations

from typing import Any

from src.jobs.reporting_summary import build_source_coverage


def _bamboohr_row(source_id: str, name: str) -> dict[str, Any]:
    return {
        "id": source_id,
        "name": name,
        "adapter": "bamboohr",
        "studio": name.split(" (")[0],
        "api_url": "https://example.bamboohr.com/careers/list",
        "enabledByDefault": True,
        "registryState": "active",
    }


def test_coverage_counts_unreported_active_provider_rows_failed_when_family_row_errors() -> None:
    active = [
        _bamboohr_row("bamboohr:good", "Good (bamboohr)"),
        _bamboohr_row("bamboohr:bad", "Bad (bamboohr)"),
    ]
    report_rows: list[dict[str, Any]] = [
        {
            "name": "bamboohr_sources",
            "adapter": "bamboohr",
            "status": "error",
            "error": "HTTP 401",
        }
    ]
    coverage = build_source_coverage(active, report_rows)
    assert coverage["fetchedOk"] == 0
    assert coverage["failed"] == 2
    assert coverage["preFiltered"] == 0
    assert coverage["preFilterReasons"] == {}
    assert coverage["byAdapter"]["bamboohr"]["failed"] == 2
    assert coverage["byAdapter"]["bamboohr"]["preFiltered"] == 0
    assert coverage["reconciled"] is True


def test_coverage_counts_each_provider_board_from_family_details() -> None:
    active = [
        _bamboohr_row("bamboohr:good", "Good (bamboohr)"),
        _bamboohr_row("bamboohr:bad", "Bad (bamboohr)"),
    ]
    report_rows: list[dict[str, Any]] = [
        {
            "name": "bamboohr_sources",
            "adapter": "bamboohr",
            "status": "error",
            "error": "bamboohr_sources: HTTP 401",
            "details": [
                {
                    "name": "Good (bamboohr)",
                    "sourceId": "bamboohr:good",
                    "status": "ok",
                    "fetchedCount": 0,
                    "keptCount": 0,
                },
                {
                    "name": "Bad (bamboohr)",
                    "sourceId": "bamboohr:bad",
                    "status": "error",
                    "error": "HTTP 401",
                },
            ],
        }
    ]
    coverage = build_source_coverage(active, report_rows)
    assert coverage["fetchedOk"] == 1
    assert coverage["failed"] == 1
    assert coverage["preFiltered"] == 0
    assert coverage["byAdapter"]["bamboohr"]["active"] == 2
    assert coverage["reconciled"] is True
