"""Zero extraction is a successful read, not a fetch failure."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from src.jobs.common.contracts_fetch_report import normalize_fetch_report_payload
from src.jobs.common.contracts_source_health import derive_source_health
from src.jobs.reporting_summary import build_pipeline_summary
from src.jobs.state_source_records import (
    STATIC_CIRCUIT_BREAKER_MIN_COOLDOWN_MINUTES,
    apply_circuit_breaker_exclusions,
    apply_successful_source_state,
    read_source_state,
    write_source_state,
)
from src.jobs.state_source_state import update_source_state_rows
from src.shared.zero_extraction import is_zero_extraction_row
from tests.helpers.job_fixtures import _fixture_json

STATIC_NAME = "static_source::static:listing_url:https://empty.example/careers"
FINISHED_AT = "2026-12-12T10:00:00+00:00"


def _report(
    *,
    name: str = STATIC_NAME,
    status: str = "error",
    error: str = "no jobs extracted from source pages",
    bucket: str = "js_required",
    failure_class: str = "no_jobs",
    classification: str = "",
    kept: int = 0,
    http_status: int = 200,
    details: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    return {
        "name": name,
        "adapter": "static",
        "status": status,
        "keptCount": kept,
        "httpStatus": http_status,
        "details": details or [],
        "fetchedCount": 0,
        "durationMs": 12,
        "error": error,
        "failureBucket": bucket,
        "failureClass": failure_class,
        "classification": classification,
    }


def _update(prior: dict[str, Any], report: dict[str, Any]) -> dict[str, Any]:
    rows = update_source_state_rows(
        source_state_rows={STATIC_NAME: prior},
        source_reports=[report],
        canonical_rows=[],
        finished_at=FINISHED_AT,
        circuit_breaker_failures=3,
        circuit_breaker_cooldown_minutes=180,
        circuit_breaker_zero_kept=3,
    )
    return rows[STATIC_NAME]


def test_zero_extraction_writer_does_not_set_a_fetch_failure() -> None:
    prior = {
        "consecutiveFailures": 5,
        "lastStatus": "error",
        "lastError": "old failure",
        "lastSuccessfulFetchAt": "2026-12-01T00:00:00+00:00",
        "quarantinedUntilAt": (datetime.now(UTC) + timedelta(days=7)).isoformat(),
    }
    entry = _update(prior, _report())

    assert entry["lastStatus"] == "ok"
    assert entry["consecutiveFailures"] == 5
    assert entry["lastZeroExtractionAt"] == FINISHED_AT
    assert entry["lastZeroExtractionReason"] == "js_required"
    assert entry["zeroExtractionCount"] == 1
    assert "lastError" not in entry
    assert "quarantinedUntilAt" not in entry
    assert entry["nextCheckAt"]
    assert entry["health"] == "broken"
    assert entry["healthReason"] == "latest fetch failed"


def test_zero_extraction_does_not_trip_the_static_breaker() -> None:
    prior = {
        "consecutiveFailures": 5,
        "lastStatus": "error",
        "quarantinedUntilAt": (datetime.now(UTC) + timedelta(days=7)).isoformat(),
    }
    entry = _update(prior, _report())

    filtered, excluded = apply_circuit_breaker_exclusions(
        [(STATIC_NAME, lambda **_: [])],
        source_state_rows={STATIC_NAME: entry},
        circuit_breaker_failures=3,
        circuit_breaker_cooldown_minutes=180,
        ignore_circuit_breaker=False,
    )

    assert len(filtered) == 1
    assert excluded == []


def test_a_real_fetch_error_still_sets_the_failure_state() -> None:
    prior = {"consecutiveFailures": 5, "lastStatus": "ok"}
    entry = _update(
        prior,
        _report(
            error="HTTP 503 for https://empty.example/careers",
            bucket="server_error",
            failure_class="server_error",
        ),
    )

    assert entry["lastStatus"] == "error"
    assert entry["consecutiveFailures"] == 6
    assert entry["lastError"] == "HTTP 503 for https://empty.example/careers"
    assert not entry.get("lastZeroExtractionAt")
    assert not entry.get("lastZeroExtractionReason")
    until = datetime.fromisoformat(entry["quarantinedUntilAt"])
    remaining = until - datetime.now(UTC)
    assert (
        timedelta(minutes=STATIC_CIRCUIT_BREAKER_MIN_COOLDOWN_MINUTES - 60)
        < remaining
        <= timedelta(minutes=STATIC_CIRCUIT_BREAKER_MIN_COOLDOWN_MINUTES)
    )

    filtered, excluded = apply_circuit_breaker_exclusions(
        [(STATIC_NAME, lambda **_: [])],
        source_state_rows={STATIC_NAME: entry},
        circuit_breaker_failures=3,
        circuit_breaker_cooldown_minutes=180,
        ignore_circuit_breaker=False,
    )
    assert filtered == []
    assert len(excluded) == 1


def test_success_with_zero_rows_direct_writer_keeps_failures_at_zero() -> None:
    entry: dict[str, Any] = {
        "lastKeptCount": 0,
        "lastStatus": "ok",
        "consecutiveZeroKept": 0,
        "consecutiveFailures": 0,
    }

    apply_successful_source_state(
        entry,
        report={},
        source_name=STATIC_NAME,
        canonical_rows=[],
        finished_at=FINISHED_AT,
        circuit_breaker_cooldown_minutes=180,
        circuit_breaker_zero_kept=3,
    )

    assert entry["consecutiveFailures"] == 0
    assert "lastFailureAt" not in entry
    assert entry["nextCheckAt"]


@pytest.mark.parametrize(
    ("error", "bucket"),
    [
        ("HTTP 404 for https://x.example; no jobs extracted from source pages", "site_changed"),
        ("HTTP 999 for https://x.example", "anti_bot_or_challenge"),
        ("no jobs extracted from source pages", "anti_bot_or_challenge"),
        ("no jobs extracted from source pages", "timeout"),
        ("Network error: No address associated with hostname", "dns"),
        ("request deadline exceeded (15.0s)", "timeout"),
        ("Unsafe static redirect to https://y.example [site_gone_or_moved]", "site_changed"),
    ],
)
def test_real_fetch_errors_are_not_zero_extraction(error: str, bucket: str) -> None:
    row = _report(error=error, bucket=bucket, failure_class="")
    assert is_zero_extraction_row(row) is False


def test_zero_extraction_fields_survive_state_normalization(tmp_path) -> None:
    entry = _update({"consecutiveFailures": 5, "lastStatus": "error"}, _report())
    path = tmp_path / "jobs-source-state.json"

    write_source_state(path, {STATIC_NAME: entry})
    loaded = read_source_state(path)[STATIC_NAME]

    assert loaded["lastZeroExtractionAt"] == FINISHED_AT
    assert loaded["lastZeroExtractionReason"] == "js_required"
    assert loaded["zeroExtractionCount"] == 1
    assert loaded["consecutiveFailures"] == 5


def test_zero_extraction_resets_failure_count_for_a_source_that_kept_before() -> None:
    prior = {
        "consecutiveFailures": 5,
        "lastStatus": "error",
        "lastNonEmptyAt": "2026-12-01T00:00:00+00:00",
    }
    entry = _update(prior, _report())

    assert entry["lastStatus"] == "ok"
    assert entry["consecutiveFailures"] == 0


def test_blocked_classification_is_not_zero_extraction() -> None:
    row = _report(classification="blocked_or_challenge")
    assert is_zero_extraction_row(row) is False


def test_details_broken_is_not_zero_extraction() -> None:
    row = _report(bucket="details_broken")
    assert is_zero_extraction_row(row) is False


def test_source_health_does_not_count_an_http_failure_as_zero_extraction() -> None:
    health = derive_source_health([_report(http_status=503)])

    assert health["failedSources"] == 1
    assert health["fetchFailedSources"] == 1
    assert health["zeroExtractionSources"] == 0


@pytest.mark.parametrize(
    "detail_error",
    ["TLS handshake failed", "request timed out", "HTTP 502 from detail page"],
)
def test_detail_fetch_failures_are_not_zero_extraction(detail_error: str) -> None:
    row = _report(details=[{"status": "error", "error": detail_error}])
    assert is_zero_extraction_row(row) is False


def test_run_summary_splits_zero_extraction_from_fetch_failures() -> None:
    rows = [
        _report(name="Zero Error"),
        _report(
            name="Zero Success",
            status="ok",
            error="",
            bucket="",
            failure_class="no_jobs",
        ),
        _report(
            name="Real Error",
            error="HTTP 503 for https://broken.example",
            bucket="server_error",
            failure_class="server_error",
        ),
        _report(name="Healthy", status="ok", error="", bucket="", failure_class="", kept=3),
    ]

    summary = build_pipeline_summary(
        {},
        [],
        rows,
        canonical_count=3,
        preserved_previous=False,
        active_source_count=4,
        pending_source_count=0,
        newly_approved_since_last_run=0,
        json_bytes=0,
        light_json_bytes=0,
    )
    health = derive_source_health(rows)
    normalized = normalize_fetch_report_payload(
        {
            "summary": summary,
            "sources": rows,
            "sourceHealth": health,
        }
    )

    for payload in (summary, normalized["summary"]):
        assert payload["failedSources"] == 2
        assert payload["fetchFailedSources"] == 1
        assert payload["zeroExtractionSources"] == 2
        assert payload["zeroExtractionByReason"] == _fixture_json(
            "inline/jobs/test_zero_extraction_outcome_281.json"
        )
    assert health["failedSources"] == 2
    assert health["fetchFailedSources"] == 1
    assert health["zeroExtractionSources"] == 2
    assert normalized["sourceHealth"]["zeroExtractionSources"] == 2
    assert normalized["sourceHealth"]["fetchFailedSources"] == 1
    assert normalized["sourceHealth"]["zeroExtractionByReason"] == _fixture_json(
        "inline/jobs/test_zero_extraction_outcome_281.json"
    )
