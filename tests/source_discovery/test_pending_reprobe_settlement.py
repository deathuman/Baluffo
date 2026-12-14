"""A pending row that cannot answer must leave the re-probe budget.

The live run spent 10 of 40 probes on rows that either had no endpoint for their
adapter or failed the same HTTP way twice. These tests pin the three outcomes:
a row the adapter cannot build a request for settles at once, an HTTP failure
backs off and then settles on the same failure, and a healthy row still gets its
fresh probe and approval.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

from src.jobs.common.registry_defaults import DEFAULT_STUDIO_SOURCE_REGISTRY
from src.source_discovery.pending_reprobe import (
    DECISION_APPROVE,
    apply_probe_result,
    decide,
    probe_input,
    select_stale_rows,
    settled_reason,
)
from src.source_discovery.probe import validate_candidate_for_probe
from src.source_registry_probe_endpoint import with_probe_endpoint

NOW = datetime(2026, 12, 14, 13, 18, tzinfo=UTC)
NOW_ISO = NOW.isoformat()


def _hours_ago(hours: float) -> str:
    return (NOW - timedelta(hours=hours)).isoformat()


def _result(
    row: dict[str, Any], ok: bool, jobs: int, error: str
) -> tuple[dict[str, Any], bool, int, str, int]:
    return (dict(row), ok, jobs, error, 5)


def _larian_row(**overrides: Any) -> dict[str, Any]:
    return {
        "id": "greenhouse:slug:larian-studios",
        "adapter": "greenhouse",
        "slug": "larian-studios",
        "studio": "Larian Studios",
        "registryState": "pending",
        "candidateState": "hidden",
        "jobsFound": 0,
        "lastProbedAt": _hours_ago(72),
        **overrides,
    }


def _crazygames_row(**overrides: Any) -> dict[str, Any]:
    return {
        "id": "recruitee:api_url:https://jobs.crazygames.com/api/offers/",
        "adapter": "recruitee",
        "subdomain": "jobs.crazygames.com",
        "api_url": "https://jobs.crazygames.com/api/offers/",
        "studio": "CrazyGames",
        "registryState": "pending",
        "jobsFound": 0,
        "lastProbedAt": _hours_ago(72),
        **overrides,
    }


def test_a_duplicate_pending_row_is_not_re_probed() -> None:
    row = _larian_row(
        duplicateOfSourceId="lever:account:larian",
        duplicateOfSourceName="Larian Studios (Lever)",
        pendingReason="duplicate_family_weaker_variant",
    )

    selection = select_stale_rows([row], limit=10, at=NOW_ISO)

    assert selection.rows == []
    assert selection.settled_by_reason == {"duplicate_of_existing": 1}

    reason_only = _larian_row(pendingReason="duplicate_family_weaker_variant")
    assert settled_reason(reason_only, at=NOW_ISO) == "duplicate_of_existing"


def test_missing_endpoint_settles_and_never_returns_to_selection() -> None:
    row = _larian_row()
    assert probe_input(row)["api_url"].startswith(
        "https://boards-api.greenhouse.io/v1/boards/larian-studios/jobs"
    )

    updated = apply_probe_result(row, _result(row, False, 0, "missing adapter or URL"), at=NOW_ISO)

    assert updated["probeSettledReason"] == "unusable_source"
    assert updated["jobsFound"] == 0
    assert updated["sampleCount"] == 0
    assert updated["lastProbeError"] == "missing adapter or URL"
    later = (NOW + timedelta(days=30)).isoformat()
    selection = select_stale_rows([updated], limit=10, at=later)
    assert selection.rows == []
    assert selection.settled_by_reason == {"unusable_source": 1}
    assert settled_reason(updated, at=later) == "unusable_source"


def test_rejected_adapter_host_settles_and_never_returns() -> None:
    row = _crazygames_row()
    assert validate_candidate_for_probe(probe_input(row)) == (
        False,
        "invalid recruitee host",
    )

    updated = apply_probe_result(row, _result(row, False, 0, "invalid recruitee host"), at=NOW_ISO)

    assert updated["probeSettledReason"] == "unusable_source"
    later = (NOW + timedelta(days=30)).isoformat()
    assert select_stale_rows([updated], limit=10, at=later).rows == []


def test_first_http_failure_backs_off_before_the_next_try() -> None:
    row = _larian_row(lastProbeStatus="ok", lastProbeHttpStatus=200)
    row["api_url"] = "https://boards-api.greenhouse.io/v1/boards/larian-studios/jobs"

    updated = apply_probe_result(
        row, _result(row, False, 0, "https://example.test/jobs: 503"), at=NOW_ISO
    )

    assert updated["probeRepeatFailureCount"] == 1
    assert updated["probeFailureSignature"] == "http:503"
    assert updated["nextReprobeAt"] == (NOW + timedelta(hours=48)).isoformat()
    assert settled_reason(updated, at=(NOW + timedelta(hours=1)).isoformat()) == "probe_backoff"
    assert settled_reason(updated, at=(NOW + timedelta(hours=49)).isoformat()) == ""


def test_the_same_http_failure_twice_settles_the_row() -> None:
    # An older row may carry the status only inside its stored error text.
    row = _larian_row(
        lastProbeStatus="error",
        lastProbeError="https://example.test/jobs: 503",
    )

    updated = apply_probe_result(
        row, _result(row, False, 0, "https://example.test/jobs: 503"), at=NOW_ISO
    )

    assert updated["probeRepeatFailureCount"] == 2
    assert updated["probeSettledReason"] == "repeated_failure:503"
    assert updated.get("nextReprobeAt") is None
    later = (NOW + timedelta(days=30)).isoformat()
    assert select_stale_rows([updated], limit=10, at=later).settled_by_reason == {
        "repeated_failure:503": 1
    }


def test_a_repeated_404_after_the_first_backoff_settles() -> None:
    row = _larian_row(lastProbeStatus="ok", lastProbeHttpStatus=200)
    row["api_url"] = "https://boards-api.greenhouse.io/v1/boards/larian-studios/jobs"
    first = apply_probe_result(
        row, _result(row, False, 0, "https://example.test/jobs: 404"), at=NOW_ISO
    )
    second_at = (NOW + timedelta(hours=49)).isoformat()

    second = apply_probe_result(
        first,
        _result(first, False, 0, "https://example.test/jobs: 404"),
        at=second_at,
    )

    assert second["probeSettledReason"] == "repeated_failure:404"
    assert select_stale_rows([second], limit=10, at=second_at).rows == []


def test_healthy_pending_row_is_still_selected_and_approved() -> None:
    row = _larian_row(
        api_url="https://boards-api.greenhouse.io/v1/boards/larian-studios/jobs?content=true"
    )
    selection = select_stale_rows([row], limit=10, at=NOW_ISO)
    assert [item["id"] for item in selection.rows] == [row["id"]]

    updated = apply_probe_result(row, _result(row, True, 6, ""), at=NOW_ISO)
    assert updated["lastProbeStatus"] == "ok"
    assert updated["jobsFound"] == 6
    decision = decide(updated, active_rows=[], pending_rows=[updated])
    assert decision.action == DECISION_APPROVE
    assert decision.reason == "fresh_jobs"


def test_default_provider_rows_carry_a_probeable_endpoint() -> None:
    by_slug = {
        row.get("slug"): row
        for row in DEFAULT_STUDIO_SOURCE_REGISTRY
        if row.get("adapter") == "greenhouse"
    }
    larian = by_slug["larian-studios"]
    assert with_probe_endpoint(larian)["api_url"].startswith(
        "https://boards-api.greenhouse.io/v1/boards/larian-studios/jobs"
    )
    crazygames = next(
        row
        for row in DEFAULT_STUDIO_SOURCE_REGISTRY
        if row.get("adapter") == "recruitee" and row.get("studio") == "CrazyGames"
    )
    shaped = with_probe_endpoint(crazygames)
    assert shaped["api_url"] == "https://crazygames.recruitee.com/api/offers/"
    assert validate_candidate_for_probe(shaped)[0] is True
