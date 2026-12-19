"""Chronic zero-kept retirement signal tests."""

from __future__ import annotations

from typing import Any

from src.jobs.fetch_failure_retirement import (
    ZERO_KEPT_RETIREMENT_THRESHOLD,
    select_fetch_failure_retirement_candidates,
)


def _static_row(url: str, name: str) -> dict[str, Any]:
    return {
        "id": f"static:listing_url:{url}",
        "name": name,
        "adapter": "static",
        "studio": name,
        "listing_url": url,
        "careersUrl": url,
        "enabledByDefault": True,
        "registryState": "active",
        "hiddenFromDefault": False,
    }


def test_selector_retires_chronic_zero_kept_never_kept_rows() -> None:
    assert ZERO_KEPT_RETIREMENT_THRESHOLD == 24
    chronic = _static_row("https://chronic-empty.example/careers", "Chronic Empty")
    almost = _static_row("https://almost-empty.example/careers", "Almost Empty")
    kept_before = _static_row("https://kept-before.example/careers", "Kept Before")
    blocked_once = _static_row("https://blocked-once.example/careers", "Blocked Once")
    state_rows = {
        f"static_source::{chronic['id']}": {
            "lastStatus": "ok",
            "consecutiveFailures": 0,
            "consecutiveZeroKept": 24,
            "lastError": "",
        },
        f"static_source::{almost['id']}": {
            "lastStatus": "ok",
            "consecutiveFailures": 0,
            "consecutiveZeroKept": 23,
        },
        f"static_source::{kept_before['id']}": {
            "lastStatus": "ok",
            "consecutiveFailures": 0,
            "consecutiveZeroKept": 30,
            "lastNonEmptyAt": "2026-12-01T00:00:00+00:00",
        },
        f"static_source::{blocked_once['id']}": {
            "lastStatus": "error",
            "consecutiveFailures": 1,
            "consecutiveZeroKept": 30,
            "lastError": "HTTP 403 Forbidden",
        },
    }

    candidates, skipped = select_fetch_failure_retirement_candidates(
        [chronic, almost, kept_before, blocked_once],
        state_rows,
        failures=3,
        cooldown_minutes=180,
        failed_source_ids=set(),
    )

    assert [item["sourceId"] for item in candidates] == [chronic["id"]]
    evidence = candidates[0]["evidence"]
    assert evidence["consecutiveZeroKept"] == 24
    assert evidence["zeroKeptRetirementThreshold"] == 24
    assert evidence["retirementSignal"] == "zero_kept_chronic"
    assert skipped[almost["id"]] == "below_retirement_threshold"
    assert skipped[kept_before["id"]] == "below_retirement_threshold"
    assert skipped[blocked_once["id"]] == "single_403_or_429"
