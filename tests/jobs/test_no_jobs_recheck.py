"""A zero-kept board waits its recheck window instead of returning every run.

The skip must stay visible: the decision is `skip_fresh` with reason
`no_jobs_recheck_due_later`, which the pipeline reports as `excluded`. A row that starts
delivering again leaves the clock, and a failed row never enters it.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from src.jobs.state_incremental import (
    NO_JOBS_RECHECK_MINUTES,
    compute_no_jobs_next_check_at,
    get_incremental_cache_decision,
    is_non_fetch_skip_reason,
)
from src.jobs.state_source_records import apply_errored_source_state, apply_successful_source_state


def _future_check_at(days: int = 2) -> str:
    return (datetime.now(UTC) + timedelta(days=days)).isoformat()


def test_the_recheck_window_is_seven_days() -> None:
    assert NO_JOBS_RECHECK_MINUTES == 7 * 24 * 60


def test_a_future_next_check_skips_with_a_visible_reason() -> None:
    decision = get_incremental_cache_decision(
        "static_source::static:listing_url:https://empty.example",
        {
            "static_source::static:listing_url:https://empty.example": {
                "lastStatus": "ok",
                "lastKeptCount": 0,
                "nextCheckAt": _future_check_at(),
            }
        },
        adapter="static",
    )

    assert decision == {
        "cacheDecision": "skip_fresh",
        "cacheDecisionReason": "no_jobs_recheck_due_later",
    }
    assert is_non_fetch_skip_reason(decision["cacheDecisionReason"])


def test_force_refresh_ignores_the_recheck_window() -> None:
    decision = get_incremental_cache_decision(
        "static_source::static:listing_url:https://empty.example",
        {
            "static_source::static:listing_url:https://empty.example": {
                "lastStatus": "ok",
                "lastKeptCount": 0,
                "nextCheckAt": _future_check_at(),
            }
        },
        adapter="static",
        force_refresh_all=True,
    )

    assert decision["cacheDecision"] == "run_now"


def test_an_expired_window_falls_through_to_the_normal_decision() -> None:
    decision = get_incremental_cache_decision(
        "static_source::static:listing_url:https://empty.example",
        {
            "static_source::static:listing_url:https://empty.example": {
                "lastStatus": "ok",
                "lastKeptCount": 0,
                "nextCheckAt": (datetime.now(UTC) - timedelta(days=1)).isoformat(),
                "consecutiveZeroKept": 6,
            }
        },
        adapter="static",
    )

    assert decision["cacheDecisionReason"] != "no_jobs_recheck_due_later"


def test_a_zero_kept_success_stamps_the_window() -> None:
    entry: dict = {"lastKeptCount": 0, "lastStatus": "ok", "consecutiveZeroKept": 0}
    finished_at = "2026-12-09T00:00:00+00:00"

    apply_successful_source_state(
        entry,
        report={},
        source_name="static_source::static:listing_url:https://empty.example",
        canonical_rows=[],
        finished_at=finished_at,
        circuit_breaker_cooldown_minutes=0,
        circuit_breaker_zero_kept=0,
    )

    assert entry["nextCheckAt"] == compute_no_jobs_next_check_at(finished_at)
    assert entry["nextCheckAt"] == "2026-12-16T00:00:00+00:00"


def test_a_delivering_success_clears_the_window() -> None:
    entry: dict = {
        "lastKeptCount": 4,
        "lastStatus": "ok",
        "consecutiveZeroKept": 0,
        "nextCheckAt": "2026-12-16T00:00:00+00:00",
    }

    apply_successful_source_state(
        entry,
        report={"sourceFingerprint": "abc"},
        source_name="studio",
        canonical_rows=[],
        finished_at="2026-12-09T00:00:00+00:00",
        circuit_breaker_cooldown_minutes=0,
        circuit_breaker_zero_kept=0,
    )

    assert "nextCheckAt" not in entry


def test_a_failure_leaves_the_no_jobs_clock() -> None:
    entry: dict = {
        "lastKeptCount": 0,
        "lastStatus": "error",
        "nextCheckAt": "2026-12-16T00:00:00+00:00",
        "consecutiveFailures": 1,
    }

    apply_errored_source_state(
        entry,
        report={"error": "HTTP 500"},
        finished_at="2026-12-09T00:00:00+00:00",
        circuit_breaker_failures=6,
        circuit_breaker_cooldown_minutes=10080,
        source_name="studio",
    )

    assert "nextCheckAt" not in entry
