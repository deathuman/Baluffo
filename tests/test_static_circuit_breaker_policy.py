"""Static listing rows get a longer repeated-failure quarantine than providers.

The 2026-12-09 run (fetch_a7225e7489) had 526 failed static rows; 494 of them sat
at 6-10 consecutive failures because the provider breaker (3 failures, 180 min)
expired long before the next 11-hour pipeline run. These tests pin the static
policy: six failures, seven days, and a row that is still *reported* -- as
``excluded`` with a reason -- rather than silently dropped.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from src import jobs_fetcher as jf
from src.jobs.state_source_records import (
    STATIC_CIRCUIT_BREAKER_MIN_COOLDOWN_MINUTES,
    STATIC_CIRCUIT_BREAKER_MIN_FAILURES,
    apply_circuit_breaker_exclusions,
    apply_errored_source_state,
    static_circuit_breaker_policy,
)
from tests.helpers.temp_paths import workspace_tmpdir

STATIC_NAME = "static_source::static:listing_url:https://dead.example/careers"
PROVIDER_NAME = "greenhouse_boards"


def _error_report(name: str) -> dict[str, Any]:
    return {
        "name": name,
        "status": "error",
        "error": "HTTP 404 for https://dead.example/careers",
        "failureBucket": "site_changed",
    }


def _apply_error(entry: dict[str, Any], name: str) -> None:
    apply_errored_source_state(
        entry,
        report=_error_report(name),
        finished_at="2026-12-09T10:00:00+00:00",
        circuit_breaker_failures=3,
        circuit_breaker_cooldown_minutes=180,
        source_name=name,
    )


def test_static_policy_widens_but_never_weakens_the_configured_breaker() -> None:
    assert static_circuit_breaker_policy(STATIC_NAME, failures=3, cooldown_minutes=180) == (
        STATIC_CIRCUIT_BREAKER_MIN_FAILURES,
        STATIC_CIRCUIT_BREAKER_MIN_COOLDOWN_MINUTES,
    )
    assert static_circuit_breaker_policy(STATIC_NAME, failures=10, cooldown_minutes=20160) == (
        10,
        20160,
    )
    assert static_circuit_breaker_policy(STATIC_NAME, failures=0, cooldown_minutes=0) == (0, 0)
    assert static_circuit_breaker_policy(PROVIDER_NAME, failures=3, cooldown_minutes=180) == (
        3,
        180,
    )


def test_static_row_quarantines_on_the_sixth_failure_not_the_third() -> None:
    entry: dict[str, Any] = {"consecutiveFailures": 4, "lastKeptCount": 0}

    _apply_error(entry, STATIC_NAME)

    assert entry["consecutiveFailures"] == 5
    assert "quarantinedUntilAt" not in entry

    _apply_error(entry, STATIC_NAME)

    assert entry["consecutiveFailures"] == 6
    until = datetime.fromisoformat(entry["quarantinedUntilAt"])
    remaining = until - datetime.now(UTC)
    assert (
        timedelta(minutes=STATIC_CIRCUIT_BREAKER_MIN_COOLDOWN_MINUTES - 60)
        < remaining
        <= timedelta(minutes=STATIC_CIRCUIT_BREAKER_MIN_COOLDOWN_MINUTES)
    )


def test_provider_row_keeps_the_short_breaker() -> None:
    entry: dict[str, Any] = {"consecutiveFailures": 2, "lastKeptCount": 0}

    _apply_error(entry, PROVIDER_NAME)

    assert entry["consecutiveFailures"] == 3
    until = datetime.fromisoformat(entry["quarantinedUntilAt"])
    remaining = until - datetime.now(UTC)
    assert timedelta(minutes=179) < remaining <= timedelta(minutes=181)


def test_quarantined_static_row_is_excluded_with_a_reason_not_dropped() -> None:
    blocked_until = (datetime.now(UTC) + timedelta(days=7)).isoformat()
    state_rows = {STATIC_NAME: {"consecutiveFailures": 6, "quarantinedUntilAt": blocked_until}}

    filtered, excluded = apply_circuit_breaker_exclusions(
        [(STATIC_NAME, lambda **_: [])],
        source_state_rows=state_rows,
        circuit_breaker_failures=3,
        circuit_breaker_cooldown_minutes=180,
        ignore_circuit_breaker=False,
    )

    assert filtered == []
    assert len(excluded) == 1
    assert excluded[0]["status"] == "excluded"
    assert str(excluded[0]["exclusionReason"]).startswith("circuit_breaker_active_until:")


def test_quarantined_static_row_still_appears_in_the_fetch_report() -> None:
    calls = {"count": 0}

    def static_loader(**_: object) -> list[dict[str, Any]]:
        calls["count"] += 1
        return []

    with workspace_tmpdir("static-circuit-breaker") as tmp:
        out = Path(tmp)
        blocked_until = (datetime.now(UTC) + timedelta(days=7)).isoformat()
        state_payload = {
            "updatedAt": jf.now_iso(),
            "sources": {
                STATIC_NAME: {
                    "consecutiveFailures": 6,
                    "quarantinedUntilAt": blocked_until,
                }
            },
        }
        (out / "jobs-source-state.json").write_text(json.dumps(state_payload), encoding="utf-8")

        report = jf.run_pipeline(
            output_dir=out,
            source_loaders=[(STATIC_NAME, static_loader)],
            circuit_breaker_failures=3,
            circuit_breaker_cooldown_minutes=180,
            ignore_circuit_breaker=False,
            force_refresh_all=True,
        )

        rows = [row for row in (report.get("sources") or []) if row.get("name") == STATIC_NAME]
        assert calls["count"] == 0
        assert len(rows) == 1
        assert rows[0]["status"] == "excluded"
        assert "circuit_breaker_active_until" in str(rows[0].get("exclusionReason") or "")
