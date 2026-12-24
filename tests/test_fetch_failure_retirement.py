"""Retire sources stuck in failure quarantine with an auditable, reversible move."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from src.jobs.fetch_failure_retirement import (
    FETCH_FAILURE_RETIREMENT_MIN_QUARANTINE_MINUTES,
    fetch_failure_retirement_policy,
    select_fetch_failure_retirement_candidates,
)
from src.source_registry_auto_approval import (
    AUTO_APPROVAL_BLOCKED_PENDING_REASONS,
    apply_discovery_auto_approval,
)
from src.source_registry_identity import source_identity
from src.source_registry_state import (
    REGISTRY_REASON_FETCH_FAILURE_RETIRE,
    hide_repeated_zero_job_pending,
    is_hidden_from_default,
    transition_fetch_failure_retire,
    transition_registry_to_active,
)

_NOW = "2026-12-15T20:18:24+00:00"


def _static_row(url: str, name: str = "Dead Studio (GameDevMap)") -> dict[str, Any]:
    return {
        "id": f"static:listing_url:{url}",
        "name": name,
        "adapter": "static",
        "studio": name.split(" (")[0],
        "listing_url": url,
        "careersUrl": url,
        "enabledByDefault": True,
        "registryState": "active",
        "hiddenFromDefault": False,
    }


def _provider_row(
    source_id: str, name: str, *, slug: str = "board", adapter: str = "greenhouse"
) -> dict[str, Any]:
    return {
        "id": source_id,
        "name": name,
        "adapter": adapter,
        "studio": name.split(" (")[0],
        "slug": slug,
        "api_url": f"https://boards-api.greenhouse.io/v1/boards/{slug}/jobs?content=true",
        "careersUrl": f"https://boards.greenhouse.io/{slug}",
        "enabledByDefault": True,
        "registryState": "active",
    }


def test_retirement_threshold_requires_a_long_quarantine_and_one_more_failure() -> None:
    static_policy = fetch_failure_retirement_policy(
        "static_source::static:listing_url:https://dead.example/careers",
        failures=2,
        cooldown_minutes=30,
    )
    assert static_policy["circuitBreakerThreshold"] == 6
    assert static_policy["circuitBreakerCooldownMinutes"] == 7 * 24 * 60
    assert static_policy["retirementThreshold"] == 7
    assert FETCH_FAILURE_RETIREMENT_MIN_QUARANTINE_MINUTES == 24 * 60

    # Provider boards keep the short breaker cycle but still retire at threshold + 1
    # once their tracked failure streak reaches the same day minimum.
    provider_policy = fetch_failure_retirement_policy(
        "greenhouse_boards", failures=3, cooldown_minutes=180
    )
    assert provider_policy["circuitBreakerThreshold"] == 3
    assert provider_policy["circuitBreakerCooldownMinutes"] == 180
    assert provider_policy["retirementThreshold"] == 4
    # A provider policy configured with a day or more of quarantine follows the same rule.
    assert (
        fetch_failure_retirement_policy("greenhouse_boards", failures=3, cooldown_minutes=24 * 60)[
            "retirementThreshold"
        ]
        == 4
    )


def test_transition_moves_to_hidden_pending_with_audit_and_is_reversible() -> None:
    row = _static_row("https://dead.example/careers")
    evidence = {
        "consecutiveFailures": 11,
        "retirementThreshold": 7,
        "lastFailureAt": "2026-12-12T01:22:00+00:00",
        "lastError": "no jobs extracted",
    }
    retired = transition_fetch_failure_retire(
        row, retired_by="test_retire", at=_NOW, evidence=evidence
    )
    assert retired["registryState"] == "pending"
    assert retired["candidateState"] == "hidden"
    assert retired["hiddenFromDefault"] is True
    assert retired["enabledByDefault"] is False
    assert retired["pendingReason"] == REGISTRY_REASON_FETCH_FAILURE_RETIRE
    assert retired["stateChangedBy"] == "fetch_failure_retirement"
    assert retired["stateChangedAt"] == _NOW
    assert retired["retiredAt"] == _NOW
    assert retired["retiredReason"] == REGISTRY_REASON_FETCH_FAILURE_RETIRE
    assert retired["retiredBy"] == "test_retire"
    assert retired["retirementEvidence"] == evidence
    assert is_hidden_from_default(retired) is True

    # The normal approve path restores an active, unhidden row.
    approved = transition_registry_to_active(
        retired, reason="registry_approve", actor="registry_manual_approve", at=_NOW
    )
    assert approved["registryState"] == "active"
    assert approved["candidateState"] == "live"
    assert approved["enabledByDefault"] is True
    assert approved["hiddenFromDefault"] is False
    assert is_hidden_from_default(approved) is False
    assert approved["retiredReason"] == REGISTRY_REASON_FETCH_FAILURE_RETIRE


def test_repeated_zero_hide_preserves_retired_reason_and_repairs_old_rows() -> None:
    row = {
        **_static_row("https://dead-zero.example/careers"),
        "jobsFound": 0,
        "sampleCount": 0,
        "deferCount": 6,
    }
    retired = transition_fetch_failure_retire(row, retired_by="test_retire", at=_NOW)
    hidden = hide_repeated_zero_job_pending(
        dict(retired), threshold=3, at="2026-12-16T12:00:00+00:00"
    )

    assert hidden["pendingReason"] == REGISTRY_REASON_FETCH_FAILURE_RETIRE
    assert hidden["retiredAt"] == _NOW
    assert hidden["stateChangedAt"] == _NOW
    assert hidden["retiredReason"] == REGISTRY_REASON_FETCH_FAILURE_RETIRE

    corrupted = {**retired, "pendingReason": "repeated_zero_jobs"}
    repaired = hide_repeated_zero_job_pending(corrupted, threshold=3)
    assert repaired["pendingReason"] == REGISTRY_REASON_FETCH_FAILURE_RETIRE
    assert repaired["retiredAt"] == _NOW
    assert repaired["stateChangedAt"] == _NOW


def test_selector_uses_active_rows_policy_and_failed_this_run() -> None:
    dead = _static_row("https://dead.example/careers")
    six = _static_row("https://six.example/careers", "Six (GameDevMap)")
    quiet = _static_row("https://quiet.example/careers", "Quiet (GameDevMap)")
    provider_short = _provider_row("greenhouse:slug:short", "Short (Greenhouse)", slug="short")
    state_key = f"static_source::{dead['id']}"
    state_rows = {
        state_key: {
            "lastStatus": "excluded",
            "consecutiveFailures": 11,
            "lastFailureAt": "2026-12-12T01:22:00+00:00",
            "lastError": "404",
        },
        f"static_source::{six['id']}": {
            "lastStatus": "error",
            "consecutiveFailures": 6,
            "lastFailureAt": "2026-12-14T01:22:00+00:00",
            "lastError": "500",
        },
        f"static_source::{quiet['id']}": {
            "lastStatus": "error",
            "consecutiveFailures": 12,
            "lastFailureAt": "2026-12-14T01:22:00+00:00",
            "lastError": "500",
        },
        "Short (Greenhouse)": {
            "lastStatus": "error",
            "consecutiveFailures": 10,
            "failureStreakStartedAt": "2026-12-15T10:18:24+00:00",
            "lastError": "boom",
        },
        "static_source::stale-not-active": {
            "lastStatus": "error",
            "consecutiveFailures": 20,
        },
    }
    candidates, skipped = select_fetch_failure_retirement_candidates(
        [dead, six, quiet, provider_short],
        state_rows,
        failures=3,
        cooldown_minutes=180,
        now_iso=_NOW,
    )
    assert [item["sourceId"] for item in candidates] == [dead["id"], quiet["id"]]
    assert candidates[0]["evidence"]["consecutiveFailures"] == 11
    assert candidates[0]["evidence"]["retirementThreshold"] == 7
    assert skipped[six["id"]] == "below_retirement_threshold"
    assert skipped[provider_short["id"]] == "failure_duration_under_minimum"

    # A runtime pass only retires rows whose failure happened in this run.
    failed_only, failed_skipped = select_fetch_failure_retirement_candidates(
        [dead, six, quiet, provider_short],
        state_rows,
        failures=3,
        cooldown_minutes=180,
        failed_source_ids={dead["id"], six["id"]},
        now_iso=_NOW,
    )
    assert [item["sourceId"] for item in failed_only] == [dead["id"]]
    assert failed_skipped[quiet["id"]] == "not_failed_this_run"


def test_selector_resolves_provider_derived_state_and_prefers_the_canonical_key() -> None:
    lemon = _static_row("https://lemonskystudios.bamboohr.com/careers", "Lemon Sky Studios (Sheet)")
    behemoth = _static_row("https://www.thebehemoth.com/careers/", "The Behemoth (GameDevMap)")
    atari = _static_row("https://atari.com/pages/careers", "Atari (GameDevMap)")
    state_rows = {
        "Lemon Sky Studios (Sheet)": {
            "lastStatus": "error",
            "consecutiveFailures": 11,
            "lastFailureAt": "2026-12-15T20:18:24+00:00",
            "lastError": "timeout",
        },
        "The Behemoth (GameDevMap)": {
            "sourceId": behemoth["id"],
            "lastStatus": "error",
            "consecutiveFailures": 11,
            "lastFailureAt": "2026-12-12T01:22:00+00:00",
        },
        f"static_source::{atari['id']}": {
            "lastStatus": "excluded",
            "consecutiveFailures": 6,
            "lastFailureAt": "2026-12-14T00:34:37+00:00",
        },
        "Atari (GameDevMap)": {
            "sourceId": atari["id"],
            "lastStatus": "error",
            "consecutiveFailures": 8,
            "lastFailureAt": "2026-12-14T00:34:37+00:00",
        },
    }
    candidates, skipped = select_fetch_failure_retirement_candidates(
        [lemon, behemoth, atari],
        state_rows,
        failures=3,
        cooldown_minutes=180,
    )
    assert [item["sourceId"] for item in candidates] == [lemon["id"], behemoth["id"]]
    assert candidates[0]["stateKey"] == "Lemon Sky Studios (Sheet)"
    assert candidates[0]["stateKeySource"] == "unique_name"
    assert candidates[1]["stateKeySource"] == "source_id"
    assert skipped[atari["id"]] == "below_retirement_threshold"


def test_selector_does_not_use_an_ambiguous_name_key_without_source_id() -> None:
    first = _static_row("https://tranzfuser.com/a", "TVM Studios (GameDevMap)")
    second = _static_row("https://tranzfuser.com/b", "TVM Studios (GameDevMap)")
    state_rows = {
        "TVM Studios (GameDevMap)": {
            "lastStatus": "error",
            "consecutiveFailures": 18,
            "lastFailureAt": "2026-12-12T01:22:00+00:00",
        }
    }
    candidates, skipped = select_fetch_failure_retirement_candidates(
        [first, second],
        state_rows,
        failures=3,
        cooldown_minutes=180,
    )
    assert candidates == []
    assert skipped == {first["id"]: "no_state_row", second["id"]: "no_state_row"}

    # When the state row names one sourceId, only that row uses it.
    identified, identified_skipped = select_fetch_failure_retirement_candidates(
        [first, second],
        {
            "TVM Studios (GameDevMap)": {
                **state_rows["TVM Studios (GameDevMap)"],
                "sourceId": second["id"],
            }
        },
        failures=3,
        cooldown_minutes=180,
    )
    assert [item["sourceId"] for item in identified] == [second["id"]]
    assert identified[0]["stateKeySource"] == "source_id"
    assert identified_skipped[first["id"]] == "no_state_row"


def test_selector_requires_prior_quarantine_to_be_served_for_runtime_runs() -> None:
    dead = _static_row("https://dead.example/careers")
    state_key = f"static_source::{dead['id']}"
    updated = {
        state_key: {
            "lastStatus": "error",
            "consecutiveFailures": 7,
            "lastFailureAt": "2026-12-15T20:18:24+00:00",
            "quarantinedUntilAt": "2026-12-22T20:18:24+00:00",
        }
    }
    prior = {
        state_key: {
            "lastStatus": "excluded",
            "consecutiveFailures": 6,
            "quarantinedUntilAt": "2026-12-20T20:18:24+00:00",
        }
    }
    candidates, skipped = select_fetch_failure_retirement_candidates(
        [dead],
        updated,
        failures=3,
        cooldown_minutes=180,
        failed_source_ids={dead["id"]},
        require_quarantine_served=True,
        prior_state_rows=prior,
        now_iso="2026-12-15T20:18:24+00:00",
    )
    assert candidates == []
    assert skipped[dead["id"]] == "quarantine_not_served"

    prior_served = {
        state_key: {
            **prior[state_key],
            "quarantinedUntilAt": "2026-12-14T20:18:24+00:00",
        }
    }
    served, _ = select_fetch_failure_retirement_candidates(
        [dead],
        updated,
        failures=3,
        cooldown_minutes=180,
        failed_source_ids={dead["id"]},
        require_quarantine_served=True,
        prior_state_rows=prior_served,
        now_iso="2026-12-15T20:18:24+00:00",
    )
    assert [item["sourceId"] for item in served] == [dead["id"]]


def test_failed_source_id_mapping_does_not_guess_between_duplicate_names() -> None:
    from src.jobs.pipeline_finalize import _failed_source_ids_for_retirement

    active = [
        _static_row("https://one.example/careers", "Same (GameDevMap)"),
        _static_row("https://two.example/careers", "Same (GameDevMap)"),
        _static_row("https://unique.example/careers", "Unique (GameDevMap)"),
    ]
    report_rows = [
        {"name": "Same (GameDevMap)", "status": "error"},
        {"name": "Unique (GameDevMap)", "status": "error"},
        {
            "name": "Same (GameDevMap)",
            "status": "error",
            "sourceId": active[1]["id"],
        },
    ]
    failed = _failed_source_ids_for_retirement(report_rows, active)
    assert failed == {active[1]["id"], active[2]["id"]}


def test_auto_approval_never_promotes_a_retired_pending_row(tmp_path: Path) -> None:
    assert REGISTRY_REASON_FETCH_FAILURE_RETIRE in AUTO_APPROVAL_BLOCKED_PENDING_REASONS
    row = _static_row("https://dead.example/careers")
    row.update(
        {
            "jobsFound": 5,
            "sampleCount": 5,
            "lastProbedAt": "2026-12-14T00:00:00+00:00",
            "rankReasons": ["jobs_found"],
        }
    )
    retired = transition_fetch_failure_retire(row, at=_NOW, evidence={"consecutiveFailures": 7})
    report: dict[str, Any] = {
        "runId": "discovery_test",
        "summary": {"queuedCandidateCount": 1},
        "runtime": {},
        "candidates": [dict(retired)],
    }
    next_state, approved = apply_discovery_auto_approval(
        {"active": [], "pending": [retired], "rejected": []},
        report,
        auto_approve_enabled=True,
        approval_state_path=tmp_path / "approval.json",
        record_approval_state=False,
        now_iso_fn=lambda: _NOW,
    )
    assert approved == 0
    assert next_state["active"] == []
    pending = next_state["pending"]
    assert len(pending) == 1
    assert source_identity(pending[0]) == source_identity(retired)
    assert pending[0]["pendingReason"] == REGISTRY_REASON_FETCH_FAILURE_RETIRE
    assert is_hidden_from_default(pending[0]) is True
