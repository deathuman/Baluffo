"""Provider boards retire after a full day of tracked failure plus a final probe."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from src.jobs.common.http import HttpStatusError
from src.jobs.fetch_failure_retirement import (
    FETCH_FAILURE_RETIREMENT_MIN_QUARANTINE_MINUTES,
    fetch_failure_retirement_policy,
    select_fetch_failure_retirement_candidates,
)
from src.jobs.pipeline_finalize import _apply_fetch_failure_retirement
from src.jobs.state_incremental import get_incremental_cache_decision
from src.jobs.state_source_records import (
    apply_errored_source_state,
    apply_successful_source_state,
    normalize_source_state_payload,
)
from src.source_registry_io import load_json_array
from src.source_registry_state import REGISTRY_REASON_FETCH_FAILURE_RETIRE
from tests.test_pipeline_finalize_terminal_harness import _run_finalize

_NOW = "2026-06-21T10:00:00+00:00"
_HOST = "closed.bamboohr.com"
_NAME = f"{_HOST} (bamboohr)"
_SOURCE_ID = f"bamboohr:api_url:https://{_HOST}/careers/list"
_LAST_ERROR = f"HTTP 401 for https://{_HOST}/careers"


def _provider_row() -> dict[str, Any]:
    return {
        "id": _SOURCE_ID,
        "name": _NAME,
        "adapter": "bamboohr",
        "studio": _HOST,
        "listing_url": f"https://{_HOST}/careers",
        "api_url": f"https://{_HOST}/careers/list",
        "careersUrl": f"https://{_HOST}/careers/list",
        "currentUrl": f"https://{_HOST}/careers",
        "enabledByDefault": True,
        "registryState": "active",
    }


def _prior_state(entry: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {
        _NAME: {
            **entry,
            "quarantinedUntilAt": "2026-06-21T08:00:00+00:00",
        }
    }


def _updated_state(*, streak_started: str, failures: int = 5) -> dict[str, dict[str, Any]]:
    return {
        _NAME: {
            "sourceId": _SOURCE_ID,
            "lastAdapter": "bamboohr",
            "lastStatus": "error",
            "consecutiveFailures": failures,
            "failureStreakStartedAt": streak_started,
            "lastFailureAt": "2026-06-21T09:55:00+00:00",
            "quarantinedUntilAt": "2026-06-21T12:55:00+00:00",
            "lastError": _LAST_ERROR,
        }
    }


def _provider_reports() -> tuple[dict[str, Any], dict[str, Any]]:
    detail = {
        "adapter": "bamboohr",
        "name": _NAME,
        "sourceId": _SOURCE_ID,
        "status": "error",
        "error": _LAST_ERROR,
        "fetchedCount": 0,
        "keptCount": 0,
    }
    family = {
        "name": "bamboohr_sources",
        "adapter": "bamboohr",
        "status": "error",
        "error": _LAST_ERROR,
        "fetchedCount": 0,
        "keptCount": 0,
        "details": [detail],
    }
    return family, detail


def _write_registry(tmp_path: Path, active: list[dict[str, Any]]) -> None:
    (tmp_path / "source-registry-active.json").write_text(json.dumps(active), encoding="utf-8")
    (tmp_path / "source-registry-pending.json").write_text("[]", encoding="utf-8")
    (tmp_path / "source-registry-rejected.json").write_text("[]", encoding="utf-8")


def test_provider_failure_clock_survives_breaker_cycles_and_clears_on_answer() -> None:
    name = _NAME
    entry: dict[str, Any] = {
        "lastAdapter": "bamboohr",
        "lastStatus": "error",
        "lastKeptCount": 0,
        "lastSuccessAt": "2026-06-01T00:00:00+00:00",
    }
    report = {"name": name, "adapter": "bamboohr", "status": "error", "error": _LAST_ERROR}
    first = "2026-06-20T08:00:00+00:00"
    apply_errored_source_state(
        entry,
        report=report,
        finished_at=first,
        circuit_breaker_failures=3,
        circuit_breaker_cooldown_minutes=180,
        source_name=name,
    )
    assert entry["failureStreakStartedAt"] == first
    assert entry["consecutiveFailures"] == 1
    second = "2026-06-20T11:00:00+00:00"
    apply_errored_source_state(
        entry,
        report=report,
        finished_at=second,
        circuit_breaker_failures=3,
        circuit_breaker_cooldown_minutes=180,
        source_name=name,
    )
    assert entry["failureStreakStartedAt"] == first
    assert entry["consecutiveFailures"] == 2
    third = "2026-06-20T14:00:00+00:00"
    apply_errored_source_state(
        entry,
        report=report,
        finished_at=third,
        circuit_breaker_failures=3,
        circuit_breaker_cooldown_minutes=180,
        source_name=name,
    )
    assert entry["failureStreakStartedAt"] == first
    assert entry["consecutiveFailures"] == 3
    assert entry["quarantinedUntilAt"]
    assert get_incremental_cache_decision(
        name, {name: entry}, adapter="bamboohr", respect_quarantine=True
    ) == {"cacheDecision": "cooldown_skip", "cacheDecisionReason": "circuit_breaker_active"}

    # The 180-minute breaker expires and the error row retries automatically.
    entry["quarantinedUntilAt"] = "2026-06-20T15:00:00+00:00"
    assert get_incremental_cache_decision(
        name, {name: entry}, adapter="bamboohr", respect_quarantine=True
    ) == {"cacheDecision": "run_now", "cacheDecisionReason": "provider_error_retry"}
    assert fetch_failure_retirement_policy(name, failures=3, cooldown_minutes=180) == {
        "circuitBreakerThreshold": 3,
        "circuitBreakerCooldownMinutes": 180,
        "retirementThreshold": 4,
    }
    assert FETCH_FAILURE_RETIREMENT_MIN_QUARANTINE_MINUTES == 24 * 60

    normalized = normalize_source_state_payload({"sources": {name: entry}})["sources"]
    assert normalized[name]["failureStreakStartedAt"] == first

    apply_successful_source_state(
        entry,
        report={"name": name, "adapter": "bamboohr", "status": "ok"},
        source_name=name,
        canonical_rows=[],
        finished_at="2026-06-21T10:00:00+00:00",
        circuit_breaker_cooldown_minutes=180,
        circuit_breaker_zero_kept=3,
    )
    assert entry["consecutiveFailures"] == 0
    assert "failureStreakStartedAt" not in entry
    assert "quarantinedUntilAt" not in entry


def test_provider_board_failing_under_24_hours_stays_active_and_skips_probe(
    tmp_path: Path,
) -> None:
    row = _provider_row()
    updated = _updated_state(streak_started="2026-06-20T11:00:00+00:00")  # 23 hours
    probes: list[str] = []

    def probe(url: str, _timeout_s: int) -> str:
        probes.append(url)
        raise HttpStatusError(401, url)

    _write_registry(tmp_path, [row])
    summary = _apply_fetch_failure_retirement(
        paths=type(
            "Paths",
            (),
            {
                "output_dir": tmp_path,
                "pending_registry_path": tmp_path / "source-registry-pending.json",
            },
        )(),
        view_before={"active": [row], "pending": [], "rejected": []},
        active_rows=[row],
        report_rows=[_provider_reports()[1]],
        source_state_rows=updated,
        prior_source_state_rows=_prior_state(updated[_NAME]),
        circuit_breaker_failures=3,
        circuit_breaker_cooldown_minutes=180,
        finished_at=_NOW,
        probe_fetch_text=probe,
        probe_timeout_s=5,
    )
    assert summary["requested"] == 0
    assert summary["retired"] == 0
    assert summary["before"]["activeSourceCount"] == 1
    assert summary["after"]["activeSourceCount"] == 1
    assert summary["skippedReasons"] == {"failure_duration_under_minimum": 1}
    assert probes == []
    assert load_json_array(tmp_path / "source-registry-active.json", []) == [row]


def test_provider_board_past_24_hours_with_failing_probe_retires_with_reason(
    tmp_path: Path, monkeypatch: Any
) -> None:
    row = _provider_row()
    updated = _updated_state(streak_started="2026-06-20T09:00:00+00:00")  # 25 hours
    family, _detail = _provider_reports()
    probes: list[tuple[str, int]] = []

    def probe(url: str, timeout_s: int) -> str:
        probes.append((url, timeout_s))
        raise HttpStatusError(401, url)

    _write_registry(tmp_path, [row])
    report, _calls, paths, _phase = _run_finalize(
        tmp_path,
        monkeypatch,
        source_reports=[family],
        detailed_source_rows=[dict(family)],
        source_state_rows=_prior_state(updated[_NAME]),
        updated_source_state_rows=updated,
        provider_probe_fetch_text=probe,
        provider_probe_timeout_s=7,
        circuit_breaker_failures=3,
        circuit_breaker_cooldown_minutes=180,
    )

    assert probes == [
        (f"https://{_HOST}/careers", 7),
        (f"https://{_HOST}/careers/list", 7),
    ]
    coverage = report["sourceCoverage"]
    assert coverage["activeSourceCount"] == 1
    assert coverage["failed"] == 1
    assert coverage["fetchedOk"] == 0
    assert coverage["reconciled"] is True
    assert report["summary"]["coverageFailed"] == 1
    assert report["summary"]["registryRetiredSourceCount"] == 1
    assert report["summary"]["registryRetiredFinalizeCount"] == 1

    retirement = report["registryRetirement"]
    assert retirement["requested"] == 1
    assert retirement["retired"] == 1
    assert retirement["retiredSourceIds"] == [_SOURCE_ID]
    assert retirement["before"]["activeSourceCount"] == 1
    assert retirement["after"]["activeSourceCount"] == 0
    assert retirement["after"]["hiddenPendingCount"] == 1
    assert retirement["skippedReasons"] == {}

    active_after = load_json_array(paths.output_dir / "source-registry-active.json", [])
    assert active_after == []
    pending_after = load_json_array(paths.pending_registry_path, [])
    assert len(pending_after) == 1
    retired = pending_after[0]
    assert retired["id"] == _SOURCE_ID
    assert retired["registryState"] == "pending"
    assert retired["candidateState"] == "hidden"
    assert retired["hiddenFromDefault"] is True
    assert retired["pendingReason"] == REGISTRY_REASON_FETCH_FAILURE_RETIRE
    assert retired["retiredReason"] == REGISTRY_REASON_FETCH_FAILURE_RETIRE
    assert retired["retiredBy"] == "jobs_pipeline_finalize"
    evidence = retired["retirementEvidence"]
    assert evidence["lastError"] == _LAST_ERROR
    assert evidence["retirementCause"] == "consecutive_failures"
    assert evidence["retirementSignal"] == "consecutive_failures"
    assert evidence["failureStreakStartedAt"] == "2026-06-20T09:00:00+00:00"
    assert evidence["failureDurationMinutes"] == 25 * 60
    assert evidence["retirementThreshold"] == 4
    assert evidence["finalProbe"]["answered"] is False
    assert evidence["finalProbe"]["complete"] is True
    assert [item["kind"] for item in evidence["finalProbe"]["targets"]] == ["root", "data"]
    assert all(item["ok"] is False for item in evidence["finalProbe"]["targets"])
    assert "HTTP 401" in evidence["finalProbe"]["targets"][0]["error"]


def test_provider_board_past_24_hours_that_answers_final_probe_stays_active(
    tmp_path: Path, monkeypatch: Any
) -> None:
    row = _provider_row()
    updated = _updated_state(streak_started="2026-06-20T09:00:00+00:00")
    family, _detail = _provider_reports()
    probes: list[str] = []

    def probe(url: str, _timeout_s: int) -> str:
        probes.append(url)
        if url.rstrip("/").endswith("/careers"):
            return "<html>open board</html>"
        raise HttpStatusError(401, url)

    _write_registry(tmp_path, [row])
    report, _calls, paths, _phase = _run_finalize(
        tmp_path,
        monkeypatch,
        source_reports=[family],
        detailed_source_rows=[dict(family)],
        source_state_rows=_prior_state(updated[_NAME]),
        updated_source_state_rows=updated,
        provider_probe_fetch_text=probe,
        provider_probe_timeout_s=7,
        circuit_breaker_failures=3,
        circuit_breaker_cooldown_minutes=180,
    )

    assert probes == [
        f"https://{_HOST}/careers",
        f"https://{_HOST}/careers/list",
    ]
    retirement = report["registryRetirement"]
    assert retirement["requested"] == 0
    assert retirement["retired"] == 0
    assert retirement["retiredSourceIds"] == []
    assert retirement["skippedReasons"] == {"final_probe_answered": 1}
    assert report["sourceCoverage"]["failed"] == 1
    assert report["summary"]["coverageFailed"] == 1
    assert report["summary"]["registryRetiredSourceCount"] == 0
    assert load_json_array(paths.output_dir / "source-registry-active.json", []) == [row]
    assert load_json_array(paths.pending_registry_path, []) == []


def test_provider_retirement_never_runs_without_a_final_probe(tmp_path: Path) -> None:
    row = _provider_row()
    updated = _updated_state(streak_started="2026-06-20T09:00:00+00:00")
    _write_registry(tmp_path, [row])
    summary = _apply_fetch_failure_retirement(
        paths=type(
            "Paths",
            (),
            {
                "output_dir": tmp_path,
                "pending_registry_path": tmp_path / "source-registry-pending.json",
            },
        )(),
        view_before={"active": [row], "pending": [], "rejected": []},
        active_rows=[row],
        report_rows=[_provider_reports()[1]],
        source_state_rows=updated,
        prior_source_state_rows=_prior_state(updated[_NAME]),
        circuit_breaker_failures=3,
        circuit_breaker_cooldown_minutes=180,
        finished_at=_NOW,
        probe_fetch_text=None,
    )
    assert summary["retired"] == 0
    assert summary["requested"] == 0
    assert summary["skippedReasons"] == {"final_probe_unavailable": 1}
    assert load_json_array(tmp_path / "source-registry-active.json", []) == [row]


def test_provider_under_24h_is_skipped_by_selector_before_probe() -> None:
    row = _provider_row()
    updated = _updated_state(streak_started="2026-06-20T11:00:00+00:00")
    candidates, skipped = select_fetch_failure_retirement_candidates(
        [row],
        updated,
        failures=3,
        cooldown_minutes=180,
        failed_source_ids={_SOURCE_ID},
        require_quarantine_served=True,
        prior_state_rows=_prior_state(updated[_NAME]),
        now_iso=_NOW,
    )
    assert candidates == []
    assert skipped == {_SOURCE_ID: "failure_duration_under_minimum"}
