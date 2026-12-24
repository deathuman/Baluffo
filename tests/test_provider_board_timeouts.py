"""Per-board provider time bounds, progress, timing, and automatic retry."""

from __future__ import annotations

import time
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from src.jobs.adapters import provider_api
from src.jobs.adapters import provider_structured_listing as structured
from src.jobs.adapters.plugins.provider_api import json_feed, lifecycle
from src.jobs.common import config as common_config
from src.jobs.state_incremental import get_incremental_cache_decision
from src.jobs.state_source_records import (
    apply_errored_source_state,
    refresh_next_eligible_check_at,
)
from src.shared.fetch_report_normalization_detail import normalize_jobs_fetch_report_detail_item
from src.shared.fetch_report_normalization_primitives import (
    normalize_jobs_fetch_report_source_row_base,
)


def _workable_entries() -> list[dict[str, object]]:
    return [
        {
            "id": "workable:slow",
            "name": "slow-board (Workable)",
            "studio": "Slow Studio",
            "api_url": "https://apply.workable.com/api/v1/widget/accounts/slow?details=true",
        },
        {
            "id": "workable:fast-a",
            "name": "fast-a (Workable)",
            "studio": "Fast A",
            "api_url": "https://apply.workable.com/api/v1/widget/accounts/fast-a?details=true",
        },
        {
            "id": "workable:fast-b",
            "name": "fast-b (Workable)",
            "studio": "Fast B",
            "api_url": "https://apply.workable.com/api/v1/widget/accounts/fast-b?details=true",
        },
    ]


def _bamboohr_entries() -> list[dict[str, object]]:
    return [
        {
            "id": "bamboohr:slow",
            "name": "slow.bamboohr.com (bamboohr)",
            "studio": "slow.bamboohr.com",
            "listing_url": "https://slow.bamboohr.com/careers",
        },
        {
            "id": "bamboohr:fast-a",
            "name": "fast-a.bamboohr.com (bamboohr)",
            "studio": "fast-a.bamboohr.com",
            "listing_url": "https://fast-a.bamboohr.com/careers",
        },
        {
            "id": "bamboohr:fast-b",
            "name": "fast-b.bamboohr.com (bamboohr)",
            "studio": "fast-b.bamboohr.com",
            "listing_url": "https://fast-b.bamboohr.com/careers",
        },
    ]


def test_derive_provider_board_timeout_uses_measured_board_time_and_retry_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(lifecycle, "MEASURED_PROVIDER_BOARD_MAX_S", 10.0)
    bound, measured = lifecycle.derive_provider_board_timeout_s(
        retries=2,
        timeout_s=1,
        backoff_s=0.5,
        source_state_rows={
            "healthy board": {"lastStatus": "ok", "lastDurationMs": 12_000},
            "errored board": {"lastStatus": "error", "lastDurationMs": 900_000},
        },
        source_names=["healthy board", "errored board"],
    )
    assert measured == 12.0
    assert bound == 36.0


def test_json_feed_slow_board_times_out_alone_and_keeps_siblings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(json_feed, "registry_entries", lambda _adapter: _workable_entries())

    def fake_fetch(url: str, _timeout: int) -> str:
        if "slow" in url:
            time.sleep(0.25)
        return "{}"

    def parse(source: dict[str, object], _payload: Any, studio: str):
        return (
            [{"title": "Gameplay Engineer", "company": studio, "source": source["name"]}],
            {"rawCount": 1, "keptCount": 1},
        )

    progress: list[dict[str, Any]] = []
    common_config.SOURCE_DIAGNOSTICS.pop("workable_sources", None)
    jobs = json_feed._run_json_feed_sources(
        adapter_name="workable",
        registry_adapter="workable",
        default_error="missing board_url",
        build_url=lambda source: str(source["api_url"]),
        fetch_text=fake_fetch,
        parse_payload_with_stats=parse,
        timeout_s=1,
        retries=0,
        backoff_s=0.0,
        source_fetch_concurrency=1,
        board_timeout_s=0.03,
        progress_callback=lambda **kwargs: progress.append(kwargs),
    )

    assert len(jobs) == 2
    diagnostics = common_config.SOURCE_DIAGNOSTICS["workable_sources"]
    details = diagnostics["details"]
    assert len(details) == 3
    by_name = {detail["name"]: detail for detail in details}
    slow = by_name["slow-board (Workable)"]
    assert slow["status"] == "error"
    assert slow["outcome"] == "timed_out"
    assert slow["timedOut"] is True
    assert slow["retryEligible"] is True
    assert slow["deadlineKind"] == "board_timeout"
    assert "timeout" in str(slow["error"]).lower()
    assert "slow-board" in str(slow["error"])
    assert slow["startedAt"] and slow["finishedAt"]
    assert int(slow["durationMs"]) >= 20
    for name in ("fast-a (Workable)", "fast-b (Workable)"):
        fast = by_name[name]
        assert fast["status"] == "ok"
        assert fast["outcome"] == "ok"
        assert fast["keptCount"] == 1
        assert fast["startedAt"] and fast["finishedAt"]
    assert diagnostics["familyStatus"] == "partial"
    assert diagnostics["partialFailure"]["failedBoards"] == 1
    assert diagnostics["partialFailure"]["totalBoards"] == 3
    assert diagnostics["partialFailure"]["summary"] == "1/3 boards failed"

    finishes = [call for call in progress if str(call.get("phase_label", "")).find(":") >= 0]
    starts = [call for call in progress if call not in finishes]
    assert len(starts) == 3
    assert len(finishes) == 3
    assert all(call["phase_key"] == "provider_board" for call in progress)
    assert any(
        call["counts"]["timedOut"] == 1 and call["counts"]["failed"] == 1 for call in finishes
    )
    final = finishes[-1]["counts"]
    assert final["completed"] == 3
    assert final["failed"] == 1
    assert final["timedOut"] == 1


def test_json_feed_family_ceiling_reports_every_remaining_board(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(json_feed, "registry_entries", lambda _adapter: _workable_entries())
    monkeypatch.setattr(common_config, "fetch_source_ceiling_s", lambda: 0.12)

    def fake_fetch(url: str, _timeout: int) -> str:
        time.sleep(0.25)
        return "{}"

    def parse(_source: dict[str, object], _payload: Any, _studio: str):
        return ([], {})

    common_config.SOURCE_DIAGNOSTICS.pop("workable_sources", None)
    jobs = json_feed._run_json_feed_sources(
        adapter_name="workable",
        registry_adapter="workable",
        default_error="missing board_url",
        build_url=lambda source: str(source["api_url"]),
        fetch_text=fake_fetch,
        parse_payload_with_stats=parse,
        timeout_s=1,
        retries=0,
        backoff_s=0.0,
        source_fetch_concurrency=1,
        board_timeout_s=10.0,
    )

    assert jobs == []
    diagnostics = common_config.SOURCE_DIAGNOSTICS["workable_sources"]
    details = diagnostics["details"]
    assert len(details) == 3
    assert all(detail["status"] == "error" for detail in details)
    assert all(detail["timedOut"] is True for detail in details)
    assert all(detail["outcome"] == "timed_out" for detail in details)
    assert all(detail["deadlineKind"] == "family_ceiling" for detail in details)
    assert all("family safety ceiling timeout" in str(detail["error"]) for detail in details)
    assert diagnostics["familyStatus"] == "failed"
    assert diagnostics["partialFailure"]["summary"] == "3/3 boards failed"


def test_structured_runner_slow_bamboohr_board_times_out_alone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _BytesResponse:
        def __init__(self, data: bytes) -> None:
            self._data = data

        def read(self) -> bytes:
            return self._data

        def __enter__(self):
            return self

        def __exit__(self, *_args: object) -> None:
            return None

    monkeypatch.setattr(structured, "registry_entries", lambda _adapter: _bamboohr_entries())
    monkeypatch.setattr(
        structured,
        "urlopen",
        lambda *_args, **_kwargs: _BytesResponse(b'{"result": []}'),
    )

    def fake_fetch(url: str, _timeout: int) -> str:
        if "slow" in url:
            time.sleep(0.25)
        return "<html><body><main id='root'></main></body></html>"

    progress: list[dict[str, Any]] = []
    common_config.SOURCE_DIAGNOSTICS.pop("bamboohr_sources", None)
    rows = provider_api.run_bamboohr_sources_source(
        fetch_text=fake_fetch,
        timeout_s=1,
        retries=0,
        backoff_s=0.0,
        board_timeout_s=0.03,
        progress_callback=lambda **kwargs: progress.append(kwargs),
    )

    assert rows == []
    diagnostics = common_config.SOURCE_DIAGNOSTICS["bamboohr_sources"]
    details = diagnostics["details"]
    assert len(details) == 3
    by_name = {detail["name"]: detail for detail in details}
    slow = by_name["slow.bamboohr.com (bamboohr)"]
    assert slow["status"] == "error"
    assert slow["outcome"] == "timed_out"
    assert slow["timedOut"] is True
    assert slow["retryEligible"] is True
    assert "timeout" in str(slow["error"]).lower()
    assert slow["startedAt"] and slow["finishedAt"]
    assert int(slow["durationMs"]) >= 20
    for name in ("fast-a.bamboohr.com (bamboohr)", "fast-b.bamboohr.com (bamboohr)"):
        fast = by_name[name]
        assert fast["status"] == "ok"
        assert fast["outcome"] == "ok"
        assert fast["startedAt"] and fast["finishedAt"]
    assert diagnostics["familyStatus"] == "partial"
    assert diagnostics["partialFailure"]["failedBoards"] == 1
    assert diagnostics["partialFailure"]["summary"] == "1/3 boards failed"
    assert len(progress) == 6
    assert all(call["phase_key"] == "provider_board" for call in progress)


def test_board_timing_and_outcome_survive_report_normalization() -> None:
    detail = {
        "name": "slow-board (Workable)",
        "adapter": "workable",
        "status": "error",
        "error": "workable:slow-board: provider board timeout: timed out after 147.0s",
        "startedAt": "2026-12-24T10:00:00+00:00",
        "finishedAt": "2026-12-24T10:02:27+00:00",
        "durationMs": 147_000,
        "outcome": "timed_out",
        "timedOut": True,
        "retryEligible": True,
        "deadlineKind": "board_timeout",
        "boardTimeoutMs": 147_000,
    }
    normalized_detail = normalize_jobs_fetch_report_detail_item(detail)
    assert normalized_detail["startedAt"] == detail["startedAt"]
    assert normalized_detail["finishedAt"] == detail["finishedAt"]
    assert normalized_detail["outcome"] == "timed_out"
    assert normalized_detail["timedOut"] is True
    assert normalized_detail["retryEligible"] is True
    assert normalized_detail["deadlineKind"] == "board_timeout"
    assert normalized_detail["boardTimeoutMs"] == 147_000

    row = normalize_jobs_fetch_report_source_row_base(normalized_detail)
    assert row["startedAt"] == detail["startedAt"]
    assert row["finishedAt"] == detail["finishedAt"]
    assert row["outcome"] == "timed_out"
    assert row["timedOut"] is True
    assert row["retryEligible"] is True
    assert row["deadlineKind"] == "board_timeout"
    assert row["boardTimeoutMs"] == 147_000


def test_provider_error_board_retries_automatically_until_quarantined() -> None:
    now = datetime.now(UTC)
    entry = {
        "lastAdapter": "workable",
        "lastStatus": "error",
        "lastError": "provider board timeout: timed out after 147.0s",
        "lastKeptCount": 0,
        "lastSuccessAt": (now - timedelta(minutes=5)).isoformat(),
        "nextEligibleCheckAt": (now + timedelta(minutes=55)).isoformat(),
        "consecutiveZeroKept": 3,
        "zeroJobStreak": 3,
    }
    decision = get_incremental_cache_decision(
        "slow-board (Workable)",
        {"slow-board (Workable)": entry},
        adapter="workable",
        respect_quarantine=True,
    )
    assert decision == {
        "cacheDecision": "run_now",
        "cacheDecisionReason": "provider_error_retry",
    }

    quarantined = {
        **entry,
        "quarantinedUntilAt": (now + timedelta(minutes=30)).isoformat(),
    }
    decision = get_incremental_cache_decision(
        "slow-board (Workable)",
        {"slow-board (Workable)": quarantined},
        adapter="workable",
        respect_quarantine=True,
    )
    assert decision["cacheDecision"] == "cooldown_skip"


def test_repeated_provider_board_error_parks_by_existing_circuit_breaker() -> None:
    name = "mrsw.bamboohr.com (bamboohr)"
    entry: dict[str, Any] = {
        "lastAdapter": "bamboohr",
        "lastStatus": "ok",
        "lastKeptCount": 0,
        "lastSuccessAt": (datetime.now(UTC) - timedelta(days=16)).isoformat(),
    }
    report = {
        "name": name,
        "adapter": "bamboohr",
        "status": "error",
        "error": f"bamboohr:{name}: HTTP 401 for https://mrsw.bamboohr.com/careers",
        "keptCount": 0,
        "fetchedCount": 0,
    }
    for _ in range(3):
        finished_at = datetime.now(UTC).isoformat()
        entry["lastStatus"] = "error"
        apply_errored_source_state(
            entry,
            report=report,
            finished_at=finished_at,
            circuit_breaker_failures=3,
            circuit_breaker_cooldown_minutes=180,
            source_name=name,
        )
        refresh_next_eligible_check_at(
            entry,
            source_name=name,
            finished_at=finished_at,
            skip_reason="",
        )
    assert entry["consecutiveFailures"] == 3
    assert entry["lastStatus"] == "error"
    assert entry["quarantinedUntilAt"]
    decision = get_incremental_cache_decision(
        name,
        {name: entry},
        adapter="bamboohr",
        respect_quarantine=True,
    )
    assert decision == {
        "cacheDecision": "cooldown_skip",
        "cacheDecisionReason": "circuit_breaker_active",
    }
