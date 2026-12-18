"""Workable 429 boards cool down individually and report a partial family status."""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from src.jobs.adapters import provider_api
from src.jobs.adapters.plugins.provider_api import json_feed as json_feed_runner
from src.jobs.pipeline_source_results import _apply_partial_errors_and_low_confidence
from src.jobs.state_incremental import get_incremental_cache_decision
from src.jobs.state_source_state import normalize_source_state_payload, update_source_state_rows
from tests.helpers.job_fixtures import _fixture


class _NoopPacer:
    def wait(self) -> None:
        return None


class _Deps:
    def __init__(self) -> None:
        self._registry: dict[str, list[dict[str, Any]]] = {}
        self._responses: dict[str, str] = {}
        self.diagnostics: dict[str, dict[str, Any]] = {}
        self.fetched_urls: list[str] = []

    def registry_entries(self, key: str) -> list[dict[str, Any]]:
        return [dict(row) for row in self._registry.get(key, [])]

    def set_registry_entries(self, key: str, rows: list[dict[str, Any]]) -> None:
        self._registry[key] = [dict(row) for row in rows]

    def set_response(self, url: str, payload: Any) -> None:
        self._responses[url] = json.dumps(payload, ensure_ascii=False)

    def fetch_with_retries(
        self,
        url: str,
        fetch_text: Callable[[str, int], str],
        timeout_s: int,
        retries: int,
        backoff_s: float,
        capture_headers: dict[str, str] | None = None,
        retry_after: Callable[[Exception], float] | None = None,
    ) -> str:
        _ = fetch_text, timeout_s, retries, backoff_s, capture_headers, retry_after
        self.fetched_urls.append(url)
        if url not in self._responses:
            raise RuntimeError(f"missing fixture for url: {url}")
        return self._responses[url]

    def set_source_diagnostics(self, name: str, **kwargs: Any) -> None:
        self.diagnostics[name] = kwargs


@pytest.fixture()
def deps(monkeypatch: pytest.MonkeyPatch) -> _Deps:
    value = _Deps()
    monkeypatch.setattr(json_feed_runner, "registry_entries", value.registry_entries)
    monkeypatch.setattr(json_feed_runner, "fetch_with_retries", value.fetch_with_retries)
    monkeypatch.setattr(json_feed_runner, "set_source_diagnostics", value.set_source_diagnostics)
    monkeypatch.setattr(json_feed_runner, "_RequestPacer", lambda _interval: _NoopPacer())
    return value


def _run(deps: _Deps, *, source_state_rows: dict[str, dict[str, Any]] | None = None) -> list[Any]:
    return provider_api.run_workable_sources_source(
        fetch_text=lambda _url, _timeout: "",
        timeout_s=5,
        retries=0,
        backoff_s=0.0,
        source_state_rows=source_state_rows,
    )


def _setup_boards(deps: _Deps) -> None:
    deps.set_registry_entries(
        "workable",
        [
            {"account": "good-board", "studio": "Good Studios", "name": "Good Studios (Workable)"},
            {"account": "limited-a", "studio": "Limited A", "name": "Limited A (Workable)"},
            {"account": "limited-b", "studio": "Limited B", "name": "Limited B (Workable)"},
        ],
    )
    deps.set_response(
        "https://apply.workable.com/api/v1/widget/accounts/good-board?details=true",
        json.loads(_fixture("workable_jobs.json")),
    )


def test_workable_429_sets_per_board_cooldown_and_partial_family_status(
    deps: _Deps, monkeypatch: pytest.MonkeyPatch
) -> None:
    _setup_boards(deps)

    def _fetch(
        url: str,
        fetch_text: Callable[[str, int], str],
        timeout_s: int,
        retries: int,
        backoff_s: float,
        **_kwargs: Any,
    ) -> str:
        if "good-board" not in url:
            raise RuntimeError(f"HTTP 429 for {url}")
        return deps.fetch_with_retries(url, fetch_text, timeout_s, retries, backoff_s)

    monkeypatch.setattr(json_feed_runner, "fetch_with_retries", _fetch)

    rows = _run(deps)

    assert rows
    captured = deps.diagnostics["workable_sources"]
    assert captured["family_status"] == "partial"
    limited = [detail for detail in captured["details"] if detail["status"] == "error"]
    assert len(limited) == 2
    now = datetime.now(UTC)
    for detail in limited:
        cooldown = datetime.fromisoformat(str(detail["quarantinedUntilAt"]))
        assert now + timedelta(minutes=30) < cooldown <= now + timedelta(minutes=61)


def test_partial_family_status_keeps_family_ok_and_failures_visible() -> None:
    report: dict[str, Any] = {"status": "ok", "error": "", "keptCount": 4}
    diag = {
        "details": [
            {"name": "Good Studios (Workable)", "status": "ok", "keptCount": 4},
            {"name": "Limited A (Workable)", "status": "error", "error": "HTTP 429"},
        ],
        "partialErrors": ["workable:Limited A (Workable): HTTP 429"],
        "partialFailure": {
            "summary": "1/2 boards failed (1 HTTP 429)",
            "failedBoards": 1,
            "totalBoards": 2,
            "succeededBoards": 1,
            "skippedBoards": 0,
            "rateLimitedBoards": 1,
            "http429Count": 1,
        },
        "familyStatus": "partial",
    }

    _apply_partial_errors_and_low_confidence(name="workable_sources", diag=diag, report=report)

    assert report["status"] == "ok"
    assert report["familyStatus"] == "partial"
    assert report["partialFailure"]["http429Count"] == 1
    assert report["partialErrors"] == ["workable:Limited A (Workable): HTTP 429"]


def test_workable_429_cooldown_skips_only_the_rate_limited_board_next_run(
    deps: _Deps, monkeypatch: pytest.MonkeyPatch
) -> None:
    _setup_boards(deps)

    def _fetch(
        url: str,
        fetch_text: Callable[[str, int], str],
        timeout_s: int,
        retries: int,
        backoff_s: float,
        **_kwargs: Any,
    ) -> str:
        if "good-board" not in url:
            raise RuntimeError(f"HTTP 429 for {url}")
        return deps.fetch_with_retries(url, fetch_text, timeout_s, retries, backoff_s)

    monkeypatch.setattr(json_feed_runner, "fetch_with_retries", _fetch)
    _run(deps)
    first_details = deps.diagnostics["workable_sources"]["details"]
    state = update_source_state_rows(
        source_state_rows={},
        source_reports=[
            {
                "name": "workable_sources",
                "adapter": "workable",
                "status": "ok",
                "keptCount": 1,
                "details": first_details,
            }
        ],
        canonical_rows=[],
        finished_at=datetime.now(UTC).isoformat(),
        circuit_breaker_failures=3,
        circuit_breaker_cooldown_minutes=180,
    )
    assert state["Limited A (Workable)"]["quarantinedUntilAt"]
    assert state["Limited B (Workable)"]["quarantinedUntilAt"]
    assert state["Limited A (Workable)"]["cooldownReason"] == "http_429"
    assert state["Limited B (Workable)"]["cooldownReason"] == "http_429"
    reloaded = normalize_source_state_payload(
        {"sources": json.loads(json.dumps(state))},
        updated_at=datetime.now(UTC).isoformat(),
    )
    state = reloaded["sources"]
    assert state["Limited A (Workable)"]["cooldownReason"] == "http_429"
    assert state["Limited B (Workable)"]["cooldownReason"] == "http_429"
    state.pop("Good Studios (Workable)", None)

    deps.fetched_urls.clear()

    def _fetch_second(
        url: str,
        fetch_text: Callable[[str, int], str],
        timeout_s: int,
        retries: int,
        backoff_s: float,
        **_kwargs: Any,
    ) -> str:
        if "good-board" not in url:
            raise AssertionError(f"rate-limited board was fetched again: {url}")
        return deps.fetch_with_retries(url, fetch_text, timeout_s, retries, backoff_s)

    monkeypatch.setattr(json_feed_runner, "fetch_with_retries", _fetch_second)

    rows = _run(deps, source_state_rows=state)

    assert rows
    assert all("good-board" in url for url in deps.fetched_urls)
    captured = deps.diagnostics["workable_sources"]
    skipped = [detail for detail in captured["details"] if detail["status"] == "excluded"]
    assert len(skipped) == 2
    assert {detail["cacheDecision"] for detail in skipped} == {"cooldown_skip"}
    assert {detail["cacheDecisionReason"] for detail in skipped} == {"rate_limit_cooldown"}
    assert captured["family_status"] == "partial"


@pytest.mark.parametrize(
    "error_text",
    ["Too Many Requests", "HTTP 429 Too Many Requests"],
)
def test_workable_rate_limit_quarantine_reason_is_consistent_for_both_error_shapes(
    error_text: str,
) -> None:
    now = datetime.now(UTC)
    entry = {
        "quarantinedUntilAt": (now + timedelta(minutes=30)).isoformat(),
        "lastError": error_text,
    }
    decision = get_incremental_cache_decision(
        "Limited A (Workable)",
        {"Limited A (Workable)": entry},
        adapter="workable",
        respect_quarantine=True,
    )
    assert decision == {
        "cacheDecision": "cooldown_skip",
        "cacheDecisionReason": "rate_limit_cooldown",
    }


def test_workable_cooldown_reason_survives_reload_without_429_error_text() -> None:
    now = datetime.now(UTC)
    payload = {
        "sources": {
            "Limited A (Workable)": {
                "quarantinedUntilAt": (now + timedelta(minutes=30)).isoformat(),
                "lastError": "upstream unavailable",
                "cooldownReason": "http_429",
            }
        }
    }
    reloaded = normalize_source_state_payload(payload, updated_at=now.isoformat())
    entry = reloaded["sources"]["Limited A (Workable)"]
    assert entry["cooldownReason"] == "http_429"
    decision = get_incremental_cache_decision(
        "Limited A (Workable)",
        reloaded["sources"],
        adapter="workable",
        respect_quarantine=True,
    )
    assert decision == {
        "cacheDecision": "cooldown_skip",
        "cacheDecisionReason": "rate_limit_cooldown",
    }
