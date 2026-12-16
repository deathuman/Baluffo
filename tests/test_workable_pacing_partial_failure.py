"""Workable request pacing, Retry-After backoff, and partial-failure warnings."""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from typing import Any

import pytest

from src.jobs.adapters import provider_api
from src.jobs.adapters.plugins.provider_api import json_feed as json_feed_runner
from tests.helpers.job_fixtures import _fixture


class _NoopPacer:
    def wait(self) -> None:
        return None


class _Deps:
    def __init__(self) -> None:
        self._registry: dict[str, list[dict[str, Any]]] = {}
        self._responses: dict[str, str] = {}
        self.diagnostics: dict[str, dict[str, Any]] = {}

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
    return value


def test_workable_spec_serializes_paced_requests_and_passes_retry_after_hook(
    deps: _Deps,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spec = json_feed_runner.JSON_FEED_SPECS["workable"]
    assert spec.source_fetch_concurrency == 1
    assert spec.request_min_interval_s == 1.0
    assert spec.honor_retry_after is True
    accounts = ("board-a", "board-b", "board-c")
    deps.set_registry_entries(
        "workable",
        [{"account": account, "studio": account, "name": account} for account in accounts],
    )
    for account in accounts:
        deps.set_response(
            f"https://apply.workable.com/api/v1/widget/accounts/{account}?details=true",
            {"jobs": []},
        )

    pacer_intervals: list[float] = []
    pacer_waits = 0

    class _FakePacer:
        def __init__(self, interval_s: float) -> None:
            pacer_intervals.append(interval_s)

        def wait(self) -> None:
            nonlocal pacer_waits
            pacer_waits += 1

    monkeypatch.setattr(json_feed_runner, "_RequestPacer", _FakePacer)
    active = 0
    peak = 0
    hooks: list[Callable[[Exception], float] | None] = []

    def _fetch_with_retries(
        url: str,
        fetch_text: Callable[[str, int], str],
        timeout_s: int,
        retries: int,
        backoff_s: float,
        capture_headers: dict[str, str] | None = None,
        retry_after: Callable[[Exception], float] | None = None,
    ) -> str:
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        try:
            hooks.append(retry_after)
            return deps.fetch_with_retries(
                url, fetch_text, timeout_s, retries, backoff_s, capture_headers
            )
        finally:
            active -= 1

    monkeypatch.setattr(json_feed_runner, "fetch_with_retries", _fetch_with_retries)

    rows = provider_api.run_workable_sources_source(
        fetch_text=lambda _url, _timeout: "",
        timeout_s=5,
        retries=1,
        backoff_s=0.0,
    )

    assert rows == []
    assert peak == 1
    assert pacer_intervals == [1.0]
    assert pacer_waits == len(accounts)
    assert len(hooks) == len(accounts)
    assert all(callable(hook) for hook in hooks)
    details = deps.diagnostics["workable_sources"]["details"]
    assert {detail["sourceFetchConcurrency"] for detail in details} == {1}


def test_workable_retry_after_parser_and_429_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    from src.jobs.common import fetch as fetch_mod
    from src.jobs.common.http import HttpStatusError

    assert (
        json_feed_runner._retry_after_seconds(
            HttpStatusError(429, "https://example.test", headers={"retry-after": ["12"]})
        )
        == 12.0
    )
    assert (
        json_feed_runner._retry_after_seconds(
            HttpStatusError(429, "https://example.test", headers={"retry-after": ["86400"]})
        )
        == json_feed_runner._RETRY_AFTER_CAP_S
    )
    assert (
        json_feed_runner._retry_after_seconds(
            HttpStatusError(429, "https://example.test", headers={"retry-after": ["bogus"]})
        )
        == 0.0
    )
    http_date = format_datetime(datetime.now(UTC) + timedelta(seconds=30), usegmt=True)
    date_delay = json_feed_runner._retry_after_seconds(
        HttpStatusError(429, "https://example.test", headers={"retry-after": [http_date]})
    )
    assert 0.0 < date_delay <= 30.0

    calls: list[str] = []
    sleeps: list[float] = []

    def _fetch_text(url: str, timeout_s: int) -> str:
        _ = timeout_s
        calls.append(url)
        if len(calls) == 1:
            raise HttpStatusError(429, url, headers={"retry-after": ["3"]})
        return json.dumps({"jobs": []})

    monkeypatch.setattr(json_feed_runner, "fetch_with_retries", fetch_mod.fetch_with_retries)
    monkeypatch.setattr(fetch_mod.time, "sleep", sleeps.append)

    payload = json_feed_runner._fetch_json_feed_payload(
        "https://apply.workable.com/api/v1/widget/accounts/hutch?details=true",
        json_feed_runner.JSON_FEED_SPECS["workable"],
        _fetch_text,
        timeout_s=5,
        retries=1,
        backoff_s=0.0,
        retry_after=json_feed_runner._retry_after_seconds,
    )

    assert payload == {"jobs": []}
    assert len(calls) == 2
    assert sleeps == [3.0]


def test_workable_partial_failure_reports_board_count_and_429_warning(
    deps: _Deps,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    deps.set_registry_entries(
        "workable",
        [
            {
                "account": "good-board",
                "studio": "Good Studios",
                "name": "Good Studios (Workable)",
            },
            {"account": "limited-a", "studio": "Limited A", "name": "Limited A (Workable)"},
            {"account": "limited-b", "studio": "Limited B", "name": "Limited B (Workable)"},
        ],
    )
    deps.set_response(
        "https://apply.workable.com/api/v1/widget/accounts/good-board?details=true",
        json.loads(_fixture("workable_jobs.json")),
    )

    def _fetch_with_retries(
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

    monkeypatch.setattr(json_feed_runner, "_RequestPacer", lambda _interval: _NoopPacer())
    monkeypatch.setattr(json_feed_runner, "fetch_with_retries", _fetch_with_retries)

    rows = provider_api.run_workable_sources_source(
        fetch_text=lambda _url, _timeout: "",
        timeout_s=5,
        retries=0,
        backoff_s=0.0,
    )

    assert len(rows) > 0
    captured = deps.diagnostics["workable_sources"]
    assert len(captured["partial_errors"]) == 2
    assert captured["partial_failure"] == {
        "summary": "2/3 boards failed (2 HTTP 429)",
        "failedBoards": 2,
        "totalBoards": 3,
        "succeededBoards": 1,
        "skippedBoards": 0,
        "rateLimitedBoards": 2,
        "http429Count": 2,
    }


def test_workable_missing_account_counts_as_partial_failure(
    deps: _Deps,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    deps.set_registry_entries(
        "workable",
        [
            {"account": "good-board", "studio": "Good", "name": "Good (Workable)"},
            {"studio": "Missing A", "name": "Missing A (Workable)"},
            {"studio": "Missing B", "name": "Missing B (Workable)"},
        ],
    )
    deps.set_response(
        "https://apply.workable.com/api/v1/widget/accounts/good-board?details=true",
        json.loads(_fixture("workable_jobs.json")),
    )
    monkeypatch.setattr(json_feed_runner, "_RequestPacer", lambda _interval: _NoopPacer())

    rows = provider_api.run_workable_sources_source(
        fetch_text=lambda _url, _timeout: "",
        timeout_s=5,
        retries=0,
        backoff_s=0.0,
    )

    assert len(rows) > 0
    captured = deps.diagnostics["workable_sources"]
    assert len(captured["partial_errors"]) == 2
    assert all("missing account/api_url" in err for err in captured["partial_errors"])
    assert captured["partial_failure"] == {
        "summary": "2/3 boards failed",
        "failedBoards": 2,
        "totalBoards": 3,
        "succeededBoards": 1,
        "skippedBoards": 0,
        "rateLimitedBoards": 0,
        "http429Count": 0,
    }


def test_request_pacer_waits_for_remaining_interval(monkeypatch: pytest.MonkeyPatch) -> None:
    clock = [100.0]
    sleeps: list[float] = []

    def _monotonic() -> float:
        return clock[0]

    def _sleep(seconds: float) -> None:
        sleeps.append(seconds)
        clock[0] += seconds

    monkeypatch.setattr(json_feed_runner.time, "monotonic", _monotonic)
    monkeypatch.setattr(json_feed_runner.time, "sleep", _sleep)
    pacer = json_feed_runner._RequestPacer(1.0)

    pacer.wait()
    clock[0] += 0.25
    pacer.wait()
    clock[0] += 0.1
    pacer.wait()

    assert sleeps == [pytest.approx(0.75), pytest.approx(0.9)]
