"""Browser fallback cooldown uses the configured duration and one attempt per source run."""

from __future__ import annotations

from datetime import datetime, timedelta

import pytest

from src.jobs.adapters.static_listing_rows import _rendered_json_capture
from src.jobs.adapters.static_listing_runner import StaticFetchRunner
from src.jobs.adapters.static_runtime import StaticRunDeps
from src.jobs.common.browser_fallback_policy import (
    DEFAULT_BROWSER_FALLBACK_COOLDOWN_MINUTES,
    SOURCE_BROWSER_FALLBACK_COOLDOWN_REASON,
    configured_browser_fallback_cooldown_minutes,
)
from src.jobs.state_source_state import update_source_state_rows
from tests.jobs_static.test_static_zero_kept_guard import _make_static_context

_SOURCE_NAME = "Configured Cooldown Studio"
_FINISHED_AT = "2099-12-18T10:00:00+00:00"


def test_configured_browser_fallback_cooldown_duration_is_persisted() -> None:
    assert configured_browser_fallback_cooldown_minutes({}) == (
        DEFAULT_BROWSER_FALLBACK_COOLDOWN_MINUTES
    )
    assert (
        configured_browser_fallback_cooldown_minutes({"browserFallbackCooldownMinutes": 90}) == 90
    )
    report = {
        "name": _SOURCE_NAME,
        "status": "error",
        "adapter": "static",
        "fetchedCount": 1,
        "keptCount": 0,
        "error": "HTTP 403 Forbidden",
        "browserFallbackAttempted": True,
        "browserFallbackTrigger": "403",
        "details": [],
    }
    rows = update_source_state_rows(
        source_state_rows={_SOURCE_NAME: {}},
        source_reports=[report],
        canonical_rows=[],
        finished_at=_FINISHED_AT,
        circuit_breaker_failures=0,
        circuit_breaker_cooldown_minutes=30,
        browser_fallback_cooldown_minutes=90,
    )
    entry = rows[_SOURCE_NAME]
    until = datetime.fromisoformat(str(entry["browserFallbackCooldownUntilAt"]))
    assert until == datetime.fromisoformat(_FINISHED_AT) + timedelta(minutes=90)
    assert entry["browserFallbackCooldownReason"] == "403"


def _runner_with_browser(try_playwright) -> StaticFetchRunner:
    ctx = _make_static_context(fetch_text=lambda _url, _timeout: "")
    ctx.run_deps = StaticRunDeps(
        fetch_text=ctx.run_deps.fetch_text,
        timeout_s=5,
        retries=0,
        backoff_s=0.0,
        try_playwright=try_playwright,
    )
    return StaticFetchRunner(ctx)


def test_multi_page_source_run_stops_the_second_browser_fallback() -> None:
    calls: list[str] = []

    def try_playwright(url: str, _timeout: int) -> tuple[str, str]:
        calls.append(url)
        return "<html>rendered</html>", ""

    runner = _runner_with_browser(try_playwright)
    first = runner._sync_browser_fallback("https://studio.test/p1", "HTTP 403 Forbidden")
    assert first[0] == "<html>rendered</html>"
    assert first[1] is True

    with pytest.raises(RuntimeError):
        runner._sync_browser_fallback("https://studio.test/p2", "HTTP 403 Forbidden")

    assert calls == ["https://studio.test/p1"]
    assert runner.entry_report["browserFallbackSkippedReason"] == (
        SOURCE_BROWSER_FALLBACK_COOLDOWN_REASON
    )


def test_guarded_plugin_browser_fallback_allows_only_one_attempt_per_source_run() -> None:
    calls: list[str] = []

    def try_playwright(url: str, _timeout: int) -> tuple[str, str]:
        calls.append(url)
        return "<html>rendered</html>", ""

    ctx = _make_static_context()
    ctx.run_deps = StaticRunDeps(
        fetch_text=ctx.run_deps.fetch_text,
        timeout_s=5,
        retries=0,
        backoff_s=0.0,
        try_playwright=try_playwright,
    )
    guarded = ctx.guarded_try_playwright()
    assert guarded is not None
    assert guarded("https://studio.test/p1", 5)[0] == "<html>rendered</html>"
    second_html, second_error = guarded("https://studio.test/p2", 5)
    assert second_html == ""
    assert SOURCE_BROWSER_FALLBACK_COOLDOWN_REASON in second_error
    assert calls == ["https://studio.test/p1"]
    assert ctx.entry_report["browserFallbackSkippedReason"] == (
        SOURCE_BROWSER_FALLBACK_COOLDOWN_REASON
    )


def test_rendered_json_capture_blocks_later_fallback_lanes_in_one_source_run() -> None:
    json_calls: list[str] = []
    html_calls: list[str] = []

    def try_playwright_json(url: str, _timeout: int):
        json_calls.append(url)
        return "<html>captured</html>", "", [("https://studio.test/api", "{}")]

    def try_playwright(url: str, _timeout: int) -> tuple[str, str]:
        html_calls.append(url)
        return "<html>rendered</html>", ""

    ctx = _make_static_context()
    ctx.run_deps = StaticRunDeps(
        fetch_text=ctx.run_deps.fetch_text,
        timeout_s=5,
        retries=0,
        backoff_s=0.0,
        try_playwright=try_playwright,
        try_playwright_json=try_playwright_json,
    )
    html, error, payloads = _rendered_json_capture(ctx, "https://studio.test/p1")
    assert html == "<html>captured</html>"
    assert error == ""
    assert len(payloads) == 1
    assert ctx.entry_report["browserFallbackAttempted"] is True

    html2, error2, payloads2 = _rendered_json_capture(ctx, "https://studio.test/p2")
    assert (html2, error2, payloads2) == ("", "", [])
    guarded = ctx.guarded_try_playwright()
    assert guarded is not None
    assert guarded("https://studio.test/p3", 5)[0] == ""

    assert json_calls == ["https://studio.test/p1"]
    assert html_calls == []
    assert ctx.entry_report["browserFallbackSkippedReason"] == (
        SOURCE_BROWSER_FALLBACK_COOLDOWN_REASON
    )


def test_html_fallback_blocks_rendered_json_capture_in_one_source_run() -> None:
    json_calls: list[str] = []
    html_calls: list[str] = []

    def try_playwright_json(url: str, _timeout: int):
        json_calls.append(url)
        return "<html>captured</html>", "", [("https://studio.test/api", "{}")]

    def try_playwright(url: str, _timeout: int) -> tuple[str, str]:
        html_calls.append(url)
        return "<html>rendered</html>", ""

    ctx = _make_static_context()
    ctx.run_deps = StaticRunDeps(
        fetch_text=ctx.run_deps.fetch_text,
        timeout_s=5,
        retries=0,
        backoff_s=0.0,
        try_playwright=try_playwright,
        try_playwright_json=try_playwright_json,
    )
    guarded = ctx.guarded_try_playwright()
    assert guarded is not None
    assert guarded("https://studio.test/p1", 5)[0] == "<html>rendered</html>"

    assert _rendered_json_capture(ctx, "https://studio.test/p2") == ("", "", [])
    assert html_calls == ["https://studio.test/p1"]
    assert json_calls == []
    assert ctx.entry_report["browserFallbackSkippedReason"] == (
        SOURCE_BROWSER_FALLBACK_COOLDOWN_REASON
    )
