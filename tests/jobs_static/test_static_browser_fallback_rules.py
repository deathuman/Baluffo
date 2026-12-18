from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pytest

import src.jobs.state_source_state as jobs_state
from src.jobs.adapters.plugins.static._runner import SimpleStaticPlugin, _fetch_html
from src.jobs.adapters.static_listing_plugin import _should_try_listing_browser_fallback
from src.jobs.adapters.static_runtime import StaticRunDeps, StaticSourceContext
from src.jobs.adapters.static_runtime_support import (
    StaticHtmlFetcher,
    StaticSourceRuntimeConfig,
    build_static_entry_report,
)
from src.jobs.common.browser_fallback_policy import (
    browser_fallback_decision,
    is_http_5xx_error,
    is_json_api_url,
)


def test_static_browser_fallback_keeps_403_and_blocks_non_browser_failures() -> None:
    url = "https://studio.example/careers"
    assert _should_try_listing_browser_fallback(url, "HTTP 403 Forbidden") == (True, "403")
    assert _should_try_listing_browser_fallback(url, "Network error: getaddrinfo failed") == (
        False,
        "dns_error",
    )
    assert _should_try_listing_browser_fallback(
        url, "HTTPSConnectionPool: [SSL: CERTIFICATE_VERIFY_FAILED] certificate verify failed"
    ) == (False, "ssl_certificate_error")
    assert _should_try_listing_browser_fallback(url, "HTTP 503 Service Unavailable") == (
        False,
        "http_5xx",
    )
    for shape in (
        "Request failed with 500",
        "HTTPError: 502",
        "upstream returned 503",
        "HTTP response 500",
        "upstream: 503",
        "Error 500",
    ):
        assert is_http_5xx_error(shape)
        assert _should_try_listing_browser_fallback(url, shape) == (False, "http_5xx")
    assert _should_try_listing_browser_fallback(
        "https://studio.example/api/jobs?format=json", "HTTP 403 Forbidden"
    ) == (False, "json_api_url")
    assert is_json_api_url("https://studio.example/careers/api/jobs")
    assert is_json_api_url("https://studio.example/jobs.json")
    assert not is_json_api_url("https://studio.example/careers")


def test_plugin_fetch_fallback_never_starts_browser_for_non_fixable_errors() -> None:
    calls: list[str] = []
    spec = SimpleStaticPlugin(
        source_id="demo",
        default_company="Demo",
        playwright_on_fetch_error=True,
    )

    def try_playwright(url: str, _timeout: int) -> tuple[str, str]:
        calls.append(url)
        return "<html>rendered</html>", ""

    def fetch_raises(exc: Exception, url: str):
        def _fetch(_page_url: str, _timeout: int) -> str:
            raise exc

        return _fetch

    source_row: dict[str, Any] = {"name": "Demo", "id": "demo"}
    cases = [
        (
            "https://studio.example/careers",
            RuntimeError("HTTP 403 Forbidden"),
            True,
        ),
        (
            "https://studio.example/careers",
            RuntimeError("Network error: getaddrinfo failed"),
            False,
        ),
        (
            "https://studio.example/careers",
            RuntimeError(
                "Network error: [SSL: CERTIFICATE_VERIFY_FAILED] certificate verify failed"
            ),
            False,
        ),
        (
            "https://studio.example/careers",
            RuntimeError("HTTP 500 Internal Server Error"),
            False,
        ),
        (
            "https://studio.example/api/jobs",
            RuntimeError("HTTP 403 Forbidden"),
            False,
        ),
    ]
    for url, exc, expected_call in cases:
        calls.clear()
        html = _fetch_html(
            fetch_raises(exc, url),
            url,
            5,
            dict(source_row),
            spec,
            try_playwright,
        )
        assert bool(calls) is expected_call, (url, str(exc))
        assert bool(html) is expected_call


def test_source_browser_fallback_cooldown_persists_and_skips_next_run() -> None:
    finished_at = "2099-12-18T10:00:00+00:00"
    report = {
        "name": "Demo Studio Careers",
        "status": "error",
        "adapter": "static",
        "fetchedCount": 1,
        "keptCount": 0,
        "error": "HTTP 403 Forbidden",
        "browserFallbackAttempted": True,
        "browserFallbackTrigger": "403",
        "details": [],
    }
    rows = jobs_state.update_source_state_rows(
        source_state_rows={"Demo Studio Careers": {}},
        source_reports=[report],
        canonical_rows=[],
        finished_at=finished_at,
        circuit_breaker_failures=0,
        circuit_breaker_cooldown_minutes=30,
    )
    normalized = jobs_state.normalize_source_state_payload(
        {"sources": rows}, updated_at=finished_at
    )
    entry = normalized["sources"]["Demo Studio Careers"]
    assert entry["browserFallbackCooldownUntilAt"]
    assert entry["browserFallbackCooldownReason"] == "403"

    blocked, reason = _should_try_listing_browser_fallback(
        "https://studio.example/careers",
        "HTTP 403 Forbidden",
        source_state=entry,
    )
    assert (blocked, reason) == (False, "source_cooldown_active")

    expired = datetime(2100, 1, 1, tzinfo=UTC)
    assert browser_fallback_decision(
        "https://studio.example/careers",
        "HTTP 403 Forbidden",
        source_state=entry,
        now=expired,
    ) == (True, "403")


@pytest.mark.parametrize(
    ("url", "expected_reason"),
    [
        ("https://studio.example/api/jobs", "json_api_url"),
        ("https://studio.example/jobs.json", "json_api_url"),
    ],
)
def test_guarded_static_playwright_blocks_json_api_urls(url: str, expected_reason: str) -> None:
    calls: list[str] = []

    def try_playwright(target: str, _timeout: int) -> tuple[str, str]:
        calls.append(target)
        return "<html></html>", ""

    source_name = "Static Rule Studio"
    source: dict[str, Any] = {"name": source_name, "company": source_name, "pages": [url]}
    run_deps = StaticRunDeps(
        fetch_text=lambda _url, _timeout: "",
        timeout_s=5,
        retries=0,
        backoff_s=0.0,
        try_playwright=try_playwright,
    )
    runtime_config = StaticSourceRuntimeConfig(
        static_profile="standard",
        static_detail_concurrency=1,
        static_source_time_budget_s=30,
        low_yield_detail_cap=10,
        very_low_yield_detail_cap=3,
        uncapped_deep_static=False,
        listing_only_hosts=[],
        default_path_tokens=[],
        default_query_keys=[],
    )
    ctx = StaticSourceContext(
        run_deps=run_deps,
        runtime_config=runtime_config,
        html_fetcher=StaticHtmlFetcher(
            fetch_text=run_deps.fetch_text,
            timeout_s=5,
            retries=0,
            backoff_s=0.0,
        ),
        source=source,
        source_name=source_name,
        company=source_name,
        pages=[url],
        entry_report=build_static_entry_report(
            source=source,
            source_name=source_name,
            pages=[url],
            company=source_name,
        ),
        state_entry={},
        selected_source_count=1,
        jobs=[],
        warnings=[],
        errors=[],
        details=[],
    )
    guarded = ctx.guarded_try_playwright()
    assert guarded is not None
    assert guarded(url, 5) == ("", f"browser fallback skipped ({expected_reason})")
    assert calls == []
    assert ctx.entry_report["browserFallbackSkippedReason"] == expected_reason
