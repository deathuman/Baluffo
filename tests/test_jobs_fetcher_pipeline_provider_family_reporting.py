"""Runner-level payload pins for JSON-feed family status and partial failure."""

from __future__ import annotations

from typing import Any

import pytest

from src.jobs.adapters.plugins.provider_api import json_feed as json_feed_module
from src.jobs.common import diagnostics

_TIMING_KEYS = {"startedAt", "finishedAt", "durationMs", "fetchMs", "parseMs"}
_PAGINATION_KEYS = {
    "pagesFetched",
    "totalReported",
    "collectedCount",
    "paginationTruncated",
    "paginationPagesNotFetched",
    "paginationRemainingCount",
}


def _without_timing(payload: dict[str, Any], *, strip_pagination: bool = True) -> dict[str, Any]:
    stable = dict(payload)
    dropped = _TIMING_KEYS | (_PAGINATION_KEYS if strip_pagination else set())
    stable["details"] = [
        {key: value for key, value in detail.items() if key not in dropped}
        for detail in payload["details"]
    ]
    return stable


def _run_family_case(
    monkeypatch: pytest.MonkeyPatch,
    boards: list[str],
    failures: dict[str, str],
    *,
    cooldown: bool = False,
    strip_pagination: bool = True,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    entries = [
        {"name": board, "studio": board, "api_url": f"https://example.test/{board}"}
        for board in boards
    ]
    state: dict[str, dict[str, object]] | None = (
        {board: {"quarantinedUntilAt": "2999-01-01T00:00:00+00:00"} for board in boards}
        if cooldown
        else None
    )

    def fake_fetch(url: str, *_args: Any, **_kwargs: Any) -> str:
        for key, message in failures.items():
            if key in url:
                raise RuntimeError(message)
        return "{}"

    def parse(source: dict[str, object], _payload: Any, studio: str):
        if str(source["name"]).startswith("ok"):
            return (
                [
                    {
                        "title": "Engineer",
                        "company": studio,
                        "jobLink": f"https://example.test/{source['name']}",
                    }
                ],
                {"rawCount": 1, "keptCount": 1, "droppedCount": 0},
            )
        return ([], {"rawCount": 0, "keptCount": 0, "droppedCount": 0})

    monkeypatch.setattr(json_feed_module, "registry_entries", lambda _adapter: entries)
    monkeypatch.setattr(json_feed_module, "fetch_with_retries", fake_fetch)
    monkeypatch.setattr(diagnostics, "SOURCE_DIAGNOSTICS", {})
    jobs = json_feed_module._run_json_feed_sources(
        adapter_name="lever",
        registry_adapter="lever",
        default_error="missing board_url",
        build_url=lambda source: str(source["api_url"]),
        parse_payload_with_stats=parse,
        fetch_text=lambda _url, _timeout: "",
        timeout_s=5,
        retries=0,
        backoff_s=0.0,
        source_state_rows=state,
        force_refresh_all=not cooldown,
    )
    return jobs, _without_timing(
        diagnostics.SOURCE_DIAGNOSTICS["lever_sources"],
        strip_pagination=strip_pagination,
    )


def test_family_details_report_pagination_fields(monkeypatch: pytest.MonkeyPatch) -> None:
    _jobs, payload = _run_family_case(
        monkeypatch,
        ["ok-a", "bad-b"],
        {"bad-b": "HTTP 503 b"},
        strip_pagination=False,
    )

    ok_detail, bad_detail = payload["details"]
    assert ok_detail["pagesFetched"] == 1
    assert ok_detail["totalReported"] == 1
    assert ok_detail["collectedCount"] == 1
    assert ok_detail["paginationTruncated"] is False
    assert bad_detail["pagesFetched"] == 0
    assert bad_detail["totalReported"] == 0
    assert bad_detail["collectedCount"] == 0
    assert bad_detail["paginationTruncated"] is False


def test_one_board_success_omits_partial_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    jobs, payload = _run_family_case(monkeypatch, ["ok-a"], {})

    assert [job["title"] for job in jobs] == ["Engineer"]
    assert payload == {
        "adapter": "lever",
        "studio": "multiple",
        "providerUrl": "",
        "details": [
            {
                "adapter": "lever",
                "studio": "ok-a",
                "name": "ok-a",
                "status": "ok",
                "fetchedCount": 1,
                "keptCount": 1,
                "error": "",
                "providerUrl": "https://example.test/ok-a",
                "boardTimeoutMs": 48944,
                "cacheDecision": "run_now",
                "cacheDecisionReason": "force_refresh_all",
                "rawCount": 1,
                "outcome": "ok",
                "sourceFetchConcurrency": 1,
            }
        ],
        "partialErrors": [],
    }
    assert "partialFailure" not in payload
    assert "familyStatus" not in payload


def test_all_boards_failed_reports_failed_family(monkeypatch: pytest.MonkeyPatch) -> None:
    jobs, payload = _run_family_case(
        monkeypatch,
        ["bad-a", "bad-b"],
        {"bad-a": "HTTP 500 a", "bad-b": "HTTP 503 b"},
    )

    assert jobs == []
    assert payload == {
        "adapter": "lever",
        "studio": "multiple",
        "providerUrl": "https://example.test/bad-a",
        "details": [
            {
                "adapter": "lever",
                "studio": "bad-a",
                "name": "bad-a",
                "status": "error",
                "fetchedCount": 0,
                "keptCount": 0,
                "error": "HTTP 500 a",
                "providerUrl": "https://example.test/bad-a",
                "boardTimeoutMs": 48944,
                "cacheDecision": "run_now",
                "cacheDecisionReason": "force_refresh_all",
                "outcome": "failed",
                "sourceFetchConcurrency": 2,
            },
            {
                "adapter": "lever",
                "studio": "bad-b",
                "name": "bad-b",
                "status": "error",
                "fetchedCount": 0,
                "keptCount": 0,
                "error": "HTTP 503 b",
                "providerUrl": "https://example.test/bad-b",
                "boardTimeoutMs": 48944,
                "cacheDecision": "run_now",
                "cacheDecisionReason": "force_refresh_all",
                "outcome": "failed",
                "sourceFetchConcurrency": 2,
            },
        ],
        "partialErrors": ["lever:bad-a: HTTP 500 a", "lever:bad-b: HTTP 503 b"],
        "partialFailure": {
            "summary": "2/2 boards failed",
            "failedBoards": 2,
            "totalBoards": 2,
            "succeededBoards": 0,
            "skippedBoards": 0,
            "rateLimitedBoards": 0,
            "http429Count": 0,
        },
        "familyStatus": "failed",
    }


def test_success_plus_error_reports_partial_family(monkeypatch: pytest.MonkeyPatch) -> None:
    jobs, payload = _run_family_case(
        monkeypatch,
        ["ok-a", "bad-b"],
        {"bad-b": "HTTP 503 b"},
    )

    assert [job["title"] for job in jobs] == ["Engineer"]
    assert payload == {
        "adapter": "lever",
        "studio": "multiple",
        "providerUrl": "https://example.test/bad-b",
        "details": [
            {
                "adapter": "lever",
                "studio": "ok-a",
                "name": "ok-a",
                "status": "ok",
                "fetchedCount": 1,
                "keptCount": 1,
                "error": "",
                "providerUrl": "https://example.test/ok-a",
                "boardTimeoutMs": 48944,
                "cacheDecision": "run_now",
                "cacheDecisionReason": "force_refresh_all",
                "rawCount": 1,
                "outcome": "ok",
                "sourceFetchConcurrency": 2,
            },
            {
                "adapter": "lever",
                "studio": "bad-b",
                "name": "bad-b",
                "status": "error",
                "fetchedCount": 0,
                "keptCount": 0,
                "error": "HTTP 503 b",
                "providerUrl": "https://example.test/bad-b",
                "boardTimeoutMs": 48944,
                "cacheDecision": "run_now",
                "cacheDecisionReason": "force_refresh_all",
                "outcome": "failed",
                "sourceFetchConcurrency": 2,
            },
        ],
        "partialErrors": ["lever:bad-b: HTTP 503 b"],
        "partialFailure": {
            "summary": "1/2 boards failed",
            "failedBoards": 1,
            "totalBoards": 2,
            "succeededBoards": 1,
            "skippedBoards": 0,
            "rateLimitedBoards": 0,
            "http429Count": 0,
        },
        "familyStatus": "partial",
    }


def test_cooldown_without_errors_reports_partial_without_partial_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    jobs, payload = _run_family_case(
        monkeypatch,
        ["cool-a", "cool-b"],
        {},
        cooldown=True,
    )

    assert jobs == []
    assert payload == {
        "adapter": "lever",
        "studio": "multiple",
        "providerUrl": "",
        "details": [
            {
                "adapter": "lever",
                "studio": "cool-a",
                "name": "cool-a",
                "status": "excluded",
                "fetchedCount": 0,
                "keptCount": 0,
                "error": "circuit_breaker_active",
                "providerUrl": "https://example.test/cool-a",
                "boardTimeoutMs": 48944,
                "cacheDecision": "cooldown_skip",
                "cacheDecisionReason": "circuit_breaker_active",
                "exclusionReason": "cache_circuit_breaker_active",
                "outcome": "skipped",
                "sourceFetchConcurrency": 2,
            },
            {
                "adapter": "lever",
                "studio": "cool-b",
                "name": "cool-b",
                "status": "excluded",
                "fetchedCount": 0,
                "keptCount": 0,
                "error": "circuit_breaker_active",
                "providerUrl": "https://example.test/cool-b",
                "boardTimeoutMs": 48944,
                "cacheDecision": "cooldown_skip",
                "cacheDecisionReason": "circuit_breaker_active",
                "exclusionReason": "cache_circuit_breaker_active",
                "outcome": "skipped",
                "sourceFetchConcurrency": 2,
            },
        ],
        "partialErrors": [],
        "familyStatus": "partial",
    }
    assert "partialFailure" not in payload


def test_mixed_http_429_reports_rate_and_failure_counts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    jobs, payload = _run_family_case(
        monkeypatch,
        ["ok-a", "limit-b", "bad-c"],
        {"limit-b": "HTTP 429 limit", "bad-c": "HTTP 503 down"},
    )

    assert [job["title"] for job in jobs] == ["Engineer"]
    assert payload == {
        "adapter": "lever",
        "studio": "multiple",
        "providerUrl": "https://example.test/limit-b",
        "details": [
            {
                "adapter": "lever",
                "studio": "ok-a",
                "name": "ok-a",
                "status": "ok",
                "fetchedCount": 1,
                "keptCount": 1,
                "error": "",
                "providerUrl": "https://example.test/ok-a",
                "boardTimeoutMs": 48944,
                "cacheDecision": "run_now",
                "cacheDecisionReason": "force_refresh_all",
                "rawCount": 1,
                "outcome": "ok",
                "sourceFetchConcurrency": 3,
            },
            {
                "adapter": "lever",
                "studio": "limit-b",
                "name": "limit-b",
                "status": "error",
                "fetchedCount": 0,
                "keptCount": 0,
                "error": "HTTP 429 limit",
                "providerUrl": "https://example.test/limit-b",
                "boardTimeoutMs": 48944,
                "cacheDecision": "run_now",
                "cacheDecisionReason": "force_refresh_all",
                "outcome": "failed",
                "sourceFetchConcurrency": 3,
            },
            {
                "adapter": "lever",
                "studio": "bad-c",
                "name": "bad-c",
                "status": "error",
                "fetchedCount": 0,
                "keptCount": 0,
                "error": "HTTP 503 down",
                "providerUrl": "https://example.test/bad-c",
                "boardTimeoutMs": 48944,
                "cacheDecision": "run_now",
                "cacheDecisionReason": "force_refresh_all",
                "outcome": "failed",
                "sourceFetchConcurrency": 3,
            },
        ],
        "partialErrors": ["lever:limit-b: HTTP 429 limit", "lever:bad-c: HTTP 503 down"],
        "partialFailure": {
            "summary": "2/3 boards failed (1 HTTP 429)",
            "failedBoards": 2,
            "totalBoards": 3,
            "succeededBoards": 1,
            "skippedBoards": 0,
            "rateLimitedBoards": 1,
            "http429Count": 1,
        },
        "familyStatus": "partial",
    }
