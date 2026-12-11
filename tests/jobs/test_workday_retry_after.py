"""Workday 429 responses must honor the Retry-After delay."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from email.message import Message
from email.utils import format_datetime
from typing import Any
from urllib.error import HTTPError

import pytest

from src.jobs import transport
from src.jobs.adapters import provider_structured_listing as runner
from src.jobs.common import fetch as fetch_mod
from src.jobs.common.http import HttpStatusError, default_fetch_text

ENDPOINT = "https://meowwolf.wd1.myworkdayjobs.com/wday/cxs/meowwolf/MeowWolf/jobs"
BOARD_URL = "https://meowwolf.wd1.myworkdayjobs.com/MeowWolf"


class _Response:
    def __init__(self, payload: dict[str, Any]) -> None:
        self._payload = json.dumps(payload).encode("utf-8")

    def __enter__(self) -> _Response:
        return self

    def __exit__(self, *_args: object) -> None:
        return None

    def read(self) -> bytes:
        return self._payload


def test_a_429_retry_after_delay_is_honored(monkeypatch: pytest.MonkeyPatch) -> None:
    sleeps: list[float] = []
    calls: list[str] = []

    class _Opener:
        def open(self, request: Any, timeout: int) -> _Response:
            _ = timeout
            calls.append(request.full_url)
            if len(calls) == 1:
                headers = Message()
                headers["Retry-After"] = "7"
                raise HTTPError(request.full_url, 429, "Too Many Requests", headers, None)
            return _Response(
                {
                    "total": 1,
                    "jobPostings": [{"title": "Role", "externalPath": "/job/Role"}],
                }
            )

    monkeypatch.setattr(runner, "_build_cxs_opener", lambda _context: _Opener())
    monkeypatch.setattr(runner.time, "sleep", sleeps.append)

    page = runner._fetch_workday_cxs_page(
        endpoint=ENDPOINT,
        payload={"limit": 20, "offset": 0},
        timeout_s=5,
        retries=1,
        backoff_s=0.0,
    )

    assert page["total"] == 1
    assert calls == [ENDPOINT, ENDPOINT]
    assert sleeps == [7.0]


@pytest.mark.parametrize(
    ("value", "expected"),
    [("", 0.0), ("bogus", 0.0), ("0", 0.0), ("-5", 0.0)],
)
def test_retry_after_values(value: str, expected: float) -> None:
    headers = Message()
    if value:
        headers["Retry-After"] = value

    assert runner._retry_after_seconds(headers) == expected


def test_an_oversized_retry_after_is_capped() -> None:
    headers = Message()
    headers["Retry-After"] = "86400"

    assert runner._retry_after_seconds(headers) == runner._RETRY_AFTER_CAP_S


def test_a_distant_retry_after_date_is_capped() -> None:
    headers = Message()
    headers["Retry-After"] = format_datetime(datetime.now(UTC) + timedelta(hours=2), usegmt=True)

    assert runner._retry_after_seconds(headers) == runner._RETRY_AFTER_CAP_S


def test_a_past_retry_after_date_is_zero() -> None:
    headers = Message()
    headers["Retry-After"] = format_datetime(datetime.now(UTC) - timedelta(seconds=30), usegmt=True)

    assert runner._retry_after_seconds(headers) == 0.0


def test_a_retry_after_http_date_is_parsed() -> None:
    headers = Message()
    headers["Retry-After"] = format_datetime(datetime.now(UTC) + timedelta(seconds=30), usegmt=True)

    delay = runner._retry_after_seconds(headers)

    assert 25 <= delay <= 31


def test_a_429_without_retry_after_uses_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    sleeps: list[float] = []
    calls: list[str] = []

    class _Opener:
        def open(self, request: Any, timeout: int) -> _Response:
            _ = timeout
            calls.append(request.full_url)
            if len(calls) == 1:
                raise HTTPError(request.full_url, 429, "Too Many Requests", Message(), None)
            return _Response({"total": 1, "jobPostings": []})

    monkeypatch.setattr(runner, "_build_cxs_opener", lambda _context: _Opener())
    monkeypatch.setattr(runner.time, "sleep", sleeps.append)

    page = runner._fetch_workday_cxs_page(
        endpoint=ENDPOINT,
        payload={"limit": 20, "offset": 0},
        timeout_s=5,
        retries=1,
        backoff_s=2.0,
    )

    assert page["total"] == 1
    assert sleeps == [2.0]


def test_no_retry_does_not_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    sleeps: list[float] = []

    class _Opener:
        def open(self, request: Any, timeout: int) -> _Response:
            _ = timeout
            raise HTTPError(request.full_url, 429, "Too Many Requests", Message(), None)

    monkeypatch.setattr(runner, "_build_cxs_opener", lambda _context: _Opener())
    monkeypatch.setattr(runner.time, "sleep", sleeps.append)

    with pytest.raises(HTTPError):
        runner._fetch_workday_cxs_page(
            endpoint=ENDPOINT,
            payload={"limit": 20, "offset": 0},
            timeout_s=5,
            retries=0,
            backoff_s=2.0,
        )

    assert sleeps == []


def test_a_board_page_429_retry_after_delay_is_honored(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleeps: list[float] = []
    calls: list[str] = []

    def fetch_text(url: str, timeout_s: int) -> str:
        _ = timeout_s
        calls.append(url)
        if len(calls) == 1:
            raise HttpStatusError(429, url, headers={"retry-after": ["7"]})
        return "<html></html>"

    monkeypatch.setattr(fetch_mod.time, "sleep", sleeps.append)

    runner._collect_structured_rows(
        listing_url=BOARD_URL,
        adapter_name="workday",
        source_name="meowwolf (workday)",
        studio="meowwolf",
        parse_listing=lambda _html, _url, _studio: ([], []),
        fetch_text=fetch_text,
        timeout_s=5,
        retries=1,
        backoff_s=0.0,
        errors=[],
        retry_after=runner._workday_page_retry_after,
    )

    assert calls == [BOARD_URL, BOARD_URL]
    assert sleeps == [7.0]


def test_a_board_page_429_without_retry_after_keeps_the_eight_second_floor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleeps: list[float] = []
    calls: list[str] = []

    def fetch_text(url: str, timeout_s: int) -> str:
        _ = timeout_s
        calls.append(url)
        if len(calls) == 1:
            raise HttpStatusError(429, url)
        return "<html></html>"

    monkeypatch.setattr(fetch_mod.time, "sleep", sleeps.append)

    runner._collect_structured_rows(
        listing_url=BOARD_URL,
        adapter_name="workday",
        source_name="meowwolf (workday)",
        studio="meowwolf",
        parse_listing=lambda _html, _url, _studio: ([], []),
        fetch_text=fetch_text,
        timeout_s=5,
        retries=1,
        backoff_s=0.0,
        errors=[],
        retry_after=runner._workday_page_retry_after,
    )

    assert sleeps == [8.0]


def test_a_board_page_404_is_not_retried(monkeypatch: pytest.MonkeyPatch) -> None:
    sleeps: list[float] = []
    calls: list[str] = []

    def fetch_text(url: str, timeout_s: int) -> str:
        _ = timeout_s
        calls.append(url)
        raise HttpStatusError(404, url)

    monkeypatch.setattr(fetch_mod.time, "sleep", sleeps.append)

    with pytest.raises(HttpStatusError):
        runner._collect_structured_rows(
            listing_url=BOARD_URL,
            adapter_name="workday",
            source_name="meowwolf (workday)",
            studio="meowwolf",
            parse_listing=lambda _html, _url, _studio: ([], []),
            fetch_text=fetch_text,
            timeout_s=5,
            retries=2,
            backoff_s=1.0,
            errors=[],
            retry_after=runner._workday_page_retry_after,
        )

    assert calls == [BOARD_URL]
    assert sleeps == []


def test_the_board_page_fallback_uses_the_retry_after_delay(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleeps: list[float] = []
    page_calls: list[str] = []
    errors: list[str] = []

    def fail_api(**_kwargs: Any) -> runner._StructuredRowsResult:
        raise HttpStatusError(429, BOARD_URL)

    def fetch_text(url: str, timeout_s: int) -> str:
        _ = timeout_s
        page_calls.append(url)
        if len(page_calls) == 1:
            raise HttpStatusError(429, url, headers={"retry-after": ["7"]})
        return "<html></html>"

    def parse_page(_html: str, _url: str, _studio: str) -> tuple[list[dict[str, Any]], list[str]]:
        return (
            [
                {
                    "title": "Gameplay Programmer",
                    "jobLink": "https://example.test/job/1",
                    "_skipDetailFetch": True,
                }
            ],
            [],
        )

    monkeypatch.setattr(runner, "_collect_workday_api_rows", fail_api)
    monkeypatch.setattr(runner._provider_parsers, "parse_workday_jobs_html", parse_page)
    monkeypatch.setattr(fetch_mod.time, "sleep", sleeps.append)

    result = runner._collect_workday_rows(
        listing_url=BOARD_URL,
        adapter_name="workday",
        source_name="meowwolf (workday)",
        studio="meowwolf",
        fetch_text=fetch_text,
        timeout_s=5,
        retries=1,
        backoff_s=0.0,
        errors=errors,
    )

    assert [row["title"] for row in result.emitted_rows] == ["Gameplay Programmer"]
    assert page_calls == [BOARD_URL, BOARD_URL]
    assert sleeps == [7.0]
    assert errors and "429" in errors[0]


def test_the_default_fetcher_reports_retry_after_headers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    headers = Message()
    headers["Retry-After"] = "7"

    def fail(*_args: Any, **_kwargs: Any) -> Any:
        raise HTTPError(BOARD_URL, 429, "Too Many Requests", headers, None)

    monkeypatch.setattr("src.jobs.common.http.urlopen", fail)

    with pytest.raises(HttpStatusError) as info:
        default_fetch_text(BOARD_URL, 5, headers={})

    assert info.value.code == 429
    assert runner._retry_after_seconds(info.value.headers) == 7.0


def test_the_httpx_fetcher_reports_retry_after_headers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _StatusError(Exception):
        def __init__(self, response: Any) -> None:
            super().__init__("429")
            self.response = response

    class _Page:
        status_code = 429
        headers = {"Retry-After": "7"}

        def raise_for_status(self) -> None:
            raise _StatusError(self)

    class _Stream:
        async def __aenter__(self) -> _Page:
            return _Page()

        async def __aexit__(self, *_args: object) -> None:
            return None

    class _Client:
        def stream(self, *_args: Any, **_kwargs: Any) -> _Stream:
            return _Stream()

    class _Httpx:
        Timeout = staticmethod(lambda value: value)
        HTTPStatusError = _StatusError
        InvalidURL = type("InvalidURL", (Exception,), {})
        HTTPError = _StatusError

    monkeypatch.setattr(transport, "httpx", _Httpx)

    with pytest.raises(HttpStatusError) as info:
        asyncio.run(transport.async_fetch_text_httpx(_Client(), BOARD_URL, 5))

    assert info.value.code == 429
    assert runner._retry_after_seconds(info.value.headers) == 7.0
