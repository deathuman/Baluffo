"""The Workday CXS retry uses one bounded 429 wait policy.

The board page goes through ``fetch_with_retries`` and the shared retry helper.
The CXS API loop must use that same helper: the server's stated Retry-After
(capped), the 8 s floor when the header is absent, and the shared backoff for
every other error.
"""

from __future__ import annotations

import threading
from email.message import Message
from typing import Any
from urllib.error import HTTPError

import pytest

from src.jobs.adapters import provider_structured_listing as runner

ENDPOINT = "https://meowwolf.wd1.myworkdayjobs.com/wday/cxs/meowwolf/MeowWolf/jobs"


class _Response:
    def __enter__(self) -> _Response:
        return self

    def __exit__(self, *_args: object) -> None:
        return None

    def read(self) -> bytes:
        return b'{"total": 1, "jobPostings": []}'


def _http_error(
    *,
    retry_after: str | None = None,
    code: int = 429,
    reason: str = "Too Many Requests",
) -> HTTPError:
    headers = Message()
    if retry_after is not None:
        headers["Retry-After"] = retry_after
    return HTTPError(ENDPOINT, code, reason, headers, None)


def _fetch_page(*, retries: int = 1, backoff_s: float = 0.0) -> dict[str, Any]:
    return runner._fetch_workday_cxs_page(
        endpoint=ENDPOINT,
        payload={"limit": 20, "offset": 0},
        timeout_s=5,
        retries=retries,
        backoff_s=backoff_s,
    )


def _scripted_fetch(
    monkeypatch: pytest.MonkeyPatch,
    errors: list[HTTPError],
    sleeps: list[float],
) -> list[str]:
    """Fail with each queued error in turn, then answer one page."""
    calls: list[str] = []
    queue = list(errors)

    class _Opener:
        def open(self, request: Any, timeout: int) -> _Response:
            _ = timeout
            calls.append(request.full_url)
            if queue:
                raise queue.pop(0)
            return _Response()

    monkeypatch.setattr(runner, "_build_cxs_opener", lambda _context: _Opener())

    # ``runner.time`` is the process-wide module, so the patch also catches any
    # thread another test in this xdist worker left running. Only this test's own
    # thread runs the fetch, so only its sleeps are the retry's sleeps.
    def _record_sleep(seconds: float) -> None:
        if threading.current_thread() is threading.main_thread():
            sleeps.append(seconds)

    monkeypatch.setattr(runner.time, "sleep", _record_sleep)
    return calls


def test_a_retry_after_delay_is_honored(monkeypatch: pytest.MonkeyPatch) -> None:
    sleeps: list[float] = []
    calls = _scripted_fetch(monkeypatch, [_http_error(retry_after="7")], sleeps)

    page = _fetch_page()

    assert page["total"] == 1
    assert calls == [ENDPOINT, ENDPOINT]
    assert sleeps == [7.0]


def test_a_429_without_retry_after_keeps_the_eight_second_floor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleeps: list[float] = []
    _scripted_fetch(monkeypatch, [_http_error()], sleeps)

    page = _fetch_page(backoff_s=2.0)

    assert page["total"] == 1
    assert sleeps == [8.0]


def test_an_oversized_retry_after_is_capped(monkeypatch: pytest.MonkeyPatch) -> None:
    sleeps: list[float] = []
    _scripted_fetch(monkeypatch, [_http_error(retry_after="86400")], sleeps)

    page = _fetch_page()

    assert page["total"] == 1
    assert sleeps == [runner._RETRY_AFTER_CAP_S]


def test_a_non_429_error_uses_the_shared_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    sleeps: list[float] = []
    errors = [
        _http_error(code=503, reason="Service Unavailable"),
        _http_error(code=503, reason="Service Unavailable"),
        _http_error(code=503, reason="Service Unavailable"),
    ]
    _scripted_fetch(monkeypatch, errors, sleeps)

    page = _fetch_page(retries=3, backoff_s=2.0)

    assert page["total"] == 1
    assert sleeps == [2.0, 4.0, 8.0]


def test_no_retry_does_not_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    sleeps: list[float] = []
    _scripted_fetch(monkeypatch, [_http_error()], sleeps)

    with pytest.raises(HTTPError):
        _fetch_page(retries=0, backoff_s=2.0)

    assert sleeps == []
