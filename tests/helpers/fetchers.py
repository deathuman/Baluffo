"""Fake fetchers shared by adapter tests."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, cast


def make_pages_fetcher(
    pages: dict[str, str], errors: dict[str, Exception] | None = None
) -> Callable[[str, int], str]:
    """Return a fetcher serving ``pages`` and raising configured per-URL ``errors``."""

    def fetch_text(url: str, _timeout_s: int) -> str:
        if errors and url in errors:
            raise errors[url]
        if url in pages:
            return pages[url]
        raise RuntimeError(f"HTTP 404 {url}")

    return fetch_text


def workable_good_board_fetch(deps: Any) -> Callable[..., str]:
    """Return the Workable fetch stub that rate-limits every board except good-board."""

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
        return cast(str, deps.fetch_with_retries(url, fetch_text, timeout_s, retries, backoff_s))

    return _fetch
