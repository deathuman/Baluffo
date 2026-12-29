"""Fake fetchers shared by adapter tests."""

from __future__ import annotations

from collections.abc import Callable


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
