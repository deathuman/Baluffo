"""Fake browser launcher for BrowserFallbackPool tests."""

from __future__ import annotations

from src.jobs.browser_fallback_pool import BrowserFallbackPool

__all__ = ["FakeBrowser", "install_fake_launcher"]


class FakeBrowser:
    """The slice of Playwright's Browser the pool actually touches."""

    def __init__(self) -> None:
        self.closed = False

    def is_connected(self) -> bool:
        return not self.closed

    async def close(self) -> None:
        self.closed = True


def install_fake_launcher(pool: BrowserFallbackPool) -> list[FakeBrowser]:
    """Replace the Chromium launch with a fake so these cases stay fast."""
    launches: list[FakeBrowser] = []

    async def start() -> None:
        browser = FakeBrowser()
        launches.append(browser)
        pool._browser = browser
        pool._playwright = None

    pool._start_browser = start  # type: ignore[method-assign]
    return launches
