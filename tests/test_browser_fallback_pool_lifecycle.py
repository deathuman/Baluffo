from __future__ import annotations

import asyncio
import threading
import time

import pytest

from src.jobs import browser_death_forensics as forensics_mod
from src.jobs import browser_fallback_pool as pool_mod
from src.jobs.browser_fallback_pool import BrowserFallbackPool


class _FakeBrowser:
    def __init__(self) -> None:
        self.closed = False

    def is_connected(self) -> bool:
        return not self.closed

    async def close(self) -> None:
        self.closed = True


def _install_fake_launcher(pool: BrowserFallbackPool) -> list[_FakeBrowser]:
    launches: list[_FakeBrowser] = []

    async def start() -> None:
        browser = _FakeBrowser()
        launches.append(browser)
        pool._browser = browser
        pool._playwright = None

    pool._start_browser = start  # type: ignore[method-assign]
    return launches


def test_health_probe_reopens_and_clears_a_pool_launch_cooldown() -> None:
    pool = BrowserFallbackPool()
    launches = _install_fake_launcher(pool)

    async def probe_page(_timeout_s: int) -> None:
        return None

    pool._probe_page = probe_page  # type: ignore[method-assign, assignment]
    pool._unavailable_until_monotonic = time.monotonic() + 600
    pool._consecutive_launch_failures = 3
    try:
        health = pool.health_probe(timeout_s=1)
    finally:
        pool.close()

    assert health["ok"] is True
    assert health["stage"] == "ready"
    assert len(launches) == 1
    assert pool._unavailable_until_monotonic == 0.0  # timing-ok: cooldown must reset
    assert pool._consecutive_launch_failures == 0


def test_recycle_defers_while_probe_or_other_fetch_is_active_and_holds_start_lock() -> None:
    pool = BrowserFallbackPool()
    loop = asyncio.new_event_loop()
    thread = threading.Thread(target=loop.run_forever, daemon=True)
    thread.start()
    try:
        pool._recycle_after = 1
        pool._acquisitions_since_launch = 1
        pool._browser = _FakeBrowser()
        pool._loop = loop
        pool._active_fetches = 1
        pool._set_probe_active(True)
        pool._maybe_recycle_browser()
        assert pool._browser is not None
        assert pool._acquisitions_since_launch == 1
        assert pool.metrics.snapshot()["pool_relaunch_count"] == 0
        pool._set_probe_active(False)

        pool._active_fetches = 2
        pool._maybe_recycle_browser()
        assert pool._browser is not None
        assert pool._acquisitions_since_launch == 1
        assert pool.metrics.snapshot()["pool_relaunch_count"] == 0

        recorded: dict[str, object] = {}

        async def recording_shutdown(browser, playwright, *, cancel_tasks=True) -> None:
            await asyncio.sleep(0)
            recorded["lock_held"] = pool._start_lock.locked()
            recorded["cancel_tasks"] = cancel_tasks
            recorded["browser"] = browser
            recorded["playwright"] = playwright

        pool._shutdown = recording_shutdown  # type: ignore[method-assign]
        pool._active_fetches = 1
        pool._maybe_recycle_browser()

        assert recorded["lock_held"] is True
        assert recorded["cancel_tasks"] is False
        assert recorded["browser"] is not None
        assert recorded["playwright"] is None
        assert pool._browser is None
        assert pool._playwright is None
        assert pool._acquisitions_since_launch == 0
        assert pool.metrics.snapshot()["pool_relaunch_count"] == 1
    finally:
        loop.call_soon_threadsafe(loop.stop)
        thread.join(timeout=2)
        loop.close()
        pool._loop = None
        pool._browser = None
        pool._playwright = None
        pool.close()


def test_fetch_captured_restores_active_count_when_start_fails() -> None:
    pool = BrowserFallbackPool()

    def fail_start() -> None:
        raise RuntimeError("browser fallback unavailable (relaunch cooldown 30s remaining)")

    pool._ensure_started = fail_start  # type: ignore[method-assign]
    try:
        html, error, captured = pool.fetch_captured("http://boards.test/list", 5, settle_ms=0)
        assert html == ""
        assert "relaunch cooldown" in error
        assert captured == []
        assert pool._active_fetches == 0
    finally:
        pool.close()


def test_ensure_started_times_out_hung_playwright_start_and_releases_driver_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _HungPlaywright:
        async def start(self):
            await asyncio.sleep(60)

    monkeypatch.setenv("BALUFFO_BROWSER_FORENSICS", "1")
    monkeypatch.setattr(pool_mod, "_BROWSER_PLAYWRIGHT_START_TIMEOUT_S", 0.05)
    monkeypatch.setattr("playwright.async_api.async_playwright", lambda: _HungPlaywright())
    pool = BrowserFallbackPool()
    try:
        with pytest.raises(TimeoutError):
            pool._ensure_started()
        assert pool._browser is None
        assert pool._loop is None
        assert pool._last_launch_error_type == "TimeoutError"
        assert pool._consecutive_launch_failures == 1
        acquired = forensics_mod._DRIVER_HOOK_LOCK.acquire(blocking=False)
        try:
            assert acquired, "driver hook lock leaked after a timed-out start"
        finally:
            if acquired:
                forensics_mod._DRIVER_HOOK_LOCK.release()
    finally:
        pool.close()


def test_ensure_started_times_out_hung_chromium_launch_and_stops_playwright(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _HungChromium:
        async def launch(self, **_kwargs):
            await asyncio.sleep(60)

    class _FakePlaywright:
        def __init__(self) -> None:
            self.chromium = _HungChromium()
            self.stopped = False

        async def start(self):
            return self

        async def stop(self) -> None:
            self.stopped = True

    fake_playwright = _FakePlaywright()
    monkeypatch.setenv("BALUFFO_BROWSER_FORENSICS", "0")
    monkeypatch.setattr(pool_mod, "_BROWSER_LAUNCH_TIMEOUT_S", 0.05)
    monkeypatch.setattr("playwright.async_api.async_playwright", lambda: fake_playwright)
    pool = BrowserFallbackPool()
    try:
        with pytest.raises(TimeoutError):
            pool._ensure_started()
        assert fake_playwright.stopped is True
        assert pool._browser is None
        assert pool._playwright is None
        assert pool._loop is None
        assert pool._last_launch_error_type == "TimeoutError"
        assert pool._consecutive_launch_failures == 1
    finally:
        pool.close()
