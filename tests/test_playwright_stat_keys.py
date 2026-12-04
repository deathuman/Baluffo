"""The fetch report's Playwright counters stay exactly the six gated keys."""

from src.shared.playwright_stats import PLAYWRIGHT_STAT_KEYS


def test_playwright_stat_keys_are_the_six_gated_counters() -> None:
    assert PLAYWRIGHT_STAT_KEYS == (
        "browser_count",
        "context_count",
        "download_count",
        "page_count",
        "request_count",
        "response_count",
    )
