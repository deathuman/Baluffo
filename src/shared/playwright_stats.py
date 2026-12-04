"""The Playwright handler counters the fetch report carries.

The Scrapy runner emits these counters and the packaged first-run lane gates on
all six, so the list lives here once. ``tests/test_playwright_stat_keys.py``
pins its contents, so a counter quietly dropped from the list fails a test
instead of silently shrinking the lane's check.
"""

PLAYWRIGHT_STAT_KEYS = (
    "browser_count",
    "context_count",
    "download_count",
    "page_count",
    "request_count",
    "response_count",
)
