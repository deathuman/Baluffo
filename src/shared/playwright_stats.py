"""The Playwright handler counters the fetch report carries.

The Scrapy runner emits these counters and the packaged first-run lane gates on
all six, so the list lives here once. ``tests/test_playwright_stat_keys.py``
pins its contents, so a counter quietly dropped from the list fails a test
instead of silently shrinking the lane's check.
"""

# The classification a browser-requested source carries when the browser cannot
# run: the source is refused, never downloaded over plain HTTP. The runner emits
# it and the adapter keeps it, so the literal lives here once.
BROWSER_UNAVAILABLE_CLASSIFICATION = "browser_unavailable"

# The Scrapy handler module a browser fallback needs. The runner probes for it,
# and the packaged lane hides it to prove the refusal, so both name the same
# module from here.
SCRAPY_PLAYWRIGHT_MODULE = "scrapy_playwright"

PLAYWRIGHT_STAT_KEYS = (
    "browser_count",
    "context_count",
    "download_count",
    "page_count",
    "request_count",
    "response_count",
)
