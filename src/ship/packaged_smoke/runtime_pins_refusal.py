"""The browser-unavailable arm of the packaged runtime-pins lane.

The bundle ships ``scrapy_playwright``, so the lane hides it inside the child
and proves the shipped tree refuses a browser request instead of serving the
pages over plain HTTP. This leaf owns that arm's verdict; the shared decision in
``runtime_pins`` merges it with the crawl and probe arms.
"""

from __future__ import annotations

from typing import Any

from src.shared.playwright_stats import SCRAPY_PLAYWRIGHT_MODULE

from .common import first_detail, stats_block
from .runtime_pins_server import PROOF_PAGE_PATH

SHIPPED_BROWSER_MODULE = SCRAPY_PLAYWRIGHT_MODULE

_MUST_BE_ZERO = {
    "browserUnavailableFetchedCount": "the refused browser request still fetched a page",
    "browserUnavailableKeptCount": "the refused browser request still kept a job",
    "browserUnavailableResponseCount": (
        "the refused browser request still downloaded a response over plain HTTP"
    ),
}


def evaluate_browser_unavailable(
    refusal: dict[str, Any] | None,
    refusal_requests: list[str],
) -> tuple[dict[str, Any], list[str]]:
    """Check that a browser request without scrapy_playwright was refused.

    The refusal must report ``browser_unavailable`` as its finish reason for a
    browser request, fetch nothing, keep no job, recommend no browser
    fallback and request no page: a plain HTTP download would otherwise be
    read as a site failure that re-queues the source for the browser it
    never got.
    """
    refusal_detail = first_detail(refusal)
    refusal_stats = stats_block(refusal)
    failures: list[str] = []
    details: dict[str, Any] = {
        "browserUnavailableStatus": str(refusal_detail.get("status") or ""),
        "browserUnavailableClassification": str(refusal_detail.get("classification") or ""),
        "browserUnavailableFinishReason": str(refusal_stats.get("finish_reason") or ""),
        "browserUnavailableRequestedBrowser": bool(refusal_stats.get("browser_requested")),
        "browserUnavailableFetchedCount": int(refusal_detail.get("fetchedCount") or 0),
        "browserUnavailableKeptCount": int(refusal_detail.get("keptCount") or 0),
        "browserUnavailableFallbackRecommended": bool(
            refusal_detail.get("browserFallbackRecommended")
        ),
        "browserUnavailableResponseCount": int(refusal_stats.get("downloader/response_count") or 0),
        "browserUnavailableRequestedPage": PROOF_PAGE_PATH in refusal_requests,
        "browserUnavailableError": str(refusal_detail.get("error") or ""),
    }
    if not refusal:
        failures.append("the browser-unavailable child returned no JSON envelope")
        return details, failures
    if refusal.get("ok") is not False:
        failures.append("the browser refusal envelope still reported ok")
    if details["browserUnavailableClassification"] != "browser_unavailable":
        failures.append(
            "a browser request without scrapy_playwright was classified "
            f"{details['browserUnavailableClassification'] or 'none'} instead of "
            "browser_unavailable"
        )
    failures.extend(failure for key, failure in _MUST_BE_ZERO.items() if details[key] > 0)
    if details["browserUnavailableStatus"] != "error":
        failures.append(
            "the browser refusal reported status "
            f"{details['browserUnavailableStatus'] or 'none'} instead of error"
        )
    if details["browserUnavailableFallbackRecommended"]:
        failures.append("the refused browser request still recommended a browser fallback")
    if details["browserUnavailableRequestedPage"]:
        failures.append("the refused browser request still requested its start page")
    if details["browserUnavailableFinishReason"] != "browser_unavailable":
        failures.append(
            "the browser refusal reported finish reason "
            f"{details['browserUnavailableFinishReason'] or 'none'} instead of "
            "browser_unavailable"
        )
    if not details["browserUnavailableRequestedBrowser"]:
        failures.append("the browser refusal was not a browser request at all")
    if f"{SHIPPED_BROWSER_MODULE}" not in details["browserUnavailableError"]:
        failures.append("the browser refusal did not name scrapy_playwright as not installed")
    return details, failures
