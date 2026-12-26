"""A browser-requested Scrapy source attaches the browser to its start page."""

from __future__ import annotations

import asyncio
from collections import Counter

import scrapy
from scrapy.http import HtmlResponse

from src.scrapers.spiders.generic_careers import GenericCareersSpider


def _container() -> dict[str, object]:
    return {
        "jobs": [],
        "seen_links": set(),
        "reject_reasons": Counter(),
        "extraction_stats": Counter(
            {
                "candidate_links_found": 0,
                "detail_pages_visited": 0,
                "jobs_emitted": 0,
                "jobs_rejected_validation": 0,
                "dead_listing_pages_rejected": 0,
            }
        ),
        "partial_errors": [],
        "dead_listing_page_examples": [],
    }


def _spider(*, use_browser: bool) -> GenericCareersSpider:
    return GenericCareersSpider(
        start_urls=["https://example.com/jobs"],
        studio_name="Example Studio",
        source_name_value="Example Studio",
        profile={},
        container=_container(),
        use_browser=use_browser,
    )


def _start_requests(spider: GenericCareersSpider) -> list[scrapy.Request]:
    async def collect() -> list[scrapy.Request]:
        return [request async for request in spider.start()]

    return asyncio.run(collect())


def test_browser_source_attaches_playwright_to_its_start_page() -> None:
    request = _start_requests(_spider(use_browser=True))[0]

    assert request.meta["playwright"] is True
    assert request.meta["playwright_page_goto_kwargs"]["wait_until"] == "load"


def test_plain_source_leaves_its_start_page_on_the_http_downloader() -> None:
    request = _start_requests(_spider(use_browser=False))[0]

    assert "playwright" not in request.meta


def test_browser_source_fetches_detail_links_over_plain_http_first() -> None:
    spider = _spider(use_browser=True)
    response = HtmlResponse(
        url="https://example.com/jobs",
        body=b'<html><body><a href="/jobs/123">Gameplay Engineer</a></body></html>',
        encoding="utf-8",
    )

    requests = list(spider.parse(response))

    assert [request.url for request in requests] == ["https://example.com/jobs/123"]
    assert "playwright" not in requests[0].meta


def test_browser_source_retries_a_detail_page_when_plain_http_has_no_title() -> None:
    spider = _spider(use_browser=True)
    request = scrapy.Request("https://example.com/jobs/123")
    response = HtmlResponse(
        url="https://example.com/jobs/123",
        body=b"<html><body><div id='root'>Loading...</div></body></html>",
        encoding="utf-8",
        request=request,
    )

    requests = list(spider.parse_job_detail(response))

    assert len(requests) == 1
    assert requests[0].url == "https://example.com/jobs/123"
    assert requests[0].meta["playwright"] is True
    assert requests[0].meta["detail_browser_retry"] is True
    assert requests[0].dont_filter is True
    assert requests[0].callback == spider.parse_job_detail


def test_browser_detail_retry_does_not_repeat_when_the_browser_page_is_empty() -> None:
    spider = _spider(use_browser=True)
    request = scrapy.Request("https://example.com/jobs/123", meta={"detail_browser_retry": True})
    response = HtmlResponse(
        url="https://example.com/jobs/123",
        body=b"<html><body><div id='root'>Loading...</div></body></html>",
        encoding="utf-8",
        request=request,
    )

    assert list(spider.parse_job_detail(response)) == []
    assert spider._container["reject_reasons"]["missing_title"] == 1
