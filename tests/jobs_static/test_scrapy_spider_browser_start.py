"""A browser-requested Scrapy source attaches the browser to its start page."""

from __future__ import annotations

import asyncio

import scrapy

from src.scrapers.spiders.generic_careers import GenericCareersSpider


def _spider(*, use_browser: bool) -> GenericCareersSpider:
    return GenericCareersSpider(
        start_urls=["https://example.com/jobs"],
        studio_name="Example Studio",
        source_name_value="Example Studio",
        profile={},
        container={},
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
