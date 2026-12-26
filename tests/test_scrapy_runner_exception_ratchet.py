from __future__ import annotations

import io
import json
import sys
import types
from collections.abc import Iterator
from contextlib import contextmanager
from importlib.machinery import ModuleSpec
from typing import Any, cast

import pytest

from src.scrapers import runner


class _Stats:
    def get_stats(self) -> dict[str, object]:
        return {"downloader/response_count": 0}


class _Crawler:
    stats = _Stats()


class _CrawlerProcess:
    error: BaseException | None = None

    def __init__(self, *, settings: object) -> None:
        self.settings = settings

    def create_crawler(self, _spider: object) -> _Crawler:
        return _Crawler()

    def crawl(self, *_args: object, **_kwargs: object) -> None:
        if self.error is not None:
            raise self.error

    def start(self, *, stop_after_crawl: bool) -> None:
        return None


class _Settings(dict[str, object]):
    pass


@contextmanager
def _fake_scrapy(error: BaseException | None) -> Iterator[None]:
    scrapy_mod = types.ModuleType("scrapy")
    crawler_mod = types.ModuleType("scrapy.crawler")
    settings_mod = types.ModuleType("scrapy.settings")
    crawler_cls = type("CrawlerProcess", (_CrawlerProcess,), {"error": error})
    cast(Any, crawler_mod).CrawlerProcess = crawler_cls
    cast(Any, settings_mod).Settings = _Settings
    previous = {
        name: sys.modules.get(name) for name in ("scrapy", "scrapy.crawler", "scrapy.settings")
    }
    sys.modules["scrapy"] = scrapy_mod
    sys.modules["scrapy.crawler"] = crawler_mod
    sys.modules["scrapy.settings"] = settings_mod
    try:
        yield
    finally:
        for name, module in previous.items():
            if module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = module


def _validated_source() -> dict[str, Any]:
    return {
        "source": {
            "name": "Scrapy Runtime Studio",
            "studio": "Scrapy Runtime Studio",
            "pages": ["https://example.com/jobs"],
        },
        "runtime": {
            "timeout_s": 5,
            "retries": 0,
            "backoff_s": 0.0,
            "download_delay": 0.0,
            "use_browser": False,
        },
    }


def test_scrapy_runner_main_exits_zero_after_a_valid_failure_envelope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    emitted: list[dict[str, Any]] = []
    envelope = {
        "ok": False,
        "jobs": [],
        "details": [
            {
                "status": "error",
                "error": "Blizzard Entertainment: no entries processed",
                "classification": "parse_error",
            }
        ],
        "partialErrors": ["Blizzard Entertainment: no entries processed"],
    }
    monkeypatch.setattr(runner.sys, "stdin", io.StringIO(json.dumps(_validated_source())))
    monkeypatch.setattr(runner, "_run_scrapy", lambda _validated: envelope)
    monkeypatch.setattr(runner, "_emit_envelope", lambda payload: emitted.append(payload))

    assert runner.main() == 0
    assert emitted == [envelope]


def test_scrapy_runner_marks_zero_jobs_crawl_as_not_ok() -> None:
    with _fake_scrapy(None):
        envelope = runner._run_scrapy(_validated_source())

    assert envelope["ok"] is False
    detail = envelope["details"][0]
    assert detail["status"] == "error"
    assert detail["keptCount"] == 0
    assert detail["error"]


def test_scrapy_runner_records_expected_crawl_failure() -> None:
    with _fake_scrapy(RuntimeError("crawler runtime failed")):
        envelope = runner._run_scrapy(_validated_source())

    assert envelope["ok"] is False
    assert envelope["partialErrors"] == [
        "Scrapy Runtime Studio: crawl failed: crawler runtime failed"
    ]
    detail = envelope["details"][0]
    assert detail["status"] == "error"
    assert detail["classification"] == "parse_error"


def test_scrapy_runner_does_not_swallow_unexpected_crawl_bug() -> None:
    with _fake_scrapy(AssertionError("unexpected crawler bug")):
        with pytest.raises(AssertionError, match="unexpected crawler bug"):
            runner._run_scrapy(_validated_source())


def test_scrapy_runner_refuses_a_browser_request_without_the_browser_module(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    validated = _validated_source()
    validated["runtime"]["use_browser"] = True
    real_find_spec = runner.importlib.util.find_spec

    def find_spec_without_the_browser(name: str, package: str | None = None) -> ModuleSpec | None:
        if name == "scrapy_playwright":
            return None
        return real_find_spec(name, package)

    def forbid_crawl(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("a browser-requested source must not crawl over plain HTTP")

    monkeypatch.setattr(runner.importlib.util, "find_spec", find_spec_without_the_browser)
    monkeypatch.setattr("scrapy.crawler.CrawlerProcess.crawl", forbid_crawl)

    envelope = runner._run_scrapy(validated)

    assert envelope["ok"] is False
    detail = envelope["details"][0]
    assert detail["status"] == "error"
    assert detail["classification"] == "browser_unavailable"
    assert detail["fetchedCount"] == 0
    assert detail["browserFallbackRecommended"] is False
    assert "scrapy_playwright is not installed" in detail["error"]
    stats = envelope["stats"]
    assert stats["browser_requested"] is True
    assert stats["browser_enabled"] is False
    assert stats["finish_reason"] == "browser_unavailable"
    assert stats["downloader/response_count"] == 0


def test_scrapy_runner_keeps_a_providers_jobs_when_the_browser_is_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    validated = _validated_source()
    validated["runtime"]["use_browser"] = True
    job = {
        "title": "Level Designer",
        "company": "Provider Studio",
        "jobLink": "https://provider.example/jobs/1",
        "sourceJobId": "1",
    }
    real_find_spec = runner.importlib.util.find_spec
    monkeypatch.setattr(
        runner.domain_profiles,
        "domain_profile_for_url",
        lambda _url: {"job_provider": "jobylon_v1"},
    )
    monkeypatch.setattr(
        runner.domain_profiles,
        "is_probable_job_detail_url",
        lambda _url, _profile: True,
    )
    monkeypatch.setattr(
        runner,
        "extract_jobylon_v1_jobs",
        lambda **_kwargs: ([job], {"jobs_emitted": 1}, [], {}),
    )
    monkeypatch.setattr(
        runner.importlib.util,
        "find_spec",
        lambda name, *args, **kwargs: (
            None if name == "scrapy_playwright" else real_find_spec(name, *args, **kwargs)
        ),
    )

    envelope = runner._run_scrapy(validated)

    assert envelope["ok"] is True
    assert [item["title"] for item in envelope["jobs"]] == ["Level Designer"]
    detail = envelope["details"][0]
    assert detail["classification"] == "browser_unavailable"
    assert detail["keptCount"] == 1
    assert detail["browserFallbackRecommended"] is False
