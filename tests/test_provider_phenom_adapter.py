"""Phenom (Jobs2Web) provider adapter tests: parser + runner + registration."""

from __future__ import annotations

import sys
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pytest

sys.path.insert(0, ".")

from src.jobs.adapters.parsers.phenom import (  # noqa: E402
    is_phenom_job_href,
    parse_phenom_jobs_html,
    phenom_detail_fields,
)
from src.jobs.adapters.plugins.provider_api import phenom as phenom_runner  # noqa: E402

FIXTURES = Path("tests/fixtures")
SEARCH_URL = "https://jobsearch.createyourowncareer.com/RTL/search/?searchby=location"


def _fixture(name: str) -> str:
    return (FIXTURES / name).read_text(encoding="utf-8")


class _FakeDeps:
    def __init__(self, registry_rows: dict[str, list[dict]]) -> None:
        self._rows = registry_rows
        self.SOURCE_DIAGNOSTICS: dict[str, dict] = {}

    def registry_entries(self, key: str) -> list[dict]:
        return [dict(row) for row in self._rows.get(key, [])]

    def fetch_with_retries(self, url, fetch_text, timeout_s, retries, backoff_s):
        return fetch_text(url, timeout_s)

    def set_source_diagnostics(
        self,
        name,
        *,
        adapter,
        studio,
        provider_url="",
        details=None,
        partial_errors=None,
        partial_failure=None,
        family_status="",
    ):
        self.SOURCE_DIAGNOSTICS[name] = {
            "adapter": adapter,
            "studio": studio,
            "providerUrl": provider_url,
            "details": details or [],
            "partialErrors": partial_errors or [],
            "partialFailure": partial_failure,
            "familyStatus": family_status,
        }


@pytest.fixture
def _bind(monkeypatch):
    def _bind_deps(deps: _FakeDeps) -> None:
        monkeypatch.setattr(phenom_runner, "registry_entries", deps.registry_entries)
        monkeypatch.setattr(phenom_runner, "fetch_with_retries", deps.fetch_with_retries)
        monkeypatch.setattr(phenom_runner, "set_source_diagnostics", deps.set_source_diagnostics)

    return _bind_deps


def test_is_phenom_job_href_shapes() -> None:
    assert is_phenom_job_href("/RTL/job/Hamburg-Role-20459/1434341833/")
    assert is_phenom_job_href("/OtherTenant/job/some-slug/123")
    assert not is_phenom_job_href("/RTL/search/?startrow=25")
    assert not is_phenom_job_href("/RTL/job/not-a-job/")
    assert not is_phenom_job_href("/careers/")


def test_parse_phenom_search_page_extracts_jobs_and_pagination() -> None:
    html = _fixture("phenom_rtl_search.html")
    # RTL is a broadcaster: its own rows are media roles and the game row filter
    # drops every one. Substitute a game title on the first posting so the
    # row-building path still has a row to prove itself with.
    html = html.replace(
        "Working Student – Financial Controlling (m/f/d)", "Gameplay Engineer (m/f/d)"
    )
    jobs, next_pages = parse_phenom_jobs_html(html, SEARCH_URL, fallback_company="RTL")
    assert len(jobs) == 1, "only the substituted game row survives the row filter"
    assert len(next_pages) == 2
    assert all("startrow=" in page for page in next_pages)
    first = jobs[0]
    assert first["sourceJobId"] == "phenom:1434341833"
    assert "Gameplay Engineer" in first["title"]
    assert first["company"] == "RTL"
    assert first["city"] == "Hamburg"
    assert first["jobLink"].startswith("https://jobsearch.createyourowncareer.com/RTL/job/")
    assert first["sector"] == "Game"


def test_parse_phenom_search_page_drops_a_media_board_entirely() -> None:
    """Unmodified RTL rows are all media roles: parsed, none kept, pagination intact."""
    jobs, next_pages = parse_phenom_jobs_html(
        _fixture("phenom_rtl_search.html"), SEARCH_URL, fallback_company="RTL"
    )
    assert jobs == []
    assert len(next_pages) == 2


def test_phenom_pagination_next_page_is_unescaped_so_the_server_sees_startrow() -> None:
    """A next page must be fetchable, not merely contain the substring ``startrow=``.

    The fixture's hrefs are HTML-escaped (``&amp;startrow=25``), so a substring assertion passes
    either way. Handing the escaped string to the fetcher makes the server read the parameter as
    ``amp;startrow``, re-serve page 1, and cap the tenant at its first page -- measured on RTL as
    25 of 43 jobs collected while still reporting 100 kept. Assert the decoded form instead.
    """
    html = _fixture("phenom_rtl_search.html")
    assert "&amp;startrow=" in html, "fixture must keep the escaped hrefs that caused this"

    _jobs, next_pages = parse_phenom_jobs_html(html, SEARCH_URL, fallback_company="RTL")
    assert next_pages

    for page in next_pages:
        assert "&amp;" not in page, f"next page still HTML-escaped: {page}"
        query = parse_qs(urlparse(page).query)
        assert "startrow" in query, f"server would not see a startrow param: {page}"
        assert not [key for key in query if key.startswith("amp;")], (
            f"escaped separator leaked into a parameter name: {sorted(query)}"
        )


def test_parse_phenom_ignores_non_job_and_sort_anchors() -> None:
    html = _fixture("phenom_rtl_search.html")
    jobs, _ = parse_phenom_jobs_html(html, SEARCH_URL, fallback_company="RTL")
    # sort-column header anchors must not become job rows
    assert all("/search/" not in row["jobLink"] for row in jobs)


def test_phenom_detail_fields_extract_schema_org_meta() -> None:
    html = _fixture("phenom_rtl_detail.html")
    fields = phenom_detail_fields(html)
    assert fields.get("streetAddress") == "Kiel, Germany, 24103"
    assert "2026" in fields.get("datePosted", "")


def test_phenom_runner_pages_and_emits_rows(_bind, monkeypatch) -> None:
    # RTL's rows are media roles and the game filter would drop them all; one
    # substituted game title keeps the page shape while giving the runner a row.
    search_html = _fixture("phenom_rtl_search.html").replace(
        "Working Student – Financial Controlling (m/f/d)", "Gameplay Engineer (m/f/d)"
    )
    page2_html = search_html.replace("startrow=25", "startrow=50").replace(
        "startrow=50", "startrow=75", 1
    )
    fetched_urls: list[str] = []

    def fetch_text(url: str, _timeout: int) -> str:
        fetched_urls.append(url)
        if "startrow=25" in url:
            return page2_html
        return search_html

    deps = _FakeDeps(
        {
            "phenom": [
                {
                    "name": "RTL (Phenom)",
                    "studio": "RTL",
                    "adapter": "phenom",
                    "listing_url": "https://jobsearch.createyourowncareer.com/RTL/",
                    "enabledByDefault": True,
                }
            ]
        }
    )
    _bind(deps)
    rows = phenom_runner.run_phenom_sources_source(
        fetch_text=fetch_text, timeout_s=5, retries=0, backoff_s=0
    )
    assert rows, "expected job rows from phenom runner"
    assert all(row["adapter"] == "phenom" for row in rows)
    assert all(row["studio"] == "RTL" for row in rows)
    assert all(row["company"] == "RTL" for row in rows)
    # first fetch normalizes to the tenant search root
    assert fetched_urls[0] == "https://jobsearch.createyourowncareer.com/RTL/search/"
    # pagination followed at least once
    assert any("startrow=25" in url for url in fetched_urls[1:])


def test_phenom_runner_follows_past_the_old_ten_page_cap(_bind, monkeypatch) -> None:
    fetched_urls: list[str] = []

    def fetch_text(url: str, _timeout: int) -> str:
        fetched_urls.append(url)
        return "<html></html>"

    def fake_parse(html: str, page_url: str, *, fallback_company: str = ""):
        _ = html, fallback_company
        page_number = len(fetched_urls)
        next_pages = (
            [f"https://jobsearch.example.com/Long/search/?startrow={page_number * 25}"]
            if page_number < 12
            else []
        )
        return [], next_pages

    monkeypatch.setattr(phenom_runner._provider_parsers, "parse_phenom_jobs_html", fake_parse)
    deps = _FakeDeps(
        {
            "phenom": [
                {
                    "name": "Long Tenant (Phenom)",
                    "studio": "Long Tenant",
                    "adapter": "phenom",
                    "listing_url": "https://jobsearch.example.com/Long/",
                    "enabledByDefault": True,
                }
            ]
        }
    )
    _bind(deps)
    phenom_runner.run_phenom_sources_source(
        fetch_text=fetch_text, timeout_s=5, retries=0, backoff_s=0
    )

    assert len(fetched_urls) == 12
    detail = deps.SOURCE_DIAGNOSTICS["phenom_sources"]["details"][0]
    assert detail["pagesFetched"] == 12
    assert detail["totalReported"] == 0
    assert detail["collectedCount"] == 0
    assert detail["paginationTruncated"] is False


def test_phenom_runner_empty_board_is_legit_empty(_bind) -> None:
    empty_html = (
        "<html><body><table id='searchresults'></table>"
        "<a href='/RTL/search/?q=&startrow=25'>Next</a></body></html>"
    )

    def fetch_text(url: str, _timeout: int) -> str:
        return empty_html

    deps = _FakeDeps(
        {
            "phenom": [
                {
                    "name": "Empty Tenant (Phenom)",
                    "studio": "Empty Tenant",
                    "adapter": "phenom",
                    "listing_url": "https://jobsearch.example.com/EmptyTenant/",
                    "enabledByDefault": True,
                }
            ]
        }
    )
    _bind(deps)
    rows = phenom_runner.run_phenom_sources_source(
        fetch_text=fetch_text, timeout_s=5, retries=0, backoff_s=0
    )
    assert rows == []
    diag = deps.SOURCE_DIAGNOSTICS["phenom_sources"]
    assert diag["adapter"] == "phenom"
    details = diag["details"]
    assert details and details[0].get("zeroKeptClassification") == "legit_empty"


def test_phenom_runner_missing_listing_url_reports_error(_bind) -> None:
    deps = _FakeDeps(
        {
            "phenom": [
                {
                    "name": "Broken (Phenom)",
                    "studio": "Broken",
                    "adapter": "phenom",
                    "listing_url": "",
                    "enabledByDefault": True,
                }
            ]
        }
    )
    _bind(deps)
    rows = phenom_runner.run_phenom_sources_source(
        fetch_text=lambda url, t: "", timeout_s=5, retries=0, backoff_s=0
    )

    assert rows == []
    diag = deps.SOURCE_DIAGNOSTICS["phenom_sources"]
    detail = diag["details"][0]
    assert detail["status"] == "error"
    assert "missing listing_url" in detail["error"]
    assert detail["keptCount"] == 0
    assert diag["partialErrors"] == ["phenom:Broken (Phenom): missing listing_url"]
    assert diag["partialFailure"]["failedBoards"] == 1
    assert diag["partialFailure"]["summary"] == "1/1 boards failed"


def test_phenom_plugin_registered_and_dispatchable() -> None:
    from src.jobs.adapters.plugins import default_registry
    from src.jobs.adapters.plugins.provider_api import ensure_registered
    from src.jobs.adapters.plugins.types import AdapterPluginContext

    ensure_registered()
    plugin, _selection = default_registry.select(
        AdapterPluginContext(family="provider_api", adapter_key="phenom_sources")
    )
    assert plugin is not None
    assert plugin.name == "phenom_sources"
