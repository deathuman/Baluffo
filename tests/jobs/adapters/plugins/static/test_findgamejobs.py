from __future__ import annotations

from pathlib import Path
from typing import Any

from src.jobs import canonicalize
from src.jobs.adapters.plugins.static import findgamejobs
from src.jobs.adapters.plugins.types import AdapterPluginContext

_FIXTURES = Path(__file__).resolve().parents[4] / "fixtures" / "fix4"
_REPORT_URL = "https://findgamejobs.com/hiring-report"
_CD_PROJEKT_LINK = "https://findgamejobs.com/job/smartrecruiters-cd-projekt-red-744000167909059"
_SCOPELY_LINK = "https://findgamejobs.com/job/greenhouse-scopely-5520218008"
_TWO_K_LINK = "https://findgamejobs.com/job/greenhouse-2k-8225674003"
_RIOT_LINK = "https://findgamejobs.com/job/greenhouse-riot-games-8410913"
_FETCHED_AT = "2026-12-27T20:00:00+00:00"


def _source_row() -> dict[str, Any]:
    return {
        "id": "static:listing_url:https://findgamejobs.com/hiring-report",
        "name": "OyunStüdyosu (Manual Website)",
        "studio": "OyunStüdyosu",
        "company": "OyunStüdyosu",
    }


def _fixture(name: str) -> str:
    return (_FIXTURES / name).read_text(encoding="utf-8")


def test_findgamejobs_plugin_follows_report_category_links_and_hydrates_locations() -> None:
    report = _fixture("findgamejobs_hiring_report.html")
    category_art = _fixture("findgamejobs_category_art.html")
    detail_sr = _fixture("fgj_detail_sr.html")
    calls: list[str] = []

    def fetch_text(url: str, _timeout_s: int) -> str:
        calls.append(url)
        if url == _REPORT_URL:
            return report
        if url == "https://findgamejobs.com/jobs/art":
            return category_art
        if url.startswith("https://findgamejobs.com/jobs/"):
            return "<html><body></body></html>"
        if url == _CD_PROJEKT_LINK:
            return detail_sr
        return ""

    source_row = _source_row()
    rows = findgamejobs.run(
        fetch_text=fetch_text,
        timeout_s=10,
        retries=0,
        backoff_s=0.0,
        pages=[_REPORT_URL],
        source_row=source_row,
    )

    by_link = {row["jobLink"]: row for row in rows}
    assert len(by_link) == 50
    category_calls = [url for url in calls if "/jobs/" in url]
    assert len(category_calls) == 9
    assert "https://findgamejobs.com/jobs/art" in category_calls

    remote = by_link[_CD_PROJEKT_LINK]
    assert remote["title"] == "Senior World Building Technical Artist"
    assert remote["company"] == "CD PROJEKT RED"
    assert remote["city"] == ""
    assert remote["country"] == "CA"
    assert remote["locationSummary"] == "Remote, CA"
    assert remote["workType"] == "Remote"
    assert remote["locations"] == []

    card_only = by_link[_SCOPELY_LINK]
    assert card_only["title"] == "Art Director - Pikmin Bloom | アートディレクター"
    assert card_only["company"] == "Scopely"
    assert card_only["city"] == "Tokyo"
    assert card_only["country"] == "JP"
    assert card_only["locationSummary"] == "Tokyo, JP"
    assert card_only["locations"] == [{"city": "Tokyo", "country": "JP"}]

    multi_location = by_link[_TWO_K_LINK]
    assert multi_location["title"] == "Junior Game Capture Artist"
    assert multi_location["company"] == "2K"
    assert multi_location["city"] == "Los Angeles"
    assert multi_location["country"] == "US"
    assert multi_location["locationSummary"] == "Los Angeles, US | Novato, US"
    assert multi_location["locations"] == [
        {"city": "Los Angeles", "country": "US"},
        {"city": "Novato", "country": "US"},
    ]

    for row in (card_only, multi_location):
        canonical = canonicalize.canonicalize_job(
            dict(row),
            source="findgamejobs",
            fetched_at=_FETCHED_AT,
        )
        assert canonical is not None
        assert canonical.city == row["city"]
        assert canonical.country == row["country"]
        assert canonical.locations == row["locations"]
        assert canonical.locationSummary == row["locationSummary"]
    assert source_row["_staticPluginMeta"]["classification"] == "ok_with_jobs"


def test_findgamejobs_plugin_hydrates_onsite_location_from_saved_detail_fixture() -> None:
    listing = (
        "<html><body>"
        f'<a href="{_RIOT_LINK}"><h3>Senior Technical Artist, Rigging</h3></a>'
        "</body></html>"
    )
    detail_onsite = _fixture("fgj_onsite.html")

    def fetch_text(url: str, _timeout_s: int) -> str:
        if url == _REPORT_URL:
            return listing
        if url == _RIOT_LINK:
            return detail_onsite
        return ""

    source_row = _source_row()
    source_row["company"] = "Riot Games"
    source_row["studio"] = "Riot Games"
    rows = findgamejobs.run(
        fetch_text=fetch_text,
        timeout_s=10,
        retries=0,
        backoff_s=0.0,
        pages=[_REPORT_URL],
        source_row=source_row,
    )

    assert len(rows) == 1
    onsite = rows[0]
    assert onsite["title"] == "Senior Technical Artist, Rigging"
    assert onsite["company"] == "Riot Games"
    assert onsite["city"] == "Shanghai"
    assert onsite["country"] == "CN"
    assert onsite["locationSummary"] == "Shanghai, CN"
    assert onsite["locations"] == [{"city": "Shanghai", "country": "CN"}]


def test_findgamejobs_plugin_fails_when_a_report_category_cannot_be_fetched() -> None:
    report = _fixture("findgamejobs_hiring_report.html")

    def fetch_text(url: str, _timeout_s: int) -> str:
        if url == _REPORT_URL:
            return report
        if url == "https://findgamejobs.com/jobs/art":
            return "<html><body></body></html>"
        if "/jobs/" in url:
            raise RuntimeError("HTTP 503")
        return ""

    source_row = _source_row()
    rows = findgamejobs.run(
        fetch_text=fetch_text,
        timeout_s=10,
        retries=0,
        backoff_s=0.0,
        pages=[_REPORT_URL],
        source_row=source_row,
    )

    assert rows == []
    meta = source_row["_staticPluginMeta"]
    assert meta["extractorHint"] == "category_fetch_failed"
    assert "category fetch failed" in meta["error"]
    assert meta["browserFallbackRecommended"] is False


def test_findgamejobs_plugin_marks_report_without_listing_links_as_dead_listing_page() -> None:
    html = "<html><body><h1>Game industry hiring report</h1></body></html>"
    source_row = _source_row()

    rows = findgamejobs.run(
        fetch_text=lambda _url, _timeout: html,
        timeout_s=10,
        retries=0,
        backoff_s=0.0,
        pages=[_REPORT_URL],
        source_row=source_row,
    )

    assert rows == []
    meta = source_row["_staticPluginMeta"]
    assert meta["classification"] == "dead_listing_page"
    assert meta["deadListingPageCount"] == 1
    assert meta["browserFallbackRecommended"] is False


def test_findgamejobs_plugin_claims_findgamejobs_hosts() -> None:
    assert findgamejobs.can_handle(
        AdapterPluginContext(
            family="static", adapter_key="static", source_identity="findgamejobs.com"
        )
    )
    assert not findgamejobs.can_handle(
        AdapterPluginContext(family="static", adapter_key="static", source_identity="example.com")
    )
