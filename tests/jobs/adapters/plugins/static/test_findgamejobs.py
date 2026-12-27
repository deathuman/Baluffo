from __future__ import annotations

from pathlib import Path
from typing import Any

from src.jobs.adapters.plugins.static import findgamejobs
from src.jobs.adapters.plugins.types import AdapterPluginContext

_FIXTURES = Path(__file__).resolve().parents[4] / "fixtures" / "fix4"


def _source_row() -> dict[str, Any]:
    return {
        "id": "static:listing_url:https://findgamejobs.com/hiring-report",
        "name": "OyunStüdyosu (Manual Website)",
        "studio": "OyunStüdyosu",
        "company": "OyunStüdyosu",
    }


def test_findgamejobs_plugin_reads_location_from_saved_detail_fixtures() -> None:
    listing = (_FIXTURES / "findgamejobs_listing.html").read_text(encoding="utf-8")
    details = {
        "https://findgamejobs.com/job/smartrecruiters-cd-projekt-red-744000167909059": (
            _FIXTURES / "fgj_detail_sr.html"
        ).read_text(encoding="utf-8"),
        "https://findgamejobs.com/job/greenhouse-riot-games-8410913": (
            _FIXTURES / "fgj_onsite.html"
        ).read_text(encoding="utf-8"),
    }

    def fetch_text(url: str, _timeout_s: int) -> str:
        if url == "https://findgamejobs.com/hiring-report":
            return listing
        if url in details:
            return details[url]
        raise RuntimeError(f"HTTP 404 {url}")

    source_row = _source_row()
    rows = findgamejobs.run(
        fetch_text=fetch_text,
        timeout_s=10,
        retries=0,
        backoff_s=0.0,
        pages=["https://findgamejobs.com/hiring-report"],
        source_row=source_row,
    )

    by_link = {row["jobLink"]: row for row in rows}
    assert len(by_link) == 2

    remote = by_link["https://findgamejobs.com/job/smartrecruiters-cd-projekt-red-744000167909059"]
    assert remote["title"] == "Senior World Building Technical Artist"
    assert remote["company"] == "OyunStüdyosu"
    assert remote["city"] == ""
    assert remote["country"] == "CA"
    assert remote["locationSummary"] == "Remote, CA"
    assert remote["workType"] == "Remote"
    assert remote["locations"] == []

    onsite = by_link["https://findgamejobs.com/job/greenhouse-riot-games-8410913"]
    assert onsite["title"] == "Senior Technical Artist, Rigging - Unpublished R&D Product"
    assert onsite["city"] == "Shanghai"
    assert onsite["country"] == "CN"
    assert onsite["locationSummary"] == "Shanghai, CN"
    assert onsite["locations"] == [{"city": "Shanghai", "country": "CN"}]
    assert source_row["_staticPluginMeta"]["classification"] == "ok_with_jobs"


def test_findgamejobs_plugin_marks_changed_report_page_as_parser_stale() -> None:
    html = "<html><body><h1>Game studio hiring report</h1></body></html>"
    source_row = _source_row()

    rows = findgamejobs.run(
        fetch_text=lambda _url, _timeout: html,
        timeout_s=10,
        retries=0,
        backoff_s=0.0,
        pages=["https://findgamejobs.com/hiring-report"],
        source_row=source_row,
    )

    assert rows == []
    assert source_row["_staticPluginMeta"]["classification"] == "parser_stale"


def test_findgamejobs_plugin_claims_findgamejobs_hosts() -> None:
    assert findgamejobs.can_handle(
        AdapterPluginContext(
            family="static", adapter_key="static", source_identity="findgamejobs.com"
        )
    )
    assert not findgamejobs.can_handle(
        AdapterPluginContext(family="static", adapter_key="static", source_identity="example.com")
    )
