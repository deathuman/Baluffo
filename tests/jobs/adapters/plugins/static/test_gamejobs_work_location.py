from __future__ import annotations

from pathlib import Path
from typing import Any

from src.jobs.adapters.plugins.static import gamejobs_work


def _source_row() -> dict[str, Any]:
    return {
        "id": "static:listing_url:https://gamejobs.work/category/environment-artist",
        "name": "Game Jobs (Manual Website)",
        "studio": "Game Jobs",
        "company": "Game Jobs",
    }


def _run_plugin(pages: dict[str, str], errors: dict[str, Exception] | None = None):
    def fetch_text(url: str, _timeout_s: int) -> str:
        if errors and url in errors:
            raise errors[url]
        if url in pages:
            return pages[url]
        raise RuntimeError(f"HTTP 404 {url}")

    source_row = _source_row()
    rows = gamejobs_work.run(
        fetch_text=fetch_text,
        timeout_s=10,
        retries=0,
        backoff_s=0.0,
        pages=["https://gamejobs.work/category/environment-artist"],
        source_row=source_row,
    )
    return rows, source_row


def test_gamejobs_plugin_hydrates_country_from_saved_detail_page_fixture() -> None:
    fixture_dir = Path(__file__).resolve().parents[4] / "fixtures" / "fix4"
    rss = (fixture_dir / "gamejobs_rss.xml").read_text(encoding="utf-8")
    detail = (fixture_dir / "gamejobs_detail_brazil.html").read_text(encoding="utf-8")
    rows, source_row = _run_plugin(
        {
            "https://gamejobs.work/jobs.rss": rss,
            "https://gamejobs.work/": "<html><body></body></html>",
            "https://gamejobs.work/jobs/character-artist-51442512": detail,
        }
    )

    assert len(rows) == 1
    row = rows[0]
    assert row["title"] == "Character Artist"
    assert row["company"] == "Side"
    assert row["city"] == ""
    assert row["country"] == "BR"
    assert row["workType"] == "Remote"
    assert row["locations"] == [{"city": "", "country": "BR"}]
    assert row["locationSummary"] == "Brazil, Remote"
    assert source_row["_staticPluginMeta"]["classification"] == "ok_with_jobs"


def test_gamejobs_plugin_infers_country_from_rss_city_when_country_is_missing() -> None:
    xml = """<?xml version="1.0"?><rss version="2.0"><channel>
  <item>
    <title>3D Artist - Studio - Berlin</title>
    <link>https://gamejobs.work/jobs/3d-artist-berlin</link>
    <job:city>Berlin</job:city>
    <description><![CDATA[<p>Game art role.</p>]]></description>
  </item>
</channel></rss>"""
    rows, _ = _run_plugin(
        {"https://gamejobs.work/jobs.rss": xml},
        errors={"https://gamejobs.work/": RuntimeError("HTTP 500")},
    )

    assert len(rows) == 1
    assert rows[0]["city"] == "Berlin"
    assert rows[0]["country"] == "DE"
    assert rows[0]["locationSummary"] == "Berlin, DE"
