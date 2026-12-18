from __future__ import annotations

from typing import Any
from xml.sax.saxutils import escape as xml_escape

from src.jobs.adapters.plugins.static import gamejobs_work
from src.jobs.adapters.plugins.types import AdapterPluginContext

_HOMEPAGE_HTML = """
<html><body>
<a id="board-header-button" href="/jobs/new">Post a job for free</a>
<a href="/jobs/3d-artist-414787d0">
  <div>
    <h3>3D Artist</h3>
    <div>
      <span class="font-medium">An Indie GameDev Collective, based in Italy. Makers of W********</span>
      <span>&middot;</span>
      <span>Contract</span>
      <span>&middot;</span>
      <span>Worldwide</span>
    </div>
    <span class="text-xs whitespace-nowrap">7 hours</span>
    <span class="inline-flex items-center rounded-full px-2.5 py-0.5 text-xs font-medium">3D Artist</span>
  </div>
</a>
<a href="/jobs/3d-character-artist-internship-dbf69bd3">
  <div>
    <h3>3D Character Artist Internship</h3>
    <div>
      <span class="font-medium">German Game Dev Studio</span>
      <span>&middot;</span>
      <span>Internship</span>
      <span>&middot;</span>
      <span>Worldwide</span>
    </div>
    <span class="text-xs whitespace-nowrap">7 hours</span>
  </div>
</a>
<a href="/jobs/senior-game-3d-artist-6-month-ftc-594323c5">
  <div>
    <h3>Senior Game 3D Artist (6 month FTC)</h3>
    <div>
      <span class="font-medium">LEGO Digital Play</span>
      <span>&middot;</span>
      <span>Full-time</span>
      <span>&middot;</span>
      <span>London, GB</span>
    </div>
    <span class="text-xs whitespace-nowrap">7 hours</span>
  </div>
</a>
<a href="/jobs/3d-artist-414787d0/apply">Apply</a>
<a href="/">Game Artist Jobs</a>
</body></html>
"""

_RSS_XML = """<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:job="https://www.jobboardly.com/rss/job"><channel>
  <title>Game Artist Jobs RSS Feed</title>
  <item>
    <title>3D Artist - An Indie GameDev Collective, based in Italy. Makers of W******** - Remote</title>
    <link>https://gamejobs.work/jobs/3d-artist-414787d0</link>
    <description><![CDATA[<p>Here at Crocat Games, work on Willbound continues nonstop!</p>]]></description>
    <pubDate>Thu, 17 Dec 2026 05:55:27 -0600</pubDate>
  </item>
  <item>
    <title>3D Character Artist Internship - German Game Dev Studio - Remote</title>
    <link>https://gamejobs.work/jobs/3d-character-artist-internship-dbf69bd3</link>
    <description><![CDATA[<p>We are a very small team.</p>]]></description>
    <pubDate>Thu, 17 Dec 2026 05:57:24 -0600</pubDate>
  </item>
  <item>
    <title>Senior Game 3D Artist (6 month FTC) - LEGO Digital Play - London, GB</title>
    <link>https://gamejobs.work/jobs/senior-game-3d-artist-6-month-ftc-594323c5</link>
    <job:city>London</job:city>
    <job:state>England</job:state>
    <job:country>United Kingdom</job:country>
    <description><![CDATA[<p>At LEGO Digital Play, we build digital play.</p>]]></description>
    <pubDate>Thu, 17 Dec 2026 05:48:11 -0600</pubDate>
  </item>
  <item>
    <title>3D Art Generalist - Brookhaven - Voldex - Montreal, Quebec, Canada, Remote</title>
    <link>https://gamejobs.work/jobs/3d-art-generalist-brookhaven-11111111</link>
    <job:city>Montreal</job:city>
    <job:state>Quebec</job:state>
    <job:country>Canada</job:country>
    <description><![CDATA[<p>Voldex builds Brookhaven.</p>]]></description>
  </item>
  <item>
    <title>Hourglass - Remote Brazilian Studio - Remote</title>
    <link>https://gamejobs.work/jobs/hourglass-22222222</link>
    <description><![CDATA[<p>2026 was an amazing year here at Hourglass Studio.</p>]]></description>
  </item>
  <item>
    <title>Lead Character Artist - Epic Games -</title>
    <link>https://gamejobs.work/jobs/lead-character-artist-epic-33333333</link>
  </item>
  <item>
    <title>Stage_Character Artist H/F - Asobo Studio - Bordeaux</title>
    <link>https://gamejobs.work/jobs/stage_character-artist-h-f-44444444</link>
    <job:city>Bordeaux</job:city>
    <job:country>France</job:country>
  </item>
  <item>
    <title>Post a job for free</title>
    <link>https://gamejobs.work/jobs/new</link>
  </item>
</channel></rss>
"""


def _source_row() -> dict[str, Any]:
    return {
        "id": "static:listing_url:https://gamejobs.work/category/environment-artist",
        "name": "Game Jobs (Manual Website)",
        "studio": "Game Jobs",
        "company": "Game Jobs",
    }


def _fetch_text(pages: dict[str, str], errors: dict[str, Exception] | None = None):
    def fetch_text(url: str, _timeout_s: int) -> str:
        if errors and url in errors:
            raise errors[url]
        if url in pages:
            return pages[url]
        raise RuntimeError(f"HTTP 404 {url}")

    return fetch_text


def _run_plugin(pages: dict[str, str], errors: dict[str, Exception] | None = None):
    source_row = _source_row()
    rows = gamejobs_work.run(
        fetch_text=_fetch_text(pages, errors),
        timeout_s=10,
        retries=0,
        backoff_s=0.0,
        pages=["https://gamejobs.work/category/environment-artist"],
        source_row=source_row,
    )
    return rows, source_row


def test_gamejobs_plugin_reads_rss_fields_and_merges_card_contract() -> None:
    rows, source_row = _run_plugin(
        {
            "https://gamejobs.work/jobs.rss": _RSS_XML,
            "https://gamejobs.work/": _HOMEPAGE_HTML,
        }
    )
    by_link = {row["jobLink"]: row for row in rows}
    assert len(by_link) == 7
    assert "https://gamejobs.work/jobs/new" not in by_link

    artist = by_link["https://gamejobs.work/jobs/3d-artist-414787d0"]
    assert artist["title"] == "3D Artist"
    assert artist["company"] == "Crocat Games"
    assert artist["locationSummary"] == "Remote"
    assert artist["workType"] == "Remote"
    assert artist["contractType"] == "Contract"
    assert artist["adapter"] == "static"
    assert artist["source"] == "Game Jobs (Manual Website)"

    internship = by_link["https://gamejobs.work/jobs/3d-character-artist-internship-dbf69bd3"]
    assert internship["title"] == "3D Character Artist Internship"
    assert internship["company"] == "Unknown"
    assert internship["locationSummary"] == "Remote"
    assert internship["contractType"] == "Internship"

    lego = by_link["https://gamejobs.work/jobs/senior-game-3d-artist-6-month-ftc-594323c5"]
    assert lego["title"] == "Senior Game 3D Artist (6 month FTC)"
    assert lego["company"] == "LEGO Digital Play"
    assert lego["city"] == "London"
    assert lego["country"] == "United Kingdom"
    assert lego["locationSummary"] == "London, England, United Kingdom"
    assert lego["contractType"] == "Full-time"

    brookhaven = by_link["https://gamejobs.work/jobs/3d-art-generalist-brookhaven-11111111"]
    assert brookhaven["title"] == "3D Art Generalist - Brookhaven"
    assert brookhaven["company"] == "Voldex"
    assert brookhaven["locationSummary"] == "Montreal, Quebec, Canada, Remote"
    assert brookhaven["workType"] == "Remote"
    assert by_link["https://gamejobs.work/jobs/hourglass-22222222"]["company"] == (
        "Hourglass Studio"
    )
    assert (
        by_link["https://gamejobs.work/jobs/lead-character-artist-epic-33333333"]["company"]
        == "Epic Games"
    )
    assert (
        by_link["https://gamejobs.work/jobs/lead-character-artist-epic-33333333"]["locationSummary"]
        == ""
    )
    assert (
        by_link["https://gamejobs.work/jobs/stage_character-artist-h-f-44444444"]["company"]
        == "Asobo Studio"
    )
    assert source_row["_staticPluginMeta"]["classification"] == "ok_with_jobs"


def test_gamejobs_plugin_reads_rss_only_when_homepage_fails() -> None:
    rows, _source_row = _run_plugin(
        {"https://gamejobs.work/jobs.rss": _RSS_XML},
        errors={"https://gamejobs.work/": RuntimeError("HTTP 500")},
    )
    by_link = {row["jobLink"]: row for row in rows}
    lego = by_link["https://gamejobs.work/jobs/senior-game-3d-artist-6-month-ftc-594323c5"]
    assert lego["contractType"] == "Contract"
    assert lego["postedAt"] == "2026-12-17T11:48:11+00:00"
    assert by_link["https://gamejobs.work/jobs/3d-artist-414787d0"]["contractType"] == ""


def test_gamejobs_plugin_card_fallback_when_rss_is_empty() -> None:
    rows, source_row = _run_plugin(
        {
            "https://gamejobs.work/": _HOMEPAGE_HTML,
            "https://gamejobs.work/jobs.rss": "<rss><channel></channel></rss>",
        }
    )
    by_link = {row["jobLink"]: row for row in rows}
    assert set(by_link) == {
        "https://gamejobs.work/jobs/3d-artist-414787d0",
        "https://gamejobs.work/jobs/3d-character-artist-internship-dbf69bd3",
        "https://gamejobs.work/jobs/senior-game-3d-artist-6-month-ftc-594323c5",
    }
    assert by_link["https://gamejobs.work/jobs/3d-artist-414787d0"]["company"] == "Unknown"
    assert (
        by_link["https://gamejobs.work/jobs/3d-artist-414787d0"]["locationSummary"] == "Worldwide"
    )
    assert source_row["_staticPluginMeta"]["classification"] == "ok_with_jobs"


def test_gamejobs_plugin_does_not_return_partial_card_rows_when_rss_fails() -> None:
    rows, source_row = _run_plugin(
        {"https://gamejobs.work/": _HOMEPAGE_HTML},
        errors={"https://gamejobs.work/jobs.rss": RuntimeError("HTTP 500")},
    )
    assert rows == []
    meta = source_row["_staticPluginMeta"]
    assert meta["classification"] == "error"
    assert meta["extractorHint"] == "fetch_failed"
    assert "HTTP 500" in meta["error"]


def test_gamejobs_plugin_marks_total_fetch_failure_as_error() -> None:
    rows, source_row = _run_plugin(
        {},
        errors={
            "https://gamejobs.work/": RuntimeError("HTTP 500"),
            "https://gamejobs.work/jobs.rss": RuntimeError("HTTP 500"),
        },
    )
    assert rows == []
    meta = source_row["_staticPluginMeta"]
    assert meta["classification"] == "error"
    assert meta["extractorHint"] == "fetch_failed"
    assert "HTTP 500" in meta["error"]


def test_gamejobs_plugin_marks_empty_fetched_pages_as_parser_stale() -> None:
    rows, source_row = _run_plugin(
        {
            "https://gamejobs.work/": "<html><body></body></html>",
            "https://gamejobs.work/jobs.rss": "<rss><channel></channel></rss>",
        }
    )
    assert rows == []
    meta = source_row["_staticPluginMeta"]
    assert meta["classification"] == "parser_stale"
    assert meta["extractorHint"] == "gamejobs_work_listing_present_but_plugin_empty"


def test_gamejobs_plugin_claims_gamejobs_host() -> None:
    assert gamejobs_work.can_handle(
        AdapterPluginContext(family="static", adapter_key="static", source_identity="gamejobs.work")
    )
    assert not gamejobs_work.can_handle(
        AdapterPluginContext(family="static", adapter_key="static", source_identity="example.com")
    )


def test_full_static_source_flow_keeps_gamejobs_art_roles_without_game_keyword() -> None:
    from src.jobs.adapters import static as static_adapter

    pages = {
        "https://gamejobs.work/jobs.rss": _RSS_XML,
        "https://gamejobs.work/": _HOMEPAGE_HTML,
    }
    rows = static_adapter.run_static_source_entry_source(
        source_row={
            "name": "Game Jobs (Manual Website)",
            "studio": "Game Jobs",
            "company": "Game Jobs",
            "id": "static:listing_url:https://gamejobs.work/category/environment-artist",
            "adapter": "static",
            "pages": ["https://gamejobs.work/category/environment-artist"],
        },
        diagnostics_name="test_gamejobs_full_static_flow",
        fetch_text=_fetch_text(pages),
        timeout_s=5,
        retries=0,
        backoff_s=0.0,
        force_refresh_all=True,
    )
    titles = {row["title"] for row in rows}
    assert "Hourglass" in titles
    assert "3D Art Generalist - Brookhaven" in titles
    assert all(row["company"] != "Game Jobs" for row in rows)


def test_gamejobs_plugin_recovers_studio_names_and_falls_back_to_unknown() -> None:
    items = [
        (
            "3D Artist - Game Dev Studio based in Berlin - Remote",
            "point-blank",
            "<p>Point Blank Games is an independent game development studio based in Berlin.</p>",
        ),
        (
            "Environment Artist - Bristol-based independent studio - Remote",
            "lo-fi",
            "<p>Following the success of Kenshi, Bristol-based independent studio Lo-Fi Games is expanding.</p>",
        ),
        (
            "3D Artist - Leading Mobile Gaming Studio - Remote",
            "superplay",
            "<p>SuperPlay is a leading gaming company dedicated to mobile games.</p>",
        ),
        (
            "3D Animator - Unnannounced Game - Remote",
            "supercell",
            "<p>At Supercell, we create games.</p>",
        ),
        (
            "3D Animator - Global Leader in Gaming - Remote",
            "ubisoft",
            "<p>Company Description THE WORLD OF UBISOFT Ubisoft is a global leader in gaming.</p>",
        ),
        (
            "3D Artist & Weapon Artist - Building Game Ready Military Assets - Remote",
            "3dma",
            "<p>3DMA builds authentic, game-ready military assets.</p>",
        ),
        (
            "Environment Artist - Portuguese Game Studio - Remote",
            "ikonic",
            "<p>Send your CV and portfolio to jobs@ikonic.games.</p>",
        ),
        (
            "Character Artist - Mobile Games Studio - Remote",
            "unnamed",
            "<p>I am hiring a character artist for a mobile game studio.</p>",
        ),
        (
            "Environment Artist - Asobo Studio - Bordeaux",
            "asobo",
            "<p>Join our team.</p>",
        ),
    ]
    xml_items = "\n".join(
        f"<item><title>{xml_escape(title)}</title>"
        f"<link>https://gamejobs.work/jobs/{slug}</link>"
        f"<description><![CDATA[{desc}]]></description></item>"
        for title, slug, desc in items
    )
    xml = f'<?xml version="1.0"?><rss version="2.0"><channel>{xml_items}</channel></rss>'
    rows, _ = _run_plugin(
        {"https://gamejobs.work/jobs.rss": xml},
        errors={"https://gamejobs.work/": RuntimeError("HTTP 500")},
    )
    by_slug = {row["jobLink"].rsplit("/", 1)[-1]: row for row in rows}
    assert by_slug["point-blank"]["company"] == "Point Blank Games"
    assert by_slug["lo-fi"]["company"] == "Lo-Fi Games"
    assert by_slug["superplay"]["company"] == "SuperPlay"
    assert by_slug["supercell"]["company"] == "Supercell"
    assert by_slug["ubisoft"]["company"] == "Ubisoft"
    assert by_slug["3dma"]["company"] == "3DMA"
    assert by_slug["ikonic"]["company"] == "Ikonic Games"
    assert by_slug["unnamed"]["company"] == "Unknown"
    assert by_slug["asobo"]["company"] == "Asobo Studio"
