from __future__ import annotations

from pathlib import Path
from typing import Any

from src.jobs.adapters.plugins.static import giantsquid
from src.jobs.adapters.plugins.types import AdapterPluginContext

_FIXTURES = Path(__file__).resolve().parents[4] / "fixtures" / "fix4"


def _source_row() -> dict[str, Any]:
    return {
        "id": "static:listing_url:https://www.giantsquidstudios.com/jobs",
        "name": "Giant Squid",
        "studio": "Giant Squid",
        "company": "Giant Squid",
    }


def test_giantsquid_plugin_reads_job_entries_and_remote_flag_from_fixtures() -> None:
    listing = (_FIXTURES / "giantsquid_listing.html").read_text(encoding="utf-8")
    details = {
        "https://www.giantsquidstudios.com/ENVIRONMENT-ARTIST": (
            _FIXTURES / "gs_detail_environment.html"
        ).read_text(encoding="utf-8"),
        "https://www.giantsquidstudios.com/VFX-ARTIST": (
            _FIXTURES / "gs_detail_vfx.html"
        ).read_text(encoding="utf-8"),
        "https://www.giantsquidstudios.com/QA-TESTER": (_FIXTURES / "gs_detail_qa.html").read_text(
            encoding="utf-8"
        ),
    }

    def fetch_text(url: str, _timeout_s: int) -> str:
        if url == "https://www.giantsquidstudios.com/jobs":
            return listing
        if url in details:
            return details[url]
        raise RuntimeError(f"HTTP 404 {url}")

    source_row = _source_row()
    rows = giantsquid.run(
        fetch_text=fetch_text,
        timeout_s=10,
        retries=0,
        backoff_s=0.0,
        pages=["https://www.giantsquidstudios.com/jobs"],
        source_row=source_row,
    )

    by_title = {row["title"]: row for row in rows}
    assert set(by_title) == {"ENVIRONMENT ARTIST", "VFX ARTIST", "QA TESTER"}
    for row in rows:
        assert row["city"] == ""
        assert row["country"] == ""
        assert row["locations"] == []
        assert row["workType"] == "Remote"
        assert row["locationSummary"] == "Remote"
        assert row["company"] == "Giant Squid"
    assert source_row["_staticPluginMeta"]["classification"] == "ok_with_jobs"


def test_giantsquid_plugin_leaves_location_blank_when_detail_has_no_remote_claim() -> None:
    listing = (_FIXTURES / "giantsquid_listing.html").read_text(encoding="utf-8")

    def fetch_text(url: str, _timeout_s: int) -> str:
        if url == "https://www.giantsquidstudios.com/jobs":
            return listing
        return "<html><body><p>This role is based in our studio.</p></body></html>"

    rows = giantsquid.run(
        fetch_text=fetch_text,
        timeout_s=10,
        retries=0,
        backoff_s=0.0,
        pages=["https://www.giantsquidstudios.com/jobs"],
        source_row=_source_row(),
    )

    assert len(rows) == 3
    for row in rows:
        assert row["city"] == ""
        assert row["country"] == ""
        assert row["workType"] == ""
        assert row["locationSummary"] == ""


def test_giantsquid_plugin_ignores_non_job_cargo_pages() -> None:
    html = """<script type="text/json">{"pages": [
      {"url": "ENVIRONMENT-ARTIST", "title": "ENVIRONMENT ARTIST", "set_id": 8130367},
      {"url": "Designer-Interview", "title": "Designer Interview", "set_id": 999},
      {"url": "Designer-Interview-2", "title": "Designer Interview"}
    ]}</script>"""

    def fetch_text(url: str, _timeout_s: int) -> str:
        if url == "https://www.giantsquidstudios.com/jobs":
            return html
        return "<html><body><p>This role is based in our studio.</p></body></html>"

    rows = giantsquid.run(
        fetch_text=fetch_text,
        timeout_s=10,
        retries=0,
        backoff_s=0.0,
        pages=["https://www.giantsquidstudios.com/jobs"],
        source_row=_source_row(),
    )

    assert [row["title"] for row in rows] == ["ENVIRONMENT ARTIST"]


def test_giantsquid_plugin_claims_giantsquid_hosts() -> None:
    assert giantsquid.can_handle(
        AdapterPluginContext(
            family="static",
            adapter_key="static",
            source_identity="www.giantsquidstudios.com",
        )
    )
    assert not giantsquid.can_handle(
        AdapterPluginContext(family="static", adapter_key="static", source_identity="example.com")
    )
