"""djinni.co adapter: JSON-LD parsing, listing pagination, and the title filter."""

from __future__ import annotations

import json
from typing import Any

import pytest

from src import jobs_fetcher as jf
from src.jobs.adapters import community
from src.jobs_fetcher_registry import DEFAULT_SOURCE_LOADER_NAMES, SOURCE_REPORT_META

LISTING = "https://djinni.co/jobs/?domain=gamedev"


def _posting(
    identifier: int,
    title: str,
    company: str,
    *,
    same_as: str | None = "https://example-studio.com/",
    **extra: Any,
) -> dict[str, Any]:
    posting: dict[str, Any] = {
        "@context": "https://schema.org/",
        "@type": "JobPosting",
        "category": "Game Design",
        "datePosted": "2026-12-11T22:08:07.055785",
        "directApply": True,
        "employmentType": "FULL_TIME",
        "identifier": identifier,
        "industry": "gamedev",
        "title": title,
        "url": f"https://djinni.co/jobs/{identifier}-{title.lower().replace(' ', '-')}/",
        "validThrough": "2027-01-10T22:08:07.055785",
    }
    organisation: dict[str, Any] = {"@type": "Organization", "name": company}
    if same_as is not None:
        organisation["sameAs"] = same_as
    posting["hiringOrganization"] = organisation
    posting.update(extra)
    return posting


def _page(*postings: dict[str, Any]) -> str:
    return (
        '<html><head><script type="application/ld+json">'
        + json.dumps(list(postings))
        + "</script></head><body></body></html>"
    )


def test_parse_djinni_jsonld_maps_a_posting() -> None:
    html = _page(
        _posting(
            862242,
            "Senior Technical Artist",
            "Bitwise Alchemy",
            same_as="https://www.bitwisealchemy.com/",
            description="Remote-only consulting studio.",
            jobLocationType="TELECOMMUTE",
        )
    )

    rows = jf.parse_djinni_jsonld(html, base_url=LISTING)

    assert len(rows) == 1
    row = rows[0]
    assert row["sourceJobId"] == "djinni:862242"
    assert row["title"] == "Senior Technical Artist"
    # Company identity rides the fields the other adapters already use.
    assert row["company"] == "Bitwise Alchemy"
    assert row["studio"] == "Bitwise Alchemy"
    assert row["jobLink"] == "https://djinni.co/jobs/862242-senior-technical-artist/"
    assert row["postedAt"] == "2026-12-11T22:08:07.055785"
    assert row["contractType"] == "Full-time"
    assert row["workType"] == "Remote"
    assert (row["city"], row["country"]) == ("", "")
    assert row["sector"] == "Game"
    assert row["description"] == "Remote-only consulting studio."


def test_parse_djinni_jsonld_uses_the_office_address_for_an_on_site_role() -> None:
    html = _page(
        _posting(
            858960,
            "Intern QA Engineer (Game)",
            "QATestLab",
            jobLocation={
                "@type": "Place",
                "address": {
                    "@type": "PostalAddress",
                    "addressCountry": "Ukraine",
                    "addressLocality": ["Rivne", "Khmelnytskyi"],
                },
            },
        )
    )

    row = jf.parse_djinni_jsonld(html, base_url=LISTING)[0]

    assert (row["city"], row["country"]) == ("Rivne", "UA")
    assert row["workType"] == ""
    # The title carries "Intern", so the shared contract mapping keeps it.
    assert row["contractType"] == "Internship"


def test_parse_djinni_jsonld_drops_gambling_and_affiliate_titles() -> None:
    """The four noise titles measured on the live gamedev slice never become rows."""
    html = _page(
        _posting(1, "Head of Media Buying / Affiliate (Gaming)", "HiPublic"),
        _posting(2, "BizDev / Business Development Manager", "OptiPlay"),
        _posting(3, "Affiliate Manager (Sweepstakes/Social Casino)", "Uptowin"),
        _posting(4, "Senior Slot Game Producer", "JetArt Games"),
        _posting(5, "Game Producer", "OptiPlay"),
        _posting(6, "User Acquisition Manager - Offerwalls", "Tatem Games"),
    )

    rows = jf.parse_djinni_jsonld(html, base_url=LISTING)

    assert [row["title"] for row in rows] == ["Game Producer"]
    assert rows[0]["company"] == "OptiPlay"


def test_parse_djinni_jsonld_keeps_a_game_role_with_a_noise_free_title() -> None:
    html = _page(_posting(1, "Senior Technical Artist", "Bitwise Alchemy"))

    assert len(jf.parse_djinni_jsonld(html, base_url=LISTING)) == 1


def test_parse_djinni_jsonld_ignores_a_page_outside_the_gamedev_domain() -> None:
    """A followed `/jobs/` redirect answers with every domain; only gamedev stays."""
    html = _page(
        _posting(1, "Game Producer", "OptiPlay"),
        _posting(2, "Ruby Developer", "Fintech Co", industry="ruby"),
    )

    rows = jf.parse_djinni_jsonld(html, base_url="https://djinni.co/jobs/")

    assert [row["company"] for row in rows] == ["OptiPlay"]


def test_parse_djinni_jsonld_reads_a_graph_wrapper_and_skips_a_broken_block() -> None:
    graph = _page(
        {"@context": "https://schema.org/", "@graph": [_posting(1, "Level Designer", "BAZU")]}
    )
    broken = '<script type="application/ld+json">{not json</script>'

    rows = jf.parse_djinni_jsonld(broken + graph, base_url=LISTING)

    assert [row["title"] for row in rows] == ["Level Designer"]


def test_parse_djinni_jsonld_falls_back_to_the_company_site_host() -> None:
    html = _page(_posting(1, "2D Animator", "", same_as="https://www.turbostars.games/careers"))

    rows = jf.parse_djinni_jsonld(html, base_url=LISTING)

    assert rows[0]["company"] == "turbostars.games"
    assert rows[0]["studio"] == "turbostars.games"


def test_parse_djinni_jsonld_skips_a_posting_with_no_title_or_link() -> None:
    no_title = _posting(1, "Game Designer", "AB Games")
    no_title.pop("title")
    no_link = _posting(2, "Level Designer", "BAZU")
    no_link.pop("url")

    assert jf.parse_djinni_jsonld(_page(no_title, no_link), base_url=LISTING) == []


def test_run_djinni_source_stops_on_the_short_last_page() -> None:
    pages = {
        "https://djinni.co/jobs/?domain=gamedev": _page(
            _posting(1, "Game Producer", "OptiPlay"),
            _posting(2, "Level Designer", "BAZU"),
        ),
        "https://djinni.co/jobs/?domain=gamedev&page=2": _page(
            _posting(3, "2D Animator", "Turbo Stars")
        ),
    }
    requested: list[str] = []

    def fake_fetch_text(url: str, timeout: int) -> str:
        requested.append(url)
        return pages[url]

    rows = community.run_djinni_source(
        fetch_text=fake_fetch_text, timeout_s=5, retries=1, backoff_s=0.1
    )

    assert [row["sourceJobId"] for row in rows] == ["djinni:1", "djinni:2", "djinni:3"]
    assert requested == list(pages)


def test_run_djinni_source_stops_when_a_page_repeats() -> None:
    """A full page of ids already seen ends the walk instead of paging on."""
    first = _page(
        _posting(1, "Game Producer", "OptiPlay"),
        _posting(2, "Level Designer", "BAZU"),
    )
    requested: list[str] = []

    def fake_fetch_text(url: str, timeout: int) -> str:
        requested.append(url)
        return first

    rows = community.run_djinni_source(
        fetch_text=fake_fetch_text, timeout_s=5, retries=1, backoff_s=0.1
    )

    assert len(rows) == 2
    assert len(requested) == 2


def test_run_djinni_source_raises_when_the_first_page_fails() -> None:
    from src.exceptions import AdapterValidationError

    def failing_fetch_text(url: str, timeout: int) -> str:
        raise OSError("HTTP 403 for djinni")

    with pytest.raises(AdapterValidationError):
        community.run_djinni_source(
            fetch_text=failing_fetch_text, timeout_s=5, retries=0, backoff_s=0.0
        )


def test_run_djinni_source_reports_a_failed_later_page_as_truncated() -> None:
    page_one = _page(
        _posting(1, "Game Producer", "OptiPlay"),
        _posting(2, "Level Designer", "BAZU"),
    )

    def fake_fetch_text(url: str, timeout: int) -> str:
        if url == LISTING:
            return page_one
        raise OSError("HTTP 503 for djinni page 2")

    rows = community.run_djinni_source(
        fetch_text=fake_fetch_text, timeout_s=5, retries=0, backoff_s=0.0
    )

    assert len(rows) == 2
    from src.jobs.common.config import SOURCE_DIAGNOSTICS

    pagination = SOURCE_DIAGNOSTICS["djinni"]["pagination"]
    assert pagination["pagesFetched"] == 1
    assert pagination["paginationTruncated"] is True
    assert pagination["paginationPagesNotFetched"] == 1


def test_run_djinni_source_follows_past_the_old_twenty_page_cap() -> None:
    pages = {
        "https://djinni.co/jobs/?domain=gamedev": _page(
            _posting(1, "Game Producer", "OptiPlay"),
            _posting(2, "Level Designer", "BAZU"),
        )
    }
    for page_number in range(2, 23):
        pages[f"https://djinni.co/jobs/?domain=gamedev&page={page_number}"] = _page(
            _posting(page_number * 10, "Game Producer", "OptiPlay"),
            _posting(page_number * 10 + 1, "Level Designer", "BAZU"),
        )
    pages["https://djinni.co/jobs/?domain=gamedev&page=23"] = _page(
        _posting(999, "Game Producer", "OptiPlay")
    )
    requested: list[str] = []

    def fake_fetch_text(url: str, timeout: int) -> str:
        requested.append(url)
        return pages[url]

    rows = community.run_djinni_source(
        fetch_text=fake_fetch_text, timeout_s=5, retries=0, backoff_s=0.0
    )

    assert len(rows) == 2 * 21 + 2 + 1
    assert len(requested) == 23
    from src.jobs.common.config import SOURCE_DIAGNOSTICS

    pagination = SOURCE_DIAGNOSTICS["djinni"]["pagination"]
    assert pagination["pagesFetched"] == 23
    assert pagination["collectedCount"] == len(rows)
    assert pagination["paginationTruncated"] is False


def test_djinni_is_registered_as_a_source_loader() -> None:
    assert "djinni" in DEFAULT_SOURCE_LOADER_NAMES
    assert SOURCE_REPORT_META["djinni"] == {
        "adapter": "html",
        "studio": "djinni",
        "fetchStrategy": "http",
    }
    # The legacy compatibility surface re-exports the same entrypoint.
    assert jf.run_djinni_source is community.run_djinni_source
    assert jf.parse_djinni_jsonld is community.parse_djinni_jsonld
