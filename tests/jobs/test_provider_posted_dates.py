"""Regression tests for provider posted-date extraction (B6)."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import pytest

from src.jobs.adapters import provider_api
from src.jobs.adapters import provider_structured_listing as workday_runner
from src.jobs.adapters.community import parse_gamejobs_html
from src.jobs.adapters.parsers.json_payloads import (
    parse_pinpoint_jobs_payload,
    parse_recruitee_jobs_payload,
)
from src.jobs.adapters.parsers.provider_html import (
    breezy_published_dates_from_payload,
    parse_breezy_jobs_html,
)
from src.jobs.adapters.plugins.provider_api import html_board as html_board_runner
from src.jobs.common.datetime_utils import parse_datetime, to_iso
from tests.helpers.inline_jobs_builders import make_jobs_test_provider_posted_dates_92


def test_recruitee_utc_suffix_parses_to_iso() -> None:
    rows = parse_recruitee_jobs_payload(
        {
            "offers": [
                {
                    "id": 1,
                    "title": "Gameplay Programmer",
                    "careers_url": "https://studio.recruitee.com/o/gameplay-programmer",
                    "published_at": "2026-03-18 08:00:00 UTC",
                }
            ]
        },
        "studio",
        fallback_company="Studio",
    )

    assert len(rows) == 1
    assert to_iso(rows[0]["postedAt"]) == "2026-03-18T08:00:00+00:00"


def test_relative_datetime_text_parses_against_given_now() -> None:
    now = datetime(2026, 12, 15, 12, 0, tzinfo=UTC)

    assert to_iso("Posted Today", now=now) == "2026-12-15T12:00:00+00:00"
    assert to_iso("Posted 3 Days Ago", now=now) == "2026-12-12T12:00:00+00:00"
    assert to_iso("Posted 30+ Days Ago", now=now) == "2026-11-15T12:00:00+00:00"
    assert to_iso("2 hours ago", now=now) == "2026-12-15T10:00:00+00:00"
    assert parse_datetime("not a date", now=now) is None


def test_workday_api_row_converts_relative_posted_on() -> None:
    now = datetime(2026, 12, 15, 12, 0, tzinfo=UTC)
    row = workday_runner._workday_api_job_row(
        {
            "title": "Technical Artist",
            "externalPath": "/job/Remote/Technical-Artist_JR1",
            "locationsText": "Remote",
            "postedOn": "Posted 3 Days Ago",
        },
        site_base_url="https://studio.wd5.myworkdayjobs.com/Site",
        fallback_company="Studio",
        now=now,
    )

    assert row is not None
    assert row["postedAt"] == "2026-12-12T12:00:00+00:00"


def test_workday_api_row_parses_compact_location_slugs() -> None:
    cases = [
        ("Singapore-CapitaSky", "Singapore", "SG", "Singapore, SG"),
        ("US-California-Palo Alto", "Palo Alto", "US", "Palo Alto, US"),
        ("Singapore-Guoco Midtown", "Singapore", "SG", "Singapore, SG"),
        ("Japan-Tokyo-Business Tower", "Tokyo", "JP", "Tokyo, JP"),
    ]
    for location_text, city, country, summary in cases:
        row = workday_runner._workday_api_job_row(
            {
                "title": "Game Site Reliability Engineer",
                "externalPath": "/job/Singapore-CapitaSky/Game-SRE_JR1",
                "locationsText": location_text,
            },
            site_base_url="https://tencent.wd1.myworkdayjobs.com/Tencent_Careers",
            fallback_company="Tencent",
        )
        assert row is not None
        assert (
            row["city"],
            row["country"],
            row["locationSummary"],
        ) == make_jobs_test_provider_posted_dates_92(city, country, summary), location_text


def test_workday_api_row_parses_parenthetical_locations() -> None:
    cases = [
        ("Spain (Barcelona)", "Barcelona", "ES"),
        ("Bulgaria (Sofia)", "Sofia", "BG"),
        ("North Macedonia (Skopje)", "Skopje", "MK"),
        ("Israel (Tel Aviv-Yafo)", "Tel Aviv-Yafo", "IL"),
        ("Gibraltar (Waterport Wharf)", "Waterport Wharf", "GI"),
        ("AUS - NSW (North Ryde)", "North Ryde", "AU"),
        ("NZL - Canterbury (Christchurch)", "Christchurch", "NZ"),
    ]
    for location_text, city, country in cases:
        row = workday_runner._workday_api_job_row(
            {
                "title": "Game Engineer",
                "externalPath": "/job/Spain-Barcelona/Game-Engineer_R1",
                "locationsText": location_text,
            },
            site_base_url="https://studio.wd3.myworkdayjobs.com/Site",
            fallback_company="Studio",
        )
        assert row is not None
        assert (row["city"], row["country"]) == (city, country), location_text


def test_workday_api_row_uses_external_path_when_text_has_multiple_locations() -> None:
    cases = [
        ("3 Locations", "/job/Noida-UP-IN/Tech-Lead_R1", "Noida", "IN"),
        ("3 Locations", "/job/Las-Vegas-NV-US/Principal_R1", "Las Vegas", "US"),
        ("2 Locations", "/job/North-Ryde-NSW-AU/Customer_R1", "North Ryde", "AU"),
        ("3 Locations", "/job/Quincy-MA-US/Responsible_R1", "Quincy", "US"),
        ("2 Locations", "/job/NZL---Canterbury-Christchurch/Field_R1", "Christchurch", "NZ"),
    ]
    for location_text, external_path, city, country in cases:
        row = workday_runner._workday_api_job_row(
            {
                "title": "Game Engineer",
                "externalPath": external_path,
                "locationsText": location_text,
            },
            site_base_url="https://studio.wd3.myworkdayjobs.com/Site",
            fallback_company="Studio",
        )
        assert row is not None
        assert (row["city"], row["country"]) == (city, country), external_path


def test_pinpoint_deadline_is_not_used_as_posted_date() -> None:
    payload = {
        "data": [
            {
                "id": "p1",
                "title": "Gameplay Engineer",
                "url": "https://studio.pinpointhq.com/postings/p1",
                "deadline_at": "2026-12-31T23:59:59+00:00",
            },
            {
                "id": "p2",
                "title": "Game Designer",
                "url": "https://studio.pinpointhq.com/postings/p2",
                "opened_at": "2026-03-01T12:00:00+00:00",
                "deadline_at": "2026-12-31T23:59:59+00:00",
            },
        ]
    }

    rows = parse_pinpoint_jobs_payload(payload, "studio", fallback_company="Studio")

    assert len(rows) == 2
    assert rows[0]["postedAt"] == ""
    assert rows[1]["postedAt"] == "2026-03-01T12:00:00+00:00"


def test_breezy_parser_reads_published_date_from_json_feed() -> None:
    board_url = "https://acme.breezy.hr/"
    link = "https://acme.breezy.hr/p/abc123-game-designer"
    html = f"""
        <section class="positions">
          <a href="{link}"><h2>Game Designer</h2>
            <ul class="meta"><li class="location"><span>Remote</span></li></ul>
          </a>
        </section>
    """
    dates = breezy_published_dates_from_payload(
        [{"url": link, "published_date": "2026-03-18T08:00:00.000Z"}]
    )

    rows = parse_breezy_jobs_html(html, board_url, "Acme", published_dates=dates)

    assert len(rows) == 1
    assert rows[0]["postedAt"] == "2026-03-18T08:00:00.000Z"


def test_breezy_runner_enriches_dates_from_json_feed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    board_url = "https://acme.breezy.hr/"
    link = "https://acme.breezy.hr/p/abc123-game-designer"
    html = f"""
        <section class="positions">
          <a href="{link}"><h2>Game Designer</h2>
            <ul class="meta"><li class="location"><span>Remote</span></li></ul>
          </a>
        </section>
    """
    json_text = json.dumps([{"url": link, "published_date": "2026-03-18T08:00:00.000Z"}])

    def fake_fetch_text(url: str, _timeout: int) -> str:
        if url == board_url:
            return html
        if url == "https://acme.breezy.hr/json":
            return json_text
        raise AssertionError(f"unexpected url {url}")

    diagnostics: dict[str, Any] = {}
    monkeypatch.setattr(
        html_board_runner,
        "registry_entries",
        lambda _key: [
            {
                "name": "Acme (Breezy)",
                "studio": "Acme",
                "board_url": board_url,
            }
        ],
    )
    monkeypatch.setattr(
        html_board_runner,
        "set_source_diagnostics",
        lambda name, **kwargs: diagnostics.setdefault(name, kwargs),
    )

    rows = provider_api.run_breezy_sources_source(
        fetch_text=fake_fetch_text,
        timeout_s=5,
        retries=0,
        backoff_s=0,
    )

    assert len(rows) == 1
    assert rows[0]["postedAt"] == "2026-03-18T08:00:00.000Z"


def test_gamejobs_parser_converts_relative_card_time() -> None:
    now = datetime(2026, 12, 15, 12, 0, tzinfo=UTC)
    html = """
        <div class="job">
          <a class="title" href="/senior-gameplay-programmer">Senior Gameplay Programmer</a>
          <div>
            <a href="/search?c=Pixel+Forge" class="c">Pixel Forge</a> ·
            <a href="/search?w=Remote" class="w">Remote</a> · 2 hours ago ·
          </div>
        </div>
    """

    rows = parse_gamejobs_html(html, base_url="https://gamejobs.co/", now=now)

    assert len(rows) == 1
    assert rows[0]["postedAt"] == "2026-12-15T10:00:00+00:00"
