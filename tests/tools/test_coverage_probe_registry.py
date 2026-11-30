"""Registered-board mode: two endpoints decide, under a control each URL shape supplies.

The check began as an EU Greenhouse guard, but the rule it encodes is not regional: a
registered board is flagged only when the endpoint the fetcher reads and the board's own
page both answer 404/410. Extending it means the endpoint pair must come from the board
model (never a guess), page-only adapters must stay out, and a control must share the
exact URL shape it vouches for -- a wrong Lever or Ashby template 404s healthy boards just
as the EU API move did.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import ModuleType

import pytest

_ROOT = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location(
    "coverage_probe_registry", _ROOT / "tools" / "coverage_probe.py"
)
assert _spec and _spec.loader
probe_mod: ModuleType = importlib.util.module_from_spec(_spec)
sys.modules["coverage_probe_registry"] = probe_mod
_spec.loader.exec_module(probe_mod)


def _row(adapter: str, row_id: str, **over: object) -> dict[str, object]:
    row: dict[str, object] = {
        "id": row_id,
        "adapter": adapter,
        "enabledByDefault": True,
        "registryState": "active",
    }
    row.update(over)
    return row


def _greenhouse(slug: str, **over: object) -> dict[str, object]:
    return _row("greenhouse", f"greenhouse:slug:{slug}", slug=slug, tenant=slug, **over)


def _statuses(mapping: dict[str, int]):
    def fake(url: str, *, timeout: float = 40.0) -> tuple[int, str]:
        return mapping.get(url, 200), ""

    return fake


def _verdicts(report: dict, verdict: str) -> list[str]:
    return [str(board["tenant"]) for board in report["boards"] if board["verdict"] == verdict]


def test_probeable_rows_are_active_enabled_boards_with_two_endpoints() -> None:
    rows = [
        _greenhouse("us-live", host="job-boards.greenhouse.io"),
        _row("lever", "lever:account:x", account="x"),
        _row(
            "ashby",
            "ashby:board_url:https://jobs.ashbyhq.com/x",
            board_url="https://jobs.ashbyhq.com/x",
        ),
        _row("static", "static:listing_url:https://x.com/jobs", listing_url="https://x.com/jobs"),
        _row(
            "teamtailor",
            "teamtailor:listing_url:https://x.teamtailor.com/jobs",
            listing_url="https://x.teamtailor.com/jobs",
        ),
        _greenhouse("disabled", enabledByDefault=False),
        _greenhouse("rejected", registryState="rejected"),
        _row("lever", "lever:account:", account=""),
    ]

    assert [row["id"] for row in rows if probe_mod.is_probeable_registry_row(row)] == [
        "greenhouse:slug:us-live",
        "lever:account:x",
        "ashby:board_url:https://jobs.ashbyhq.com/x",
    ]


def test_greenhouse_page_host_follows_the_api_region() -> None:
    europe = _greenhouse("eu-live", host="job-boards.eu.greenhouse.io")
    united_states = _greenhouse("us-live", host="job-boards.greenhouse.io")
    api_only = _greenhouse(
        "eu",
        host="boards-api.greenhouse.io",
        api_url="https://boards.eu.greenhouse.io/v1/boards/eu/jobs?content=true",
    )

    assert probe_mod.registry_board_endpoints(europe) == (
        "https://boards.eu.greenhouse.io/v1/boards/eu-live/jobs?content=true",
        "https://job-boards.eu.greenhouse.io/eu-live",
    )
    assert probe_mod.registry_board_endpoints(united_states) == (
        "https://boards-api.greenhouse.io/v1/boards/us-live/jobs?content=true",
        "https://job-boards.greenhouse.io/us-live",
    )
    # `boards-api` has no board pages: the page host comes from the API region, not the host.
    assert probe_mod.registry_board_endpoints(api_only) == (
        "https://boards.eu.greenhouse.io/v1/boards/eu/jobs?content=true",
        "https://job-boards.eu.greenhouse.io/eu",
    )


@pytest.mark.parametrize(
    ("row", "api", "page"),
    [
        (
            _row(
                "lever",
                "lever:account:aofl",
                account="aofl",
                api_url="https://api.lever.co/v0/postings/aofl?mode=json",
            ),
            "https://api.lever.co/v0/postings/aofl?mode=json",
            "https://jobs.lever.co/aofl",
        ),
        (
            _row(
                "ashby",
                "ashby:board_url:https://jobs.ashbyhq.com/voldex",
                board_url="https://jobs.ashbyhq.com/voldex",
            ),
            "https://api.ashbyhq.com/posting-api/job-board/voldex",
            "https://jobs.ashbyhq.com/voldex",
        ),
        (
            _row(
                "smartrecruiters",
                "smartrecruiters:company_id:CDPROJEKTRED",
                company_id="CDPROJEKTRED",
            ),
            "https://api.smartrecruiters.com/v1/companies/CDPROJEKTRED/postings",
            "https://jobs.smartrecruiters.com/CDPROJEKTRED",
        ),
        (
            _row(
                "recruitee",
                "recruitee:api_url:https://framestore.recruitee.com/api/offers/",
                api_url="https://framestore.recruitee.com/api/offers/",
            ),
            "https://framestore.recruitee.com/api/offers/",
            "https://framestore.recruitee.com/",
        ),
        (
            _row(
                "personio",
                "personio:feed_url:https://stratosphere-games.jobs.personio.de/xml",
                feed_url="https://stratosphere-games.jobs.personio.de/xml",
            ),
            "https://stratosphere-games.jobs.personio.de/xml",
            "https://stratosphere-games.jobs.personio.de/",
        ),
        (
            _row(
                "pinpoint",
                "pinpoint:api_url:https://gameplaygalaxy.pinpointhq.com/postings.json",
                api_url="https://gameplaygalaxy.pinpointhq.com/postings.json",
            ),
            "https://gameplaygalaxy.pinpointhq.com/postings.json",
            "https://gameplaygalaxy.pinpointhq.com/",
        ),
        (
            _row(
                "bamboohr",
                "bamboohr:listing_url:https://inxile.bamboohr.com/careers",
                listing_url="https://inxile.bamboohr.com/careers",
            ),
            "https://inxile.bamboohr.com/careers/list",
            "https://inxile.bamboohr.com/careers",
        ),
        (
            _row(
                "breezy",
                "breezy:board_url:https://yallaplay.breezy.hr/",
                board_url="https://yallaplay.breezy.hr/",
            ),
            "https://yallaplay.breezy.hr/json",
            "https://yallaplay.breezy.hr/",
        ),
        (
            _row("workable", "workable:account:rebellion", account="rebellion"),
            "https://apply.workable.com/api/v1/widget/accounts/rebellion?details=true",
            "https://apply.workable.com/rebellion/",
        ),
    ],
)
def test_each_adapter_gets_its_page_and_its_list_api(
    row: dict[str, object], api: str, page: str
) -> None:
    assert probe_mod.registry_board_endpoints(row) == (api, page)


def test_the_control_is_the_first_board_of_its_own_shape_that_answers() -> None:
    dead = _greenhouse("a-dead")
    live = _greenhouse("b-live")
    lever_dead = _row("lever", "lever:account:gone", account="gone")
    statuses = dict.fromkeys(probe_mod.registry_board_endpoints(dead), 404)
    statuses.update(dict.fromkeys(probe_mod.registry_board_endpoints(lever_dead), 404))
    statuses.update(dict.fromkeys(probe_mod.registry_board_endpoints(live), 200))

    report = probe_mod.probe_registry([dead, live, lever_dead], http_get_fn=_statuses(statuses))

    assert report["blocked"] is False
    assert report["control"]["id"] == "greenhouse:slug:b-live"
    assert [board["tenant"] for board in report["boards"]] == ["a-dead"]
    assert _verdicts(report, "flagged") == ["a-dead"]
    # One live Greenhouse control must not vouch for Lever's endpoint template.
    assert report["blockedGroups"] == {"lever": 1}
    assert report["withheld"] == 1
    assert all(board["group"] != "lever" for board in report["boards"])


def test_greenhouse_regions_do_not_share_a_control() -> None:
    us_dead = _greenhouse("us-dead", host="job-boards.greenhouse.io")
    eu_live = _greenhouse("eu-live", host="job-boards.eu.greenhouse.io")
    statuses = dict.fromkeys(probe_mod.registry_board_endpoints(us_dead), 404)
    statuses.update(dict.fromkeys(probe_mod.registry_board_endpoints(eu_live), 200))

    report = probe_mod.probe_registry([us_dead, eu_live], http_get_fn=_statuses(statuses))

    assert report["controls"]["greenhouse:eu"]["id"] == "greenhouse:slug:eu-live"
    assert report["blockedGroups"] == {"greenhouse:us": 1}
    assert report["boards"] == []
    assert report["withheld"] == 1


def test_no_answering_board_withholds_every_verdict() -> None:
    rows = [_greenhouse("a"), _greenhouse("b")]
    statuses: dict[str, int] = {}
    for row in rows:
        statuses.update(dict.fromkeys(probe_mod.registry_board_endpoints(row), 404))

    report = probe_mod.probe_registry(rows, http_get_fn=_statuses(statuses))

    assert report["blocked"] is True
    assert report["control"] is None
    assert report["boards"] == []
    assert report["scanned"] == 2
    assert report["withheld"] == 2


@pytest.mark.parametrize(
    ("api", "page", "verdict"),
    [
        (404, 404, "flagged"),
        (404, 200, "review"),
        (200, 404, "review"),
        (200, 200, "ok"),
        (403, 200, "inconclusive"),
        (0, 0, "inconclusive"),
    ],
)
def test_a_board_is_flagged_only_when_both_endpoints_are_gone(
    api: int, page: int, verdict: str
) -> None:
    assert probe_mod.registry_verdict(api, page) == verdict
