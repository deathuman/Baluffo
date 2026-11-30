"""Registered-board mode: two endpoints decide, under a control the registry supplies.

The check moved here from the standalone EU guard, and its rules are the rules that
mattered: a board is flagged only when the endpoint the fetcher reads and the board's own
page both answer 404/410, a lone 404 behind a live page is review, and a probe that cannot
ask withholds every verdict instead of reporting a pile of dead boards.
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


# --- Registered EU boards -------------------------------------------------


def _registry_row(slug: str, **over: object) -> dict[str, object]:
    row: dict[str, object] = {
        "id": f"greenhouse:slug:{slug}",
        "adapter": "greenhouse",
        "host": "job-boards.eu.greenhouse.io",
        "tenant": slug,
        "slug": slug,
        "enabledByDefault": True,
        "registryState": "active",
    }
    row.update(over)
    return row


def _statuses(mapping: dict[str, int]):
    def fake(url: str, *, timeout: float = 40.0) -> tuple[int, str]:
        return mapping.get(url, 200), ""

    return fake


def _verdicts(report: dict, verdict: str) -> list[str]:
    return [str(board["tenant"]) for board in report["boards"] if board["verdict"] == verdict]


def test_only_enabled_active_eu_greenhouse_rows_are_probed() -> None:
    rows = [
        _registry_row("eu-live"),
        _registry_row(
            "eu-api-only",
            host="",
            api_url="https://boards.eu.greenhouse.io/v1/boards/eu-api-only/jobs?content=true",
        ),
        _registry_row("us-live", host="job-boards.greenhouse.io"),
        _registry_row("eu-disabled", enabledByDefault=False),
        _registry_row("eu-rejected", registryState="rejected"),
        _registry_row("lever-row", adapter="lever", account="x"),
    ]

    assert [str(row["slug"]) for row in rows if probe_mod.is_registered_eu_board(row)] == [
        "eu-live",
        "eu-api-only",
    ]


def test_an_api_only_host_is_not_used_as_the_board_page_host() -> None:
    """`boards-api` has no board pages; the EU board host is where they live."""
    row = _registry_row(
        "eu",
        host="boards-api.greenhouse.io",
        api_url="https://boards.eu.greenhouse.io/v1/boards/eu/jobs?content=true",
    )
    _, page_url = probe_mod.registry_board_urls(row)
    assert page_url == "https://job-boards.eu.greenhouse.io/eu"


def test_the_control_is_the_first_enabled_eu_board_that_answers() -> None:
    """A configured control is a board that can itself be retired; the registry cannot be."""
    dead, live, also_dead = (
        _registry_row("a-dead"),
        _registry_row("b-live"),
        _registry_row("c-dead"),
    )
    statuses = dict.fromkeys(probe_mod.registry_board_urls(dead), 404)
    statuses.update(dict.fromkeys(probe_mod.registry_board_urls(also_dead), 404))
    statuses.update(dict.fromkeys(probe_mod.registry_board_urls(live), 200))

    report = probe_mod.probe_registry([dead, live, also_dead], http_get_fn=_statuses(statuses))

    assert report["blocked"] is False
    assert report["control"]["id"] == "greenhouse:slug:b-live"
    assert [board["tenant"] for board in report["boards"]] == ["a-dead", "c-dead"]
    assert _verdicts(report, "flagged") == ["a-dead", "c-dead"]


def test_no_answering_board_withholds_every_verdict() -> None:
    rows = [_registry_row("a"), _registry_row("b")]
    statuses: dict[str, int] = {}
    for row in rows:
        statuses.update(dict.fromkeys(probe_mod.registry_board_urls(row), 404))

    report = probe_mod.probe_registry(rows, http_get_fn=_statuses(statuses))

    assert report["blocked"] is True
    assert report["control"] is None
    assert report["boards"] == []
    assert report["scanned"] == 2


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
