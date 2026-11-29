"""The EU guard flags a board only when its API and board root both say 404.

The guard exists because two registered EU rows stayed enabled while both their
endpoints were gone. Pinning the two-endpoint rule keeps a single flaky root (or a
single API 404 behind a live board page) from being reported as a dead board.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import ModuleType

_ROOT = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location(
    "coverage_eu_guard", _ROOT / "tools" / "coverage_eu_guard.py"
)
assert _spec and _spec.loader
guard: ModuleType = importlib.util.module_from_spec(_spec)
sys.modules["coverage_eu_guard"] = guard
_spec.loader.exec_module(guard)


def _row(slug: str, **overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "adapter": "greenhouse",
        "host": "job-boards.eu.greenhouse.io",
        "tenant": slug,
        "slug": slug,
        "name": f"{slug} (greenhouse)",
        "enabledByDefault": True,
        "registryState": "active",
    }
    row.update(overrides)
    return row


def _endpoints(row: dict[str, object]) -> tuple[str, str]:
    tenant = str(row.get("tenant") or row.get("slug"))
    host = str(row.get("host") or "job-boards.eu.greenhouse.io")
    return guard.greenhouse_row_api_url(tenant, row), f"https://{host}/{tenant}"


def _fake_http(statuses: dict[str, int]):
    def fake(url: str, *, timeout: float = 40.0) -> tuple[int, str]:
        return statuses.get(url, 200), "{}"

    return fake


def test_only_enabled_active_eu_greenhouse_rows_are_guarded() -> None:
    rows = [
        _row("eu-live"),
        _row(
            "eu-api-only",
            host="",
            api_url="https://boards.eu.greenhouse.io/v1/boards/eu-api-only/jobs?content=true",
        ),
        _row("us-live", host="job-boards.greenhouse.io"),
        _row("eu-disabled", enabledByDefault=False),
        _row("eu-rejected", registryState="rejected"),
        _row("lever-row", adapter="lever", account="x"),
    ]

    selected = [str(row.get("slug")) for row in rows if guard.is_registered_eu_board(row)]

    assert selected == ["eu-live", "eu-api-only"]


def test_a_board_is_flagged_only_when_api_and_root_both_return_404() -> None:
    dead = _row("dead")
    healthy = _row("healthy")
    mismatch = _row("mismatch")
    statuses: dict[str, int] = {guard.CONTROL_API: 200, guard.CONTROL_ROOT: 200}
    dead_api, dead_root = _endpoints(dead)
    statuses[dead_api] = 404
    statuses[dead_root] = 404
    mismatch_api, _mismatch_root = _endpoints(mismatch)
    statuses[mismatch_api] = 404

    report = guard.evaluate([dead, healthy, mismatch], http_get_fn=_fake_http(statuses))

    assert report["blocked"] is False
    assert [board["tenant"] for board in report["flagged"]] == ["dead"]
    assert [board["tenant"] for board in report["review"]] == ["mismatch"]
    assert [board["tenant"] for board in report["ok"]] == ["healthy"]


def test_a_failed_control_blocks_all_board_verdicts() -> None:
    dead = _row("dead")
    dead_api, dead_root = _endpoints(dead)
    statuses = {guard.CONTROL_API: 500, guard.CONTROL_ROOT: 200, dead_api: 404, dead_root: 404}

    report = guard.evaluate([dead], http_get_fn=_fake_http(statuses))

    assert report["blocked"] is True
    assert report["flagged"] == []
    assert report["boards"] == []


def test_a_reachable_but_unreadable_board_is_inconclusive_not_flagged() -> None:
    board = _row("blocked")
    api, root = _endpoints(board)
    statuses = {guard.CONTROL_API: 200, guard.CONTROL_ROOT: 200, api: 403, root: 200}

    report = guard.evaluate([board], http_get_fn=_fake_http(statuses))

    assert [row["tenant"] for row in report["inconclusive"]] == ["blocked"]
    assert report["flagged"] == []
