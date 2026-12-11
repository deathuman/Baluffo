"""Workday must use the CXS API before the board page.

Meow Wolf's board page returned HTTP 429 on 2026-12-11 while its CXS API
returned its postings. The old order fetched the page first and let the 429
abort before the API fallback ran. The API is now the primary path; the page
is the fallback when the API has no rows.
"""

from __future__ import annotations

from typing import Any

import pytest

from src.exceptions import AdapterValidationError
from src.jobs.adapters import provider_structured_listing as runner
from src.jobs.common.http import HttpStatusError

LISTING = "https://meowwolf.wd1.myworkdayjobs.com/MeowWolf"


def _collect(errors: list[str]) -> runner._StructuredRowsResult:
    return runner._collect_workday_rows(
        listing_url=LISTING,
        adapter_name="workday",
        source_name="meowwolf (workday)",
        studio="meowwolf",
        fetch_text=lambda _url, _timeout: "",
        timeout_s=5,
        retries=0,
        backoff_s=0.0,
        errors=errors,
    )


def test_meowwolf_listing_url_keeps_the_site_case() -> None:
    endpoint, site_base_url, search_text = runner._workday_cxs_config(LISTING)

    assert endpoint == "https://meowwolf.wd1.myworkdayjobs.com/wday/cxs/meowwolf/MeowWolf/jobs"
    assert site_base_url == LISTING
    assert search_text == ""


def test_the_cxs_api_is_tried_before_the_board_page(monkeypatch: pytest.MonkeyPatch) -> None:
    errors: list[str] = []
    page_called = False

    def fail_page(**_kwargs: Any) -> runner._StructuredRowsResult:
        nonlocal page_called
        page_called = True
        raise HttpStatusError(429, LISTING)

    def api_rows(**_kwargs: Any) -> runner._StructuredRowsResult:
        return runner._StructuredRowsResult(
            discovered_candidates=1,
            emitted_rows=[
                {"title": "Gameplay Programmer", "jobLink": "https://example.test/job/1"}
            ],
            raw_count=1,
        )

    monkeypatch.setattr(runner, "_collect_structured_rows", fail_page)
    monkeypatch.setattr(runner, "_collect_workday_api_rows", api_rows)

    result = _collect(errors)

    assert [row["title"] for row in result.emitted_rows] == ["Gameplay Programmer"]
    assert page_called is False
    assert errors == []


def test_an_api_429_falls_back_to_the_board_page(monkeypatch: pytest.MonkeyPatch) -> None:
    errors: list[str] = []

    def fail_api(**_kwargs: Any) -> runner._StructuredRowsResult:
        raise HttpStatusError(429, LISTING)

    def page_rows(**_kwargs: Any) -> runner._StructuredRowsResult:
        return runner._StructuredRowsResult(
            discovered_candidates=1,
            emitted_rows=[{"title": "Page Role"}],
        )

    monkeypatch.setattr(runner, "_collect_workday_api_rows", fail_api)
    monkeypatch.setattr(runner, "_collect_structured_rows", page_rows)

    result = _collect(errors)

    assert [row["title"] for row in result.emitted_rows] == ["Page Role"]
    assert errors and "429" in errors[0]


def test_a_page_429_with_an_empty_api_is_an_error(monkeypatch: pytest.MonkeyPatch) -> None:
    errors: list[str] = []

    def fail_page(**_kwargs: Any) -> runner._StructuredRowsResult:
        raise HttpStatusError(429, LISTING)

    monkeypatch.setattr(runner, "_collect_structured_rows", fail_page)
    monkeypatch.setattr(
        runner,
        "_collect_workday_api_rows",
        lambda **_kwargs: runner._StructuredRowsResult(discovered_candidates=0, emitted_rows=[]),
    )

    with pytest.raises(AdapterValidationError, match="429"):
        _collect(errors)
    assert errors and "429" in errors[0]


def test_an_api_with_only_non_game_rows_does_not_fetch_the_page(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    errors: list[str] = []
    page_called = False

    def fail_page(**_kwargs: Any) -> runner._StructuredRowsResult:
        nonlocal page_called
        page_called = True
        raise AssertionError("the board page must not be fetched")

    def api_result(**_kwargs: Any) -> runner._StructuredRowsResult:
        return runner._StructuredRowsResult(
            discovered_candidates=14,
            emitted_rows=[],
            raw_count=14,
            drop_reasons={"non_game_job": 14},
        )

    monkeypatch.setattr(runner, "_collect_structured_rows", fail_page)
    monkeypatch.setattr(runner, "_collect_workday_api_rows", api_result)

    result = _collect(errors)

    assert result.discovered_candidates == 14
    assert result.emitted_rows == []
    assert result.raw_count == 14
    assert result.drop_reasons == {"non_game_job": 14}
    assert page_called is False
    assert errors == []


def test_api_drops_are_reported_with_the_entry_report() -> None:
    entry = runner._structured_entry_report(
        adapter_name="workday",
        studio="meowwolf",
        source_name="meowwolf (workday)",
    )
    result = runner._StructuredRowsResult(
        discovered_candidates=14,
        emitted_rows=[],
        raw_count=14,
        drop_reasons={"non_game_job": 14},
    )

    runner._finalize_structured_entry_report(entry, result)

    assert entry["fetchedCount"] == 14
    assert entry["keptCount"] == 0
    assert entry["rawCount"] == 14
    assert entry["droppedCount"] == 14
    assert entry["dropReasons"] == {"non_game_job": 14}
