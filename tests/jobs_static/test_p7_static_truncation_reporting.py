"""P7 truncation reporting: fetch report fields, pagination time budget, detail tail."""

from __future__ import annotations

from typing import Any

from src.jobs.adapters import static_listing_traversal
from src.jobs.adapters.plugins.static import _runner as static_plugin_runner
from src.jobs.pipeline_source_results import _apply_truncation_report_fields
from src.jobs.state_source_records import apply_static_detail_stats, normalize_source_state_payload
from src.shared.fetch_report_normalization_primitives import (
    normalize_fetch_report_source_row_base,
)
from tests.jobs_static.test_static_pagination_follow import (
    _BASE,
    _HRMOS_SPEC,
    _listing_html,
    _make_runner,
    _plugin_parse_html,
    _plugin_source_row,
)


def _static_detail_payload() -> dict[str, Any]:
    return {
        "name": "Static Tail Studio",
        "status": "ok",
        "adapter": "static",
        "fetchedCount": 10,
        "keptCount": 8,
        "details": [
            {
                "name": "Static Tail Studio",
                "status": "ok",
                "fetchedCount": 7,
                "keptCount": 8,
                "listingJobsFound": 0,
                "stats": {
                    "candidate_links_found": 100,
                    "jobs_emitted": 8,
                    "detail_pages_visited": 40,
                    "listing_pages_fetched": 7,
                    "pagination_pages_discovered": 9,
                    "pagination_pages_not_fetched": 2,
                    "external_detail_links_capped": 4,
                    "detail_pages_deferred_by_time_slice": 21,
                },
            }
        ],
    }


def test_static_report_projects_truncation_counters() -> None:
    report = _static_detail_payload()

    _apply_truncation_report_fields(report=report, detail_rows=report["details"])

    assert report["pagesFetched"] == 7
    assert report["totalReported"] == 100
    assert report["collected"] == 8
    assert report["paginationTruncated"] is True
    assert report["paginationPagesNotFetched"] == 2
    assert report["externalDetailLinksCapped"] == 4
    assert report["detailPagesDeferredByTimeSlice"] == 21


def test_source_row_normalizer_keeps_new_truncation_report_fields() -> None:
    report = _static_detail_payload()
    _apply_truncation_report_fields(report=report, detail_rows=report["details"])

    normalized = normalize_fetch_report_source_row_base(report)
    for key in (
        "pagesFetched",
        "totalReported",
        "collected",
        "paginationTruncated",
        "paginationPagesNotFetched",
        "externalDetailLinksCapped",
        "detailPagesDeferredByTimeSlice",
    ):
        assert normalized[key] == report[key]


def test_plugin_pagination_time_budget_counts_unfetched_pages(monkeypatch) -> None:
    monkeypatch.setattr(static_plugin_runner, "STATIC_PAGINATION_FOLLOW_TIME_BUDGET_S", 0.0)
    page_one = _listing_html(1, job_ids=["1001"], extra_pages=[2, 3])
    fetch_log: list[str] = []

    def fetch_text(url: str, _timeout: int) -> str:
        fetch_log.append(url)
        return page_one

    source_row = _plugin_source_row()
    rows = static_plugin_runner.run_simple_static_plugin(
        fetch_text=fetch_text,
        timeout_s=5,
        retries=0,
        backoff_s=0,
        pages=[_BASE],
        source_row=source_row,
        spec=_HRMOS_SPEC,
        parse_html=_plugin_parse_html,
    )

    assert rows
    assert fetch_log == [_BASE]
    meta = source_row["_staticPluginMeta"]
    assert meta["pagesFetched"] == 1
    assert meta["paginationPagesNotFetched"] == 2
    assert meta["paginationTruncated"] is True


def test_failed_discovered_pagination_page_counts_as_not_fetched() -> None:
    next_url = f"{_BASE}?page=2"
    page_one = _listing_html(1, job_ids=["1001"], extra_pages=[2])
    runner, ctx, _fetch_log = _make_runner(
        {_BASE: page_one},
        fail_urls={next_url},
    )

    runner.run()

    assert ctx.stats["pagination_pages_discovered"] == 1
    assert ctx.stats["pagination_pages_not_fetched"] == 1
    assert ctx.entry_report["paginationTruncated"] is True
    assert ctx.entry_report["paginationPagesNotFetched"] == 1


def test_changed_listing_promotes_stored_detail_tail_first(monkeypatch) -> None:
    tail_url = f"{_BASE}/00001003"
    pages_by_url = {
        _BASE: _listing_html(1, job_ids=["1001", "1002", "1003"], extra_pages=[1]),
    }
    for job_id in ("1001", "1002", "1003"):
        pages_by_url[f"{_BASE}/0000{job_id}"] = (
            f"<html><body><h1>Engineer {job_id}</h1></body></html>"
        )
    runner, ctx, fetch_log = _make_runner(
        pages_by_url,
        state_entry={"lastDetailTail": [tail_url]},
        detail_concurrency=1,
    )
    monkeypatch.setattr(
        static_listing_traversal,
        "_detail_budget_exhausted",
        lambda *_args, **_kwargs: False,
    )

    runner.run()

    detail_fetches = [url for url in fetch_log if "/0000" in url]
    assert detail_fetches == [tail_url, f"{_BASE}/00001001", f"{_BASE}/00001002"]
    assert ctx.entry_report["detailTail"] == []


def _tail_runner(monkeypatch, *, state_entry: dict[str, Any] | None = None):
    pages_by_url = {
        _BASE: _listing_html(1, job_ids=["1001", "1002", "1003"], extra_pages=[1]),
    }
    for job_id in ("1001", "1002", "1003"):
        pages_by_url[f"{_BASE}/0000{job_id}"] = (
            f"<html><body><h1>Engineer {job_id}</h1></body></html>"
        )
    runner, ctx, fetch_log = _make_runner(
        pages_by_url,
        state_entry=state_entry,
        detail_concurrency=1,
    )
    calls = {"count": 0}

    def fake_budget(ctx_arg, plan_arg, *, reserve_s):
        # With detail_concurrency=1 each batch is one row: loop-start, row,
        # loop-start, row, then loop-start again before the tail row.
        calls["count"] += 1
        return calls["count"] >= 5

    monkeypatch.setattr(static_listing_traversal, "_detail_budget_exhausted", fake_budget)
    return runner, ctx, fetch_log


def test_detail_time_slice_counts_tail_and_state_persists_it(monkeypatch) -> None:
    runner, ctx, fetch_log = _tail_runner(monkeypatch)

    runner.run()

    assert ctx.stats["detail_pages_deferred_by_time_slice"] == 1
    assert ctx.stats["detail_pages_visited"] == 2
    tail = ctx.entry_report["detailTail"]
    assert tail == [f"{_BASE}/00001003"]
    fetched_details = [url for url in fetch_log if "/0000" in url]
    assert fetched_details[:2] == [f"{_BASE}/00001001", f"{_BASE}/00001002"]
    state_entry: dict[str, Any] = {}
    apply_static_detail_stats(state_entry, {"details": [ctx.entry_report]})
    assert state_entry["lastDetailTail"] == tail
    normalized = normalize_source_state_payload({"sources": {"Tail Studio": state_entry}})
    assert normalized["sources"]["Tail Studio"]["lastDetailTail"] == tail


def test_next_run_drains_detail_tail_without_repeating_finished_rows(monkeypatch) -> None:
    _runner1, ctx1, _log1 = _tail_runner(monkeypatch)
    _runner1.run()
    tail = ctx1.entry_report["detailTail"]
    state_entry: dict[str, Any] = {
        "lastListingFingerprint": ctx1.entry_report.get("listingFingerprint"),
    }
    apply_static_detail_stats(state_entry, {"details": [ctx1.entry_report]})
    monkeypatch.setattr(
        static_listing_traversal,
        "_detail_budget_exhausted",
        lambda *_args, **_kwargs: False,
    )

    runner2, ctx2, fetch_log2 = _tail_runner(monkeypatch, state_entry=state_entry)
    runner2.run()

    detail_fetches = [url for url in fetch_log2 if "/0000" in url]
    assert detail_fetches == tail
    assert ctx2.entry_report["detailTail"] == []
    next_state: dict[str, Any] = {}
    apply_static_detail_stats(next_state, {"details": [ctx2.entry_report]})
    assert "lastDetailTail" not in next_state
