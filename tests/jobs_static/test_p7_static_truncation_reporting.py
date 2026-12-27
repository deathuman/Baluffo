"""P7 truncation reporting: fetch report fields, pagination time budget, detail tail."""

from __future__ import annotations

from dataclasses import replace
from typing import Any

from src.jobs import pipeline_source_results as source_results
from src.jobs.adapters import static_listing_runner, static_listing_traversal
from src.jobs.adapters.plugins.static import _runner as static_plugin_runner
from src.jobs.common.config import SOURCE_DIAGNOSTICS
from src.jobs.common.diagnostics import set_source_diagnostics
from src.jobs.pipeline_source_results import _apply_truncation_report_fields
from src.jobs.reporting_summary import build_fetch_leftover_summary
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
                "detailTail": ["https://example.test/jobs/11", "https://example.test/jobs/12"],
                "detailTailRemaining": 2,
                "detailTailClearedThisRun": 1,
                "detailTailSince": "2026-12-20T00:00:00+00:00",
                "stats": {
                    "candidate_links_found": 100,
                    "jobs_emitted": 8,
                    "detail_pages_visited": 40,
                    "listing_pages_fetched": 7,
                    "pagination_pages_discovered": 9,
                    "pagination_pages_not_fetched": 2,
                    "detail_candidates_capped": 3,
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
    assert report["collectedCount"] == 8
    assert report["paginationTruncated"] is True
    assert report["paginationPagesNotFetched"] == 2
    assert report["detailCandidatesCapped"] == 3
    assert report["externalDetailLinksCapped"] == 4
    assert report["detailPagesDeferredByTimeSlice"] == 21
    assert report["detailTailRemaining"] == 2
    assert report["detailTailClearedThisRun"] == 1
    assert report["detailTailSince"] == "2026-12-20T00:00:00+00:00"
    leftover = report["leftover"]
    assert leftover["remainingCount"] == 2
    assert leftover["clearedThisRun"] == 1
    assert leftover["estimatedRunsToClear"] == 2
    assert leftover["oldestAgeSeconds"] is not None
    assert leftover["detailCandidatesCapped"] == 3
    assert leftover["externalDetailLinksCapped"] == 4


def test_static_pagination_only_leftover_counts_unfetched_pages() -> None:
    report: dict[str, Any] = {
        "name": "Static Pages Studio",
        "status": "ok",
        "adapter": "static",
        "fetchedCount": 5,
        "keptCount": 5,
        "details": [
            {
                "name": "Static Pages Studio",
                "status": "ok",
                "stats": {
                    "listing_pages_fetched": 1,
                    "pagination_pages_discovered": 3,
                    "pagination_pages_not_fetched": 2,
                    "jobs_emitted": 5,
                },
            }
        ],
    }

    _apply_truncation_report_fields(report=report, detail_rows=report["details"])

    assert report["paginationTruncated"] is True
    assert report["paginationPagesNotFetched"] == 2
    leftover = report["leftover"]
    assert leftover["remainingCount"] == 2
    assert leftover["providerRemainingCount"] == 0
    assert leftover["paginationPagesNotFetched"] == 2
    assert leftover["estimatedRunsToClear"] is None


def test_source_row_normalizer_keeps_new_truncation_report_fields() -> None:
    report = _static_detail_payload()
    _apply_truncation_report_fields(report=report, detail_rows=report["details"])

    normalized = normalize_fetch_report_source_row_base(report)
    for key in (
        "pagesFetched",
        "totalReported",
        "collected",
        "collectedCount",
        "paginationTruncated",
        "paginationPagesNotFetched",
        "detailCandidatesCapped",
        "externalDetailLinksCapped",
        "detailPagesDeferredByTimeSlice",
        "detailTailRemaining",
        "detailTailClearedThisRun",
        "detailTailSince",
    ):
        assert normalized[key] == report[key]
    assert normalized["leftover"]["remainingCount"] == 2
    assert normalized["leftover"]["estimatedRunsToClear"] == 2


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
    assert ctx2.entry_report["detailTailClearedThisRun"] == 1
    next_state: dict[str, Any] = {}
    apply_static_detail_stats(next_state, {"details": [ctx2.entry_report]})
    assert "lastDetailTail" not in next_state
    assert "lastDetailTailSince" not in next_state


def _capped_detail_runner(monkeypatch, *, limit: int | None, state_entry=None):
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
    monkeypatch.setattr(static_listing_runner, "source_detail_limit_for", lambda *a, **k: limit)
    monkeypatch.setattr(
        static_listing_traversal,
        "_detail_budget_exhausted",
        lambda *_args, **_kwargs: False,
    )
    return runner, ctx, fetch_log


def test_detail_limit_counts_capped_candidates_and_queues_them(monkeypatch) -> None:
    runner, ctx, _fetch_log = _capped_detail_runner(monkeypatch, limit=1)

    runner.run()

    assert ctx.stats["detail_candidates_capped"] == 2
    assert ctx.entry_report["detailTail"] == [f"{_BASE}/00001002", f"{_BASE}/00001003"]
    assert ctx.entry_report["detailTailRemaining"] == 2
    assert ctx.entry_report["detailTailClearedThisRun"] == 0
    assert ctx.entry_report["detailTailSince"]
    state_entry: dict[str, Any] = {
        "lastListingFingerprint": ctx.entry_report.get("listingFingerprint"),
    }
    apply_static_detail_stats(state_entry, {"details": [ctx.entry_report]})
    assert state_entry["lastDetailTail"] == ctx.entry_report["detailTail"]
    assert state_entry["lastDetailTailSince"] == ctx.entry_report["detailTailSince"]
    normalized = normalize_source_state_payload({"sources": {"Tail Studio": state_entry}})
    assert (
        normalized["sources"]["Tail Studio"]["lastDetailTailSince"]
        == state_entry["lastDetailTailSince"]
    )


def test_capped_tail_drains_across_runs_and_keeps_oldest_since(monkeypatch) -> None:
    runner1, ctx1, _log1 = _capped_detail_runner(monkeypatch, limit=1)
    runner1.run()
    state_entry: dict[str, Any] = {
        "lastListingFingerprint": ctx1.entry_report.get("listingFingerprint"),
    }
    apply_static_detail_stats(state_entry, {"details": [ctx1.entry_report]})
    first_since = state_entry["lastDetailTailSince"]

    runner2, ctx2, fetch_log2 = _capped_detail_runner(monkeypatch, limit=1, state_entry=state_entry)
    runner2.run()

    detail_fetches2 = [url for url in fetch_log2 if "/0000" in url]
    assert detail_fetches2 == [f"{_BASE}/00001002"]
    assert ctx2.entry_report["detailTail"] == [f"{_BASE}/00001003"]
    assert ctx2.entry_report["detailTailRemaining"] == 1
    assert ctx2.entry_report["detailTailClearedThisRun"] == 1
    assert ctx2.entry_report["detailTailSince"] == first_since
    apply_static_detail_stats(state_entry, {"details": [ctx2.entry_report]})
    assert state_entry["lastDetailTailSince"] == first_since

    runner3, ctx3, fetch_log3 = _capped_detail_runner(
        monkeypatch, limit=None, state_entry=state_entry
    )
    runner3.run()

    detail_fetches3 = [url for url in fetch_log3 if "/0000" in url]
    assert detail_fetches3 == [f"{_BASE}/00001003"]
    assert ctx3.entry_report["detailTail"] == []
    assert ctx3.entry_report["detailTailClearedThisRun"] == 1
    assert ctx3.entry_report["detailTailSince"] == ""
    apply_static_detail_stats(state_entry, {"details": [ctx3.entry_report]})
    assert "lastDetailTail" not in state_entry
    assert "lastDetailTailSince" not in state_entry


def test_detail_tail_accumulates_across_listing_pages_in_one_run(monkeypatch) -> None:
    page2 = f"{_BASE}?page=2"
    pages_by_url = {
        _BASE: _listing_html(1, job_ids=["1001", "1002"], extra_pages=[2]),
        page2: _listing_html(2, job_ids=["1003", "1004"], extra_pages=[]),
    }
    for job_id in ("1001", "1002", "1003", "1004"):
        pages_by_url[f"{_BASE}/0000{job_id}"] = (
            f"<html><body><h1>Engineer {job_id}</h1></body></html>"
        )
    runner, ctx, fetch_log = _make_runner(pages_by_url, detail_concurrency=1)
    monkeypatch.setattr(static_listing_runner, "source_detail_limit_for", lambda *a, **k: 1)
    monkeypatch.setattr(
        static_listing_traversal,
        "_detail_budget_exhausted",
        lambda *_args, **_kwargs: False,
    )

    runner.run()

    detail_fetches = [url for url in fetch_log if "/0000" in url]
    assert page2 in fetch_log
    assert detail_fetches == [f"{_BASE}/00001001", f"{_BASE}/00001002"]
    assert ctx.entry_report["detailTail"] == [f"{_BASE}/00001003", f"{_BASE}/00001004"]
    assert ctx.entry_report["detailTailRemaining"] == 2
    assert ctx.entry_report["detailTailClearedThisRun"] == 1
    assert ctx.entry_report["detailTailSince"]


def test_detail_tail_reads_single_source_state_row(monkeypatch) -> None:
    tail_url = f"{_BASE}/00001003"
    pages_by_url = {
        _BASE: _listing_html(1, job_ids=["1001"], extra_pages=[]),
        tail_url: "<html><body><h1>Engineer 1003</h1></body></html>",
        f"{_BASE}/00001001": "<html><body><h1>Engineer 1001</h1></body></html>",
    }
    runner, ctx, fetch_log = _make_runner(pages_by_url, detail_concurrency=1)
    ctx.run_deps = replace(
        ctx.run_deps,
        diagnostics_name="static_source::static:test",
        source_state_rows={
            "static_source::static:test": {"lastDetailTail": [tail_url]},
            "Cygames Static Pagination": {},
        },
    )
    monkeypatch.setattr(
        static_listing_traversal,
        "_detail_budget_exhausted",
        lambda *_args, **_kwargs: False,
    )
    runner = static_listing_runner.StaticFetchRunner(ctx)

    runner.run()

    detail_fetches = [url for url in fetch_log if "/0000" in url]
    assert detail_fetches == [tail_url, f"{_BASE}/00001001"]
    assert ctx.entry_report["detailTailClearedThisRun"] == 1
    assert ctx.entry_report["detailTailRemaining"] == 0


def test_listing_only_still_drains_stored_detail_tail(monkeypatch) -> None:
    tail_url = f"{_BASE}/00001003"
    pages_by_url = {
        _BASE: _listing_html(1, job_ids=["1001", "1002"], extra_pages=[]),
        tail_url: "<html><body><h1>Engineer 1003</h1></body></html>",
        f"{_BASE}/00001001": "<html><body><h1>Engineer 1001</h1></body></html>",
        f"{_BASE}/00001002": "<html><body><h1>Engineer 1002</h1></body></html>",
    }
    runner, ctx, fetch_log = _make_runner(
        pages_by_url,
        state_entry={"lastDetailTail": [tail_url]},
        detail_concurrency=1,
    )
    monkeypatch.setattr(
        static_listing_runner, "choose_detail_traversal_mode", lambda *_a, **_k: "listing_only"
    )
    monkeypatch.setattr(
        static_listing_traversal,
        "_detail_budget_exhausted",
        lambda *_args, **_kwargs: False,
    )

    runner.run()

    detail_fetches = [url for url in fetch_log if "/0000" in url]
    assert ctx.entry_report["detailTraversalMode"] == "listing_only"
    assert detail_fetches == [tail_url]
    assert ctx.entry_report["detailTailClearedThisRun"] == 1
    assert ctx.entry_report["detailTailRemaining"] == 0


def test_provider_detail_pagination_counters_roll_up_and_count_leftover() -> None:
    report: dict[str, Any] = {
        "name": "SmartRecruiters",
        "adapter": "smartrecruiters",
        "status": "ok",
        "fetchedCount": 200,
        "keptCount": 150,
        "rawCount": 200,
        "details": [
            {
                "name": "Board A",
                "status": "ok",
                "pagesFetched": 2,
                "totalReported": 250,
                "collectedCount": 150,
                "paginationTruncated": True,
                "paginationPagesNotFetched": 1,
                "paginationRemainingCount": 100,
            }
        ],
    }

    _apply_truncation_report_fields(report=report, detail_rows=report["details"])

    assert report["pagesFetched"] == 2
    assert report["totalReported"] == 250
    assert report["collected"] == 150
    assert report["collectedCount"] == 150
    assert report["paginationTruncated"] is True
    assert report["paginationPagesNotFetched"] == 1
    assert report["paginationRemainingCount"] == 100
    assert report["leftover"]["remainingCount"] == 100
    assert report["leftover"]["providerRemainingCount"] == 100
    assert report["leftover"]["clearedThisRun"] == 0
    assert report["leftover"]["estimatedRunsToClear"] is None


def test_community_pagination_diagnostics_flow_into_report_leftover() -> None:
    report: dict[str, Any] = {
        "name": "djinni",
        "adapter": "html",
        "status": "ok",
        "fetchedCount": 5,
        "keptCount": 5,
    }
    set_source_diagnostics(
        "djinni",
        adapter="html",
        studio="djinni",
        pagination={
            "pagesFetched": 4,
            "totalReported": 8,
            "collectedCount": 5,
            "paginationTruncated": True,
            "paginationPagesNotFetched": 1,
            "paginationRemainingCount": 3,
        },
    )
    try:
        _diag, detail_rows = source_results._apply_diagnostics(name="djinni", report=report)
        _apply_truncation_report_fields(report=report, detail_rows=detail_rows)
    finally:
        SOURCE_DIAGNOSTICS.pop("djinni", None)

    assert report["pagesFetched"] == 4
    assert report["totalReported"] == 8
    assert report["collectedCount"] == 5
    assert report["paginationTruncated"] is True
    assert report["paginationPagesNotFetched"] == 1
    assert report["leftover"]["remainingCount"] == 3
    assert report["leftover"]["providerRemainingCount"] == 3


def test_detail_normalizer_keeps_provider_pagination_counters() -> None:
    from src.shared.fetch_report_normalization_detail import (
        normalize_jobs_fetch_report_detail_item,
    )

    normalized = normalize_jobs_fetch_report_detail_item(
        {
            "adapter": "dayforce",
            "studio": "Studio",
            "name": "Board",
            "status": "ok",
            "pagesFetched": 12,
            "totalReported": 24,
            "collectedCount": 20,
            "paginationTruncated": True,
            "paginationPagesNotFetched": 1,
            "paginationRemainingCount": 4,
        }
    )

    assert normalized["pagesFetched"] == 12
    assert normalized["totalReported"] == 24
    assert normalized["collectedCount"] == 20
    assert normalized["paginationTruncated"] is True
    assert normalized["paginationPagesNotFetched"] == 1
    assert normalized["paginationRemainingCount"] == 4


def test_fetch_leftover_summary_aggregates_sources() -> None:
    summary = build_fetch_leftover_summary(
        [
            {
                "leftover": {
                    "remainingCount": 4,
                    "clearedThisRun": 2,
                    "oldestAgeSeconds": 300.0,
                    "detailTailRemaining": 4,
                    "providerRemainingCount": 0,
                    "paginationPagesNotFetched": 1,
                    "detailCandidatesCapped": 4,
                    "externalDetailLinksCapped": 1,
                }
            },
            {
                "leftover": {
                    "remainingCount": 2,
                    "clearedThisRun": 1,
                    "oldestAgeSeconds": 900.0,
                    "detailTailRemaining": 0,
                    "providerRemainingCount": 2,
                    "paginationPagesNotFetched": 2,
                    "detailCandidatesCapped": 0,
                    "externalDetailLinksCapped": 0,
                }
            },
            {"leftover": {"remainingCount": 0, "clearedThisRun": 0}},
        ]
    )

    assert summary["remainingCount"] == 6
    assert summary["clearedThisRun"] == 3
    assert summary["estimatedRunsToClear"] == 2
    assert summary["oldestAgeSeconds"] == 900.0
    assert summary["sourcesWithRemainingCount"] == 2
    assert summary["detailTailRemaining"] == 4
    assert summary["providerRemainingCount"] == 2
    assert summary["paginationPagesNotFetched"] == 3
    assert summary["detailCandidatesCapped"] == 4
    assert summary["externalDetailLinksCapped"] == 1
    assert build_fetch_leftover_summary([])["estimatedRunsToClear"] == 0
