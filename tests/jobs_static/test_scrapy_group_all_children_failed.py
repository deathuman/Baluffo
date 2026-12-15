"""A scrapy group whose six child boards all fail must not count as a fresh success.

The aggregate loader returns no rows, so its report status stayed ``ok`` and only
collected the child error text. The next run then treated the group as a fresh
zero-kept source and skipped it. This pins the aggregate error status and the
retry path through source state and incremental exclusion.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

from src.jobs import state_incremental
from src.jobs.common.diagnostics import set_source_diagnostics
from src.jobs.pipeline_loader_selection import (
    apply_incremental_cache_exclusions,
    build_excluded_source_report,
)
from src.jobs.pipeline_runtime_summary import PipelineTaskRuntime
from src.jobs.pipeline_source_results import execute_loader
from src.jobs.pipeline_stage_source_execution import SourceExecutionStageConfig
from src.jobs.state_source_state import update_source_state_rows
from src.jobs_fetcher_registry import SOURCE_REPORT_META

_NAME = "scrapy_static_sources"


def _failed_details() -> list[dict[str, Any]]:
    return [
        {
            "name": f"Scrapy Board {index}",
            "studio": f"Scrapy Studio {index}",
            "adapter": "scrapy_static",
            "status": "error",
            "error": f"HTTP 500 for https://board-{index}.example/jobs",
            "classification": "parse_error",
            "fetchedCount": 0,
            "keptCount": 0,
        }
        for index in range(6)
    ]


def test_all_failed_scrapy_children_mark_group_error_and_retry_next_run() -> None:
    details = _failed_details()
    set_source_diagnostics(
        _NAME,
        adapter="scrapy_static",
        studio="multiple",
        details=details,
        partial_errors=[f"{detail['name']}: {detail['error']}" for detail in details],
    )
    runtime = PipelineTaskRuntime(task_rows={_NAME: {"status": "running"}})

    def loader(**_kwargs: Any) -> list[Any]:
        return []

    report, _ = execute_loader(
        name=_NAME,
        loader=loader,
        config=SourceExecutionStageConfig(
            max_workers=1,
            timeout_s=5,
            retries=0,
            backoff_s=0.0,
            static_detail_concurrency=1,
            google_sheets_redirect_concurrency=1,
            started_at="2026-12-15T00:00:00+00:00",
            show_progress=False,
            force_refresh_all=False,
            browser_fallback_cooldown_minutes=30,
        ),
        fetch_text_limited=lambda _url, _timeout: "",
        fetch_text_static_limited=None,
        static_listing_async_fetch=None,
        source_state_rows={},
        redirect_resolver=SimpleNamespace(resolve=lambda url: url),
        task_runtime=runtime,
        task_rows=runtime.task_rows,
        task_lock=runtime.task_lock,
        thread_local=runtime.thread_local,
        write_task_state=lambda **_kwargs: None,
        guarded_try_playwright=None,
    )

    assert report["status"] == "error"
    assert report["error"]

    state = update_source_state_rows(
        source_state_rows={},
        source_reports=[report],
        canonical_rows=[],
        finished_at="2026-12-15T00:00:00+00:00",
        circuit_breaker_failures=3,
        circuit_breaker_cooldown_minutes=720,
    )
    assert state[_NAME]["lastStatus"] == "error"

    filtered, skipped = apply_incremental_cache_exclusions(
        [(_NAME, loader)],
        incremental_cache_enabled=True,
        force_refresh_all=False,
        source_state_rows=state,
        get_incremental_cache_decision=state_incremental.get_incremental_cache_decision,
        build_excluded_source_report=lambda name, reason: build_excluded_source_report(
            name,
            reason,
            source_report_meta=SOURCE_REPORT_META,
        ),
        source_report_meta=SOURCE_REPORT_META,
    )

    assert skipped == []
    assert [name for name, _ in filtered] == [_NAME]
