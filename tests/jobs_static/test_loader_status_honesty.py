"""Loader reports must not claim ok when zero entries were processed."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

from src.jobs.adapters.static_listing_plugin import _finalize_plugin_fast_path
from src.jobs.pipeline_runtime_summary import PipelineTaskRuntime
from src.jobs.pipeline_source_results import execute_loader
from src.jobs.pipeline_stage_source_execution import SourceExecutionStageConfig
from tests.jobs_static.test_static_zero_kept_guard import _make_static_context

_SOURCE_NAME = "static_source::status-honesty"


def _execute_empty_loader() -> dict[str, Any]:
    runtime = PipelineTaskRuntime(task_rows={_SOURCE_NAME: {"status": "running"}})

    def loader(**_kwargs: Any) -> list[Any]:
        return []

    report, _ = execute_loader(
        name=_SOURCE_NAME,
        loader=loader,
        config=SourceExecutionStageConfig(
            max_workers=1,
            timeout_s=5,
            retries=0,
            backoff_s=0.0,
            static_detail_concurrency=1,
            google_sheets_redirect_concurrency=1,
            started_at="2026-12-18T00:00:00+00:00",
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
    return report


def test_execute_loader_marks_zero_processed_entries_as_error() -> None:
    report = _execute_empty_loader()

    assert report["status"] == "error"
    assert report["error"] == "no entries processed"


def test_static_plugin_zero_jobs_without_meta_is_not_ok() -> None:
    ctx = _make_static_context()

    _finalize_plugin_fast_path(ctx, [], None, plugin_name="unknown")

    report = ctx.entry_report
    assert report["status"] == "error"
    assert report["error"]


def test_static_plugin_jobs_without_meta_still_report_ok() -> None:
    ctx = _make_static_context()
    job = {
        "title": "Game Programmer",
        "jobLink": "https://example.com/careers/jobs/1",
        "company": "Empty Board Studio",
        "studio": "Empty Board Studio",
        "source": "Empty Board Studio",
        "adapter": "static",
    }

    _finalize_plugin_fast_path(ctx, [job], None, plugin_name="littlechicken")

    report = ctx.entry_report
    assert report["status"] == "ok"
    assert report["keptCount"] == 1
    assert report["error"] == ""
