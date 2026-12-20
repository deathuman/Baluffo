"""Extraction-boundary regression: real job PDFs survive the link-only prefilter."""

from __future__ import annotations

from typing import Any

import pytest

from src.jobs.adapters import static_listing, static_listing_rows
from src.jobs.adapters.static_runtime import (
    StaticRunDeps,
    StaticSourceContext,
    drop_non_job_rows,
)
from src.jobs.adapters.static_runtime_support import (
    StaticHtmlFetcher,
    StaticSourceRuntimeConfig,
    build_static_entry_report,
)

SOURCE_URL = "https://slipgate.example/careers"


def _make_context() -> StaticSourceContext:
    source_name = "Slipgate"
    source: dict[str, Any] = {
        "name": source_name,
        "company": source_name,
        "studio": "Slipgate",
        "pages": [SOURCE_URL],
        "id": f"static_source::static:listing_url:{SOURCE_URL}",
    }
    run_deps = StaticRunDeps(
        fetch_text=lambda _url, _timeout: "",
        timeout_s=5,
        retries=0,
        backoff_s=0,
    )
    runtime_config = StaticSourceRuntimeConfig(
        static_profile="standard",
        static_detail_concurrency=1,
        static_source_time_budget_s=30,
        low_yield_detail_cap=10,
        very_low_yield_detail_cap=3,
        uncapped_deep_static=False,
        listing_only_hosts=[],
        default_path_tokens=[],
        default_query_keys=[],
    )
    return StaticSourceContext(
        run_deps=run_deps,
        runtime_config=runtime_config,
        html_fetcher=StaticHtmlFetcher(
            fetch_text=run_deps.fetch_text,
            timeout_s=run_deps.timeout_s,
            retries=run_deps.retries,
            backoff_s=run_deps.backoff_s,
        ),
        source=source,
        source_name=source_name,
        company=source_name,
        pages=list(source["pages"]),
        entry_report=build_static_entry_report(
            source=source,
            source_name=source_name,
            pages=list(source["pages"]),
            company=source_name,
        ),
        state_entry={},
        selected_source_count=1,
        jobs=[],
        warnings=[],
        errors=[],
        details=[],
    )


def test_real_job_pdfs_pass_listing_prefilter_and_survive_boundary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ctx = _make_context()

    def parse_jobpostings_from_html(*_args: Any, **_kwargs: Any) -> list[dict[str, Any]]:
        return [
            {
                "title": "Art Director",
                "jobLink": "https://slipgate.example/wp-content/uploads/ENG-Art-Director.pdf",
                "company": "Slipgate",
            },
            {
                "title": "Руководство для тестировщиков",
                "jobLink": "https://slipgate.example/wp-content/uploads/rukovodstvo.pdf",
                "company": "Slipgate",
            },
            {
                "title": "Office photo",
                "jobLink": "https://slipgate.example/wp-content/uploads/office.jpg",
                "company": "Slipgate",
            },
        ]

    monkeypatch.setattr(static_listing, "parse_jobpostings_from_html", parse_jobpostings_from_html)
    emitted, _provisional = static_listing_rows._append_parsed_listing_rows(
        ctx,
        "<html></html>",
        SOURCE_URL,
        [],
        set(),
    )
    assert emitted == 2
    assert [row["title"] for row in ctx.jobs] == ["Art Director", "Руководство для тестировщиков"]

    assert drop_non_job_rows(ctx) == 1
    assert ctx.stats["non_job_rows_dropped_by_group"] == {"non_job_pdf": 1}
    assert [row["jobLink"] for row in ctx.jobs] == [
        "https://slipgate.example/wp-content/uploads/ENG-Art-Director.pdf"
    ]
