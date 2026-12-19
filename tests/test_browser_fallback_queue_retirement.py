"""Browser fallback queue excludes rows retired in the same run."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

from src.jobs.finalize_reports import _write_review_queue_artifacts


def _queue_item(source_id: str, page: str, name: str) -> dict[str, object]:
    return {
        "sourceId": source_id,
        "name": name,
        "studio": name,
        "status": "error",
        "classification": "needs_review",
        "browserFallbackRecommended": True,
        "pages": [page],
        "error": "browser fallback needed",
    }


def test_retired_rows_are_not_written_to_browser_fallback_queue(tmp_path: Path) -> None:
    paths = SimpleNamespace(
        browser_fallback_queue_path=tmp_path / "jobs-browser-fallback-queue.json",
        parser_regression_queue_path=tmp_path / "jobs-parser-regression-queue.json",
    )
    source_reports = [
        {
            "name": "scrapy_static_sources",
            "status": "ok",
            "details": [
                _queue_item(
                    "static:retired",
                    "https://retired.example/careers",
                    "Retired Studio",
                ),
                _queue_item(
                    "static:active",
                    "https://active.example/careers",
                    "Active Studio",
                ),
            ],
        }
    ]

    rows, _parser_rows = _write_review_queue_artifacts(
        paths=paths,
        source_reports=source_reports,
        lifecycle_finished_at="2026-12-19T13:00:00+00:00",
        redirect_resolver=None,
        retired_source_ids={"static:retired"},
    )

    assert [row["sourceId"] for row in rows] == ["static:active"]
    written = json.loads(paths.browser_fallback_queue_path.read_text(encoding="utf-8"))
    assert [row["sourceId"] for row in written] == ["static:active"]
