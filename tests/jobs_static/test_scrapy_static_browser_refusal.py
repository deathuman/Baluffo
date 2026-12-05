"""A browser-requested Scrapy source is refused, not downloaded over plain HTTP."""

from __future__ import annotations

from pathlib import Path
from unittest import mock

from src.jobs.adapters import static_scrapy
from src.scrapers import runner


def _refusal_envelope(*, jobs: list[dict[str, object]] | None = None) -> dict[str, object]:
    return runner._browser_unavailable_envelope(
        source_name="Browser Missing Studio",
        studio="Browser Missing Studio",
        pages=["https://example.com/jobs"],
        source_id_value="browser-missing",
        jobs=list(jobs or []),
    )


def _run_source_entry(
    envelope: dict[str, object],
) -> tuple[list[dict[str, object]], dict[str, object], list[str]]:
    with mock.patch.object(static_scrapy, "_run_runner_envelope", return_value=(envelope, [])):
        rows, detail, errors = static_scrapy._run_scrapy_static_source_entry(
            {
                "name": "Browser Missing Studio",
                "studio": "Browser Missing Studio",
                "adapter": "scrapy_static",
                "pages": ["https://example.com/jobs"],
            },
            runner_path=Path("runner.py"),
            timeout_s=5,
            retries=0,
            backoff_s=0,
        )
    return rows, detail, errors


def test_scrapy_static_entry_keeps_the_runner_browser_unavailable_classification() -> None:
    rows, detail, errors = _run_source_entry(_refusal_envelope())

    assert rows == []
    assert detail["status"] == "error"
    assert detail["classification"] == "browser_unavailable"
    assert detail["browserFallbackRecommended"] is False
    assert "scrapy_playwright is not installed" in str(detail["error"])
    assert len(errors) == 1
    assert "scrapy_playwright is not installed" in errors[0]


def test_scrapy_static_entry_keeps_a_providers_jobs_on_a_browser_refusal() -> None:
    job: dict[str, object] = {
        "title": "Level Designer",
        "company": "Provider Studio",
        "jobLink": "https://provider.example/jobs/1",
        "sourceJobId": "1",
    }
    rows, detail, errors = _run_source_entry(_refusal_envelope(jobs=[job]))

    assert [row["title"] for row in rows] == ["Level Designer"]
    assert detail["status"] == "ok"
    assert detail["classification"] == "browser_unavailable"
    assert detail["keptCount"] == 1
    assert detail["browserFallbackRecommended"] is False
    assert len(errors) == 1
    assert "scrapy_playwright is not installed" in errors[0]
