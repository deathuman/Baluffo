"""sourceBundleCount counts distinct sources, not evidence entries."""

from __future__ import annotations

from src import jobs_fetcher as jf
from src.jobs.models import CanonicalJob

_LINK = "https://jobs.ashbyhq.com/studio/abc-123"


def _bundle(source: str, job_id: str, link: str = _LINK) -> dict[str, object]:
    return {"source": source, "sourceJobId": job_id, "jobLink": link}


def test_source_bundle_count_ignores_repeated_evidence_entries_and_stale_count() -> None:
    entries = [
        _bundle("ashby_boards", "ashby:studio:abc-123"),
        *[_bundle("google_sheets", f"sheet-{index}") for index in range(24)],
    ]
    row = CanonicalJob.from_mapping(
        {
            "title": "Gameplay Engineer",
            "company": "Studio",
            "city": "Montréal",
            "country": "CA",
            "jobLink": _LINK,
            "source": "ashby_boards",
            "sourceJobId": "ashby:studio:abc-123",
            "sourceBundleCount": 99,
            "sourceBundle": entries,
        }
    )

    rows, _stats = jf.deduplicate_jobs([row])

    assert len(rows) == 1
    assert rows[0].sourceBundleCount == 2
    assert len(rows[0].sourceBundle) == 25


def test_source_bundle_count_stays_distinct_after_primary_url_merge() -> None:
    first = CanonicalJob.from_mapping(
        {
            "title": "Gameplay Engineer",
            "company": "Studio",
            "city": "Montréal",
            "country": "CA",
            "jobLink": _LINK,
            "source": "ashby_boards",
            "sourceJobId": "ashby:studio:abc-123",
            "sourceBundle": [
                _bundle("ashby_boards", "ashby:studio:abc-123"),
                *[_bundle("google_sheets", f"sheet-{index}") for index in range(24)],
            ],
        }
    )
    second = CanonicalJob.from_mapping(
        {
            "title": "Gameplay Engineer",
            "company": "Studio",
            "city": "Montréal",
            "country": "CA",
            "jobLink": _LINK,
            "source": "google_sheets",
            "sourceJobId": "sheet-extra",
            "sourceBundle": [_bundle("google_sheets", "sheet-extra")],
        }
    )

    rows, stats = jf.deduplicate_jobs([first, second])

    assert stats["mergedCount"] == 1
    assert len(rows) == 1
    assert rows[0].sourceBundleCount == 2


def test_static_bundle_entries_with_different_source_count_once() -> None:
    entries = [
        _bundle("ashby_boards", "ashby:studio:abc-123"),
        _bundle("static_source::studio", "static:unrelated:1", "https://studio.example/jobs/1"),
        _bundle("static_source::studio", "static:unrelated:2", "https://studio.example/jobs/2"),
    ]
    row = CanonicalJob.from_mapping(
        {
            "title": "Gameplay Engineer",
            "company": "Studio",
            "city": "Montréal",
            "country": "CA",
            "jobLink": _LINK,
            "source": "ashby_boards",
            "sourceJobId": "ashby:studio:abc-123",
            "sourceBundle": entries,
        }
    )

    rows, _stats = jf.deduplicate_jobs([row])

    assert rows[0].sourceBundleCount == 2


def test_canonicalize_job_starts_with_distinct_source_count() -> None:
    row = jf.canonicalize_job(
        {
            "title": "Gameplay Engineer",
            "company": "Studio",
            "city": "Montréal",
            "country": "CA",
            "jobLink": _LINK,
            "sourceJobId": "sheet-1",
            "sourceBundle": [
                _bundle("google_sheets", "sheet-1"),
                _bundle("google_sheets", "sheet-2"),
                _bundle("google_sheets", "sheet-3"),
                _bundle("static_source::studio", "static:1"),
            ],
        },
        source="google_sheets",
        fetched_at="2026-03-20T00:00:00Z",
    )
    assert row is not None

    assert row.sourceBundleCount == 2
