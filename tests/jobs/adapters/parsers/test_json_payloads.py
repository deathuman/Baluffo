from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest

from src.jobs.adapters.parsers.json_payloads import (
    parse_ashby_jobs_from_payload_with_stats,
    parse_greenhouse_jobs_payload,
    parse_greenhouse_jobs_payload_with_stats,
    parse_lever_jobs_payload_with_stats,
    parse_pinpoint_jobs_payload_with_stats,
    parse_recruitee_jobs_payload,
    parse_recruitee_jobs_payload_with_stats,
    parse_smartrecruiters_jobs_payload_with_stats,
    parse_workable_jobs_payload_with_stats,
)
from src.jobs.models import RawJob

JsonFeedStatsParser = Callable[..., tuple[list[RawJob], dict[str, Any]]]

# A row builder takes ``None`` for the link to mean "a titled row with no identity",
# which every parser must drop. Each provider names its link and identity fields
# differently, which is the only thing the table below varies.
RowBuilder = Callable[[str, str | None], dict[str, Any]]

_GOOD_LINK = "https://example.com/jobs/gameplay-programmer"


def _ashby_row(title: str, link: str | None) -> dict[str, Any]:
    # Ashby falls back to a board-relative link, so it drops on a missing id, not link.
    return {"id": title, "title": title, "jobUrl": link} if link else {"title": title}


def _lever_row(title: str, link: str | None) -> dict[str, Any]:
    return {"id": title, "text": title, "hostedUrl": link} if link else {"text": title}


def _smartrecruiters_row(title: str, link: str | None) -> dict[str, Any]:
    return {"id": title, "name": title, "ref": link} if link else {"name": title}


def _title_url_row(title: str, link: str | None) -> dict[str, Any]:
    """Workable and Pinpoint rows: both title and link under ``title``/``url``."""
    return {"id": title, "title": title, "url": link} if link else {"title": title}


def _recruitee_row(title: str, link: str | None) -> dict[str, Any]:
    return {"id": title, "title": title, "careers_url": link} if link else {"title": title}


def _filtered_rows(row: RowBuilder, extra_row: dict[str, Any] | None = None) -> list[Any]:
    """One row a feed must keep, three it must not, and any provider-specific drop."""
    rows: list[Any] = [
        row("Gameplay Programmer", _GOOD_LINK),
        row("Senior Accountant", _GOOD_LINK),
        row("Gameplay Programmer", None),
        "not-a-row",
    ]
    if extra_row is not None:
        rows.append(extra_row)
    return rows


def test_greenhouse_parser_ignores_open_application_rows() -> None:
    rows = parse_greenhouse_jobs_payload(
        {
            "jobs": [
                {
                    "id": 1,
                    "internal_job_id": 11,
                    "title": "Open Applications",
                    "absolute_url": "https://job-boards.greenhouse.io/studiooa/jobs/1",
                    "location": {"name": "California, United States"},
                },
                {
                    "id": 2,
                    "internal_job_id": 12,
                    "title": "Senior Unity Gameplay Capture Artist",
                    "absolute_url": "https://job-boards.greenhouse.io/studio/jobs/2",
                    "location": {"name": "California, United States"},
                },
            ]
        },
        "studio",
        fallback_company="Studio",
    )

    assert len(rows) == 1
    assert rows[0]["title"] == "Senior Unity Gameplay Capture Artist"


def test_greenhouse_parser_reports_why_rows_were_dropped() -> None:
    jobs, stats = parse_greenhouse_jobs_payload_with_stats(
        {
            "jobs": [
                {
                    "id": 1,
                    "title": "Spontaneous applications",
                    "absolute_url": "https://boards.eu.greenhouse.io/studio/jobs/1",
                },
                {
                    "id": 2,
                    "title": "Senior Accountant",
                    "absolute_url": "https://boards.eu.greenhouse.io/studio/jobs/2",
                },
                {
                    "id": 3,
                    "title": "Legal Counsel",
                    "absolute_url": "https://boards.eu.greenhouse.io/studio/jobs/3",
                },
                {
                    "id": 4,
                    "title": "Gameplay Programmer",
                    "absolute_url": "https://boards.eu.greenhouse.io/studio/jobs/4",
                },
                {"id": 5, "title": "No link"},
                "not-a-row",
            ]
        },
        "studio",
        fallback_company="Studio",
    )

    assert [job["title"] for job in jobs] == ["Gameplay Programmer"]
    assert stats == {
        "rawCount": 6,
        "keptCount": 1,
        "droppedCount": 5,
        "dropReasons": {
            "invalid_row": 1,
            "missing_title_or_link": 1,
            "general_application": 1,
            "non_game_job": 2,
        },
    }


@pytest.mark.parametrize(
    ("parser", "source_value", "payload_key", "row", "extra_row", "expected_reasons"),
    [
        pytest.param(
            parse_ashby_jobs_from_payload_with_stats,
            "https://jobs.ashbyhq.com/studio",
            "jobs",
            _ashby_row,
            {"id": "unlisted", "title": "Gameplay Programmer", "isListed": False},
            {"invalid_row": 1, "missing_title_or_link": 1, "non_game_job": 1, "unlisted": 1},
            id="ashby",
        ),
        pytest.param(
            parse_lever_jobs_payload_with_stats,
            "studio",
            None,
            _lever_row,
            None,
            {"invalid_row": 1, "missing_title_or_link": 1, "non_game_job": 1},
            id="lever",
        ),
        pytest.param(
            parse_smartrecruiters_jobs_payload_with_stats,
            "Studio",
            "content",
            _smartrecruiters_row,
            None,
            {"invalid_row": 1, "missing_title_or_link": 1, "non_game_job": 1},
            id="smartrecruiters",
        ),
        pytest.param(
            parse_workable_jobs_payload_with_stats,
            "studio",
            "jobs",
            _title_url_row,
            None,
            {"invalid_row": 1, "missing_title_or_link": 1, "non_game_job": 1},
            id="workable",
        ),
        pytest.param(
            parse_recruitee_jobs_payload_with_stats,
            "studio",
            "offers",
            _recruitee_row,
            {"id": "no-job", "title": "No Job that suits you?", "careers_url": _GOOD_LINK},
            {
                "invalid_row": 1,
                "missing_title_or_link": 1,
                "general_application": 1,
                "non_game_job": 1,
            },
            id="recruitee",
        ),
        pytest.param(
            parse_pinpoint_jobs_payload_with_stats,
            "studio",
            "data",
            _title_url_row,
            None,
            {"invalid_row": 1, "missing_title_or_link": 1, "non_game_job": 1},
            id="pinpoint",
        ),
    ],
)
def test_json_feed_parsers_report_raw_and_filtered_rows(
    parser: JsonFeedStatsParser,
    source_value: str,
    payload_key: str | None,
    row: RowBuilder,
    extra_row: dict[str, Any] | None,
    expected_reasons: dict[str, int],
) -> None:
    rows = _filtered_rows(row, extra_row)
    payload: Any = rows if payload_key is None else {payload_key: rows}

    jobs, stats = parser(payload, source_value, fallback_company="Studio")

    assert [job["title"] for job in jobs] == ["Gameplay Programmer"]
    assert stats == {
        "rawCount": len(rows),
        "keptCount": 1,
        "droppedCount": len(rows) - 1,
        "dropReasons": expected_reasons,
    }


def test_recruitee_parser_ignores_no_job_that_suits_you_bucket() -> None:
    rows = parse_recruitee_jobs_payload(
        {
            "offers": [
                {
                    "id": 1,
                    "slug": "no-job-that-suits-you",
                    "title": "No Job that suits you?",
                    "careers_url": "https://careers.example.com/o/no-job-that-suits-you",
                },
                {
                    "id": 2,
                    "slug": "senior-ai-gameplay-programmer",
                    "title": "Senior AI Gameplay Programmer",
                    "careers_url": "https://careers.example.com/o/senior-ai-gameplay-programmer",
                    "department": {"name": "Engineering"},
                },
            ]
        },
        "studio",
        fallback_company="Studio",
    )

    assert len(rows) == 1
    assert rows[0]["title"] == "Senior AI Gameplay Programmer"
