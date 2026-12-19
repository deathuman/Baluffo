from __future__ import annotations

import copy
from typing import Any

from src.jobs.pipeline_finalize import _apply_final_location_quality_guardrail


def _row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "title": "Technical Artist",
        "company": "Example Studio",
        "city": "",
        "country": "",
        "locations": [],
        "locationSummary": "",
        "workType": "Onsite",
        "source": "static_source::example",
        "jobLink": "https://example.com/jobs/1",
    }
    row.update(overrides)
    return row


def _dirty_rows() -> list[dict[str, Any]]:
    return [
        _row(
            city="København, DK | Copenhagen, DK",
            country="DK",
            locations=[{"city": "København, DK | Copenhagen, DK", "country": "DK"}],
            locationSummary="København, DK | Copenhagen, DK",
            jobLink="https://example.com/jobs/2",
        ),
        _row(
            city="Wrocław",
            country="PL",
            locations=[
                {"city": "Wrocław", "country": "PL"},
                {"city": "Wrocław", "country": "Poland"},
            ],
            locationSummary="Wrocław, PL | Wrocław, Poland",
            jobLink="https://example.com/jobs/3",
        ),
        _row(
            city="related fields (VC | Singapore-Guoco Midtown",
            locationSummary="related fields (VC | Singapore-Guoco Midtown",
            jobLink="https://example.com/jobs/4",
        ),
        _row(
            city="related fields (VC",
            locations=[{"city": "related fields (VC", "country": ""}],
            locationSummary="related fields (VC",
            jobLink="https://example.com/jobs/5",
        ),
        _row(
            city="London",
            country="UK",
            locations=[{"city": "London", "country": "UK"}],
            locationSummary="London, UK",
            jobLink="https://example.com/jobs/6",
        ),
        _row(
            city="",
            country="",
            locations=[
                {"city": "København", "country": "DK"},
                {"city": "Copenhagen", "country": "DK"},
            ],
            locationSummary="København, DK | Copenhagen, DK",
            jobLink="https://example.com/jobs/7",
        ),
        _row(
            city="",
            country="",
            locations=[
                {"city": "Wrocław", "country": "PL"},
                {"city": "Wrocław", "country": "Poland"},
            ],
            locationSummary="Wrocław, PL | Wrocław, Poland",
            jobLink="https://example.com/jobs/8",
        ),
    ]


def _correct_rows() -> list[dict[str, Any]]:
    return [
        _row(
            city="Berlin",
            country="DE",
            locations=[{"city": "Berlin", "country": "DE"}],
            locationSummary="Berlin, DE",
            jobLink="https://example.com/jobs/10",
        ),
        _row(
            city="Frankfurt am Main",
            country="DE",
            locations=[{"city": "Frankfurt am Main", "country": "DE"}],
            locationSummary="Frankfurt am Main, DE",
            jobLink="https://example.com/jobs/11",
        ),
        _row(
            city="København",
            country="DK",
            locations=[{"city": "København", "country": "DK"}],
            locationSummary="København, DK",
            jobLink="https://example.com/jobs/12",
        ),
        _row(
            city="Wrocław",
            country="PL",
            locations=[{"city": "Wrocław", "country": "PL"}],
            locationSummary="Wrocław, PL",
            jobLink="https://example.com/jobs/13",
        ),
        _row(
            city="London",
            country="GB",
            locations=[{"city": "London", "country": "GB"}],
            locationSummary="London, GB",
            jobLink="https://example.com/jobs/14",
        ),
        _row(
            city="Singapore-Guoco Midtown",
            country="",
            locations=[{"city": "Singapore-Guoco Midtown", "country": ""}],
            locationSummary="Singapore-Guoco Midtown",
            jobLink="https://example.com/jobs/15",
        ),
        _row(
            city="Frankfurt am Main",
            country="DE",
            locations=[
                {"city": "Frankfurt am Main", "country": "DE"},
                {"city": "Balneário Camboriú", "country": "BR"},
            ],
            locationSummary="Frankfurt am Main, DE | Balneário Camboriú, BR",
            jobLink="https://example.com/jobs/16",
        ),
        _row(
            city="",
            country="US",
            locations=[{"city": "", "country": "US"}],
            locationSummary="Remote, US",
            workType="Remote",
            jobLink="https://example.com/jobs/17",
        ),
        _row(
            city="Tokyo",
            country="JP",
            locations=[
                {"city": "Tokyo", "country": "JP"},
                {"city": "Osaka", "country": "JP"},
            ],
            locationSummary="Tokyo, JP | Osaka, JP",
            jobLink="https://example.com/jobs/18",
        ),
    ]


def test_guardrail_stays_idempotent_after_pipe_cleanup() -> None:
    rows = _dirty_rows()
    first = _apply_final_location_quality_guardrail(rows)
    assert first["invalidLocationFieldCount"] > 0
    assert rows[5]["city"] == "København"
    assert rows[5]["locations"] == [{"city": "København", "country": "DK"}]
    assert rows[6]["city"] == "Wrocław"
    assert rows[6]["locations"] == [{"city": "Wrocław", "country": "PL"}]
    snapshot = copy.deepcopy(rows)

    second = _apply_final_location_quality_guardrail(rows)
    assert second["invalidLocationFieldCount"] == 0
    assert rows == snapshot

    third = _apply_final_location_quality_guardrail(rows)
    assert third["invalidLocationFieldCount"] == 0
    assert rows == snapshot


def test_guardrail_does_not_change_correct_rows() -> None:
    rows = _correct_rows()
    before = copy.deepcopy(rows)

    report = _apply_final_location_quality_guardrail(rows)

    assert report["invalidLocationFieldCount"] == 0
    assert rows == before


def test_mixed_batch_cleans_dirty_rows_and_preserves_correct_rows() -> None:
    dirty = _dirty_rows()
    correct = _correct_rows()
    rows = dirty + [copy.deepcopy(row) for row in correct]
    correct_before = copy.deepcopy(correct)

    _apply_final_location_quality_guardrail(rows)

    assert rows[len(dirty) :] == correct_before
    snapshot = copy.deepcopy(rows)
    second = _apply_final_location_quality_guardrail(rows)
    assert second["invalidLocationFieldCount"] == 0
    assert rows == snapshot
