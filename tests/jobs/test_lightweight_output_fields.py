"""Regression test for B7: light feed must keep freshness timestamps."""

from __future__ import annotations

import json

from src.jobs.common.config import LIGHTWEIGHT_OUTPUT_FIELDS
from src.pipeline_io import serialize_rows_for_json


def test_lightweight_feed_projection_keeps_fetched_at_and_first_seen_at() -> None:
    row = {
        "id": "job-1",
        "title": "Gameplay Programmer",
        "company": "Studio",
        "fetchedAt": "2026-12-15T10:00:00+00:00",
        "firstSeenAt": "2026-12-01T09:00:00+00:00",
        "lastSeenAt": "2026-12-15T10:00:00+00:00",
        "postedAt": "",
    }

    projected = json.loads(serialize_rows_for_json([row], LIGHTWEIGHT_OUTPUT_FIELDS))

    assert len(projected) == 1
    assert projected[0]["fetchedAt"] == "2026-12-15T10:00:00+00:00"
    assert projected[0]["firstSeenAt"] == "2026-12-01T09:00:00+00:00"
    assert "description" not in projected[0]
