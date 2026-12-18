from __future__ import annotations

from typing import Any

from src.jobs.fetch_failure_retirement import select_fetch_failure_retirement_candidates


def _static_row(url: str, name: str) -> dict[str, Any]:
    return {
        "id": f"static:listing_url:{url}",
        "name": name,
        "adapter": "static",
        "studio": name,
        "listing_url": url,
        "careersUrl": url,
        "enabledByDefault": True,
        "registryState": "active",
        "hiddenFromDefault": False,
    }


def test_selector_never_retires_a_source_from_a_single_403_or_429() -> None:
    forbidden = _static_row("https://forbidden.example/careers", "Forbidden Studio")
    limited = _static_row("https://limited.example/careers", "Limited Studio")
    state_rows = {
        f"static_source::{forbidden['id']}": {
            "lastStatus": "error",
            "consecutiveFailures": 1,
            "lastFailureAt": "2026-12-14T01:22:00+00:00",
            "lastError": "HTTP 403 Forbidden",
        },
        f"static_source::{limited['id']}": {
            "lastStatus": "error",
            "consecutiveFailures": 1,
            "lastFailureAt": "2026-12-14T01:22:00+00:00",
            "lastError": "HTTP 429 Too Many Requests",
        },
    }
    candidates, skipped = select_fetch_failure_retirement_candidates(
        [forbidden, limited],
        state_rows,
        failures=1,
        cooldown_minutes=24 * 60,
        static_only=True,
    )
    assert candidates == []
    assert skipped[forbidden["id"]] == "single_403_or_429"
    assert skipped[limited["id"]] == "single_403_or_429"
