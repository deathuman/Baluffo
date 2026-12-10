"""The park backfill must touch only static rows that already failed 6+ times."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from src.jobs.state_source_records import read_source_state
from tests.helpers.temp_paths import workspace_tmpdir
from tools.park_static_failures import (
    apply_backfill,
    main,
    select_candidates,
    select_due_for_recheck,
    select_no_jobs_recheck,
)

STATIC_DEAD = "static_source::static:listing_url:https://dead.example/careers"
STATIC_FIVE = "static_source::static:listing_url:https://five.example/careers"
STATIC_OK = "static_source::static:listing_url:https://ok.example/careers"
PROVIDER = "greenhouse_boards"


def _rows() -> dict[str, dict]:
    return {
        STATIC_DEAD: {"lastStatus": "error", "consecutiveFailures": 7},
        STATIC_FIVE: {"lastStatus": "error", "consecutiveFailures": 5},
        STATIC_OK: {"lastStatus": "ok", "consecutiveFailures": 7},
        PROVIDER: {"lastStatus": "error", "consecutiveFailures": 9},
    }


def test_only_static_error_rows_at_or_above_the_threshold_are_planned() -> None:
    planned, skipped = select_candidates(
        _rows(), min_failures=6, days=7, now=datetime(2026, 12, 9, tzinfo=UTC)
    )

    assert list(planned) == [STATIC_DEAD]
    assert planned[STATIC_DEAD] == "2026-12-16T00:00:00+00:00"
    assert skipped[STATIC_FIVE] == "below_threshold"
    assert skipped[STATIC_OK] == "not_error"
    assert skipped[PROVIDER] == "not_static"


def test_a_longer_existing_quarantine_is_kept() -> None:
    rows = _rows()
    rows[STATIC_DEAD]["quarantinedUntilAt"] = "2027-01-01T00:00:00+00:00"

    planned, skipped = select_candidates(
        rows, min_failures=6, days=7, now=datetime(2026, 12, 9, tzinfo=UTC)
    )

    assert planned == {}
    assert skipped[STATIC_DEAD] == "already_quarantined_longer"


def test_apply_backs_up_then_writes_and_reads_back() -> None:
    with workspace_tmpdir("park-static-failures") as tmp:
        state_path = Path(tmp) / "jobs-source-state.json"
        state_path.write_text(
            json.dumps({"updatedAt": "old", "sources": _rows()}, indent=2), encoding="utf-8"
        )
        planned = {STATIC_DEAD: "2026-12-16T00:00:00+00:00"}

        backup_path = apply_backfill(state_path, planned, backup_dir=Path(tmp) / "_out")

        assert backup_path.exists()
        # The backup is the untouched pre-write file, whatever the active storage.
        backups = [
            path
            for path in backup_path.parent.glob("jobs-source-state.*")
            if path.name != state_path.name
        ]
        assert backups, "expected at least one state backup"
        written = read_source_state(state_path)
        assert written[STATIC_DEAD]["quarantinedUntilAt"] == "2026-12-16T00:00:00+00:00"
        assert written[STATIC_FIVE]["consecutiveFailures"] == 5
        assert "quarantinedUntilAt" not in written[STATIC_FIVE]


NO_JOBS = "static_source::static:listing_url:https://nojobs.example/careers"


def test_the_no_jobs_schedule_touches_only_zero_kept_successes() -> None:
    rows = {
        NO_JOBS: {"lastStatus": "ok", "lastKeptCount": 0, "consecutiveFailures": 0},
        STATIC_OK: {"lastStatus": "ok", "lastKeptCount": 3, "consecutiveFailures": 0},
        STATIC_DEAD: {"lastStatus": "error", "lastKeptCount": 0, "consecutiveFailures": 7},
    }

    planned, skipped = select_no_jobs_recheck(rows, days=7, now=datetime(2026, 12, 9, tzinfo=UTC))

    assert planned == {NO_JOBS: "2026-12-16T00:00:00+00:00"}
    assert skipped[STATIC_DEAD] == "not_ok"
    assert skipped[STATIC_OK] == "kept_jobs"


def test_a_row_already_scheduled_later_is_kept() -> None:
    rows = {
        NO_JOBS: {
            "lastStatus": "ok",
            "lastKeptCount": 0,
            "nextCheckAt": "2027-01-01T00:00:00+00:00",
        }
    }

    planned, skipped = select_no_jobs_recheck(rows, days=7, now=datetime(2026, 12, 9, tzinfo=UTC))

    assert planned == {}
    assert skipped[NO_JOBS] == "already_scheduled_later"


def test_the_due_list_returns_only_parked_rows_past_their_window() -> None:
    rows: dict[str, dict[str, Any]] = {
        STATIC_DEAD: {
            "quarantinedUntilAt": "2026-11-01T00:00:00+00:00",
            "lastFailureAt": "2026-10-25T00:00:00+00:00",
            "consecutiveFailures": 7,
        },
        STATIC_FIVE: {
            "quarantinedUntilAt": "2026-12-20T00:00:00+00:00",
            "lastFailureAt": "2026-12-08T00:00:00+00:00",
            "consecutiveFailures": 7,
        },
        STATIC_OK: {"lastStatus": "ok"},
    }

    due = select_due_for_recheck(rows, due_after_days=30, now=datetime(2026, 12, 9, tzinfo=UTC))

    assert [row["name"] for row in due] == [STATIC_DEAD]


def test_apply_refuses_a_wrong_expect_count() -> None:
    with workspace_tmpdir("park-static-failures-expect") as tmp:
        state_path = Path(tmp) / "jobs-source-state.json"
        state_path.write_text(json.dumps({"sources": _rows()}, indent=2), encoding="utf-8")

        try:
            main(
                [
                    "--state",
                    str(state_path),
                    "--apply",
                    "--expect-count",
                    "99",
                    "--backup-dir",
                    str(Path(tmp) / "_out"),
                ]
            )
        except SystemExit as exc:
            assert "does not match" in str(exc)
        else:  # pragma: no cover - the assert path is the behaviour under test
            raise AssertionError("mismatched --expect-count must refuse to write")
        assert "quarantinedUntilAt" not in read_source_state(state_path)[STATIC_DEAD]
