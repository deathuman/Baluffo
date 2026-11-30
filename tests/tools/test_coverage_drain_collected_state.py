"""What a row that kept jobs reads as, and when an error still wins.

A family rollup's error text is the diagnosis of the boards in its `details`; a leaf row's
error is its own. The kept count decides the outcome in the first case, and must not bury
the failure in the second.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(_ROOT))
sys.path.insert(0, str(_ROOT / "tools"))


def _load():
    spec = importlib.util.spec_from_file_location(
        "coverage_drain_collected_state_under_test", _ROOT / "tools" / "coverage_drain.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


cd = _load()


def _source(**fields):
    row = {
        "adapter": "static",
        "durationMs": 0,
        "fetchedCount": 0,
        "keptCount": 0,
        "details": [],
        "error": "",
        "name": "static_source::static:listing_url:https://example.test",
    }
    row.update(fields)
    return row


def test_a_row_that_kept_jobs_is_collected_whatever_else_it_says():
    row = _source(
        durationMs=12, fetchedCount=1, keptCount=1, details=[{"cacheDecision": "run_now"}]
    )
    assert cd._classify_source(row)["state"] == "collected"


def test_a_family_rollup_that_kept_jobs_and_carries_partial_errors_is_collected():
    """410 kept and five boards' 404 text: the family ran, and the text says what failed.

    Reading ``error`` before the kept count made the one row that proves the family
    collected read as a total failure. The failures stay in ``error`` and ``error_kind``,
    and each failing board still carries its own error detail row.
    """
    row = _source(
        adapter="greenhouse",
        status="ok",
        durationMs=7981,
        fetchedCount=1696,
        keptCount=410,
        rawCount=1696,
        droppedCount=1286,
        dropReasons={"non_game_job": 1278, "general_application": 8},
        error=(
            "greenhouse_boards: greenhouse:goodjobgames: HTTP 404 for "
            "https://boards-api.greenhouse.io/v1/boards/goodjobgames/jobs?content=true; "
            "greenhouse_boards: greenhouse:trailerpark: HTTP 404 for "
            "https://boards-api.greenhouse.io/v1/boards/trailerpark/jobs?content=true"
        ),
        details=[{"cacheDecision": "run_now"}],
    )

    classified = cd._classify_source(row)

    assert classified["state"] == "collected"
    assert classified["kept_count"] == 410
    assert classified["error_kind"] == "fetch_failed"
    assert "goodjobgames" in classified["error"], "the partial failure must remain visible"


def test_an_error_with_nothing_kept_is_still_an_error():
    """The kept count outranks a *collected* row's error text, not a failed row's error."""
    row = _source(durationMs=900, error="timeout", keptCount=0, fetchedCount=0)
    assert cd._classify_source(row)["state"] == "error"
