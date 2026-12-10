"""A class spike is a code change; a spread is a batch of dead boards.

The counts are read from the same `failureClass` the retry path uses, so the alarm and
Retry can never disagree about what a row is.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from src.fetcher_metrics import compare_failure_class_counts, failure_class_counts
from tools.fetch_failure_delta import main


def test_classes_are_counted_from_rows_and_backfilled_when_absent() -> None:
    report = {
        "sources": [
            {"status": "ok", "keptCount": 5},
            {"status": "ok", "keptCount": 0, "failureClass": "no_jobs"},
            {"status": "error", "keptCount": 0, "failureClass": "dead_board"},
            {"status": "error", "keptCount": 0, "error": "HTTP 404 for https://x.example"},
            {"status": "excluded", "keptCount": 0},
        ]
    }

    assert failure_class_counts(report) == {"dead_board": 2}


def test_a_class_that_doubles_is_an_alarm() -> None:
    alarms = compare_failure_class_counts({"invalid_url": 12}, {"invalid_url": 4})

    assert len(alarms) == 1
    assert alarms[0] == {
        "class": "invalid_url",
        "current": 12,
        "previous": 4,
        "ratio": 3.0,
        "reason": "doubled",
    }


def test_a_small_new_class_is_below_the_noise_floor() -> None:
    assert compare_failure_class_counts({"rate_limited": 2}, {}, minimum=3) == []


def test_a_large_new_class_is_an_alarm() -> None:
    alarms = compare_failure_class_counts({"network": 9}, {}, minimum=3)

    assert alarms == [
        {"class": "network", "current": 9, "previous": 0, "ratio": None, "reason": "new"}
    ]


def test_a_class_that_halves_does_not_alarm() -> None:
    assert compare_failure_class_counts({"timeout": 6}, {"timeout": 30}) == []


def test_no_baseline_raises_no_alarm() -> None:
    assert compare_failure_class_counts({"network": 9}, None) == []


def _write_report(path: Path, run_id: str, rows: list[dict]) -> None:
    path.write_text(json.dumps({"runId": run_id, "sources": rows}), encoding="utf-8")


def test_a_first_run_records_a_baseline_and_does_not_alarm(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    current = tmp_path / "report.json"
    _write_report(
        current,
        "run-1",
        [{"status": "error", "failureClass": "invalid_url"} for _ in range(4)],
    )
    history = tmp_path / "history.json"

    assert main(["--current", str(current), "--history", str(history)]) == 0

    out = capsys.readouterr().out
    assert "ALARM" not in out
    assert "baseline" in out
    recorded = json.loads(history.read_text(encoding="utf-8"))
    assert recorded["runs"] == [{"runId": "run-1", "counts": {"invalid_url": 4}}]


def test_a_later_run_alarms_when_a_class_doubles(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    history = tmp_path / "history.json"
    first = tmp_path / "first.json"
    _write_report(
        first,
        "run-1",
        [{"status": "error", "failureClass": "invalid_url"} for _ in range(4)],
    )
    assert main(["--current", str(first), "--history", str(history)]) == 0
    capsys.readouterr()

    second = tmp_path / "second.json"
    _write_report(
        second,
        "run-2",
        [{"status": "error", "failureClass": "invalid_url"} for _ in range(9)],
    )
    assert main(["--current", str(second), "--history", str(history)]) == 0

    out = capsys.readouterr().out
    assert "ALARM invalid_url: 4 -> 9 (2.25x)" in out
    assert json.loads(history.read_text(encoding="utf-8"))["runs"][-1]["runId"] == "run-2"


def test_a_distinct_second_run_with_equal_counts_does_not_alarm(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    history = tmp_path / "history.json"
    first = tmp_path / "first.json"
    _write_report(
        first,
        "run-1",
        [{"status": "error", "failureClass": "network"} for _ in range(5)],
    )
    assert main(["--current", str(first), "--history", str(history)]) == 0
    capsys.readouterr()

    second = tmp_path / "second.json"
    _write_report(
        second,
        "run-2",
        [{"status": "error", "failureClass": "network"} for _ in range(5)],
    )
    assert main(["--current", str(second), "--history", str(history)]) == 0

    assert "ALARM" not in capsys.readouterr().out
    assert len(json.loads(history.read_text(encoding="utf-8"))["runs"]) == 2


def test_no_record_reports_a_baseline_without_writing(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    current = tmp_path / "report.json"
    _write_report(
        current,
        "run-1",
        [{"status": "error", "failureClass": "network"} for _ in range(5)],
    )
    history = tmp_path / "history.json"

    assert main(["--current", str(current), "--history", str(history), "--no-record"]) == 0

    out = capsys.readouterr().out
    assert "baseline: no previous counts to compare; no alarms" in out
    assert "history:" not in out
    assert not history.exists()


def test_a_history_entry_without_counts_is_a_baseline(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    history = tmp_path / "history.json"
    history.write_text(json.dumps({"runs": [{"runId": "old"}]}), encoding="utf-8")
    current = tmp_path / "report.json"
    _write_report(
        current,
        "run-2",
        [{"status": "error", "failureClass": "network"} for _ in range(5)],
    )

    assert main(["--current", str(current), "--history", str(history)]) == 0

    out = capsys.readouterr().out
    assert "ALARM" not in out
    assert "baseline" in out
