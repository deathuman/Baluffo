"""One source slot's escaped failure must leave the other slots running.

`_execute_loader_started` converts adapter failures into a report row, but it is only
one function: a failure in the profiler wrapper, the task-state writer, or the
future's own call path used to escape the worker and end the run at that source.
These pin the slot-level guard on both loop shapes.
"""

from __future__ import annotations

from typing import Any

import pytest

from src.jobs import pipeline_source_loop


def test_a_raising_source_slot_does_not_abort_the_parallel_loop() -> None:
    """One slot's escaped failure becomes its own error row; the others still append."""
    selected = [("alpha", object()), ("beta", object()), ("gamma", object())]
    source_reports: list[dict[str, Any]] = []

    def execute(source_name: str, _loader: Any) -> tuple[dict[str, Any], list[Any]]:
        if source_name == "beta":
            raise KeyError("boards")
        return {"name": source_name, "status": "ok"}, []

    pipeline_source_loop._run_selected_loaders(
        selected_loaders=selected,
        max_workers=3,
        execute_loader_started=execute,
        canonical_rows=[],
        source_reports=source_reports,
        source_state_rows={},
    )

    assert [row["name"] for row in source_reports] == ["alpha", "beta", "gamma"]
    assert source_reports[1]["status"] == "error"
    assert "boards" in source_reports[1]["error"]


def test_a_raising_source_slot_does_not_abort_the_serial_loop() -> None:
    selected = [("alpha", object()), ("beta", object()), ("gamma", object())]
    source_reports: list[dict[str, Any]] = []

    def execute(source_name: str, _loader: Any) -> tuple[dict[str, Any], list[Any]]:
        if source_name == "beta":
            raise AttributeError("adapter state missing")
        return {"name": source_name, "status": "ok"}, []

    pipeline_source_loop._run_selected_loaders(
        selected_loaders=selected,
        max_workers=1,
        execute_loader_started=execute,
        canonical_rows=[],
        source_reports=source_reports,
        source_state_rows={},
    )

    assert [row["name"] for row in source_reports] == ["alpha", "beta", "gamma"]
    assert source_reports[1]["status"] == "error"


def test_a_base_exception_still_aborts_the_loop() -> None:
    """SIGINT is not a source failure: ``BaseException`` must not be swallowed."""

    def execute(_source_name: str, _loader: Any) -> tuple[dict[str, Any], list[Any]]:
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        pipeline_source_loop._run_selected_loaders(
            selected_loaders=[("alpha", object())],
            max_workers=1,
            execute_loader_started=execute,
            canonical_rows=[],
            source_reports=[],
            source_state_rows={},
        )
