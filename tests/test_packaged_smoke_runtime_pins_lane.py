"""The packaged first-run lane runs the runtime-pins check on its own script."""

from __future__ import annotations

import argparse
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from src.ship.packaged_smoke import orchestrator as smoke_orchestrator


def _fake_smoke_root(
    *,
    scenario: dict[str, Any] | None = None,
    calls: list[tuple[Path, Path, float]] | None = None,
) -> SimpleNamespace:
    def fake_check(
        *,
        exe_path: Path,
        artifacts_dir: Path,
        timeout_s: float,
    ) -> dict[str, Any]:
        if calls is not None:
            calls.append((exe_path, artifacts_dir, timeout_s))
        return dict(scenario or {})

    return SimpleNamespace(
        DEFAULT_RUNTIME_TIMEOUT_S=60.0,
        FIRST_RUN_JOBS_NODE_SMOKE_SCRIPT=Path("first-run.mjs"),
        run_runtime_pins_check=fake_check,
        build_failure_payload=lambda step, error, category="": {
            "step": step,
            "message": str(error),
            "category": category,
        },
    )


def test_runtime_pins_lane_fails_the_report_on_the_first_run_script(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scenario = {
        "slug": "runtime-pins",
        "status": "failed",
        "error": "Scrapy is 2.19.0",
        "durationMs": 1,
    }
    calls: list[tuple[Path, Path, float]] = []
    monkeypatch.setattr(
        smoke_orchestrator, "root", _fake_smoke_root(scenario=scenario, calls=calls)
    )
    report: dict[str, Any] = {"ok": True, "scenarios": [], "failure": None}
    smoke_orchestrator._run_runtime_pins_lane_if_requested(
        args=argparse.Namespace(runtime_timeout=30.0),
        report=report,
        exe_path=Path("Baluffo.exe"),
        artifacts_dir=Path("artifacts"),
        node_smoke_script=Path("first-run.mjs"),
    )
    assert calls == [(Path("Baluffo.exe"), Path("artifacts"), 30.0)]
    assert report["scenarios"] == [dict(scenario)]
    assert report["ok"] is False
    failure = report["failure"]
    assert failure["step"] == "runtime-pins"
    assert failure["category"] == "packaged_runtime_pins"


def test_runtime_pins_lane_skips_other_smoke_scripts(monkeypatch: pytest.MonkeyPatch) -> None:
    def fail_if_called(**kwargs: Any) -> dict[str, Any]:
        del kwargs
        raise AssertionError("the lane must only run for the first-run smoke script")

    fake_root = _fake_smoke_root()
    fake_root.run_runtime_pins_check = fail_if_called
    monkeypatch.setattr(smoke_orchestrator, "root", fake_root)
    report: dict[str, Any] = {"ok": True, "scenarios": [], "failure": None}
    smoke_orchestrator._run_runtime_pins_lane_if_requested(
        args=argparse.Namespace(runtime_timeout=30.0),
        report=report,
        exe_path=Path("Baluffo.exe"),
        artifacts_dir=Path("artifacts"),
        node_smoke_script=Path("some-other-lane.mjs"),
    )
    assert report == {"ok": True, "scenarios": [], "failure": None}
