"""The frozen jobs adapter runs the shipped runner from the runtime root."""

from __future__ import annotations

import sys

import pytest

from src.jobs.adapters import static_scrapy
from src.shared.runtime_bootstrap import adapter_runner_path
from tests.helpers.temp_paths import workspace_tmpdir


def test_frozen_runner_command_roots_at_the_installed_tree(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with workspace_tmpdir("static-scrapy-frozen") as tmp:
        runtime_root = tmp / "ship" / "app" / "runtime-bootstrap"
        module_path = runtime_root / "src" / "jobs" / "adapters" / "static_scrapy.py"
        module_path.parent.mkdir(parents=True)
        module_path.write_text("", encoding="utf-8")
        runner_path = runtime_root / "src" / "scrapers" / "runner.py"
        runner_path.parent.mkdir(parents=True)
        runner_path.write_text("", encoding="utf-8")
        monkeypatch.setattr(sys, "frozen", True, raising=False)
        monkeypatch.setattr(static_scrapy, "__file__", str(module_path))

        assert static_scrapy._runner_command(runner_path) == [
            sys.executable,
            "__child_script__",
            "--root",
            str(runtime_root),
            "--script",
            "scrapers/runner.py",
            "--",
        ]


def test_adapter_runner_path_points_at_the_installed_scrapy_runner() -> None:
    with workspace_tmpdir("static-scrapy-installed") as tmp:
        module_path = tmp / "src" / "jobs" / "adapters" / "static_scrapy.py"
        module_path.parent.mkdir(parents=True)
        module_path.write_text("", encoding="utf-8")

        assert adapter_runner_path(module_path) == tmp / "src" / "scrapers" / "runner.py"
