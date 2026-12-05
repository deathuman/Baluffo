"""The child-script runner starts the shipped script with the lane's request."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from unittest import mock

from src.shared.runtime_bootstrap import SHIPPED_RUNNER_SCRIPT, resolve_runtime_bootstrap_root
from src.ship.packaged_smoke import runtime_pins
from src.ship.packaged_smoke.runtime_pins_child import parse_child_json, run_child_script
from src.ship.packaged_smoke.runtime_pins_request import PROBE_SCRIPT_NAME, crawl_payload
from tests.helpers.temp_paths import workspace_tmpdir


def test_crawl_payload_carries_the_browser_switch() -> None:
    payload = json.loads(crawl_payload("http://127.0.0.1:9/page", use_browser=True))

    assert payload["source"]["pages"] == ["http://127.0.0.1:9/page"]
    assert payload["runtime"]["use_browser"] is True
    assert payload["runtime"]["timeout_s"] == 25


def test_run_child_script_uses_the_child_script_mode_and_the_lane_timeout_floor() -> None:
    completed = subprocess.CompletedProcess(
        args=[], returncode=0, stdout='{"ok": true}\n', stderr=""
    )
    with workspace_tmpdir("runtime-pins-child") as tmp:
        exe_path = Path(tmp) / "Baluffo.exe"
        runtime_root = Path(tmp) / "ship" / "app" / "runtime-bootstrap"
        with mock.patch(
            "src.ship.packaged_smoke.runtime_pins_child.subprocess.run",
            return_value=completed,
        ) as run:
            result = run_child_script(
                exe_path,
                runtime_root,
                PROBE_SCRIPT_NAME,
                stdin_payload="{}",
                script_args=("--flag",),
                timeout_s=1.0,
            )

    assert run.call_args.args[0] == [
        str(exe_path),
        "__child_script__",
        "--root",
        str(runtime_root),
        "--script",
        PROBE_SCRIPT_NAME,
        "--",
        "--flag",
    ]
    assert run.call_args.kwargs["cwd"] == runtime_root
    assert run.call_args.kwargs["timeout"] == 5.0
    assert result == {
        "exitCode": 0,
        "stdout": '{"ok": true}\n',
        "stderr": "",
        "timedOut": False,
    }


def test_run_child_script_hides_the_requested_modules_from_the_child() -> None:
    completed = subprocess.CompletedProcess(
        args=[], returncode=0, stdout='{"ok": false}\n', stderr=""
    )
    with workspace_tmpdir("runtime-pins-child") as tmp:
        with mock.patch(
            "src.ship.packaged_smoke.runtime_pins_child.subprocess.run",
            return_value=completed,
        ) as run:
            run_child_script(
                Path(tmp) / "Baluffo.exe",
                Path(tmp) / "runtime",
                PROBE_SCRIPT_NAME,
                stdin_payload="{}",
                hide_modules=("scrapy_playwright",),
                timeout_s=5.0,
            )

    command = run.call_args.args[0]
    assert f"--hide-modules={'scrapy_playwright'}" in command
    assert command.index("--") == len(command) - 1
    assert "env" not in run.call_args.kwargs


def test_run_child_script_hands_no_hide_switch_to_a_normal_child() -> None:
    completed = subprocess.CompletedProcess(
        args=[], returncode=0, stdout='{"ok": true}\n', stderr=""
    )
    with workspace_tmpdir("runtime-pins-child") as tmp:
        with mock.patch(
            "src.ship.packaged_smoke.runtime_pins_child.subprocess.run",
            return_value=completed,
        ) as run:
            run_child_script(
                Path(tmp) / "Baluffo.exe",
                Path(tmp) / "runtime",
                PROBE_SCRIPT_NAME,
                stdin_payload="{}",
                timeout_s=5.0,
            )

    command = run.call_args.args[0]
    assert not any(argument.startswith("--hide-modules") for argument in command)
    assert command[-1] == "--"


def test_run_child_script_reports_a_timeout() -> None:
    expired = subprocess.TimeoutExpired(cmd=[], timeout=5.0, output="late", stderr="stuck")
    with workspace_tmpdir("runtime-pins-child") as tmp:
        with mock.patch(
            "src.ship.packaged_smoke.runtime_pins_child.subprocess.run",
            side_effect=expired,
        ):
            result = run_child_script(
                Path(tmp) / "Baluffo.exe",
                Path(tmp) / "runtime",
                PROBE_SCRIPT_NAME,
                stdin_payload="{}",
                timeout_s=5.0,
            )

    assert result == {"exitCode": None, "stdout": "late", "stderr": "stuck", "timedOut": True}


def test_run_child_script_reports_a_missing_executable() -> None:
    with workspace_tmpdir("runtime-pins-child") as tmp:
        with mock.patch(
            "src.ship.packaged_smoke.runtime_pins_child.subprocess.run",
            side_effect=OSError("no exe"),
        ):
            result = run_child_script(
                Path(tmp) / "Baluffo.exe",
                Path(tmp) / "runtime",
                PROBE_SCRIPT_NAME,
                stdin_payload="{}",
                timeout_s=5.0,
            )

    assert result == {"exitCode": None, "stdout": "", "stderr": "no exe", "timedOut": False}


def test_parse_child_json_reads_the_last_json_line() -> None:
    assert parse_child_json('noise\n{"first": 1}\n{"second": 2}\n') == {"second": 2}
    assert parse_child_json("no json here") is None


def test_the_lane_reads_the_shared_runtime_bootstrap_model() -> None:
    assert runtime_pins.SHIPPED_RUNNER_SCRIPT is SHIPPED_RUNNER_SCRIPT
    assert runtime_pins.resolve_runtime_bootstrap_root is resolve_runtime_bootstrap_root
