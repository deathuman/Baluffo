"""run_runtime_pins_check drives four children and merges their verdicts."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from unittest import mock

from src.ship.packaged_smoke import runtime_pins
from src.ship.packaged_smoke.runtime_pins_server import JS_PROOF_PATH, PROOF_PAGE_PATH
from tests.helpers.temp_paths import workspace_tmpdir
from tests.test_packaged_smoke_runtime_pins import (
    _browser_crawl,
    _browser_unavailable,
    _crawl,
    _probe,
)


class _FakeServer:
    server_address = ("127.0.0.1", 1)


class _FakeDeps:
    def __init__(self) -> None:
        self.logged: list[str] = []

    def write_text(self, path: Path, text: str) -> None:
        self.logged.append(str(path))


def _run_check(tmp: Path, children: list[tuple[dict[str, Any], list[str]]]) -> dict[str, Any]:
    requests: list[str] = []
    payloads = iter(children)

    def run_child(*args: Any, **kwargs: Any) -> dict[str, Any]:
        payload, child_requests = next(payloads)
        requests.extend(child_requests)
        return {
            "exitCode": 0,
            "stdout": json.dumps(payload),
            "stderr": "",
            "timedOut": False,
        }

    runtime_root = tmp / "runtime"
    probe_path = runtime_root / "src" / runtime_pins.PROBE_SCRIPT_NAME
    probe_path.parent.mkdir(parents=True)
    probe_path.write_text("", encoding="utf-8")
    with (
        mock.patch.object(
            runtime_pins, "start_proof_server", return_value=(_FakeServer(), None, requests)
        ),
        mock.patch.object(runtime_pins, "stop_proof_server"),
        mock.patch.object(
            runtime_pins, "resolve_runtime_bootstrap_root", return_value=runtime_root
        ),
        mock.patch.object(runtime_pins, "run_child_script", side_effect=run_child),
    ):
        return runtime_pins.run_runtime_pins_check(
            _FakeDeps(),
            exe_path=tmp / "Baluffo.exe",
            artifacts_dir=tmp / "artifacts",
            timeout_s=5.0,
        )


def test_run_runtime_pins_check_passes_and_keeps_every_arm_on_its_own_requests() -> None:
    with workspace_tmpdir("runtime-pins-run") as tmp:
        result = _run_check(
            Path(tmp),
            [
                (_crawl(), [PROOF_PAGE_PATH, "/robots.txt"]),
                (_browser_crawl(), [PROOF_PAGE_PATH, JS_PROOF_PATH]),
                (_browser_unavailable(), []),
                (_probe(), [PROOF_PAGE_PATH, JS_PROOF_PATH]),
            ],
        )

    assert result["status"] == "passed"
    details = result["details"]
    assert details["browserUnavailableClassification"] == "browser_unavailable"
    assert details["browserUnavailableRequestedPage"] is False
    assert details["plainCrawlBrowserRequested"] is False
    assert details["browserFallbackReason"] == "rendered"


def test_run_runtime_pins_check_fails_when_the_refusal_is_missing() -> None:
    with workspace_tmpdir("runtime-pins-run") as tmp:
        result = _run_check(
            Path(tmp),
            [
                (_crawl(), [PROOF_PAGE_PATH, "/robots.txt"]),
                (_browser_crawl(), [PROOF_PAGE_PATH, JS_PROOF_PATH]),
                (_browser_unavailable(classification="blocked_or_challenge"), []),
                (_probe(), [PROOF_PAGE_PATH, JS_PROOF_PATH]),
            ],
        )

    assert result["status"] == "failed"
    assert "instead of browser_unavailable" in result["error"]
