"""Runtime pins lane tests for the packaged first-run smoke."""

from __future__ import annotations

import argparse
import urllib.request
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from src.shared.runtime_bootstrap import resolve_runtime_bootstrap_root
from src.ship.packaged_smoke import orchestrator as smoke_orchestrator
from src.ship.packaged_smoke.runtime_pins import (
    PLAYWRIGHT_PIN,
    PLAYWRIGHT_STAT_KEYS,
    SCRAPY_PIN,
    evaluate_runtime_pins,
)
from src.ship.packaged_smoke.runtime_pins_server import (
    JS_PROOF_PATH,
    PROOF_PAGE_PATH,
    ROBOTS_PATH,
    start_proof_server,
    stop_proof_server,
)
from tests.helpers.temp_paths import workspace_tmpdir


def _crawl(
    *,
    scrapy_version: str = SCRAPY_PIN,
    ok: bool = True,
    fetched_count: int = 2,
    playwright_stats: dict[str, int] | None = None,
) -> dict[str, Any]:
    stats: dict[str, Any] = {
        "scrapy_version": scrapy_version,
        "browser_requested": False,
        "browser_enabled": False,
        "playwright": (
            dict.fromkeys(PLAYWRIGHT_STAT_KEYS, 0) if playwright_stats is None else playwright_stats
        ),
    }
    return {
        "ok": ok,
        "details": [
            {
                "adapter": "scrapy_static",
                "status": "ok" if ok else "error",
                "fetchedCount": fetched_count,
            }
        ],
        "partialErrors": [] if ok else ["crawl exploded"],
        "stats": stats,
    }


def _browser_crawl(*, requested: bool = True, enabled: bool = True) -> dict[str, Any]:
    crawl = _crawl()
    crawl["stats"]["browser_requested"] = requested
    crawl["stats"]["browser_enabled"] = enabled
    return crawl


def _probe(
    *,
    playwright_version: str = PLAYWRIGHT_PIN,
    ok: bool = True,
    js_proof_requested: bool = True,
    js_proof_status: int = 200,
    user_agent: str = "Mozilla/5.0 HeadlessChrome/159.0.8154.6 Safari/537.36",
    chromium_executable: str = "C:/bundle/chromium-1255/chrome.exe",
) -> dict[str, Any]:
    return {
        "ok": ok,
        "jsProofRequested": js_proof_requested,
        "jsProofStatus": js_proof_status,
        "scrapyVersion": SCRAPY_PIN,
        "playwrightVersion": playwright_version,
        "chromiumExecutable": chromium_executable,
        "pageTitle": "Runtime Pins Proof",
        "userAgent": user_agent,
        "error": "" if ok else "probe exploded",
    }


def _evaluate(**overrides: Any) -> dict[str, Any]:
    inputs: dict[str, Any] = {
        "crawl": _crawl(),
        "browser_crawl": _browser_crawl(),
        "probe": _probe(),
        "plain_requests": [PROOF_PAGE_PATH, ROBOTS_PATH],
        "browser_requests": [PROOF_PAGE_PATH],
        "probe_requests": [PROOF_PAGE_PATH, JS_PROOF_PATH],
    }
    inputs.update(overrides)
    return evaluate_runtime_pins(**inputs)


def test_evaluate_runtime_pins_passes_when_both_pins_and_javascript_prove_out() -> None:
    evaluated = _evaluate()
    assert evaluated["failures"] == []
    details = evaluated["details"]
    assert details["scrapyVersion"] == SCRAPY_PIN
    assert details["playwrightVersion"] == PLAYWRIGHT_PIN
    assert details["probeJsExecuted"] is True
    assert details["plainCrawlJsExecuted"] is False
    assert details["crawlRequestedPage"] is True
    assert set(details["crawlPlaywrightStats"]) == set(PLAYWRIGHT_STAT_KEYS)


def test_evaluate_runtime_pins_fails_on_a_different_scrapy_pin() -> None:
    evaluated = _evaluate(crawl=_crawl(scrapy_version="2.19.0"))
    assert any("2.19.0" in failure and SCRAPY_PIN in failure for failure in evaluated["failures"])


def test_evaluate_runtime_pins_fails_on_a_different_playwright_pin() -> None:
    evaluated = _evaluate(probe=_probe(playwright_version="1.60.0"))
    assert any(
        PLAYWRIGHT_PIN in failure and "1.60.0" in failure for failure in evaluated["failures"]
    )


def test_evaluate_runtime_pins_fails_when_the_page_javascript_never_runs() -> None:
    evaluated = _evaluate(probe_requests=[PROOF_PAGE_PATH])
    assert any("JavaScript" in failure for failure in evaluated["failures"])


def test_evaluate_runtime_pins_fails_when_the_probe_never_reports() -> None:
    evaluated = _evaluate(probe=None)
    assert any("Playwright probe" in failure for failure in evaluated["failures"])


def test_evaluate_runtime_pins_fails_when_the_crawl_dropped_playwright_counters() -> None:
    crawl = _crawl()
    del crawl["stats"]["playwright"]
    evaluated = _evaluate(crawl=crawl)
    assert any("playwright counters" in failure for failure in evaluated["failures"])


def test_evaluate_runtime_pins_fails_when_the_browser_crawl_fetched_nothing() -> None:
    browser_crawl = _browser_crawl()
    browser_crawl["details"][0]["fetchedCount"] = 0
    evaluated = _evaluate(browser_crawl=browser_crawl)
    assert any("browser crawl fetched nothing" in failure for failure in evaluated["failures"])


def test_evaluate_runtime_pins_fails_when_the_browser_crawl_dropped_its_counters() -> None:
    browser_crawl = _browser_crawl()
    del browser_crawl["stats"]["playwright"]
    evaluated = _evaluate(browser_crawl=browser_crawl)
    assert any(
        "browser crawl dropped its playwright counters" in failure
        for failure in evaluated["failures"]
    )


def test_evaluate_runtime_pins_fails_when_the_browser_crawl_failed() -> None:
    browser_crawl = _browser_crawl()
    browser_crawl["ok"] = False
    browser_crawl["partialErrors"] = ["browser exploded"]
    evaluated = _evaluate(browser_crawl=browser_crawl)
    assert any("browser crawl failed" in failure for failure in evaluated["failures"])
    assert evaluated["details"]["browserFallbackReason"] == "browser-crawl-failed"


def test_evaluate_runtime_pins_fails_when_the_probe_never_waited_on_javascript() -> None:
    evaluated = _evaluate(probe=_probe(js_proof_requested=False))
    assert any(
        "never saw the page request its JavaScript proof" in failure
        for failure in evaluated["failures"]
    )


def test_evaluate_runtime_pins_fails_when_the_javascript_proof_response_failed() -> None:
    evaluated = _evaluate(probe=_probe(js_proof_status=500))
    assert any("/js-proof response was 500" in failure for failure in evaluated["failures"])


def test_evaluate_runtime_pins_blames_no_response_that_never_happened() -> None:
    evaluated = _evaluate(probe=_probe(js_proof_requested=False, js_proof_status=0))
    assert not any("response was" in failure for failure in evaluated["failures"])
    assert any(
        "never saw the page request its JavaScript proof" in failure
        for failure in evaluated["failures"]
    )


def test_evaluate_runtime_pins_keeps_the_probe_error() -> None:
    evaluated = _evaluate(probe=_probe(ok=False))
    assert any("probe exploded" in failure for failure in evaluated["failures"])


def test_evaluate_runtime_pins_fails_when_the_crawl_fetched_nothing() -> None:
    evaluated = _evaluate(crawl=_crawl(fetched_count=0))
    assert any("fetched nothing" in failure for failure in evaluated["failures"])


def test_evaluate_runtime_pins_fails_when_the_crawl_never_requested_the_page() -> None:
    evaluated = _evaluate(plain_requests=[])
    assert any(
        "never saw the shipped Scrapy runner" in failure for failure in evaluated["failures"]
    )


def test_evaluate_runtime_pins_fails_when_the_browser_is_not_chromium() -> None:
    evaluated = _evaluate(probe=_probe(user_agent="Mozilla/5.0 Firefox/141.0"))
    assert any("headless Chromium" in failure for failure in evaluated["failures"])


def test_evaluate_runtime_pins_records_the_browser_crawl_fallback_without_failing() -> None:
    evaluated = _evaluate(browser_requests=[PROOF_PAGE_PATH])
    assert evaluated["failures"] == []
    assert evaluated["details"]["browserCrawlJsExecuted"] is False
    assert evaluated["details"]["browserFallbackReason"] == (
        "handler-configured-but-page-not-rendered"
    )


def test_evaluate_runtime_pins_names_why_the_browser_never_ran() -> None:
    cases = (
        (_browser_crawl(requested=False, enabled=False), "never-requested"),
        (_browser_crawl(requested=True, enabled=False), "browser-handler-not-configured"),
    )
    for browser_crawl, expected in cases:
        evaluated = _evaluate(browser_crawl=browser_crawl)
        assert evaluated["failures"] == []
        assert evaluated["details"]["browserFallbackReason"] == expected
    rendered = _evaluate(browser_requests=[PROOF_PAGE_PATH, JS_PROOF_PATH])
    assert rendered["details"]["browserFallbackReason"] == "rendered"


def test_evaluate_runtime_pins_fails_when_the_browser_crawl_dropped_its_request_flags() -> None:
    browser_crawl = _browser_crawl()
    del browser_crawl["stats"]["browser_requested"]
    evaluated = _evaluate(browser_crawl=browser_crawl)
    assert any("browser_requested" in failure for failure in evaluated["failures"])
    assert evaluated["details"]["browserFallbackReason"] == "browser-report-incomplete"


def test_evaluate_runtime_pins_fails_when_the_browser_crawl_never_reports() -> None:
    evaluated = _evaluate(browser_crawl=None)
    assert any("browser crawl" in failure for failure in evaluated["failures"])
    assert evaluated["details"]["browserFallbackReason"] == "browser-crawl-missing"


def test_evaluate_runtime_pins_fails_when_the_browser_crawl_never_requested_the_page() -> None:
    evaluated = _evaluate(browser_requests=[])
    assert any("never saw the browser crawl" in failure for failure in evaluated["failures"])


def test_proof_server_serves_the_job_posting_page_and_records_the_js_proof() -> None:
    server, thread, requests = start_proof_server()
    try:
        base_url = f"http://127.0.0.1:{int(server.server_address[1])}"
        with urllib.request.urlopen(base_url + PROOF_PAGE_PATH, timeout=5) as response:
            body = response.read().decode("utf-8")
        assert '"@type": "JobPosting"' in body
        assert "fetch('/js-proof')" in body
        with urllib.request.urlopen(base_url + JS_PROOF_PATH, timeout=5) as response:
            assert response.read().decode("utf-8") == "js-executed"
        with urllib.request.urlopen(base_url + ROBOTS_PATH, timeout=5) as response:
            assert "Allow: /" in response.read().decode("utf-8")
    finally:
        stop_proof_server(server, thread)
    assert PROOF_PAGE_PATH in requests
    assert JS_PROOF_PATH in requests
    assert ROBOTS_PATH in requests


def test_resolve_runtime_bootstrap_root_runs_the_tree_the_app_runs() -> None:
    with workspace_tmpdir("runtime-pins") as tmp:
        exe_path = tmp / "Baluffo.exe"
        exe_path.write_bytes(b"")
        app_root = tmp / "ship" / "app"
        mirror_runner = app_root / "runtime-bootstrap" / "src" / "scrapers" / "runner.py"
        mirror_runner.parent.mkdir(parents=True)
        mirror_runner.write_text("mirror", encoding="utf-8")
        # The mirror is a repair source for required files, not a tree to run.
        assert resolve_runtime_bootstrap_root(exe_path) is None

        version_root = app_root / "versions" / "0.3.071"
        version_runner = version_root / "src" / "scrapers" / "runner.py"
        version_runner.parent.mkdir(parents=True)
        version_runner.write_text("", encoding="utf-8")
        assert resolve_runtime_bootstrap_root(exe_path) == version_root

        # The pointer wins over a newer tree, so the lane proves what the app spawns.
        current_root = app_root / "versions" / "0.3.072"
        current_runner = current_root / "src" / "scrapers" / "runner.py"
        current_runner.parent.mkdir(parents=True)
        current_runner.write_text("", encoding="utf-8")
        (app_root / "current.txt").write_text("0.3.072\n", encoding="utf-8")
        assert resolve_runtime_bootstrap_root(exe_path) == current_root

        # A pointer that names no runner falls back to the newest shipped tree.
        current_runner.unlink()
        assert resolve_runtime_bootstrap_root(exe_path) == version_root

        # Lexicographic order would pick 0.9.071; the shipped comparator picks 0.10.071.
        minor9_root = app_root / "versions" / "0.9.071"
        minor9_runner = minor9_root / "src" / "scrapers" / "runner.py"
        minor9_runner.parent.mkdir(parents=True)
        minor9_runner.write_text("", encoding="utf-8")
        assert resolve_runtime_bootstrap_root(exe_path) == minor9_root

        minor10_root = app_root / "versions" / "0.10.071"
        minor10_runner = minor10_root / "src" / "scrapers" / "runner.py"
        minor10_runner.parent.mkdir(parents=True)
        minor10_runner.write_text("", encoding="utf-8")
        assert resolve_runtime_bootstrap_root(exe_path) == minor10_root

        for runner in (version_runner, minor9_runner, minor10_runner):
            runner.unlink()
        assert resolve_runtime_bootstrap_root(exe_path) is None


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
