"""Decision and orchestration for the packaged runtime-pins lane.

The first-run lane exercises the desktop app, so its pass says nothing about the
crawler libraries the bundle carries. This module decides whether both proofs
held inside the packaged executable: the shipped Scrapy runner fetched a local
page without the browser, the shipped Playwright probe launched the bundled
Chromium to render it, and a browser request with ``scrapy_playwright`` hidden
was refused instead of served over plain HTTP. Either proof missing fails the
lane, so a bundle whose crawler or browser is broken cannot pass a release on the
desktop app alone. The loopback proof server lives in ``runtime_pins_server``,
the executable's child-script runner in ``runtime_pins_child``, the request it
runs in ``runtime_pins_request`` and the refusal arm in ``runtime_pins_refusal``.
"""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any

from src.shared.runtime_bootstrap import SHIPPED_RUNNER_SCRIPT, resolve_runtime_bootstrap_root

from .common import (
    errors_text,
    first_detail,
    playwright_counters,
    probe_error_text,
    stats_block,
)
from .runtime_pins_child import parse_child_json, run_child_script
from .runtime_pins_refusal import SHIPPED_BROWSER_MODULE, evaluate_browser_unavailable
from .runtime_pins_request import PROBE_SCRIPT_NAME, crawl_payload
from .runtime_pins_server import (
    JS_PROOF_PATH,
    PROOF_PAGE_PATH,
    start_proof_server,
    stop_proof_server,
)

SCRAPY_PIN = "2.20.0"
PLAYWRIGHT_PIN = "1.65.3"


def _crawl_details(
    crawl: dict[str, Any] | None,
    plain_requests: list[str],
) -> dict[str, Any]:
    crawl_detail = first_detail(crawl)
    crawl_stats = stats_block(crawl)
    return {
        "crawlAdapter": str(crawl_detail.get("adapter") or ""),
        "crawlStatus": str(crawl_detail.get("status") or ""),
        "crawlFetchedCount": int(crawl_detail.get("fetchedCount") or 0),
        "scrapyVersion": str(crawl_stats.get("scrapy_version") or ""),
        "crawlPlaywrightStats": playwright_counters(crawl),
        "plainCrawlBrowserRequested": bool(crawl_stats.get("browser_requested")),
        "plainCrawlBrowserEnabled": bool(crawl_stats.get("browser_enabled")),
        "plainCrawlJsExecuted": JS_PROOF_PATH in plain_requests,
        "crawlRequestedPage": PROOF_PAGE_PATH in plain_requests,
    }


def _fetch_proof_failures(
    *,
    surface: str,
    fetch_proof: str,
    fetched_count: int,
    requested_page: bool,
) -> list[str]:
    """Name each way a crawl failed to prove a real fetch."""
    failures: list[str] = []
    if fetched_count <= 0:
        failures.append(f"the {surface} fetched nothing, so {fetch_proof}")
    if not requested_page:
        failures.append(f"the proof server never saw the {surface} request the page")
    return failures


def _evaluate_crawl(
    crawl: dict[str, Any] | None,
    plain_requests: list[str],
) -> tuple[dict[str, Any], list[str]]:
    """Check that the plain crawl ran Scrapy 2.20.0 and fetched the page."""
    details = _crawl_details(crawl, plain_requests)
    failures: list[str] = []
    if not crawl:
        failures.append("the shipped Scrapy runner returned no JSON envelope")
        return details, failures
    if not crawl.get("ok"):
        failures.append(f"the shipped Scrapy runner failed: {errors_text(crawl)}")
    if details["crawlAdapter"] != "scrapy_static":
        failures.append(
            "the shipped Scrapy runner used adapter "
            f"{details['crawlAdapter'] or 'none'} instead of scrapy_static"
        )
    if details["plainCrawlBrowserRequested"] or details["plainCrawlBrowserEnabled"]:
        failures.append(
            "the plain crawl requested or enabled the browser, so a static source "
            "was served by Playwright instead of the plain loader"
        )
    if details["plainCrawlJsExecuted"]:
        failures.append("the plain crawl executed the page's JavaScript, so it used the browser")
    if any(int(value or 0) > 0 for value in details["crawlPlaywrightStats"].values()):
        failures.append("the plain crawl reported Playwright counters, so it used the browser")
    failures.extend(
        _fetch_proof_failures(
            surface="shipped Scrapy runner",
            fetch_proof="the crawl proves no fetch",
            fetched_count=details["crawlFetchedCount"],
            requested_page=details["crawlRequestedPage"],
        )
    )
    if details["scrapyVersion"] != SCRAPY_PIN:
        failures.append(
            f"the packaged bundle runs Scrapy {details['scrapyVersion'] or 'unknown'}"
            f" instead of {SCRAPY_PIN}"
        )
    return details, failures


def _browser_fallback_reason(
    browser_crawl: dict[str, Any] | None,
    browser_stats: dict[str, Any],
    browser_js_executed: bool,
    failures: list[str],
) -> str:
    """Return why the browser path fell back, recording every gap it names.

    The reason keeps the fallback visible for a crawl that failed or never
    asked for the browser, and a missing or incomplete browser report is named
    as itself instead of letting it read as "never requested". A requested
    crawl whose page never rendered fails in ``_evaluate_browser_crawl``
    instead of passing on this reason alone.
    """
    if not browser_crawl:
        failures.append("the browser crawl returned no JSON envelope")
        return "browser-crawl-missing"
    if "browser_requested" not in browser_stats or "browser_enabled" not in browser_stats:
        failures.append(
            "the Scrapy envelope dropped browser_requested/browser_enabled, so zeroed "
            "playwright counters cannot say why the browser never ran"
        )
        return "browser-report-incomplete"
    if not browser_crawl.get("ok"):
        failures.append(f"the browser crawl failed: {errors_text(browser_crawl)}")
        return "browser-crawl-failed"
    if not bool(browser_stats.get("browser_requested")):
        return "never-requested"
    if not bool(browser_stats.get("browser_enabled")):
        return "browser-handler-not-configured"
    if browser_js_executed:
        return "rendered"
    return "handler-configured-but-page-not-rendered"


def _evaluate_browser_crawl(
    browser_crawl: dict[str, Any] | None,
    browser_requests: list[str],
) -> tuple[dict[str, Any], list[str]]:
    """Check that the browser crawl reported whether its handler ran."""
    browser_stats = stats_block(browser_crawl)
    browser_counters = playwright_counters(browser_crawl)
    browser_pages = int(browser_counters.get("page_count") or 0)
    failures: list[str] = []
    details: dict[str, Any] = {
        "browserCrawlRequestedPage": PROOF_PAGE_PATH in browser_requests,
        "browserCrawlStatus": str(first_detail(browser_crawl).get("status") or ""),
        "browserCrawlPlaywrightStats": browser_counters,
        "browserCrawlPlaywrightPageCount": browser_pages,
        "browserCrawlFetchedCount": int(first_detail(browser_crawl).get("fetchedCount") or 0),
        "browserCrawlJsExecuted": JS_PROOF_PATH in browser_requests,
        "browserRequested": bool(browser_stats.get("browser_requested")),
        "browserEnabled": bool(browser_stats.get("browser_enabled")),
    }
    details["browserFallbackReason"] = _browser_fallback_reason(
        browser_crawl,
        browser_stats,
        bool(details["browserCrawlJsExecuted"]),
        failures,
    )
    # A browser-requested crawl must prove it rendered the page: with no
    # Playwright page it was served over plain HTTP, and a page that never runs
    # its JavaScript was not rendered either. Recording that as a fallback reason
    # alone let the lane pass a crawl that exercised the exact path the release
    # claim denies.
    if bool(browser_stats.get("browser_requested")):
        if browser_pages == 0:
            failures.append(
                "the browser crawl requested the browser but fetched the page over plain "
                "HTTP: Playwright created no page, so every browser counter stayed at zero"
            )
        elif not details["browserCrawlJsExecuted"]:
            failures.append(
                "the browser crawl created a Playwright page but the page never "
                "executed its JavaScript, so the rendered proof is missing"
            )
    if browser_crawl:
        failures.extend(
            _fetch_proof_failures(
                surface="browser crawl",
                fetch_proof="it proves no browser fetch",
                fetched_count=details["browserCrawlFetchedCount"],
                requested_page=details["browserCrawlRequestedPage"],
            )
        )
    return details, failures


def _evaluate_probe(
    probe: dict[str, Any] | None,
    probe_requests: list[str],
) -> tuple[dict[str, Any], list[str]]:
    """Check that the bundled Chromium ran Playwright 1.65.3 and the page's JS."""
    probe_payload = probe if isinstance(probe, dict) else {}
    details: dict[str, Any] = {
        "probeOk": bool(probe_payload.get("ok")),
        "probeScrapyVersion": str(probe_payload.get("scrapyVersion") or ""),
        "playwrightVersion": str(probe_payload.get("playwrightVersion") or ""),
        "chromiumExecutable": str(probe_payload.get("chromiumExecutable") or ""),
        "pageTitle": str(probe_payload.get("pageTitle") or ""),
        "userAgent": str(probe_payload.get("userAgent") or ""),
        "probeJsExecuted": JS_PROOF_PATH in probe_requests,
        "probeJsRequested": bool(probe_payload.get("jsProofRequested")),
        "probeJsStatus": int(probe_payload.get("jsProofStatus") or 0),
    }
    failures: list[str] = []
    if not probe_payload:
        failures.append("the shipped Playwright probe returned no JSON report")
        return details, failures
    if not probe_payload.get("ok"):
        failures.append(f"the shipped Playwright probe failed: {probe_error_text(probe_payload)}")
    if details["probeScrapyVersion"] != SCRAPY_PIN:
        failures.append(
            f"the packaged probe reads Scrapy {details['probeScrapyVersion'] or 'unknown'}"
            f" instead of {SCRAPY_PIN}"
        )
    if details["playwrightVersion"] != PLAYWRIGHT_PIN:
        failures.append(
            f"the packaged bundle runs Playwright {details['playwrightVersion'] or 'unknown'}"
            f" instead of {PLAYWRIGHT_PIN}"
        )
    if "HeadlessChrome" not in details["userAgent"]:
        failures.append(
            "the bundled browser reported "
            f"{details['userAgent'] or 'no user agent'} instead of a headless Chromium"
        )
    if not details["chromiumExecutable"]:
        failures.append("the bundled browser reported no executable path")
    if not details["probeJsRequested"]:
        failures.append("the packaged probe never saw the page request its JavaScript proof")
    if details["probeJsRequested"] and details["probeJsStatus"] != 200:
        failures.append(
            f"the page's /js-proof response was {details['probeJsStatus']} instead of 200"
        )
    if not details["probeJsExecuted"]:
        failures.append("the rendered page never executed its JavaScript")
    return details, failures


def evaluate_runtime_pins(
    *,
    crawl: dict[str, Any] | None,
    browser_crawl: dict[str, Any] | None,
    browser_unavailable: dict[str, Any] | None,
    probe: dict[str, Any] | None,
    plain_requests: list[str],
    browser_requests: list[str],
    refusal_requests: list[str],
    probe_requests: list[str],
) -> dict[str, Any]:
    """Decide whether the packaged bundle's pins proved out at runtime."""
    crawl_details, crawl_failures = _evaluate_crawl(crawl, plain_requests)
    browser_details, browser_failures = _evaluate_browser_crawl(browser_crawl, browser_requests)
    refusal_details, refusal_failures = evaluate_browser_unavailable(
        browser_unavailable, refusal_requests
    )
    probe_details, probe_failures = _evaluate_probe(probe, probe_requests)
    details = {**crawl_details, **browser_details, **refusal_details, **probe_details}
    failures = crawl_failures + browser_failures + refusal_failures + probe_failures
    return {"ok": not failures, "failures": failures, "details": details}


def _run_child_arm(
    requests: list[str],
    *,
    exe_path: Path,
    runtime_root: Path,
    script_name: str,
    stdin_payload: str,
    timeout_s: float,
    hide_modules: tuple[str, ...] = (),
    script_args: tuple[str, ...] = (),
) -> tuple[dict[str, Any], list[str]]:
    """Run one child and return its output with only its own requests.

    The child runs to completion before this returns, so clearing first gives
    each arm exactly the requests its own process made instead of a slice a
    late connection could land in the wrong arm's window.
    """
    requests.clear()
    run = run_child_script(
        exe_path,
        runtime_root,
        script_name,
        stdin_payload=stdin_payload,
        script_args=script_args,
        hide_modules=hide_modules,
        timeout_s=timeout_s,
    )
    return run, list(requests)


def run_runtime_pins_check(
    deps: Any,
    *,
    exe_path: Path,
    artifacts_dir: Path,
    timeout_s: float,
) -> dict[str, Any]:
    started = time.monotonic()
    artifacts_dir = Path(artifacts_dir).expanduser().resolve()
    artifacts_dir.mkdir(parents=True, exist_ok=True)
    resolved_exe = Path(exe_path).expanduser().resolve()
    details: dict[str, Any] = {}
    failures: list[str] = []
    server, thread, requests = start_proof_server()
    try:
        base_url = f"http://127.0.0.1:{int(server.server_address[1])}"
        page_url = f"{base_url}{PROOF_PAGE_PATH}"
        runtime_root = resolve_runtime_bootstrap_root(resolved_exe)
        details["runtimeBootstrapRoot"] = str(runtime_root or "")
        if runtime_root is None:
            failures.append(
                "the portable build ships no active version tree with a Scrapy runner, "
                "so the package's pins cannot be proven"
            )
        else:
            plain_run, plain_requests = _run_child_arm(
                requests,
                exe_path=resolved_exe,
                runtime_root=runtime_root,
                script_name=SHIPPED_RUNNER_SCRIPT,
                stdin_payload=crawl_payload(page_url, use_browser=False),
                timeout_s=timeout_s,
            )
            crawl = parse_child_json(plain_run["stdout"])
            browser_run, browser_requests = _run_child_arm(
                requests,
                exe_path=resolved_exe,
                runtime_root=runtime_root,
                script_name=SHIPPED_RUNNER_SCRIPT,
                stdin_payload=crawl_payload(page_url, use_browser=True),
                timeout_s=timeout_s,
            )
            browser_crawl = parse_child_json(browser_run["stdout"])
            refusal_run, refusal_requests = _run_child_arm(
                requests,
                exe_path=resolved_exe,
                runtime_root=runtime_root,
                script_name=SHIPPED_RUNNER_SCRIPT,
                stdin_payload=crawl_payload(page_url, use_browser=True),
                hide_modules=(SHIPPED_BROWSER_MODULE,),
                timeout_s=timeout_s,
            )
            browser_unavailable = parse_child_json(refusal_run["stdout"])
            probe_path = runtime_root / "src" / PROBE_SCRIPT_NAME
            probe_run: dict[str, Any] | None = None
            probe_requests: list[str] = []
            probe: dict[str, Any] | None = None
            if not probe_path.is_file():
                failures.append(
                    "the portable build ships no ship/runtime_pins_probe.py, so the "
                    "bundle's Playwright pin cannot be proven"
                )
            else:
                probe_run, probe_requests = _run_child_arm(
                    requests,
                    exe_path=resolved_exe,
                    runtime_root=runtime_root,
                    script_name=PROBE_SCRIPT_NAME,
                    stdin_payload="",
                    script_args=(page_url,),
                    timeout_s=timeout_s,
                )
                probe = parse_child_json(probe_run["stdout"])
            evaluated = evaluate_runtime_pins(
                crawl=crawl,
                browser_crawl=browser_crawl,
                browser_unavailable=browser_unavailable,
                probe=probe,
                plain_requests=plain_requests,
                browser_requests=browser_requests,
                refusal_requests=refusal_requests,
                probe_requests=probe_requests,
            )
            details.update(evaluated["details"])
            failures.extend(evaluated["failures"])
            for name, log_key, run in (
                ("plain-crawl", "plainCrawlLog", plain_run),
                ("browser-crawl", "browserCrawlLog", browser_run),
                ("browser-unavailable", "browserUnavailableLog", refusal_run),
                ("probe", "probeLog", probe_run),
            ):
                if run is None:
                    continue
                log_path = artifacts_dir / f"runtime-pins-{name}.log"
                deps.write_text(
                    log_path,
                    f"exitCode={run['exitCode']} timedOut={run['timedOut']}\n"
                    f"{run['stdout']}\n{run['stderr']}\n",
                )
                details[log_key] = str(log_path)
    except (OSError, RuntimeError, ValueError) as exc:
        failures.append(f"the runtime pins check could not run: {exc}")
    finally:
        stop_proof_server(server, thread)
    return {
        "name": "Runtime Pins",
        "slug": "runtime-pins",
        "status": "passed" if not failures else "failed",
        "durationMs": int((time.monotonic() - started) * 1000),
        "error": "; ".join(failures),
        "details": details,
    }
