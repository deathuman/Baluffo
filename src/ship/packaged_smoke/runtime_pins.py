"""Runtime proof of the packaged bundle's Scrapy and Playwright pins.

The first-run lane exercises the desktop app, so its pass says nothing about the
crawler libraries the bundle carries. This leaf proves the pins inside the
packaged executable itself: the app's child-script mode runs the shipped Scrapy
runner against a local page, and the shipped probe launches the bundled Chromium
to render the same page. Either proof missing fails the lane, so a bundle whose
crawler or browser is broken cannot pass a release on the desktop app alone.
"""

from __future__ import annotations

import json
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

SCRAPY_PIN = "2.20.0"
PLAYWRIGHT_PIN = "1.65.3"
SHIPPED_RUNNER_SCRIPT = "scrapers/runner.py"
RUNTIME_BOOTSTRAP_PARTS = ("ship", "app", "runtime-bootstrap")
PROBE_SCRIPT_NAME = "ship/runtime_pins_probe.py"
PROOF_PAGE_PATH = "/jobs"
JS_PROOF_PATH = "/js-proof"
ROBOTS_PATH = "/robots.txt"
# The lane keeps its own list instead of importing the runner's: a counter the
# runner stopped emitting must fail the lane, not shrink the list it checks.
PLAYWRIGHT_STAT_KEYS = (
    "browser_count",
    "context_count",
    "download_count",
    "page_count",
    "request_count",
    "response_count",
)
PROOF_PAGE = """<!doctype html>
<html lang="en"><head><meta charset="utf-8"><title>Runtime Pins Proof</title>
<script type="application/ld+json">
{"@context": "https://schema.org", "@type": "JobPosting",
 "title": "Runtime Pins Animator", "datePosted": "2026-12-01",
 "employmentType": "FULL_TIME",
 "hiringOrganization": {"@type": "Organization", "name": "Runtime Pins Studio"},
 "jobLocation": {"@type": "Place", "address": {"@type": "PostalAddress",
   "addressLocality": "Remote", "addressCountry": "Remote"}},
 "url": "/jobs", "description": "Runtime pins proof job."}
</script>
<script>fetch('/js-proof').catch(function () {});</script>
</head><body><h1>Runtime Pins Proof</h1></body></html>
"""


def _respond(
    handler: BaseHTTPRequestHandler,
    status: int,
    content_type: str,
    body: str,
) -> None:
    payload = body.encode("utf-8")
    handler.send_response(status)
    handler.send_header("Content-Type", content_type)
    handler.send_header("Content-Length", str(len(payload)))
    handler.end_headers()
    handler.wfile.write(payload)


def _proof_handler(request_log: list[str]) -> type[BaseHTTPRequestHandler]:
    class _ProofHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            request_log.append(self.path)
            if self.path == ROBOTS_PATH:
                _respond(self, 200, "text/plain", "User-agent: *\nAllow: /\n")
            elif self.path == PROOF_PAGE_PATH:
                _respond(self, 200, "text/html; charset=utf-8", PROOF_PAGE)
            elif self.path == JS_PROOF_PATH:
                # Only a browser runs the page's fetch, so a hit here proves the
                # page was rendered rather than downloaded.
                _respond(self, 200, "text/plain", "js-executed")
            else:
                _respond(self, 404, "text/plain", "not found")

        def log_message(self, _format: str, *args: Any) -> None:
            return

    return _ProofHandler


def _start_proof_server() -> tuple[ThreadingHTTPServer, threading.Thread, list[str]]:
    requests: list[str] = []
    server = ThreadingHTTPServer(("127.0.0.1", 0), _proof_handler(requests))
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, name="runtime-pins-proof")
    thread.daemon = True
    thread.start()
    return server, thread, requests


def _stop_proof_server(server: ThreadingHTTPServer, thread: threading.Thread) -> None:
    server.shutdown()
    server.server_close()
    thread.join(timeout=5.0)


def _crawl_payload(page_url: str, *, use_browser: bool) -> str:
    return json.dumps(
        {
            "source": {
                "name": "Runtime Pins Proof",
                "studio": "Runtime Pins Studio",
                "pages": [page_url],
                "nlPriority": False,
            },
            "runtime": {
                "timeout_s": 25,
                "retries": 0,
                "backoff_s": 0,
                "download_delay": 0,
                "use_browser": use_browser,
            },
        }
    )


def _run_child_script(
    exe_path: Path,
    runtime_root: Path,
    script_name: str,
    *,
    stdin_payload: str,
    script_args: tuple[str, ...] = (),
    timeout_s: float,
) -> dict[str, Any]:
    command = [
        str(exe_path),
        "__child_script__",
        "--root",
        str(runtime_root),
        "--script",
        script_name,
        "--",
        *script_args,
    ]
    try:
        completed = subprocess.run(
            command,
            cwd=runtime_root,
            input=stdin_payload,
            timeout=max(5.0, float(timeout_s)),
            check=False,
            capture_output=True,
            text=True,
        )
    except subprocess.TimeoutExpired as exc:
        return {
            "exitCode": None,
            "stdout": str(exc.stdout or ""),
            "stderr": str(exc.stderr or ""),
            "timedOut": True,
        }
    except (OSError, subprocess.SubprocessError) as exc:
        return {"exitCode": None, "stdout": "", "stderr": str(exc), "timedOut": False}
    return {
        "exitCode": int(completed.returncode),
        "stdout": str(completed.stdout or ""),
        "stderr": str(completed.stderr or ""),
        "timedOut": False,
    }


def _parse_child_json(stdout: str) -> dict[str, Any] | None:
    for line in reversed([line.strip() for line in stdout.splitlines() if line.strip()]):
        try:
            payload = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(payload, dict):
            return payload
    return None


def _resolve_runtime_bootstrap_root(exe_path: Path) -> Path | None:
    """Find the shipped runtime root the app's own child-script mode accepts."""
    exe_dir = Path(exe_path).expanduser().resolve().parent
    bootstrap_root = exe_dir.joinpath(*RUNTIME_BOOTSTRAP_PARTS)
    if (bootstrap_root / "src" / "scrapers" / "runner.py").is_file():
        return bootstrap_root
    versions_root = bootstrap_root.parent / "versions"
    if not versions_root.is_dir():
        return None
    candidates = sorted(
        path for path in versions_root.glob("*/src/scrapers/runner.py") if path.is_file()
    )
    if not candidates:
        return None
    return candidates[-1].parents[2]


def _first_detail(envelope: dict[str, Any] | None) -> dict[str, Any]:
    details = envelope.get("details") if isinstance(envelope, dict) else None
    if isinstance(details, list) and details and isinstance(details[0], dict):
        return dict(details[0])
    return {}


def _stats_block(envelope: dict[str, Any] | None) -> dict[str, Any]:
    stats = envelope.get("stats") if isinstance(envelope, dict) else None
    return dict(stats) if isinstance(stats, dict) else {}


def _playwright_counters(envelope: dict[str, Any] | None) -> dict[str, Any]:
    counters = _stats_block(envelope).get("playwright")
    return dict(counters) if isinstance(counters, dict) else {}


def _errors_text(envelope: dict[str, Any] | None) -> str:
    if not isinstance(envelope, dict):
        return "no error recorded"
    errors = envelope.get("partialErrors")
    if isinstance(errors, list) and errors:
        return "; ".join(str(error) for error in errors if str(error or "").strip())
    return "no error recorded"


def _probe_error_text(probe: dict[str, Any]) -> str:
    error = probe.get("error")
    return str(error or "").strip() or "no error recorded"


def _crawl_details(
    crawl: dict[str, Any] | None,
    plain_requests: list[str],
) -> dict[str, Any]:
    crawl_detail = _first_detail(crawl)
    crawl_stats = _stats_block(crawl)
    return {
        "crawlAdapter": str(crawl_detail.get("adapter") or ""),
        "crawlStatus": str(crawl_detail.get("status") or ""),
        "crawlFetchedCount": int(crawl_detail.get("fetchedCount") or 0),
        "scrapyVersion": str(crawl_stats.get("scrapy_version") or ""),
        "crawlPlaywrightStats": _playwright_counters(crawl),
        "plainCrawlJsExecuted": JS_PROOF_PATH in plain_requests,
        "crawlRequestedPage": PROOF_PAGE_PATH in plain_requests,
    }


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
        failures.append(f"the shipped Scrapy runner failed: {_errors_text(crawl)}")
    if details["crawlAdapter"] != "scrapy_static":
        failures.append(
            "the shipped Scrapy runner used adapter "
            f"{details['crawlAdapter'] or 'none'} instead of scrapy_static"
        )
    if details["crawlFetchedCount"] <= 0:
        failures.append("the shipped Scrapy runner fetched nothing, so the crawl proves no fetch")
    if not details["crawlRequestedPage"]:
        failures.append("the proof server never saw the shipped Scrapy runner request the page")
    if details["scrapyVersion"] != SCRAPY_PIN:
        failures.append(
            f"the packaged bundle runs Scrapy {details['scrapyVersion'] or 'unknown'}"
            f" instead of {SCRAPY_PIN}"
        )
    if set(details["crawlPlaywrightStats"]) != set(PLAYWRIGHT_STAT_KEYS):
        failures.append(
            "the Scrapy envelope dropped the playwright counters, so a silent "
            "browser fallback would look clean"
        )
    return details, failures


def _browser_fallback_reason(
    browser_crawl: dict[str, Any] | None,
    browser_stats: dict[str, Any],
    browser_js_executed: bool,
    failures: list[str],
) -> str:
    """Return why the browser path fell back, recording every gap it names.

    A browser request that never renders the page is a standing limit rather
    than a lane failure: the reason keeps the fallback visible, and a missing
    or incomplete browser report is named as itself instead of letting it
    read as "never requested".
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
        failures.append(f"the browser crawl failed: {_errors_text(browser_crawl)}")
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
    browser_stats = _stats_block(browser_crawl)
    failures: list[str] = []
    details: dict[str, Any] = {
        "browserCrawlRequestedPage": PROOF_PAGE_PATH in browser_requests,
        "browserCrawlStatus": str(_first_detail(browser_crawl).get("status") or ""),
        "browserCrawlPlaywrightStats": _playwright_counters(browser_crawl),
        "browserCrawlFetchedCount": int(_first_detail(browser_crawl).get("fetchedCount") or 0),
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
    if browser_crawl and not details["browserCrawlRequestedPage"]:
        failures.append("the proof server never saw the browser crawl request the page")
    if browser_crawl and details["browserCrawlFetchedCount"] <= 0:
        failures.append("the browser crawl fetched nothing, so it proves no browser fetch")
    if browser_crawl and "playwright" not in browser_stats:
        failures.append(
            "the browser crawl dropped its playwright counters, so a silent "
            "use_browser fallback would look clean"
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
        failures.append(f"the shipped Playwright probe failed: {_probe_error_text(probe_payload)}")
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
    probe: dict[str, Any] | None,
    plain_requests: list[str],
    browser_requests: list[str],
    probe_requests: list[str],
) -> dict[str, Any]:
    """Decide whether the packaged bundle's pins proved out at runtime."""
    crawl_details, crawl_failures = _evaluate_crawl(crawl, plain_requests)
    browser_details, browser_failures = _evaluate_browser_crawl(browser_crawl, browser_requests)
    probe_details, probe_failures = _evaluate_probe(probe, probe_requests)
    details = {**crawl_details, **browser_details, **probe_details}
    failures = crawl_failures + browser_failures + probe_failures
    return {"ok": not failures, "failures": failures, "details": details}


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
    server, thread, requests = _start_proof_server()
    try:
        base_url = f"http://127.0.0.1:{int(server.server_address[1])}"
        page_url = f"{base_url}{PROOF_PAGE_PATH}"
        runtime_root = _resolve_runtime_bootstrap_root(resolved_exe)
        details["runtimeBootstrapRoot"] = str(runtime_root or "")
        if runtime_root is None:
            failures.append(
                "the portable build ships no ship/app/runtime-bootstrap runner, so the "
                "package's pins cannot be proven"
            )
        else:
            plain_mark = len(requests)
            plain_run = _run_child_script(
                resolved_exe,
                runtime_root,
                SHIPPED_RUNNER_SCRIPT,
                stdin_payload=_crawl_payload(page_url, use_browser=False),
                timeout_s=timeout_s,
            )
            plain_requests = list(requests[plain_mark:])
            crawl = _parse_child_json(plain_run["stdout"])
            browser_mark = len(requests)
            browser_run = _run_child_script(
                resolved_exe,
                runtime_root,
                SHIPPED_RUNNER_SCRIPT,
                stdin_payload=_crawl_payload(page_url, use_browser=True),
                timeout_s=timeout_s,
            )
            browser_requests = list(requests[browser_mark:])
            browser_crawl = _parse_child_json(browser_run["stdout"])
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
                probe_mark = len(requests)
                probe_run = _run_child_script(
                    resolved_exe,
                    runtime_root,
                    PROBE_SCRIPT_NAME,
                    stdin_payload="",
                    script_args=(page_url,),
                    timeout_s=timeout_s,
                )
                probe_requests = list(requests[probe_mark:])
                probe = _parse_child_json(probe_run["stdout"])
            evaluated = evaluate_runtime_pins(
                crawl=crawl,
                browser_crawl=browser_crawl,
                probe=probe,
                plain_requests=plain_requests,
                browser_requests=browser_requests,
                probe_requests=probe_requests,
            )
            details.update(evaluated["details"])
            failures.extend(evaluated["failures"])
            for name, log_key, run in (
                ("plain-crawl", "plainCrawlLog", plain_run),
                ("browser-crawl", "browserCrawlLog", browser_run),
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
        _stop_proof_server(server, thread)
    return {
        "name": "Runtime Pins",
        "slug": "runtime-pins",
        "status": "passed" if not failures else "failed",
        "durationMs": int((time.monotonic() - started) * 1000),
        "error": "; ".join(failures),
        "details": details,
    }
