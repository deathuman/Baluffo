#!/usr/bin/env python3
"""Report the packaged bundle's runtime pins and render a page with Chromium.

The packaged first-run smoke runs this file through Baluffo.exe's child-script
mode, so its report proves the Scrapy and Playwright versions the bundle carries
and that the bundled browser executes a page's JavaScript rather than only
downloading it. The probe waits for the page's ``/js-proof`` request before it
closes the browser, so a slow machine cannot race a fire-and-forget fetch and
report a healthy bundle as broken. It is a diagnostic entry point, not part of
the desktop app's runtime path.
"""

from __future__ import annotations

import json
import sys

JS_PROOF_PATH = "/js-proof"
PROBE_TIMEOUT_MS = 20_000


def _render(page_url: str) -> dict[str, object]:
    """Render the page and report the versions that rendered it."""
    from importlib.metadata import version

    from playwright.sync_api import Error as PlaywrightError
    from playwright.sync_api import sync_playwright

    report: dict[str, object] = {
        "ok": False,
        "error": "",
        "jsProofRequested": False,
        "jsProofUrl": "",
        "scrapyVersion": version("scrapy"),
        "playwrightVersion": version("playwright"),
    }
    try:
        with sync_playwright() as playwright:
            report["chromiumExecutable"] = playwright.chromium.executable_path
            browser = playwright.chromium.launch(headless=True)
            try:
                page = browser.new_page()
                with page.expect_request(
                    lambda request: JS_PROOF_PATH in request.url,
                    timeout=PROBE_TIMEOUT_MS,
                ) as js_proof:
                    page.goto(page_url, wait_until="load", timeout=PROBE_TIMEOUT_MS)
                report["jsProofRequested"] = True
                report["jsProofUrl"] = js_proof.value.url
                report["pageTitle"] = page.title()
                report["userAgent"] = page.evaluate("navigator.userAgent")
            finally:
                browser.close()
        report["ok"] = True
    except (OSError, RuntimeError, TimeoutError, ValueError, PlaywrightError) as exc:
        report["error"] = f"{type(exc).__name__}: {exc}"
    return report


def main(argv: list[str] | None = None) -> dict[str, object]:
    args = list(sys.argv[1:] if argv is None else argv)
    page_url = args[0] if args else ""
    try:
        report = _render(page_url)
    except (ImportError, OSError, RuntimeError, ValueError) as exc:
        report = {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
    print(json.dumps(report, sort_keys=True))
    return report


if __name__ == "__main__":
    main()
