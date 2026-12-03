#!/usr/bin/env python3
"""Report the packaged bundle's runtime pins and render a page with Chromium.

The packaged first-run smoke runs this file through Baluffo.exe's child-script
mode, so its report proves the Scrapy and Playwright versions the bundle carries
and that the bundled browser executes a page's JavaScript rather than only
downloading it. The probe waits for the page's ``/js-proof`` response before
it closes the browser, so a slow machine cannot race a fire-and-forget fetch
and report a healthy bundle as broken, and it records the response status so a
rendered page whose proof endpoint failed reads differently from a page that
never ran its JavaScript. It is a diagnostic entry point, not part of the
desktop app's runtime path.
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
        "jsProofStatus": 0,
        "jsProofUrl": "",
        "scrapyVersion": version("scrapy"),
        "playwrightVersion": version("playwright"),
    }
    js_proof_status = 0
    try:
        with sync_playwright() as playwright:
            report["chromiumExecutable"] = playwright.chromium.executable_path
            browser = playwright.chromium.launch(headless=True)
            try:
                page = browser.new_page()
                try:
                    with page.expect_response(
                        lambda response: JS_PROOF_PATH in response.url,
                        timeout=PROBE_TIMEOUT_MS,
                    ) as js_proof:
                        page.goto(page_url, wait_until="load", timeout=PROBE_TIMEOUT_MS)
                    js_proof_status = int(js_proof.value.status)
                    report["jsProofRequested"] = True
                    report["jsProofUrl"] = js_proof.value.url
                    report["jsProofStatus"] = js_proof_status
                finally:
                    # The rendering evidence stays in the report even when the
                    # proof request timed out, so a broken bundle reads as
                    # "the page's JavaScript never ran" instead of a missing
                    # browser identity.
                    try:
                        report["pageTitle"] = page.title()
                        report["userAgent"] = page.evaluate("navigator.userAgent")
                    except PlaywrightError:
                        pass
            finally:
                browser.close()
        report["ok"] = js_proof_status == 200
        if js_proof_status != 200:
            report["error"] = f"the page's /js-proof response was {js_proof_status} instead of 200"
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
