"""The request the packaged runtime-pins lane feeds its child scripts.

The lane drives the packaged executable's own child-script mode, so the shipped
probe script and the fetch payload must match what the bundle ships. This leaf
owns that request; the subprocess runner in ``runtime_pins_child`` only starts a
script with it and parses the output.
"""

from __future__ import annotations

import json

PROBE_SCRIPT_NAME = "ship/runtime_pins_probe.py"


def crawl_payload(page_url: str, *, use_browser: bool) -> str:
    """Build the stdin payload the shipped Scrapy runner crawls with."""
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
