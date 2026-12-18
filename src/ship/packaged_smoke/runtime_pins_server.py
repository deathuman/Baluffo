"""Loopback proof server for the packaged runtime-pins lane.

The lane needs a page only a browser can execute and a record of what actually
reached it. This server serves a job page whose script fetches ``/js-proof`` and
logs every request path, so the crawler proof, the browser render and the
Playwright probe each leave a trace instead of being inferred from a child's
stdout.
"""

from __future__ import annotations

import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

PROOF_PAGE_PATH = "/jobs"
JS_PROOF_PATH = "/js-proof"
ROBOTS_PATH = "/robots.txt"
PROOF_PAGE = """<!doctype html>
<html lang="en"><head><meta charset="utf-8"><title>Runtime Pins Proof</title>
<script type="application/ld+json">
{"@context": "https://schema.org", "@type": "JobPosting",
 "title": "Runtime Pins Animator", "datePosted": "2026-12-01",
 "employmentType": "FULL_TIME",
 "hiringOrganization": {"@type": "Organization", "name": "Runtime Pins Studio"},
 "jobLocation": {"@type": "Place", "address": {"@type": "PostalAddress",
   "addressLocality": "Remote", "addressCountry": "Remote"}},
 "url": "/jobs/runtime-pins-animator", "description": "Runtime pins proof job."}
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


def start_proof_server() -> tuple[ThreadingHTTPServer, threading.Thread, list[str]]:
    requests: list[str] = []
    server = ThreadingHTTPServer(("127.0.0.1", 0), _proof_handler(requests))
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, name="runtime-pins-proof")
    thread.daemon = True
    thread.start()
    return server, thread, requests


def stop_proof_server(server: ThreadingHTTPServer, thread: threading.Thread) -> None:
    server.shutdown()
    server.server_close()
    thread.join(timeout=5.0)
