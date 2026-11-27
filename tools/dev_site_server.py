#!/usr/bin/env python3
"""Serve the checkout to the dev supervisor without letting a browser cache it.

The dev supervisor used to serve the site with ``python -m http.server
--directory <repo root>``, which sends ``Last-Modified`` and nothing else. A
browser may then keep the module it already has and answer the page's request
itself, so a live check can measure the file from before the edit. That is how
a hidden-tab polling check read the pre-change ``health-loaders.js`` and looked
like a regression.

Every response here is ``no-store`` and a conditional request is answered with
the current bytes instead of a 304, so a page load reads the working tree. Like
``python -m http.server`` it listens on every interface, because a WSL-hosted
checkout is opened from a Windows browser that cannot reach a loopback-only
socket there. The container and desktop runtimes serve prebuilt assets through
``src/ship/runtime_launcher.py`` instead; this helper stays under ``tools/`` so
the fix never touches shipped container code or the release version gate that
guards it.

Usage:
    python tools/dev_site_server.py --port 8080 --directory .
"""

from __future__ import annotations

import argparse
import io
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, BinaryIO


class NoStoreStaticHandler(SimpleHTTPRequestHandler):
    """Static files that always come from disk instead of the browser cache."""

    def send_head(self) -> io.BytesIO | BinaryIO | None:
        # ``SimpleHTTPRequestHandler`` honours ``If-Modified-Since`` with a 304
        # and no body, and mtime can survive a rewrite or a checkout. A live
        # check needs the current bytes, so the condition is dropped.
        if "If-Modified-Since" in self.headers:
            del self.headers["If-Modified-Since"]
        return super().send_head()

    def end_headers(self) -> None:
        self.send_header("Cache-Control", "no-store, no-cache, must-revalidate, max-age=0")
        self.send_header("Pragma", "no-cache")
        self.send_header("Expires", "0")
        super().end_headers()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--directory", default=".")
    args = parser.parse_args(argv)
    directory = str(Path(args.directory).resolve())

    def handler(*handler_args: Any, **handler_kwargs: Any) -> NoStoreStaticHandler:
        return NoStoreStaticHandler(*handler_args, directory=directory, **handler_kwargs)

    server = ThreadingHTTPServer(("", int(args.port)), handler)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        return 0
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
