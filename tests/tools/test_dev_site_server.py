"""A dev live check must never read a module from before the edit."""

from __future__ import annotations

import os
import threading
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path
from typing import Any

from tests.helpers.temp_paths import workspace_tmpdir
from tools.dev_site_server import NoStoreStaticHandler


def _serve(directory: Path) -> ThreadingHTTPServer:
    root = str(directory)

    def handler(*args: Any, **kwargs: Any) -> NoStoreStaticHandler:
        return NoStoreStaticHandler(*args, directory=root, **kwargs)

    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def _fetch(
    server: ThreadingHTTPServer, path: str, *, headers: dict[str, str] | None = None
) -> tuple[int, dict[str, str], bytes]:
    request = urllib.request.Request(
        f"http://127.0.0.1:{int(server.server_port)}{path}", headers=headers or {}
    )
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return int(response.status), dict(response.headers.items()), response.read()
    except urllib.error.HTTPError as error:
        return int(error.code), dict(error.headers.items()), error.read()


def _write_module(path: Path, source: str) -> None:
    # Bytes, not text: Windows text mode would rewrite the newline and the
    # assertions below compare the exact served body.
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(source.encode("utf-8"))


def test_module_response_forbids_browser_caching() -> None:
    with workspace_tmpdir("dev-site-server-no-store") as tmp:
        root = Path(tmp)
        _write_module(root / "frontend" / "poll-pause.js", "export const version = 1;\n")
        server = _serve(root)
        try:
            status, headers, body = _fetch(server, "/frontend/poll-pause.js")
        finally:
            server.shutdown()
            server.server_close()

    assert status == 200
    assert body == b"export const version = 1;\n"
    assert "no-store" in headers["Cache-Control"]
    assert headers["Pragma"] == "no-cache"


def test_conditional_request_returns_the_current_bytes() -> None:
    with workspace_tmpdir("dev-site-server-conditional") as tmp:
        root = Path(tmp)
        module = root / "frontend" / "poll-pause.js"
        _write_module(module, "export const version = 1;\n")
        server = _serve(root)
        try:
            _, headers, _ = _fetch(server, "/frontend/poll-pause.js")
            served_mtime = module.stat().st_mtime
            _write_module(module, "export const version = 2;\n")
            # A rewrite or a checkout can keep the mtime, and the stock handler
            # would then answer 304 for bytes that no longer exist on disk.
            os.utime(module, (served_mtime, served_mtime))
            status, _, body = _fetch(
                server,
                "/frontend/poll-pause.js",
                headers={"If-Modified-Since": headers["Last-Modified"]},
            )
        finally:
            server.shutdown()
            server.server_close()

    assert status == 200
    assert body == b"export const version = 2;\n"
