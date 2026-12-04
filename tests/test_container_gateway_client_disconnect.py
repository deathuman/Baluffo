"""The gateway's request loop when the client that asked is already gone.

A proxied 504 is the last write of a slow route, so the tab that asked for it
is often closed by the time it lands. The bridge and the desktop site swallow
that write; these tests pin that the gateway does too, and that an unexpected
write failure still reaches socketserver instead of hiding a real bug.
"""

from __future__ import annotations

import contextlib
import errno
import io
import socket
import struct
import sys
import threading
import time
from typing import Any, cast

import pytest

from src.container_gateway import _GatewayHandler, _GatewayHttpServer

# One owner for the loopback host: the bind and the client dial must agree.
_GATEWAY_HOST = "127.0.0.1"

# HTTP/1.0 already leaves `close_connection` set after parsing, which would make
# the guard's own close invisible to the assertion. A keep-alive request pins
# that the guard is what closes the connection.
_KEEP_ALIVE_REQUEST = (
    b"GET /ops/task-state?view=summary HTTP/1.1\r\nHost: gateway\r\nConnection: keep-alive\r\n\r\n"
)

# A zero linger forces the close to send an RST instead of a FIN, so the
# server's next write reaches a socket the peer already abandoned. The linger
# struct is two C ints on POSIX and two unsigned shorts on Windows.
_LINGER_ON = struct.pack("HH" if sys.platform == "win32" else "ii", 1, 0)


class _DepartedClientWriter:
    """A response stream whose client closed the socket before the write."""

    def __init__(self, error: BaseException) -> None:
        self._error = error

    def write(self, _body: bytes) -> int:
        raise self._error

    def flush(self) -> None:
        raise self._error


class _Proxied504Handler(_GatewayHandler):
    """Write the gateway's 504 without a full gateway state behind it."""

    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: Any) -> None:
        return

    def do_GET(self) -> None:
        self.send_json({"ok": False, "error": "bridge_degraded"}, status=504)


def _handler_for(error: BaseException) -> _Proxied504Handler:
    handler = object.__new__(_Proxied504Handler)
    handler.rfile = io.BytesIO(_KEEP_ALIVE_REQUEST)
    # `wfile` is typed as a binary writer; this stand-in fails every call.
    handler.wfile = cast(Any, _DepartedClientWriter(error))
    return handler


def test_a_504_written_to_a_departed_client_is_swallowed() -> None:
    handler = _handler_for(BrokenPipeError(32, "Broken pipe"))

    handler.handle_one_request()

    assert handler.close_connection is True


def test_an_unexpected_write_failure_still_propagates() -> None:
    handler = _handler_for(OSError(errno.EIO, "I/O error"))

    with pytest.raises(OSError, match="I/O error"):
        handler.handle_one_request()


class _RecordingGatewayServer(_GatewayHttpServer):
    """Record anything that escaped a handler instead of only printing it."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.errors: list[BaseException] = []

    def handle_error(self, request: Any, client_address: Any) -> None:
        error = sys.exc_info()[1]
        if error is not None:
            self.errors.append(error)
        super().handle_error(request, client_address)


def test_a_real_departed_client_prints_no_traceback() -> None:
    parsed = threading.Event()
    release = threading.Event()
    finished = threading.Event()
    served = threading.Event()

    class _Slow504Handler(_GatewayHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:
            return

        def parse_request(self) -> bool:
            accepted = super().parse_request()
            parsed.set()
            return accepted

        def finish(self) -> None:
            try:
                super().finish()
            finally:
                finished.set()

        def do_GET(self) -> None:
            served.set()
            release.wait(5)
            self.send_json({"ok": False, "error": "bridge_degraded"}, status=504)

    server = _RecordingGatewayServer((_GATEWAY_HOST, 0), _Slow504Handler)
    server.daemon_threads = True
    captured = io.StringIO()
    with contextlib.redirect_stderr(captured):
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with socket.create_connection(
                (_GATEWAY_HOST, server.server_address[1]), timeout=5
            ) as client:
                client.sendall(_KEEP_ALIVE_REQUEST)
                # Parsing first is what puts the reset under the 504 write
                # instead of discarding a request line nobody read yet.
                assert parsed.wait(5) is True
                client.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, _LINGER_ON)
            # Let the reset reach the server before it writes the response.
            time.sleep(0.2)
            release.set()
            assert finished.wait(5) is True
        finally:
            server.shutdown()
            server.server_close()

    assert served.is_set() is True
    assert server.errors == []
    assert "Traceback" not in captured.getvalue()
