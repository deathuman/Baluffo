"""Classify a socket write to a client that already went away.

A reloaded tab, a closed window, or a proxy that gave up leaves the socket
closed under a response that is already being written. The bridge, the desktop
site, and the container gateway all treat that as the end of a request, not a
failure: the write is dropped, the connection closes, and nothing is logged.
Without it the gateway kept the socketserver default, so a 504 proxied to a tab
that had already left printed a ``BrokenPipeError`` traceback into the perf
gate's container-log dump.

AI boundary owns: classifying expected client disconnects for local HTTP servers.
AI boundary implement in: this file; callers own where they drop the write.
AI boundary search before contracts: bridge handler, desktop site launcher, and
the container gateway request loop.
AI boundary verify: `tests/test_client_disconnect.py` plus the bridge,
runtime-launcher, and container-gateway suites.
"""

from __future__ import annotations

_CONNECTION_ERRORS = (BrokenPipeError, ConnectionResetError, ConnectionAbortedError)
# Windows reports a peer that closed its socket as WSAECONNABORTED (10053) or
# WSAECONNRESET (10054) instead of raising the POSIX connection errors.
_CLOSED_SOCKET_WINERRORS = frozenset({10053, 10054})
# EPIPE and ECONNRESET are the POSIX spellings of the same two failures.
_CLOSED_SOCKET_ERRNOS = frozenset({32, 104})


def is_expected_client_disconnect(exc: BaseException) -> bool:
    """True when ``exc`` is a peer that closed its socket under our write.

    The chain is walked because ``http.client`` wraps the socket error when it
    flushes the response, and the wrapper is what reaches the request loop.
    """
    current: BaseException | None = exc
    while current is not None:
        if isinstance(current, _CONNECTION_ERRORS):
            return True
        winerror = getattr(current, "winerror", None)
        if isinstance(winerror, int) and winerror in _CLOSED_SOCKET_WINERRORS:
            return True
        errno_value = getattr(current, "errno", None)
        if isinstance(errno_value, int) and errno_value in _CLOSED_SOCKET_ERRNOS:
            return True
        current = current.__cause__ or current.__context__
    return False
