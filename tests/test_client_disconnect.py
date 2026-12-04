"""The classifier the local HTTP servers share for a departed client."""

from __future__ import annotations

import errno
from typing import Any

import pytest

from src.shared.client_disconnect import is_expected_client_disconnect


@pytest.mark.parametrize(
    "exc",
    [
        BrokenPipeError(32, "Broken pipe"),
        ConnectionResetError(104, "Connection reset by peer"),
        ConnectionAbortedError(103, "Software caused connection abort"),
        OSError(errno.EPIPE, "Broken pipe"),
        OSError(errno.ECONNRESET, "Connection reset by peer"),
    ],
)
def test_connection_errors_are_expected_client_disconnects(exc: BaseException) -> None:
    assert is_expected_client_disconnect(exc) is True


def test_windows_socket_errors_are_expected_client_disconnects() -> None:
    # ``winerror`` exists only in Windows typeshed. The classifier reads it with
    # ``getattr``, so an Any fixture keeps the Linux mypy hook honest.
    reset: Any = OSError("forcibly closed by the remote host")
    reset.winerror = 10054
    aborted: Any = OSError("software caused connection abort")
    aborted.winerror = 10053

    assert is_expected_client_disconnect(reset) is True
    assert is_expected_client_disconnect(aborted) is True


def test_the_chain_is_walked_because_http_client_wraps_the_write() -> None:
    wrapped = ConnectionError("response flush failed")
    wrapped.__cause__ = BrokenPipeError(32, "Broken pipe")

    assert is_expected_client_disconnect(wrapped) is True


def test_other_failures_are_not_client_disconnects() -> None:
    assert is_expected_client_disconnect(ValueError("bad request line")) is False
    assert is_expected_client_disconnect(OSError(errno.ENOENT, "No such file")) is False
    assert is_expected_client_disconnect(TimeoutError("read timed out")) is False


def test_a_wrapper_without_a_disconnect_cause_is_not_expected() -> None:
    assert is_expected_client_disconnect(ConnectionError("response flush failed")) is False
