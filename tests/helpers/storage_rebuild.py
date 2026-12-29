"""Polling helpers for storage rebuild bridge tests."""

from __future__ import annotations

import time
from typing import Any, cast

from src.bridge.storage_rebuild import get_storage_rebuild_payload


def wait_for_terminal_rebuild(data_dir: Any, *, timeout_s: float = 30.0) -> dict[str, Any]:
    """Poll until the storage rebuild leaves running/cancelling and return its payload."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        rebuild = cast(dict[str, Any], get_storage_rebuild_payload(data_dir)["storageRebuild"])
        if rebuild["status"] not in {"running", "cancelling"}:
            return rebuild
        time.sleep(0.05)
    raise AssertionError("current-feed rebuild did not reach a terminal status")
