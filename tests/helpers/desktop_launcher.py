"""Shared desktop launcher test result builders."""

from __future__ import annotations

from typing import Any


def browser_launch_result(process: Any) -> dict[str, Any]:
    return {
        "mode": "chromium-app",
        "browserName": "msedge",
        "browserPath": "C:/Edge/msedge.exe",
        "process": process,
    }
