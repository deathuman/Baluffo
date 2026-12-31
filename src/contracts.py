#!/usr/bin/env python3
"""Shared contracts/constants for fetch and discovery reports."""

from __future__ import annotations

SCHEMA_VERSION = "1.0"


def schema_version_int() -> int:
    try:
        return int(SCHEMA_VERSION)
    except (TypeError, ValueError, OverflowError):
        return 1
