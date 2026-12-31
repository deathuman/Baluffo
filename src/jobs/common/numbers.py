"""Small numeric coercion helpers shared across jobs modules."""

from __future__ import annotations

from typing import Any

from src.shared.utils import int_or_default


def _clamped_int(value: Any, default: int = 0, minimum: int = 0) -> int:
    return max(minimum, int_or_default(value, default))
