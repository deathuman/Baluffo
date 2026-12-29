"""Json registry state files for bridge route tests."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

__all__ = ["registry_paths", "write_registry_state"]


def registry_paths(root: Path) -> dict[str, Path]:
    """Return the three registry bucket file paths under ``root``."""
    return {
        "active": root / "source-registry-active.json",
        "pending": root / "source-registry-pending.json",
        "rejected": root / "source-registry-rejected.json",
    }


def write_registry_state(root: Path, state: dict[str, list[dict[str, Any]]]) -> dict[str, Path]:
    """Write registry buckets and empty tombstone/source-state files."""
    paths = registry_paths(root)
    for bucket, path in paths.items():
        path.write_text(json.dumps(state.get(bucket, []), ensure_ascii=False), encoding="utf-8")
    (root / "source-registry-tombstones.json").write_text("{}", encoding="utf-8")
    (root / "jobs-source-state.json").write_text("{}", encoding="utf-8")
    return paths
