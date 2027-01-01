"""Json registry state files for bridge route tests."""

from __future__ import annotations

import json
import types
from pathlib import Path
from typing import Any

__all__ = [
    "JsonAuthorityRuntime",
    "RegistryPageTableRowsMixin",
    "page_table_rows",
    "registry_paths",
    "write_registry_state",
]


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


def page_table_rows(
    rows_by_bucket: dict[str, list[dict[str, Any]]],
    *,
    buckets: list[str],
    limit_per_bucket: int,
    after_id_by_bucket: dict[str, str] | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """Return one id-ordered page per requested bucket."""
    after_ids = dict(after_id_by_bucket or {})
    pages: dict[str, list[dict[str, Any]]] = {}
    for bucket in buckets:
        after = str(after_ids.get(bucket) or "").lower()
        rows = sorted(
            (row for row in rows_by_bucket.get(bucket) or []),
            key=lambda row: str(row.get("id") or ""),
        )
        pages[bucket] = [dict(row) for row in rows if str(row.get("id") or "").lower() > after][
            :limit_per_bucket
        ]
    return pages


class JsonAuthorityRuntime:
    """Minimal JSON-authority runtime-store stub for RegistryService tests."""

    def __init__(self) -> None:
        self.store = types.SimpleNamespace(
            get_authority_modes=lambda: {"sourceRegistry": "json"},
        )


class RegistryPageTableRowsMixin:
    """Runtime-store page reader shared by SQLite-lane registry tests."""

    _rows: dict[str, list[dict[str, Any]]]

    def table_rows_for_current_generation(
        self,
        *,
        buckets: list[str],
        limit_per_bucket: int,
        after_id_by_bucket: dict[str, str] | None = None,
    ) -> dict[str, list[dict[str, Any]]]:
        return page_table_rows(
            self._rows,
            buckets=buckets,
            limit_per_bucket=limit_per_bucket,
            after_id_by_bucket=after_id_by_bucket,
        )
