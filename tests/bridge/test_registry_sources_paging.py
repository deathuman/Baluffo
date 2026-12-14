"""Pending review must be able to read every row, not the first page.

`/registry/sources` used to return at most one page per bucket with no way to
ask for the next one, so 278 of 873 pending rows could not be read at all.
These tests pin the cursor contract: one page at a time, every row exactly once,
and no skip or repeat when a row is approved between two page reads.
"""

from __future__ import annotations

import json
import types
from pathlib import Path
from typing import Any, cast

from src.bridge.registry_service import RegistryPaths, RegistryService


class _JsonAuthorityRuntime:
    """Only the authority-mode read is exercised on the JSON lane."""

    def __init__(self) -> None:
        self.store = types.SimpleNamespace(
            get_authority_modes=lambda: {"sourceRegistry": "json"},
        )


class _SqliteRuntime:
    """Minimal runtime store: key-ordered pages plus a summary."""

    def __init__(self, rows: dict[str, list[dict[str, Any]]]) -> None:
        self._rows = rows
        self.store = types.SimpleNamespace(
            get_authority_modes=lambda: {"sourceRegistry": "sqlite"},
        )

    def current_generation(self) -> str:
        return "registry-page-test"

    def current_summary(self) -> dict[str, Any]:
        return {
            "generation": "registry-page-test",
            "reason": "unit-test",
            "activeCount": len(self._rows.get("active") or []),
            "pendingCount": len(self._rows.get("pending") or []),
            "rejectedCount": len(self._rows.get("rejected") or []),
            "tombstoneCount": 0,
        }

    def table_rows_for_current_generation(
        self,
        *,
        buckets: list[str],
        limit_per_bucket: int,
        after_id_by_bucket: dict[str, str] | None = None,
    ) -> dict[str, list[dict[str, Any]]]:
        after_ids = dict(after_id_by_bucket or {})
        pages: dict[str, list[dict[str, Any]]] = {}
        for bucket in buckets:
            after = str(after_ids.get(bucket) or "").lower()
            rows = sorted(
                (row for row in self._rows.get(bucket) or []),
                key=lambda row: str(row.get("id") or ""),
            )
            pages[bucket] = [dict(row) for row in rows if str(row.get("id") or "").lower() > after][
                :limit_per_bucket
            ]
        return pages


def _pending_row(index: int, **extra: Any) -> dict[str, Any]:
    return {
        "id": f"p{index}",
        "name": f"Pending {index}",
        "adapter": "greenhouse",
        "slug": f"p{index}",
        "registryState": "pending",
        "candidateState": "validated",
        **extra,
    }


def _json_service(
    tmp_path: Path, pending_rows: list[dict[str, Any]]
) -> tuple[RegistryService, RegistryPaths]:
    paths = RegistryPaths(
        active=tmp_path / "source-registry-active.json",
        pending=tmp_path / "source-registry-pending.json",
        rejected=tmp_path / "source-registry-rejected.json",
    )
    paths.active.write_text("[]", encoding="utf-8")
    paths.pending.write_text(json.dumps(pending_rows), encoding="utf-8")
    paths.rejected.write_text("[]", encoding="utf-8")
    (tmp_path / "source-registry-tombstones.json").write_text("{}", encoding="utf-8")
    (tmp_path / "jobs-source-state.json").write_text("{}", encoding="utf-8")
    service = RegistryService(
        paths=paths,
        default_active=[],
        normalize_manual_static=lambda row: row,
        runtime_store_factory=cast(Any, _JsonAuthorityRuntime),
    )
    return service, paths


def _sqlite_service(tmp_path: Path, rows: dict[str, list[dict[str, Any]]]) -> RegistryService:
    paths = RegistryPaths(
        active=tmp_path / "source-registry-active.json",
        pending=tmp_path / "source-registry-pending.json",
        rejected=tmp_path / "source-registry-rejected.json",
    )
    for path in (paths.active, paths.pending, paths.rejected):
        path.write_text("[]", encoding="utf-8")
    (tmp_path / "source-registry-tombstones.json").write_text("{}", encoding="utf-8")
    (tmp_path / "jobs-source-state.json").write_text("{}", encoding="utf-8")
    runtime = _SqliteRuntime(rows)
    return RegistryService(
        paths=paths,
        default_active=[],
        normalize_manual_static=lambda row: row,
        runtime_store_factory=cast(Any, lambda: runtime),
    )


def _ids(payload: dict[str, Any], bucket: str = "pending") -> list[str]:
    return [row["id"] for row in payload["sources"][bucket]]


def test_json_bucket_larger_than_one_page_returns_every_row_once(tmp_path: Path) -> None:
    service, _ = _json_service(tmp_path, [_pending_row(index) for index in range(7)])

    seen: list[str] = []
    cursor = ""
    pages = 0
    while True:
        payload = service.get_compact_table_payload(
            buckets=["pending"],
            limit_per_bucket=3,
            include_hidden_pending=True,
            cursors={"pending": cursor} if cursor else None,
        )
        pages += 1
        assert payload["summary"]["tableBucketTotals"]["pending"] == 7
        seen.extend(_ids(payload))
        cursor = payload["summary"]["tableNextCursors"]["pending"]
        assert payload["summary"]["tablePageRows"]["pending"] <= 3
        if not cursor:
            break
        assert pages < 10

    assert seen == [f"p{index}" for index in range(7)]
    assert len(set(seen)) == len(seen)
    assert pages == 3


def test_json_paging_is_stable_when_a_row_is_approved_between_pages(tmp_path: Path) -> None:
    service, paths = _json_service(tmp_path, [_pending_row(index) for index in range(7)])

    first = service.get_compact_table_payload(
        buckets=["pending"], limit_per_bucket=3, include_hidden_pending=True
    )
    assert _ids(first) == ["p0", "p1", "p2"]
    cursor = first["summary"]["tableNextCursors"]["pending"]
    assert cursor == "p2"

    # p0 is approved between the two page reads: it leaves pending for active.
    remaining = [_pending_row(index) for index in range(1, 7)]
    paths.pending.write_text(json.dumps(remaining), encoding="utf-8")
    paths.active.write_text(
        json.dumps([{**_pending_row(0), "registryState": "active", "candidateState": "live"}]),
        encoding="utf-8",
    )

    second = service.get_compact_table_payload(
        buckets=["pending"],
        limit_per_bucket=3,
        include_hidden_pending=True,
        cursors={"pending": cursor},
    )
    third = service.get_compact_table_payload(
        buckets=["pending"],
        limit_per_bucket=3,
        include_hidden_pending=True,
        cursors={"pending": second["summary"]["tableNextCursors"]["pending"]},
    )

    collected = _ids(second) + _ids(third)
    assert collected == ["p3", "p4", "p5", "p6"]
    assert len(set(collected)) == len(collected)


def test_sqlite_page_fills_past_hidden_pending_rows(tmp_path: Path) -> None:
    rows = {
        "active": [],
        "pending": [
            _pending_row(0),
            _pending_row(1, hiddenFromDefault=True),
            _pending_row(2),
            _pending_row(3, candidateState="hidden"),
            _pending_row(4),
        ],
        "rejected": [],
    }
    service = _sqlite_service(tmp_path, rows)

    first = service.get_compact_table_payload(buckets=["pending"], limit_per_bucket=2)
    second = service.get_compact_table_payload(
        buckets=["pending"],
        limit_per_bucket=2,
        cursors={"pending": first["summary"]["tableNextCursors"]["pending"]},
    )

    assert _ids(first) == ["p0", "p2"]
    assert _ids(second) == ["p4"]
    assert first["summary"]["tableTruncatedBuckets"] == {"pending": True}
    assert (
        service.get_compact_table_payload(
            buckets=["pending"],
            limit_per_bucket=5,
            include_hidden_pending=True,
        )["summary"]["tablePageRows"]["pending"]
        == 5
    )
