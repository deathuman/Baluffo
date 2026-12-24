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
from src.bridge.routes.get_registry import handle_registry_routes
from tests.helpers.bridge_api import FakeDesktopLocalDataStore, FakeHandler, make_stub_bridge_api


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

    def current_state(self) -> dict[str, list[dict[str, Any]]]:
        return {
            bucket: [dict(row) for row in self._rows.get(bucket) or []]
            for bucket in ("active", "pending", "rejected")
        }

    def current_tombstones(self) -> dict[str, dict[str, Any]]:
        return {}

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


def _sqlite_service(
    tmp_path: Path,
    rows: dict[str, list[dict[str, Any]]],
    *,
    export_rows: dict[str, list[dict[str, Any]]] | None = None,
) -> RegistryService:
    paths = RegistryPaths(
        active=tmp_path / "source-registry-active.json",
        pending=tmp_path / "source-registry-pending.json",
        rejected=tmp_path / "source-registry-rejected.json",
    )
    exports = export_rows or {}
    for bucket, path in (
        ("active", paths.active),
        ("pending", paths.pending),
        ("rejected", paths.rejected),
    ):
        path.write_text(json.dumps(exports.get(bucket, [])), encoding="utf-8")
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


def _after_id(cursor: str, bucket: str = "pending") -> str:
    prefix = f"{bucket}:"
    assert cursor.startswith(prefix)
    return cursor.removeprefix(prefix)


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
        cursor = _after_id(cursor)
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
    assert cursor == "pending:p2"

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
        cursors={"pending": _after_id(cursor)},
    )
    third = service.get_compact_table_payload(
        buckets=["pending"],
        limit_per_bucket=3,
        include_hidden_pending=True,
        cursors={"pending": _after_id(second["summary"]["tableNextCursors"]["pending"])},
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
        cursors={"pending": _after_id(first["summary"]["tableNextCursors"]["pending"])},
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


def test_json_compact_summary_counts_hidden_and_deferred_like_exact(tmp_path: Path) -> None:
    rows = [
        _pending_row(0),
        _pending_row(1, hiddenFromDefault=True),
        _pending_row(2, deferReason="adapter_cap"),
        _pending_row(3, candidateState="hidden"),
        _pending_row(4, deferred=True),
        _pending_row(5, deferCount=2),
    ]
    service, _ = _json_service(tmp_path, rows)

    payload = service.get_compact_table_payload(
        buckets=["pending"], limit_per_bucket=2, include_hidden_pending=False
    )
    exact = service.get_exact_summary_payload()
    summary = payload["summary"]

    assert _ids(payload) == ["p0", "p2"]
    assert summary["pendingCount"] == 6
    assert summary["hiddenPendingCount"] == 2
    assert summary["deferredPendingCount"] == 3
    assert summary["hiddenPendingCount"] == exact["hiddenPendingCount"]
    assert summary["deferredPendingCount"] == exact["deferredPendingCount"]
    assert summary["tableBucketTotals"]["pending"] == exact["pendingCount"]

    second = service.get_compact_table_payload(
        buckets=["pending"],
        limit_per_bucket=2,
        include_hidden_pending=False,
        cursors={"pending": _after_id(summary["tableNextCursors"]["pending"])},
    )
    assert _ids(second) == ["p4", "p5"]
    assert second["summary"]["tableNextCursors"]["pending"] == ""
    assert _ids(payload) + _ids(second) == ["p0", "p2", "p4", "p5"]


def test_sqlite_compact_summary_counts_hidden_and_deferred_like_exact(
    tmp_path: Path,
) -> None:
    rows = {
        "active": [],
        "pending": [
            _pending_row(0),
            _pending_row(1, hiddenFromDefault=True),
            _pending_row(2, deferReason="adapter_cap"),
            _pending_row(3, candidateState="hidden"),
            _pending_row(4, deferred=True),
            _pending_row(5, deferCount=2),
        ],
        "rejected": [],
    }
    service = _sqlite_service(tmp_path, rows, export_rows=rows)

    payload = service.get_compact_table_payload(
        buckets=["pending"], limit_per_bucket=2, include_hidden_pending=False
    )
    exact = service.get_exact_summary_payload()
    summary = payload["summary"]

    assert _ids(payload) == ["p0", "p2"]
    assert summary["pendingCount"] == 6
    assert summary["hiddenPendingCount"] == 2
    assert summary["deferredPendingCount"] == 3
    assert summary["hiddenPendingCount"] == exact["hiddenPendingCount"]
    assert summary["deferredPendingCount"] == exact["deferredPendingCount"]
    assert summary["tableBucketTotals"]["pending"] == exact["pendingCount"]

    second = service.get_compact_table_payload(
        buckets=["pending"],
        limit_per_bucket=2,
        include_hidden_pending=False,
        cursors={"pending": _after_id(summary["tableNextCursors"]["pending"])},
    )
    assert _ids(second) == ["p4", "p5"]
    assert second["summary"]["tableNextCursors"]["pending"] == ""
    assert _ids(payload) + _ids(second) == ["p0", "p2", "p4", "p5"]
    hidden = service.get_compact_table_payload(
        buckets=["pending"], limit_per_bucket=10, include_hidden_pending=True
    )
    assert len(_ids(hidden)) == 6
    assert hidden["summary"]["hiddenPendingCount"] == 2


def test_route_can_follow_compact_table_next_cursor(tmp_path: Path) -> None:
    service, _ = _json_service(tmp_path, [_pending_row(index) for index in range(5)])
    api = make_stub_bridge_api(tmp_path / "api", FakeDesktopLocalDataStore())
    api.get_registry_compact_table_payload = service.get_compact_table_payload

    first_handler = FakeHandler()
    assert handle_registry_routes(
        first_handler,
        api=api,
        path="/registry/sources",
        query={
            "buckets": ["pending"],
            "limitPerBucket": ["3"],
            "includeHiddenPending": ["1"],
        },
    )
    first = first_handler.sent[-1]["payload"]
    cursor = first["summary"]["tableNextCursors"]["pending"]
    assert cursor == "pending:p2"

    second_handler = FakeHandler()
    assert handle_registry_routes(
        second_handler,
        api=api,
        path="/registry/sources",
        query={
            "buckets": ["pending"],
            "limitPerBucket": ["3"],
            "includeHiddenPending": ["1"],
            "cursor": [cursor],
        },
    )

    assert second_handler.sent[-1]["status"] == 200
    second = second_handler.sent[-1]["payload"]
    assert _ids(first) == ["p0", "p1", "p2"]
    assert _ids(second) == ["p3", "p4"]
