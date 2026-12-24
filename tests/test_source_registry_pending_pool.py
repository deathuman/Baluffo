from __future__ import annotations

from pathlib import Path
from typing import Any

from src.bridge.registry_service import RegistryPaths, RegistryService
from src.bridge.registry_sync_summary import derive_registry_sync_summary
from src.bridge.routes.get_discovery import _discovery_report_summary_payload
from src.bridge.storage_health import close_storage_stores, get_storage_store
from src.source_registry import save_json_atomic
from src.source_registry_pending_pool import (
    is_parked_pending_row,
    pending_pool_counts,
)
from src.storage.baluffo_store import BaluffoStore
from src.storage.source_registry_runtime import SourceRegistryRuntimeStore
from tests.helpers.temp_paths import workspace_tmpdir


def _pending_rows() -> list[dict[str, Any]]:
    return [
        {"id": "p-retire", "pendingReason": "fetch_failure_retire"},
        {"id": "p-demote", "pendingReason": "fetch_failure_demote"},
        {"id": "p-zero", "pendingReason": "repeated_zero_jobs"},
        {"id": "p-conflict", "pendingReason": "registry_conflict_safe_auto_demote"},
        {"id": "p-adjudication", "pendingReason": "registry_conflict_adjudication_auto_demote"},
        {"id": "p-dup-long", "pendingReason": "duplicate of static:listing_url:https://a.test"},
        {"id": "p-dup-family", "pendingReason": "duplicate_family_weaker_variant"},
        {"id": "p-review-map", "pendingReason": "gamedevmap"},
        {"id": "p-review-map-2", "pendingReason": "gamedevmap"},
        {"id": "p-review-sheet", "pendingReason": "sheet_directory"},
    ]


def test_pending_pool_counts_match_the_measured_split() -> None:
    counts = pending_pool_counts(_pending_rows())

    assert counts["pendingCount"] == 10
    assert counts["pendingParkedCount"] == 7
    assert counts["pendingReviewBacklogCount"] == 3
    assert counts["pendingParkedByReason"] == {
        "duplicate_family_weaker_variant": 1,
        "duplicate_of_existing": 1,
        "fetch_failure_demote": 1,
        "fetch_failure_retire": 1,
        "registry_conflict_adjudication_auto_demote": 1,
        "registry_conflict_safe_auto_demote": 1,
        "repeated_zero_jobs": 1,
    }
    assert counts["pendingReviewBacklogByReason"] == {
        "gamedevmap": 2,
        "sheet_directory": 1,
    }
    assert is_parked_pending_row({"pendingReason": "fetch_failure_retire"}) is True
    assert is_parked_pending_row({"pendingReason": "gamedevmap"}) is False


def test_registry_summaries_keep_the_pending_pool_split_apart(tmp_path: Path) -> None:
    active_path = tmp_path / "source-registry-active.json"
    pending_path = tmp_path / "source-registry-pending.json"
    rejected_path = tmp_path / "source-registry-rejected.json"
    save_json_atomic(active_path, [{"id": "active-1", "name": "Active", "adapter": "static"}])
    save_json_atomic(pending_path, _pending_rows())
    save_json_atomic(rejected_path, [])
    try:
        store = get_storage_store(tmp_path)
        store.set_authority_mode("sourceRegistry", "json", reason="pending-pool-test")
        service = RegistryService(
            paths=RegistryPaths(
                active=active_path,
                pending=pending_path,
                rejected=rejected_path,
            ),
            default_active=[],
            normalize_manual_static=lambda row: row,
        )

        exact = service.get_exact_summary_payload()
        cheap = service.get_summary_payload()
        compact = service.get_compact_table_payload(
            buckets=["pending"], limit_per_bucket=2, include_hidden_pending=True
        )
        sync_summary = derive_registry_sync_summary(state=None, summary=exact)

        for summary in (exact, cheap, compact["summary"], sync_summary):
            assert summary["pendingCount"] == 10
            assert summary["pendingParkedCount"] == 7
            assert summary["pendingReviewBacklogCount"] == 3
            assert summary["pendingParkedByReason"]["fetch_failure_retire"] == 1
            assert summary["pendingReviewBacklogByReason"]["gamedevmap"] == 2
    finally:
        close_storage_stores()


def test_sqlite_runtime_summary_persists_the_pending_pool_split() -> None:
    with workspace_tmpdir("registry-pending-pool") as data_dir:
        with BaluffoStore(data_dir) as store:
            runtime = SourceRegistryRuntimeStore(store)
            runtime.replace_state(
                state={"active": [], "pending": _pending_rows(), "rejected": []},
                tombstones={},
                generation="registry-pending-pool-test",
            )

            summary = runtime.current_summary()

            assert summary["pendingCount"] == 10
            assert summary["pendingParkedCount"] == 7
            assert summary["pendingReviewBacklogCount"] == 3
            assert summary["pendingParkedByReason"]["repeated_zero_jobs"] == 1
            assert summary["pendingReviewBacklogByReason"]["sheet_directory"] == 1


def test_discovery_report_summary_view_exposes_the_pending_pool_split() -> None:
    pool = pending_pool_counts(_pending_rows())
    report = {
        "runId": "pool-view",
        "summary": pool,
        "runtime": {"registryFinalization": {"status": "completed", **pool}},
        "candidates": [],
        "failures": [],
    }

    payload = _discovery_report_summary_payload(report)

    assert payload["summary"]["pendingParkedCount"] == 7
    assert payload["summary"]["pendingReviewBacklogCount"] == 3
    assert payload["summary"]["pendingParkedByReason"]["repeated_zero_jobs"] == 1
    assert payload["runtime"]["registryFinalization"]["pendingParkedCount"] == 7
    assert (
        payload["runtime"]["registryFinalization"]["pendingReviewBacklogByReason"]["gamedevmap"]
        == 2
    )
