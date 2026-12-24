from __future__ import annotations

from pathlib import Path
from typing import Any

from src.bridge.api import _empty_registry_summary_payload, _empty_state_summary
from src.bridge.registry_service import RegistryPaths, RegistryService
from src.bridge.registry_sync_summary import derive_registry_sync_summary
from src.bridge.routes.get_discovery import _discovery_report_summary_payload
from src.bridge.storage_health import close_storage_stores, get_storage_store
from src.bridge.sync_task_flow import _apply_pull_result_summary, _apply_push_result_summary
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


def test_other_report_counts_keep_the_pending_pool_split_apart() -> None:
    state = {"active": [], "pending": _pending_rows(), "rejected": []}
    state_counts = RegistryService.summarize_state(state)
    assert state_counts["pendingCount"] == 10
    assert state_counts["pendingParkedCount"] == 7
    assert state_counts["pendingReviewBacklogCount"] == 3
    for empty in (_empty_state_summary(state), _empty_registry_summary_payload()):
        assert empty["pendingParkedCount"] == 0
        assert empty["pendingReviewBacklogCount"] == 0

    pull_summary: dict[str, Any] = {}
    _apply_pull_result_summary({"ok": True, "summary": state_counts}, pull_summary)
    assert pull_summary["pendingParkedCount"] == 7
    assert pull_summary["pendingReviewBacklogCount"] == 3

    push_summary: dict[str, Any] = {}
    _apply_push_result_summary(
        {
            "ok": True,
            "counts": {
                "active": 0,
                "pending": 10,
                "rejected": 0,
                "pendingParkedCount": 7,
                "pendingReviewBacklogCount": 3,
            },
        },
        push_summary,
    )
    assert push_summary["pendingParkedCount"] == 7
    assert push_summary["pendingReviewBacklogCount"] == 3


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
