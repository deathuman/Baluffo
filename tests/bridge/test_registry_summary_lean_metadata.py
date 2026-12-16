from __future__ import annotations

import gzip
import json
from pathlib import Path

from src import source_registry as sr
from src.bridge.registry_service import RegistryPaths, RegistryService
from src.bridge.storage_health import close_storage_stores, get_storage_store


def test_registry_service_json_authority_summary_merges_lean_metadata_sidecar(
    tmp_path: Path,
) -> None:
    active_path = tmp_path / "source-registry-active.json"
    pending_path = tmp_path / "source-registry-pending.json"
    rejected_path = tmp_path / "source-registry-rejected.json"
    sr.save_registry_state_atomic(
        active_path,
        pending_path,
        rejected_path,
        {
            "active": [{"id": "active-1", "name": "Active", "adapter": "static"}],
            "pending": [
                {
                    "id": "pending-hidden",
                    "name": "Hidden",
                    "adapter": "greenhouse",
                    "registryState": "pending",
                    "candidateState": "hidden",
                    "hiddenFromDefault": True,
                    "deferReason": "cap",
                    "deferCount": 2,
                    "pendingReason": "duplicate source",
                }
            ],
            "rejected": [],
        },
    )
    pending_storage = next(
        candidate
        for candidate in (pending_path, pending_path.with_name(pending_path.name + ".gz"))
        if candidate.exists()
    )
    if pending_storage.suffix == ".gz":
        with gzip.open(pending_storage, mode="rt", encoding="utf-8") as handle:
            lean_pending = json.load(handle)
    else:
        lean_pending = json.loads(pending_storage.read_text(encoding="utf-8"))
    assert not lean_pending[0].get("hiddenFromDefault")
    try:
        store = get_storage_store(tmp_path)
        store.set_authority_mode("sourceRegistry", "json", reason="test-json-summary-metadata")
        service = RegistryService(
            paths=RegistryPaths(
                active=active_path,
                pending=pending_path,
                rejected=rejected_path,
            ),
            default_active=[],
            normalize_manual_static=lambda row: row,
        )

        summary = service.get_summary_payload()
        exact = service.get_exact_summary_payload()

        assert summary["countBasis"] == "storage"
        assert summary["activeCount"] == 1
        assert summary["pendingCount"] == 1
        assert summary["hiddenPendingCount"] == 1
        assert summary["deferredPendingCount"] == 1
        assert summary["duplicatePendingCount"] == 1
        assert summary["hiddenPendingCount"] == exact["hiddenPendingCount"]
        assert summary["deferredPendingCount"] == exact["deferredPendingCount"]
        assert summary["duplicatePendingCount"] == exact["duplicatePendingCount"]
    finally:
        close_storage_stores()
