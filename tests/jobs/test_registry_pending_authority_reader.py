"""Jobs readers use the SQLite registry authority and never fall back to JSON."""

from __future__ import annotations

from pathlib import Path

import pytest

from src.jobs import registry as jobs_registry
from src.jobs.common import sources as common_sources
from src.source_registry_io import save_json_atomic
from src.storage.baluffo_store import BaluffoStore
from src.storage.source_registry_runtime import SourceRegistryRuntimeStore


def _seed_sqlite(
    data_dir: Path,
    *,
    active: list[dict],
    pending: list[dict],
) -> None:
    with BaluffoStore(data_dir, defer_maintenance=True) as store:
        runtime = SourceRegistryRuntimeStore(store)
        runtime.replace_state(
            state={"active": active, "pending": pending, "rejected": []},
            tombstones={},
            reason="test_seed",
        )
        store.set_authority_mode("sourceRegistry", "sqlite", reason="test_seed")


def test_pending_loader_reads_sqlite_authority_and_ignores_json_export(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    _seed_sqlite(
        data_dir,
        active=[{"id": "active-db", "adapter": "greenhouse", "registryState": "active"}],
        pending=[{"id": "pending-db", "adapter": "greenhouse", "registryState": "pending"}],
    )
    pending_path = data_dir / "source-registry-pending.json"
    active_path = data_dir / "source-registry-active.json"
    save_json_atomic(pending_path, [{"id": "pending-json", "adapter": "greenhouse"}])
    save_json_atomic(active_path, [{"id": "active-json", "adapter": "greenhouse"}])

    pending = common_sources.load_pending_registry_rows(pending_path)
    active = common_sources.load_runtime_studio_source_registry(active_path)

    assert [row["id"] for row in pending] == ["pending-db"]
    assert [row["id"] for row in active] == ["active-db"]


def test_pending_loader_does_not_fall_back_to_json_when_sqlite_is_empty(
    tmp_path: Path,
) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    _seed_sqlite(data_dir, active=[], pending=[])
    pending_path = data_dir / "source-registry-pending.json"
    active_path = data_dir / "source-registry-active.json"
    save_json_atomic(pending_path, [{"id": "pending-json", "adapter": "greenhouse"}])
    save_json_atomic(active_path, [{"id": "active-json", "adapter": "greenhouse"}])

    assert common_sources.load_pending_registry_rows(pending_path) == []
    assert common_sources.load_runtime_studio_source_registry(active_path) == []
    assert (
        common_sources.load_studio_source_registry(
            [{"id": "default-seed", "adapter": "greenhouse"}], active_path=active_path
        )
        == []
    )


def test_pending_loader_reads_json_export_while_authority_is_json(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    with BaluffoStore(data_dir, defer_maintenance=True) as store:
        SourceRegistryRuntimeStore(store).replace_state(
            state={"active": [], "pending": [], "rejected": []},
            tombstones={},
            reason="old",
        )
        store.set_authority_mode("sourceRegistry", "json", reason="legacy")
    pending_path = data_dir / "source-registry-pending.json"
    save_json_atomic(pending_path, [{"id": "pending-json", "adapter": "greenhouse"}])

    assert [row["id"] for row in common_sources.load_pending_registry_rows(pending_path)] == [
        "pending-json"
    ]


def test_normalize_manual_promotion_refuses_json_write_under_sqlite_authority(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    _seed_sqlite(data_dir, active=[], pending=[])
    active_path = data_dir / "source-registry-active.json"
    save_json_atomic(active_path, [{"id": "row-1", "enabledByDefault": False}])
    monkeypatch.setattr(jobs_registry, "SOURCE_REGISTRY_ACTIVE_PATH", active_path)

    with pytest.raises(RuntimeError, match="refuses to write JSON"):
        jobs_registry.normalize_manual_promotion_rows({"row-1"})
