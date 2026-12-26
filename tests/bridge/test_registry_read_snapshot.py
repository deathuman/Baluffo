"""Generation-consistent registry read snapshot tests."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from src import source_registry_authority_apply as authority_apply_module
from src.source_registry import load_json_array
from src.source_registry_authority_apply import (
    apply_registry_retirement_delta_to_authority,
    load_registry_read_view_with_snapshot,
)
from src.source_registry_read_view import apply_registry_read_view
from src.storage.baluffo_store import DEFAULT_DB_NAME, BaluffoStore, BaluffoStoreError
from src.storage.source_registry_runtime import SourceRegistryRuntimeStore
from tests.bridge.test_registry_conflict_auto_demote_route import _safe_auto_demote_state


def _paths(root: Path) -> dict[str, Path]:
    return {
        "active": root / "source-registry-active.json",
        "pending": root / "source-registry-pending.json",
        "rejected": root / "source-registry-rejected.json",
    }


def _write_state(root: Path, state: dict[str, list[dict[str, Any]]]) -> dict[str, Path]:
    paths = _paths(root)
    for bucket, path in paths.items():
        path.write_text(json.dumps(state.get(bucket, []), ensure_ascii=False), encoding="utf-8")
    (root / "source-registry-tombstones.json").write_text("{}", encoding="utf-8")
    (root / "jobs-source-state.json").write_text("{}", encoding="utf-8")
    return paths


def test_read_view_snapshot_pins_current_generation_and_separates_raw_rows(
    tmp_path: Path,
) -> None:
    raw_state = _safe_auto_demote_state()
    tombstone = {
        "sourceId": "deleted:one",
        "deletedAt": "2026-12-01T00:00:00+00:00",
        "deletedBy": "registry_manual_delete",
        "reason": "registry_delete",
        "bucket": "pending",
    }
    with BaluffoStore(tmp_path, defer_maintenance=True) as store:
        runtime = SourceRegistryRuntimeStore(store)
        old = runtime.replace_state(
            state={
                "active": [{"id": "old-generation", "name": "Old", "adapter": "static"}],
                "pending": [],
                "rejected": [],
            },
            tombstones={"deleted:old": dict(tombstone, sourceId="deleted:old")},
            reason="old_generation",
        )
        current = runtime.replace_state(
            state=raw_state,
            tombstones={"deleted:one": tombstone},
            reason="current_generation",
        )
    paths = _write_state(
        tmp_path,
        {
            "active": [{"id": "json-only", "name": "JSON", "adapter": "static"}],
            "pending": [],
            "rejected": [],
        },
    )

    view, authority, snapshot = load_registry_read_view_with_snapshot(
        active_path=paths["active"],
        pending_path=paths["pending"],
        rejected_path=paths["rejected"],
    )

    assert authority == "sqlite"
    assert snapshot["generation"] == current.generation
    assert snapshot["generation"] != old.generation
    assert snapshot["current"] == raw_state
    assert snapshot["tombstones"] == {"deleted:one": tombstone}
    assert len(snapshot["current"]["active"]) == 7
    assert len(view["active"]) == 4
    assert len(view["pending"]) == 3
    assert view == apply_registry_read_view(raw_state, snapshot["source_state_payload"])


def test_read_view_snapshot_rejects_generation_rotation_and_closes_store(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    state = {
        "active": [{"id": "active-1", "name": "Active", "adapter": "static"}],
        "pending": [],
        "rejected": [],
    }
    with BaluffoStore(tmp_path, defer_maintenance=True) as store:
        current = SourceRegistryRuntimeStore(store).replace_state(
            state=state,
            tombstones={},
            reason="seed",
        )
    calls = {"generation": 0}

    def rotating_generation(_self: SourceRegistryRuntimeStore) -> str:
        calls["generation"] += 1
        if calls["generation"] == 1:
            return current.generation
        return "registry_rotated_generation"

    monkeypatch.setattr(SourceRegistryRuntimeStore, "current_generation", rotating_generation)
    opened: list[BaluffoStore] = []
    original_open = authority_apply_module._open_store

    def tracking_open(data_dir: Path) -> BaluffoStore | None:
        store = original_open(data_dir)
        if store is not None:
            opened.append(store)
        return store

    monkeypatch.setattr(authority_apply_module, "_open_store", tracking_open)
    paths = _paths(tmp_path)
    with pytest.raises(BaluffoStoreError, match="generation changed"):
        load_registry_read_view_with_snapshot(
            active_path=paths["active"],
            pending_path=paths["pending"],
            rejected_path=paths["rejected"],
        )

    assert calls["generation"] >= 2
    assert opened and getattr(opened[0], "_closed", False) is True


def test_read_view_snapshot_refuses_sqlite_without_generation_and_does_not_seed(
    tmp_path: Path,
) -> None:
    with BaluffoStore(tmp_path, defer_maintenance=True) as store:
        assert SourceRegistryRuntimeStore(store).current_generation() == ""
    paths = _write_state(
        tmp_path,
        {
            "active": [{"id": "json-only", "name": "JSON", "adapter": "static"}],
            "pending": [],
            "rejected": [],
        },
    )
    bucket_reads: list[Path] = []

    def counting_loader(path: Path, *args: Any, **kwargs: Any) -> Any:
        bucket_reads.append(Path(path))
        return load_json_array(path, *args, **kwargs)

    with pytest.raises(BaluffoStoreError, match="no published generation"):
        load_registry_read_view_with_snapshot(
            active_path=paths["active"],
            pending_path=paths["pending"],
            rejected_path=paths["rejected"],
            load_json_array=counting_loader,
        )

    assert bucket_reads == []
    with BaluffoStore(tmp_path, defer_maintenance=True) as store:
        assert store.get_authority_modes()["sourceRegistry"] == "sqlite"
        assert SourceRegistryRuntimeStore(store).current_generation() == ""


def test_read_view_snapshot_refuses_damaged_sqlite_store(tmp_path: Path) -> None:
    paths = _write_state(
        tmp_path,
        {
            "active": [{"id": "json-only", "name": "JSON", "adapter": "static"}],
            "pending": [],
            "rejected": [],
        },
    )
    (tmp_path / DEFAULT_DB_NAME).write_bytes(b"not a sqlite database")
    active_before = paths["active"].read_bytes()

    with pytest.raises(BaluffoStoreError, match="SQLite"):
        load_registry_read_view_with_snapshot(
            active_path=paths["active"],
            pending_path=paths["pending"],
            rejected_path=paths["rejected"],
        )

    assert paths["active"].read_bytes() == active_before
    with pytest.raises(BaluffoStoreError, match="SQLite"):
        apply_registry_retirement_delta_to_authority(
            active_path=paths["active"],
            pending_path=paths["pending"],
            rejected_path=paths["rejected"],
            retired_rows=[],
            reason="test",
        )
    assert paths["active"].read_bytes() == active_before


def test_read_view_snapshot_refuses_uninitialized_sqlite_store_without_mutating(
    tmp_path: Path,
) -> None:
    paths = _write_state(
        tmp_path,
        {
            "active": [{"id": "json-only", "name": "JSON", "adapter": "static"}],
            "pending": [],
            "rejected": [],
        },
    )
    db_path = tmp_path / DEFAULT_DB_NAME
    db_path.write_bytes(b"")

    with pytest.raises(BaluffoStoreError, match="not initialized"):
        load_registry_read_view_with_snapshot(
            active_path=paths["active"],
            pending_path=paths["pending"],
            rejected_path=paths["rejected"],
        )
    assert db_path.read_bytes() == b""
    with pytest.raises(BaluffoStoreError, match="not initialized"):
        apply_registry_retirement_delta_to_authority(
            active_path=paths["active"],
            pending_path=paths["pending"],
            rejected_path=paths["rejected"],
            retired_rows=[],
            reason="test",
        )
    assert db_path.read_bytes() == b""


def test_read_view_snapshot_keeps_explicit_json_store_on_file_exports(
    tmp_path: Path,
) -> None:
    with BaluffoStore(tmp_path, defer_maintenance=True) as store:
        SourceRegistryRuntimeStore(store).replace_state(
            state={
                "active": [{"id": "sqlite-only", "name": "SQLite", "adapter": "static"}],
                "pending": [],
                "rejected": [],
            },
            tombstones={"deleted:sqlite": {"sourceId": "deleted:sqlite"}},
            reason="old_generation",
        )
        store.set_authority_mode("sourceRegistry", "json", reason="legacy")
    paths = _write_state(
        tmp_path,
        {
            "active": [{"id": "json-active", "name": "JSON", "adapter": "static"}],
            "pending": [],
            "rejected": [],
        },
    )
    (tmp_path / "source-registry-tombstones.json").write_text(
        json.dumps(
            {
                "Deleted:JSON": {
                    "sourceId": "Deleted:JSON",
                    "deletedAt": "",
                    "deletedBy": "",
                    "reason": "registry_delete",
                    "bucket": "pending",
                }
            }
        ),
        encoding="utf-8",
    )

    view, authority, snapshot = load_registry_read_view_with_snapshot(
        active_path=paths["active"],
        pending_path=paths["pending"],
        rejected_path=paths["rejected"],
    )

    assert authority == "json"
    assert snapshot["generation"] is None
    assert [row["id"] for row in snapshot["current"]["active"]] == ["json-active"]
    assert snapshot["current"]["active"] == view["active"]
    assert "deleted:json" in snapshot["tombstones"]
    assert "deleted:sqlite" not in snapshot["tombstones"]
