"""One-time startup move from JSON authority to SQLite authority."""

from __future__ import annotations

import os
import time
from pathlib import Path
from typing import Any

from src.bridge.admin_task_runtime import _run_startup_seed_sync
from src.source_registry_io import load_json_array, load_json_object, save_json_atomic
from src.source_registry_publish import (
    STALE_SQLITE_TOMBSTONE_IDS,
    move_json_authority_to_sqlite,
    repair_json_export_from_authority,
)
from src.storage.baluffo_store import BaluffoStore
from src.storage.source_registry_runtime import (
    SourceRegistryRuntimeStore,
    source_registry_state_hash,
    source_registry_tombstone_hash,
)


def _paths(data_dir: Path) -> dict[str, Path]:
    return {
        "active": data_dir / "source-registry-active.json",
        "pending": data_dir / "source-registry-pending.json",
        "rejected": data_dir / "source-registry-rejected.json",
        "tombstones": data_dir / "source-registry-tombstones.json",
    }


def _stale_tombstone(row_id: str) -> dict[str, Any]:
    return {
        "sourceId": row_id,
        "deletedAt": "2026-12-11T14:40:34+00:00",
        "deletedBy": "registry_manual_delete",
        "reason": "registry_delete",
        "bucket": "pending",
        "source": {"id": row_id, "adapter": "static", "name": "Old"},
    }


def _fixture(tmp_path: Path) -> dict[str, Any]:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    store = BaluffoStore(data_dir, defer_maintenance=True)
    try:
        runtime = SourceRegistryRuntimeStore(store)
        old_generation = runtime.replace_state(
            state={
                "active": [{"id": "stale-active", "name": "Stale", "adapter": "static"}],
                "pending": [],
                "rejected": [],
            },
            tombstones={
                STALE_SQLITE_TOMBSTONE_IDS[0]: _stale_tombstone(STALE_SQLITE_TOMBSTONE_IDS[0]),
                STALE_SQLITE_TOMBSTONE_IDS[1]: _stale_tombstone(STALE_SQLITE_TOMBSTONE_IDS[1]),
            },
            reason="old_generation",
        )
        store.set_authority_mode(
            "sourceRegistry", "json", reason="source_registry_json_sqlite_mismatch"
        )
    finally:
        store.close()
    paths = _paths(data_dir)
    save_json_atomic(
        paths["active"],
        [
            {"id": "active-1", "name": "Active 1", "adapter": "static"},
            {"id": "active-2", "name": "Active 2", "adapter": "static"},
        ],
    )
    save_json_atomic(
        paths["pending"],
        [{"id": "pending-1", "name": "Pending 1", "adapter": "static"}],
    )
    save_json_atomic(paths["rejected"], [])
    save_json_atomic(paths["tombstones"], {})
    future = time.time() + 5
    for candidate in data_dir.glob("source-registry-*"):
        if candidate.is_file():
            os.utime(candidate, (future, future))
    return {"data_dir": data_dir, "paths": paths, "old_generation": old_generation.generation}


def test_one_time_move_publishes_json_state_reconciles_tombstones_and_switches(
    tmp_path: Path,
) -> None:
    fixture = _fixture(tmp_path)
    data_dir = fixture["data_dir"]
    paths = fixture["paths"]

    result = move_json_authority_to_sqlite(
        data_dir,
        load_state=lambda: {
            "active": load_json_array(paths["active"], []),
            "pending": load_json_array(paths["pending"], []),
            "rejected": load_json_array(paths["rejected"], []),
        },
        load_tombstones=lambda: load_json_object(paths["tombstones"], {}),
        now_iso="2026-12-24T10:00:00Z",
    )

    assert result["applied"] is True
    assert result["activeCount"] == 2
    assert result["pendingCount"] == 1
    assert result["reconciledTombstoneIds"] == sorted(STALE_SQLITE_TOMBSTONE_IDS)
    backup_dir = Path(result["backupDir"])
    assert backup_dir.is_dir()
    assert list(backup_dir.iterdir())
    with BaluffoStore(data_dir, defer_maintenance=True) as store:
        runtime = SourceRegistryRuntimeStore(store)
        assert store.get_authority_modes()["sourceRegistry"] == "sqlite"
        assert runtime.current_generation() == result["generation"]
        assert runtime.current_generation() != fixture["old_generation"]
        current = runtime.current_state()
        assert sorted(row["id"] for row in current["active"]) == ["active-1", "active-2"]
        assert [row["id"] for row in current["pending"]] == ["pending-1"]
        tombstones = runtime.current_tombstones()
        assert sorted(tombstones) == sorted(STALE_SQLITE_TOMBSTONE_IDS)
        assert source_registry_state_hash(current) == result["stateHash"]
        assert source_registry_tombstone_hash(tombstones) == result["tombstoneHash"]


def test_second_start_is_a_noop_and_deliberate_export_drift_is_repaired(
    tmp_path: Path,
) -> None:
    fixture = _fixture(tmp_path)
    data_dir = fixture["data_dir"]
    paths = fixture["paths"]
    state_loader = lambda: {  # noqa: E731
        "active": load_json_array(paths["active"], []),
        "pending": load_json_array(paths["pending"], []),
        "rejected": load_json_array(paths["rejected"], []),
    }
    tombstone_loader = lambda: load_json_object(paths["tombstones"], {})  # noqa: E731
    first = move_json_authority_to_sqlite(
        data_dir,
        load_state=state_loader,
        load_tombstones=tombstone_loader,
        now_iso="2026-12-24T10:00:00Z",
    )
    assert first["applied"] is True
    backup_dirs_before = sorted(data_dir.glob("source-registry-sqlite-move-backup-*"))

    second = move_json_authority_to_sqlite(
        data_dir,
        load_state=state_loader,
        load_tombstones=tombstone_loader,
        now_iso="2026-12-24T10:01:00Z",
    )
    assert second["applied"] is False
    assert second["reason"] == "already_sqlite"
    assert sorted(data_dir.glob("source-registry-sqlite-move-backup-*")) == backup_dirs_before

    save_json_atomic(
        paths["active"],
        [{"id": "drifted", "name": "Drifted", "adapter": "static"}],
    )
    repaired = repair_json_export_from_authority(data_dir)
    assert repaired["repaired"] is True
    assert repaired["authorityMode"] == "sqlite"
    assert sorted(row["id"] for row in load_json_array(paths["active"], [])) == [
        "active-1",
        "active-2",
    ]


def test_newer_stored_generation_does_not_trigger_the_move(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    with BaluffoStore(data_dir, defer_maintenance=True) as store:
        SourceRegistryRuntimeStore(store).replace_state(
            state={"active": [{"id": "a", "name": "A"}], "pending": [], "rejected": []},
            tombstones={},
            reason="seed",
        )
        store.set_authority_mode("sourceRegistry", "json", reason="legacy")
    paths = _paths(data_dir)
    save_json_atomic(paths["active"], [{"id": "a", "name": "A"}])
    save_json_atomic(paths["pending"], [])
    save_json_atomic(paths["rejected"], [])
    save_json_atomic(paths["tombstones"], {})
    old = time.time() - 3600
    for candidate in data_dir.glob("source-registry-*"):
        if candidate.is_file():
            os.utime(candidate, (old, old))

    result = move_json_authority_to_sqlite(
        data_dir,
        load_state=lambda: {"active": [], "pending": [], "rejected": []},
        load_tombstones=lambda: {},
        now_iso="2026-12-24T10:00:00Z",
    )

    assert result["applied"] is False
    assert result["reason"] == "export_not_newer_than_generation"
    with BaluffoStore(data_dir, defer_maintenance=True) as store:
        assert store.get_authority_modes()["sourceRegistry"] == "json"


def test_startup_hook_logs_the_move_once(tmp_path: Path) -> None:
    fixture = _fixture(tmp_path)
    logs: list[tuple[str, str, dict[str, Any]]] = []

    class _RuntimeConfig:
        data_dir = fixture["data_dir"]

    class _Root:
        RUNTIME_CONFIG = _RuntimeConfig()
        now_iso = staticmethod(lambda: "2026-12-24T10:00:00Z")

        def bridge_log(self, level: str, event: str, **fields: Any) -> None:
            logs.append((level, event, fields))

        def RegistryService(self, **kwargs: Any) -> Any:  # noqa: N802
            from src.bridge.registry_service import RegistryService

            return RegistryService(**kwargs)

        @staticmethod
        def RegistryPaths(**kwargs: Any) -> Any:  # noqa: N802
            from src.bridge.registry_service import RegistryPaths

            return RegistryPaths(**kwargs)

        ACTIVE_PATH = fixture["paths"]["active"]
        PENDING_PATH = fixture["paths"]["pending"]
        REJECTED_PATH = fixture["paths"]["rejected"]
        BRIDGE_SERVICES = type(
            "Services",
            (),
            {
                "registry_service": None,
                "registry_service_paths": None,
                "registry_service_lock": __import__("threading").Lock(),
            },
        )()
        DEFAULT_STUDIO_SOURCE_REGISTRY = [
            {"id": "active-1", "name": "Active 1", "adapter": "static"}
        ]

        @staticmethod
        def normalize_manual_static_studio_fields(row: dict[str, Any]) -> dict[str, Any]:
            return row

    root = _Root()
    _run_startup_seed_sync(root)
    _run_startup_seed_sync(root)

    moved = [entry for entry in logs if entry[1] == "registry_sqlite_authority_moved"]
    assert len(moved) == 1, logs
    assert moved[0][2]["activeCount"] == 2
    assert moved[0][2]["pendingCount"] == 1
    with BaluffoStore(fixture["data_dir"], defer_maintenance=True) as store:
        assert store.get_authority_modes()["sourceRegistry"] == "sqlite"
