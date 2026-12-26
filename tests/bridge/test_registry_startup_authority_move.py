"""One-time startup move from JSON authority to SQLite authority."""

from __future__ import annotations

import os
import sqlite3
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest

from src import source_registry_publish as publish_module
from src.bridge import admin_task_runtime
from src.bridge.admin_task_runtime import (
    SourceRegistryAuthorityMoveRefusedError,
    _run_startup_sqlite_authority_move,
)
from src.source_registry_io import load_json_array, load_json_object, save_json_atomic
from src.source_registry_io_save import quarantine_registry_storage
from src.source_registry_publish import (
    STALE_SQLITE_TOMBSTONE_IDS,
    move_json_authority_to_sqlite,
    repair_json_export_from_authority,
)
from src.source_registry_write_lock import (
    SourceRegistryWriteRefusedError,
    clear_source_registry_write_refusal,
)
from src.storage import baluffo_store as baluffo_store_module
from src.storage.baluffo_store import DEFAULT_DB_NAME, BaluffoStore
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


def _forbid_lock(lock_calls: list[str]) -> Any:
    def fail_lock(*_args: Any, **_kwargs: Any) -> Any:
        lock_calls.append("lock")
        raise AssertionError("warm SQLite move must not acquire the registry write lock")

    return fail_lock


def test_confirmed_sqlite_start_skips_registry_write_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_dir = tmp_path / "data"
    with BaluffoStore(data_dir, defer_maintenance=True):
        pass
    lock_calls: list[str] = []
    monkeypatch.setattr(publish_module, "source_registry_write_lock", _forbid_lock(lock_calls))

    def unexpected_load() -> dict[str, Any]:
        raise AssertionError("warm SQLite no-op must not load legacy JSON")

    result = move_json_authority_to_sqlite(
        data_dir,
        load_state=unexpected_load,
        load_tombstones=unexpected_load,
        now_iso="2026-12-24T10:00:00Z",
    )

    assert result == {"applied": False, "reason": "already_sqlite", "authorityMode": "sqlite"}
    assert lock_calls == []


def test_json_to_sqlite_race_before_lock_rechecks_mode_inside_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fixture = _fixture(tmp_path)
    data_dir = fixture["data_dir"]
    real_lock = publish_module.source_registry_write_lock
    lock_entries: list[str] = []

    @contextmanager
    def racing_lock(data_dir_arg: Path | str, *, timeout_s: float | None = None) -> Iterator[None]:
        with BaluffoStore(Path(data_dir_arg), defer_maintenance=True) as store:
            store.set_authority_mode("sourceRegistry", "sqlite", reason="raced switch")
        lock_entries.append("entered")
        with real_lock(data_dir_arg, timeout_s=timeout_s):
            yield

    monkeypatch.setattr(publish_module, "source_registry_write_lock", racing_lock)
    files_before = _registry_files_snapshot(data_dir)
    backups_before = sorted(data_dir.glob("source-registry-sqlite-move-backup-*"))

    def unexpected_load() -> dict[str, Any]:
        raise AssertionError("legacy JSON must not load after the raced SQLite switch")

    result = move_json_authority_to_sqlite(
        data_dir,
        load_state=unexpected_load,
        load_tombstones=unexpected_load,
        now_iso="2026-12-24T10:00:00Z",
    )

    assert result["applied"] is False
    assert result["reason"] == "already_sqlite"
    assert result["authorityMode"] == "sqlite"
    assert lock_entries == ["entered"]
    assert _registry_files_snapshot(data_dir) == files_before
    assert sorted(data_dir.glob("source-registry-sqlite-move-backup-*")) == backups_before
    with BaluffoStore(data_dir, defer_maintenance=True) as store:
        assert store.get_authority_modes()["sourceRegistry"] == "sqlite"
        assert SourceRegistryRuntimeStore(store).current_generation() == fixture["old_generation"]


def test_metadata_read_failure_does_not_verify_sqlite_noop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_dir = tmp_path / "data"
    with BaluffoStore(data_dir, defer_maintenance=True):
        pass
    lock_calls: list[str] = []

    def failing_mode_read(*_args: Any, **_kwargs: Any) -> str:
        raise sqlite3.OperationalError("authority metadata unavailable")

    monkeypatch.setattr(publish_module, "source_registry_write_lock", _forbid_lock(lock_calls))
    monkeypatch.setattr(publish_module, "read_authority_mode_readonly", failing_mode_read)

    with pytest.raises(sqlite3.OperationalError, match="authority metadata unavailable"):
        move_json_authority_to_sqlite(
            data_dir,
            load_state=lambda: {},
            load_tombstones=lambda: {},
            now_iso="2026-12-24T10:00:00Z",
        )

    assert lock_calls == []


@pytest.mark.parametrize("missing", ["schema", "row", "partial"])
def test_missing_authority_metadata_initializes_and_rechecks_under_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, missing: str
) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    db_path = data_dir / DEFAULT_DB_NAME
    if missing == "schema":
        sqlite3.connect(db_path).close()
    elif missing == "row":
        with BaluffoStore(data_dir, defer_maintenance=True):
            pass
        conn = sqlite3.connect(db_path)
        try:
            conn.execute("DELETE FROM storage_authority_modes WHERE surface = 'sourceRegistry'")
            conn.commit()
        finally:
            conn.close()
    else:
        conn = sqlite3.connect(db_path)
        try:
            conn.execute(
                "CREATE TABLE storage_authority_modes (surface TEXT PRIMARY KEY, "
                "mode TEXT NOT NULL, reason TEXT NOT NULL DEFAULT '', updated_at TEXT NOT NULL)"
            )
            conn.execute(
                "INSERT INTO storage_authority_modes(surface, mode, reason, updated_at) "
                "VALUES ('sourceRegistry', 'sqlite', 'fixture', '2026-12-24T00:00:00Z')"
            )
            conn.commit()
        finally:
            conn.close()
    real_lock = publish_module.source_registry_write_lock
    lock_entries: list[str] = []

    @contextmanager
    def recording_lock(
        data_dir_arg: Path | str, *, timeout_s: float | None = None
    ) -> Iterator[None]:
        lock_entries.append(str(Path(data_dir_arg).resolve()))
        with real_lock(data_dir_arg, timeout_s=timeout_s):
            yield

    monkeypatch.setattr(publish_module, "source_registry_write_lock", recording_lock)
    result = move_json_authority_to_sqlite(
        data_dir,
        load_state=lambda: {"active": [], "pending": [], "rejected": []},
        load_tombstones=lambda: {},
        now_iso="2026-12-24T10:00:00Z",
    )

    assert result == {"applied": False, "reason": "already_sqlite", "authorityMode": "sqlite"}
    assert lock_entries == [str(data_dir.resolve())]
    conn = sqlite3.connect(db_path)
    try:
        migrations = {str(row[0]) for row in conn.execute("SELECT version FROM schema_migrations")}
        tables = {
            str(row[0])
            for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
        }
        mode_row = conn.execute(
            "SELECT mode FROM storage_authority_modes WHERE surface = 'sourceRegistry'"
        ).fetchone()
    finally:
        conn.close()
    assert {"001", "008", "009"}.issubset(migrations)
    assert {
        "source_registry_state",
        "source_registry_rows",
        "source_registry_tombstones",
    }.issubset(tables)
    assert mode_row is not None and mode_row[0] == "sqlite"


def test_absent_database_returns_before_mode_probe_or_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    calls: list[str] = []

    def forbidden(name: str) -> Any:
        def fail(*_args: Any, **_kwargs: Any) -> Any:
            calls.append(name)
            raise AssertionError(f"{name} must not run without a database")

        return fail

    monkeypatch.setattr(publish_module, "read_authority_mode_readonly", forbidden("probe"))
    monkeypatch.setattr(publish_module, "source_registry_write_lock", forbidden("lock"))

    result = move_json_authority_to_sqlite(
        data_dir,
        load_state=lambda: {},
        load_tombstones=lambda: {},
        now_iso="2026-12-24T10:00:00Z",
    )

    assert result == {"applied": False, "reason": "no_sqlite_store"}
    assert calls == []
    assert not (data_dir / DEFAULT_DB_NAME).exists()


def _startup_root(
    fixture: dict[str, Any],
) -> tuple[Any, list[tuple[str, str, dict[str, Any]]]]:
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
                "registry_service_lock": threading.Lock(),
            },
        )()
        DEFAULT_STUDIO_SOURCE_REGISTRY = [
            {"id": "active-1", "name": "Active 1", "adapter": "static"}
        ]

        @staticmethod
        def normalize_manual_static_studio_fields(row: dict[str, Any]) -> dict[str, Any]:
            return row

    return _Root(), logs


def _registry_files_snapshot(data_dir: Path) -> dict[str, bytes]:
    return {
        path.name: path.read_bytes()
        for path in data_dir.glob("source-registry-*")
        if path.is_file()
    }


def test_startup_hook_logs_the_move_once(tmp_path: Path) -> None:
    fixture = _fixture(tmp_path)
    root, logs = _startup_root(fixture)
    first = _run_startup_sqlite_authority_move(root, fixture["data_dir"])
    second = _run_startup_sqlite_authority_move(root, fixture["data_dir"])

    assert first["applied"] is True
    assert second["applied"] is False
    assert second["reason"] == "already_sqlite"
    assert second["authorityMode"] == "sqlite"
    moved = [entry for entry in logs if entry[1] == "registry_sqlite_authority_moved"]
    assert len(moved) == 1, logs
    assert moved[0][2]["activeCount"] == 2
    assert moved[0][2]["pendingCount"] == 1
    with BaluffoStore(fixture["data_dir"], defer_maintenance=True) as store:
        assert store.get_authority_modes()["sourceRegistry"] == "sqlite"


def test_startup_authority_move_owner_refuses_no_exports_without_writes(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    with BaluffoStore(data_dir, defer_maintenance=True) as store:
        store.set_authority_mode("sourceRegistry", "json", reason="legacy")
    fixture: dict[str, Any] = {"data_dir": data_dir, "paths": _paths(data_dir)}
    root, logs = _startup_root(fixture)
    before = _registry_files_snapshot(data_dir)
    try:
        with pytest.raises(SourceRegistryAuthorityMoveRefusedError, match="no_registry_exports"):
            _run_startup_sqlite_authority_move(root, data_dir)
        assert _registry_files_snapshot(data_dir) == before
        assert not list(data_dir.glob("source-registry-sqlite-move-backup-*"))
        with BaluffoStore(data_dir, defer_maintenance=True) as store:
            assert store.get_authority_modes()["sourceRegistry"] == "json"
        assert any(
            entry[1] == "registry_sqlite_authority_move_failed"
            and entry[2].get("reason") == "no_registry_exports"
            for entry in logs
        )
        with pytest.raises(SourceRegistryWriteRefusedError):
            save_json_atomic(fixture["paths"]["active"], [{"id": "blocked"}])
        assert _registry_files_snapshot(data_dir) == before
    finally:
        clear_source_registry_write_refusal(data_dir)


def test_startup_authority_move_owner_refuses_unexpected_mode_without_writes(
    tmp_path: Path,
) -> None:
    fixture = _fixture(tmp_path)
    data_dir = fixture["data_dir"]
    with BaluffoStore(data_dir, defer_maintenance=True) as store:
        store.set_authority_mode("sourceRegistry", "shadow", reason="unexpected mode fixture")
    root, logs = _startup_root(fixture)
    before = _registry_files_snapshot(data_dir)
    try:
        with pytest.raises(
            SourceRegistryAuthorityMoveRefusedError, match="unexpected_authority_mode"
        ):
            _run_startup_sqlite_authority_move(root, data_dir)
        assert _registry_files_snapshot(data_dir) == before
        with BaluffoStore(data_dir, defer_maintenance=True) as store:
            assert store.get_authority_modes()["sourceRegistry"] == "shadow"
        assert any(
            entry[1] == "registry_sqlite_authority_move_failed"
            and entry[2].get("reason") == "unexpected_authority_mode"
            and entry[2].get("authorityMode") == "shadow"
            for entry in logs
        )
        with pytest.raises(
            SourceRegistryAuthorityMoveRefusedError, match="unexpected_authority_mode"
        ):
            _run_startup_sqlite_authority_move(root, data_dir)
        assert _registry_files_snapshot(data_dir) == before
        with pytest.raises(SourceRegistryWriteRefusedError):
            save_json_atomic(fixture["paths"]["active"], [{"id": "blocked"}])
        with pytest.raises(SourceRegistryWriteRefusedError):
            quarantine_registry_storage(fixture["paths"]["active"], reason="blocked")
        approval_path = data_dir / "source-approval-state.json"
        with pytest.raises(SourceRegistryWriteRefusedError):
            save_json_atomic(approval_path, {})
        assert _registry_files_snapshot(data_dir) == before
        assert not approval_path.exists()
    finally:
        clear_source_registry_write_refusal(data_dir)


def test_startup_authority_move_owner_distinguishes_exception_phases(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for phase in ("before_switch", "after_switch"):
        case_dir = tmp_path / phase / "data"
        case_dir.mkdir(parents=True)
        fixture = _paths(case_dir)
        with BaluffoStore(case_dir, defer_maintenance=True) as store:
            store.set_authority_mode("sourceRegistry", "json", reason="legacy")
        fixture_map = {"data_dir": case_dir, "paths": fixture}
        root, logs = _startup_root(fixture_map)

        def fail_move(
            data_dir: Path,
            *,
            phase_name: str = phase,
            **_kwargs: Any,
        ) -> dict[str, Any]:
            if phase_name == "after_switch":
                with BaluffoStore(Path(data_dir), defer_maintenance=True) as store:
                    store.set_authority_mode("sourceRegistry", "sqlite", reason="simulated switch")
            raise RuntimeError(f"boom {phase_name}")

        monkeypatch.setattr(admin_task_runtime, "move_json_authority_to_sqlite", fail_move)
        before = _registry_files_snapshot(case_dir)
        try:
            with pytest.raises(SourceRegistryAuthorityMoveRefusedError, match=phase):
                _run_startup_sqlite_authority_move(root, case_dir)
            assert _registry_files_snapshot(case_dir) == before
            assert any(
                entry[1] == "registry_sqlite_authority_move_failed"
                and entry[2].get("phase") == phase
                and entry[2].get("reason") == f"exception_{phase}"
                for entry in logs
            )
            with pytest.raises(SourceRegistryWriteRefusedError):
                save_json_atomic(fixture["active"], [{"id": "blocked"}])
        finally:
            clear_source_registry_write_refusal(case_dir)


def test_startup_authority_move_owner_refuses_metadata_read_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fixture = _fixture(tmp_path)
    data_dir = fixture["data_dir"]
    root, logs = _startup_root(fixture)

    def failing_mode_read(*_args: Any, **_kwargs: Any) -> str:
        raise sqlite3.OperationalError("authority metadata unavailable")

    monkeypatch.setattr(publish_module, "read_authority_mode_readonly", failing_mode_read)
    monkeypatch.setattr(baluffo_store_module, "read_authority_mode_readonly", failing_mode_read)
    before = _registry_files_snapshot(data_dir)
    try:
        with pytest.raises(
            SourceRegistryAuthorityMoveRefusedError, match="authority metadata unavailable"
        ):
            _run_startup_sqlite_authority_move(root, data_dir)
        assert _registry_files_snapshot(data_dir) == before
        assert any(
            entry[1] == "registry_sqlite_authority_move_failed"
            and entry[2].get("phase") == "unknown_switch_state"
            and entry[2].get("reason") == "exception_unknown_switch_state"
            for entry in logs
        )
        with pytest.raises(SourceRegistryWriteRefusedError):
            save_json_atomic(fixture["paths"]["active"], [{"id": "blocked"}])
    finally:
        clear_source_registry_write_refusal(data_dir)
