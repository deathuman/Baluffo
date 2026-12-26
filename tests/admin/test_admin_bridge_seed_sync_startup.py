"""Bridge startup applies the Riot/11 Bit seed sync without blocking startup."""

from __future__ import annotations

import json
import os
import time
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

import pytest

from src import admin_bridge
from src.bridge import admin_task_runtime
from src.bridge import source_registry_seed_sync as seed_sync
from src.bridge.admin_task_runtime import SourceRegistryAuthorityMoveRefusedError
from src.bridge.registry_tombstones import load_tombstones
from src.bridge.storage_health import close_storage_stores, get_storage_store
from src.source_registry import load_json_array, save_json_atomic
from src.source_registry_write_lock import (
    SourceRegistryWriteRefusedError,
    clear_source_registry_write_refusal,
)
from src.storage.source_registry_runtime import SourceRegistryRuntimeStore

RIOT_STATIC_ID = "static:listing_url:https://www.riotgames.com/en/work-with-us"
BIT11_STATIC_ID = "static:listing_url:https://11bitstudios.com/jobs/"


def _seed_legacy_registry(root: Path) -> None:
    active = [
        {
            "id": RIOT_STATIC_ID,
            "name": "Riot Games (Sheet)",
            "adapter": "static",
            "studio": "Riot Games",
            "registryState": "active",
            "listing_url": "https://www.riotgames.com/en/work-with-us",
        },
        {
            "id": seed_sync.BIT11_RECRUITEE_ID,
            "name": "11bitstudios.recruitee.com (recruitee)",
            "adapter": "recruitee",
            "studio": "11bitstudios.recruitee.com",
            "registryState": "active",
            "api_url": "https://11bitstudios.recruitee.com/api/offers/",
            "careersUrl": "https://11bitstudios.recruitee.com/api/offers/",
        },
        {
            "id": BIT11_STATIC_ID,
            "name": "11 Bit Studios (Sheet)",
            "adapter": "static",
            "studio": "11 Bit Studios",
            "registryState": "active",
            "listing_url": "https://11bitstudios.com/jobs/",
        },
    ]
    pending = [
        {
            "id": "static:listing_url:https://careers.11bitstudios.com",
            "name": "11bit Studios (Manual Website)",
            "adapter": "static",
            "studio": "11bit Studios",
            "registryState": "pending",
            "listing_url": "https://careers.11bitstudios.com",
        }
    ]
    for path in root.glob("source-registry-*"):
        if path.is_file():
            path.unlink()
    (root / "source-registry-active.json").write_text(json.dumps(active), encoding="utf-8")
    (root / "source-registry-pending.json").write_text(json.dumps(pending), encoding="utf-8")
    (root / "source-registry-rejected.json").write_text("[]\n", encoding="utf-8")
    get_storage_store(root).set_authority_mode("sourceRegistry", "json", reason="test fixture")


def test_startup_runs_seed_sync_before_sheet_cleanup_and_logs_it(
    admin_bridge_entrypoint_root: Path,
) -> None:
    _seed_legacy_registry(admin_bridge_entrypoint_root)
    events: list[tuple[str, str]] = []

    with (
        mock.patch(
            "src.bridge.admin_task_runtime.cleanup_runtime_evidence_journals",
            return_value={"checked": 0, "quarantined": [], "errors": []},
        ),
        mock.patch(
            "src.bridge.admin_task_runtime.compact_registry_journals",
            return_value={"checked": 0, "compacted": [], "errors": []},
        ),
        mock.patch.object(admin_bridge, "cleanup_stale_startup_tasks", return_value={}),
        mock.patch.object(admin_bridge, "schedule_startup_sync_pull", return_value={}),
        mock.patch.object(
            admin_bridge,
            "bridge_log",
            side_effect=lambda level, message, **_fields: events.append((level, message)),
        ),
        mock.patch.object(
            admin_bridge.admin_entrypoint_services_mod,
            "get_pipeline_schedule_service",
            return_value=mock.Mock(
                start_background_polling=mock.Mock(return_value={"started": False})
            ),
        ),
        mock.patch.object(
            admin_bridge,
            "_get_discovery_service",
            return_value=mock.Mock(drain_pending_registry_reconciliation=mock.Mock(return_value=0)),
        ),
        mock.patch.object(
            admin_task_runtime,
            "move_json_authority_to_sqlite",
            wraps=admin_task_runtime.move_json_authority_to_sqlite,
        ) as move_spy,
    ):
        result = admin_bridge.on_bridge_started()

    assert move_spy.call_count == 1
    seed_result = result["seedSync"]
    # Startup moves legacy JSON authority to SQLite first, so the retired
    # JSON-only seed sync is skipped on SQLite authority.
    assert seed_result["status"] == "skipped"
    assert seed_result["sqliteAuthorityMove"]["applied"] is True
    assert result["sheetCleanup"]["status"] == "skipped"
    assert events.count(("info", "registry_sqlite_authority_moved")) == 1
    assert (
        get_storage_store(admin_bridge_entrypoint_root).get_authority_modes()["sourceRegistry"]
        == "sqlite"
    )
    metrics = admin_bridge.read_startup_metrics(limit=200)
    steps = [
        row["payload"]["step"]
        for row in metrics
        if row.get("event") == "desktop_bridge_startup_step_finished" and row.get("payload")
    ]
    assert "registry_sqlite_authority_move" in steps
    assert "lifecycle_tombstone_repair" in steps
    assert steps.index("registry_sqlite_authority_move") < steps.index("registry_seed_sync")
    assert steps.index("registry_seed_sync") < steps.index("registry_sheet_cleanup")

    active = load_json_array(admin_bridge_entrypoint_root / "source-registry-active.json", [])
    assert {row["id"] for row in active} == {
        RIOT_STATIC_ID,
        BIT11_STATIC_ID,
        seed_sync.BIT11_RECRUITEE_ID,
    }
    pending = load_json_array(admin_bridge_entrypoint_root / "source-registry-pending.json", [])
    assert {row["id"] for row in pending} == {"static:listing_url:https://careers.11bitstudios.com"}
    tombstones = load_tombstones(admin_bridge_entrypoint_root / seed_sync.TOMBSTONES_FILENAME)
    assert tombstones == {}


def test_startup_seed_sync_helper_contains_errors_and_logs_warning() -> None:
    events: list[tuple[str, str]] = []
    root_mod = SimpleNamespace(
        RUNTIME_CONFIG=SimpleNamespace(data_dir=Path("unused")),
        now_iso=lambda: "2026-12-18T12:00:00+00:00",
        bridge_log=lambda level, message, **_fields: events.append((level, message)),
    )
    with mock.patch.object(admin_task_runtime, "run_seed_sync", side_effect=OSError("disk down")):
        result = admin_task_runtime._run_startup_seed_sync(root_mod, {})  # noqa: SLF001
    assert result["ok"] is False
    assert result["status"] == "failed"
    assert result["errorCode"] == "startup_seed_sync_failed"
    assert ("warn", "registry_seed_sync_startup_failed") in events


def test_startup_seed_sync_helper_logs_skipped_authority() -> None:
    events: list[tuple[str, str]] = []
    root_mod = SimpleNamespace(
        RUNTIME_CONFIG=SimpleNamespace(data_dir=Path("unused")),
        now_iso=lambda: "2026-12-18T12:00:00+00:00",
        bridge_log=lambda level, message, **_fields: events.append((level, message)),
    )
    skipped = {
        "ok": True,
        "status": "skipped",
        "errorCode": "unsupported_authority",
        "error": "sqlite authority",
    }
    with mock.patch.object(admin_task_runtime, "run_seed_sync", return_value=skipped):
        result = admin_task_runtime._run_startup_seed_sync(root_mod, {})  # noqa: SLF001
    assert result["status"] == "skipped"
    assert ("info", "registry_seed_sync_startup_skipped") in events


def _refusal_startup_patches(
    later_calls: list[str], events: list[tuple[str, str, dict[str, object]]]
) -> list[Any]:
    def record(name: str, payload: dict[str, object]) -> Any:
        def side_effect(*_args: object, **_kwargs: object) -> dict[str, object]:
            later_calls.append(name)
            return payload

        return side_effect

    return [
        mock.patch(
            "src.bridge.admin_task_runtime.compact_registry_journals",
            side_effect=record(
                "registry_journal_compaction", {"checked": 0, "compacted": [], "errors": []}
            ),
        ),
        mock.patch(
            "src.bridge.admin_task_runtime.run_seed_sync",
            side_effect=record("registry_seed_sync", {"ok": True}),
        ),
        mock.patch(
            "src.bridge.admin_task_runtime.run_automatic_sheet_cleanup",
            side_effect=record("registry_sheet_cleanup", {"ok": True}),
        ),
        mock.patch.object(
            admin_bridge,
            "cleanup_stale_startup_tasks",
            side_effect=record("stale_task_cleanup", {}),
        ),
        mock.patch.object(
            admin_bridge,
            "schedule_startup_sync_pull",
            side_effect=record("startup_sync_schedule", {}),
        ),
        mock.patch.object(
            admin_bridge,
            "bridge_log",
            side_effect=lambda level, message, **fields: events.append((level, message, fields)),
        ),
        mock.patch.object(
            admin_bridge.admin_entrypoint_services_mod,
            "get_pipeline_schedule_service",
            return_value=mock.Mock(
                start_background_polling=mock.Mock(
                    side_effect=record("pipeline_schedule_polling", {"started": False})
                )
            ),
        ),
    ]


def _registry_snapshot(root: Path) -> dict[str, bytes]:
    return {
        path.name: path.read_bytes() for path in root.glob("source-registry-*") if path.is_file()
    }


def test_startup_refused_authority_move_stops_later_steps_and_blocks_writes(
    admin_bridge_entrypoint_root: Path,
) -> None:
    root = admin_bridge_entrypoint_root
    _seed_legacy_registry(root)
    store = get_storage_store(root)
    SourceRegistryRuntimeStore(store).replace_state(
        state={
            "active": [{"id": "stored", "name": "Stored", "adapter": "static"}],
            "pending": [],
            "rejected": [],
        },
        tombstones={},
        reason="newer_generation",
    )
    store.set_authority_mode("sourceRegistry", "json", reason="refusal fixture")
    old = time.time() - 3600
    for candidate in root.glob("source-registry-*"):
        if candidate.is_file():
            os.utime(candidate, (old, old))
    before = _registry_snapshot(root)
    later_calls: list[str] = []
    events: list[tuple[str, str, dict[str, object]]] = []
    stack = ExitStack()
    stack.enter_context(
        mock.patch(
            "src.bridge.admin_task_runtime.cleanup_runtime_evidence_journals",
            return_value={"checked": 0, "quarantined": [], "errors": []},
        )
    )
    for patcher in _refusal_startup_patches(later_calls, events):
        stack.enter_context(patcher)
    try:
        with stack:
            with pytest.raises(
                SourceRegistryAuthorityMoveRefusedError,
                match="export_not_newer_than_generation",
            ):
                admin_bridge.on_bridge_started()
        assert later_calls == []
        assert _registry_snapshot(root) == before
        assert store.get_authority_modes()["sourceRegistry"] == "json"
        assert not list(root.glob("source-registry-sqlite-move-backup-*"))
        assert any(
            level == "warn"
            and message == "registry_sqlite_authority_move_failed"
            and fields.get("reason") == "export_not_newer_than_generation"
            for level, message, fields in events
        )
        active_path = root / "source-registry-active.json"
        with pytest.raises(
            SourceRegistryWriteRefusedError, match="source registry writes are refused"
        ):
            save_json_atomic(active_path, [{"id": "blocked", "name": "Blocked"}])
        assert active_path.read_bytes() == before["source-registry-active.json"]
    finally:
        clear_source_registry_write_refusal(root)
        close_storage_stores()


def test_startup_explicit_move_exception_stops_later_steps_and_blocks_writes(
    admin_bridge_entrypoint_root: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = admin_bridge_entrypoint_root
    _seed_legacy_registry(root)
    before = _registry_snapshot(root)
    later_calls: list[str] = []
    events: list[tuple[str, str, dict[str, object]]] = []

    def fail_move(*_args: object, **_kwargs: object) -> None:
        raise RuntimeError("move exploded before switch")

    monkeypatch.setattr(admin_task_runtime, "move_json_authority_to_sqlite", fail_move)
    stack = ExitStack()
    stack.enter_context(
        mock.patch(
            "src.bridge.admin_task_runtime.cleanup_runtime_evidence_journals",
            return_value={"checked": 0, "quarantined": [], "errors": []},
        )
    )
    for patcher in _refusal_startup_patches(later_calls, events):
        stack.enter_context(patcher)
    try:
        with stack:
            with pytest.raises(
                SourceRegistryAuthorityMoveRefusedError,
                match="before_switch.*move exploded before switch",
            ):
                admin_bridge.on_bridge_started()
        assert later_calls == []
        assert _registry_snapshot(root) == before
        assert get_storage_store(root).get_authority_modes()["sourceRegistry"] == "json"
        assert any(
            level == "warn"
            and message == "registry_sqlite_authority_move_failed"
            and fields.get("reason") == "exception_before_switch"
            and fields.get("phase") == "before_switch"
            for level, message, fields in events
        )
        active_path = root / "source-registry-active.json"
        with pytest.raises(SourceRegistryWriteRefusedError):
            save_json_atomic(active_path, [{"id": "blocked"}])
        assert active_path.read_bytes() == before["source-registry-active.json"]
    finally:
        clear_source_registry_write_refusal(root)
        close_storage_stores()
