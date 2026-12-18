"""Concurrent-change reload scope for automatic sheet cleanup."""

from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path
from typing import Any

from src.bridge import source_registry_sheet_cleanup as sheet_cleanup_mod
from tests.admin.test_admin_bridge_automatic_sheet_cleanup import _seed_fixture


def test_automatic_cleanup_reloads_concurrent_change_outside_lock(
    admin_bridge_entrypoint_root: Path, monkeypatch: Any
) -> None:
    _seed_fixture(admin_bridge_entrypoint_root)
    lock_held = {"value": False}
    reloads_while_locked: list[int] = []
    state_load_calls: list[int] = []
    mutated = [False]
    real_lock = sheet_cleanup_mod.source_registry_write_lock

    @contextmanager
    def mutating_lock(*args: Any, **kwargs: Any):
        if not mutated[0]:
            mutated[0] = True
            active = admin_bridge_entrypoint_root / "source-registry-active.json"
            active.write_text(active.read_text(encoding="utf-8") + "\n", encoding="utf-8")
        with real_lock(*args, **kwargs):
            lock_held["value"] = True
            try:
                yield
            finally:
                lock_held["value"] = False

    original_state_or_error = sheet_cleanup_mod._state_or_error  # noqa: SLF001

    def counting_state_or_error(data_dir: Path, **kwargs: Any) -> Any:
        state_load_calls.append(1)
        if lock_held["value"]:
            reloads_while_locked.append(1)
        return original_state_or_error(data_dir, **kwargs)

    monkeypatch.setattr(sheet_cleanup_mod, "source_registry_write_lock", mutating_lock)
    monkeypatch.setattr(sheet_cleanup_mod, "_state_or_error", counting_state_or_error)

    status, receipt = sheet_cleanup_mod.cleanup_sheet_metadata_automatic(
        admin_bridge_entrypoint_root
    )

    assert status == 0
    assert receipt["applied"] is True
    assert receipt["changedCount"] == 5
    assert len(state_load_calls) == 2
    assert reloads_while_locked == []
