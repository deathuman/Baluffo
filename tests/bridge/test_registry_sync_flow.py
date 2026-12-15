"""Auto-sync push reasons for registry and discovery mutations."""

from __future__ import annotations

import pytest

from src.bridge.registry_sync_flow import maybe_trigger_auto_sync_push


@pytest.mark.parametrize(
    "reason",
    ["discovery_completed", "discovery_pending_restage", "discovery_pending_update"],
)
def test_discovery_persistence_reasons_start_auto_sync_push(reason: str) -> None:
    started: list[tuple[str, dict[str, object]]] = []

    def start_sync_task(direction: str, **kwargs: object) -> dict[str, object]:
        started.append((direction, kwargs))
        return {"started": True}

    assert maybe_trigger_auto_sync_push(
        reason,
        sync_guard=lambda: None,
        sync_task_running=lambda: False,
        start_sync_task=start_sync_task,
    )
    assert started == [("push", {"reason": reason, "automatic": True})]
