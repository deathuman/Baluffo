from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest

from src.bridge import admin_task_runtime
from src.jobs import lifecycle_removal_owner


def test_startup_repair_wrapper_logs_failure_and_reports_metric_fields(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail_repair(*_args: object, **_kwargs: object) -> dict[str, object]:
        raise RuntimeError("repair exploded")

    monkeypatch.setattr(
        lifecycle_removal_owner, "repair_lifecycle_tombstones_on_startup", fail_repair
    )
    events: list[tuple[str, str, dict[str, object]]] = []
    root_mod = SimpleNamespace(
        now_iso=lambda: "2026-12-24T00:00:00+00:00",
        bridge_log=lambda level, event, **fields: events.append((level, event, fields)),
    )

    result = admin_task_runtime._run_startup_lifecycle_tombstone_repair(root_mod, tmp_path)

    assert result == {"applied": False, "reason": "failed", "error": "repair exploded"}
    assert events == [
        (
            "warn",
            "jobs_lifecycle_tombstone_repair_startup_failed",
            {"error": "repair exploded"},
        )
    ]
    assert admin_task_runtime._startup_lifecycle_tombstone_repair_fields(result) == {
        "applied": False,
        "reason": "failed",
        "closedCount": 0,
        "tombstonesWritten": 0,
        "tombstonesRemoved": 0,
        "likelyRemovedWithoutTombstoneBefore": 0,
        "activeMissingFromDbBefore": 0,
        "archivedWithTombstoneBefore": 0,
        "likelyRemovedWithoutTombstoneAfter": 0,
        "activeMissingFromDbAfter": 0,
        "archivedWithTombstoneAfter": 0,
        "backupDir": "",
    }
