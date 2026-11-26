from __future__ import annotations

import threading

import pytest

from src.storage import BaluffoStore
from tests.helpers.temp_paths import workspace_tmpdir


def test_scheduled_retention_reports_its_own_start_not_the_previous_pass(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Admin reads this status before the worker publishes its first phase.

    Reusing the previous pass's record there reported that pass's `startedAt`
    and duration as the new one's, so a pass requested hours after the last one
    mirrored a task row that had already been "running" for hours.
    """
    release = threading.Event()

    with workspace_tmpdir("baluffo-store-retention-starting") as data_dir:
        with BaluffoStore(data_dir) as store:
            monkeypatch.setattr(store, "_run_runtime_retention", lambda **_: release.wait(5))
            store._last_retention = {
                **store._last_retention,
                "status": "ok",
                "phase": "complete",
                "stage": "complete",
                "startedAt": "2026-03-01T00:00:00+00:00",
                "completedAt": "2026-03-01T00:00:04+00:00",
                "durationMs": 4000,
                "elapsedMs": 4000,
                "deletedRunCount": 7,
                "deletedRowCount": 70,
            }

            assert store.schedule_runtime_retention(reason="admin-manual", force=True) is True
            live = store.runtime_retention_status()
            release.set()
            worker = store._retention_thread
            if worker is not None:
                worker.join(5)

    assert live["starting"] is True
    assert live["startedAt"]
    assert live["startedAt"] != "2026-03-01T00:00:00+00:00"
    assert live["completedAt"] == ""
    assert live["durationMs"] == 0
    assert live["elapsedMs"] == 0
    assert live["deletedRunCount"] == 0
    assert live["deletedRowCount"] == 0
