"""Terminal task rows pruned from SQLite leave active and event-only rows alone."""

from __future__ import annotations

from src.storage import BaluffoStore, TaskRuntimeStore
from tests.helpers.temp_paths import workspace_tmpdir


def test_task_runtime_store_prune_terminal_task_runs_keeps_active_and_event_only() -> None:
    with workspace_tmpdir("task-runtime-store-prune") as data_dir:
        with BaluffoStore(data_dir) as store:
            runtime = TaskRuntimeStore(store, now_iso=lambda: "2026-05-12T10:00:00+00:00")
            runtime.upsert_task_runs(
                [
                    {
                        "runId": "fetch_done",
                        "taskType": "fetch",
                        "status": "succeeded",
                        "startedAt": "2026-05-12T09:00:00+00:00",
                        "finishedAt": "2026-05-12T09:05:00+00:00",
                    },
                    {
                        "runId": "fetch_active",
                        "taskType": "fetch",
                        "status": "running",
                        "startedAt": "2026-05-12T09:10:00+00:00",
                    },
                ]
            )
            runtime.append_task_event(
                {
                    "runId": "fetch_event_only",
                    "taskType": "fetch",
                    "message": "still live",
                }
            )

            deleted = runtime.prune_terminal_task_runs({("fetch", "fetch_active")})

            assert deleted == 1
            recent_ids = {row["runId"] for row in runtime.recent_task_runs()}
            assert "fetch_done" not in recent_ids
            assert "fetch_event_only" in recent_ids
            assert [row["runId"] for row in runtime.current_task_runs()] == ["fetch_active"]
            assert [event["runId"] for event in runtime.task_events()] == ["fetch_event_only"]
