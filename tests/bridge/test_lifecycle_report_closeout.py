import json
from pathlib import Path

from tests.bridge._lifecycle_reaper_support import _save_json, build_lifecycle
from tests.bridge._lifecycle_reaper_support import reap as _reap


def _pipeline_with_stale_fetch_row(tmp_path: Path) -> None:
    _save_json(
        tmp_path / "admin-task-lifecycle.json",
        {
            "schemaVersion": 1,
            "updatedAt": "2026-12-15T01:20:00+00:00",
            "rows": [
                {
                    "runId": "pipeline_1",
                    "taskType": "pipeline",
                    "status": "running",
                    "stage": "fetch",
                    "ownerKind": "pipeline",
                    "startedAt": "2026-12-15T00:10:40+00:00",
                    "heartbeatAt": "2026-12-15T01:20:00+00:00",
                },
                {
                    "runId": "fetch_1",
                    "taskType": "fetch",
                    "status": "running",
                    "stage": "pipeline_owned",
                    "ownerKind": "process",
                    "ownerPid": 4242,
                    "parentRunId": "pipeline_1",
                    "parentTaskType": "pipeline",
                    "startedAt": "2026-12-15T00:10:59+00:00",
                    "heartbeatAt": "2026-12-15T00:19:56+00:00",
                    "summary": {"outputCount": 0},
                },
            ],
        },
    )
    _save_json(
        tmp_path / "admin-run-history.json",
        [
            {
                "runId": "fetch_1",
                "type": "fetch",
                "status": "started",
                "startedAt": "2026-12-15T00:10:59+00:00",
                "finishedAt": "",
            }
        ],
    )


def test_reaper_closes_fetch_row_from_terminal_report_instead_of_orphaning(
    tmp_path: Path,
) -> None:
    """Order: fetch report terminal, then the orphan check ticks past the lease."""
    _pipeline_with_stale_fetch_row(tmp_path)
    _save_json(
        tmp_path / "jobs-fetch-report.json",
        {
            "runId": "fetch_1",
            "finishedAt": "2026-12-15T01:17:13+00:00",
            "status": "ok",
            "summary": {"outputCount": 4200, "sourceCount": 10},
            "taskProgress": {"active": True, "phaseKey": "completed", "ratio": 1.0},
        },
    )

    result = _reap(
        tmp_path,
        pid_is_running=lambda pid: pid == 4242,
        now_iso=lambda: "2026-12-15T01:20:20+00:00",
        startup=False,
    )

    assert result["orphaned"] == 0
    rows = {
        row["runId"]: row
        for row in json.loads((tmp_path / "admin-task-lifecycle.json").read_text(encoding="utf-8"))[
            "rows"
        ]
    }
    fetch_row = rows["fetch_1"]
    assert fetch_row["status"] == "succeeded"
    assert fetch_row["terminalReason"] == "completed"
    assert fetch_row["finishedAt"] == "2026-12-15T01:17:13+00:00"
    assert fetch_row["summary"]["outputCount"] == 4200
    assert "orphanReason" not in fetch_row["summary"]
    assert rows["pipeline_1"]["status"] == "running"
    history = json.loads((tmp_path / "admin-run-history.json").read_text(encoding="utf-8"))
    assert history[0]["status"] == "ok"
    assert history[0]["finishedAt"] == "2026-12-15T01:17:13+00:00"


def test_reaper_keeps_child_of_live_pipeline_running_past_lease(tmp_path: Path) -> None:
    """Order: orphan check ticks before the report terminal, then fetch finishes ok."""
    _pipeline_with_stale_fetch_row(tmp_path)
    _save_json(
        tmp_path / "jobs-fetch-report.json",
        {
            "runId": "fetch_1",
            "finishedAt": "",
            "summary": {"outputCount": 0},
            "taskProgress": {"active": True, "phaseKey": "writing_outputs"},
        },
    )

    result = _reap(
        tmp_path,
        pid_is_running=lambda pid: pid == 4242,
        now_iso=lambda: "2026-12-15T01:19:56+00:00",
        startup=False,
    )

    assert result["orphaned"] == 0
    assert result["reaped"] == []
    rows = {
        row["runId"]: row
        for row in json.loads((tmp_path / "admin-task-lifecycle.json").read_text(encoding="utf-8"))[
            "rows"
        ]
    }
    assert rows["fetch_1"]["status"] == "running"
    assert "orphanReason" not in rows["fetch_1"]["summary"]

    # The pipeline's next wait step sees the terminal report and closes the row ok.
    lifecycle = build_lifecycle(tmp_path, now_iso=lambda: "2026-12-15T01:20:19+00:00")
    lifecycle.finish_run(
        "fetch_1",
        "fetch",
        finished_at="2026-12-15T01:17:13+00:00",
        terminal_reason="completed",
    )
    rows = {
        row["runId"]: row
        for row in json.loads((tmp_path / "admin-task-lifecycle.json").read_text(encoding="utf-8"))[
            "rows"
        ]
    }
    assert rows["fetch_1"]["status"] == "succeeded"
    assert rows["fetch_1"]["terminalReason"] == "completed"
