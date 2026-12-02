from __future__ import annotations

import json
import os
from pathlib import Path

from src.bridge.routes.get_routes import handle_get
from src.jobs.common.contracts_task_state import normalize_task_state_payload
from src.jobs.pipeline_bootstrap import build_pipeline_paths
from src.jobs.pipeline_runtime_summary import PipelineTaskRuntime
from src.jobs.pipeline_runtime_writers import make_task_state_writer
from src.pipeline_io import write_hot_text_if_changed
from tests.helpers.bridge_api import FakeDesktopLocalDataStore, FakeHandler, make_stub_bridge_api
from tests.helpers.jobs_rows import task_row


def _write_fetch_summary_artifacts(tmp_path: Path, *, sidecar: dict, task: dict) -> None:
    (tmp_path / "jobs-fetch-report-summary.json").write_text(json.dumps(sidecar), encoding="utf-8")
    (tmp_path / "jobs-fetch-tasks.json").write_text(json.dumps(task), encoding="utf-8")


def test_fetch_report_views_prefer_newer_active_task_state_over_stale_terminal_sidecar(
    tmp_path: Path,
) -> None:
    store = FakeDesktopLocalDataStore()
    api = make_stub_bridge_api(tmp_path, store)
    sidecar_path = tmp_path / "jobs-fetch-report-summary.json"
    sidecar_path.write_text(
        json.dumps(
            {
                "runId": "fetch_old",
                "status": "ok",
                "finishedAt": "2026-07-02T10:05:00Z",
                "summary": {"outputCount": 4, "sourceCount": 4, "failedSources": 4},
                "taskProgress": {
                    "active": False,
                    "phaseKey": "completed",
                    "counts": {"sourceCount": 4},
                },
            }
        ),
        encoding="utf-8",
    )
    task_path = tmp_path / "jobs-fetch-tasks.json"
    task_path.write_text(
        json.dumps(
            {
                "taskType": "fetch",
                "runId": "fetch_new",
                "startedAt": "2026-07-02T10:10:00Z",
                "status": "running",
                "active": True,
                "summary": {"outputCount": 1, "sourceCount": 11, "failedSources": 0},
                "taskProgress": {
                    "active": True,
                    "phaseKey": "initializing_runtime",
                    "phaseLabel": "Initializing fetch runtime",
                    "counts": {
                        "sourceCount": 11,
                        "resolvedSources": 1,
                        "outputCount": 1,
                    },
                },
                "workItems": [{"id": "source_a", "name": "Source A", "status": "running"}],
            }
        ),
        encoding="utf-8",
    )
    task_mtime_ns = task_path.stat().st_mtime_ns
    # The stale sidecar and terminal report are deliberately touched later: run
    # identity, not mtime, decides which artifact describes the active run.
    os.utime(sidecar_path, ns=(task_mtime_ns + 1_000_000, task_mtime_ns + 1_000_000))
    api.JOBS_FETCH_REPORT_PATH.write_text(
        json.dumps(
            {
                "runId": "fetch_old",
                "status": "ok",
                "startedAt": "2026-07-02T09:55:00Z",
                "finishedAt": "2026-07-02T10:05:00Z",
                "summary": {"outputCount": 4, "sourceCount": 4},
                "taskProgress": {
                    "active": False,
                    "phaseKey": "completed",
                    "counts": {"sourceCount": 4},
                },
            }
        ),
        encoding="utf-8",
    )
    os.utime(
        api.JOBS_FETCH_REPORT_PATH,
        ns=(task_mtime_ns + 2_000_000, task_mtime_ns + 2_000_000),
    )

    summary_handler = FakeHandler()
    assert (
        handle_get(
            summary_handler,
            api=api,
            path="/ops/fetch-report",
            query={"view": ["summary"]},
        )
        is True
    )
    summary_payload = summary_handler.sent[-1]["payload"]
    assert summary_payload["runId"] == "fetch_new"
    assert summary_payload["source"] == "jobs-fetch-tasks"
    assert summary_payload["taskProgress"]["phaseKey"] == "initializing_runtime"
    assert summary_payload["taskProgress"]["counts"]["sourceCount"] == 11

    live_handler = FakeHandler()
    assert (
        handle_get(
            live_handler,
            api=api,
            path="/ops/fetch-report",
            query={"view": ["live"]},
        )
        is True
    )
    live_payload = live_handler.sent[-1]["payload"]
    assert live_payload["runId"] == "fetch_new"
    assert [row["name"] for row in live_payload["sources"]] == ["Source A"]


def test_fetch_report_views_do_not_let_stale_active_task_shadow_newer_sidecar(
    tmp_path: Path,
) -> None:
    store = FakeDesktopLocalDataStore()
    api = make_stub_bridge_api(tmp_path, store)
    (tmp_path / "jobs-fetch-report-summary.json").write_text(
        json.dumps(
            {
                "runId": "fetch_new",
                "status": "running",
                "startedAt": "2026-07-02T10:10:00Z",
                "finishedAt": "",
                "summary": {"outputCount": 9},
                "taskProgress": {
                    "active": True,
                    "phaseKey": "executing_sources",
                    "counts": {"sourceCount": 9, "outputCount": 9},
                },
            }
        ),
        encoding="utf-8",
    )
    (tmp_path / "jobs-fetch-tasks.json").write_text(
        json.dumps(
            {
                "taskType": "fetch",
                "runId": "fetch_old",
                "startedAt": "2026-07-02T09:00:00Z",
                "status": "running",
                "active": True,
                "summary": {"outputCount": 1},
                "taskProgress": {
                    "active": True,
                    "phaseKey": "executing_sources",
                    "counts": {"sourceCount": 4, "outputCount": 1},
                },
                "workItems": [{"id": "old_source", "name": "Old Source", "status": "running"}],
            }
        ),
        encoding="utf-8",
    )

    summary_handler = FakeHandler()
    assert (
        handle_get(
            summary_handler,
            api=api,
            path="/ops/fetch-report",
            query={"view": ["summary"]},
        )
        is True
    )
    summary_payload = summary_handler.sent[-1]["payload"]
    assert summary_payload["runId"] == "fetch_new"
    assert summary_payload["source"] == "fetch-report-summary-artifact"
    assert summary_payload["sourceCount"] == 9

    live_handler = FakeHandler()
    assert (
        handle_get(
            live_handler,
            api=api,
            path="/ops/fetch-report",
            query={"view": ["live"]},
        )
        is True
    )
    live_payload = live_handler.sent[-1]["payload"]
    assert live_payload["runId"] == "fetch_new"
    assert live_payload["source"] == "fetch-report-summary-artifact"
    assert live_payload["sourceCount"] == 9
    assert live_payload["sources"] == []


def test_fetch_report_views_prefer_newer_terminal_task_over_older_terminal_sidecar(
    tmp_path: Path,
) -> None:
    store = FakeDesktopLocalDataStore()
    api = make_stub_bridge_api(tmp_path, store)
    (tmp_path / "jobs-fetch-report-summary.json").write_text(
        json.dumps(
            {
                "runId": "fetch_old",
                "status": "ok",
                "startedAt": "2026-07-02T09:55:00Z",
                "finishedAt": "2026-07-02T10:05:00Z",
                "summary": {"outputCount": 4, "sourceCount": 4},
                "taskProgress": {
                    "active": False,
                    "phaseKey": "completed",
                    "counts": {"sourceCount": 4, "outputCount": 4},
                },
            }
        ),
        encoding="utf-8",
    )
    (tmp_path / "jobs-fetch-tasks.json").write_text(
        json.dumps(
            {
                "taskType": "fetch",
                "runId": "fetch_new",
                "status": "ok",
                "active": False,
                "startedAt": "2026-07-02T10:10:00Z",
                "finishedAt": "2026-07-02T10:15:00Z",
                "summary": {"outputCount": 9, "sourceCount": 9},
                "taskProgress": {
                    "active": False,
                    "phaseKey": "completed",
                    "counts": {"sourceCount": 9, "outputCount": 9},
                },
            }
        ),
        encoding="utf-8",
    )

    summary_handler = FakeHandler()
    assert (
        handle_get(
            summary_handler,
            api=api,
            path="/ops/fetch-report",
            query={"view": ["summary"]},
        )
        is True
    )
    summary_payload = summary_handler.sent[-1]["payload"]
    assert summary_payload["runId"] == "fetch_new"
    assert summary_payload["source"] == "jobs-fetch-tasks"
    assert summary_payload["sourceCount"] == 9
    assert summary_payload["finishedAt"] == "2026-07-02T10:15:00Z"

    live_handler = FakeHandler()
    assert (
        handle_get(
            live_handler,
            api=api,
            path="/ops/fetch-report",
            query={"view": ["live"]},
        )
        is True
    )
    live_payload = live_handler.sent[-1]["payload"]
    assert live_payload["runId"] == "fetch_new"
    assert live_payload["source"] == "jobs-fetch-tasks"
    assert live_payload["sourceCount"] == 9
    assert live_payload["finishedAt"] == "2026-07-02T10:15:00Z"


def test_fetch_report_views_prefer_newer_active_sidecar_over_older_terminal_task(
    tmp_path: Path,
) -> None:
    store = FakeDesktopLocalDataStore()
    api = make_stub_bridge_api(tmp_path, store)
    (tmp_path / "jobs-fetch-report-summary.json").write_text(
        json.dumps(
            {
                "runId": "fetch_new",
                "status": "running",
                "startedAt": "2026-07-02T10:10:00Z",
                "finishedAt": "",
                "summary": {"outputCount": 9},
                "taskProgress": {
                    "active": True,
                    "phaseKey": "executing_sources",
                    "counts": {"sourceCount": 9, "outputCount": 9},
                },
            }
        ),
        encoding="utf-8",
    )
    (tmp_path / "jobs-fetch-tasks.json").write_text(
        json.dumps(
            {
                "taskType": "fetch",
                "runId": "fetch_old",
                "status": "ok",
                "active": False,
                "startedAt": "2026-07-02T09:00:00Z",
                "finishedAt": "2026-07-02T09:10:00Z",
                "summary": {"outputCount": 4, "sourceCount": 4},
                "taskProgress": {
                    "active": False,
                    "phaseKey": "completed",
                    "counts": {"sourceCount": 4, "outputCount": 4},
                },
            }
        ),
        encoding="utf-8",
    )

    summary_handler = FakeHandler()
    assert (
        handle_get(
            summary_handler,
            api=api,
            path="/ops/fetch-report",
            query={"view": ["summary"]},
        )
        is True
    )
    summary_payload = summary_handler.sent[-1]["payload"]
    assert summary_payload["runId"] == "fetch_new"
    assert summary_payload["source"] == "fetch-report-summary-artifact"
    assert summary_payload["sourceCount"] == 9

    live_handler = FakeHandler()
    assert (
        handle_get(
            live_handler,
            api=api,
            path="/ops/fetch-report",
            query={"view": ["live"]},
        )
        is True
    )
    live_payload = live_handler.sent[-1]["payload"]
    assert live_payload["runId"] == "fetch_new"
    assert live_payload["source"] == "fetch-report-summary-artifact"
    assert live_payload["sourceCount"] == 9


def test_fetch_report_views_prefer_terminal_task_over_same_run_active_sidecar(
    tmp_path: Path,
) -> None:
    store = FakeDesktopLocalDataStore()
    api = make_stub_bridge_api(tmp_path, store)
    _write_fetch_summary_artifacts(
        tmp_path,
        sidecar={
            "runId": "fetch_same",
            "status": "running",
            "startedAt": "2026-07-02T10:00:00Z",
            "finishedAt": "",
            "summary": {"outputCount": 4},
            "taskProgress": {
                "active": True,
                "phaseKey": "executing_sources",
                "counts": {"sourceCount": 4, "outputCount": 4},
            },
        },
        task={
            "taskType": "fetch",
            "runId": "fetch_same",
            "status": "ok",
            "active": False,
            "startedAt": "2026-07-02T10:00:00Z",
            "finishedAt": "2026-07-02T10:05:00Z",
            "summary": {"outputCount": 5, "sourceCount": 5},
            "taskProgress": {
                "active": False,
                "phaseKey": "completed",
                "counts": {"sourceCount": 5, "outputCount": 5},
            },
        },
    )

    for view in ("summary", "live"):
        handler = FakeHandler()
        assert (
            handle_get(
                handler,
                api=api,
                path="/ops/fetch-report",
                query={"view": [view]},
            )
            is True
        )
        payload = handler.sent[-1]["payload"]
        assert payload["runId"] == "fetch_same"
        assert payload["source"] == "jobs-fetch-tasks"
        assert payload["sourceCount"] == 5
        assert payload["status"] == "ok"
        assert payload["finishedAt"] == "2026-07-02T10:05:00Z"


def test_fetch_report_live_view_uses_task_sources_when_empty_run_ids_share_a_start(
    tmp_path: Path,
) -> None:
    store = FakeDesktopLocalDataStore()
    api = make_stub_bridge_api(tmp_path, store)
    _write_fetch_summary_artifacts(
        tmp_path,
        sidecar={
            "runId": "",
            "status": "running",
            "startedAt": "2026-07-02T10:00:00Z",
            "finishedAt": "",
            "summary": {"outputCount": 9},
            "taskProgress": {
                "active": True,
                "phaseKey": "executing_sources",
                "counts": {"sourceCount": 9, "outputCount": 9},
            },
        },
        task={
            "taskType": "fetch",
            "runId": "",
            "status": "running",
            "active": True,
            "startedAt": "2026-07-02T10:00:00Z",
            "finishedAt": "",
            "summary": {"outputCount": 9},
            "taskProgress": {
                "active": True,
                "phaseKey": "executing_sources",
                "counts": {"sourceCount": 9, "outputCount": 9},
            },
            "workItems": [{"id": "source_a", "name": "Source A", "status": "running"}],
        },
    )

    handler = FakeHandler()
    assert (
        handle_get(
            handler,
            api=api,
            path="/ops/fetch-report",
            query={"view": ["live"]},
        )
        is True
    )
    payload = handler.sent[-1]["payload"]
    assert payload["source"] == "jobs-fetch-tasks"
    assert payload["sourceCount"] == 9
    assert [row["name"] for row in payload["sources"]] == ["Source A"]


def test_task_state_writer_output_feeds_fetch_report_summary_and_live_views(
    tmp_path: Path,
) -> None:
    store = FakeDesktopLocalDataStore()
    api = make_stub_bridge_api(tmp_path, store)
    paths = build_pipeline_paths(tmp_path)
    summary_path = paths.report_path.with_name("jobs-fetch-report-summary.json")
    summary_path.write_text(
        json.dumps(
            {
                "runId": "fetch_stale",
                "status": "ok",
                "finishedAt": "2026-07-02T10:05:00Z",
                "summary": {"sourceCount": 9},
            }
        ),
        encoding="utf-8",
    )
    runtime = PipelineTaskRuntime(
        run_id="fetch_writer_1",
        started_at="2026-07-02T10:10:00Z",
        current_phase_key="initializing_runtime",
        current_phase_label="Initializing fetch runtime",
        task_rows={"source_a": {"id": "source_a", "name": "Source A", **task_row()}},
    )
    write_task_state = make_task_state_writer(
        runtime=runtime,
        run_id="fetch_writer_1",
        started_at="2026-07-02T10:10:00Z",
        report_path=str(paths.report_path),
        task_state_path=paths.task_state_path,
        normalize_task_state_payload=normalize_task_state_payload,
        write_text_if_changed=write_hot_text_if_changed,
    )

    write_task_state(force=True)

    written_summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert written_summary["runId"] == "fetch_writer_1"
    assert written_summary["taskProgress"]["phaseKey"] == "initializing_runtime"
    assert written_summary["taskProgress"]["counts"]["sourceCount"] == 1
    assert "sources" not in written_summary
    api.get_task_live_payload = lambda *_args, **_kwargs: {}

    summary_handler = FakeHandler()
    assert (
        handle_get(
            summary_handler,
            api=api,
            path="/ops/fetch-report",
            query={"view": ["summary"]},
        )
        is True
    )
    summary_payload = summary_handler.sent[-1]["payload"]
    assert summary_payload["runId"] == "fetch_writer_1"
    assert summary_payload["taskProgress"]["phaseKey"] == "initializing_runtime"
    assert summary_payload["taskProgress"]["counts"]["sourceCount"] == 1

    live_handler = FakeHandler()
    assert (
        handle_get(
            live_handler,
            api=api,
            path="/ops/fetch-report",
            query={"view": ["live"]},
        )
        is True
    )
    live_payload = live_handler.sent[-1]["payload"]
    assert live_payload["runId"] == "fetch_writer_1"
    assert [row["name"] for row in live_payload["sources"]] == ["Source A"]
