from __future__ import annotations

import json
import threading
import time
from pathlib import Path

from src.contracts import SCHEMA_VERSION
from src.jobs import pipeline_runtime_summary
from src.jobs.pipeline_bootstrap import build_pipeline_paths
from src.jobs.pipeline_runtime_summary import (
    PipelineTaskRuntime,
    build_active_pipeline_summary,
    build_fetch_task_progress_payload,
)
from src.jobs.pipeline_runtime_writers import make_task_state_writer, write_progress_report
from tests.helpers.jobs_rows import task_row
from tests.helpers.mutation import append_and_return

_task_row = task_row


def test_task_state_writer_coalesces_active_execution_writes_and_updates_summary_sidecar() -> None:
    runtime = PipelineTaskRuntime(
        run_id="fetch-coalesce",
        started_at="2026-04-19T00:00:00Z",
        current_phase_key="executing_sources",
        current_phase_label="Executing sources",
        task_rows={"source_a": {"id": "source_a", "name": "source_a", **_task_row()}},
    )
    write_paths: list[str] = []
    writes: list[tuple[str, str]] = []

    def fake_write(path: Path | str, text: str) -> bool:
        write_paths.append(Path(path).name)
        writes.append((Path(path).name, text))
        return True

    write_task_state = make_task_state_writer(
        runtime=runtime,
        run_id="fetch-coalesce",
        started_at="2026-04-19T00:00:00Z",
        report_path="C:/tmp/jobs-fetch-report.json",
        task_state_path="C:/tmp/jobs-fetch-tasks.json",
        normalize_task_state_payload=lambda payload, **_kwargs: payload,
        write_text_if_changed=fake_write,
    )

    write_task_state(force=True)
    write_task_state()
    runtime.last_task_write_monotonic -= 5.1
    write_task_state()

    assert write_paths == [
        "jobs-fetch-tasks.json",
        "jobs-fetch-report-summary.json",
        "jobs-fetch-tasks.json",
        "jobs-fetch-report-summary.json",
    ]
    summary_text = next(text for name, text in writes if name == "jobs-fetch-report-summary.json")
    summary_payload = json.loads(summary_text)
    assert summary_payload["runId"] == "fetch-coalesce"
    assert summary_payload["taskProgress"]["counts"]["sourceCount"] == 1
    assert "sources" not in summary_payload


def test_task_state_writer_retries_a_throttled_write_at_the_interval_end() -> None:
    runtime = PipelineTaskRuntime(
        run_id="fetch-deferred",
        started_at="2026-04-19T00:00:00Z",
        current_phase_key="executing_sources",
        current_phase_label="Executing sources",
        task_rows={"source_a": {"id": "source_a", "name": "source_a", **_task_row()}},
    )
    wrote_completed = threading.Event()

    def fake_write(path: Path | str, text: str) -> bool:
        if Path(path).name == "jobs-fetch-tasks.json":
            payload = json.loads(text)
            if int(payload["taskProgress"]["counts"].get("completedTasks") or 0) == 1:
                wrote_completed.set()
        return True

    write_task_state = make_task_state_writer(
        runtime=runtime,
        run_id="fetch-deferred",
        started_at="2026-04-19T00:00:00Z",
        report_path="C:/tmp/jobs-fetch-report.json",
        task_state_path="C:/tmp/jobs-fetch-tasks.json",
        normalize_task_state_payload=lambda payload, **_kwargs: payload,
        write_text_if_changed=fake_write,
        min_interval_s=0.05,
    )

    write_task_state(force=True)
    with runtime.task_lock:
        runtime.task_rows["source_a"]["status"] = "ok"
        runtime.task_rows["source_a"]["finishedAt"] = "2026-04-19T00:00:01Z"
    write_task_state()

    assert wrote_completed.wait(1.0), "throttled task-state write was dropped"


def test_task_state_writer_terminal_write_cancels_a_pending_deferred_write() -> None:
    runtime = PipelineTaskRuntime(
        run_id="fetch-terminal-race",
        started_at="2026-04-19T00:00:00Z",
        current_phase_key="executing_sources",
        current_phase_label="Executing sources",
        task_rows={"source_a": {"id": "source_a", "name": "source_a", **_task_row()}},
    )
    task_payloads: list[dict[str, object]] = []

    def fake_write(path: Path | str, text: str) -> bool:
        if Path(path).name == "jobs-fetch-tasks.json":
            task_payloads.append(json.loads(text))
        return True

    write_task_state = make_task_state_writer(
        runtime=runtime,
        run_id="fetch-terminal-race",
        started_at="2026-04-19T00:00:00Z",
        report_path="C:/tmp/jobs-fetch-report.json",
        task_state_path="C:/tmp/jobs-fetch-tasks.json",
        normalize_task_state_payload=lambda payload, **_kwargs: payload,
        write_text_if_changed=fake_write,
        min_interval_s=0.2,
    )

    write_task_state(force=True)
    write_task_state()
    write_task_state(finished_at="2026-04-19T00:00:02Z", force=True)
    time.sleep(0.4)

    assert len(task_payloads) == 2
    assert task_payloads[-1]["finishedAt"] == "2026-04-19T00:00:02Z"
    assert task_payloads[-1]["active"] is False


def test_write_progress_report_skips_full_report_during_same_source_execution_phase(
    tmp_path: Path,
) -> None:
    paths = build_pipeline_paths(tmp_path)
    runtime = PipelineTaskRuntime(
        run_id="run-sparse-report",
        started_at="2026-04-19T00:00:00Z",
        current_phase_key="executing_sources",
        current_phase_label="Executing sources",
        last_report_phase_key="executing_sources",
        last_report_write_monotonic=time.perf_counter() - 30.0,
        task_rows={"source_a": {"id": "source_a", "name": "source_a", **_task_row()}},
    )
    write_paths: list[str] = []

    write_progress_report(
        runtime=runtime,
        canonical_rows=[],
        runtime_payload={"maxWorkers": 6},
        started_at="2026-04-19T00:00:00Z",
        paths=paths,
        schema_version=SCHEMA_VERSION,
        normalize_fetch_report_payload=lambda payload: payload,
        write_text_if_changed=lambda path, _text: append_and_return(
            write_paths, Path(path).name, True
        ),
        phase_key="executing_sources",
        phase_label="Executing sources",
        run_id="run-sparse-report",
        force=False,
    )

    assert write_paths == []


def test_write_progress_report_writes_finalizing_sources_report_once_per_phase(
    tmp_path: Path,
) -> None:
    paths = build_pipeline_paths(tmp_path)
    runtime = PipelineTaskRuntime(
        run_id="run-finalizing-sources",
        started_at="2026-04-19T00:00:00Z",
        current_phase_key="finalizing_sources",
        current_phase_label="Finalizing source results",
        last_report_phase_key="executing_sources",
        last_report_write_monotonic=time.perf_counter(),
        task_rows={
            "source_a": {
                "id": "source_a",
                "name": "source_a",
                "status": "ok",
                "startedAt": "2026-04-19T00:00:00Z",
                "finishedAt": "2026-04-19T00:01:00Z",
                "heartbeatAt": "2026-04-19T00:01:00Z",
                "durationMs": 60_000,
                "error": "",
            }
        },
    )
    write_paths: list[str] = []

    def write_once() -> None:
        write_progress_report(
            runtime=runtime,
            canonical_rows=[],
            runtime_payload={"maxWorkers": 6},
            started_at="2026-04-19T00:00:00Z",
            paths=paths,
            schema_version=SCHEMA_VERSION,
            normalize_fetch_report_payload=lambda payload: payload,
            write_text_if_changed=lambda path, _text: append_and_return(
                write_paths, Path(path).name, True
            ),
            phase_key="finalizing_sources",
            phase_label="Finalizing source results",
            run_id="run-finalizing-sources",
            force=False,
        )

    write_once()
    write_once()

    assert write_paths == ["jobs-fetch-report.json"]


def test_fetch_progress_counts_include_rate_eta_and_running_source_names() -> None:
    started_mono = time.perf_counter() - 60.0
    rows = {
        "source_a": {
            "id": "source_a",
            "name": "Studio A",
            "status": "running",
            "startedAt": "2026-04-19T00:00:00Z",
            "finishedAt": "",
            "heartbeatAt": "2026-04-19T00:00:10Z",
            "durationMs": 0,
            "error": "",
            "_startedMonotonic": started_mono,
        },
        "source_b": {
            "id": "source_b",
            "name": "Studio B",
            "status": "running",
            "startedAt": "2026-04-19T00:00:00Z",
            "finishedAt": "",
            "heartbeatAt": "2026-04-19T00:00:10Z",
            "durationMs": 0,
            "error": "",
            "_startedMonotonic": started_mono,
        },
        "source_c": {
            "id": "source_c",
            "name": "Studio C",
            "status": "ok",
            "startedAt": "2026-04-19T00:00:00Z",
            "finishedAt": "2026-04-19T00:00:30Z",
            "heartbeatAt": "2026-04-19T00:00:30Z",
            "durationMs": 30000,
            "error": "",
            "_startedMonotonic": started_mono,
        },
    }

    progress = build_fetch_task_progress_payload(
        phase_key="executing_sources",
        phase_label="Executing sources",
        task_rows=rows,
        output_count=4,
    )
    counts = progress["counts"]

    assert counts["executionElapsedMs"] >= 59_000
    assert counts["completedSourcesPerMinute"] >= 1
    assert counts["estimatedRemainingMs"] > 0
    assert counts["runningSourceNames"] == ["Studio A", "Studio B"]


def test_aggregate_source_progress_overrides_misleading_source_eta(monkeypatch) -> None:
    monkeypatch.setattr(pipeline_runtime_summary.time, "perf_counter", lambda: 700.0)
    started_mono = 100.0
    rows = {
        f"source_{index}": {
            "id": f"source_{index}",
            "name": f"Studio {index}",
            "status": "ok",
            "startedAt": "2026-04-19T00:00:00Z",
            "finishedAt": "2026-04-19T00:01:00Z",
            "heartbeatAt": "2026-04-19T00:01:00Z",
            "durationMs": 60_000,
            "error": "",
            "_startedMonotonic": started_mono,
        }
        for index in range(333)
    }
    rows["scrapy_static_sources"] = {
        "id": "scrapy_static_sources",
        "name": "scrapy_static_sources",
        "status": "running",
        "startedAt": "2026-04-19T00:00:00Z",
        "finishedAt": "",
        "heartbeatAt": "2026-04-19T00:10:00Z",
        "durationMs": 0,
        "error": "",
        "_startedMonotonic": started_mono,
        "progress": {
            "phaseKey": "loading_source",
            "phaseLabel": "Processing browser fallback queue",
            "targetLabel": "Studio Tail",
            "counts": {
                "totalSources": 551,
                "completedSources": 200,
                "runningSources": 4,
                "queuedSources": 347,
                "errorSources": 3,
            },
        },
    }

    progress = build_fetch_task_progress_payload(
        phase_key="executing_sources",
        phase_label="Executing sources",
        task_rows=rows,
        output_count=86_151,
    )
    counts = progress["counts"]

    assert counts["sourceCount"] == 334
    assert counts["completedTasks"] == 333
    assert counts["etaBasis"] == "aggregate"
    assert counts["activeAggregateSourceName"] == "scrapy_static_sources"
    assert counts["activeAggregatePhaseLabel"] == "Processing browser fallback queue"
    assert counts["activeAggregateTargetLabel"] == "Studio Tail"
    assert counts["activeAggregateCompleted"] == 200
    assert counts["activeAggregateTotal"] == 551
    assert counts["activeAggregateRunning"] == 4
    assert counts["activeAggregateQueued"] == 347
    assert counts["activeAggregateError"] == 3
    assert counts["activeAggregateEstimatedRemainingMs"] > 1_000_000
    assert counts["estimatedRemainingMs"] == counts["activeAggregateEstimatedRemainingMs"]


def test_aggregate_source_progress_omits_eta_when_rate_is_not_reliable(monkeypatch) -> None:
    monkeypatch.setattr(pipeline_runtime_summary.time, "perf_counter", lambda: 700.0)
    started_mono = 100.0
    rows = {
        f"source_{index}": {
            "id": f"source_{index}",
            "name": f"Studio {index}",
            "status": "ok",
            "startedAt": "2026-04-19T00:00:00Z",
            "finishedAt": "2026-04-19T00:01:00Z",
            "heartbeatAt": "2026-04-19T00:01:00Z",
            "durationMs": 60_000,
            "error": "",
            "_startedMonotonic": started_mono,
        }
        for index in range(333)
    }
    rows["scrapy_static_sources"] = {
        "id": "scrapy_static_sources",
        "name": "scrapy_static_sources",
        "status": "running",
        "startedAt": "2026-04-19T00:00:00Z",
        "finishedAt": "",
        "heartbeatAt": "2026-04-19T00:10:00Z",
        "durationMs": 0,
        "error": "",
        "_startedMonotonic": started_mono,
        "progress": {
            "phaseKey": "loading_source",
            "phaseLabel": "Processing browser fallback queue",
            "counts": {
                "totalSources": 551,
                "completedSources": 0,
                "runningSources": 4,
                "queuedSources": 547,
                "errorSources": 0,
            },
        },
    }

    progress = build_fetch_task_progress_payload(
        phase_key="executing_sources",
        phase_label="Executing sources",
        task_rows=rows,
        output_count=47_741,
    )
    counts = progress["counts"]

    assert counts["etaBasis"] == "aggregate"
    assert counts["activeAggregateCompleted"] == 0
    assert counts["activeAggregateTotal"] == 551
    assert "activeAggregateEstimatedRemainingMs" not in counts
    assert "estimatedRemainingMs" not in counts


def test_build_active_pipeline_summary_counts_only_explicit_statuses() -> None:
    summary = build_active_pipeline_summary(
        runtime=PipelineTaskRuntime(show_progress=False),
        rows_snapshot=[
            {"name": "clean", "status": "ok"},
            {"name": "padded", "status": " OK "},
            {"name": "running", "status": "running"},
            {"name": "blank"},
        ],
    )

    assert summary["sourceCount"] == 4
    assert summary["successfulSources"] == 2
    assert summary["failedSources"] == 0
    assert summary["excludedSources"] == 0
    assert summary["rawKeptCount"] == 0
    assert summary["outputBasis"] == "raw_kept"
