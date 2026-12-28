from __future__ import annotations

import json
import time
from pathlib import Path
from types import SimpleNamespace

from src.jobs import pipeline_finalize
from src.jobs.preserved_run_identity import read_preserved_run_identity
from src.jobs.state_lifecycle_normalization import read_job_lifecycle_archive_state


def test_final_source_rows_skips_blank_names_and_dedupes_source_reports() -> None:
    rows = pipeline_finalize._final_source_rows(
        detailed_source_rows=[
            {"name": "greenhouse_source", "status": "ok"},
            {"name": "  ", "status": "ok"},
            "not-a-row",  # type: ignore[list-item]
        ],
        source_reports=[
            {"name": "greenhouse_source", "status": "excluded", "exclusionReason": "runtime"},
            {"name": "", "status": "excluded", "exclusionReason": "runtime"},
            {"name": "operational_source", "status": "excluded", "exclusionReason": "runtime"},
        ],
    )

    assert [row["name"] for row in rows] == ["greenhouse_source", "operational_source"]
    assert rows[1]["exclusionReason"] == "runtime"


def test_tail_segment_timings_names_each_segment_and_the_total() -> None:
    marks = [("tail", 10.0), ("tailTimingSummary", 10.25), ("tailReportWrite", 11.0)]

    assert pipeline_finalize._tail_segment_timings(marks) == {
        "tailTimingSummaryMs": 250,
        "tailReportWriteMs": 750,
    }
    assert pipeline_finalize._tail_elapsed_ms(marks) == 1000
    assert pipeline_finalize._tail_segment_timings([("tail", 5.0)]) == {}
    assert pipeline_finalize._tail_elapsed_ms([("tail", 5.0)]) == 0


def test_record_lifecycle_row_count_publishes_into_report_and_live_progress() -> None:
    runtime_payload = {"setupTiming": {"counts": {"sourceStateRows": 3}}}
    task_runtime = SimpleNamespace()

    pipeline_finalize._record_lifecycle_row_count(runtime_payload, task_runtime, 12)

    assert runtime_payload["setupTiming"]["counts"] == {
        "sourceStateRows": 3,
        "lifecycleRows": 12,
    }
    assert task_runtime.setup_progress_counts == {"lifecycleRows": 12}
    pipeline_finalize._record_lifecycle_row_count({}, SimpleNamespace(), 12)


def test_operational_excluded_row_filters_selection_and_default_disabled_reasons() -> None:
    assert pipeline_finalize._is_operational_excluded_row(
        {"status": "excluded", "exclusionReason": "runtime_error"}
    )
    assert not pipeline_finalize._is_operational_excluded_row(
        {"status": "ok", "exclusionReason": "runtime_error"}
    )
    assert not pipeline_finalize._is_operational_excluded_row(
        {"status": "excluded", "exclusionReason": "only_sources_filter"}
    )
    assert not pipeline_finalize._is_operational_excluded_row(
        {"status": "excluded", "exclusionReason": "disabled_by_default:slow_source"}
    )


def test_write_lifecycle_archive_rows_writes_non_empty_years_only(tmp_path: Path) -> None:
    lifecycle_state_path = tmp_path / "jobs-lifecycle.json"

    pipeline_finalize._write_lifecycle_archive_rows(
        lifecycle_state_path=lifecycle_state_path,
        archive_rows_by_year={
            2024: {
                "job-1": {
                    "status": "archived",
                    "title": "Gameplay Engineer",
                    "company": "Studio One",
                }
            },
            2025: {},
        },
    )

    archive_2024 = pipeline_finalize.lifecycle_archive_state_path(lifecycle_state_path, 2024)
    archive_2025 = pipeline_finalize.lifecycle_archive_state_path(lifecycle_state_path, 2025)
    rows = read_job_lifecycle_archive_state(archive_2024)

    assert rows["job-1"]["status"] == "archived"
    assert not archive_2025.exists()
    assert not archive_2025.with_suffix(f"{archive_2025.suffix}.gz").exists()


def test_finalization_phase_announces_phase_before_its_first_write(capsys) -> None:
    calls: list[str] = []
    logged_before_write: list[str] = []
    timings: dict[str, int] = {}

    def write_task_state(**_kwargs) -> None:
        calls.append("task_state")
        logged_before_write.append(capsys.readouterr().out)

    def write_progress_report(**_kwargs) -> None:
        calls.append("progress")

    with pipeline_finalize._finalization_phase(
        key="deduplicating",
        label="Deduplicating jobs",
        progress_phase={},
        task_runtime=object(),
        write_progress_report=write_progress_report,
        write_task_state=write_task_state,
        timings=timings,
    ):
        calls.append("body")

    assert calls == ["task_state", "progress", "body"]
    assert "phase_enter deduplicating" in "".join(logged_before_write)
    assert "phase_exit deduplicating" in capsys.readouterr().out
    assert timings["deduplicatingMs"] >= 0


def test_read_preserved_run_identity_uses_the_report_and_carries_the_sidecar_chain(
    tmp_path: Path,
) -> None:
    report = tmp_path / "jobs-fetch-report.json"
    report.write_text(
        json.dumps({"runId": "empty_run", "startedAt": "s1", "finishedAt": "f1"}),
        encoding="utf-8",
    )

    assert read_preserved_run_identity(report) == {
        "runId": "empty_run",
        "startedAt": "s1",
        "finishedAt": "f1",
    }

    (tmp_path / "jobs-fetch-report-summary.json").write_text(
        json.dumps(
            {
                "runId": "empty_run",
                "summary": {
                    "preservedPreviousOutput": True,
                    "preservedRunId": "original_run",
                    "preservedRunStartedAt": "s0",
                    "preservedRunFinishedAt": "f0",
                },
            }
        ),
        encoding="utf-8",
    )

    assert read_preserved_run_identity(report) == {
        "runId": "original_run",
        "startedAt": "s0",
        "finishedAt": "f0",
    }


def test_read_preserved_run_identity_reads_the_report_chain_without_a_sidecar(
    tmp_path: Path,
) -> None:
    report = tmp_path / "jobs-fetch-report.json"
    report.write_text(
        json.dumps(
            {
                "runId": "empty_run",
                "startedAt": "s1",
                "finishedAt": "f1",
                "status": "ok",
                "summary": {
                    "preservedPreviousOutput": True,
                    "preservedRunId": "fetch_original",
                    "preservedRunStartedAt": "s0",
                    "preservedRunFinishedAt": "f0",
                },
            }
        ),
        encoding="utf-8",
    )

    assert read_preserved_run_identity(report) == {
        "runId": "fetch_original",
        "startedAt": "s0",
        "finishedAt": "f0",
    }


def test_read_preserved_run_identity_report_chain_beats_a_stale_sidecar(
    tmp_path: Path,
) -> None:
    report = tmp_path / "jobs-fetch-report.json"
    report.write_text(
        json.dumps(
            {
                "runId": "empty_run",
                "startedAt": "s1",
                "finishedAt": "f1",
                "status": "ok",
                "summary": {
                    "preservedPreviousOutput": True,
                    "preservedRunId": "fetch_original",
                    "preservedRunStartedAt": "s0",
                    "preservedRunFinishedAt": "f0",
                },
            }
        ),
        encoding="utf-8",
    )
    (tmp_path / "jobs-fetch-report-summary.json").write_text(
        json.dumps(
            {
                "runId": "stale_run",
                "status": "ok",
                "startedAt": "s9",
                "finishedAt": "f9",
                "summary": {
                    "preservedPreviousOutput": True,
                    "preservedRunId": "stale_original",
                },
            }
        ),
        encoding="utf-8",
    )

    assert read_preserved_run_identity(report) == {
        "runId": "fetch_original",
        "startedAt": "s0",
        "finishedAt": "f0",
    }


def test_read_preserved_run_identity_ignores_a_sidecar_from_another_run(tmp_path: Path) -> None:
    report = tmp_path / "jobs-fetch-report.json"
    report.write_text(
        json.dumps({"runId": "empty_run", "startedAt": "s1", "finishedAt": "f1"}),
        encoding="utf-8",
    )
    (tmp_path / "jobs-fetch-report-summary.json").write_text(
        json.dumps(
            {
                "runId": "stale_run",
                "summary": {
                    "preservedPreviousOutput": True,
                    "preservedRunId": "original_run",
                },
            }
        ),
        encoding="utf-8",
    )

    assert read_preserved_run_identity(report) == {
        "runId": "empty_run",
        "startedAt": "s1",
        "finishedAt": "f1",
    }


def test_read_preserved_run_identity_uses_the_success_sidecar_behind_a_bridge_shell(
    tmp_path: Path,
) -> None:
    report = tmp_path / "jobs-fetch-report.json"
    report.write_text(
        json.dumps(
            {"runId": "fetch_new", "startedAt": "s2", "finishedAt": "", "status": "running"}
        ),
        encoding="utf-8",
    )
    (tmp_path / "jobs-fetch-report-summary.json").write_text(
        json.dumps(
            {
                "runId": "fetch_prev",
                "status": "ok",
                "startedAt": "s1",
                "finishedAt": "f1",
                "summary": {"preservedPreviousOutput": False},
            }
        ),
        encoding="utf-8",
    )

    assert read_preserved_run_identity(report) == {
        "runId": "fetch_prev",
        "startedAt": "s1",
        "finishedAt": "f1",
    }


def test_read_preserved_run_identity_carries_the_sidecar_chain_behind_a_shell(
    tmp_path: Path,
) -> None:
    report = tmp_path / "jobs-fetch-report.json"
    report.write_text(
        json.dumps({"runId": "fetch_new", "startedAt": "s2", "finishedAt": ""}),
        encoding="utf-8",
    )
    (tmp_path / "jobs-fetch-report-summary.json").write_text(
        json.dumps(
            {
                "runId": "fetch_prev",
                "status": "ok",
                "startedAt": "s1",
                "finishedAt": "f1",
                "summary": {
                    "preservedPreviousOutput": True,
                    "preservedRunId": "fetch_original",
                    "preservedRunStartedAt": "s0",
                    "preservedRunFinishedAt": "f0",
                },
            }
        ),
        encoding="utf-8",
    )

    assert read_preserved_run_identity(report) == {
        "runId": "fetch_original",
        "startedAt": "s0",
        "finishedAt": "f0",
    }


def test_read_preserved_run_identity_ignores_a_failed_sidecar_behind_a_shell(
    tmp_path: Path,
) -> None:
    report = tmp_path / "jobs-fetch-report.json"
    report.write_text(
        json.dumps({"runId": "fetch_new", "startedAt": "s2", "finishedAt": ""}),
        encoding="utf-8",
    )
    (tmp_path / "jobs-fetch-report-summary.json").write_text(
        json.dumps(
            {
                "runId": "fetch_failed",
                "status": "error",
                "startedAt": "s1",
                "finishedAt": "f1",
                "summary": {},
            }
        ),
        encoding="utf-8",
    )

    assert read_preserved_run_identity(report) == {}


def test_read_preserved_run_identity_carries_a_failed_sidecar_chain_behind_a_shell(
    tmp_path: Path,
) -> None:
    report = tmp_path / "jobs-fetch-report.json"
    report.write_text(
        json.dumps({"runId": "fetch_new", "startedAt": "s3", "finishedAt": ""}),
        encoding="utf-8",
    )
    (tmp_path / "jobs-fetch-report-summary.json").write_text(
        json.dumps(
            {
                "runId": "fetch_failed",
                "status": "error",
                "startedAt": "s2",
                "finishedAt": "f2",
                "summary": {
                    "publishedOutputUnchanged": True,
                    "preservedPreviousOutput": True,
                    "preservedRunId": "fetch_original",
                    "preservedRunStartedAt": "s0",
                    "preservedRunFinishedAt": "f0",
                },
            }
        ),
        encoding="utf-8",
    )

    assert read_preserved_run_identity(report) == {
        "runId": "fetch_original",
        "startedAt": "s0",
        "finishedAt": "f0",
    }


def test_read_preserved_run_identity_refuses_a_stale_success_after_output_replaced(
    tmp_path: Path,
) -> None:
    """A failure that replaced the feed leaves its identity unknown."""
    report = tmp_path / "jobs-fetch-report.json"
    report.write_text(
        json.dumps(
            {
                "runId": "fetch_failed",
                "status": "error",
                "startedAt": "s2",
                "finishedAt": "f2",
                "summary": {"publishedOutputUnchanged": False},
            }
        ),
        encoding="utf-8",
    )
    (tmp_path / "jobs-fetch-report-summary.json").write_text(
        json.dumps(
            {
                "runId": "fetch_original",
                "status": "ok",
                "startedAt": "s1",
                "finishedAt": "f1",
                "summary": {"preservedPreviousOutput": False},
            }
        ),
        encoding="utf-8",
    )

    assert read_preserved_run_identity(report) == {}


def test_read_preserved_run_identity_ignores_a_canceled_previous_report(
    tmp_path: Path,
) -> None:
    report = tmp_path / "jobs-fetch-report.json"
    report.write_text(
        json.dumps(
            {
                "runId": "fetch_canceled",
                "startedAt": "s1",
                "finishedAt": "f1",
                "status": "canceled",
            }
        ),
        encoding="utf-8",
    )

    assert read_preserved_run_identity(report) == {}


def test_read_preserved_run_identity_ignores_a_canceled_sidecar_behind_a_shell(
    tmp_path: Path,
) -> None:
    report = tmp_path / "jobs-fetch-report.json"
    report.write_text(
        json.dumps({"runId": "fetch_new", "startedAt": "s2", "finishedAt": ""}),
        encoding="utf-8",
    )
    (tmp_path / "jobs-fetch-report-summary.json").write_text(
        json.dumps(
            {
                "runId": "fetch_cancelled",
                "status": "cancelled",
                "startedAt": "s1",
                "finishedAt": "f1",
                "summary": {},
            }
        ),
        encoding="utf-8",
    )

    assert read_preserved_run_identity(report) == {}


def test_read_preserved_run_identity_ignores_a_failed_previous_report(
    tmp_path: Path,
) -> None:
    report = tmp_path / "jobs-fetch-report.json"
    report.write_text(
        json.dumps(
            {"runId": "fetch_failed", "startedAt": "s1", "finishedAt": "f1", "status": "error"}
        ),
        encoding="utf-8",
    )

    assert read_preserved_run_identity(report) == {}


def test_read_preserved_run_identity_refuses_an_unfinished_previous_report(
    tmp_path: Path,
) -> None:
    report = tmp_path / "jobs-fetch-report.json"
    report.write_text(
        json.dumps({"runId": "crashed_run", "startedAt": "s1", "finishedAt": ""}),
        encoding="utf-8",
    )

    assert read_preserved_run_identity(report) == {}


def test_read_preserved_run_identity_admits_a_preserve_without_a_named_run(
    tmp_path: Path,
) -> None:
    report = tmp_path / "jobs-fetch-report.json"
    report.write_text(
        json.dumps({"runId": "empty_run", "startedAt": "s1", "finishedAt": "f1"}),
        encoding="utf-8",
    )
    (tmp_path / "jobs-fetch-report-summary.json").write_text(
        json.dumps({"runId": "empty_run", "summary": {"preservedPreviousOutput": True}}),
        encoding="utf-8",
    )

    assert read_preserved_run_identity(report) == {}


def test_finalization_phase_dumps_thread_stacks_when_it_stalls(monkeypatch, capsys) -> None:
    monkeypatch.setattr(pipeline_finalize, "FINALIZE_PHASE_STALL_WARN_S", 0.0)
    monkeypatch.setattr(pipeline_finalize, "FINALIZE_STALL_POLL_S", 0.01)

    with pipeline_finalize._finalization_phase(
        key="writing_outputs",
        label="Writing outputs",
        progress_phase={},
        task_runtime=object(),
        write_progress_report=lambda **_kwargs: None,
        write_task_state=lambda **_kwargs: None,
        timings={},
    ):
        time.sleep(0.2)

    out = capsys.readouterr().out
    assert "finalize_phase_stalled phase=writing_outputs" in out
    assert "thread=pipeline-finalize-stall-writing_outputs" in out
