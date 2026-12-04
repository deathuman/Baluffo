from __future__ import annotations

import json
from pathlib import Path
from typing import Any, cast

import pytest

from src.jobs import pipeline_finalize
from src.jobs.availability_identity import AvailabilityIdentityPreflightError
from src.jobs.feed_reconciliation_lock import ReconciliationLockTimeout
from src.jobs.finalize_failure_report import (
    build_failed_pipeline_report_payload,
    failure_facts_from_error,
)
from src.jobs.pipeline_bootstrap import build_pipeline_paths
from src.jobs.pipeline_runtime_summary import PipelineTaskRuntime
from src.jobs.preserved_run_identity import read_preserved_run_identity
from tests.helpers import jobs_reporting
from tests.helpers.pipeline_setup import make_pipeline_setup


def test_failed_finalization_writes_terminal_report_and_bounded_identity_counts(
    tmp_path: Path,
) -> None:
    paths = build_pipeline_paths(tmp_path)
    task_runtime = PipelineTaskRuntime(
        run_id="fetch_failed",
        started_at="2026-07-17T08:00:00+00:00",
        task_rows={
            "source_1": {
                "id": "source_1",
                "name": "source_1",
                "status": "ok",
                "startedAt": "2026-07-17T08:00:00+00:00",
                "finishedAt": "2026-07-17T08:01:00+00:00",
            }
        },
        recent_events=[],
    )
    cast(Any, task_runtime).finalization_timings = {
        "deduplicatingMs": 100,
        "reconciling_identitiesMs": 20,
    }
    task_state_calls: list[dict[str, Any]] = []

    report = pipeline_finalize.write_pipeline_failure_report(
        setup=make_pipeline_setup(
            paths=paths,
            task_runtime=task_runtime,
            source_reports=[{"name": "source_1", "status": "ok", "keptCount": 4}],
            runtime_payload={"selectedSourceCount": 1},
            write_task_state=lambda **kwargs: task_state_calls.append(kwargs),
        ),
        output_dir=tmp_path,
        canonical_rows=[],
        run_id="fetch_failed",
        error=AvailabilityIdentityPreflightError(
            reason="post_filter_identity_invariant_failed",
            summary={
                "acceptedMonitorableRowCount": 10,
                "rejectedRowCount": 2,
                "rejectionReasonCounts": {"conflicting_source_alias_without_public_url": 2},
                "unsafeDetail": "must not escape",
            },
        ),
        finalization_started=True,
    )
    assert report is not None

    assert report["status"] == "error"
    assert report["finishedAt"]
    assert report["taskProgress"]["active"] is False
    assert report["taskProgress"]["phaseKey"] == "failed"
    assert report["summary"]["errorCode"] == "availability_identity_preflight_failed"
    assert report["summary"]["publishedOutputUnchanged"] is True
    assert [event["message"] for event in report["recentEvents"]] == [
        "Finalization failed: availability_identity_preflight_failed"
    ]
    assert report["availabilitySummary"]["acceptedMonitorableRowCount"] == 10
    assert report["availabilitySummary"]["rejectionReasonCounts"] == {
        "conflicting_source_alias_without_public_url": 2
    }
    assert "unsafeDetail" not in report["availabilitySummary"]
    assert report["runtime"]["finalizationTiming"]["deduplicatingMs"] == 100
    assert json.loads(paths.report_path.read_text(encoding="utf-8")) == report
    sidecar = json.loads(
        paths.report_path.with_name("jobs-fetch-report-summary.json").read_text(encoding="utf-8")
    )
    assert sidecar["status"] == "error"
    assert sidecar["summary"]["errorCode"] == "availability_identity_preflight_failed"
    assert sidecar["availabilitySummary"]["rejectedRowCount"] == 2
    # Failed runs observe no lifecycle, so they must not seed a baseline.
    assert not paths.availability_health_baseline_path.exists()
    assert task_state_calls == [
        {
            "finished_at": report["finishedAt"],
            "force": True,
            "terminal_error_code": "availability_identity_preflight_failed",
            "terminal_summary": {
                **report["summary"],
            },
        }
    ]


def test_failed_pipeline_report_builder_defers_writes_and_runtime_mutation(
    tmp_path: Path,
) -> None:
    paths = build_pipeline_paths(tmp_path)
    task_runtime = PipelineTaskRuntime(
        run_id="fetch_builder",
        started_at="2026-07-17T08:00:00+00:00",
    )

    payload = build_failed_pipeline_report_payload(
        paths=paths,
        source_reports=[],
        canonical_rows=[],
        runtime_payload={},
        task_runtime=task_runtime,
        started_at="2026-07-17T08:00:00+00:00",
        finished_at="2026-07-17T08:01:00+00:00",
        run_id="fetch_builder",
        facts=failure_facts_from_error(RuntimeError("builder boom"), finalization_started=False),
    )

    assert payload["status"] == "error"
    assert payload["runId"] == "fetch_builder"
    assert payload["finishedAt"] == "2026-07-17T08:01:00+00:00"
    assert payload["summary"]["errorCode"] == "pipeline_failed"
    assert not paths.report_path.exists()
    assert task_runtime.current_phase_key == "selecting_sources"
    assert getattr(task_runtime, "finalization_phase_key", "") == ""
    assert task_runtime.recent_events == []


def test_failed_pipeline_report_writer_keeps_terminal_evidence_when_builder_raises(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    paths = build_pipeline_paths(tmp_path)
    task_runtime = PipelineTaskRuntime(
        run_id="fetch_build_error",
        started_at="2026-07-17T08:00:00+00:00",
    )
    task_state_calls: list[dict[str, Any]] = []

    def raise_builder(**_kwargs: Any) -> dict[str, Any]:
        raise RuntimeError("builder blew up")

    monkeypatch.setattr(
        "src.jobs.finalize_failure_report.build_failed_pipeline_report_payload", raise_builder
    )

    assert (
        pipeline_finalize.write_pipeline_failure_report(
            setup=make_pipeline_setup(
                paths=paths,
                task_runtime=task_runtime,
                write_task_state=lambda **kwargs: task_state_calls.append(kwargs),
            ),
            output_dir=tmp_path,
            canonical_rows=[],
            run_id="fetch_build_error",
            error=RuntimeError("original boom"),
            finalization_started=False,
        )
        is None
    )

    assert task_runtime.current_phase_key == "failed"
    assert [event["message"] for event in task_runtime.recent_events] == [
        "Pipeline failed: pipeline_failed"
    ]
    assert len(task_state_calls) == 1
    assert task_state_calls[0]["force"] is True
    assert task_state_calls[0]["terminal_error_code"] == "pipeline_failed"
    assert task_state_calls[0]["terminal_summary"]["errorCode"] == "pipeline_failed"
    assert task_state_calls[0]["terminal_summary"]["errorReason"] == "RuntimeError: original boom"
    assert not paths.report_path.exists()
    stderr = capsys.readouterr().err
    assert "failed to persist pipeline failure report" in stderr
    assert "RuntimeError: builder blew up" in stderr


def test_failed_pipeline_report_builder_failure_without_writer_still_sets_phase(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    paths = build_pipeline_paths(tmp_path)
    task_runtime = PipelineTaskRuntime(
        run_id="fetch_build_error_no_writer",
        started_at="2026-07-17T08:00:00+00:00",
    )

    def raise_builder(**_kwargs: Any) -> dict[str, Any]:
        raise RuntimeError("builder blew up")

    monkeypatch.setattr(
        "src.jobs.finalize_failure_report.build_failed_pipeline_report_payload", raise_builder
    )

    assert (
        pipeline_finalize.write_pipeline_failure_report(
            setup=make_pipeline_setup(paths=paths, task_runtime=task_runtime),
            output_dir=tmp_path,
            canonical_rows=[],
            run_id="fetch_build_error_no_writer",
            error=RuntimeError("original boom"),
            finalization_started=True,
        )
        is None
    )

    assert task_runtime.current_phase_key == "failed"
    assert [event["message"] for event in task_runtime.recent_events] == [
        "Finalization failed: pipeline_finalization_failed"
    ]
    assert not paths.report_path.exists()
    stderr = capsys.readouterr().err
    assert "failed to persist pipeline failure report" in stderr
    assert "RuntimeError: builder blew up" in stderr


def test_pipeline_failure_report_without_setup_writes_report_from_output_dir(
    tmp_path: Path,
) -> None:
    pipeline_finalize.write_pipeline_failure_report(
        setup=None,
        output_dir=tmp_path,
        canonical_rows=[],
        run_id="fetch_setup_failed",
        error=RuntimeError("setup boom"),
        finalization_started=False,
        started_at="2026-07-17T08:00:00+00:00",
    )

    paths = build_pipeline_paths(tmp_path)
    report = json.loads(paths.report_path.read_text(encoding="utf-8"))
    assert report["status"] == "error"
    assert report["runId"] == "fetch_setup_failed"
    assert report["startedAt"] == "2026-07-17T08:00:00+00:00"
    assert report["summary"]["errorCode"] == "pipeline_failed"
    assert report["taskProgress"]["phaseKey"] == "failed"
    assert [event["message"] for event in report["recentEvents"]] == [
        "Pipeline failed: pipeline_failed"
    ]


def test_failure_report_without_setup_survives_a_corrupt_previous_report(
    tmp_path: Path,
    capfd: pytest.CaptureFixture[str],
) -> None:
    """A corrupt previous record must not stop the report that replaces it."""
    paths = build_pipeline_paths(tmp_path)
    paths.report_path.write_text("{", encoding="utf-8")

    report = pipeline_finalize.write_pipeline_failure_report(
        setup=None,
        output_dir=tmp_path,
        canonical_rows=[],
        run_id="fetch_corrupt_previous",
        error=RuntimeError("setup boom"),
        finalization_started=False,
        started_at="2026-07-17T08:00:00+00:00",
    )

    assert report is not None
    assert report["status"] == "error"
    assert report["summary"]["publishedOutputUnchanged"] is True
    # The reader tolerates the corrupt record, so there is no identity to name;
    # naming this run's own identity would be a lie about the feed.
    assert "preservedPreviousOutput" not in report["summary"]
    assert json.loads(paths.report_path.read_text(encoding="utf-8")) == report
    # The reader tolerates the record, so this tolerated case must stay quiet.
    assert capfd.readouterr().err == ""


def test_failure_report_warns_when_the_preserved_identity_read_raises(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capfd: pytest.CaptureFixture[str],
) -> None:
    """An identity read that raises must not stop the report or go silent."""
    paths = build_pipeline_paths(tmp_path)

    def corrupt_reader(_report_path: Path) -> dict[str, str]:
        raise json.JSONDecodeError("Expecting property name enclosed in double quotes", "{", 1)

    monkeypatch.setattr(
        "src.jobs.preserved_run_identity.read_preserved_run_identity", corrupt_reader
    )

    report = pipeline_finalize.write_pipeline_failure_report(
        setup=None,
        output_dir=tmp_path,
        canonical_rows=[],
        run_id="fetch_identity_read_failed",
        error=RuntimeError("setup boom"),
        finalization_started=False,
        started_at="2026-07-17T08:00:00+00:00",
    )

    assert report is not None
    assert report["status"] == "error"
    assert report["summary"]["publishedOutputUnchanged"] is True
    assert "preservedPreviousOutput" not in report["summary"]
    assert json.loads(paths.report_path.read_text(encoding="utf-8")) == report
    stderr = capfd.readouterr().err
    assert "WARN preserved_identity_read_failed type=JSONDecodeError" in stderr
    bounded_path = " ".join(str(paths.report_path).split())
    assert f"report={bounded_path}" in stderr
    assert stderr.count("preserved_identity_read_failed") == 1


def test_failed_finalization_persists_lock_holder_and_full_timeout_message(
    tmp_path: Path,
) -> None:
    """A reconciliation-lock timeout must stay attributable after the
    exception is gone: the holder pid/cmdline and the whole message belong on
    the failed report summary the fetch lifecycle copies into the task row."""

    paths = build_pipeline_paths(tmp_path)
    task_runtime = PipelineTaskRuntime(
        run_id="fetch_lock_timeout",
        started_at="2026-07-17T08:00:00+00:00",
        task_rows={},
        recent_events=[],
    )
    task_state_calls: list[dict[str, Any]] = []
    lock_path = tmp_path / "data" / ".jobs-feed-reconciliation.lock"
    holder = "pid=4242 cmd=python src/jobs_fetcher.py --preset all"
    timeout_error = ReconciliationLockTimeout(
        f"timed out after 1200s waiting for {lock_path} (holder: {holder}); "
        "set BALUFFO_RECONCILIATION_LOCK_TIMEOUT_S=0 to wait indefinitely",
        lock_path=lock_path,
        timeout_s=1200.0,
        holder=holder,
        holder_pid=4242,
        holder_command="python src/jobs_fetcher.py --preset all",
        holder_operation="availability_commit",
        holder_thread="baluffo-availability-sweep",
        holder_acquired_at="2026-07-17T08:10:00Z",
    )
    timeout_error.candidate_artifact = str(tmp_path / "data" / "jobs-fetch-candidate.json")
    timeout_error.candidate_count = 3

    report = pipeline_finalize.write_pipeline_failure_report(
        setup=make_pipeline_setup(
            paths=paths,
            task_runtime=task_runtime,
            write_task_state=lambda **kwargs: task_state_calls.append(kwargs),
        ),
        output_dir=tmp_path,
        canonical_rows=[],
        run_id="fetch_lock_timeout",
        error=timeout_error,
        finalization_started=True,
    )
    assert report is not None

    summary = report["summary"]
    assert summary["errorCode"] == "reconciliation_lock_timeout"
    assert summary["errorReason"] == str(timeout_error)
    assert "pid=4242" in summary["errorReason"]
    assert summary["lockPath"] == str(lock_path)
    assert summary["lockTimeoutSeconds"] == 1200.0
    assert summary["lockHolderPid"] == 4242
    assert summary["lockHolderCommand"] == "python src/jobs_fetcher.py --preset all"
    assert summary["lockHolderOperation"] == "availability_commit"
    assert summary["lockHolderThread"] == "baluffo-availability-sweep"
    assert summary["lockHolderAcquiredAt"] == "2026-07-17T08:10:00Z"
    assert summary["candidateArtifact"] == str(tmp_path / "data" / "jobs-fetch-candidate.json")
    assert summary["candidateCount"] == 3
    assert summary["publicationPending"] is True
    assert summary["publishedOutputUnchanged"] is True
    assert report["status"] == "error"
    assert report["taskProgress"]["phaseKey"] == "failed"
    assert json.loads(paths.report_path.read_text(encoding="utf-8")) == report
    sidecar = json.loads(
        paths.report_path.with_name("jobs-fetch-report-summary.json").read_text(encoding="utf-8")
    )
    assert sidecar["summary"]["errorCode"] == "reconciliation_lock_timeout"
    assert sidecar["summary"]["errorReason"] == str(timeout_error)
    assert task_state_calls == [
        {
            "finished_at": report["finishedAt"],
            "force": True,
            "terminal_error_code": "reconciliation_lock_timeout",
            "terminal_summary": summary,
        }
    ]


def test_failed_finalization_during_writing_outputs_reports_output_not_unchanged(
    tmp_path: Path,
) -> None:
    """A failure after the commit started must not claim the feed is untouched."""
    paths = build_pipeline_paths(tmp_path)
    task_runtime = PipelineTaskRuntime(
        run_id="fetch_writing_outputs",
        started_at="2026-07-17T08:00:00+00:00",
    )
    cast(Any, task_runtime).finalization_phase_key = "writing_outputs"

    report = pipeline_finalize.write_pipeline_failure_report(
        setup=make_pipeline_setup(paths=paths, task_runtime=task_runtime),
        output_dir=tmp_path,
        canonical_rows=[],
        run_id="fetch_writing_outputs",
        error=RuntimeError("output write boom"),
        finalization_started=True,
    )

    assert report is not None
    assert report["summary"]["publishedOutputUnchanged"] is False


def test_failed_finalization_reports_the_outputs_the_run_replaced(tmp_path: Path) -> None:
    """A crash after the writes must not say the feed did not change.

    The completed payload reports what it replaced. A failure in the same
    `writing_outputs` block used to report a fixed all-false map, which says
    the feed did not change while the same report says the output was not
    preserved — and the feed on disk is the new one.
    """
    after_writes = PipelineTaskRuntime(
        run_id="fetch_after_output_writes",
        started_at="2026-07-17T08:00:00+00:00",
        written_outputs={"json": True, "lightJson": False},
    )
    cast(Any, after_writes).finalization_phase_key = "writing_outputs"

    report = pipeline_finalize.write_pipeline_failure_report(
        setup=make_pipeline_setup(paths=build_pipeline_paths(tmp_path), task_runtime=after_writes),
        output_dir=tmp_path,
        canonical_rows=[],
        run_id="fetch_after_output_writes",
        error=RuntimeError("crash after the output writes"),
        finalization_started=True,
    )

    assert report is not None
    assert report["summary"]["publishedOutputUnchanged"] is False
    # Normalization narrows both terminal payloads to the two write flags the
    # bridge view reads; the availability pair is recorded on the runtime and
    # the completed payload emits it too.
    assert report["outputs"]["changed"] == {"json": True, "lightJson": False}
    assert after_writes.written_outputs == {
        "json": True,
        "lightJson": False,
    }


def test_failed_finalization_before_the_writes_reports_no_change(tmp_path: Path) -> None:
    """A crash before any write replaced nothing, so all four flags stay false."""
    before_writes = PipelineTaskRuntime(
        run_id="fetch_before_output_writes",
        started_at="2026-07-17T08:00:00+00:00",
    )
    cast(Any, before_writes).finalization_phase_key = "writing_outputs"

    report = pipeline_finalize.write_pipeline_failure_report(
        setup=make_pipeline_setup(paths=build_pipeline_paths(tmp_path), task_runtime=before_writes),
        output_dir=tmp_path,
        canonical_rows=[],
        run_id="fetch_before_output_writes",
        error=RuntimeError("crash before the output writes"),
        finalization_started=True,
    )

    assert report is not None
    assert report["outputs"]["changed"] == {"json": False, "lightJson": False}
    assert before_writes.written_outputs == {}


def test_failed_run_before_writing_outputs_carries_the_preserved_run_identity(
    tmp_path: Path,
) -> None:
    """A failure that never touched the feed must still name the run it kept.

    The failed report replaces the terminal success the next setup reads, so
    without the chain on the failure the next run can no longer say whose
    output it preserved.
    """
    paths = build_pipeline_paths(tmp_path)
    task_runtime = PipelineTaskRuntime(
        run_id="fetch_failed_after_success",
        started_at="2026-07-17T08:00:00+00:00",
    )

    report = pipeline_finalize.write_pipeline_failure_report(
        setup=make_pipeline_setup(
            paths=paths,
            task_runtime=task_runtime,
            previous_run_identity={
                "runId": "fetch_original",
                "startedAt": "2026-07-17T07:00:00+00:00",
                "finishedAt": "2026-07-17T07:05:00+00:00",
            },
        ),
        output_dir=tmp_path,
        canonical_rows=[],
        run_id="fetch_failed_after_success",
        error=RuntimeError("fetch boom"),
        finalization_started=False,
    )

    assert report is not None
    summary = report["summary"]
    assert summary["publishedOutputUnchanged"] is True
    assert summary["preservedPreviousOutput"] is True
    assert summary["preservedRunId"] == "fetch_original"
    assert summary["preservedRunStartedAt"] == "2026-07-17T07:00:00+00:00"
    assert summary["preservedRunFinishedAt"] == "2026-07-17T07:05:00+00:00"
    sidecar = json.loads(
        paths.report_path.with_name("jobs-fetch-report-summary.json").read_text(encoding="utf-8")
    )
    assert sidecar["summary"]["preservedRunId"] == "fetch_original"
    assert read_preserved_run_identity(paths.report_path) == {
        "runId": "fetch_original",
        "startedAt": "2026-07-17T07:00:00+00:00",
        "finishedAt": "2026-07-17T07:05:00+00:00",
    }


def test_failed_run_during_writing_outputs_drops_the_preserved_run_identity(
    tmp_path: Path,
) -> None:
    """A failure after the commit started cannot claim the feed was preserved."""
    paths = build_pipeline_paths(tmp_path)
    task_runtime = PipelineTaskRuntime(
        run_id="fetch_failed_writing_outputs",
        started_at="2026-07-17T08:00:00+00:00",
    )
    cast(Any, task_runtime).finalization_phase_key = "writing_outputs"

    report = pipeline_finalize.write_pipeline_failure_report(
        setup=make_pipeline_setup(
            paths=paths,
            task_runtime=task_runtime,
            previous_run_identity={
                "runId": "fetch_original",
                "startedAt": "2026-07-17T07:00:00+00:00",
                "finishedAt": "2026-07-17T07:05:00+00:00",
            },
        ),
        output_dir=tmp_path,
        canonical_rows=[],
        run_id="fetch_failed_writing_outputs",
        error=RuntimeError("output write boom"),
        finalization_started=True,
    )

    assert report is not None
    summary = report["summary"]
    assert summary["publishedOutputUnchanged"] is False
    assert "preservedPreviousOutput" not in summary
    assert "preservedRunId" not in summary
    assert read_preserved_run_identity(paths.report_path) == {}


def test_setup_crash_still_names_the_run_the_feed_preserved(
    tmp_path: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    """A setup crash has no setup object, but the report still names the run."""
    paths = build_pipeline_paths(tmp_path)
    original = {
        "runId": "fetch_original",
        "startedAt": "2026-07-17T07:00:00+00:00",
        "finishedAt": "2026-07-17T07:05:00+00:00",
        "status": "ok",
    }
    paths.report_path.write_text(json.dumps(original), encoding="utf-8")
    paths.report_path.with_name("jobs-fetch-report-summary.json").write_text(
        json.dumps(original), encoding="utf-8"
    )

    report = pipeline_finalize.write_pipeline_failure_report(
        setup=None,
        output_dir=tmp_path,
        canonical_rows=[],
        run_id="fetch_setup_crashed",
        error=RuntimeError("setup boom"),
        finalization_started=False,
        started_at="2026-07-17T08:00:00+00:00",
    )

    assert report is not None
    assert report["summary"]["publishedOutputUnchanged"] is True
    assert report["summary"]["preservedRunId"] == "fetch_original"
    assert read_preserved_run_identity(paths.report_path) == {
        "runId": "fetch_original",
        "startedAt": "2026-07-17T07:00:00+00:00",
        "finishedAt": "2026-07-17T07:05:00+00:00",
    }
    # A healthy read names the run and prints nothing.
    assert capfd.readouterr().err == ""


def test_success_and_failure_reports_count_source_statuses_alike(tmp_path: Path) -> None:
    """Both terminal reports count the same rows through one status helper."""

    source_reports: list[dict[str, Any]] = [
        {"name": "clean", "status": "ok", "keptCount": 1},
        {"name": "padded_ok", "status": " OK ", "keptCount": 1},
        {"name": "failed", "status": " Error ", "error": "boom"},
        {"name": "excluded", "status": "excluded", "exclusionReason": "cadence_skip"},
        {"name": "blank"},
    ]
    task_rows = {
        report["name"]: {
            "id": report["name"],
            "name": report["name"],
            "status": str(report.get("status") or ""),
        }
        for report in source_reports
    }
    summary = jobs_reporting.build_pipeline_summary(
        {},
        [],
        source_reports,
        0,
        False,
        0,
        0,
        0,
        json_bytes=0,
        light_json_bytes=0,
        summary_source_rows=source_reports,
    )
    payload = build_failed_pipeline_report_payload(
        paths=build_pipeline_paths(tmp_path),
        source_reports=source_reports,
        canonical_rows=[],
        runtime_payload={},
        task_runtime=PipelineTaskRuntime(
            run_id="fetch_source_counts",
            started_at="2026-07-17T08:00:00+00:00",
            task_rows=task_rows,
            recent_events=[],
        ),
        started_at="2026-07-17T08:00:00+00:00",
        finished_at="2026-07-17T08:01:00+00:00",
        run_id="fetch_source_counts",
        facts=failure_facts_from_error(RuntimeError("counts boom"), finalization_started=False),
    )

    count_keys = ("sourceCount", "successfulSources", "failedSources", "excludedSources")
    assert {key: summary[key] for key in count_keys} == {
        key: payload["summary"][key] for key in count_keys
    }
    assert summary["sourceCount"] == 5
    assert summary["successfulSources"] == 2
    assert summary["failedSources"] == 1
    assert summary["excludedSources"] == 1
    assert payload["taskProgress"]["counts"]["resolvedSources"] == 4


def test_pipeline_failure_report_without_setup_stamps_finished_after_started(
    tmp_path: Path,
) -> None:
    """The setup-free path derives its start before stamping finishedAt."""
    report = pipeline_finalize.write_pipeline_failure_report(
        setup=None,
        output_dir=tmp_path,
        canonical_rows=[],
        run_id="fetch_setup_clock",
        error=RuntimeError("setup boom"),
        finalization_started=False,
    )

    assert report is not None
    assert report["finishedAt"] >= report["startedAt"]


def test_failure_writer_resolves_shared_inputs_through_finalize_coordinator(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The leaf honours patches applied to pipeline_finalize at call time."""
    paths = build_pipeline_paths(tmp_path)
    task_runtime = PipelineTaskRuntime(
        run_id="fetch_coordinator_seam",
        started_at="2026-07-17T08:00:00+00:00",
    )
    fixed_finished_at = "2026-07-17T08:02:00+00:00"
    monkeypatch.setattr(pipeline_finalize, "now_iso", lambda: fixed_finished_at)
    snapshot_calls: list[Any] = []

    def fake_snapshot(rows: Any) -> list[dict[str, Any]]:
        snapshot_calls.append(rows)
        return []

    monkeypatch.setattr(pipeline_finalize, "snapshot_task_rows", fake_snapshot)
    real_normalize = pipeline_finalize.normalize_fetch_report_payload
    normalized: list[dict[str, Any]] = []

    def counting_normalize(payload: dict[str, Any]) -> dict[str, Any]:
        normalized.append(payload)
        return real_normalize(payload)

    monkeypatch.setattr(pipeline_finalize, "normalize_fetch_report_payload", counting_normalize)

    report = pipeline_finalize.write_pipeline_failure_report(
        setup=make_pipeline_setup(paths=paths, task_runtime=task_runtime),
        output_dir=tmp_path,
        canonical_rows=[],
        run_id="fetch_coordinator_seam",
        error=RuntimeError("seam boom"),
        finalization_started=True,
    )

    assert report is not None
    assert report["finishedAt"] == fixed_finished_at
    assert snapshot_calls == [task_runtime.task_rows]
    assert normalized
