"""The fetch CLI's terminal summary for failed runs and its defensive success read."""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any, cast

import pytest

from src.jobs import finalize_failure_report as finalize_failure_report_mod
from src.jobs import pipeline as pipeline_mod
from src.jobs import pipeline_run_setup as pipeline_run_setup_mod
from src.jobs.finalize_failure_report import failure_context_for, write_pipeline_failure_report
from src.jobs.interfaces import SourceLoader
from src.jobs.pipeline_cli import (
    EXIT_FAILED,
    EXIT_NO_RESULT,
    EXIT_OK,
    _print_pipeline_failure,
    _print_pipeline_summary,
    run_cli,
)
from src.shared.fetch_report_progress import fetch_summary_is_failed


def _cli_args(output_dir: Path) -> argparse.Namespace:
    return argparse.Namespace(
        output_dir=str(output_dir),
        social_config_path=str(output_dir / "social-sources-config.json"),
        social_enabled=False,
        social_lookback_minutes=30,
        only_sources="",
        only_sources_file="",
        skip_successful_sources=False,
        no_seed_existing_output=False,
        timeout=1,
        retries=0,
        backoff=0.0,
        no_preserve_previous_on_empty=False,
        source_ttl_minutes=360,
        max_workers=1,
        max_per_domain=1,
        fetch_strategy="http",
        adapter_http_concurrency=1,
        google_sheets_redirect_concurrency=1,
        static_detail_concurrency=1,
        circuit_breaker_failures=3,
        circuit_breaker_cooldown_minutes=180,
        browser_fallback_cooldown_minutes=30,
        browser_fallback_max_workers=1,
        circuit_breaker_zero_kept=3,
        respect_source_cadence=False,
        hot_source_cadence_minutes=15,
        cold_source_cadence_minutes=60,
        ignore_circuit_breaker=False,
        force_refresh_all=False,
        include_linked_static_validation=False,
        include_pending_provider_migration=False,
        quiet=True,
    )


def _no_loaders(**_kwargs: object) -> list[tuple[str, SourceLoader]]:
    return []


def test_run_cli_prints_the_failure_summary_and_returns_the_failed_exit(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    report_path = tmp_path / "jobs-fetch-report.json"
    payload = {
        "status": "error",
        "summary": {
            "errorCode": "reconciliation_lock_timeout",
            "publishedOutputUnchanged": True,
            "preservedPreviousOutput": True,
            "preservedRunId": "fetch_original",
            "preservedRunStartedAt": "2026-12-01T09:00:00+00:00",
        },
        "outputs": {"report": str(report_path)},
    }

    def _failing_pipeline(**_kwargs: object) -> dict[str, object]:
        error = RuntimeError("lock timeout")
        cast(Any, error).failure_report = payload
        raise error

    code = run_cli(
        _cli_args(tmp_path),
        run_pipeline=_failing_pipeline,
        default_source_loaders=_no_loaders,
    )

    out = capsys.readouterr().out
    assert code == EXIT_FAILED
    assert code not in {EXIT_OK, EXIT_NO_RESULT}
    assert "Jobs fetch failed." in out
    assert "Error code: reconciliation_lock_timeout." in out
    assert (
        "Published output preserved: yes "
        "(run fetch_original started 2026-12-01T09:00:00+00:00)." in out
    )
    assert f"Report: {report_path}" in out
    assert "Jobs fetch completed" not in out


def test_run_cli_summarizes_a_failure_before_the_pipeline_starts(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    def _failing_loaders(**_kwargs: object) -> list[tuple[str, SourceLoader]]:
        raise RuntimeError("adapter import failed")

    code = run_cli(
        _cli_args(tmp_path),
        run_pipeline=lambda **_kwargs: {},
        default_source_loaders=_failing_loaders,
    )

    out = capsys.readouterr().out
    assert code == EXIT_FAILED
    assert "Jobs fetch failed." in out
    assert "Error code: pipeline_failed." in out
    # A report that could not be written names nothing, and says so.
    assert "Published output preserved: unknown." in out
    assert "Report: unknown" in out


def test_run_cli_summarizes_a_failure_whose_report_could_not_be_written(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    def _failing_pipeline(**_kwargs: object) -> dict[str, object]:
        raise RuntimeError("setup exploded")

    code = run_cli(
        _cli_args(tmp_path),
        run_pipeline=_failing_pipeline,
        default_source_loaders=_no_loaders,
    )

    out = capsys.readouterr().out
    assert code == EXIT_FAILED
    assert "Error code: pipeline_failed." in out
    assert "Published output preserved: unknown." in out
    assert "Report: unknown" in out


def test_success_printer_refuses_to_call_a_failure_payload_completed(
    capsys: pytest.CaptureFixture[str],
) -> None:
    code = _print_pipeline_summary(
        {
            "status": "error",
            "summary": {
                "errorCode": "pipeline_finalization_failed",
                "publishedOutputUnchanged": False,
            },
            "outputs": {"report": "data/jobs-fetch-report.json"},
        }
    )

    out = capsys.readouterr().out
    assert code == EXIT_FAILED
    assert "Error code: pipeline_finalization_failed." in out
    assert "Published output preserved: no." in out
    assert "Report: data/jobs-fetch-report.json" in out
    assert "Jobs fetch completed" not in out


def test_success_printer_reads_a_missing_outputs_block_defensively(
    capsys: pytest.CaptureFixture[str],
) -> None:
    code = _print_pipeline_summary({"summary": {"outputCount": 3}})

    out = capsys.readouterr().out
    assert code == EXIT_OK
    assert "Final output: 3 deduplicated jobs" in out
    assert "Report: unknown" in out


def test_success_printer_survives_a_non_object_outputs_block(
    capsys: pytest.CaptureFixture[str],
) -> None:
    code = _print_pipeline_summary(
        {"status": "ok", "summary": {"outputCount": 3}, "outputs": "nope"}
    )

    out = capsys.readouterr().out
    assert code == EXIT_OK
    assert "Report: unknown" in out


def test_success_printer_keeps_the_empty_output_exit_code(
    capsys: pytest.CaptureFixture[str],
) -> None:
    code = _print_pipeline_summary({"status": "ok", "summary": {"outputCount": 0}, "outputs": {}})

    out = capsys.readouterr().out
    assert code == EXIT_NO_RESULT
    assert "Final output: 0 deduplicated jobs" in out


def test_failure_rule_ignores_numeric_error_counts(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert fetch_summary_is_failed({"error": 0}) is False
    assert fetch_summary_is_failed({"error": 3}) is False
    assert fetch_summary_is_failed({"error": "boom"}) is True
    assert fetch_summary_is_failed({"errorCode": "pipeline_failed"}) is True

    code = _print_pipeline_summary(
        {"status": "ok", "summary": {"outputCount": 3, "error": 3}, "outputs": {}}
    )

    out = capsys.readouterr().out
    assert code == EXIT_OK
    assert "Final output: 3 deduplicated jobs" in out


def test_success_printer_treats_a_status_less_error_payload_as_failed(
    capsys: pytest.CaptureFixture[str],
) -> None:
    # The bridge classifies a summary error as a failure even without a status;
    # the terminal printer must not claim such a payload completed.
    code = _print_pipeline_summary(
        {"summary": {"errorCode": "pipeline_failed"}, "outputs": {"report": "r.json"}}
    )

    out = capsys.readouterr().out
    assert code == EXIT_FAILED
    assert "Error code: pipeline_failed." in out
    assert "Jobs fetch completed" not in out


def test_run_cli_prints_the_real_failure_report_path(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    def _fail_setup(**_kwargs: object) -> None:
        raise RuntimeError("setup exploded")

    monkeypatch.setattr(pipeline_run_setup_mod, "prepare_pipeline_run", _fail_setup)

    code = run_cli(
        _cli_args(tmp_path),
        run_pipeline=pipeline_mod.run_pipeline,
        default_source_loaders=_no_loaders,
    )

    out = capsys.readouterr().out
    report_path = tmp_path / "jobs-fetch-report.json"
    assert code == EXIT_FAILED
    assert "Error code: pipeline_failed." in out
    assert f"Report: {report_path}" in out
    assert report_path.is_file()


def test_run_pipeline_carries_the_real_failure_report_on_the_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    def _fail_setup(**_kwargs: object) -> None:
        raise RuntimeError("setup exploded")

    monkeypatch.setattr(pipeline_run_setup_mod, "prepare_pipeline_run", _fail_setup)

    with pytest.raises(RuntimeError) as excinfo:
        pipeline_mod.run_pipeline(output_dir=tmp_path)

    facts, report = failure_context_for(excinfo.value)
    assert facts.error_code == "pipeline_failed"
    assert report is not None
    assert report["status"] == "error"
    assert report["summary"]["errorCode"] == "pipeline_failed"
    assert report["outputs"]["report"] == str(tmp_path / "jobs-fetch-report.json")
    assert (tmp_path / "jobs-fetch-report.json").is_file()


def test_failure_summary_keeps_the_report_when_the_sidecar_write_fails(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    def _fail_sidecar(*_args: object, **_kwargs: object) -> None:
        raise OSError("sidecar failed")

    monkeypatch.setattr(
        finalize_failure_report_mod, "write_fetch_report_summary_artifact", _fail_sidecar
    )
    error = RuntimeError("finalize exploded")
    write_pipeline_failure_report(
        setup=None,
        output_dir=tmp_path,
        canonical_rows=[],
        run_id="run-1",
        error=error,
        finalization_started=True,
    )

    assert _print_pipeline_failure(error) == EXIT_FAILED
    out = capsys.readouterr().out
    assert f"Report: {tmp_path / 'jobs-fetch-report.json'}" in out
    assert (tmp_path / "jobs-fetch-report.json").is_file()


def test_failure_summary_reports_unknown_when_the_report_cannot_be_written(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    def _fail_write(*_args: object, **_kwargs: object) -> str:
        raise OSError("disk full")

    monkeypatch.setattr(finalize_failure_report_mod, "write_hot_text_if_changed", _fail_write)
    error = RuntimeError("boom")
    write_pipeline_failure_report(
        setup=None,
        output_dir=tmp_path,
        canonical_rows=[],
        run_id="run-1",
        error=error,
        finalization_started=False,
    )

    assert _print_pipeline_failure(error) == EXIT_FAILED
    out = capsys.readouterr().out
    assert "Error code: pipeline_failed." in out
    assert "Report: unknown" in out
    assert not (tmp_path / "jobs-fetch-report.json").exists()


def test_failure_writer_carries_the_finalize_stage_facts(tmp_path: Path) -> None:
    error = RuntimeError("finalize exploded")

    report = write_pipeline_failure_report(
        setup=None,
        output_dir=tmp_path,
        canonical_rows=[],
        run_id="run-1",
        error=error,
        finalization_started=True,
    )

    facts, carried = failure_context_for(error)
    assert report is not None and carried is report
    assert facts.error_code == "pipeline_finalization_failed"
    assert report["summary"]["errorCode"] == "pipeline_finalization_failed"
    assert report["summary"]["publishedOutputUnchanged"] is True
