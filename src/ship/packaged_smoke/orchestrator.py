"""Packaged smoke orchestration behind the root facade.

AI boundary owns: packaged smoke scenario orchestration, artifact collection, and report assembly.
AI boundary implement in: this file for packaged smoke orchestration; scenario-specific rehearsals stay in rehearsal leaves.
AI boundary search before contracts: packaged_desktop_smoke root, rehearsal modules, and packaged smoke tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused packaged smoke tests.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import time
from pathlib import Path
from typing import Any

from src.shared.coerce import as_dict as _as_dict
from src.ship.startup_spawn_clock import build_spawn_clock
from src.ship.startup_telemetry import JOBS_ROW_ARTIFACT_QUARANTINE_FAILED_EVENT
from src.storage.baluffo_store import BaluffoStore
from src.storage.task_runtime import TaskRuntimeStore

root: Any | None = None
_EXPECTED_PACKAGED_SMOKE_OPERATIONAL_EXCEPTIONS = (
    OSError,
    RuntimeError,
    TimeoutError,
    ValueError,
    subprocess.SubprocessError,
)


def _root() -> Any:
    if root is None:
        raise RuntimeError("packaged_smoke.orchestrator.root is not configured")
    return root


def _write_successful_jobs_fetch_report(
    data_dir: Path,
    *,
    run_id: str,
    finished_at: str,
    output_count: int,
) -> None:
    """Write the report and sidecar a finished successful fetch leaves behind.

    The launch success gate only trusts a sidecar whose runId and finishedAt match
    the report, so the fixture publishes both halves: a report-only seed would make
    the gate fall back to a full report parse, which the smoke fails as a sidecar
    regression.
    """
    timestamp = str(finished_at or "")
    report = {
        "schemaVersion": 1,
        "runId": run_id,
        "status": "ok",
        "startedAt": timestamp,
        "finishedAt": timestamp,
        "summary": {"status": "ok", "outputCount": int(output_count)},
    }
    (data_dir / "jobs-fetch-report.json").write_text(
        f"{json.dumps(report, separators=(',', ':'))}\n",
        encoding="utf-8",
    )
    summary_artifact = {
        "ok": True,
        "summaryView": True,
        "detailLevel": "summary",
        "runId": run_id,
        "status": "ok",
        "startedAt": timestamp,
        "finishedAt": timestamp,
        "summary": {"status": "ok", "outputCount": int(output_count)},
        "taskProgress": {"active": False},
        "sourceCount": 0,
        "sourcesTruncated": False,
    }
    (data_dir / "jobs-fetch-report-summary.json").write_text(
        json.dumps(summary_artifact, separators=(",", ":")),
        encoding="utf-8",
    )


def _seed_jobs_pipeline_smoke_feed(data_dir: Path, *, finished_at: str) -> None:
    data_dir.mkdir(parents=True, exist_ok=True)
    run_id = "packaged-smoke-seed-run"
    row = {
        "id": "packaged-smoke-seed-job",
        "title": "Packaged Smoke Seed Job",
        "company": "Packaged Smoke Studio",
        "location": "Remote",
        "country": "Remote",
        "city": "",
        "source": "packaged_smoke",
    }
    _write_successful_jobs_fetch_report(
        data_dir,
        run_id=run_id,
        finished_at=finished_at,
        output_count=1,
    )
    feed = f"{json.dumps([row], separators=(',', ':'))}\n"
    (data_dir / "jobs-unified-light.json").write_text(feed, encoding="utf-8")
    (data_dir / "jobs-unified.json").write_text(feed, encoding="utf-8")


def _seed_jobs_pipeline_smoke_feed_if_needed(
    *,
    node_smoke_script: Path,
    jobs_pipeline_script: Path,
    data_dir: Path,
    finished_at: str,
) -> bool:
    if node_smoke_script != jobs_pipeline_script.resolve():
        return False
    _seed_jobs_pipeline_smoke_feed(data_dir, finished_at=finished_at)
    return True


JOBS_FEED_RECOVERY_SEED_RUN_ID = "packaged-smoke-pipeline-feed-lost"
JOBS_FEED_RECOVERY_FEED_ARTIFACTS = (
    "jobs-unified-light.json",
    "jobs-unified-light.json.gz",
    "jobs-unified.json",
    "jobs-unified.json.gz",
    "jobs-unified.csv",
)


def _seed_jobs_feed_recovery_smoke_state(data_dir: Path, *, finished_at: str) -> None:
    """Leave a completed pipeline and a successful report, but no feed at all.

    A quarantine or a failed fetch leaves exactly this state, and the admission
    regression only appears while both survive: the bridge refused the rebuild as
    already completed and the page dead-ended on the missing feed.
    """
    data_dir.mkdir(parents=True, exist_ok=True)
    for name in JOBS_FEED_RECOVERY_FEED_ARTIFACTS:
        (data_dir / name).unlink(missing_ok=True)
    _write_successful_jobs_fetch_report(
        data_dir,
        run_id=JOBS_FEED_RECOVERY_SEED_RUN_ID,
        finished_at=finished_at,
        output_count=1,
    )
    with BaluffoStore(data_dir) as store:
        TaskRuntimeStore(store).upsert_task_run(
            {
                "runId": JOBS_FEED_RECOVERY_SEED_RUN_ID,
                "taskType": "pipeline",
                "status": "succeeded",
                "startedAt": str(finished_at or ""),
                "finishedAt": str(finished_at or ""),
                "terminalReason": "completed",
                "summary": {
                    "status": "completed",
                    "source": "packaged_jobs_feed_recovery_seed",
                },
            }
        )


def _seed_jobs_feed_recovery_smoke_state_if_needed(
    *,
    node_smoke_script: Path,
    jobs_feed_recovery_script: Path,
    data_dir: Path,
    finished_at: str,
) -> bool:
    if node_smoke_script != jobs_feed_recovery_script.resolve():
        return False
    _seed_jobs_feed_recovery_smoke_state(data_dir, finished_at=finished_at)
    return True


def _apply_jobs_report_gate_check(report: dict[str, Any], *, require_row: bool = False) -> bool:
    """Fail the smoke on a full-report gate read, or when half the launch stopped
    journaling which artifact settled the gate.

    The launch journals ``desktop_launch_jobs_report_gate`` with the artifact that
    settled the jobs success gate. ``reader: "summary-sidecar"`` is the bounded
    fast path; ``reader: "full-report"`` parses the whole report and is a
    regression that must block a release rather than only cost startup time.

    ``require_row`` is set by the jobs-pipeline lane, whose seeded row artifacts
    guarantee the gate runs: a missing journal row there means the row that makes
    the gate observable was lost, which would otherwise let a sidecar regression
    pass silently.

    Every launch process journals either a reader row (it had artifacts and read
    one) or a ``desktop_launch_jobs_report_gate_skipped`` row (nothing to read), so
    the smoke requires both the site and the bridge to appear: a process missing
    from both events has stopped reporting whether the gate ran, which would hide
    a sidecar regression in that half of the launch. A launch that journaled
    nothing at all never reached the gate, and the other startup checks own it.

    A crashed quarantine takes priority: every ``jobs_row_artifact_quarantine_failed``
    row is reported in one failure, each half with its own recorded error, rather
    than as that half silently missing its gate row.
    """
    deps = _root()
    scenarios = report.setdefault("scenarios", [])
    if any(str(row.get("slug") or "") == "startup-jobs-report-gate" for row in scenarios):
        return True
    rows = list(report.get("startupMetrics") or [])
    quarantine_failures: list[dict[str, str]] = []
    for row in rows:
        if str(row.get("event") or "").strip() != JOBS_ROW_ARTIFACT_QUARANTINE_FAILED_EVENT:
            continue
        fields = deps.startup_metric_fields(row)
        failure = {
            "process": str(fields.get("process") or "").strip() or "unknown",
            "dataDir": str(fields.get("dataDir") or "").strip(),
            "error": str(fields.get("error") or "").strip() or "no error recorded",
        }
        if failure not in quarantine_failures:
            quarantine_failures.append(failure)
    if quarantine_failures:
        message = "Jobs row artifact quarantine failed in " + "; ".join(
            f"the {failure['process']} process "
            f"(dataDir={failure['dataDir'] or 'unknown'}): {failure['error']}"
            for failure in quarantine_failures
        )
        scenarios.append(
            {
                "name": "Jobs Row Artifact Quarantine",
                "slug": "jobs-row-artifact-quarantine",
                "status": "failed",
                "durationMs": 0,
                "error": message,
                "failures": quarantine_failures,
            }
        )
        _mark_jobs_report_gate_failure(
            report,
            step="jobs-row-artifact-quarantine",
            message=message,
            category=JOBS_ROW_ARTIFACT_QUARANTINE_FAILED_EVENT,
        )
        return True
    fields = deps.jobs_report_gate_full_report_read(rows)
    if fields:
        duration_ms = int(float(fields.get("durationMs") or 0))
        message = (
            "Startup jobs report gate read the full fetch report instead of its summary "
            f"sidecar (reader=full-report, durationMs={duration_ms}, "
            f"reportFinishedAt={str(fields.get('reportFinishedAt') or '') or 'none'})."
        )
        scenarios.append(
            {
                "name": "Startup Jobs Report Gate",
                "slug": "startup-jobs-report-gate",
                "status": "failed",
                "durationMs": duration_ms,
                "error": message,
                "reader": str(fields.get("reader") or ""),
                "reportRunId": str(fields.get("reportRunId") or ""),
            }
        )
        _mark_jobs_report_gate_failure(
            report,
            message=message,
            category="startup_jobs_report_gate_full_report",
        )
        return True
    missing_processes = list(
        deps.jobs_report_gate_missing_processes(rows, require_reader=require_row)
    )
    if not missing_processes:
        return False
    if require_row:
        # The lane seeded row artifacts, so a skip row there means the fixture
        # never exercised the reader it exists to measure.
        message = (
            "Startup jobs report gate journaled no reader row for "
            f"{', '.join(missing_processes)} although the jobs-pipeline lane seeded row "
            "artifacts, so the sidecar fast path is unobserved in that half of the launch."
        )
    else:
        message = (
            "Startup journal has no desktop_launch_jobs_report_gate row for "
            f"{', '.join(missing_processes)}; that half of the launch stopped reporting "
            "whether the gate ran (neither a reader row nor a gate-skipped row), so a "
            "sidecar regression there would ship unobserved."
        )
    scenarios.append(
        {
            "name": "Startup Jobs Report Gate",
            "slug": "startup-jobs-report-gate",
            "status": "failed",
            "durationMs": 0,
            "error": message,
            "reader": "",
            "reportRunId": "",
            "missingProcesses": missing_processes,
        }
    )
    _mark_jobs_report_gate_failure(
        report,
        message=message,
        category="startup_jobs_report_gate_missing",
    )
    return True


def _mark_jobs_report_gate_failure(
    report: dict[str, Any],
    *,
    message: str,
    category: str,
    step: str = "startup-jobs-report-gate",
) -> None:
    report["ok"] = False
    report["failure"] = _root().build_failure_payload(
        step,
        message,
        category=category,
    )


def _record_rehearsal_artifacts(
    report: dict[str, Any],
    rehearsal: dict[str, Any],
    mappings: tuple[tuple[str, str], ...],
) -> None:
    details = _as_dict(rehearsal.get("details"))
    for src_key, artifact_key in mappings:
        value = str(details.get(src_key) or "").strip()
        if value:
            report["artifacts"][artifact_key] = value


def _apply_rehearsal_result(
    report: dict[str, Any],
    rehearsal: dict[str, Any],
    *,
    artifact_mappings: tuple[tuple[str, str], ...],
    failure_step: str,
    failure_message: str,
) -> dict[str, Any]:
    deps = _root()
    report["scenarios"].append(rehearsal)
    _record_rehearsal_artifacts(report, rehearsal, artifact_mappings)
    report["ok"] = str(rehearsal.get("status")) == "passed"
    if not report["ok"]:
        report["failure"] = deps.build_failure_payload(
            failure_step,
            str(rehearsal.get("error") or failure_message),
        )
    return report


def _run_reclaim_rehearsal_mode_if_requested(
    *,
    args: argparse.Namespace,
    report: dict[str, Any],
    exe_path: Path,
    artifacts_dir: Path,
    runtime_timeout_s: float,
) -> dict[str, Any] | None:
    """Run one of the reclaim-focused packaged modes, or pass through."""
    deps = _root()
    if bool(args.orphan_reclaim_rehearsal):
        rehearsal = deps.run_packaged_orphan_reclaim_rehearsal(
            exe_path=exe_path,
            artifacts_dir=artifacts_dir,
            runtime_timeout_s=runtime_timeout_s,
        )
        return _apply_rehearsal_result(
            report,
            rehearsal,
            artifact_mappings=(
                ("runtimeStdout", "orphanRehearsalRuntimeStdout"),
                ("runtimeStderr", "orphanRehearsalRuntimeStderr"),
                ("staleSiteStdout", "orphanRehearsalSiteStdout"),
                ("staleSiteStderr", "orphanRehearsalSiteStderr"),
                ("staleBridgeStdout", "orphanRehearsalBridgeStdout"),
                ("staleBridgeStderr", "orphanRehearsalBridgeStderr"),
            ),
            failure_step="packaged-orphan-reclaim-rehearsal",
            failure_message="Packaged orphan reclaim rehearsal failed.",
        )
    if bool(getattr(args, "admin_reclaim_startup_rehearsal", False)):
        rehearsal = deps.run_packaged_admin_reclaim_startup_rehearsal(
            exe_path=exe_path,
            artifacts_dir=artifacts_dir,
            runtime_timeout_s=runtime_timeout_s,
        )
        return _apply_rehearsal_result(
            report,
            rehearsal,
            artifact_mappings=(
                ("runtimeStdout", "adminReclaimStartupRuntimeStdout"),
                ("runtimeStderr", "adminReclaimStartupRuntimeStderr"),
            ),
            failure_step="packaged-admin-reclaim-startup-rehearsal",
            failure_message="Packaged admin automatic reclaim startup rehearsal failed.",
        )
    return None


def _run_rehearsal_mode_if_requested(
    *,
    args: argparse.Namespace,
    report: dict[str, Any],
    exe_path: Path,
    artifacts_dir: Path,
) -> dict[str, Any] | None:
    deps = _root()
    runtime_timeout_s = float(args.runtime_timeout or deps.DEFAULT_RUNTIME_TIMEOUT_S)
    if bool(args.desktop_update_rehearsal):
        rehearsal = deps.run_desktop_update_rehearsal(
            exe_path=exe_path,
            artifacts_dir=artifacts_dir,
            runtime_timeout_s=runtime_timeout_s,
        )
        return _apply_rehearsal_result(
            report,
            rehearsal,
            artifact_mappings=(
                ("helperStdoutLog", "helperStdout"),
                ("helperStderrLog", "helperStderr"),
                ("helperDiagnosticsLog", "helperDiagnostics"),
            ),
            failure_step="desktop-update-rehearsal",
            failure_message="Packaged desktop update rehearsal failed.",
        )
    if bool(args.desktop_update_path_rehearsal):
        rehearsal = deps.run_desktop_update_path_rehearsal(
            exe_path=exe_path,
            artifacts_dir=artifacts_dir,
            runtime_timeout_s=runtime_timeout_s,
        )
        return _apply_rehearsal_result(
            report,
            rehearsal,
            artifact_mappings=(
                ("helperStdoutLog", "helperStdout"),
                ("helperStderrLog", "helperStderr"),
                ("helperDiagnosticsLog", "helperDiagnostics"),
            ),
            failure_step="desktop-update-path-rehearsal",
            failure_message="Packaged desktop update path rehearsal failed.",
        )
    if bool(args.desktop_update_rollback_rehearsal):
        rehearsal = deps.run_desktop_update_rollback_rehearsal(
            exe_path=exe_path,
            artifacts_dir=artifacts_dir,
            runtime_timeout_s=runtime_timeout_s,
        )
        return _apply_rehearsal_result(
            report,
            rehearsal,
            artifact_mappings=(
                ("helperStdoutLog", "helperStdout"),
                ("helperStderrLog", "helperStderr"),
                ("helperDiagnosticsLog", "helperDiagnostics"),
            ),
            failure_step="desktop-update-rollback-rehearsal",
            failure_message="Packaged desktop update rollback rehearsal failed.",
        )
    if bool(args.desktop_update_repair_rehearsal):
        rehearsal = deps.run_desktop_update_repair_rehearsal(
            exe_path=exe_path,
            artifacts_dir=artifacts_dir,
            runtime_timeout_s=runtime_timeout_s,
        )
        return _apply_rehearsal_result(
            report,
            rehearsal,
            artifact_mappings=(
                ("helperStdoutLog", "helperStdout"),
                ("helperStderrLog", "helperStderr"),
                ("helperDiagnosticsLog", "helperDiagnostics"),
            ),
            failure_step="desktop-update-repair-rehearsal",
            failure_message="Packaged desktop update repair rehearsal failed.",
        )
    if bool(args.desktop_update_reextract_rehearsal):
        rehearsal = deps.run_desktop_update_reextract_rehearsal(
            exe_path=exe_path,
            artifacts_dir=artifacts_dir,
            runtime_timeout_s=runtime_timeout_s,
        )
        return _apply_rehearsal_result(
            report,
            rehearsal,
            artifact_mappings=(
                ("helperStdoutLog", "helperStdout"),
                ("helperStderrLog", "helperStderr"),
                ("helperDiagnosticsLog", "helperDiagnostics"),
            ),
            failure_step="desktop-update-reextract-rehearsal",
            failure_message="Packaged desktop update re-extract rehearsal failed.",
        )
    reclaim_rehearsal = _run_reclaim_rehearsal_mode_if_requested(
        args=args,
        report=report,
        exe_path=exe_path,
        artifacts_dir=artifacts_dir,
        runtime_timeout_s=runtime_timeout_s,
    )
    if reclaim_rehearsal is not None:
        return reclaim_rehearsal
    if bool(args.browser_job_rehearsal):
        rehearsal = deps.run_packaged_browser_job_rehearsal(
            exe_path=exe_path,
            artifacts_dir=artifacts_dir,
            runtime_timeout_s=runtime_timeout_s,
        )
        return _apply_rehearsal_result(
            report,
            rehearsal,
            artifact_mappings=(
                ("runtimeStdout", "browserJobRehearsalRuntimeStdout"),
                ("runtimeStderr", "browserJobRehearsalRuntimeStderr"),
                ("startupMetrics", "browserJobRehearsalStartupMetrics"),
            ),
            failure_step="packaged-browser-job-rehearsal",
            failure_message="Packaged browser job rehearsal failed.",
        )
    if bool(getattr(args, "desktop_lifecycle_rehearsal", False)):
        rehearsal = deps.run_packaged_desktop_lifecycle_rehearsal(
            exe_path=exe_path,
            artifacts_dir=artifacts_dir,
            runtime_timeout_s=runtime_timeout_s,
        )
        return _apply_rehearsal_result(
            report,
            rehearsal,
            artifact_mappings=(
                ("falseIdleRuntimeStdout", "desktopLifecycleFalseIdleRuntimeStdout"),
                ("falseIdleRuntimeStderr", "desktopLifecycleFalseIdleRuntimeStderr"),
                ("falseIdleStartupMetrics", "desktopLifecycleFalseIdleStartupMetrics"),
                ("falseIdleNodeReport", "desktopLifecycleFalseIdleNodeReport"),
                ("falseIdleNodeStdout", "desktopLifecycleFalseIdleNodeStdout"),
                ("falseIdleNodeStderr", "desktopLifecycleFalseIdleNodeStderr"),
                ("closeCleanupRuntimeStdout", "desktopLifecycleCloseRuntimeStdout"),
                ("closeCleanupRuntimeStderr", "desktopLifecycleCloseRuntimeStderr"),
                ("closeCleanupStartupMetrics", "desktopLifecycleCloseStartupMetrics"),
            ),
            failure_step="packaged-desktop-lifecycle-rehearsal",
            failure_message="Packaged desktop lifecycle rehearsal failed.",
        )
    if bool(getattr(args, "active_task_close_rehearsal", False)):
        rehearsal = deps.run_packaged_active_task_close_rehearsal(
            exe_path=exe_path,
            artifacts_dir=artifacts_dir,
            runtime_timeout_s=runtime_timeout_s,
        )
        return _apply_rehearsal_result(
            report,
            rehearsal,
            artifact_mappings=(
                ("runtimeStdout", "activeTaskCloseRuntimeStdout"),
                ("runtimeStderr", "activeTaskCloseRuntimeStderr"),
                ("startupMetrics", "activeTaskCloseStartupMetrics"),
                ("nodeReport", "activeTaskCloseNodeReport"),
                ("nodeStdout", "activeTaskCloseNodeStdout"),
                ("nodeStderr", "activeTaskCloseNodeStderr"),
            ),
            failure_step="packaged-active-task-close-rehearsal",
            failure_message="Packaged active-task close rehearsal failed.",
        )
    return None


def _run_runtime_pins_lane_if_requested(
    *,
    args: argparse.Namespace,
    report: dict[str, Any],
    exe_path: Path,
    artifacts_dir: Path,
    node_smoke_script: Path,
) -> None:
    """Prove the packaged Scrapy and Playwright pins inside the executable.

    Only the first-run lane runs it: that is the lane whose release claim is
    that the packaged bundle can fetch, and its desktop-only checks never touch
    either library. The lane asserts both versions and a JavaScript-executing
    browser fetch, and fails the run when either proof is missing.
    """
    deps = _root()
    first_run_script = Path(deps.FIRST_RUN_JOBS_NODE_SMOKE_SCRIPT).resolve()
    if Path(node_smoke_script).resolve() != first_run_script:
        return
    scenario = deps.run_runtime_pins_check(
        exe_path=exe_path,
        artifacts_dir=artifacts_dir,
        timeout_s=float(args.runtime_timeout or deps.DEFAULT_RUNTIME_TIMEOUT_S),
    )
    report["scenarios"].append(scenario)
    print("." if str(scenario.get("status")) == "passed" else "X", end="", flush=True)
    if str(scenario.get("status")) == "passed":
        return
    report["ok"] = False
    report["failure"] = deps.build_failure_payload(
        "runtime-pins",
        str(scenario.get("error") or "Packaged runtime pins check failed."),
        category="packaged_runtime_pins",
    )


def _append_startup_profile_scenario(
    report: dict[str, Any],
    *,
    startup_profile: dict[str, Any],
) -> None:
    report["scenarios"].append(
        {
            "name": "Startup Profile",
            "slug": "startup-profile",
            "status": "passed" if str(startup_profile.get("status")) == "passed" else "failed",
            "durationMs": int(startup_profile.get("firstUsableMs") or 0),
            "error": ""
            if str(startup_profile.get("status")) == "passed"
            else str(startup_profile.get("classification") or "startup profile threshold exceeded"),
            "startupProfile": startup_profile,
        }
    )


def _startup_profile_regression_message(startup_profile: dict[str, Any]) -> str:
    regressions = [
        row for row in startup_profile.get("perfRegressions") or [] if isinstance(row, dict)
    ]
    if not regressions:
        return str(startup_profile.get("classification") or "startup profile threshold exceeded")
    worst = next(
        (row for row in regressions if str(row.get("severity") or "").strip() == "critical"),
        regressions[0],
    )
    return (
        f"Startup profile threshold exceeded: {worst.get('stage')} "
        f"{int(worst.get('durationMs') or 0)}ms > {int(worst.get('thresholdMs') or 0)}ms."
    )


def _apply_startup_threshold_gate(
    report: dict[str, Any],
    *,
    startup_profile: dict[str, Any],
) -> None:
    if not startup_profile.get("perfRegressions"):
        return
    deps = _root()
    report["ok"] = False
    report["failure"] = deps.build_failure_payload(
        "startup-profile-threshold",
        _startup_profile_regression_message(startup_profile),
        category="startup_profile_threshold_exceeded",
    )


def _build_initial_report(
    *,
    started_at: str,
    artifacts_dir: Path,
    runtime_data_dir: Path,
    report_path: Path,
    stdout_path: Path,
    stderr_path: Path,
    site_base_url: str,
    bridge_base_url: str,
    exe_path: Path,
    preferred_probe_browser_name: str,
    preferred_probe_browser_path: str,
    startup_probe: bool,
    rebuild_output_dir: Path | None,
) -> dict[str, Any]:
    report: dict[str, Any] = {
        "ok": False,
        "startedAt": started_at,
        "finishedAt": "",
        "exePath": str(exe_path),
        "dataDir": str(runtime_data_dir),
        "siteBaseUrl": site_base_url,
        "bridgeBaseUrl": bridge_base_url,
        "startupMetrics": [],
        "bridgeReady": False,
        "scenarios": [],
        "startupProfile": {},
        "memoryMetrics": {},
        "artifacts": {
            "artifactsDir": str(artifacts_dir),
            "reportPath": str(report_path),
            "exeStdout": str(stdout_path),
            "exeStderr": str(stderr_path),
        },
        "environment": {},
        "probeBrowser": {
            "requiredManagedWindow": bool(startup_probe),
            "preferredBrowserName": preferred_probe_browser_name,
            "preferredBrowserPath": preferred_probe_browser_path,
            "selectedBrowserName": "",
            "selectedBrowserPath": "",
            "launchMode": "",
            "launchError": "",
            "launchErrorType": "",
            "windowClosedReason": "",
        },
        "failure": None,
    }
    if rebuild_output_dir is not None:
        report["artifacts"]["rebuiltPortableDir"] = str(rebuild_output_dir)
    return report


def _capture_startup_failure_metrics(
    report: dict[str, Any],
    *,
    runtime_data_dir: Path,
    bridge_base_url: str,
    startup_page: str,
    profile_mode: str,
    preferred_probe_browser_name: str,
    preferred_probe_browser_path: str,
    artifacts_dir: Path,
    error_message: str,
    spawn_epoch_ms: float | None,
) -> None:
    deps = _root()
    partial_metrics = _load_failure_startup_metrics(
        report,
        runtime_data_dir=runtime_data_dir,
        bridge_base_url=bridge_base_url,
    )
    if not partial_metrics:
        return
    report["startupMetrics"] = partial_metrics
    startup_profile = deps.summarize_startup_metrics(
        partial_metrics,
        page=startup_page,
        profile_mode=profile_mode,
    )
    startup_profile = deps.refine_startup_probe_summary(
        startup_profile,
        partial_metrics,
        error_message=error_message,
        preferred_browser_name=preferred_probe_browser_name,
        preferred_browser_path=preferred_probe_browser_path,
    )
    _attach_spawn_clock(
        startup_profile,
        partial_metrics,
        spawn_epoch_ms=spawn_epoch_ms,
        page=startup_page,
    )
    report["startupProfile"] = startup_profile
    report["probeBrowser"] = deps.startup_probe_browser_details(
        partial_metrics,
        preferred_browser_name=preferred_probe_browser_name,
        preferred_browser_path=preferred_probe_browser_path,
    )
    report["artifacts"]["startupProfileSummary"] = str(
        artifacts_dir / "startup-profile-summary.json"
    )
    deps.write_startup_summary(artifacts_dir / "startup-profile-summary.json", startup_profile)
    if not any(
        str(row.get("slug")) == "startup-profile"
        for row in report["scenarios"]
        if isinstance(row, dict)
    ):
        _append_startup_profile_scenario(report, startup_profile=startup_profile)


def _attach_spawn_clock(
    startup_profile: dict[str, Any],
    rows: list[dict[str, Any]],
    *,
    spawn_epoch_ms: float | None,
    page: str,
) -> None:
    """Add the spawn-relative marks when the harness knows its spawn time."""
    if spawn_epoch_ms is None:
        return
    spawn_clock = build_spawn_clock(
        rows,
        spawn_epoch_ms=spawn_epoch_ms,
        page=page,
    )
    # A launch that crashed before journaling anything has no marks; an empty
    # block would read as a measured zero rather than as missing evidence.
    if spawn_clock.get("marks"):
        startup_profile["spawnClock"] = spawn_clock


def _load_failure_startup_metrics(
    report: dict[str, Any],
    *,
    runtime_data_dir: Path,
    bridge_base_url: str,
) -> list[dict[str, Any]]:
    deps = _root()
    partial_metrics = [
        row for row in list(report.get("startupMetrics") or []) if isinstance(row, dict)
    ]
    if not partial_metrics:
        try:
            partial_metrics = deps.fetch_startup_metrics(bridge_base_url, limit=1000)
        except (OSError, ValueError):
            partial_metrics = []
    if not partial_metrics:
        partial_metrics = deps.read_startup_metrics_file(runtime_data_dir, limit=1000)
    return [row for row in partial_metrics if isinstance(row, dict)]


def _start_process_memory_sampler(process: subprocess.Popen[Any] | None) -> Any | None:
    if process is None:
        return None
    deps = _root()
    memory_sampler = deps.ProcessMemorySampler(int(getattr(process, "pid", 0) or 0))
    memory_sampler.start()
    return memory_sampler


def _stop_process_memory_sampler(memory_sampler: Any | None) -> dict[str, Any]:
    if memory_sampler is None:
        return {}
    metrics = memory_sampler.stop()
    return dict(metrics) if isinstance(metrics, dict) else {}


def run_packaged_smoke(args: argparse.Namespace) -> dict[str, Any]:
    deps = _root()
    started_at = deps.utc_now_iso()
    run_token = deps.generate_packaged_smoke_run_token()
    artifacts_dir = (
        Path(args.artifacts_dir or (deps.DEFAULT_ARTIFACT_ROOT / run_token)).expanduser().resolve()
    )
    runtime_data_dir = artifacts_dir / "runtime-data"
    embedded_artifacts_dir = artifacts_dir / "embedded-runtime-probes"
    stdout_path = artifacts_dir / "desktop-exe.stdout.log"
    stderr_path = artifacts_dir / "desktop-exe.stderr.log"
    latest_report_path = Path(args.report_path or deps.DEFAULT_REPORT_PATH).expanduser().resolve()
    report_path = artifacts_dir / "report.json"
    site_port = int(args.site_port or deps.choose_free_port())
    bridge_port = int(args.bridge_port or deps.choose_free_port())
    site_base_url = f"http://127.0.0.1:{site_port}"
    bridge_base_url = f"http://127.0.0.1:{bridge_port}"
    startup_probe = bool(args.startup_probe or args.profile_only)
    embedded_probes = bool(args.embedded_probes)
    profile_mode = "warm" if str(args.profile_mode or "").strip().lower() == "warm" else "cold"
    open_path = str(args.open_path or "jobs.html").strip() or "jobs.html"
    node_smoke_script = (
        Path(args.node_smoke_script or deps.DEFAULT_NODE_SMOKE_SCRIPT).expanduser().resolve()
    )
    if artifacts_dir.parent == deps.DEFAULT_ARTIFACT_ROOT.resolve():
        deps.prune_packaged_smoke_artifacts(
            deps.DEFAULT_ARTIFACT_ROOT,
            keep_recent_runs=deps.DEFAULT_ARTIFACT_RETENTION_RUNS,
            file_retention_s=deps.DEFAULT_ARTIFACT_FILE_RETENTION_S,
            current_artifacts_dir=artifacts_dir,
        )
    artifacts_dir.mkdir(parents=True, exist_ok=True)
    runtime_data_dir.mkdir(parents=True, exist_ok=True)
    embedded_artifacts_dir.mkdir(parents=True, exist_ok=True)
    seeded_jobs_feed = _seed_jobs_pipeline_smoke_feed_if_needed(
        node_smoke_script=node_smoke_script,
        jobs_pipeline_script=deps.JOBS_PIPELINE_NODE_SMOKE_SCRIPT,
        data_dir=runtime_data_dir,
        finished_at=started_at,
    )
    _seed_jobs_feed_recovery_smoke_state_if_needed(
        node_smoke_script=node_smoke_script,
        jobs_feed_recovery_script=deps.JOBS_FEED_RECOVERY_NODE_SMOKE_SCRIPT,
        data_dir=runtime_data_dir,
        finished_at=started_at,
    )
    runtime_env = os.environ.copy()
    runtime_env.update(
        deps.packaged_runtime_env_overrides(
            node_smoke_script,
            artifacts_dir=artifacts_dir,
            session_scope="runtime",
            startup_probe=startup_probe,
            profile_mode=profile_mode,
            fetch_evidence_mode=str(
                getattr(args, "fetch_evidence_mode", "deterministic") or "deterministic"
            ),
        )
    )
    deps.clear_packaged_desktop_session_state(runtime_env)
    preferred_probe_browser_name = ""
    preferred_probe_browser_path = ""
    startup_page = Path(open_path).stem or "jobs"
    requested_exe_path = Path(args.exe_path or deps.DEFAULT_EXE_PATH).expanduser().resolve()
    rebuild_output_dir = (
        artifacts_dir / "portable-build"
        if bool(args.rebuild) and requested_exe_path == deps.DEFAULT_EXE_PATH.resolve()
        else None
    )
    exe_path = requested_exe_path
    report = _build_initial_report(
        started_at=started_at,
        artifacts_dir=artifacts_dir,
        runtime_data_dir=runtime_data_dir,
        report_path=report_path,
        stdout_path=stdout_path,
        stderr_path=stderr_path,
        site_base_url=site_base_url,
        bridge_base_url=bridge_base_url,
        exe_path=exe_path,
        preferred_probe_browser_name=preferred_probe_browser_name,
        preferred_probe_browser_path=preferred_probe_browser_path,
        startup_probe=startup_probe,
        rebuild_output_dir=rebuild_output_dir,
    )

    process: subprocess.Popen[Any] | None = None
    spawn_epoch_ms: float | None = None
    memory_sampler: Any | None = None
    stdout_handle = None
    stderr_handle = None
    try:
        if startup_probe:
            preferred_probe_browser = deps.select_startup_probe_browser(runtime_env)
            preferred_probe_browser_name = str(
                preferred_probe_browser.get("browserName") or ""
            ).strip()
            preferred_probe_browser_path = str(
                preferred_probe_browser.get("browserPath") or ""
            ).strip()
            runtime_env[deps.desktop_app_mod.PREFERRED_BROWSER_PATH_ENV] = (
                preferred_probe_browser_path
            )
            report["probeBrowser"]["preferredBrowserName"] = preferred_probe_browser_name
            report["probeBrowser"]["preferredBrowserPath"] = preferred_probe_browser_path
        exe_path = deps.ensure_portable_exe(
            requested_exe_path,
            rebuild=bool(args.rebuild),
            rebuild_output_dir=rebuild_output_dir,
        )
        report["exePath"] = str(exe_path)
        report["environment"] = deps.collect_packaged_smoke_env_diagnostics(
            artifacts_dir=artifacts_dir,
            requested_exe_path=requested_exe_path,
            exe_path=exe_path,
            node_smoke_script=node_smoke_script,
            rebuilt_portable_dir=rebuild_output_dir,
            env=runtime_env,
        )
        if bool(args.sync_rehearsal):
            rehearsal = deps.run_packaged_sync_rehearsal(
                exe_path=exe_path,
                artifacts_dir=artifacts_dir,
                runtime_timeout_s=float(args.runtime_timeout or deps.DEFAULT_RUNTIME_TIMEOUT_S),
            )
            return _apply_rehearsal_result(
                report,
                rehearsal,
                artifact_mappings=(
                    ("runtimeStdout", "syncRehearsalStdout"),
                    ("runtimeStderr", "syncRehearsalStderr"),
                    ("performanceProfileSnapshot", "performanceProfileSnapshot"),
                    ("storageMetricsSnapshot", "storageMetricsSnapshot"),
                ),
                failure_step="packaged-sync-rehearsal",
                failure_message="Packaged sync rehearsal failed.",
            )
        rehearsal_report = _run_rehearsal_mode_if_requested(
            args=args,
            report=report,
            exe_path=exe_path,
            artifacts_dir=artifacts_dir,
        )
        if rehearsal_report is not None:
            return rehearsal_report
        if profile_mode == "warm":
            deps.run_warmup_launch(
                exe_path,
                artifacts_root=artifacts_dir,
                open_path=open_path,
                runtime_timeout_s=float(args.runtime_timeout or deps.DEFAULT_RUNTIME_TIMEOUT_S),
                startup_probe=startup_probe,
                env=runtime_env,
            )
        if embedded_probes and not bool(args.profile_only):
            embedded_scenarios = [
                deps.run_embedded_runtime_probe(
                    exe_path=exe_path,
                    probe=probe,
                    artifacts_root=embedded_artifacts_dir,
                    runtime_timeout_s=float(args.runtime_timeout or deps.DEFAULT_RUNTIME_TIMEOUT_S),
                    startup_probe=startup_probe,
                    profile_mode=profile_mode,
                    env=runtime_env,
                )
                for probe in deps.EMBEDDED_PAGE_PROBES
            ]
            for row in embedded_scenarios:
                print("." if str(row.get("status")) == "passed" else "X", end="", flush=True)
            report["scenarios"].extend(embedded_scenarios)
            first_failed_embedded = next(
                (row for row in embedded_scenarios if str(row.get("status")) != "passed"),
                None,
            )
            if first_failed_embedded:
                raise RuntimeError(
                    f"{first_failed_embedded.get('name', 'Embedded probe')} failed: {first_failed_embedded.get('error', '')}".strip()
                )
        spawn_epoch_ms = time.time() * 1000.0
        process, stdout_handle, stderr_handle = deps.launch_packaged_exe(
            exe_path,
            site_port=site_port,
            bridge_port=bridge_port,
            data_dir=runtime_data_dir,
            stdout_path=stdout_path,
            stderr_path=stderr_path,
            open_path=open_path,
            startup_probe=startup_probe,
            env=runtime_env,
        )
        memory_sampler = _start_process_memory_sampler(process)
        runtime_state = deps.wait_for_packaged_runtime(
            process,
            site_base_url=site_base_url,
            bridge_base_url=bridge_base_url,
            timeout_s=float(args.runtime_timeout or deps.DEFAULT_RUNTIME_TIMEOUT_S),
            open_path=open_path,
            required_events=deps.STARTUP_REQUIRED_EVENTS,
            require_managed_window=startup_probe,
            require_page_ready=not startup_probe,
        )
        report["bridgeReady"] = True
        report["startupMetrics"] = runtime_state.get("startupMetrics") or []
        if startup_probe:
            report["startupMetrics"] = deps.wait_for_runtime_events(
                bridge_base_url,
                deps.startup_profile_required_events(startup_page),
                timeout_s=max(5.0, float(args.runtime_timeout or deps.DEFAULT_RUNTIME_TIMEOUT_S)),
            )
            startup_profile = deps.summarize_startup_metrics(
                report["startupMetrics"],
                page=startup_page,
                profile_mode=profile_mode,
            )
            startup_profile = deps.refine_startup_probe_summary(
                startup_profile,
                report["startupMetrics"],
                preferred_browser_name=preferred_probe_browser_name,
                preferred_browser_path=preferred_probe_browser_path,
            )
            _attach_spawn_clock(
                startup_profile,
                report["startupMetrics"],
                spawn_epoch_ms=spawn_epoch_ms,
                page=startup_page,
            )
            report["startupProfile"] = startup_profile
            report["probeBrowser"] = deps.startup_probe_browser_details(
                report["startupMetrics"],
                preferred_browser_name=preferred_probe_browser_name,
                preferred_browser_path=preferred_probe_browser_path,
            )
            report["artifacts"]["startupProfileSummary"] = str(
                artifacts_dir / "startup-profile-summary.json"
            )
            deps.write_startup_summary(
                artifacts_dir / "startup-profile-summary.json",
                startup_profile,
            )
            _append_startup_profile_scenario(report, startup_profile=startup_profile)
            if bool(getattr(args, "fail_on_threshold", False)):
                _apply_startup_threshold_gate(report, startup_profile=startup_profile)

        gate_contract_failed = _apply_jobs_report_gate_check(report, require_row=seeded_jobs_feed)

        if bool(args.profile_only):
            report["artifacts"].update(
                deps.capture_performance_profile_snapshot(
                    bridge_base_url,
                    artifacts_dir,
                    filename="performance-profile.startup.json",
                )
            )
            record_only = bool(getattr(args, "profile_record_only", False))
            # Record-only relaxes startup thresholds, not contract failures: a
            # sidecar regression still fails the run.
            report["ok"] = (
                True
                if record_only and not gate_contract_failed
                else all(str(row.get("status")) == "passed" for row in report["scenarios"])
            )
            if not report["ok"] and not report["failure"]:
                report["failure"] = deps.build_failure_payload(
                    "startup-profile",
                    str(
                        report["startupProfile"].get("classification")
                        or "startup profile threshold exceeded"
                    ),
                    category=deps.classify_startup_probe_failure(
                        report.get("startupMetrics") or [],
                        summary=report.get("startupProfile")
                        if isinstance(report.get("startupProfile"), dict)
                        else None,
                    )[1],
                )
            return report

        report["artifacts"].update(deps.capture_runtime_snapshot(bridge_base_url, artifacts_dir))

        smoke_runner_result = deps.run_packaged_node_smoke(
            requested_exe_path=requested_exe_path,
            exe_path=exe_path,
            site_base_url=site_base_url,
            bridge_base_url=bridge_base_url,
            artifacts_dir=artifacts_dir,
            node_smoke_script=node_smoke_script,
            headed=bool(args.headed),
            pause_on_failure=bool(args.pause_on_failure),
            timeout_s=float(args.playwright_timeout or deps.DEFAULT_SMOKE_RUNNER_TIMEOUT_S),
        )
        report["artifacts"]["smokeReport"] = str(smoke_runner_result["reportPath"])
        report["artifacts"]["smokeOutputDir"] = str(smoke_runner_result["outputDir"])
        report["artifacts"]["smokeRunnerStdout"] = str(artifacts_dir / "smoke-runner-stdout.log")
        report["artifacts"]["smokeRunnerStderr"] = str(artifacts_dir / "smoke-runner-stderr.log")
        report["artifacts"]["playwrightReport"] = report["artifacts"]["smokeReport"]
        report["artifacts"]["playwrightOutputDir"] = report["artifacts"]["smokeOutputDir"]
        report["artifacts"]["playwrightStdout"] = report["artifacts"]["smokeRunnerStdout"]
        report["artifacts"]["playwrightStderr"] = report["artifacts"]["smokeRunnerStderr"]
        report["scenarios"].extend(list(smoke_runner_result.get("scenarios") or []))
        if isinstance(smoke_runner_result.get("environment"), dict):
            report["environment"] = dict(smoke_runner_result["environment"])
        if int(smoke_runner_result.get("exitCode", 1)) != 0:
            failed = next(
                (row for row in report["scenarios"] if str(row.get("status")) != "passed"),
                None,
            )
            report["failure"] = deps.build_failure_payload(
                "playwright",
                failed.get("error")
                if isinstance(failed, dict) and failed.get("error")
                else str(
                    smoke_runner_result.get("runnerError") or "Packaged desktop smoke failed."
                ),
                category=str(smoke_runner_result.get("failureCategory") or ""),
            )
        else:
            report["ok"] = all(str(row.get("status")) == "passed" for row in report["scenarios"])

        for row in smoke_runner_result.get("scenarios", []):
            print("." if str(row.get("status")) == "passed" else "X", end="", flush=True)

        _run_runtime_pins_lane_if_requested(
            args=args,
            report=report,
            exe_path=exe_path,
            artifacts_dir=artifacts_dir,
            node_smoke_script=node_smoke_script,
        )
        report["artifacts"].update(deps.capture_runtime_snapshot(bridge_base_url, artifacts_dir))
    except _EXPECTED_PACKAGED_SMOKE_OPERATIONAL_EXCEPTIONS as exc:
        if startup_probe:
            _capture_startup_failure_metrics(
                report,
                runtime_data_dir=runtime_data_dir,
                bridge_base_url=bridge_base_url,
                startup_page=startup_page,
                profile_mode=profile_mode,
                preferred_probe_browser_name=preferred_probe_browser_name,
                preferred_probe_browser_path=preferred_probe_browser_path,
                artifacts_dir=artifacts_dir,
                error_message=str(exc),
                spawn_epoch_ms=spawn_epoch_ms,
            )
        else:
            report["startupMetrics"] = _load_failure_startup_metrics(
                report,
                runtime_data_dir=runtime_data_dir,
                bridge_base_url=bridge_base_url,
            )
        if not report["failure"]:
            report["failure"] = deps.build_failure_payload(
                "runner",
                exc,
                category=deps.classify_startup_probe_failure(
                    report.get("startupMetrics") or [],
                    error_message=str(exc),
                    summary=report.get("startupProfile")
                    if isinstance(report.get("startupProfile"), dict)
                    else None,
                )[1]
                or deps.classify_subprocess_error(exc),
            )
    finally:
        report["memoryMetrics"] = _stop_process_memory_sampler(memory_sampler)
        memory_sampler = None
        deps.terminate_process_tree(process)
        if deps.os.name == "nt":
            deps.time.sleep(0.25)
        deps.cleanup_orphaned_desktop_ports_nt(site_port, bridge_port)
        if stdout_handle is not None:
            stdout_handle.close()
        if stderr_handle is not None:
            stderr_handle.close()
        report["finishedAt"] = deps.utc_now_iso()
        deps.write_json(report_path, report)
        deps.write_json(latest_report_path, report)
    return report
