"""Terminal failure report for any pipeline stage.

AI boundary owns: the bounded failed-pipeline payload builder, the failure facts derived
from an exception, and the best-effort failure report writer.
AI boundary implement in: this file for failure report assembly and writing; success-path
report writers live in ``finalize_reports.py`` and ``pipeline_finalize.py`` re-exports the
public writer.
AI boundary search before contracts: fetch-report contracts, reconciliation-lock timeouts,
availability identity preflight errors, and pipeline failure tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused pipeline failure tests.
"""

from __future__ import annotations

import json
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from src.bridge.fetch_report_summary import write_fetch_report_summary_artifact
from src.contracts import SCHEMA_VERSION
from src.jobs.availability_identity import AvailabilityIdentityPreflightError
from src.jobs.availability_schedule import direct_enforcement_enabled
from src.jobs.common.contracts_fetch_report import count_source_statuses
from src.jobs.feed_reconciliation_lock import ReconciliationLockTimeout
from src.jobs.models import CanonicalJob
from src.jobs.pipeline_runtime_summary import (
    append_fetch_runtime_event,
    build_detailed_source_rows,
    update_fetch_runtime_phase,
)
from src.jobs.text_utils import clean_text
from src.pipeline_io import write_hot_text_if_changed

from .finalize_output import _final_source_rows

_MAX_FAILURE_REASON_CHARS = 1000


def _bounded_failure_reason(text: str) -> str:
    value = " ".join(str(text or "").split())
    if len(value) <= _MAX_FAILURE_REASON_CHARS:
        return value
    return f"{value[: _MAX_FAILURE_REASON_CHARS - 1]}\u2026"


def _lock_timeout_failure_fields(exc: ReconciliationLockTimeout) -> dict[str, Any]:
    """Scalar holder/context fields a failed run can carry into its task record."""
    fields: dict[str, Any] = {}
    if exc.lock_path:
        fields["lockPath"] = exc.lock_path
    if exc.timeout_s > 0:
        fields["lockTimeoutSeconds"] = exc.timeout_s
    if exc.holder_pid is not None:
        fields["lockHolderPid"] = int(exc.holder_pid)
    if exc.holder_command:
        fields["lockHolderCommand"] = _bounded_failure_reason(exc.holder_command)
    if exc.holder_operation:
        fields["lockHolderOperation"] = _bounded_failure_reason(exc.holder_operation)
    if exc.holder_thread:
        fields["lockHolderThread"] = _bounded_failure_reason(exc.holder_thread)
    if exc.holder_acquired_at:
        fields["lockHolderAcquiredAt"] = _bounded_failure_reason(exc.holder_acquired_at)
    return fields


def _bounded_identity_failure_summary(
    exc: BaseException,
    *,
    fallback_code: str,
) -> tuple[str, str, dict[str, Any], dict[str, Any], bool]:
    if isinstance(exc, AvailabilityIdentityPreflightError):
        allowed_counts: dict[str, Any] = {
            clean_text(key): max(0, int(value or 0))
            for key, value in exc.summary.items()
            if clean_text(key).endswith("Count") and isinstance(value, (int, float))
        }
        rejection_counts_raw = exc.summary.get("rejectionReasonCounts")
        rejection_counts = rejection_counts_raw if isinstance(rejection_counts_raw, dict) else {}
        reason_counts = {
            clean_text(key): max(0, int(value or 0))
            for key, value in rejection_counts.items()
            if clean_text(key) and isinstance(value, (int, float))
        }
        if reason_counts:
            allowed_counts["rejectionReasonCounts"] = dict(list(sorted(reason_counts.items()))[:16])
        return exc.error_code, exc.reason, allowed_counts, {}, False
    if isinstance(exc, ReconciliationLockTimeout):
        # The message already names the holder pid/cmdline, the lock path, and the
        # wait deadline; keep it whole so a timeout stays attributable after the
        # exception object is gone.
        return (
            "reconciliation_lock_timeout",
            _bounded_failure_reason(str(exc)),
            {},
            _lock_timeout_failure_fields(exc),
            True,
        )
    return (
        fallback_code,
        _bounded_failure_reason(f"{type(exc).__name__}: {exc}"),
        {},
        {},
        False,
    )


@dataclass(frozen=True, slots=True)
class FailureFacts:
    """The failure facts the terminal report needs, derived from the exception once."""

    error_code: str
    error_reason: str
    identity_summary: dict[str, Any]
    failure_fields: dict[str, Any]
    lock_timeout: bool
    candidate_artifact: str
    candidate_count: int


_FAILURE_FACTS_ATTRIBUTE = "pipeline_failure_facts"
_FAILURE_REPORT_ATTRIBUTE = "failure_report"


def failure_facts_from_error(error: BaseException, *, finalization_started: bool) -> FailureFacts:
    fallback_code = "pipeline_finalization_failed" if finalization_started else "pipeline_failed"
    summary_parts = _bounded_identity_failure_summary(error, fallback_code=fallback_code)
    error_code, error_reason, identity_summary, failure_fields, lock_timeout = summary_parts
    return FailureFacts(
        error_code=error_code,
        error_reason=error_reason,
        identity_summary=identity_summary,
        failure_fields=failure_fields,
        lock_timeout=lock_timeout,
        candidate_artifact=str(getattr(error, "candidate_artifact", "") or ""),
        candidate_count=int(getattr(error, "candidate_count", 0) or 0),
    )


def carry_failure_context(
    error: BaseException,
    *,
    facts: FailureFacts,
    report: dict[str, Any] | None = None,
) -> None:
    """Carry the run's failure facts (and persisted report) on its error.

    ``run_cli`` prints the terminal summary after ``run_pipeline`` re-raises.
    It cannot re-derive whether finalization had started, and re-reading the
    report would duplicate a multi-megabyte artifact, so the writer carries
    both on the exception it was given.
    """
    setattr(error, _FAILURE_FACTS_ATTRIBUTE, facts)
    if report is not None:
        setattr(error, _FAILURE_REPORT_ATTRIBUTE, report)


def failure_context_for(error: BaseException) -> tuple[FailureFacts, dict[str, Any] | None]:
    """Read the context ``write_pipeline_failure_report`` attached, if any."""
    facts = getattr(error, _FAILURE_FACTS_ATTRIBUTE, None)
    if not isinstance(facts, FailureFacts):
        # The failure happened before the writer ran (or it was bypassed):
        # derive a generic code without claiming a stage we cannot know.
        facts = failure_facts_from_error(error, finalization_started=False)
    report = getattr(error, _FAILURE_REPORT_ATTRIBUTE, None)
    return facts, report if isinstance(report, dict) else None


def build_failed_pipeline_report_payload(
    *,
    paths: Any,
    source_reports: list[dict[str, Any]],
    canonical_rows: list[CanonicalJob],
    runtime_payload: dict[str, Any],
    task_runtime: Any,
    started_at: str,
    finished_at: str,
    run_id: str,
    facts: FailureFacts,
    preserved_run_identity: dict[str, str] | None = None,
    startup_retirement: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Build the bounded terminal failure payload without writing or mutating state."""

    from src.jobs import pipeline_finalize as _pf

    finalization_timings = dict(getattr(task_runtime, "finalization_timings", {}) or {})
    written_outputs = getattr(task_runtime, "written_outputs", None)
    if not isinstance(written_outputs, dict):
        written_outputs = {}
    source_rows = _final_source_rows(
        build_detailed_source_rows(task_runtime.task_rows, source_reports),
        source_reports,
    )
    status_counts = count_source_statuses(source_rows)
    candidate_count = facts.candidate_count or len(canonical_rows)
    # A lock timeout happens before the authoritative commit starts, so the
    # published feed is untouched even when the run did complete.
    published_unchanged = (
        facts.lock_timeout
        or clean_text(getattr(task_runtime, "finalization_phase_key", "")) != "writing_outputs"
    )
    # A failure that never reached the commit left the published feed in place,
    # so it still names the run whose output it preserved; without that chain
    # the next run cannot say whose jobs it carried forward.
    preserved_identity = dict(preserved_run_identity or {}) if published_unchanged else {}
    summary = {
        **status_counts,
        "candidateCount": candidate_count,
        "outputCount": 0,
        "publishedOutputUnchanged": published_unchanged,
        "error": facts.error_code,
        "errorCode": facts.error_code,
        "errorReason": facts.error_reason,
        **(
            {
                "publicationPending": True,
                "candidateArtifact": _bounded_failure_reason(facts.candidate_artifact),
            }
            if facts.candidate_artifact
            else {}
        ),
        **facts.failure_fields,
    }
    retirement_payload: dict[str, Any] | None = None
    if startup_retirement:
        from src.jobs.fetch_failure_retirement import merge_registry_retirement_summaries
        from src.jobs.reporting_summary import registry_retirement_summary_fields

        retirement_payload = merge_registry_retirement_summaries(
            startup_retirement,
            {"retired": 0, "retiredSourceIds": []},
        )
        summary.update(registry_retirement_summary_fields(retirement_payload))
    preserved_run_id = clean_text(preserved_identity.get("runId"))
    if preserved_run_id:
        summary["preservedPreviousOutput"] = True
        summary["preservedRunId"] = preserved_run_id
        summary["preservedRunStartedAt"] = clean_text(preserved_identity.get("startedAt"))
        summary["preservedRunFinishedAt"] = clean_text(preserved_identity.get("finishedAt"))
    report_payload = _pf.normalize_fetch_report_payload(
        {
            "schemaVersion": SCHEMA_VERSION,
            "taskType": "fetch",
            "status": "error",
            "active": False,
            "runId": run_id,
            "startedAt": started_at,
            "finishedAt": finished_at,
            "runtime": {
                **dict(runtime_payload),
                "finalizationTiming": finalization_timings,
                "lifecycle": {
                    "owner": "fetch_report",
                    "heartbeatAt": finished_at,
                },
            },
            "summary": summary,
            **(
                {"registryRetirement": retirement_payload} if retirement_payload is not None else {}
            ),
            "taskProgress": {
                "active": False,
                "phaseKey": "failed",
                "phaseLabel": "Failed",
                "mode": "determinate",
                "ratio": 1.0,
                "counts": {
                    "sourceCount": status_counts["sourceCount"],
                    "resolvedSources": (
                        status_counts["successfulSources"]
                        + status_counts["failedSources"]
                        + status_counts["excludedSources"]
                    ),
                    "outputCount": 0,
                    "candidateCount": candidate_count,
                    "failedSources": status_counts["failedSources"],
                    "excludedSources": status_counts["excludedSources"],
                    "errorCode": facts.error_code,
                },
            },
            "workItems": _pf.snapshot_task_rows(task_runtime.task_rows),
            "recentEvents": list(task_runtime.recent_events),
            "availabilitySummary": facts.identity_summary,
            "availabilityHealth": {
                "status": "failed",
                "degradedCoverage": True,
                "shadowClassifier": not direct_enforcement_enabled(),
                "identity": facts.identity_summary,
            },
            "sources": source_rows,
            "sourceFamilies": source_reports,
            "outputs": {
                "json": str(paths.json_path),
                "lightJson": str(paths.light_json_path),
                "report": str(paths.report_path),
                "lifecycleState": str(paths.lifecycle_state_path),
                # The same four flags the completed payload emits, read from
                # the writes this run recorded: a crash after jobs.json was
                # replaced must not claim the feed did not change while also
                # reporting the output was not preserved. A setup crash has
                # no runtime and no writes by construction, so it keeps the
                # literal all-false, which is honest there.
                "changed": {
                    "json": bool(written_outputs.get("json")),
                    "lightJson": bool(written_outputs.get("lightJson")),
                    # Pre-normalization parity with the completed payload only:
                    # `_normalize_outputs` narrows both payloads to the two
                    # write flags above, so nothing stores this pair today.
                    "availabilityHistory": bool(written_outputs.get("availabilityHistory")),
                    "availabilitySweepPlan": bool(written_outputs.get("availabilitySweepPlan")),
                },
            },
        }
    )
    return report_payload


def _record_terminal_failure(
    task_runtime: Any,
    *,
    write_task_state: Any | None,
    phase_label: str,
    finished_at: str,
    error_code: str,
    summary: dict[str, Any],
) -> None:
    """Leave the terminal phase and task state the bridge's orphan check reads."""
    update_fetch_runtime_phase(task_runtime, phase_key="failed", phase_label=phase_label)
    if write_task_state is not None:
        write_task_state(
            finished_at=finished_at,
            force=True,
            terminal_error_code=error_code,
            terminal_summary=summary,
        )


def _read_preserved_identity(report_path: Path) -> dict[str, str] | None:
    """The run the previous terminal record preserved, best effort.

    A setup crash happens before any setup object captured the identity, but the
    report on disk is still the previous terminal record. The failure report
    matters more than the identity, so a failed read must not stop the write.
    """
    from src.jobs.preserved_run_identity import read_preserved_run_identity

    try:
        return read_preserved_run_identity(report_path) or None
    except Exception as exc:
        # The identity is the one record of whose feed this report kept, and a
        # setup crash has no setup object carrying it. Losing it must not stop
        # the failure report, but it must not go silent either.
        print(
            "[jobs_fetcher] WARN preserved_identity_read_failed "
            f"type={type(exc).__name__} report={_bounded_failure_reason(str(report_path))}",
            file=sys.stderr,
            flush=True,
        )
        return None


def write_pipeline_failure_report(
    *,
    setup: Any | None,
    output_dir: Path,
    canonical_rows: list[CanonicalJob],
    run_id: str,
    error: BaseException,
    finalization_started: bool,
    started_at: str = "",
    startup_retirement: Mapping[str, Any] | None = None,
) -> dict[str, Any] | None:
    """Write the terminal failure report for any pipeline stage, not just finalize.

    Best-effort: a report-write failure must never mask the original error, so a
    failure here is logged and returns ``None``. The stage is passed by the caller
    so the label and error code cannot drift with mutable runtime state. A setup
    failure has no run setup yet, so the report is built from the output directory
    with no task-state writer to feed.
    """
    from src.jobs import pipeline_finalize as _pf

    try:
        facts = failure_facts_from_error(error, finalization_started=finalization_started)
        carry_failure_context(error, facts=facts)
        phase_label = "Finalization failed" if finalization_started else "Pipeline failed"
        # Resolve the inputs before stamping finishedAt: a setup failure with no
        # started_at override derives its start from this same clock.
        if setup is None:
            from src.jobs.pipeline_bootstrap import build_pipeline_paths
            from src.jobs.pipeline_runtime_summary import PipelineTaskRuntime

            resolved_started_at = started_at or _pf.now_iso()
            paths = build_pipeline_paths(output_dir)
            source_reports: list[dict[str, Any]] = []
            runtime_payload: dict[str, Any] = {}
            task_runtime: Any = PipelineTaskRuntime(run_id=run_id, started_at=resolved_started_at)
            write_task_state: Any | None = None
            # Setup crashed before it captured the identity; the report on disk
            # is still the previous terminal record.
            preserved_run_identity = _read_preserved_identity(paths.report_path)
            resolved_startup_retirement = startup_retirement
        else:
            paths = setup.paths
            source_reports = setup.source_reports
            runtime_payload = setup.runtime_payload
            task_runtime = setup.task_runtime
            write_task_state = setup.write_task_state
            resolved_started_at = setup.started_at
            preserved_run_identity = setup.previous_run_identity
            resolved_startup_retirement = (
                getattr(setup, "startup_retirement", None) or startup_retirement
            )
        finished_at = _pf.now_iso()
        # The payload snapshots recentEvents, so record the terminal event first. The
        # phase update waits until after the build because the summary derives
        # `publishedOutputUnchanged` from the phase the run failed in.
        append_fetch_runtime_event(
            task_runtime,
            level="error",
            message=f"{phase_label}: {facts.error_code}",
            phase_key="failed",
        )
        try:
            report_payload = build_failed_pipeline_report_payload(
                paths=paths,
                source_reports=source_reports,
                canonical_rows=canonical_rows,
                runtime_payload=runtime_payload,
                task_runtime=task_runtime,
                started_at=resolved_started_at,
                finished_at=finished_at,
                run_id=run_id,
                facts=facts,
                preserved_run_identity=preserved_run_identity,
                startup_retirement=resolved_startup_retirement,
            )
        except Exception:
            # The builder owns the summary counts; if it fails, still leave the
            # terminal phase and task state the bridge's orphan check reads.
            _record_terminal_failure(
                task_runtime,
                write_task_state=write_task_state,
                phase_label=phase_label,
                finished_at=finished_at,
                error_code=facts.error_code,
                summary={
                    "error": facts.error_code,
                    "errorCode": facts.error_code,
                    "errorReason": facts.error_reason,
                },
            )
            raise
        _record_terminal_failure(
            task_runtime,
            write_task_state=write_task_state,
            phase_label=phase_label,
            finished_at=finished_at,
            error_code=facts.error_code,
            summary=report_payload["summary"],
        )
        write_hot_text_if_changed(
            paths.report_path, json.dumps(report_payload, indent=2, ensure_ascii=False)
        )
        # Attach after the main write (a failed write must report "unknown") but
        # before the sidecar, so a sidecar failure cannot hide the report path.
        carry_failure_context(error, facts=facts, report=report_payload)
        write_fetch_report_summary_artifact(
            paths.report_path,
            report_payload,
            write_text_if_changed=write_hot_text_if_changed,
            include_sources=True,
        )
        return report_payload
    except Exception as report_exc:
        print(
            "[jobs_fetcher] ERROR failed to persist pipeline failure report: "
            f"{_bounded_failure_reason(f'{type(report_exc).__name__}: {report_exc}')}",
            file=sys.stderr,
            flush=True,
        )
        return None
