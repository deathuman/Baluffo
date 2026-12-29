"""Jobs pipeline finalization coordinator.

AI boundary owns: pipeline output finalization orchestration, the finalization-phase
conductor, sector gating, and the public report writer surface.
AI boundary implement in: this file for the conductor and public entry points; location
guardrails, lifecycle/timing, report writing, output shaping, and availability/feed
finalization live in the sibling ``finalize_{locations,lifecycle,reports,failure_report,output,availability}``
leaves. The private helper names the leaves export are re-exported here for compatibility
with pipeline finalization tests, and the failure writer lives in ``finalize_failure_report``.
AI boundary search before contracts: fetcher runtime contracts, report contracts, bridge
fetch-report routes, and pipeline finalization tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused pipeline finalization tests.
"""

from __future__ import annotations

import json
import os
import sys
import threading
import time
import traceback
from collections import Counter
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from typing import Any

from src.bridge.fetch_report_summary import write_fetch_report_summary_artifact
from src.contracts import SCHEMA_VERSION
from src.core.contracts import (
    validate_canonical_jobs_payload as validate_canonical_jobs_payload,
)
from src.jobs import registry as jobs_registry
from src.jobs.availability_identity import (
    IDENTITY_QUARANTINE_ARTIFACT_NAME,
    AvailabilityIdentityPreparation,
    prepare_availability_identities,
    read_identity_quarantine,
    reconcile_identity_quarantine,
    validate_published_availability_rows,
    write_identity_quarantine,
)
from src.jobs.availability_schedule import (
    direct_enforcement_enabled,
    evaluate_availability_health,
)
from src.jobs.availability_tombstones import (
    TOMBSTONE_ARTIFACT_NAME,
    read_availability_tombstones,
    write_availability_tombstones,
)
from src.jobs.common.browser_fallback_policy import (
    configured_browser_fallback_cooldown_minutes,
)
from src.jobs.common.config import DEFAULT_TIMEOUT_S, STRICT_GAME_ONLY_ENABLED
from src.jobs.common.contracts_dedup_review_state import read_dedup_review_state_artifact
from src.jobs.common.contracts_fetch_report import normalize_fetch_report_payload
from src.jobs.common.contracts_provider_coverage import build_provider_coverage_summary
from src.jobs.common.contracts_provider_static_overlap import (
    build_provider_static_overlap_summary,
)
from src.jobs.common.contracts_redundant_static_proposals import (
    build_redundant_static_proposals_summary,
)
from src.jobs.common.contracts_source_health import normalize_source_health_payload
from src.jobs.common.contracts_source_policy_recommendations import (
    build_source_policy_recommendations_artifact as build_source_policy_recommendations_artifact,
)
from src.jobs.common.contracts_static_suppression_policy import (
    refresh_static_suppression_policy_with_current_evidence,
)
from src.jobs.common.dedup_evidence_bundle_report import build_dedup_evidence
from src.jobs.feed_reconciliation_lock import (
    ReconciliationLockTimeout,
    clear_finalize_pending,
    jobs_feed_reconciliation_lock,
    mark_finalize_pending,
)
from src.jobs.fetch_failure_retirement import (
    apply_retirement_candidates,
    build_fetch_failure_retirement_summary,
    filter_retirement_candidates_by_final_probe,
    merge_registry_retirement_summaries,
    registry_view_counts,
    select_fetch_failure_retirement_candidates,
)
from src.jobs.finalize_row_sanitize import sanitize_finalize_rows_with_stats
from src.jobs.lifecycle_removal_owner import (
    commit_lifecycle_and_tombstones,
    sync_tombstones_with_lifecycle,
)
from src.jobs.models import CanonicalJob
from src.jobs.pipeline_runtime_summary import (
    record_setup_progress_count,
    snapshot_task_rows,
    update_fetch_runtime_phase,
)
from src.jobs.reporting_board_results import (
    build_board_outcome_counts,
    build_board_result_rows,
    merge_board_state_health,
)
from src.jobs.reporting_queues import (
    count_site_changed_diagnosed_sources,
    count_site_changed_missing_old_url_sources,
)
from src.jobs.reporting_social import summarize_social_experiment
from src.jobs.reporting_summary import (
    build_fetch_leftover_summary,
    build_pipeline_summary,
    build_source_coverage,
    coverage_summary_fields,
    registry_retirement_summary_fields,
)
from src.jobs.row_payload import (
    LEGACY_ROW_COPY_ON_WRITE,
    mutable_payload,
    row_payload,
)
from src.jobs.state_lifecycle_normalization import (
    lifecycle_archive_state_path as lifecycle_archive_state_path,
)
from src.jobs.state_lifecycle_normalization import (
    read_job_lifecycle_state as read_job_lifecycle_state,
)
from src.jobs.state_lifecycle_normalization import write_job_lifecycle_state
from src.jobs.state_source_records import derive_source_health_fields
from src.jobs.state_source_state import (
    update_source_state_rows,
    write_source_state,
    write_success_cache,
)
from src.jobs.text_utils import clean_text
from src.pipeline_io import (
    serialize_rows_for_json as serialize_rows_for_json,
)
from src.pipeline_io import (
    write_atomic_if_changed as write_atomic_if_changed,
)
from src.pipeline_io import write_hot_text_if_changed, write_streamed_text_if_changed
from src.shared.utils import now_iso
from src.source_registry_authority_apply import load_registry_read_view
from src.source_registry_identity import source_identity
from src.source_registry_state import REGISTRY_REASON_FETCH_FAILURE_RETIRE

from .common import health as health_module
from .common import sources as common_sources
from .finalize_availability import (
    _merge_concurrent_direct_live_rows as _merge_concurrent_direct_live_rows,
)
from .finalize_availability import (
    _previous_availability_health as _previous_availability_health,
)
from .finalize_availability import _refresh_commit_rows as _refresh_commit_rows
from .finalize_availability import (
    _serialize_jobs_feed_reconciliation as _serialize_jobs_feed_reconciliation,
)
from .finalize_availability import (
    _write_availability_artifacts as _write_availability_artifacts,
)
from .finalize_availability import (
    apply_closed_missing_feed_counts as apply_closed_missing_feed_counts,
)
from .finalize_availability import (
    capture_removed_dedupe_rows as capture_removed_dedupe_rows,
)
from .finalize_availability import (
    capture_sector_removed_rows as capture_sector_removed_rows,
)
from .finalize_availability import (
    close_available_lifecycle_rows_missing_from_feed as close_available_lifecycle_rows_missing_from_feed,
)
from .finalize_availability import (
    dedupe_input_availability_ids as dedupe_input_availability_ids,
)
from .finalize_availability import (
    write_availability_health_baseline as write_availability_health_baseline,
)
from .finalize_failure_report import (
    write_pipeline_failure_report as write_pipeline_failure_report,
)
from .finalize_lifecycle import (
    _apply_lifecycle_state as _apply_lifecycle_state,
)
from .finalize_lifecycle import (
    _deduplicate_or_preserve_previous as _deduplicate_or_preserve_previous,
)
from .finalize_lifecycle import (
    _lifecycle_summary_payload as _lifecycle_summary_payload,
)
from .finalize_lifecycle import _log_rss as _log_rss
from .finalize_lifecycle import (
    _return_freed_memory_to_os as _return_freed_memory_to_os,
)
from .finalize_lifecycle import (
    _write_lifecycle_archive_rows as _write_lifecycle_archive_rows,
)
from .finalize_locations import (
    _apply_final_location_quality_guardrail as _apply_final_location_quality_guardrail,
)
from .finalize_locations import (
    _merge_location_quality_audits as _merge_location_quality_audits,
)
from .finalize_locations import (
    _merge_refreshed_location_audit as _merge_refreshed_location_audit,
)
from .finalize_output import _completed_task_progress as _completed_task_progress
from .finalize_output import (
    _export_source_policy_recommendations as _export_source_policy_recommendations,
)
from .finalize_output import _final_source_rows as _final_source_rows
from .finalize_output import (
    _is_operational_excluded_row as _is_operational_excluded_row,
)
from .finalize_output import _output_sizes as _output_sizes
from .finalize_output import (
    _update_runtime_timing_payload as _update_runtime_timing_payload,
)
from .finalize_reports import (
    _apply_final_output_loss_counts as _apply_final_output_loss_counts,
)
from .finalize_reports import (
    _quality_reports as _quality_reports,
)
from .finalize_reports import (
    _write_output_rows as _write_output_rows,
)
from .finalize_reports import (
    _write_review_queue_artifacts as _write_review_queue_artifacts,
)
from .finalize_reports import (
    _write_social_review_artifact as _write_social_review_artifact,
)

FINALIZE_PHASE_STALL_WARN_S = 600.0
FINALIZE_STALL_POLL_S = 15.0
# Finalization must lose neither the run nor the uploaded work when the bridge
# is still holding the reconciliation lock. Announce priority, retry a bounded
# acquisition once, and preserve the finished rows if both attempts lose.
FINALIZE_LOCK_TIMEOUT_S = 600.0
FINALIZE_LOCK_ATTEMPTS = 2
FINALIZE_LOCK_RETRY_DELAY_S = 5.0
FINALIZE_CANDIDATE_FILENAME = "jobs-fetch-candidate.json"


def _finalize_lock_timeout_s() -> float:
    """Keep the documented lock-timeout escape hatch working for finalize."""
    raw = str(os.environ.get("BALUFFO_RECONCILIATION_LOCK_TIMEOUT_S", "") or "").strip()
    if not raw:
        return FINALIZE_LOCK_TIMEOUT_S
    try:
        value = float(raw)
    except ValueError:
        return FINALIZE_LOCK_TIMEOUT_S
    return value if value > 0 else 0.0


def _dump_thread_stacks(marker: str) -> None:
    """Print every thread's stack once, so a stalled phase names its own holder."""
    frames = sys._current_frames()
    for thread in threading.enumerate():
        frame = frames.get(thread.ident or 0)
        if frame is None:
            continue
        stack = "".join(traceback.format_stack(frame))
        print(f"[jobs_fetcher] ERROR {marker} thread={thread.name} stack={stack!r}", flush=True)


@contextmanager
def _finalization_phase(
    *,
    key: str,
    label: str,
    progress_phase: dict[str, str],
    task_runtime: Any,
    write_progress_report: Any,
    write_task_state: Any,
    timings: dict[str, int],
):
    progress_phase["key"] = key
    progress_phase["label"] = label
    try:
        task_runtime.finalization_phase_key = key
    except (AttributeError, TypeError):
        pass
    if hasattr(task_runtime, "task_lock"):
        update_fetch_runtime_phase(task_runtime, phase_key=key, phase_label=label)
    started = time.perf_counter()
    # Announce the phase BEFORE its first write. A phase whose first task-state
    # write blocks used to leave no trace: the log ended on the previous phase,
    # so a run stuck here read as "the last source is still running".
    _log_rss(f"phase_enter {key}")
    stop = threading.Event()

    def heartbeat() -> None:
        while not stop.wait(30.0):
            write_task_state(finished_at="", force=False)
            write_progress_report(force=False)

    thread = threading.Thread(
        target=heartbeat,
        daemon=True,
        name=f"pipeline-finalize-{key}",
    )

    # A separate thread on purpose: the heartbeat blocks on the same write path
    # the stall is stuck in, so it can never report the stall itself.
    def stall_monitor() -> None:
        while not stop.wait(FINALIZE_STALL_POLL_S):
            if time.perf_counter() - started >= FINALIZE_PHASE_STALL_WARN_S:
                _dump_thread_stacks(f"finalize_phase_stalled phase={key}")
                return

    monitor = threading.Thread(
        target=stall_monitor,
        daemon=True,
        name=f"pipeline-finalize-stall-{key}",
    )
    thread.start()
    monitor.start()
    try:
        write_task_state(finished_at="", force=True)
        write_progress_report(force=True)
        yield
    finally:
        stop.set()
        thread.join(timeout=1.0)
        monitor.join(timeout=1.0)
        timings[f"{key}Ms"] = max(0, int((time.perf_counter() - started) * 1000))
        _log_rss(f"phase_exit {key}")
        try:
            task_runtime.finalization_timings = dict(timings)
        except (AttributeError, TypeError):
            pass


_FINALIZE_TAIL_SEGMENTS = (
    "tailTimingSummary",
    "tailSummaryPayload",
    "tailDedupEvidence",
    "tailReportNormalize",
    "tailSourceState",
    "tailProviderOverlap",
    "tailHealthSummary",
)


def _tail_segment_timings(marks: Sequence[tuple[str, float]]) -> dict[str, int]:
    """Elapsed ms per named segment between consecutive ``perf_counter`` marks.

    ``marks`` starts with ``("tail", started_at)``; every later entry names the
    segment that ended at its timestamp. Finalization phases stop their timers
    when the phase block exits, so these marks keep the post-phase tail (report
    assembly and write) attributable instead of an unlabelled gap.
    """
    timings: dict[str, int] = {}
    for (_, previous_at), (name, at) in zip(marks, marks[1:], strict=False):
        timings[f"{name}Ms"] = max(0, int((at - previous_at) * 1000))
    return timings


def _tail_elapsed_ms(marks: Sequence[tuple[str, float]]) -> int:
    """Wall time from the tail start to the last mark (segments plus their gaps)."""
    if len(marks) < 2:
        return 0
    return max(0, int((marks[-1][1] - marks[0][1]) * 1000))


def _merge_source_health_report_payload(
    report_payload: dict[str, Any], source_state_rows: dict[str, Any]
) -> None:
    source_health_rows_by_name = {
        clean_text(name): dict(row)
        for name, row in source_state_rows.items()
        if clean_text(name) and isinstance(row, dict)
    }
    merged_source_rows: list[dict[str, Any]] = []
    for source_row in report_payload.get("sources") or []:
        if not isinstance(source_row, dict):
            continue
        merged_row = dict(source_row)
        source_name = clean_text(source_row.get("name"))
        if source_name and source_name in source_health_rows_by_name:
            merged_row.update(derive_source_health_fields(source_health_rows_by_name[source_name]))
        merged_source_rows.append(merged_row)
    report_payload["sources"] = merged_source_rows
    report_payload["sourceHealth"] = normalize_source_health_payload(
        report_payload.get("sourceHealth"), merged_source_rows
    )
    board_rows = merge_board_state_health(
        report_payload.get("boardResults") or [], source_state_rows
    )
    report_payload["boardResults"] = board_rows
    report_payload["boardHealth"] = normalize_source_health_payload(
        report_payload.get("boardHealth"), board_rows
    )


def _record_sector_gate_loss(
    source_reports: list[dict[str, Any]],
    non_game_by_source: Counter[str],
) -> None:
    for report in source_reports:
        if not isinstance(report, dict):
            continue
        loss = report.get("loss")
        if not isinstance(loss, dict):
            continue
        source_name = clean_text(report.get("name"))
        source_dropped = non_game_by_source.get(source_name, 0)
        if source_dropped:
            drop_reasons = loss.setdefault("canonicalDropReasons", {})
            drop_reasons["sector_gate_filtered"] = (
                int(drop_reasons.get("sector_gate_filtered") or 0) + source_dropped
            )


def _apply_sector_gate(
    deduped_payload_rows: Sequence[Mapping[str, Any]],
    source_reports: list[dict[str, Any]],
) -> tuple[list[Mapping[str, Any]], int]:
    """The rows this gate keeps, read through the payload view: it writes nothing.

    It is the first consumer of the published row list, so reading here is what lets the whole
    list stay a list of views until the rows that survive have to be written to.
    """

    if not STRICT_GAME_ONLY_ENABLED:
        return list(deduped_payload_rows), 0
    game_rows: list[Mapping[str, Any]] = []
    non_game_by_source: Counter[str] = Counter()
    for row in deduped_payload_rows:
        if not isinstance(row, Mapping):
            continue
        if row.get("sector") == "Game":
            game_rows.append(row)
        else:
            source = clean_text(row.get("source"))
            if source:
                non_game_by_source[source] += 1
    dropped = len(deduped_payload_rows) - len(game_rows)
    if dropped:
        _record_sector_gate_loss(source_reports, non_game_by_source)
    return game_rows, dropped


def _preserve_finalize_candidate(
    *,
    output_dir: Path,
    run_id: str,
    started_at: str,
    finished_at: str,
    candidate_rows: list[dict[str, Any]],
) -> Path | None:
    """Write the finalized rows before a lock timeout can discard them.

    This is the recovery copy, not a publication: the feed and lifecycle state
    remain untouched until the authoritative commit acquires the lock.
    """
    path = Path(output_dir) / FINALIZE_CANDIDATE_FILENAME
    metadata = {
        "schemaVersion": SCHEMA_VERSION,
        "runId": run_id,
        "startedAt": started_at,
        "finishedAt": finished_at,
        "capturedAt": now_iso(),
        "reason": "reconciliation_lock_timeout",
        "candidateCount": len(candidate_rows),
    }
    prefix = json.dumps(metadata, ensure_ascii=False, separators=(",", ":"))[:-1]

    def _stream(handle) -> None:
        handle.write(prefix)
        handle.write(',"rows":[')
        for index, row in enumerate(candidate_rows):
            if index:
                handle.write(",")
            json.dump(row, handle, ensure_ascii=False, separators=(",", ":"))
        handle.write("]}")

    try:
        write_streamed_text_if_changed(path, _stream)
        return path
    except (OSError, TypeError, ValueError) as exc:
        print(
            f"[jobs_fetcher] ERROR could not preserve finalize candidate: {exc}",
            file=sys.stderr,
            flush=True,
        )
        return None


@contextmanager
def _finalize_lock_with_priority(
    data_dir: Path,
    *,
    run_id: str,
    candidate_rows: list[dict[str, Any]],
    started_at: str,
    finished_at: str,
) -> Iterator[None]:
    """Hold the feed lock with finalize priority and bounded retry.

    The marker is visible to the availability sweep before the first
    acquisition attempt, so an advisory check yields instead of taking the
    lock ahead of the fetch publication. If the lock still cannot be taken,
    the finished rows are written to a candidate artifact before the failure
    propagates; they are never silently discarded.
    """
    mark_finalize_pending(data_dir, run_id=run_id)
    published = False
    try:
        for attempt in range(1, FINALIZE_LOCK_ATTEMPTS + 1):
            try:
                with jobs_feed_reconciliation_lock(
                    data_dir,
                    operation="fetch_finalize",
                    timeout_s=_finalize_lock_timeout_s(),
                ):
                    yield
                published = True
                return
            except ReconciliationLockTimeout as exc:
                if attempt >= FINALIZE_LOCK_ATTEMPTS:
                    candidate_path = _preserve_finalize_candidate(
                        output_dir=data_dir,
                        run_id=run_id,
                        started_at=started_at,
                        finished_at=finished_at,
                        candidate_rows=candidate_rows,
                    )
                    if candidate_path is not None:
                        exc.candidate_artifact = str(candidate_path)
                        exc.candidate_count = len(candidate_rows)
                    raise
                print(
                    "[jobs_fetcher] WARN finalize lock busy "
                    f"attempt={attempt} of {FINALIZE_LOCK_ATTEMPTS}; retrying",
                    flush=True,
                )
                if FINALIZE_LOCK_RETRY_DELAY_S > 0:
                    time.sleep(FINALIZE_LOCK_RETRY_DELAY_S)
    finally:
        clear_finalize_pending(data_dir)
        if published:
            # A successful publication supersedes a candidate kept by an
            # earlier failed finalize.
            try:
                (Path(data_dir) / FINALIZE_CANDIDATE_FILENAME).unlink(missing_ok=True)
            except OSError:
                pass


def _runtime_written_outputs(task_runtime: Any) -> dict[str, bool]:
    """The map both paths share: which artifacts this run actually replaced.

    The failure report reads it, so a crash in the tail after ``jobs.json`` was
    replaced cannot claim the feed is untouched. Each file is recorded by
    ``_write_output_rows`` as it lands, so a crash between the two files of a
    pair still reports the one that was replaced.
    """
    written_outputs = getattr(task_runtime, "written_outputs", None)
    if not isinstance(written_outputs, dict):
        written_outputs = {}
        task_runtime.written_outputs = written_outputs
    return written_outputs


def _record_dead_listing_quarantine(
    source_state_rows: Mapping[str, Any],
    *,
    source_reports: Sequence[Mapping[str, Any]],
    data_dir: Path,
    finished_at: str,
) -> dict[str, int]:
    from src.source_discovery.probe_failure_memory import quarantine_dead_listing_state_rows

    return quarantine_dead_listing_state_rows(
        source_state_rows,
        source_reports=source_reports,
        data_dir=data_dir,
        at=finished_at,
    )


def _record_lifecycle_row_count(
    runtime_payload: dict[str, Any], task_runtime: Any, row_count: int
) -> None:
    """Publish the lifecycle row count from finalize's parse into progress.

    Setup used to parse the multi-hundred-MB lifecycle state solely for this
    counter. Finalize already has the rows, so it records the count here, after
    its single read; a run that aborts before finalize has no count.
    """
    record_setup_progress_count(runtime_payload, task_runtime, "lifecycleRows", row_count)


def _failed_source_ids_for_retirement(
    source_rows: Sequence[Mapping[str, Any]], active_rows: Sequence[Mapping[str, Any]]
) -> set[str]:
    active_ids = {clean_text(row.get("id")) for row in active_rows if clean_text(row.get("id"))}
    name_counts = Counter(
        clean_text(row.get("name")) for row in active_rows if clean_text(row.get("name"))
    )
    name_to_id = {
        clean_text(row.get("name")): clean_text(row.get("id"))
        for row in active_rows
        if clean_text(row.get("name"))
        and clean_text(row.get("id"))
        and name_counts[clean_text(row.get("name"))] == 1
    }
    failed: set[str] = set()
    for row in source_rows:
        if not isinstance(row, Mapping):
            continue
        name = clean_text(row.get("name"))
        source_id = clean_text(row.get("sourceId"))
        if not source_id and name.startswith("static_source::"):
            source_id = name.removeprefix("static_source::")
        if not source_id:
            source_id = name_to_id.get(name, "")
        if clean_text(row.get("status")).lower() == "error" and source_id in active_ids:
            failed.add(source_id)
        for detail in row.get("details") or []:
            if not isinstance(detail, Mapping):
                continue
            if clean_text(detail.get("status")).lower() != "error":
                continue
            detail_id = clean_text(detail.get("sourceId")) or name_to_id.get(
                clean_text(detail.get("name")), ""
            )
            if detail_id in active_ids:
                failed.add(detail_id)
    return failed


def _load_finalize_registry_view_with_snapshot(
    paths: Any,
    source_state_rows: Mapping[str, Any],
    *,
    snapshot_out: dict[str, Any] | None = None,
) -> tuple[dict[str, list[dict[str, Any]]], str, dict[str, Any]]:
    snapshot = snapshot_out if snapshot_out is not None else {}
    try:
        view, _authority = load_registry_read_view(
            active_path=Path(paths.output_dir) / "source-registry-active.json",
            pending_path=Path(paths.pending_registry_path),
            rejected_path=Path(paths.output_dir) / "source-registry-rejected.json",
            source_state_payload={"sources": source_state_rows},
            snapshot_out=snapshot,
        )
        return view, "", snapshot
    except (OSError, RuntimeError, TypeError, ValueError) as exc:
        return {"active": [], "pending": [], "rejected": []}, clean_text(str(exc)), snapshot


def _apply_fetch_failure_retirement(
    *,
    paths: Any,
    view_before: Mapping[str, Any],
    active_rows: Sequence[Mapping[str, Any]],
    report_rows: Sequence[Mapping[str, Any]],
    source_state_rows: Mapping[str, Any],
    prior_source_state_rows: Mapping[str, Any],
    circuit_breaker_failures: int,
    circuit_breaker_cooldown_minutes: int,
    finished_at: str,
    snapshot: Mapping[str, Any] | None = None,
    probe_fetch_text: Callable[[str, int], str] | None = None,
    probe_timeout_s: int = DEFAULT_TIMEOUT_S,
) -> dict[str, Any]:
    failed_ids = _failed_source_ids_for_retirement(report_rows, active_rows)
    candidates, skipped = select_fetch_failure_retirement_candidates(
        active_rows,
        source_state_rows,
        failures=circuit_breaker_failures,
        cooldown_minutes=circuit_breaker_cooldown_minutes,
        failed_source_ids=failed_ids,
        require_quarantine_served=True,
        prior_state_rows=prior_source_state_rows,
        now_iso=finished_at,
    )
    candidates, skipped = filter_retirement_candidates_by_final_probe(
        candidates,
        skipped,
        probe_fetch_text=probe_fetch_text,
        probe_timeout_s=probe_timeout_s,
    )
    before = registry_view_counts(view_before)
    summary = build_fetch_failure_retirement_summary(
        candidates=candidates,
        skipped=skipped,
        before=before,
        failures=circuit_breaker_failures,
        cooldown_minutes=circuit_breaker_cooldown_minutes,
    )
    if not candidates:
        return summary
    try:
        applied = apply_retirement_candidates(
            candidates=candidates,
            active_path=Path(paths.output_dir) / "source-registry-active.json",
            pending_path=Path(paths.pending_registry_path),
            rejected_path=Path(paths.output_dir) / "source-registry-rejected.json",
            retired_by="jobs_pipeline_finalize",
            retired_at=finished_at,
            reason=REGISTRY_REASON_FETCH_FAILURE_RETIRE,
            source_state_payload={"sources": source_state_rows},
            snapshot=snapshot,
        )
    except (OSError, RuntimeError, TypeError, ValueError) as exc:
        summary["error"] = clean_text(str(exc))
        return summary
    next_state = applied["nextState"]
    result = applied["result"]
    authority = applied["authority"]
    summary["retired"] = int(result.get("retired") or 0)
    matched_identities = {clean_text(identity) for identity in result.get("matchedSourceIds") or []}
    summary["retiredSourceIds"] = [
        clean_text(candidate["sourceId"])
        for candidate in candidates
        if source_identity(candidate["row"]) in matched_identities
    ]
    summary["after"] = registry_view_counts(next_state)
    summary["authority"] = authority
    missing = [clean_text(source_id) for source_id in result.get("missingActiveIds") or []]
    if missing:
        summary["missingActiveIds"] = missing
    return summary


def _write_post_retirement_review_queues(
    *,
    paths: Any,
    report_payload: dict[str, Any],
    source_reports: list[dict[str, Any]],
    lifecycle_finished_at: str,
    redirect_resolver: Any,
    runtime_payload: dict[str, Any],
) -> list[dict[str, Any]]:
    retirement_section = report_payload.get("registryRetirement")
    retired_source_ids = (
        {
            clean_text(source_id)
            for source_id in retirement_section.get("retiredSourceIds") or []
            if clean_text(source_id)
        }
        if isinstance(retirement_section, dict)
        else set()
    )
    # Build the browser fallback queue only after retirement, so rows retired by
    # this run do not stay in the queue for the next browser attempt.
    browser_fallback_queue_rows, parser_regression_queue_rows = _write_review_queue_artifacts(
        paths=paths,
        source_reports=source_reports,
        lifecycle_finished_at=lifecycle_finished_at,
        redirect_resolver=redirect_resolver,
        retired_source_ids=retired_source_ids,
    )
    runtime_payload["browserFallbackQueueCount"] = len(browser_fallback_queue_rows)
    report_runtime = report_payload.get("runtime")
    if isinstance(report_runtime, dict):
        report_runtime["browserFallbackQueueCount"] = len(browser_fallback_queue_rows)
    _log_rss("after review queues")
    return parser_regression_queue_rows


def _attach_source_coverage_and_retirement(
    *,
    paths: Any,
    report_payload: dict[str, Any],
    source_state_rows: Mapping[str, Any],
    prior_source_state_rows: Mapping[str, Any],
    using_default_loaders: bool,
    circuit_breaker_failures: int,
    circuit_breaker_cooldown_minutes: int,
    finished_at: str,
    startup_retirement: Mapping[str, Any] | None = None,
    provider_probe_fetch_text: Callable[[str, int], str] | None = None,
    provider_probe_timeout_s: int = DEFAULT_TIMEOUT_S,
) -> None:
    registry_view_before, registry_view_error, registry_snapshot = (
        _load_finalize_registry_view_with_snapshot(paths, source_state_rows)
    )
    active_registry_rows = [
        dict(row) for row in registry_view_before.get("active") or [] if isinstance(row, Mapping)
    ]
    report_rows = report_payload.get("sources") or []
    source_coverage = build_source_coverage(
        active_registry_rows,
        report_rows,
        using_default_loaders=using_default_loaders,
    )
    if registry_view_error:
        source_coverage["reconciled"] = False
        source_coverage["error"] = registry_view_error
    report_payload["sourceCoverage"] = source_coverage
    report_summary = report_payload.get("summary")
    if isinstance(report_summary, dict):
        report_summary.update(coverage_summary_fields(source_coverage))
    retirement = _apply_fetch_failure_retirement(
        paths=paths,
        view_before=registry_view_before,
        active_rows=active_registry_rows,
        report_rows=report_rows,
        source_state_rows=source_state_rows,
        prior_source_state_rows=prior_source_state_rows,
        circuit_breaker_failures=circuit_breaker_failures,
        circuit_breaker_cooldown_minutes=circuit_breaker_cooldown_minutes,
        finished_at=finished_at,
        snapshot=registry_snapshot,
        probe_fetch_text=provider_probe_fetch_text,
        probe_timeout_s=provider_probe_timeout_s,
    )
    if registry_view_error:
        retirement["registryViewError"] = registry_view_error
    retirement = merge_registry_retirement_summaries(startup_retirement, retirement)
    report_payload["registryRetirement"] = retirement
    if isinstance(report_summary, dict):
        report_summary.update(registry_retirement_summary_fields(retirement))


def _merge_non_job_cleanup_stats(
    cleanup_stats: Mapping[str, Any],
    removed: int,
    by_group: dict[str, int],
) -> tuple[int, dict[str, int]]:
    merged = dict(by_group)
    for group, count in (cleanup_stats.get("nonJobRowsRemovedByGroup") or {}).items():
        merged[str(group)] = int(merged.get(group) or 0) + int(count or 0)
    return removed + int(cleanup_stats.get("nonJobRowsRemoved") or 0), merged


def _replace_canonical_location_fields(
    row: CanonicalJob, payload: Mapping[str, Any]
) -> CanonicalJob:
    fields = {
        name: payload.get(name, getattr(row, name))
        for name in ("city", "country", "workType", "locations", "locationSummary")
    }
    if all(getattr(row, name) == value for name, value in fields.items()):
        return row
    return replace(row, **fields)


def _apply_location_guardrail_to_canonical_rows(
    rows: list[CanonicalJob],
) -> tuple[list[CanonicalJob], dict[str, Any]]:
    payloads = [row.to_dict() for row in rows]
    audit = _apply_final_location_quality_guardrail(payloads)
    if not int(audit.get("invalidLocationFieldCount") or 0):
        return rows, audit
    return [
        _replace_canonical_location_fields(row, payload)
        for row, payload in zip(rows, payloads, strict=True)
    ], audit


def _apply_pre_dedupe_location_guardrail(
    canonical_rows: list[CanonicalJob],
    observed_rows: list[CanonicalJob] | None,
) -> tuple[list[CanonicalJob], list[CanonicalJob] | None, dict[str, Any]]:
    cleaned_canonical, audit = _apply_location_guardrail_to_canonical_rows(canonical_rows)
    if observed_rows is None:
        return cleaned_canonical, None, audit
    cleaned_observed, _ = _apply_location_guardrail_to_canonical_rows(observed_rows)
    return cleaned_canonical, cleaned_observed, audit


def _merge_pre_dedupe_location_audit(
    pre_dedupe_audit: Mapping[str, Any], post_dedupe_audit: dict[str, Any]
) -> dict[str, Any]:
    if not int(pre_dedupe_audit.get("invalidLocationFieldCount") or 0):
        return post_dedupe_audit
    final_total_rows = int(post_dedupe_audit.get("totalRows") or 0)
    merged = _merge_location_quality_audits(dict(pre_dedupe_audit), post_dedupe_audit)
    if final_total_rows:
        merged["totalRows"] = final_total_rows
    return merged


@_serialize_jobs_feed_reconciliation
def finalize_pipeline_run(
    *,
    paths,
    source_reports: list[dict[str, Any]],
    canonical_rows: list[CanonicalJob],
    using_default_loaders: bool,
    selected_loaders: list[tuple[str, Any]],
    effective_seed_from_existing_output: bool,
    preserve_previous_on_empty: bool,
    source_state_rows: dict[str, Any],
    lifecycle_rows: dict[str, dict[str, Any]],
    runtime_payload: dict[str, Any],
    redirect_resolver: Any,
    task_runtime: Any,
    progress_phase: dict[str, str],
    write_progress_report,
    write_task_state,
    started_at: str,
    run_started_mono: float,
    run_id: str,
    circuit_breaker_failures: int,
    circuit_breaker_cooldown_minutes: int,
    circuit_breaker_zero_kept: int,
    observed_rows: list[CanonicalJob] | None = None,
    static_suppression_policy: dict[str, Any] | None = None,
    lifecycle_state_fingerprint: tuple[int, int] | None = None,
    lifecycle_rows_owned: bool = False,
    preserved_run_identity: dict[str, str] | None = None,
    startup_retirement: Mapping[str, Any] | None = None,
    provider_probe_fetch_text: Callable[[str, int], str] | None = None,
    provider_probe_timeout_s: int = DEFAULT_TIMEOUT_S,
) -> dict[str, Any]:
    finalization_timings: dict[str, int] = {}
    if lifecycle_rows is None:
        # ponytail: setup no longer parses the lifecycle state for a progress
        # count; finalize owns the only read and the fingerprint captured at
        # setup still detects a concurrent writer.
        lifecycle_rows = read_job_lifecycle_state(paths.lifecycle_state_path)
        lifecycle_rows_owned = True
    _record_lifecycle_row_count(runtime_payload, task_runtime, len(lifecycle_rows))
    # Capture availability ids present before dedupe so seeded rows that dedupe
    # merges away are closed with the freshly observed rows.
    dedupe_input_ids = dedupe_input_availability_ids(canonical_rows)
    canonical_rows, observed_rows, finalize_cleanup_stats = sanitize_finalize_rows_with_stats(
        canonical_rows, observed_rows=observed_rows
    )
    canonical_rows, observed_rows, pre_dedupe_location_audit = _apply_pre_dedupe_location_guardrail(
        canonical_rows, observed_rows
    )
    non_job_rows_removed = int(finalize_cleanup_stats.get("nonJobRowsRemoved") or 0)
    non_job_rows_removed_by_group = dict(
        finalize_cleanup_stats.get("nonJobRowsRemovedByGroup") or {}
    )
    with _finalization_phase(
        key="deduplicating",
        label="Deduplicating jobs",
        progress_phase=progress_phase,
        task_runtime=task_runtime,
        write_progress_report=write_progress_report,
        write_task_state=write_task_state,
        timings=finalization_timings,
    ):
        deduped_rows, dedup_stats, preserved_previous = _deduplicate_or_preserve_previous(
            paths=paths,
            canonical_rows=canonical_rows,
            preserve_previous_on_empty=preserve_previous_on_empty,
            started_at=started_at,
        )
        deduped_rows, _, dedup_cleanup_stats = sanitize_finalize_rows_with_stats(deduped_rows)
        non_job_rows_removed, non_job_rows_removed_by_group = _merge_non_job_cleanup_stats(
            dedup_cleanup_stats,
            non_job_rows_removed,
            non_job_rows_removed_by_group,
        )
    removed_canonical_rows_by_id = capture_removed_dedupe_rows(
        canonical_rows, dedupe_input_ids, deduped_rows
    )
    # Setup captured the previous terminal report's identity before its first
    # progress write replaced it; only a preserved feed needs that identity.
    preserved_run_identity = dict(preserved_run_identity or {}) if preserved_previous else {}
    # ponytail: observe the freshly-fetched evidence only (observed_rows is the
    # fetched-only slice from run_pipeline). Re-observing seeded/carried rows
    # would suppress the retirement of jobs whose sources returned nothing.
    observed_for_lifecycle = list(canonical_rows if observed_rows is None else observed_rows)
    identity_detected_at = now_iso()
    with _finalization_phase(
        key="reconciling_identities",
        label="Reconciling availability identities",
        progress_phase=progress_phase,
        task_runtime=task_runtime,
        write_progress_report=write_progress_report,
        write_task_state=write_task_state,
        timings=finalization_timings,
    ):
        identity_preparation = prepare_availability_identities(
            rows=deduped_rows,
            observed_rows=observed_for_lifecycle,
            lifecycle_rows=lifecycle_rows,
            detected_at=identity_detected_at,
        )
        deduped_rows = identity_preparation.rows
        observed_for_lifecycle = identity_preparation.observed_rows
        lifecycle_rows = identity_preparation.lifecycle_rows
    observed_availability_ids = {
        clean_text(row_payload(row).get("availabilityId"))
        for row in observed_for_lifecycle
        if clean_text(row_payload(row).get("availabilityId"))
    }
    observed_lifecycle_entry_ids: set[str] = set()
    lifecycle_finished_at = now_iso()
    # ponytail: keep the pre-lifecycle CanonicalJob list so tombstone
    # reconciliation can index it without a full 40k+ to_dict() snapshot.
    pre_lifecycle_rows = deduped_rows
    with _finalization_phase(
        key="applying_lifecycle",
        label="Applying job availability lifecycle",
        progress_phase=progress_phase,
        task_runtime=task_runtime,
        write_progress_report=write_progress_report,
        write_task_state=write_task_state,
        timings=finalization_timings,
    ):
        deduped_rows, lifecycle_rows, lifecycle_archive_rows_by_year, lifecycle_counts_map = (
            _apply_lifecycle_state(
                deduped_rows=deduped_rows,
                observed_rows=observed_for_lifecycle,
                lifecycle_rows=lifecycle_rows,
                source_reports=source_reports,
                selected_loaders=selected_loaders,
                using_default_loaders=using_default_loaders,
                effective_seed_from_existing_output=effective_seed_from_existing_output,
                lifecycle_finished_at=lifecycle_finished_at,
                lifecycle_rows_owned=lifecycle_rows_owned,
                observed_entry_ids_out=observed_lifecycle_entry_ids,
            )
        )
    observed_availability_ids |= observed_lifecycle_entry_ids

    # ponytail: ~500-700 MiB of dead references die here so the write-heavy
    # phases stay under the pi4-tight cap: identity_preparation's row and
    # lifecycle copies, the observed list, canonical_rows, AND the observed_rows
    # kwarg (a separate shallow-copied list from run_pipeline) are no longer
    # used past this point. Dropping ALL of them lets the GC reclaim the
    # CanonicalJob objects that dedup merged away.
    canonical_rows_count = len(canonical_rows)
    identity_preparation = AvailabilityIdentityPreparation(
        rows=[],
        observed_rows=[],
        lifecycle_rows={},
        quarantine_additions=identity_preparation.quarantine_additions,
        summary=identity_preparation.summary,
    )
    del observed_for_lifecycle
    del canonical_rows
    del observed_rows
    _return_freed_memory_to_os()

    # Read, not copied: the published row list stays a list of payload views (this line used to
    # build ~30k whole-row payloads up front) and is materialised -- shallowly, once -- right
    # after the sector gate, for the rows that survive it. The gate and the audits only read, and
    # the one writer below that has to change a row (the location guardrail) assigns a fresh
    # container rather than mutating the one it was handed, so nothing that follows reaches back
    # into the rows these views point at.
    row_views: list[Mapping[str, Any]] = (
        [row.to_dict() for row in deduped_rows]
        if LEGACY_ROW_COPY_ON_WRITE
        else [row_payload(row) for row in deduped_rows]
    )
    with _finalization_phase(
        key="running_quality_audits",
        label="Running quality audits",
        progress_phase=progress_phase,
        task_runtime=task_runtime,
        write_progress_report=write_progress_report,
        write_task_state=write_task_state,
        timings=finalization_timings,
    ):
        gated_rows, _sector_gate_dropped = _apply_sector_gate(row_views, source_reports)
        sector_removed_ids = capture_sector_removed_rows(
            row_views,
            gated_rows,
            removed_canonical_rows_by_id,
            dropped=_sector_gate_dropped,
        )
        deduped_payload_rows: list[dict[str, Any]] = [mutable_payload(row) for row in gated_rows]
        dedup_stats["outputCount"] = len(deduped_payload_rows)
        if _sector_gate_dropped:
            dedup_stats["sectorGateFiltered"] = _sector_gate_dropped
        (
            location_quality_audit,
            sector_quality_audit,
            contamination_report,
            city_garbage_audit,
        ) = _quality_reports(deduped_payload_rows)
        location_quality_audit = _merge_pre_dedupe_location_audit(
            pre_dedupe_location_audit, location_quality_audit
        )
        _apply_final_output_loss_counts(source_reports, deduped_payload_rows)
        validate_published_availability_rows(deduped_payload_rows)

    with _finalization_phase(
        key="writing_outputs",
        label="Writing outputs",
        progress_phase=progress_phase,
        task_runtime=task_runtime,
        write_progress_report=write_progress_report,
        write_task_state=write_task_state,
        timings=finalization_timings,
    ):
        print(
            "[jobs_fetcher] INFO finalizeInputs "
            f"lifecycleRows={len(lifecycle_rows)} "
            f"dedupedPayloadRows={len(deduped_payload_rows)} "
            f"preLifecycleRows={len(pre_lifecycle_rows)}",
            flush=True,
        )
        tombstone_path = paths.output_dir / TOMBSTONE_ARTIFACT_NAME
        quarantine_path = paths.output_dir / IDENTITY_QUARANTINE_ARTIFACT_NAME
        quarantine_stats: dict[str, int] = {}
        identity_quarantine = reconcile_identity_quarantine(
            read_identity_quarantine(quarantine_path),
            identity_preparation.quarantine_additions,
            stats=quarantine_stats,
        )
        identity_preparation.summary["quarantineCount"] = len(identity_quarantine)
        identity_preparation.summary["quarantineTruncatedCount"] = int(
            quarantine_stats.get("quarantineTruncatedCount") or 0
        )

        # Authoritative commit: refresh concurrent lifecycle/direct-live rows,
        # then write the feed, availability projections, and lifecycle state
        # under one cross-process lock. Dedupe, audits, and report construction
        # run outside this block.
        with _finalize_lock_with_priority(
            paths.output_dir,
            run_id=run_id,
            candidate_rows=list(deduped_payload_rows),
            started_at=started_at,
            finished_at=lifecycle_finished_at,
        ):
            lifecycle_rows, deduped_rows, deduped_payload_rows = _refresh_commit_rows(
                paths=paths,
                lifecycle_rows=lifecycle_rows,
                canonical_rows=deduped_rows,
                payload_rows=deduped_payload_rows,
                lifecycle_fingerprint_at_setup=lifecycle_state_fingerprint,
            )
            existing_tombstones = read_availability_tombstones(tombstone_path)
            closed_missing_from_feed = close_available_lifecycle_rows_missing_from_feed(
                lifecycle_rows,
                deduped_payload_rows,
                observed_availability_ids=observed_availability_ids,
                dedupe_input_availability_ids=dedupe_input_ids,
                extra_removed_availability_ids=sector_removed_ids,
                tombstones=existing_tombstones,
                canonical_rows_by_id=removed_canonical_rows_by_id,
                finished_at=lifecycle_finished_at,
            )
            apply_closed_missing_feed_counts(lifecycle_counts_map, closed_missing_from_feed)
            location_quality_audit = _merge_refreshed_location_audit(
                deduped_payload_rows, location_quality_audit
            )
            dedup_stats["outputCount"] = len(deduped_payload_rows)
            tombstones = sync_tombstones_with_lifecycle(
                existing_tombstones,
                before_rows=pre_lifecycle_rows,
                after_rows=deduped_payload_rows,
                lifecycle_rows=lifecycle_rows,
                canonical_rows_by_id=removed_canonical_rows_by_id,
            )
            write_identity_quarantine(
                quarantine_path,
                identity_quarantine,
                updated_at=lifecycle_finished_at,
                truncated_count=int(quarantine_stats.get("quarantineTruncatedCount") or 0),
            )
            # Record each write as it lands: a failure in this tail must report
            # what the run actually replaced.
            written_outputs = _runtime_written_outputs(task_runtime)
            wrote_json, wrote_light_json = _write_output_rows(
                paths, deduped_payload_rows, written_outputs=written_outputs
            )
            availability = _write_availability_artifacts(
                paths=paths, lifecycle_rows=lifecycle_rows, finished_at=lifecycle_finished_at
            )
            written_outputs["availabilityHistory"] = bool(availability["wroteHistory"])
            written_outputs["availabilitySweepPlan"] = bool(availability["wroteSweep"])
            commit_lifecycle_and_tombstones(
                lifecycle_path=paths.lifecycle_state_path,
                lifecycle_rows=lifecycle_rows,
                tombstones=tombstones,
                tombstone_path=tombstone_path,
                previous_tombstones=existing_tombstones,
                updated_at=lifecycle_finished_at,
                lifecycle_writer=lambda path, rows: write_job_lifecycle_state(path, rows),
                tombstone_writer=lambda path, rows, **kwargs: write_availability_tombstones(
                    path, rows, **kwargs
                ),
                archive_writer=lambda **kwargs: _write_lifecycle_archive_rows(**kwargs),
                archive_rows_by_year=lifecycle_archive_rows_by_year,
            )
        del pre_lifecycle_rows
        del removed_canonical_rows_by_id
        _log_rss("after output rows")
        availability_sweep_plan = availability["sweep"]
        source_direct_conflicts = availability["conflicts"]
        shadow_classifier_counts = availability["shadowCounts"]
        # Read the previous terminal run's health baseline before the summary
        # artifact below is overwritten with this run's own health payload.
        previous_availability_health = availability["previousAvailabilityHealth"]
        wrote_availability_history = availability["wroteHistory"]
        wrote_availability_sweep_plan = availability["wroteSweep"]
        _log_rss("after availability artifacts")
        json_bytes, light_json_bytes = _output_sizes(paths)
        social_review_payload, social_review_path = _write_social_review_artifact(
            paths=paths,
            deduped_rows=deduped_rows,
            lifecycle_finished_at=lifecycle_finished_at,
            started_at=started_at,
        )
    # ponytail: writing_outputs stops its timer at the phase exit, but the
    # report only turns terminal after this tail and its write. These marks
    # split the tail so a slow run names the segment that consumed the gap.
    tail_marks: list[tuple[str, float]] = [("tail", time.perf_counter())]
    detailed_source_rows, _timing_summary = _update_runtime_timing_payload(
        runtime_payload=runtime_payload,
        task_runtime=task_runtime,
        source_reports=source_reports,
        run_started_mono=run_started_mono,
    )
    tail_marks.append(("tailTimingSummary", time.perf_counter()))
    final_source_rows = _final_source_rows(detailed_source_rows, source_reports)
    board_result_rows = build_board_result_rows(source_reports)
    # Summary counts read the same post-sector-gate rows that were published.
    summary_payload = build_pipeline_summary(
        dedup_stats,
        deduped_payload_rows,
        source_reports,
        canonical_rows_count,
        preserved_previous,
        len(
            [
                row
                for row in jobs_registry.STUDIO_SOURCE_REGISTRY
                if bool(row.get("enabledByDefault", True))
            ]
        ),
        len(common_sources.load_pending_registry_rows(paths.pending_registry_path)),
        common_sources.read_approved_since_last_run(paths.approval_state_path),
        json_bytes=json_bytes,
        light_json_bytes=light_json_bytes,
        lifecycle_counts_map=lifecycle_counts_map,
        summary_source_rows=final_source_rows,
        preserved_run_identity=preserved_run_identity,
        non_job_rows_removed=non_job_rows_removed,
        non_job_rows_removed_by_group=non_job_rows_removed_by_group,
    )
    summary_payload["boardOutcomeCounts"] = build_board_outcome_counts(board_result_rows)
    dedup_review_state, dedup_review_state_warning = read_dedup_review_state_artifact(
        paths.dedup_review_state_path
    )
    tail_marks.append(("tailSummaryPayload", time.perf_counter()))
    dedup_evidence_payload = build_dedup_evidence(
        dedup_stats,
        deduped_payload_rows,
        seeded_from_existing_output=effective_seed_from_existing_output,
        review_state=dedup_review_state,
    )
    tail_marks.append(("tailDedupEvidence", time.perf_counter()))

    finished_at = now_iso()
    report_payload = normalize_fetch_report_payload(
        {
            "schemaVersion": SCHEMA_VERSION,
            "runId": run_id,
            "startedAt": started_at,
            "finishedAt": finished_at,
            "runtime": {
                **dict(runtime_payload),
                "lifecycle": {
                    "owner": "fetch_report",
                    "heartbeatAt": finished_at,
                },
            },
            "socialSummary": summarize_social_experiment(
                source_reports,
                deduped_rows,
                pilot_window_start_at=started_at,
                pilot_window_end_at=lifecycle_finished_at,
                review_payload=social_review_payload,
                review_artifact_path=str(social_review_path),
            ),
            "taskProgress": _completed_task_progress(summary_payload),
            "workItems": snapshot_task_rows(task_runtime.task_rows),
            "recentEvents": list(task_runtime.recent_events),
            "summary": summary_payload,
            "dedupEvidence": dedup_evidence_payload,
            "lifecycleSummary": _lifecycle_summary_payload(lifecycle_counts_map),
            "availabilitySummary": {
                **_lifecycle_summary_payload(lifecycle_counts_map),
                **identity_preparation.summary,
                "sourceDirectConflictCount": len(source_direct_conflicts),
                "shadowClassifierCounts": shadow_classifier_counts,
            },
            "availabilityHealth": {
                **evaluate_availability_health(
                    verified_within_seven_days_coverage=float(
                        availability_sweep_plan.get("verifiedWithinSevenDaysCoverage") or 0
                    ),
                    overdue_count=int(lifecycle_counts_map.get("availabilityOverdue") or 0),
                    # Attribution contract: overdue rows only — the builder
                    # counts whatever it is handed, so passing the full
                    # lifecycle map attributed ~46k available/unavailable rows
                    # as overdue (google_sheets=61,472 vs overdueCount=101).
                    overdue_rows=(
                        row
                        for row in lifecycle_rows.values()
                        if row.get("availabilityStatus") == "verification_overdue"
                    ),
                    previous_availability_health=previous_availability_health,
                    coverage_target=float(
                        availability_sweep_plan.get("verifiedCoverageTarget") or 0.95
                    ),
                    identity_summary=identity_preparation.summary,
                ),
                "verifiedWithinDaysTarget": 7,
                "verifiedCoverageTarget": 0.95,
                "verifiedWithinSevenDaysCoverage": float(
                    availability_sweep_plan.get("verifiedWithinSevenDaysCoverage") or 0
                ),
                "sweepSelectedCount": int(availability_sweep_plan.get("selectedCount") or 0),
                "sweepDeferredCount": int(availability_sweep_plan.get("deferredCount") or 0),
                # Capacity diagnostic only — the sweep plans its whole pool, so
                # this stays 0/false unless the planner ever defers a row; it does
                # not feed the health verdict.
                "degradedCoverage": bool(availability_sweep_plan.get("degradedCoverage")),
                "shadowClassifier": not direct_enforcement_enabled(),
                "identity": dict(identity_preparation.summary),
            },
            "sourceDirectConflicts": source_direct_conflicts[-100:],
            "sweepCoverage": {
                key: value for key, value in availability_sweep_plan.items() if key != "rows"
            },
            "shadowClassifierCounts": shadow_classifier_counts,
            "sources": final_source_rows,
            "sourceFamilies": source_reports,
            "boardResults": board_result_rows,
            "contaminationAudit": contamination_report,
            "cityGarbageAudit": city_garbage_audit,
            "locationQualityAudit": location_quality_audit,
            "sectorQualityAudit": sector_quality_audit,
            "outputs": {
                "json": str(paths.json_path),
                "lightJson": str(paths.light_json_path),
                "report": str(paths.report_path),
                "lifecycleState": str(paths.lifecycle_state_path),
                "availabilityHistory": str(paths.availability_history_path),
                "availabilitySweepPlan": str(paths.availability_sweep_plan_path),
                "browserFallbackQueue": str(paths.browser_fallback_queue_path),
                "parserRegressionQueue": str(paths.parser_regression_queue_path),
                "sourcePolicyRecommendations": str(paths.source_policy_recommendations_path),
                "sourcePolicyReviewState": str(paths.source_policy_review_state_path),
                "dedupReviewState": str(paths.dedup_review_state_path),
                "changed": {
                    "json": wrote_json,
                    "lightJson": wrote_light_json,
                    "availabilityHistory": wrote_availability_history,
                    "availabilitySweepPlan": wrote_availability_sweep_plan,
                },
            },
        }
    )
    report_payload["leftover"] = build_fetch_leftover_summary(final_source_rows)
    tail_marks.append(("tailReportNormalize", time.perf_counter()))
    finished_at = clean_text(report_payload.get("finishedAt")) or finished_at
    prior_source_state_rows = {
        clean_text(name): dict(row)
        for name, row in source_state_rows.items()
        if clean_text(name) and isinstance(row, dict)
    }
    source_state_rows = update_source_state_rows(
        source_state_rows=source_state_rows,
        source_reports=source_reports,
        canonical_rows=deduped_payload_rows,
        finished_at=finished_at,
        circuit_breaker_failures=circuit_breaker_failures,
        circuit_breaker_cooldown_minutes=circuit_breaker_cooldown_minutes,
        circuit_breaker_zero_kept=circuit_breaker_zero_kept,
        browser_fallback_cooldown_minutes=configured_browser_fallback_cooldown_minutes(
            runtime_payload
        ),
    )
    _merge_source_health_report_payload(report_payload, source_state_rows)
    _attach_source_coverage_and_retirement(
        paths=paths,
        report_payload=report_payload,
        source_state_rows=source_state_rows,
        prior_source_state_rows=prior_source_state_rows,
        using_default_loaders=using_default_loaders,
        circuit_breaker_failures=circuit_breaker_failures,
        circuit_breaker_cooldown_minutes=circuit_breaker_cooldown_minutes,
        finished_at=finished_at,
        startup_retirement=startup_retirement,
        provider_probe_fetch_text=provider_probe_fetch_text,
        provider_probe_timeout_s=provider_probe_timeout_s,
    )
    parser_regression_queue_rows = _write_post_retirement_review_queues(
        paths=paths,
        report_payload=report_payload,
        source_reports=source_reports,
        lifecycle_finished_at=lifecycle_finished_at,
        redirect_resolver=redirect_resolver,
        runtime_payload=runtime_payload,
    )
    snapshot_redirect_cache = getattr(redirect_resolver, "snapshot_cache", None)
    if callable(snapshot_redirect_cache):
        persisted_redirect_cache = {
            clean_text(url): clean_text(resolved)
            for url, resolved in (snapshot_redirect_cache() or {}).items()
            if clean_text(url) and clean_text(resolved)
        }
        if persisted_redirect_cache:
            for source_name, source_row in source_state_rows.items():
                if clean_text(source_name).startswith("google_sheets") and isinstance(
                    source_row, dict
                ):
                    source_row["googleSheetsRedirectCache"] = dict(persisted_redirect_cache)
    tail_marks.append(("tailSourceState", time.perf_counter()))
    report_payload["providerCoverage"] = build_provider_coverage_summary(source_state_rows)
    overlap_source_state_rows = {name: dict(row) for name, row in source_state_rows.items()}
    for row in final_source_rows:
        source_name = clean_text(row.get("name"))
        if (
            clean_text(row.get("exclusionReason")) == "dynamic_redundant_provider"
            and source_name in prior_source_state_rows
        ):
            overlap_source_state_rows[source_name] = dict(prior_source_state_rows[source_name])
    report_payload["providerStaticOverlap"] = build_provider_static_overlap_summary(
        source_rows=final_source_rows,
        source_state_rows=overlap_source_state_rows,
        canonical_rows=deduped_payload_rows,
    )
    report_payload["staticSuppressionPolicy"] = (
        refresh_static_suppression_policy_with_current_evidence(
            static_suppression_policy or {},
            source_state_rows=overlap_source_state_rows,
            canonical_rows=deduped_payload_rows,
            provider_static_overlap=report_payload["providerStaticOverlap"],
        )
    )
    report_payload["redundantStaticProposals"] = build_redundant_static_proposals_summary(
        static_suppression_policy=report_payload["staticSuppressionPolicy"],
        provider_static_overlap=report_payload["providerStaticOverlap"],
        provider_coverage=report_payload["providerCoverage"],
    )
    if dedup_review_state_warning:
        report_payload["dedupReviewStateExport"] = {
            "status": "warning",
            "artifactPath": str(paths.dedup_review_state_path),
            "warning": dedup_review_state_warning,
        }
    else:
        report_payload["dedupReviewStateExport"] = {
            "status": "ok",
            "artifactPath": str(paths.dedup_review_state_path),
            "reviewedPairCount": int(dedup_review_state.get("summary", {}).get("totalPairs") or 0),
        }
    _export_source_policy_recommendations(
        report_payload=report_payload,
        source_policy_recommendations_path=paths.source_policy_recommendations_path,
        source_policy_review_state_path=paths.source_policy_review_state_path,
        finished_at=finished_at,
    )
    tail_marks.append(("tailProviderOverlap", time.perf_counter()))
    report_payload["healthSummary"] = {
        "topFailingDomains": health_module.get_top_failing_sources(source_state_rows, limit=10),
        "topZeroKeptDomains": health_module.get_top_zero_kept_sources(source_state_rows, limit=10),
        "topSlowDomains": health_module.get_top_slow_sources(source_state_rows, limit=10),
        "quarantinedSources": health_module.get_quarantined_sources(source_state_rows),
        "siteChangedDiagnosedCount": count_site_changed_diagnosed_sources(source_reports),
        "siteChangedMissingOldUrlCount": count_site_changed_missing_old_url_sources(source_reports),
        "parserRegressionQueueCount": len(parser_regression_queue_rows),
    }
    tail_marks.append(("tailHealthSummary", time.perf_counter()))
    # ponytail: the 40k+ row dict list is dead once the report payload is
    # assembled; drop it before the report write to keep peak RSS down.
    del deduped_payload_rows
    # Merge the tail timings measured so far into the report before its one
    # terminal write; the write and terminal-artifact segments are logged below.
    finalization_timings.update(_tail_segment_timings(tail_marks))
    finalization_timings["tailAssemblyMs"] = _tail_elapsed_ms(tail_marks)
    report_runtime_final = report_payload.get("runtime")
    if isinstance(report_runtime_final, dict):
        report_runtime_final["finalizationTiming"] = dict(finalization_timings)
    # Write the fetch evidence before the terminal report: readers act on the
    # report turning terminal (the pipeline refreshes the discovery report's
    # read-view counts there), so the source state must already be final.
    write_source_state(paths.source_state_path, source_state_rows)
    report_payload["deadListingQuarantine"] = _record_dead_listing_quarantine(
        source_state_rows,
        source_reports=source_reports,
        data_dir=Path(paths.source_state_path).parent,
        finished_at=finished_at,
    )
    _log_rss("before report write")
    write_hot_text_if_changed(
        paths.report_path, json.dumps(report_payload, indent=2, ensure_ascii=False)
    )
    _log_rss("after report write")
    tail_marks.append(("tailReportWrite", time.perf_counter()))
    write_task_state(
        finished_at=finished_at,
        force=True,
        terminal_summary=dict(report_payload.get("summary") or {}),
        terminal_progress=dict(report_payload.get("taskProgress") or {}),
    )
    write_fetch_report_summary_artifact(
        paths.report_path,
        report_payload,
        write_text_if_changed=write_hot_text_if_changed,
        include_sources=True,
    )
    # Dedicated health baseline: written ONLY here at terminal finalize, so
    # mid-run progress overwrites of the summary artifact (which normalize the
    # payload and can carry overdueCount=0 defaults) can never poison the next
    # run's overdueDelta baseline. _previous_availability_health prefers it.
    if isinstance(report_payload.get("availabilityHealth"), dict):
        write_availability_health_baseline(
            paths, report_payload["availabilityHealth"], finished_at=finished_at
        )
    write_success_cache(paths.success_cache_path, source_reports)
    tail_marks.append(("tailTerminalWrites", time.perf_counter()))
    finalization_timings.update(_tail_segment_timings(tail_marks))
    finalization_timings["tailAllMs"] = _tail_elapsed_ms(tail_marks)
    print(
        "[jobs_fetcher] INFO finalizeTail "
        + " ".join(
            f"{key}={int(finalization_timings.get(key) or 0)}"
            for key in (
                *(f"{name}Ms" for name in _FINALIZE_TAIL_SEGMENTS),
                "tailReportWriteMs",
                "tailTerminalWritesMs",
                "tailAssemblyMs",
                "tailAllMs",
            )
        ),
        flush=True,
    )
    _log_rss("finalize done")
    return report_payload
