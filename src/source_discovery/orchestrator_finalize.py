"""Source discovery finalization helpers.

AI boundary owns: discovery report finalization, artifact writes, and output summaries.
AI boundary implement in: this file for run finalization; generation/probe stage behavior stays in sibling leaves.
AI boundary search before contracts: orchestrator runtime, reporting modules, and discovery flow tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused discovery finalization tests.
"""

from __future__ import annotations

import asyncio
import time
from collections import Counter
from collections.abc import MutableMapping
from typing import Any

from pydantic import ValidationError as PydanticValidationError

from src import source_registry as source_registry_module
from src.bridge.registry_tombstones import filter_tombstoned_rows
from src.contracts import SCHEMA_VERSION
from src.shared.coerce import as_dict as _as_dict
from src.shared.profile_utils import run_profiled
from src.shared.utils import now_iso
from src.source_registry import hide_repeated_zero_job_pending, source_identity, unique_sources
from src.source_registry_board_identity import filter_new_registry_rows
from src.source_registry_pending_merge import mark_run_probe_evidence
from src.source_registry_pending_pool import pending_pool_counts
from src.source_registry_state import transition_registry_to_pending

from . import pending_reprobe
from .core import apply_queue_balancing, probe_concurrency_defaults
from .orchestrator_runtime import DiscoveryRunDeps, DiscoveryRunState
from .provider_migration_advisory import stage_provider_candidates_with_diagnostics
from .reporting import (
    build_candidate_review_payload,
    build_discovery_task_progress,
    build_m5_strategic_backlog,
    build_stage_summary,
    enrich_candidates_for_review,
    failures_resolved_by_browser_total,
    update_candidate_review_metadata,
)
from .runtime_metrics import build_discovery_runtime_payload as _build_discovery_runtime_payload
from .schemas import DiscoveryReportSchema

root: Any | None = None


def _require_root() -> Any:
    if root is None:
        raise RuntimeError("source discovery orchestrator root is not bound")
    return root


def _pending_registry_row(row: dict[str, Any], *, at: str) -> dict[str, Any]:
    if not bool(row.get("createdFromAdvisory")):
        return row
    pending = transition_registry_to_pending(
        row,
        reason="provider_migration_candidate",
        actor="provider_migration_advisory",
        at=at,
    )
    pending["candidateState"] = "staged_provider_candidate"
    pending["createdFromAdvisory"] = True
    return pending


def _prepare_review_candidates(
    *,
    deps: DiscoveryRunDeps,
    state: DiscoveryRunState,
    review_timestamp: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, Any]]:
    queued_candidates, report_candidates, balancing_summary = apply_queue_balancing(
        state.queueable_candidates,
        deps.top_n,
        domain_cap=deps.queue_domain_cap,
        adapter_caps=deps.queue_adapter_caps,
    )
    for index, row in enumerate(report_candidates):
        if not isinstance(row, dict):
            continue
        if bool(row.get("deferred")):
            row["dropStage"] = "deferred_by_cap"
            row["dropReason"] = str(row.get("deferReason") or "deferred")
        report_candidates[index] = update_candidate_review_metadata(
            row,
            prior_candidate=state.prior_review_candidates_by_id.get(source_identity(row)),
            now_iso=review_timestamp,
        )
    report_candidates = enrich_candidates_for_review(
        report_candidates,
        active_rows=state.active,
        pending_rows=state.pending_existing,
    )
    queued_ids = {source_identity(row) for row in queued_candidates if isinstance(row, dict)}
    queued_candidates = [
        dict(row)
        for row in report_candidates
        if isinstance(row, dict)
        and source_identity(row) in queued_ids
        and not bool(row.get("deferred"))
    ]
    return queued_candidates, report_candidates, balancing_summary


def _count_queued_stages(
    queued_candidates: list[dict[str, Any]],
    stage_counter: MutableMapping[str, int],
) -> None:
    for row in queued_candidates:
        stage_counter[str(row.get("discoveryStage") or "provider_pattern")] += 1


def _append_staged_provider_candidates(
    *,
    orchestrator: Any,
    state: DiscoveryRunState,
    queued_candidates: list[dict[str, Any]],
    report_candidates: list[dict[str, Any]],
    review_timestamp: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    staging_result = stage_provider_candidates_with_diagnostics(
        report_candidates,
        active_rows=state.active,
        pending_rows=state.pending_existing,
        seen_rows=queued_candidates,
        at=review_timestamp,
    )
    staged_provider_candidates = [
        dict(row) for row in staging_result.get("staged", []) if isinstance(row, dict)
    ]
    if not staged_provider_candidates:
        return queued_candidates, report_candidates
    report_candidates.extend(staged_provider_candidates)
    queued_candidates.extend(staged_provider_candidates)
    _count_queued_stages(staged_provider_candidates, state.queued_count_by_stage)
    orchestrator.emit_log(
        f"Post-probe provider migration candidate(s) staged: {len(staged_provider_candidates)}."
    )
    return queued_candidates, report_candidates


def _dedupe_new_registry_candidates(
    *,
    active_rows: list[dict[str, Any]],
    pending_rows: list[dict[str, Any]],
    queued_candidates: list[dict[str, Any]],
    report_candidates: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Keep new board duplicates out of the pending write, but report the match.

    A candidate whose source identity is already pending is left in the queue so
    the pending merge can carry its newer observations onto that row. It is not a
    new row. Candidates with a different source identity but the same board
    identity (the Ashby ``api_url``/``board_url`` pair) are removed from the
    queue and annotated in the report with the row they matched.
    """
    existing_pending_ids = {
        source_identity(row)
        for row in pending_rows
        if isinstance(row, dict) and source_identity(row)
    }
    existing_pending = [
        row for row in queued_candidates if source_identity(row) in existing_pending_ids
    ]
    new_candidates = [
        row for row in queued_candidates if source_identity(row) not in existing_pending_ids
    ]
    kept_new, duplicates = filter_new_registry_rows(
        new_candidates,
        active_rows=active_rows,
        pending_rows=pending_rows,
    )
    kept_ids = {source_identity(row) for row in [*existing_pending, *kept_new]}
    kept = [row for row in queued_candidates if source_identity(row) in kept_ids]

    duplicate_by_id = {source_identity(row): row for row in duplicates if source_identity(row)}
    for index, row in enumerate(report_candidates):
        duplicate = duplicate_by_id.get(source_identity(row))
        if duplicate is None:
            continue
        updated = dict(row)
        matched_state = str(duplicate.get("matchedState") or "")
        updated.update(
            {
                "registryWriteDuplicate": True,
                "duplicateOfActiveSource": matched_state == "active",
                "duplicateOfPendingSource": matched_state == "pending",
                "duplicateOfExistingSourceId": str(duplicate.get("matchedSourceId") or ""),
                "duplicateOfExistingState": matched_state,
                "dropStage": "registry_write_dedupe",
                "dropReason": "duplicate_of_existing",
            }
        )
        report_candidates[index] = updated

    payload = {
        "checkedCount": len(new_candidates),
        "keptCount": len(kept_new),
        "duplicateCount": len(duplicates),
        "existingPendingCount": len(existing_pending),
        "byMatchedState": dict(Counter(str(row.get("matchedState") or "") for row in duplicates)),
        "byAdapter": dict(Counter(str(row.get("adapter") or "") for row in duplicates)),
        "byReason": {"duplicate_of_existing": len(duplicates)} if duplicates else {},
        "examples": [
            {
                "sourceId": source_identity(row),
                "matchedSourceId": str(row.get("matchedSourceId") or ""),
                "matchedState": str(row.get("matchedState") or ""),
                "adapter": str(row.get("adapter") or ""),
                "reason": "duplicate_of_existing",
            }
            for row in duplicates[:10]
        ],
    }
    return kept, payload


def _monotonic() -> float:
    """Clock seam for the pending re-probe time slice (patched in tests)."""
    return time.monotonic()


def _reprobe_stale_pending_rows(*, deps: DiscoveryRunDeps, state: DiscoveryRunState) -> None:
    """Re-probe stale pending rows inside a measured per-run time slice.

    Auto-approval reads the evidence stored on a pending row, and that evidence was
    measured when the board was found: a board that was empty or unreachable that
    day stayed pending for good. This pass gives the oldest evidence a fresh
    reading, so a board that serves jobs now can be approved now, and refreshes the
    failure evidence so a block is honoured for 24 hours instead of every run.

    The measured basis is 287 ms/probe (136 s / 473 probes, run discovery_36fe4b918e);
    the default 30 s slice is ~104 probes and clears 2,283 stale rows in ~22 runs.
    Rows left over stay queued untouched for the next run. Each wave's per-request
    timeout is capped at half the slice budget so the batch deadline fits the slice.
    """
    orchestrator = _require_root()
    policy = pending_reprobe.resolve_pending_reprobe_policy(deps.thresholds)
    reprobe_at = now_iso()
    selection_limit = policy.per_run if policy.per_run > 0 else len(state.pending_existing)
    selection = pending_reprobe.select_stale_rows(
        state.pending_existing,
        limit=selection_limit if policy.enabled else 0,
        at=reprobe_at,
    )
    state.pending_reprobe = {
        "reprobed": 0,
        "approved": 0,
        "keptPending": 0,
        "skippedSettled": int(selection.settled_count),
        "skippedByReason": dict(selection.settled_by_reason),
        "settledUnusable": 0,
        "settledRepeatedFailure": 0,
        "waiting": int(selection.stale_count),
        "queuedForNextRun": int(selection.stale_count),
        "doneThisRun": 0,
        "estimatedRunsToClear": pending_reprobe.estimate_runs_to_clear(selection.stale_count, 0),
        "oldestWaitingAt": selection.oldest_evidence_at if selection.stale_count else "",
        "oldestAgeSeconds": selection.oldest_age_seconds if selection.stale_count else None,
        "deferredByTimeSlice": 0,
        "timeBudgetSeconds": float(policy.time_budget_s),
        "timeSliceElapsedMs": 0,
        "timeSliceExhausted": False,
    }
    # A root without the probe seam cannot probe; leave the counters at zero
    # instead of paying for a batch no caller asked for.
    if not callable(getattr(orchestrator, "async_probe_candidate", None)):
        return
    if not selection.rows:
        orchestrator.emit_log(
            "Pending re-probe: no stale row inside the time slice "
            f"(timeBudgetSeconds={policy.time_budget_s:.0f}, perRun={policy.per_run}, "
            f"stale={selection.stale_count}, settled={selection.settled_count} "
            f"{dict(selection.settled_by_reason)})."
        )
        return
    from .orchestrator_probe import _browser_fallback_controls, _run_probe_batch

    orchestrator.emit_log(
        "Pending re-probe: "
        f"stale={selection.stale_count}, selected={len(selection.rows)}, "
        f"settled={selection.settled_count} {dict(selection.settled_by_reason)}, "
        f"timeBudgetSeconds={policy.time_budget_s:.0f}, perRun={policy.per_run}."
    )
    probe_inputs = [pending_reprobe.probe_input(row) for row in selection.rows]
    try_playwright, playwright_semaphore = _browser_fallback_controls(state=state)
    slice_started = _monotonic()
    deadline = slice_started + max(0.0, policy.time_budget_s)
    chunk_size = max(1, int(probe_concurrency_defaults()["total"]))
    batch_timeout_s = _pending_probe_batch_timeout_s(deps.timeout_s, policy.time_budget_s)
    remaining_inputs = list(probe_inputs)
    attempted_inputs: list[dict[str, Any]] = []
    results: list[tuple[dict[str, Any], bool, int, str, int]] = []
    time_limited = policy.time_budget_s > 0
    slice_exhausted = False
    while remaining_inputs and not slice_exhausted:
        if time_limited and _monotonic() >= deadline:
            slice_exhausted = True
            break
        chunk = remaining_inputs[:chunk_size]
        batch_results = run_profiled(
            lambda chunk=chunk: asyncio.run(
                _run_probe_batch(
                    chunk,
                    deps=deps,
                    try_playwright=try_playwright,
                    playwright_semaphore=playwright_semaphore,
                    timeout_s=batch_timeout_s,
                )
            ),
            profile_name="discovery_probe_batch_pending_reprobe",
        )
        results.extend(batch_results)
        attempted_inputs.extend(chunk)
        remaining_inputs = remaining_inputs[len(chunk) :]
        if time_limited and remaining_inputs and _monotonic() >= deadline:
            slice_exhausted = True
            break
    state.pending_existing = pending_reprobe.merge_results(
        state.pending_existing,
        results,
        at=reprobe_at,
    )
    settled_now = [
        row for row in state.pending_existing if str(row.get("probeSettledAt") or "") == reprobe_at
    ]
    unusable_settled = sum(
        1 for row in settled_now if row.get("probeSettledReason") == "unusable_source"
    )
    repeated_settled = sum(
        1
        for row in settled_now
        if str(row.get("probeSettledReason") or "").startswith("repeated_failure")
    )
    probed_ids: set[str] = set()
    for probe_row in attempted_inputs:
        for value in (probe_row.get("id"), source_identity(dict(probe_row))):
            token = str(value or "").strip()
            if token:
                probed_ids.add(token)
    state.pending_reprobe_ids = probed_ids
    reprobed = len(results)
    waiting = max(0, int(selection.stale_count) - reprobed)
    waiting_rows = selection.rows[len(attempted_inputs) :]
    if waiting_rows:
        oldest_waiting_at = pending_reprobe.evidence_stamp(waiting_rows[0])
        oldest_waiting_age = pending_reprobe.waiting_age_seconds(waiting_rows[0], at=reprobe_at)
    else:
        oldest_waiting_at = selection.oldest_unselected_at
        oldest_waiting_age = selection.oldest_unselected_age_seconds
    state.pending_reprobe = {
        **dict(state.pending_reprobe),
        "reprobed": reprobed,
        "keptPending": reprobed,
        "settledUnusable": unusable_settled,
        "settledRepeatedFailure": repeated_settled,
        "waiting": waiting,
        "queuedForNextRun": waiting,
        "doneThisRun": reprobed,
        "estimatedRunsToClear": pending_reprobe.estimate_runs_to_clear(waiting, reprobed),
        "oldestWaitingAt": oldest_waiting_at if waiting else "",
        "oldestAgeSeconds": oldest_waiting_age if waiting else None,
        "deferredByTimeSlice": len(remaining_inputs),
        "timeBudgetSeconds": float(policy.time_budget_s),
        "timeSliceElapsedMs": max(0, int((_monotonic() - slice_started) * 1000)),
        "timeSliceExhausted": bool(slice_exhausted and remaining_inputs),
    }
    orchestrator.emit_log(
        f"Pending re-probe finished: reprobed={reprobed}, waiting={waiting}, "
        f"estimatedRunsToClear={state.pending_reprobe.get('estimatedRunsToClear')}, "
        f"settled={selection.settled_count}, settledUnusable={unusable_settled}, "
        f"settledRepeatedFailure={repeated_settled}."
    )


def _publish_pending_reprobe_counts(
    *,
    summary: dict[str, Any],
    state: DiscoveryRunState,
    final_state: dict[str, Any],
) -> None:
    """Fill the re-probe counters from the published registry state.

    ``approved`` is read back, so the report cannot claim an approval the registry
    did not take. A re-probed row that stayed pending is kept for review; nothing
    is removed or rejected by this pass.
    """
    counters = dict(summary.get("pendingReprobe") or state.pending_reprobe or {})
    if not counters:
        return
    active_ids = {
        token
        for row in final_state.get("active") or []
        for token in (str(row.get("id") or "").strip(), source_identity(dict(row)))
        if token
    }
    approved = len(state.pending_reprobe_ids & active_ids)
    counters["approved"] = approved
    counters["keptPending"] = max(0, int(counters.get("reprobed") or 0) - approved)
    summary["pendingReprobe"] = counters
    summary["leftover"] = _build_leftover_summary(summary)


def _leftover_runs(*, remaining: int, estimate: Any) -> int | None:
    if remaining <= 0:
        return 0
    if estimate is None:
        return None
    return max(1, int(estimate))


def _leftover_count(value: Any) -> int:
    if value is None:
        return 0
    return max(0, int(value))


def _leftover_runs_for(remaining: int, cleared: int) -> int | None:
    if remaining <= 0:
        return 0
    if cleared <= 0:
        return None
    return max(1, (remaining + cleared - 1) // cleared)


def _rounded_age(value: Any) -> float | None:
    if value is None:
        return None
    return round(max(0.0, float(value)), 1)


def _pending_probe_batch_timeout_s(total_timeout_s: Any, time_budget_s: float) -> int:
    """Keep one probe wave's batch deadline inside the pending re-probe slice."""
    base = max(1, int(total_timeout_s or 1))
    if time_budget_s <= 0:
        return base
    # A 40-row wave's batch deadline is two per-request budgets; half the slice
    # keeps that deadline at the slice boundary instead of the run timeout.
    return min(base, max(1, int(time_budget_s // 2)))


def _pattern_leftover_fields(
    summary: dict[str, Any], backlog_dict: dict[str, Any]
) -> tuple[int, int, int | None, str, float | None]:
    deferred_raw = backlog_dict.get("deferredByTimeSlice")
    waiting_raw = backlog_dict.get("waiting")
    if waiting_raw is None:
        waiting_raw = summary.get("patternProbeWaitingCount")
    remaining = max(
        _leftover_count(deferred_raw),
        _leftover_count(waiting_raw),
    )
    done_raw = backlog_dict.get("doneThisRun")
    if done_raw is None:
        done_raw = summary.get("patternProbeDoneCount")
    done = _leftover_count(done_raw)
    oldest_at = str(
        backlog_dict.get("oldestDeferredAt") or backlog_dict.get("oldestWaitingAt") or ""
    )
    oldest_age = backlog_dict.get("oldestDeferredAgeSeconds")
    if oldest_age is None:
        oldest_age = backlog_dict.get("oldestAgeSeconds")
    return (
        remaining,
        done,
        _leftover_runs_for(remaining, done),
        oldest_at,
        _rounded_age(oldest_age),
    )


def _build_leftover_summary(summary: dict[str, Any]) -> dict[str, Any]:
    """Aggregate the queues a limit leaves for later runs, with oldest age.

    Report-only diagnostic: remaining count, cleared this run, runs to clear and
    the oldest waiting age, plus the per-queue split. Never a registry field.
    """
    backlog = summary.get("patternProbeBacklog")
    backlog_dict = backlog if isinstance(backlog, dict) else {}
    (
        pattern_remaining,
        pattern_done,
        pattern_estimate,
        pattern_oldest_at,
        pattern_oldest_age,
    ) = _pattern_leftover_fields(summary, backlog_dict)

    reprobe = summary.get("pendingReprobe")
    reprobe_dict = reprobe if isinstance(reprobe, dict) else {}
    reprobe_remaining = _leftover_count(reprobe_dict.get("waiting"))
    reprobe_done_raw = reprobe_dict.get("doneThisRun")
    if reprobe_done_raw is None:
        reprobe_done_raw = reprobe_dict.get("reprobed")
    reprobe_done = _leftover_count(reprobe_done_raw)
    reprobe_estimate = reprobe_dict.get("estimatedRunsToClear")
    reprobe_oldest_at = str(reprobe_dict.get("oldestWaitingAt") or "")
    reprobe_oldest_age = _rounded_age(reprobe_dict.get("oldestAgeSeconds"))

    pattern_runs = _leftover_runs(remaining=pattern_remaining, estimate=pattern_estimate)
    reprobe_runs = _leftover_runs(remaining=reprobe_remaining, estimate=reprobe_estimate)
    remaining_total = pattern_remaining + reprobe_remaining
    queue_runs: list[int] = []
    missing_estimate = False
    for count, value in ((pattern_remaining, pattern_runs), (reprobe_remaining, reprobe_runs)):
        if count <= 0:
            continue
        if value is None:
            missing_estimate = True
            break
        queue_runs.append(int(value))
    if remaining_total <= 0:
        runs_total: int | None = 0
    elif missing_estimate:
        runs_total = None
    else:
        runs_total = max(queue_runs) if queue_runs else 0
    ages = [age for age in (pattern_oldest_age, reprobe_oldest_age) if age is not None]
    return {
        "remainingCount": remaining_total,
        "clearedThisRun": pattern_done + reprobe_done,
        "estimatedRunsToClear": runs_total,
        "oldestAgeSeconds": max(ages) if ages else None,
        "byQueue": {
            "patternProbe": {
                "remainingCount": pattern_remaining,
                "clearedThisRun": pattern_done,
                "estimatedRunsToClear": pattern_runs,
                "oldestWaitingAt": pattern_oldest_at,
                "oldestAgeSeconds": pattern_oldest_age,
            },
            "pendingReprobe": {
                "remainingCount": reprobe_remaining,
                "clearedThisRun": reprobe_done,
                "estimatedRunsToClear": reprobe_runs,
                "oldestWaitingAt": reprobe_oldest_at,
                "oldestAgeSeconds": reprobe_oldest_age,
            },
        },
    }


def _build_failure_counter(failures: list[dict[str, Any]]) -> Counter[str]:
    failure_counter: Counter[str] = Counter()
    ignored_drop_reasons = {
        "existing_id",
        "existing_domain",
        "run_id",
        "run_domain",
        "blocked_domain",
        "sheet_directory_stage_cap",
    }
    for row in failures:
        stage = str(row.get("stage") or "").strip().lower()
        drop_stage = str(row.get("dropStage") or "").strip().lower()
        drop_reason = str(row.get("dropReason") or "").strip().lower()
        if stage in {"dedupe_skipped", "suppressed_static"}:
            continue
        if drop_stage in {"dedupe_skipped", "suppressed_static"}:
            continue
        if drop_reason in ignored_drop_reasons:
            continue
        adapter = str(row.get("adapter") or "unknown")
        domain = str(row.get("domain") or "").strip()
        failure_counter[f"{adapter}:{domain}" if domain else adapter] += 1
    return failure_counter


def _sheet_directory_failure_reason(failures: list[dict[str, Any]]) -> str:
    for failure in failures:
        error = str(failure.get("error") or "").strip()
        if error:
            return error
    return ""


def _build_sheet_directory_summary(
    *,
    failures: list[dict[str, Any]],
    summary: dict[str, Any],
) -> dict[str, Any]:
    sheet_directory_failures = [
        failure
        for failure in failures
        if isinstance(failure, dict) and str(failure.get("adapter")) == "sheet_directory"
    ]
    return {
        "fetchFailed": any(
            str(failure.get("stage")) == "directory_index_fetch"
            for failure in sheet_directory_failures
        ),
        "parseFailed": any(
            str(failure.get("stage")) == "directory_parse" for failure in sheet_directory_failures
        ),
        "failureCount": len(sheet_directory_failures),
        "failureReason": _sheet_directory_failure_reason(sheet_directory_failures),
        "generatedCount": int(
            (summary.get("generatedCountByStage") or {}).get("sheet_directory", 0)
        ),
    }


def finalize_run(*, deps: DiscoveryRunDeps, state: DiscoveryRunState) -> dict[str, Any]:
    orchestrator = _require_root()
    review_timestamp = now_iso()
    queued_candidates, report_candidates, balancing_summary = _prepare_review_candidates(
        deps=deps,
        state=state,
        review_timestamp=review_timestamp,
    )
    _count_queued_stages(queued_candidates, state.queued_count_by_stage)
    queued_candidates, report_candidates = _append_staged_provider_candidates(
        orchestrator=orchestrator,
        state=state,
        queued_candidates=queued_candidates,
        report_candidates=report_candidates,
        review_timestamp=review_timestamp,
    )
    queued_candidates, registry_write_dedupe = _dedupe_new_registry_candidates(
        active_rows=state.active,
        pending_rows=state.pending_existing,
        queued_candidates=queued_candidates,
        report_candidates=report_candidates,
    )

    deferred_count = len([row for row in report_candidates if bool(row.get("deferred"))])
    probe_miss_count = len([row for row in state.failures if str(row.get("stage")) == "probe_miss"])
    orchestrator.emit_log(
        f"Probe phase finished: healthy={state.healthy}, queued={len(queued_candidates)}, "
        f"deferred={deferred_count}, probe_misses={probe_miss_count}."
    )
    state.write_progress_report(
        report_candidates,
        phase="finalizing",
        phase_label="Finalizing discovery report",
        deps=deps,
        root=orchestrator,
    )

    _reprobe_stale_pending_rows(deps=deps, state=state)
    queued_candidates = [mark_run_probe_evidence(row) for row in queued_candidates]
    pending_rows = [
        hide_repeated_zero_job_pending(
            _pending_registry_row(row, at=review_timestamp),
            at=review_timestamp,
        )
        for row in filter_tombstoned_rows(
            unique_sources([*queued_candidates, *state.pending_existing]),
            state.tombstones,
        )
    ]
    orchestrator.emit_log(
        "Writing discovery registry artifacts: "
        f"pending={len(pending_rows)}, candidates={len(report_candidates)}."
    )
    # Pending rows are staged through the registry authority below, not written
    # straight to the JSON file: under `sourceRegistry=sqlite` the file is only
    # an export, and a whole-file write would drop concurrent admin edits.
    orchestrator.save_json_atomic(
        source_registry_module.DISCOVERY_CANDIDATES_PATH, report_candidates
    )
    m5_strategic_backlog = build_m5_strategic_backlog(
        report_candidates=report_candidates,
        failures=state.failures,
        active_rows=state.active,
        source_state_rows=state.source_state_rows,
    )
    orchestrator.save_json_atomic(
        source_registry_module.M5_STRATEGIC_BACKLOG_PATH, m5_strategic_backlog
    )
    orchestrator.emit_log(
        "Discovery registry artifacts written: "
        f"pending={len(pending_rows)}, candidates={len(report_candidates)}."
    )
    candidate_review = build_candidate_review_payload(
        report_candidates,
        active_rows=state.active,
        pending_rows=state.pending_existing,
        at=review_timestamp,
    )

    summary = build_stage_summary(
        report_candidates,
        found_endpoint_count=state.found_endpoint_count,
        generated_count_by_stage=state.generated_count_by_stage,
        survived_dedupe_count_by_stage=state.survived_dedupe_count_by_stage,
        probed_count_by_stage=state.probed_count_by_stage,
        queued_count_by_stage=state.queued_count_by_stage,
        probed=state.probed,
        healthy=state.healthy,
        failures=state.failures,
        skipped_duplicate_count=state.skipped_duplicate_count,
        skipped_invalid=state.skipped_invalid,
        skipped_low_evidence_probe_count=state.skipped_low_evidence_probe_count,
        pattern_probe_budget_limit=state.pattern_probe_budget_limit,
        pattern_probe_budget_eligible_count=state.pattern_probe_budget_eligible_count,
        pattern_probe_budget_picked_count=state.pattern_probe_budget_picked_count,
        pattern_probe_time_budget_s=state.pattern_probe_time_budget_s,
        pattern_probe_done_count=state.pattern_probe_done_count,
        pattern_probe_waiting_count=state.pattern_probe_waiting_count,
        pattern_probe_oldest_waiting_at=state.pattern_probe_oldest_waiting_at,
        pattern_probe_deferred_oldest_at=state.pattern_probe_deferred_oldest_at,
        pattern_probe_deferred_count=state.pattern_probe_deferred_count,
        pattern_probe_slice_elapsed_ms=state.pattern_probe_slice_elapsed_ms,
        pattern_probe_slice_exhausted=state.pattern_probe_slice_exhausted,
        validation_skipped_count=state.validation_skipped_count,
        probe_failed_count=state.probe_failed_count,
        queue_filtered_count=state.queue_filtered_count,
        adapter_counter=state.adapter_counter,
        method_counter=state.method_counter,
        duplicate_reasons=state.duplicate_reasons,
        deferred_counts=dict(balancing_summary.get("deferredReasons") or {}),
        queued_by_adapter=dict(balancing_summary.get("queuedByAdapter") or {}),
        deferred_by_adapter=dict(balancing_summary.get("deferredByAdapter") or {}),
        healthy_but_deferred_by_adapter=dict(
            balancing_summary.get("healthyButDeferredByAdapter") or {}
        ),
        suppressed_static_count=state.suppressed_static_count,
        suppressed_static_by_reason=dict(state.suppressed_static_by_reason),
        suppressed_static_by_stage=dict(state.suppressed_static_by_stage),
        thresholds=deps.thresholds,
        phase="completed",
        phase_label="Discovery completed",
    )
    staged_pending_pool = pending_pool_counts(pending_rows)
    summary.update(staged_pending_pool)
    summary["gamedevmapAudit"] = dict(state.gamedevmap_audit_summary)
    summary["pendingReprobe"] = dict(state.pending_reprobe)
    summary["leftover"] = _build_leftover_summary(summary)
    summary["directoryAudits"] = dict(state.directory_audit_summaries)
    summary["registryWriteDedupeCount"] = int(registry_write_dedupe["duplicateCount"])
    summary["registryWriteDedupeByState"] = dict(registry_write_dedupe.get("byMatchedState") or {})
    # Rescued failures live on the adapter audits, not in this run's failure rows, so the
    # report totals them here: the failure count and the split read side by side.
    summary["failuresResolvedByBrowser"] = failures_resolved_by_browser_total(
        directory_audit_summaries=state.directory_audit_summaries,
        gamedevmap_audit_summary=state.gamedevmap_audit_summary,
    )
    if state.browser_queue_drain:
        summary["browserQueueDrain"] = dict(state.browser_queue_drain)
    if state.probe_failure_memory is not None:
        flush_stats = state.probe_failure_memory.flush()
        orchestrator.emit_log(
            "Probe failure memory: "
            f"quarantinedThisRun={state.probe_quarantine_started_count}, "
            f"storeEntries={flush_stats.get('entries', 0)}, "
            f"droppedOverQuota={flush_stats.get('droppedOverQuota', 0)}."
        )
    task_progress = build_discovery_task_progress(summary=summary, finished=True)

    failure_counter = _build_failure_counter(state.failures)

    suppression_summary = {
        "dedupeSkippedCount": int(state.skipped_duplicate_count),
        "dedupeSkippedByReason": dict(state.duplicate_reasons),
        "suppressedStaticCount": int(state.suppressed_static_count),
        "suppressedStaticByReason": dict(state.suppressed_static_by_reason),
        "suppressedStaticByStage": dict(state.suppressed_static_by_stage),
        "probeQuarantinedCount": int(state.probe_quarantined_count),
        "probeQuarantinedByClass": dict(state.probe_quarantined_by_class),
        "probeQuarantineStartedCount": int(state.probe_quarantine_started_count),
    }

    sheet_directory_summary = _build_sheet_directory_summary(
        failures=state.failures,
        summary=summary,
    )

    report = {
        "schemaVersion": SCHEMA_VERSION,
        "runId": deps.run_id,
        "mode": deps.mode,
        "startedAt": deps.started_at,
        "finishedAt": now_iso(),
        "summary": summary,
        "taskProgress": task_progress,
        "outputs": {
            "report": str(orchestrator._discovery_report_write_path()),
            "candidates": str(source_registry_module.DISCOVERY_CANDIDATES_PATH),
            "pending": str(source_registry_module.PENDING_PATH),
            "urlPatches": str(source_registry_module.URL_PATCH_MANIFEST_PATH),
        },
        "runtime": {
            **_build_discovery_runtime_payload(
                total_duration_ms=state.total_duration_ms(deps),
                stage_timings_ms=state.stage_timings_ms,
                adapter_runtime=state.adapter_runtime,
                preset=deps.preset_name,
                top_cap_bypassed=deps.top_cap_bypassed,
                sheet_static_probe_cap_bypassed=deps.sheet_static_probe_cap_bypassed,
            ),
            "lifecycle": {
                "owner": "discovery_report",
                "heartbeatAt": now_iso(),
            },
        },
        "failures": state.failures,
        "topFailures": [
            {"key": key, "count": count} for key, count in failure_counter.most_common(5)
        ],
        "suppressionSummary": suppression_summary,
        "registryWriteDedupe": registry_write_dedupe,
        "sheetDirectorySummary": sheet_directory_summary,
        "gamedevmapAuditSummary": dict(state.gamedevmap_audit_summary),
        "directoryAuditSummaries": dict(state.directory_audit_summaries),
        "candidateReview": candidate_review,
        "candidates": report_candidates,
    }
    runtime_payload = _as_dict(report.get("runtime"))
    runtime_payload["urlPatchStats"] = dict(state.url_patch_stats)
    runtime_payload["urlPatchRecoveredCount"] = int(state.recovered_count)
    auto_approve_enabled = bool(
        deps.effective_config.get("autoApproveHealthyPendingOnComplete", True)
    )
    runtime_payload["autoApproval"] = {
        **_as_dict(runtime_payload.get("autoApproval")),
        "enabled": auto_approve_enabled,
        "approvedCount": int(
            _as_dict(runtime_payload.get("autoApproval")).get("approvedCount") or 0
        ),
        "status": "running" if auto_approve_enabled else "completed",
    }
    runtime_payload["registryFinalization"] = {
        **_as_dict(runtime_payload.get("registryFinalization")),
        "status": "running",
        "pendingCount": len(pending_rows),
        "pendingParkedCount": int(staged_pending_pool["pendingParkedCount"]),
        "pendingReviewBacklogCount": int(staged_pending_pool["pendingReviewBacklogCount"]),
        "pendingParkedByReason": dict(staged_pending_pool["pendingParkedByReason"]),
        "pendingReviewBacklogByReason": dict(staged_pending_pool["pendingReviewBacklogByReason"]),
        "candidateCount": len(report_candidates),
        "activeCount": len(state.active),
        "rejectedCount": len(state.rejected),
        # The bridge can recover a crashed publish from this snapshot. It is
        # removed before the terminal report so a successful run never looks
        # like a failed publish.
        "pendingRows": pending_rows,
    }
    report["runtime"] = runtime_payload

    DiscoveryReportSchema.model_validate(report)
    final_report_path = orchestrator._discovery_report_write_path()
    orchestrator.save_json_atomic(final_report_path, report)
    runtime_payload["registryFinalization"].pop("pendingRows", None)

    published_state: dict[str, list[dict[str, Any]]] | None = None
    registry_authority = ""
    registry_publish_error = ""
    merge_audit: dict[str, int] = {}
    merge_conflicts: list[dict[str, Any]] = []
    active_merge_conflicts: list[dict[str, Any]] = []
    try:
        orchestrator.emit_log(
            "Applying discovery auto-approval."
            if auto_approve_enabled
            else "Staging discovery pending rows through the registry authority."
        )
        publish_kwargs: dict[str, Any] = {}
        if getattr(state, "registry_storage_signature", None) is not None:
            storage_state = getattr(state, "registry_storage_state", None)
            if not isinstance(storage_state, dict):
                storage_state = {
                    "active": [dict(row) for row in state.active if isinstance(row, dict)],
                    "pending": [
                        dict(row) for row in state.pending_existing if isinstance(row, dict)
                    ],
                    "rejected": [dict(row) for row in state.rejected if isinstance(row, dict)],
                }
            publish_kwargs["current_state"] = storage_state
            publish_kwargs["current_state_signature"] = state.registry_storage_signature
        published_state, auto_approved, registry_authority = (
            orchestrator.apply_discovery_approval_to_authority(
                active_path=source_registry_module.ACTIVE_PATH,
                pending_path=source_registry_module.PENDING_PATH,
                rejected_path=source_registry_module.REJECTED_PATH,
                pending_rows=pending_rows,
                report=report,
                auto_approve_enabled=auto_approve_enabled,
                tombstones=state.tombstones,
                approval_state_path=orchestrator.DEFAULT_APPROVAL_STATE_PATH,
                now_iso_fn=now_iso,
                merge_audit=merge_audit,
                merge_conflicts=merge_conflicts,
                active_merge_conflicts=active_merge_conflicts,
                **publish_kwargs,
            )
        )
        runtime_payload = _as_dict(report.get("runtime"))
        runtime_payload["autoApproval"] = {
            **_as_dict(runtime_payload.get("autoApproval")),
            "enabled": auto_approve_enabled,
            "approvedCount": int(auto_approved),
            "authorityMode": registry_authority,
            "status": "completed",
        }
        report["runtime"] = runtime_payload
        orchestrator.emit_log(
            "Discovery registry state published during discovery: "
            f"approved={auto_approved} authority={registry_authority}."
        )
    except (OSError, TypeError, ValueError, PydanticValidationError) as exc:
        registry_publish_error = str(exc)
        if auto_approve_enabled:
            runtime_payload = _as_dict(report.get("runtime"))
            runtime_payload["autoApproval"] = {
                **_as_dict(runtime_payload.get("autoApproval")),
                "enabled": True,
                "status": "failed",
                "error": str(exc),
            }
            report["runtime"] = runtime_payload
        orchestrator.emit_log(f"Discovery registry publication failed: {exc}")
    _publish_pending_reprobe_counts(
        summary=summary,
        state=state,
        final_state=published_state or {},
    )
    final_state = published_state or {
        "active": filter_tombstoned_rows(state.active, state.tombstones),
        "pending": pending_rows,
        "rejected": filter_tombstoned_rows(state.rejected, state.tombstones),
    }
    runtime_payload = _as_dict(report.get("runtime"))
    final_pending_pool = pending_pool_counts(final_state.get("pending") or [])
    summary.update(final_pending_pool)
    report["summary"] = summary
    # A failed authority publish leaves the run's pending rows out of the
    # registry; carry the exact rows so the bridge's terminal reconciliation
    # can restage them instead of losing the candidates.
    runtime_payload["registryFinalization"] = {
        **_as_dict(runtime_payload.get("registryFinalization")),
        "status": "failed" if registry_publish_error else "completed",
        "pendingCount": len(final_state.get("pending") or []),
        "pendingParkedCount": int(final_pending_pool["pendingParkedCount"]),
        "pendingReviewBacklogCount": int(final_pending_pool["pendingReviewBacklogCount"]),
        "pendingParkedByReason": dict(final_pending_pool["pendingParkedByReason"]),
        "pendingReviewBacklogByReason": dict(final_pending_pool["pendingReviewBacklogByReason"]),
        "candidateCount": len(report_candidates),
        "activeCount": len(final_state.get("active") or []),
        "rejectedCount": len(final_state.get("rejected") or []),
        **(dict(pendingMergeAudit=merge_audit) if merge_audit else {}),
        **({"pendingMergeConflicts": merge_conflicts} if merge_conflicts else {}),
        **({"activeMergeConflicts": active_merge_conflicts} if active_merge_conflicts else {}),
        **({"error": registry_publish_error} if registry_publish_error else {}),
        **({"pendingRows": pending_rows} if registry_publish_error else {}),
    }
    report["runtime"] = runtime_payload
    DiscoveryReportSchema.model_validate(report)
    orchestrator.save_json_atomic(final_report_path, report)
    orchestrator.emit_log(
        "Discovery registry finalization complete: "
        f"active={len(final_state.get('active') or [])}, "
        f"pending={len(final_state.get('pending') or [])}, "
        f"rejected={len(final_state.get('rejected') or [])}."
    )
    orchestrator.emit_log(f"Discovery report written to {final_report_path}.")
    return report
