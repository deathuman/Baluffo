"""Source discovery probe orchestration helpers.

AI boundary owns: probe-stage coordination, queued candidate probing, and probe result aggregation.
AI boundary implement in: this file for probe orchestration; adapter-specific probe parsing stays in probe/probe_runtime.
AI boundary search before contracts: orchestrator runtime, probe helpers, and discovery probe tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused discovery probe tests.
"""

from __future__ import annotations

import asyncio
import time
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from src import source_registry as source_registry_module
from src.jobs.browser_fallback import BrowserFallbackCircuitBreaker
from src.shared.profile_utils import run_profiled
from src.shared.utils import now_iso
from src.source_registry import source_identity

from . import pattern_probe_budget as pattern_probe_budget_module
from .config import PATTERN_PROBE_TIME_SLICE_S
from .core import (
    classify_probe_failure_stage,
    compute_candidate_rank,
    compute_candidate_score,
    normalize_candidate,
    probe_concurrency_defaults,
    should_queue_candidate,
)
from .io_runtime import endpoint_url
from .orchestrator_runtime import DiscoveryRunDeps, DiscoveryRunState
from .probe_failure_memory import record_zero_jobs
from .probe_runtime import run_bounded_probe_batch_async
from .runtime_metrics import adjust_adapter_runtime as _adjust_adapter_runtime
from .runtime_metrics import increment_adapter_runtime as _increment_adapter_runtime
from .runtime_metrics import record_stage_timing as _record_stage_timing
from .scoring import unique_string_list
from .url_patches import (
    apply_url_patches_to_candidate,
    merge_url_patches,
    should_attempt_patch_recovery,
)

root: Any | None = None
PatchRecoveryCandidate = tuple[dict[str, Any], dict[str, Any], dict[str, Any]]


def _require_root() -> Any:
    if root is None:
        raise RuntimeError("source discovery orchestrator root is not bound")
    return root


def _queue_healthy_candidate(
    candidate: dict[str, Any],
    jobs_found: int,
    *,
    state: DiscoveryRunState,
    adjust_runtime: bool = False,
) -> None:
    score, reasons = compute_candidate_score(candidate, jobs_found)
    probed_at = str(candidate.get("lastProbedAt") or now_iso())
    normalized = normalize_candidate(candidate, score, reasons, jobs_found, probed_at=probed_at)
    prior_candidate = state.prior_review_candidates_by_id.get(source_identity(normalized))
    rank_score, rank_reasons, promotion_lane = compute_candidate_rank(
        normalized,
        existing_rows=state.ranking_registry_rows,
        prior_candidate=prior_candidate,
        ranked_at=normalized.get("lastProbedAt") or now_iso(),
    )
    normalized["rankScore"] = int(rank_score)
    normalized["rankReasons"] = unique_string_list(rank_reasons)
    normalized["promotionLane"] = str(promotion_lane or "manual_review")
    state.queueable_candidates.append(normalized)
    state.healthy += 1
    if adjust_runtime:
        _adjust_adapter_runtime(
            state.adapter_runtime, normalized.get("adapter"), healthy=1, queued=1
        )
    else:
        _increment_adapter_runtime(
            state.adapter_runtime, normalized.get("adapter"), healthy=1, queued=1
        )
    state.adapter_counter[str(normalized.get("adapter") or "unknown")] += 1
    state.method_counter[str(normalized.get("discoveryMethod") or "unknown")] += 1


def _queue_prevalidated_candidates(*, state: DiscoveryRunState) -> None:
    for raw in state.prevalidated_probe_inputs:
        stage = str(raw.get("discoveryStage") or "provider_pattern")
        jobs_found = max(0, int(raw.get("jobsFound") or raw.get("sampleCount") or 0))
        state.probed += 1
        state.probed_count_by_stage[stage] = state.probed_count_by_stage.get(stage, 0) + 1
        _increment_adapter_runtime(state.adapter_runtime, raw.get("adapter"), probed=1)
        _queue_healthy_candidate(raw, jobs_found, state=state)


async def _run_probe_batch(
    rows: list[dict[str, Any]],
    *,
    deps: DiscoveryRunDeps,
    try_playwright: Any,
    playwright_semaphore: asyncio.Semaphore | None,
    timeout_s: int | None = None,
) -> list[tuple[dict[str, Any], bool, int, str, int]]:
    orchestrator = _require_root()
    return await run_bounded_probe_batch_async(
        rows,
        timeout_s=deps.timeout_s if timeout_s is None else timeout_s,
        fetcher=deps.fetcher,
        async_probe=orchestrator.async_probe_candidate,
        default_fetcher=orchestrator.fetch_text,
        probe_kwargs={
            "try_playwright": try_playwright,
            "playwright_semaphore": playwright_semaphore,
        },
    )


def _browser_fallback_controls(*, state: DiscoveryRunState) -> tuple[Any, asyncio.Semaphore | None]:
    try_playwright = None
    try:
        from src.bridge.source_check_http import try_fetch_with_playwright as _try_pw

        browser_fallback_guard = BrowserFallbackCircuitBreaker.from_state(
            state.source_state_rows, cooldown_minutes=30
        )
        try_playwright = browser_fallback_guard.wrap(_try_pw)
    except (ImportError, TypeError, ValueError):
        try_playwright = None
    return try_playwright, asyncio.Semaphore(5) if try_playwright else None


def _probe_failure_row(raw: dict[str, Any], error: str) -> dict[str, Any]:
    probe_stage = classify_probe_failure_stage(error)
    return {
        "name": raw.get("name"),
        "adapter": raw.get("adapter"),
        "domain": (urlparse(endpoint_url(raw)).netloc or "").lower(),
        "error": error,
        "stage": probe_stage,
        "dropStage": "probe_failed",
        "dropReason": probe_stage,
    }


def _queue_threshold_failure_row(
    raw: dict[str, Any], *, jobs_found: int, after_url_patch: bool = False
) -> dict[str, Any]:
    evidence_score = int(raw.get("evidenceScore") or 0)
    prefix = (
        "candidate passed probe after url patch but evidence "
        if after_url_patch
        else "candidate passed probe but evidence "
    )
    return {
        "name": raw.get("name"),
        "adapter": raw.get("adapter"),
        "domain": (urlparse(endpoint_url(raw)).netloc or "").lower(),
        "error": f"{prefix}{evidence_score} is below queue threshold",
        "stage": "queue_filtered",
        "dropStage": "queue_filtered",
        "dropReason": "queue_threshold",
    }


def _record_probe_accounting(
    raw: dict[str, Any], *, probe_duration_ms: int, state: DiscoveryRunState
) -> str:
    stage = str(raw.get("discoveryStage") or "provider_pattern")
    state.probed += 1
    state.probed_count_by_stage[stage] = state.probed_count_by_stage.get(stage, 0) + 1
    _increment_adapter_runtime(
        state.adapter_runtime,
        raw.get("adapter"),
        duration_ms=probe_duration_ms,
        probed=1,
    )
    return stage


def _record_failed_probe(raw: dict[str, Any], error: str, *, state: DiscoveryRunState) -> None:
    state.probe_failed_count += 1
    _increment_adapter_runtime(state.adapter_runtime, raw.get("adapter"), failures=1)
    failure_row = _probe_failure_row(raw, error)
    state.failures.append(failure_row)
    state.failed_probe_records.append({"candidate": dict(raw), "failure": failure_row})
    memory = state.probe_failure_memory
    if memory is None:
        return
    record = memory.record_failure(identity=source_identity(raw), error=error, at=now_iso())
    if record is not None:
        state.probe_quarantine_started_count += 1


def _record_queue_filtered_probe(
    raw: dict[str, Any], *, jobs_found: int, state: DiscoveryRunState
) -> None:
    state.queue_filtered_count += 1
    state.failures.append(_queue_threshold_failure_row(raw, jobs_found=jobs_found))


def _emit_probe_progress(
    *, orchestrator: Any, deps: DiscoveryRunDeps, state: DiscoveryRunState, completed: int
) -> None:
    probe_miss_count = len([row for row in state.failures if str(row.get("stage")) == "probe_miss"])
    orchestrator.emit_log(
        f"Progress: completed={completed}/{len(state.probe_inputs)}, probed={state.probed}, queued={len(state.queueable_candidates)}, "
        f"probe_misses={probe_miss_count}, skipped_low_evidence={state.skipped_low_evidence_probe_count}."
    )
    state.write_progress_report(
        state.queueable_candidates,
        phase="probing_candidates",
        phase_label=f"Probing {len(state.filtered)} candidate(s)",
        deps=deps,
        root=orchestrator,
    )


def _record_probe_result(
    raw: dict[str, Any],
    *,
    ok: bool,
    jobs_found: int,
    error: str,
    probe_duration_ms: int,
    deps: DiscoveryRunDeps,
    state: DiscoveryRunState,
) -> None:
    _record_probe_accounting(raw, probe_duration_ms=probe_duration_ms, state=state)
    if not ok:
        _record_failed_probe(raw, error, state=state)
        return
    memory = state.probe_failure_memory
    identity = source_identity(raw)
    if jobs_found <= 0:
        # A repeated zero-yield probe is recorded so the time-boxed quarantine can
        # retire it. Clearing here instead would make the count unreachable: such a
        # board is admitted to the queue on evidence score, then refused by
        # auto-approval for having no jobs, and so holds its slot indefinitely.
        record = record_zero_jobs(memory, identity, at=now_iso())
        if record is not None:
            state.probe_quarantine_started_count += 1
    elif memory is not None:
        memory.clear_identity(identity)
    if not should_queue_candidate(raw, jobs_found, deps.thresholds):
        _record_queue_filtered_probe(raw, jobs_found=jobs_found, state=state)
        return
    _queue_healthy_candidate(raw, jobs_found, state=state)


def _monotonic() -> float:
    """Clock seam for the pattern probe time slice (patched in tests)."""
    return time.monotonic()


def _run_probe_rows(
    rows: list[dict[str, Any]],
    *,
    deps: DiscoveryRunDeps,
    try_playwright: Any,
    playwright_semaphore: asyncio.Semaphore | None,
    profile_name: str,
) -> list[tuple[dict[str, Any], bool, int, str, int]]:
    return run_profiled(
        lambda: asyncio.run(
            _run_probe_batch(
                rows,
                deps=deps,
                try_playwright=try_playwright,
                playwright_semaphore=playwright_semaphore,
            )
        ),
        profile_name=profile_name,
    )


def _record_probe_results(
    results: list[tuple[dict[str, Any], bool, int, str, int]],
    *,
    orchestrator: Any,
    deps: DiscoveryRunDeps,
    state: DiscoveryRunState,
    completed_before: int = 0,
) -> int:
    completed = completed_before
    for raw, ok, jobs_found, error, probe_duration_ms in results:
        _record_probe_result(
            raw,
            ok=ok,
            jobs_found=jobs_found,
            error=error,
            probe_duration_ms=probe_duration_ms,
            deps=deps,
            state=state,
        )
        completed += 1
        if completed % 10 == 0:
            _emit_probe_progress(
                orchestrator=orchestrator,
                deps=deps,
                state=state,
                completed=completed,
            )
    return completed


def _pattern_slice_chunk_limit(count_cap: int, attempted_count: int) -> int:
    chunk_size = max(1, int(probe_concurrency_defaults()["total"]))
    if count_cap:
        chunk_size = min(chunk_size, count_cap - attempted_count)
    return max(0, chunk_size)


def _record_pattern_probe_attempts(state: DiscoveryRunState) -> None:
    if not state.pattern_probe_done_count:
        return
    path = pattern_probe_budget_module.state_path(Path(source_registry_module.ACTIVE_PATH).parent)
    try:
        pattern_probe_budget_module.record_attempts(
            path, state.pattern_probe_attempted_rows, at=now_iso()
        )
    except OSError as exc:
        _require_root().emit_log(f"Pattern probe slice attempt log write failed: {exc}")


def _run_pattern_probe_slice(
    *,
    orchestrator: Any,
    deps: DiscoveryRunDeps,
    state: DiscoveryRunState,
    pattern_rows: list[dict[str, Any]],
    completed: int,
    try_playwright: Any,
    playwright_semaphore: asyncio.Semaphore | None,
) -> None:
    order_rank = {identity: index for index, identity in enumerate(state.pattern_probe_order)}
    pattern_rows.sort(key=lambda row: order_rank.get(source_identity(row), len(order_rank)))
    slice_started = _monotonic()
    time_budget_s = max(
        0.0,
        float(state.pattern_probe_time_budget_s or PATTERN_PROBE_TIME_SLICE_S or 0.0),
    )
    count_cap = max(0, int(state.pattern_probe_attempt_count_cap or 0))
    attempted_rows: list[dict[str, Any]] = []
    remaining_rows = list(pattern_rows)
    time_limited = time_budget_s > 0
    slice_exhausted = False
    while remaining_rows and not slice_exhausted:
        chunk_limit = _pattern_slice_chunk_limit(count_cap, len(attempted_rows))
        if chunk_limit <= 0:
            break
        if time_limited and (_monotonic() - slice_started) >= time_budget_s:
            slice_exhausted = True
            break
        chunk = remaining_rows[:chunk_limit]
        results = _run_probe_rows(
            chunk,
            deps=deps,
            try_playwright=try_playwright,
            playwright_semaphore=playwright_semaphore,
            profile_name="discovery_probe_batch_pattern_slice",
        )
        completed = _record_probe_results(
            results,
            orchestrator=orchestrator,
            deps=deps,
            state=state,
            completed_before=completed,
        )
        attempted_rows.extend(chunk)
        remaining_rows = remaining_rows[len(chunk) :]
        if time_limited and remaining_rows and (_monotonic() - slice_started) >= time_budget_s:
            slice_exhausted = True
    state.pattern_probe_attempted_rows = attempted_rows
    state.pattern_probe_done_count = len(attempted_rows)
    state.pattern_probe_deferred_count = len(remaining_rows)
    state.pattern_probe_slice_elapsed_ms = max(0, int((_monotonic() - slice_started) * 1000))
    state.pattern_probe_slice_exhausted = bool(slice_exhausted and remaining_rows)
    state.pattern_probe_budget_picked_count = len(attempted_rows)
    _record_pattern_probe_attempts(state)
    path = pattern_probe_budget_module.state_path(Path(source_registry_module.ACTIVE_PATH).parent)
    attempts_after = pattern_probe_budget_module.load_attempts(path)
    state.pattern_probe_waiting_count = pattern_probe_budget_module.unattempted_count(
        pattern_rows, attempts_after
    )
    state.pattern_probe_oldest_waiting_at = pattern_probe_budget_module.oldest_waiting_at(
        pattern_rows,
        attempts=attempts_after,
        prior_by_id=state.prior_review_candidates_by_id,
    )
    state.pattern_probe_deferred_oldest_at = pattern_probe_budget_module.oldest_deferred_at(
        remaining_rows,
        attempts=attempts_after,
        prior_by_id=state.prior_review_candidates_by_id,
    )
    if remaining_rows:
        orchestrator.emit_log(
            "Pattern probe time slice kept "
            f"{len(remaining_rows)} row(s) queued for the next run "
            f"(done={len(attempted_rows)}, budget={time_budget_s:.0f}s, "
            f"elapsedMs={state.pattern_probe_slice_elapsed_ms})."
        )


def _run_initial_probe_pass(
    *,
    orchestrator: Any,
    deps: DiscoveryRunDeps,
    state: DiscoveryRunState,
    try_playwright: Any,
    playwright_semaphore: asyncio.Semaphore | None,
) -> None:
    non_pattern_rows = [
        row
        for row in state.probe_inputs
        if str(row.get("discoveryStage") or "provider_pattern") != "provider_pattern"
    ]
    pattern_rows = [
        row
        for row in state.probe_inputs
        if str(row.get("discoveryStage") or "provider_pattern") == "provider_pattern"
    ]
    completed = 0
    if non_pattern_rows:
        results = _run_probe_rows(
            non_pattern_rows,
            deps=deps,
            try_playwright=try_playwright,
            playwright_semaphore=playwright_semaphore,
            profile_name="discovery_probe_batch_initial",
        )
        completed = _record_probe_results(
            results,
            orchestrator=orchestrator,
            deps=deps,
            state=state,
            completed_before=completed,
        )
    if not pattern_rows:
        state.pattern_probe_waiting_count = 0
        state.pattern_probe_oldest_waiting_at = ""
        state.pattern_probe_deferred_oldest_at = ""
        return
    _run_pattern_probe_slice(
        orchestrator=orchestrator,
        deps=deps,
        state=state,
        pattern_rows=pattern_rows,
        completed=completed,
        try_playwright=try_playwright,
        playwright_semaphore=playwright_semaphore,
    )


def _write_patch_recovery_progress(
    *, orchestrator: Any, deps: DiscoveryRunDeps, state: DiscoveryRunState
) -> None:
    state.write_progress_report(
        state.queueable_candidates,
        phase="resolving_url_patches",
        phase_label="Refreshing URL patches",
        deps=deps,
        root=orchestrator,
    )


def _patch_recovery_for_record(
    record: dict[str, Any], *, orchestrator: Any, deps: DiscoveryRunDeps
) -> tuple[str, str, PatchRecoveryCandidate | None]:
    candidate = dict(record.get("candidate") or {})
    failure_value = record.get("failure")
    failure_row = failure_value if isinstance(failure_value, dict) else {}
    error_text = str(failure_row.get("error") or "")
    if not should_attempt_patch_recovery(error_text):
        return "", "", None
    original_url = str(endpoint_url(candidate) or candidate.get("careersUrl") or "").strip()
    if not original_url:
        return "", "", None
    patched_url = str(
        orchestrator.resolve_patch_target(
            candidate=candidate,
            error_text=error_text,
            timeout_s=deps.timeout_s,
        )
        or ""
    ).strip()
    if not patched_url:
        return "", "", None
    patched_candidate, changed = apply_url_patches_to_candidate(
        candidate, {original_url: patched_url}
    )
    recovery = (candidate, patched_candidate, failure_row) if changed else None
    return original_url, patched_url, recovery


def _plan_patch_recovery(
    *, orchestrator: Any, deps: DiscoveryRunDeps, state: DiscoveryRunState
) -> tuple[dict[str, str], list[PatchRecoveryCandidate]]:
    new_patches: dict[str, str] = {}
    reprobe_candidates: list[PatchRecoveryCandidate] = []
    for record in state.failed_probe_records:
        original_url, patched_url, recovery = _patch_recovery_for_record(
            record,
            orchestrator=orchestrator,
            deps=deps,
        )
        if original_url and patched_url:
            new_patches[original_url] = patched_url
        if recovery is not None:
            reprobe_candidates.append(recovery)
    return new_patches, reprobe_candidates


def _persist_patch_recovery(
    *,
    orchestrator: Any,
    deps: DiscoveryRunDeps,
    state: DiscoveryRunState,
    new_patches: dict[str, str],
    reprobe_count: int,
) -> None:
    if not new_patches:
        return
    state.url_patches, state.patch_added, state.patch_updated = merge_url_patches(
        state.url_patches,
        new_patches,
    )
    if deps.url_patch_manifest_enabled:
        orchestrator.save_url_patch_manifest(
            state.url_patches,
            path=deps.url_patch_manifest_path,
            added=state.patch_added,
            updated=state.patch_updated,
            reprobed=reprobe_count,
        )
    state.url_patch_stats["added"] = state.patch_added
    state.url_patch_stats["updated"] = state.patch_updated


def _reprobe_patch_candidates(
    *,
    deps: DiscoveryRunDeps,
    try_playwright: Any,
    playwright_semaphore: asyncio.Semaphore | None,
    reprobe_candidates: list[PatchRecoveryCandidate],
) -> list[tuple[dict[str, Any], bool, int, str, int]]:
    return run_profiled(
        lambda: asyncio.run(
            _run_probe_batch(
                [patched for _original, patched, _failure in reprobe_candidates],
                deps=deps,
                try_playwright=try_playwright,
                playwright_semaphore=playwright_semaphore,
            )
        ),
        profile_name="discovery_probe_batch_patch_recovery",
    )


def _failure_by_patched_identity(
    reprobe_candidates: list[PatchRecoveryCandidate],
) -> dict[str, tuple[dict[str, Any], dict[str, Any]]]:
    return {
        str(source_identity(patched_candidate)): (original_candidate, failure_row)
        for original_candidate, patched_candidate, failure_row in reprobe_candidates
    }


def _recover_successful_patch(
    patched_candidate: dict[str, Any],
    *,
    jobs_found: int,
    original_failure: dict[str, Any],
    deps: DiscoveryRunDeps,
    state: DiscoveryRunState,
) -> None:
    if original_failure in state.failures:
        state.failures.remove(original_failure)
    state.probe_failed_count = max(0, state.probe_failed_count - 1)
    _adjust_adapter_runtime(state.adapter_runtime, patched_candidate.get("adapter"), failures=-1)
    state.recovered_count += 1
    if not should_queue_candidate(patched_candidate, jobs_found, deps.thresholds):
        state.queue_filtered_count += 1
        state.failures.append(
            _queue_threshold_failure_row(
                patched_candidate,
                jobs_found=jobs_found,
                after_url_patch=True,
            )
        )
        return
    _queue_healthy_candidate(patched_candidate, jobs_found, state=state, adjust_runtime=True)


def _record_failed_patch_reprobe(
    patched_candidate: dict[str, Any],
    *,
    original_failure: dict[str, Any],
    reprobe_error: str,
) -> None:
    original_failure["error"] = reprobe_error
    original_failure["domain"] = (urlparse(endpoint_url(patched_candidate)).netloc or "").lower()
    original_failure["urlPatchRetried"] = True


def _apply_patch_reprobe_results(
    *,
    deps: DiscoveryRunDeps,
    state: DiscoveryRunState,
    reprobe_candidates: list[PatchRecoveryCandidate],
    reprobe_results: list[tuple[dict[str, Any], bool, int, str, int]],
) -> None:
    failure_by_identity = _failure_by_patched_identity(reprobe_candidates)
    for patched_candidate, ok, jobs_found, reprobe_error, _probe_duration_ms in reprobe_results:
        _original_candidate, original_failure = failure_by_identity.get(
            str(source_identity(patched_candidate)),
            ({}, None),
        )
        if not isinstance(original_failure, dict):
            continue
        if ok:
            _recover_successful_patch(
                patched_candidate,
                jobs_found=jobs_found,
                original_failure=original_failure,
                deps=deps,
                state=state,
            )
        else:
            _record_failed_patch_reprobe(
                patched_candidate,
                original_failure=original_failure,
                reprobe_error=reprobe_error,
            )


def _run_patch_recovery(
    *,
    orchestrator: Any,
    deps: DiscoveryRunDeps,
    state: DiscoveryRunState,
    try_playwright: Any,
    playwright_semaphore: asyncio.Semaphore | None,
) -> None:
    if not state.failed_probe_records:
        return
    _write_patch_recovery_progress(orchestrator=orchestrator, deps=deps, state=state)
    new_patches, reprobe_candidates = _plan_patch_recovery(
        orchestrator=orchestrator,
        deps=deps,
        state=state,
    )
    _persist_patch_recovery(
        orchestrator=orchestrator,
        deps=deps,
        state=state,
        new_patches=new_patches,
        reprobe_count=len(reprobe_candidates),
    )
    if not reprobe_candidates:
        return
    reprobe_results = _reprobe_patch_candidates(
        deps=deps,
        try_playwright=try_playwright,
        playwright_semaphore=playwright_semaphore,
        reprobe_candidates=reprobe_candidates,
    )
    state.url_patch_stats["reprobed"] = len(reprobe_results)
    _apply_patch_reprobe_results(
        deps=deps,
        state=state,
        reprobe_candidates=reprobe_candidates,
        reprobe_results=reprobe_results,
    )


def probe_and_recover(*, deps: DiscoveryRunDeps, state: DiscoveryRunState) -> None:
    orchestrator = _require_root()
    try_playwright, playwright_semaphore = _browser_fallback_controls(state=state)
    probe_stage_started = time.perf_counter()
    _queue_prevalidated_candidates(state=state)
    _run_initial_probe_pass(
        orchestrator=orchestrator,
        deps=deps,
        state=state,
        try_playwright=try_playwright,
        playwright_semaphore=playwright_semaphore,
    )
    _record_stage_timing(state.stage_timings_ms, "probe", probe_stage_started)
    _run_patch_recovery(
        orchestrator=orchestrator,
        deps=deps,
        state=state,
        try_playwright=try_playwright,
        playwright_semaphore=playwright_semaphore,
    )
