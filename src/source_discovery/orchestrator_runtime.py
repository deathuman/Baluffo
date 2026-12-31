"""Source discovery orchestrator runtime helpers.

AI boundary owns: runtime setup, run context, and shared orchestration dependencies.
AI boundary implement in: this file for orchestration runtime plumbing; candidate generation and probes stay in sibling leaves.
AI boundary search before contracts: orchestrator entrypoints, config, runtime metrics, and discovery flow tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused source discovery runtime tests.
"""

from __future__ import annotations

import time
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from src import source_registry as source_registry_module

from .core import init_stage_counter
from .runtime_metrics import DISCOVERY_TIMING_STAGE_KEYS
from .url_patches import summarize_url_patch_runtime


def require_root(root: Any | None) -> Any:
    if root is None:
        raise RuntimeError("source discovery orchestrator root is not bound")
    return root


@dataclass(frozen=True)
class DiscoveryRunDeps:
    timeout_s: int
    top_n: int
    preset_name: str
    mode: str
    include_web_search: bool
    effective_config: dict[str, Any]
    thresholds: dict[str, Any]
    run_id: str
    started_at: str
    run_started_mono: float
    fetcher: Any
    top_cap_bypassed: bool
    sheet_static_probe_cap_bypassed: bool
    queue_domain_cap: int
    queue_adapter_caps: dict[str, int]
    url_patch_manifest_path: Path
    url_patch_manifest_enabled: bool


@dataclass
class DiscoveryRunState:
    stage_timings_ms: dict[str, int] = field(
        default_factory=lambda: {key: 0 for key in DISCOVERY_TIMING_STAGE_KEYS}
    )
    adapter_runtime: dict[str, dict[str, int | str]] = field(default_factory=dict)
    web_failures: list[dict[str, Any]] = field(default_factory=list)
    streams: list[tuple[str, list[dict[str, Any]]]] = field(default_factory=list)
    generated_count_by_stage: dict[str, int] = field(default_factory=init_stage_counter)
    survived_dedupe_count_by_stage: dict[str, int] = field(default_factory=init_stage_counter)
    probed_count_by_stage: dict[str, int] = field(default_factory=init_stage_counter)
    queued_count_by_stage: dict[str, int] = field(default_factory=init_stage_counter)
    duplicate_reasons: Counter[str] = field(default_factory=Counter)
    dedupe_drop_rows: list[dict[str, Any]] = field(default_factory=list)
    found_endpoint_count: int = 0
    skipped_duplicate_count: int = 0
    filtered: list[dict[str, Any]] = field(default_factory=list)
    queueable_candidates: list[dict[str, Any]] = field(default_factory=list)
    failures: list[dict[str, Any]] = field(default_factory=list)
    healthy: int = 0
    probed: int = 0
    adapter_counter: Counter[str] = field(default_factory=Counter)
    method_counter: Counter[str] = field(default_factory=Counter)
    skipped_invalid: int = 0
    skipped_low_evidence_probe_count: int = 0
    pattern_probe_budget_limit: int = 0
    pattern_probe_budget_eligible_count: int = 0
    pattern_probe_budget_picked_count: int = 0
    pattern_probe_time_budget_s: float = 0.0
    pattern_probe_attempt_count_cap: int = 0
    pattern_probe_order: list[str] = field(default_factory=list)
    pattern_probe_attempted_rows: list[dict[str, Any]] = field(default_factory=list)
    pattern_probe_done_count: int = 0
    pattern_probe_waiting_count: int = 0
    pattern_probe_oldest_waiting_at: str = ""
    pattern_probe_deferred_oldest_at: str = ""
    pattern_probe_deferred_count: int = 0
    pattern_probe_slice_elapsed_ms: int = 0
    pattern_probe_slice_exhausted: bool = False
    suppressed_static_count: int = 0
    suppressed_static_by_reason: Counter[str] = field(default_factory=Counter)
    suppressed_static_by_stage: Counter[str] = field(default_factory=Counter)
    validation_skipped_count: int = 0
    queue_filtered_count: int = 0
    probe_failed_count: int = 0
    url_patches: dict[str, Any] = field(default_factory=dict)
    url_patch_stats: dict[str, int] = field(
        default_factory=lambda: summarize_url_patch_runtime(
            loaded=0,
            added=0,
            updated=0,
            reprobed=0,
        )
    )
    patch_added: int = 0
    patch_updated: int = 0
    recovered_count: int = 0
    active: list[dict[str, Any]] = field(default_factory=list)
    pending_existing: list[dict[str, Any]] = field(default_factory=list)
    rejected: list[dict[str, Any]] = field(default_factory=list)
    tombstones: Any = field(default_factory=list)
    registry_storage_signature: Any | None = None
    registry_storage_state: Any | None = None
    prior_review_candidates_by_id: dict[str, dict[str, Any]] = field(default_factory=dict)
    ranking_registry_rows: list[dict[str, Any]] = field(default_factory=list)
    source_state_rows: dict[str, dict[str, Any]] = field(default_factory=dict)
    probe_inputs: list[dict[str, Any]] = field(default_factory=list)
    prevalidated_probe_inputs: list[dict[str, Any]] = field(default_factory=list)
    failed_probe_records: list[dict[str, Any]] = field(default_factory=list)
    probe_failure_memory: Any = field(default=None)
    probe_quarantine_index: dict[str, dict[str, Any]] = field(default_factory=dict)
    probe_quarantined_count: int = 0
    probe_quarantine_started_count: int = 0
    probe_quarantined_by_class: Counter[str] = field(default_factory=Counter)
    gamedevmap_audit_summary: dict[str, Any] = field(default_factory=dict)
    browser_queue_drain: dict[str, Any] = field(default_factory=dict)
    pending_reprobe: dict[str, Any] = field(default_factory=dict)
    pending_reprobe_ids: set[str] = field(default_factory=set)
    directory_audit_summaries: dict[str, dict[str, Any]] = field(default_factory=dict)
    subtask_progress_last_written_mono: float = 0.0
    subtask_progress_last_phase: str = ""
    last_task_progress: dict[str, Any] = field(default_factory=dict)

    def total_duration_ms(self, deps: DiscoveryRunDeps) -> int:
        import time

        return max(0, int((time.perf_counter() - deps.run_started_mono) * 1000))

    def write_progress_report(
        self,
        current_candidates: list[dict[str, Any]],
        *,
        phase: str,
        phase_label: str,
        deps: DiscoveryRunDeps,
        root: Any,
    ) -> None:
        report_write_path = root._discovery_report_write_path()
        written = root.write_discovery_progress_report(
            current_candidates=current_candidates,
            phase=phase,
            phase_label=phase_label,
            total_duration_ms=self.total_duration_ms(deps),
            stage_timings_ms=self.stage_timings_ms,
            adapter_runtime=self.adapter_runtime,
            preset_name=deps.preset_name,
            top_cap_bypassed=deps.top_cap_bypassed,
            sheet_static_probe_cap_bypassed=deps.sheet_static_probe_cap_bypassed,
            url_patch_stats=dict(self.url_patch_stats),
            found_endpoint_count=self.found_endpoint_count,
            generated_count_by_stage=self.generated_count_by_stage,
            survived_dedupe_count_by_stage=self.survived_dedupe_count_by_stage,
            probed_count_by_stage=self.probed_count_by_stage,
            queued_count_by_stage=self.queued_count_by_stage,
            probed=self.probed,
            healthy=self.healthy,
            failures=self.failures,
            skipped_duplicate_count=self.skipped_duplicate_count,
            skipped_invalid=self.skipped_invalid,
            skipped_low_evidence_probe_count=self.skipped_low_evidence_probe_count,
            pattern_probe_budget_limit=self.pattern_probe_budget_limit,
            pattern_probe_budget_eligible_count=self.pattern_probe_budget_eligible_count,
            pattern_probe_budget_picked_count=self.pattern_probe_budget_picked_count,
            pattern_probe_time_budget_s=self.pattern_probe_time_budget_s,
            pattern_probe_done_count=self.pattern_probe_done_count,
            pattern_probe_waiting_count=self.pattern_probe_waiting_count,
            pattern_probe_oldest_waiting_at=self.pattern_probe_oldest_waiting_at,
            pattern_probe_deferred_oldest_at=self.pattern_probe_deferred_oldest_at,
            pattern_probe_deferred_count=self.pattern_probe_deferred_count,
            pattern_probe_slice_elapsed_ms=self.pattern_probe_slice_elapsed_ms,
            pattern_probe_slice_exhausted=self.pattern_probe_slice_exhausted,
            validation_skipped_count=self.validation_skipped_count,
            probe_failed_count=self.probe_failed_count,
            queue_filtered_count=self.queue_filtered_count,
            adapter_counter=self.adapter_counter,
            method_counter=self.method_counter,
            duplicate_reasons=self.duplicate_reasons,
            suppressed_static_count=self.suppressed_static_count,
            suppressed_static_by_reason=dict(self.suppressed_static_by_reason),
            suppressed_static_by_stage=dict(self.suppressed_static_by_stage),
            thresholds=deps.thresholds,
            run_id=deps.run_id,
            mode=deps.mode,
            started_at=deps.started_at,
            report_write_path=report_write_path,
            outputs={
                "report": str(report_write_path),
                "candidates": str(source_registry_module.DISCOVERY_CANDIDATES_PATH),
                "pending": str(source_registry_module.PENDING_PATH),
                "urlPatches": str(source_registry_module.URL_PATCH_MANIFEST_PATH),
            },
            save_json_atomic_fn=root.save_json_atomic,
            previous_progress=self.last_task_progress,
        )
        self.last_task_progress = written

    def write_subtask_progress_report(
        self,
        *,
        phase: str,
        phase_label: str,
        progress: dict[str, Any],
        deps: DiscoveryRunDeps,
        root: Any,
        force: bool = False,
    ) -> None:
        phase_token = str(
            progress.get("phaseKey") or progress.get("activeAuditPhase") or ""
        ).strip()
        now_mono = time.perf_counter()
        if (
            not force
            and phase_token == self.subtask_progress_last_phase
            and now_mono - self.subtask_progress_last_written_mono < 1.0
        ):
            return
        self.subtask_progress_last_phase = phase_token
        self.subtask_progress_last_written_mono = now_mono
        written = root.update_discovery_subtask_progress_report(
            report_write_path=root._discovery_report_write_path(),
            run_id=deps.run_id,
            phase=phase,
            phase_label=phase_label,
            subtask_progress=progress,
            load_json_object_fn=source_registry_module.load_json_object,
            save_json_atomic_fn=root.save_json_atomic,
        )
        if written is not None:
            self.last_task_progress = written
