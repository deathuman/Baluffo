"""Source execution stage for `src.jobs.pipeline`.

The stage owns the run configuration and exposes the loop entrypoint. Browser fallback
helpers live in the source loop, report classification in the source result leaf, and
zero-extract bucketing in `common.taxonomy`.

AI boundary owns: source execution stage config and loop entrypoint for jobs pipeline runs.
AI boundary implement in: this file for source stage wiring only; source loop, progress, and result assembly stay in focused leaves.
AI boundary search before contracts: pipeline source leaves and source execution tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused source execution tests.
"""

from __future__ import annotations

from dataclasses import dataclass

from src.jobs.common import config as common_config

from . import pipeline_source_loop as pipeline_source_loop_mod


@dataclass(frozen=True)
class SourceExecutionStageConfig:
    max_workers: int
    timeout_s: int
    retries: int
    backoff_s: float
    static_detail_concurrency: int
    google_sheets_redirect_concurrency: int
    started_at: str
    show_progress: bool
    force_refresh_all: bool
    browser_fallback_cooldown_minutes: int
    browser_fallback_max_workers: int = common_config.DEFAULT_BROWSER_FALLBACK_MAX_WORKERS


run_source_execution_stage = pipeline_source_loop_mod.run_source_execution_stage

__all__ = ["SourceExecutionStageConfig", "run_source_execution_stage"]
