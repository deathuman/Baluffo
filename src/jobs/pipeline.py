"""Package-owned pipeline entrypoints.

AI boundary owns: jobs pipeline package entrypoints over setup, execution, finalization, and CLI flow.
AI boundary implement in: this file for package-level pipeline coordination; stage behavior belongs in pipeline_* leaves.
AI boundary search before contracts: jobs_fetcher facade, bridge task launch callers, fetcher runtime contracts, and pipeline tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused pipeline/fetcher tests.
"""

from __future__ import annotations

import argparse
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any, cast

from src.jobs import registry as jobs_registry
from src.jobs.adapters import community as community_adapter
from src.jobs.adapters import default_source_loaders as adapters_default_source_loaders
from src.jobs.common import config as common_config
from src.jobs.interfaces import SourceLoader
from src.jobs.transport import build_redirect_resolver as transport_build_redirect_resolver
from src.jobs.transport import default_fetch_text

from . import pipeline_cli as pipeline_cli_pkg
from . import pipeline_execution_flow as pipeline_execution_flow_mod
from . import pipeline_finalize as pipeline_finalize_pkg
from . import pipeline_row_segments as pipeline_row_segments_mod
from . import pipeline_run_setup as pipeline_run_setup_mod
from . import pipeline_timing as pipeline_timing_mod
from .common import social as common_social

DEFAULT_OUTPUT_DIR = common_config.DEFAULT_OUTPUT_DIR
DEFAULT_TIMEOUT_S = common_config.DEFAULT_TIMEOUT_S
DEFAULT_RETRIES = common_config.DEFAULT_RETRIES
DEFAULT_BACKOFF_S = common_config.DEFAULT_BACKOFF_S
DEFAULT_FETCH_STRATEGY = common_config.DEFAULT_FETCH_STRATEGY
DEFAULT_FETCH_MAX_WORKERS = common_config.DEFAULT_FETCH_MAX_WORKERS
DEFAULT_FETCH_MAX_PER_DOMAIN = common_config.DEFAULT_FETCH_MAX_PER_DOMAIN
DEFAULT_ADAPTER_HTTP_CONCURRENCY = common_config.DEFAULT_ADAPTER_HTTP_CONCURRENCY
DEFAULT_GOOGLE_SHEETS_REDIRECT_CONCURRENCY = (
    community_adapter.DEFAULT_GOOGLE_SHEETS_REDIRECT_CONCURRENCY
)
DEFAULT_STATIC_DETAIL_CONCURRENCY = common_config.DEFAULT_STATIC_DETAIL_CONCURRENCY
DEFAULT_HOT_SOURCE_CADENCE_MINUTES = common_config.DEFAULT_HOT_SOURCE_CADENCE_MINUTES
DEFAULT_COLD_SOURCE_CADENCE_MINUTES = common_config.DEFAULT_COLD_SOURCE_CADENCE_MINUTES
DEFAULT_SOURCE_TTL_MINUTES = common_config.DEFAULT_SOURCE_TTL_MINUTES
DEFAULT_CIRCUIT_BREAKER_FAILURES = common_config.DEFAULT_CIRCUIT_BREAKER_FAILURES
DEFAULT_CIRCUIT_BREAKER_ZERO_KEPT = common_config.DEFAULT_CIRCUIT_BREAKER_ZERO_KEPT
DEFAULT_CIRCUIT_BREAKER_COOLDOWN_MINUTES = common_config.DEFAULT_CIRCUIT_BREAKER_COOLDOWN_MINUTES
DEFAULT_SOCIAL_CONFIG_PATH = common_config.DEFAULT_SOCIAL_CONFIG_PATH
DEFAULT_SOCIAL_LOOKBACK_MINUTES = common_config.DEFAULT_SOCIAL_LOOKBACK_MINUTES

load_social_config = common_social.load_social_config


build_redirect_resolver = transport_build_redirect_resolver


def default_source_loaders(
    *,
    social_enabled: bool = False,
    social_config: dict[str, Any] | None = None,
) -> list[tuple[str, SourceLoader]]:
    facade = sys.modules.get("src.jobs_fetcher")
    facade_loader = getattr(facade, "default_source_loaders", None) if facade is not None else None
    if callable(facade_loader) and facade_loader is not default_source_loaders:
        typed_facade_loader = cast(
            Callable[..., list[tuple[str, SourceLoader]]],
            facade_loader,
        )
        try:
            return typed_facade_loader(
                social_enabled=social_enabled,
                social_config=social_config,
            )
        except TypeError:
            return typed_facade_loader()
    try:
        return adapters_default_source_loaders(
            social_enabled=social_enabled,
            social_config=social_config,
        )
    except TypeError:
        return adapters_default_source_loaders()


def _resolve_default[T](value: T | None, fallback: T) -> T:
    """Resolve a late-bound default without treating falsy values as missing."""
    return fallback if value is None else value


def run_pipeline(
    *,
    output_dir: Path,
    run_id: str = "",
    started_at_override: str = "",
    timeout_s: int | None = None,
    retries: int | None = None,
    backoff_s: float | None = None,
    preserve_previous_on_empty: bool = True,
    fetch_text=default_fetch_text,
    source_loaders: list[tuple[str, SourceLoader]] | None = None,
    seed_from_existing_output: bool = False,
    source_ttl_minutes: int = 0,
    max_workers: int = 1,
    max_per_domain: int = 2,
    fetch_strategy: str | None = None,
    adapter_http_concurrency: int | None = None,
    google_sheets_redirect_concurrency: int | None = None,
    respect_source_cadence: bool = False,
    hot_source_cadence_minutes: int | None = None,
    cold_source_cadence_minutes: int | None = None,
    circuit_breaker_failures: int | None = None,
    circuit_breaker_cooldown_minutes: int | None = None,
    browser_fallback_cooldown_minutes: int | None = None,
    browser_fallback_max_workers: int | None = None,
    circuit_breaker_zero_kept: int | None = None,
    ignore_circuit_breaker: bool = False,
    social_enabled: bool = False,
    social_config_path: Path | None = None,
    social_lookback_minutes: int | None = None,
    static_detail_concurrency: int | None = None,
    show_progress: bool = True,
    selection_exclusions: list[dict[str, Any]] | None = None,
    force_refresh_all: bool = False,
    include_linked_static_validation: bool = False,
    include_pending_provider_migration: bool = False,
) -> dict[str, Any]:
    timeout_s = _resolve_default(timeout_s, common_config.DEFAULT_TIMEOUT_S)
    retries = _resolve_default(retries, common_config.DEFAULT_RETRIES)
    backoff_s = _resolve_default(backoff_s, common_config.DEFAULT_BACKOFF_S)
    fetch_strategy = _resolve_default(fetch_strategy, common_config.DEFAULT_FETCH_STRATEGY)
    adapter_http_concurrency = _resolve_default(
        adapter_http_concurrency, common_config.DEFAULT_ADAPTER_HTTP_CONCURRENCY
    )
    google_sheets_redirect_concurrency = _resolve_default(
        google_sheets_redirect_concurrency,
        community_adapter.DEFAULT_GOOGLE_SHEETS_REDIRECT_CONCURRENCY,
    )
    hot_source_cadence_minutes = _resolve_default(
        hot_source_cadence_minutes, common_config.DEFAULT_HOT_SOURCE_CADENCE_MINUTES
    )
    cold_source_cadence_minutes = _resolve_default(
        cold_source_cadence_minutes, common_config.DEFAULT_COLD_SOURCE_CADENCE_MINUTES
    )
    circuit_breaker_failures = _resolve_default(
        circuit_breaker_failures, common_config.DEFAULT_CIRCUIT_BREAKER_FAILURES
    )
    circuit_breaker_cooldown_minutes = _resolve_default(
        circuit_breaker_cooldown_minutes, common_config.DEFAULT_CIRCUIT_BREAKER_COOLDOWN_MINUTES
    )
    browser_fallback_cooldown_minutes = _resolve_default(
        browser_fallback_cooldown_minutes,
        common_config.DEFAULT_BROWSER_FALLBACK_COOLDOWN_MINUTES,
    )
    browser_fallback_max_workers = _resolve_default(
        browser_fallback_max_workers, common_config.DEFAULT_BROWSER_FALLBACK_MAX_WORKERS
    )
    circuit_breaker_zero_kept = _resolve_default(
        circuit_breaker_zero_kept, common_config.DEFAULT_CIRCUIT_BREAKER_ZERO_KEPT
    )
    social_lookback_minutes = _resolve_default(
        social_lookback_minutes, common_config.DEFAULT_SOCIAL_LOOKBACK_MINUTES
    )
    static_detail_concurrency = _resolve_default(
        static_detail_concurrency, common_config.DEFAULT_STATIC_DETAIL_CONCURRENCY
    )
    run_started_mono = time.perf_counter()
    phase_clock = pipeline_timing_mod.PipelinePhaseClock(
        run_started_mono, pipeline_timing_mod.process_cpu_seconds()
    )
    setup: pipeline_run_setup_mod.PipelineRunSetup | None = None
    # Stays empty when the run fails before hydration; the failure report uses
    # it only for the candidate count.
    canonical_rows_for_finalize: list[Any] = []
    startup_retirement_sink: dict[str, Any] = {}
    finalization_started = False
    output_dir_path = Path(output_dir)

    def refresh_runtime_registry(
        rows: list[dict[str, Any]] | None = None,
    ) -> list[dict[str, Any]]:
        if rows is None:
            return jobs_registry.load_runtime_studio_source_registry(
                output_dir_path / "source-registry-active.json"
            )
        return jobs_registry.replace_studio_source_registry([dict(row) for row in rows])

    previous_studio_source_registry: list[dict[str, Any]] | None = None
    previous_include_pending = jobs_registry.set_include_pending_provider_migration(
        include_pending_provider_migration
    )
    try:
        previous_studio_source_registry = jobs_registry.activate_runtime_studio_source_registry(
            output_dir_path / "source-registry-active.json"
        )
        setup = pipeline_run_setup_mod.prepare_pipeline_run(
            output_dir=output_dir_path,
            run_id=run_id,
            started_at_override=started_at_override,
            timeout_s=timeout_s,
            retries=retries,
            backoff_s=backoff_s,
            fetch_text=fetch_text,
            source_loaders=source_loaders,
            seed_from_existing_output=seed_from_existing_output,
            source_ttl_minutes=source_ttl_minutes,
            max_workers=max_workers,
            max_per_domain=max_per_domain,
            fetch_strategy=fetch_strategy,
            adapter_http_concurrency=adapter_http_concurrency,
            google_sheets_redirect_concurrency=google_sheets_redirect_concurrency,
            respect_source_cadence=respect_source_cadence,
            hot_source_cadence_minutes=hot_source_cadence_minutes,
            cold_source_cadence_minutes=cold_source_cadence_minutes,
            circuit_breaker_failures=circuit_breaker_failures,
            circuit_breaker_cooldown_minutes=circuit_breaker_cooldown_minutes,
            browser_fallback_cooldown_minutes=browser_fallback_cooldown_minutes,
            browser_fallback_max_workers=browser_fallback_max_workers,
            ignore_circuit_breaker=ignore_circuit_breaker,
            social_enabled=social_enabled,
            social_config_path=social_config_path,
            social_lookback_minutes=social_lookback_minutes,
            static_detail_concurrency=static_detail_concurrency,
            show_progress=show_progress,
            selection_exclusions=selection_exclusions,
            force_refresh_all=force_refresh_all,
            include_linked_static_validation=include_linked_static_validation,
            include_pending_provider_migration=include_pending_provider_migration,
            default_source_loaders=default_source_loaders,
            build_redirect_resolver_fn=build_redirect_resolver,
            refresh_runtime_registry=refresh_runtime_registry,
            startup_retirement_sink=startup_retirement_sink,
        )
        phase_clock.close("setup")
        setup.progress_phase["key"] = "executing_sources"
        setup.progress_phase["label"] = "Executing sources"
        pipeline_execution_flow_mod.execute_pipeline_sources(setup)
        phase_clock.close("executing_sources")
        setup.progress_phase["key"] = "merging_results"
        setup.progress_phase["label"] = "Merging results"
        # Name each handoff step: this stretch writes no progress, so a stall here
        # used to leave the log ending on the last source of the fetch phase.
        print("[jobs_fetcher] INFO phase_enter merging_results", flush=True)
        setup.write_progress_report(force=True)
        setup.stop_progress_reporter()
        phase_clock.close("merging_results")
        phase_clock.publish(setup.runtime_payload)
        hydrate_started = time.perf_counter()
        # ponytail: both row segments are rehydrated INSIDE pipeline_row_segments,
        # keeping them out of run_pipeline's frame entirely — no caller-side pin
        # means finalize's dead-ref trim actually frees the objects.
        canonical_rows_for_finalize = pipeline_row_segments_mod.hydrate_row_segments(setup)
        seeded_count = int(getattr(setup, "seeded_row_count", 0) or 0)
        print(
            f"[jobs_fetcher] INFO hydrated rows={len(canonical_rows_for_finalize)} "
            f"seeded={seeded_count} "
            f"fetched={max(0, len(canonical_rows_for_finalize) - seeded_count)} "
            f"elapsedMs={int((time.perf_counter() - hydrate_started) * 1000)}",
            flush=True,
        )
        finalization_started = True
        return cast(
            dict[str, Any],
            pipeline_finalize_pkg.finalize_pipeline_run(
                paths=setup.paths,
                source_reports=setup.source_reports,
                canonical_rows=canonical_rows_for_finalize,
                observed_rows=canonical_rows_for_finalize[setup.seeded_row_count :],
                using_default_loaders=setup.using_default_loaders,
                selected_loaders=setup.selected_loaders,
                effective_seed_from_existing_output=setup.effective_seed_from_existing_output,
                preserve_previous_on_empty=preserve_previous_on_empty,
                source_state_rows=setup.source_state_rows,
                lifecycle_rows=setup.lifecycle_rows,
                runtime_payload=setup.runtime_payload,
                redirect_resolver=setup.redirect_resolver,
                task_runtime=setup.task_runtime,
                progress_phase=setup.progress_phase,
                write_progress_report=setup.write_progress_report,
                write_task_state=setup.write_task_state,
                started_at=setup.started_at,
                run_started_mono=run_started_mono,
                run_id=run_id,
                circuit_breaker_failures=circuit_breaker_failures,
                circuit_breaker_cooldown_minutes=circuit_breaker_cooldown_minutes,
                circuit_breaker_zero_kept=circuit_breaker_zero_kept,
                static_suppression_policy=setup.runtime_payload.get("staticSuppressionPolicy"),
                lifecycle_state_fingerprint=setup.lifecycle_state_fingerprint,
                preserved_run_identity=setup.previous_run_identity,
                startup_retirement=getattr(setup, "startup_retirement", None),
                **pipeline_execution_flow_mod.provider_probe_finalize_kwargs(setup),
            ),
        )
    except Exception as exc:
        # Any failure, not just finalize, leaves a terminal report; otherwise the
        # bridge invents `owner_inactive_without_terminal_report` and the fetch
        # reads as orphaned. Setup failures build a minimal runtime from the
        # output directory inside the helper.
        pipeline_finalize_pkg.write_pipeline_failure_report(
            setup=setup,
            output_dir=output_dir_path,
            canonical_rows=canonical_rows_for_finalize,
            run_id=run_id,
            error=exc,
            finalization_started=finalization_started,
            started_at=started_at_override,
            startup_retirement=startup_retirement_sink.get("startupRetirement"),
        )
        raise
    finally:
        jobs_registry.restore_studio_source_registry(previous_studio_source_registry)
        jobs_registry.set_include_pending_provider_migration(previous_include_pending)
        if setup is not None:
            setup.stop_progress_reporter()
            pipeline_execution_flow_mod.close_pipeline_runtime_resources(setup)
            # The fetched-rows sidecar is ephemeral and hydration owns deleting it: it
            # goes only after a verified read. A failed hydration keeps it as evidence,
            # and the next run's writer truncates it.


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Fetch and merge game jobs into unified output feeds."
    )
    parser.add_argument(
        "--output-dir", default=str(DEFAULT_OUTPUT_DIR), help="Directory to write output files."
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=DEFAULT_TIMEOUT_S,
        help="Per-source request timeout in seconds.",
    )
    parser.add_argument(
        "--retries", type=int, default=DEFAULT_RETRIES, help="Retry count per request."
    )
    parser.add_argument(
        "--backoff", type=float, default=DEFAULT_BACKOFF_S, help="Base retry backoff in seconds."
    )
    parser.add_argument(
        "--no-preserve-previous-on-empty",
        action="store_true",
        help="Do not preserve previous output if current run yields no jobs.",
    )
    parser.add_argument("--quiet", action="store_true", help="Suppress per-source progress logs.")
    parser.add_argument(
        "--skip-successful-sources",
        action="store_true",
        help="Skip sources that were previously successful with non-zero kept jobs in the last report.",
    )
    parser.add_argument(
        "--only-sources",
        default="",
        help=(
            "Comma-separated source loader names to run (for targeted/incremental fetches). "
            "One provider board can be targeted as <adapter>:<host>/<tenant> instead, e.g. "
            "greenhouse:job-boards.eu.greenhouse.io/kambi."
        ),
    )
    parser.add_argument(
        "--only-sources-file",
        default="",
        help=(
            "Path to a newline-delimited source loader list. Used instead of "
            "--only-sources when the list is too long for the Windows command line."
        ),
    )
    parser.add_argument(
        "--no-seed-existing-output",
        action="store_true",
        help="Do not carry existing jobs into a targeted --only-sources run.",
    )
    parser.add_argument(
        "--max-workers",
        type=int,
        default=DEFAULT_FETCH_MAX_WORKERS,
        help="Max concurrent source workers. Use >1 to run source loaders in parallel.",
    )
    parser.add_argument(
        "--max-per-domain",
        type=int,
        default=DEFAULT_FETCH_MAX_PER_DOMAIN,
        help="Max concurrent in-flight requests allowed per domain across workers.",
    )
    parser.add_argument(
        "--fetch-strategy",
        choices=("auto", "http", "browser"),
        default=DEFAULT_FETCH_STRATEGY,
        help="Fetch transport strategy. 'http' prefers async httpx, 'auto' falls back safely, 'browser' keeps HTTP mode in this runtime.",
    )
    parser.add_argument(
        "--adapter-http-concurrency",
        type=int,
        default=DEFAULT_ADAPTER_HTTP_CONCURRENCY,
        help="Connection pool size used by async HTTP fetch transport.",
    )
    parser.add_argument(
        "--google-sheets-redirect-concurrency",
        type=int,
        default=DEFAULT_GOOGLE_SHEETS_REDIRECT_CONCURRENCY,
        help="Max concurrent redirect resolutions for supported Google Sheets redirect links.",
    )
    parser.add_argument(
        "--static-detail-concurrency",
        type=int,
        default=DEFAULT_STATIC_DETAIL_CONCURRENCY,
        help="Max concurrent static detail-page fetches per source before per-domain limiting is applied.",
    )
    parser.add_argument(
        "--source-ttl-minutes",
        type=int,
        # Read through the config module at parser-build time so the shared
        # constant stays the one source of truth (and is patchable in tests).
        default=common_config.DEFAULT_SOURCE_TTL_MINUTES,
        help="Freshness window for --skip-successful-sources. Recently successful sources are skipped until TTL expires.",
    )
    parser.add_argument(
        "--respect-source-cadence",
        action="store_true",
        help="Apply source-level hot/cold cadence skipping using source state history.",
    )
    parser.add_argument(
        "--force-refresh-all",
        action="store_true",
        help="Bypass incremental freshness skips and source revalidation so all sources run fully.",
    )
    parser.add_argument(
        "--include-linked-static-validation",
        action="store_true",
        help=(
            "Validation-only: include ready linked static sources that are otherwise filtered "
            "by redundant-static rules so dynamic suppression evidence can be observed."
        ),
    )
    parser.add_argument(
        "--include-pending-provider-migration",
        action="store_true",
        help=(
            "Validation-only: include pending provider migration rows in provider fetch loaders."
        ),
    )
    parser.add_argument(
        "--hot-source-cadence-minutes",
        type=int,
        default=common_config.DEFAULT_HOT_SOURCE_CADENCE_MINUTES,
        help="Cadence for recently changed sources when --respect-source-cadence is enabled.",
    )
    parser.add_argument(
        "--cold-source-cadence-minutes",
        type=int,
        default=common_config.DEFAULT_COLD_SOURCE_CADENCE_MINUTES,
        help="Cadence for stable sources when --respect-source-cadence is enabled.",
    )
    parser.add_argument(
        "--circuit-breaker-failures",
        type=int,
        default=common_config.DEFAULT_CIRCUIT_BREAKER_FAILURES,
        help="Consecutive failures required before a source is temporarily quarantined.",
    )
    parser.add_argument(
        "--circuit-breaker-cooldown-minutes",
        type=int,
        default=common_config.DEFAULT_CIRCUIT_BREAKER_COOLDOWN_MINUTES,
        help="Minutes to quarantine a source after it trips the circuit breaker.",
    )
    parser.add_argument(
        "--browser-fallback-cooldown-minutes",
        type=int,
        default=common_config.DEFAULT_BROWSER_FALLBACK_COOLDOWN_MINUTES,
        help="Minutes to disable browser fallback after an environment-level Playwright failure.",
    )
    parser.add_argument(
        "--browser-fallback-max-workers",
        type=int,
        default=common_config.DEFAULT_BROWSER_FALLBACK_MAX_WORKERS,
        help="Optional max concurrent browser fallback workers; defaults to --max-workers when omitted.",
    )
    parser.add_argument(
        "--circuit-breaker-zero-kept",
        type=int,
        default=common_config.DEFAULT_CIRCUIT_BREAKER_ZERO_KEPT,
        help="Consecutive zero-kept runs required before a source is temporarily quarantined.",
    )
    parser.add_argument(
        "--ignore-circuit-breaker",
        action="store_true",
        help="Force execution of sources even if currently quarantined.",
    )
    parser.add_argument(
        "--social-enabled",
        action="store_true",
        help="Enable social sources (Reddit, X, Mastodon) in the fetch run.",
    )
    parser.add_argument(
        "--social-config-path",
        default=str(DEFAULT_SOCIAL_CONFIG_PATH),
        help="Path to social source config JSON file.",
    )
    parser.add_argument(
        "--social-lookback-minutes",
        type=int,
        default=DEFAULT_SOCIAL_LOOKBACK_MINUTES,
        help="Lookback window for social source polling.",
    )
    return parser.parse_args()


def main() -> int:
    return pipeline_cli_pkg.run_cli(
        parse_args(),
        run_pipeline=run_pipeline,
        default_source_loaders=default_source_loaders,
    )


if __name__ == "__main__":
    sys.exit(main())
