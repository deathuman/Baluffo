"""Pipeline runtime setup helpers for the package-owned pipeline entrypoint.

AI boundary owns: jobs pipeline setup, runtime dependency assembly, source selection, and output path preparation.
AI boundary implement in: this file for pipeline setup; execution loop and finalization stay in pipeline sibling modules.
AI boundary search before contracts: pipeline entrypoints, source execution, pipeline runtime writers, and pipeline setup tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused jobs pipeline tests.
"""

from __future__ import annotations

import inspect
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from src.contracts import SCHEMA_VERSION
from src.jobs.adapters import static_sources as static_sources_mod
from src.jobs.canonicalize import (
    canonicalize_job,
    reset_location_quality_audit,
    reset_sector_quality_audit,
)
from src.jobs.common import config as common_config
from src.jobs.common import social as common_social
from src.jobs.common import sources as common_sources
from src.jobs.common.config import SOURCE_DIAGNOSTICS
from src.jobs.common.contracts_fetch_report import normalize_fetch_report_payload
from src.jobs.common.contracts_registry_repair_review import (
    read_registry_repair_review_artifact,
)
from src.jobs.common.contracts_runtime import normalize_runtime_payload
from src.jobs.common.contracts_source_policy_review_state import (
    read_source_policy_review_state_artifact,
)
from src.jobs.common.contracts_static_suppression_policy import (
    read_prior_static_suppression_evidence,
)
from src.jobs.common.contracts_task_state import normalize_task_state_payload
from src.jobs.common.smartrecruiters_identity import is_smartrecruiters_evidence_entry
from src.jobs.fetch_failure_retirement import (
    build_fetch_failure_retirement_summary,
    retire_stuck_static_sources,
)
from src.jobs.interfaces import SourceLoader
from src.jobs.models import CanonicalJob
from src.jobs.page_gating import registry_asset_page_audit
from src.jobs.pipeline_bootstrap import (
    PipelinePaths,
    build_pipeline_paths,
    ensure_review_state_files,
)
from src.jobs.pipeline_loader_selection import (
    apply_dynamic_redundant_static_exclusions,
    apply_incremental_cache_exclusions,
    apply_source_cadence_exclusions,
    build_excluded_source_report,
    build_pipeline_runtime_payload,
    select_pipeline_loaders,
    sort_selected_loaders,
)
from src.jobs.pipeline_runtime_summary import PipelineTaskRuntime
from src.jobs.pipeline_runtime_writers import (
    FetchPrepProgressWriter,
    initialize_task_runtime,
    make_fetch_text_limited,
    make_progress_report_dispatcher,
    make_task_state_writer,
)
from src.jobs.pipeline_runtime_writers import (
    write_progress_report as write_pipeline_progress_report,
)
from src.jobs.pipeline_source_loop import resolve_fetch_browser_fallback_helper
from src.jobs.pipeline_stage_source_execution import SourceExecutionStageConfig
from src.jobs.preserved_run_identity import read_preserved_run_identity
from src.jobs.registry import STUDIO_SOURCE_REGISTRY
from src.jobs.registry_hygiene import registry_hygiene_audit
from src.jobs.state_incremental import (
    get_incremental_cache_decision,
    should_skip_source_by_cadence,
)
from src.jobs.state_lifecycle import lifecycle_state_fingerprint
from src.jobs.state_source_state import (
    apply_circuit_breaker_exclusions,
    read_source_state,
)
from src.jobs.text_utils import clean_text, distinct_source_count
from src.jobs.transport import (
    async_fetch_text_httpx,
    default_fetch_text,
    resolve_fetch_text_impl,
)
from src.jobs.transport import (
    build_redirect_resolver as transport_build_redirect_resolver,
)
from src.jobs_fetcher_registry import SOURCE_REPORT_META
from src.pipeline_io import (
    IncrementalFetchedRowsWriter,
    open_pipeline_rows_sidecar,
    write_hot_text_if_changed,
)
from src.shared.json_io import read_json
from src.shared.utils import env_flag, now_iso
from src.source_registry_data import known_twin_career_urls


@dataclass
class PipelineRunSetup:
    paths: PipelinePaths
    started_at: str
    source_reports: list[dict[str, Any]]
    canonical_rows: list[CanonicalJob]
    selected_loaders: list[tuple[str, SourceLoader]]
    using_default_loaders: bool
    source_state_rows: dict[str, dict[str, Any]]
    lifecycle_rows: dict[str, dict[str, Any]] | None
    lifecycle_state_fingerprint: tuple[int, int] | None
    runtime_payload: dict[str, Any]
    async_fetcher: Any
    redirect_resolver: Any
    static_listing_async_fetch: Callable[[Any, Any, str, int], Any] | None
    task_runtime: PipelineTaskRuntime
    write_task_state: Callable[..., None]
    fetch_text_limited: Callable[[str, int], str]
    fetch_text_static_limited: Callable[[str, int], str]
    progress_phase: dict[str, str]
    write_progress_report: Callable[..., None]
    stop_progress_reporter: Callable[[], None]
    stage_config: SourceExecutionStageConfig
    effective_seed_from_existing_output: bool
    seeded_row_count: int
    fetched_rows_writer: Any | None = None
    previous_run_identity: dict[str, str] | None = None
    startup_retirement: dict[str, Any] | None = None
    fetch_text_impl: Callable[[str, int], str] | None = None


from dataclasses import replace as _dc_replace


def canonicalize_existing_output_row(
    row: dict[str, Any],
    *,
    source: str,
    fetched_at: str,
    apply_non_job_gate: bool = True,
) -> CanonicalJob | None:
    normalized = canonicalize_job(
        row,
        source=source,
        fetched_at=fetched_at,
        apply_non_job_gate=apply_non_job_gate,
    )
    if not normalized:
        return None
    # ponytail: stitch raw-only fields via dataclasses.replace (CanonicalJob
    # is frozen, so attribute mutation is not possible). This avoids the
    # to_dict() / from_mapping() round trip that was the dominant peak-RSS
    # contributor during seeding.
    updates: dict[str, Any] = {}
    for field_name in (
        "fetchedAt",
        "status",
        "firstSeenAt",
        "lastSeenAt",
        "removedAt",
        "lifecycleEvent",
        "lifecycleReason",
        "availabilityId",
        "availabilityStatus",
        "availabilityCheckedAt",
        "availabilityVerifiedAt",
        "availabilityUnavailableAt",
        "availabilityEvidence",
    ):
        value = row.get(field_name)
        if value not in (None, "", {}):
            updates[field_name] = dict(value) if isinstance(value, dict) else value
    dedup_key = clean_text(row.get("dedupKey"))
    if dedup_key and not normalized.dedupKey:
        updates["dedupKey"] = dedup_key
    source_bundle = row.get("sourceBundle")
    if isinstance(source_bundle, list):
        bundle_rows = [dict(item) for item in source_bundle if isinstance(item, dict)]
        for item in bundle_rows:
            # ``active`` is current-fetch evidence. A carried row was not checked
            # in this run, so its previous SmartRecruiters live flag must not beat
            # a fresh row.
            if is_smartrecruiters_evidence_entry(item):
                item.pop("active", None)
        if bundle_rows:
            updates["sourceBundle"] = bundle_rows
            updates["sourceBundleCount"] = distinct_source_count(bundle_rows)
    if updates:
        normalized = _dc_replace(normalized, **updates)
    return normalized


def _seed_redirect_cache_from_state(
    *,
    redirect_resolver: Any,
    source_state_rows: dict[str, dict[str, Any]],
) -> None:
    google_sheets_redirect_cache: dict[str, str] = {}
    for state_row in source_state_rows.values():
        if not isinstance(state_row, dict):
            continue
        raw_cache = state_row.get("googleSheetsRedirectCache")
        if not isinstance(raw_cache, dict) or not raw_cache:
            continue
        for raw_url, resolved_url in raw_cache.items():
            url = clean_text(raw_url)
            resolved = clean_text(resolved_url)
            if url and resolved:
                google_sheets_redirect_cache[url] = resolved
    seed_redirect_cache = getattr(redirect_resolver, "seed_cache", None)
    if callable(seed_redirect_cache) and google_sheets_redirect_cache:
        seed_redirect_cache(google_sheets_redirect_cache)


def _existing_output_has_rows(json_path: Path) -> bool:
    """Return whether the prior feed has rows, streaming its sidecar first.

    The sidecar is what ``read_existing_output`` seeds from, so it decides the
    incremental-cache flag without materializing the unified JSON blob. The
    blob is parsed only for legacy outputs that have no sidecar; a present but
    damaged sidecar cannot seed, so incremental reuse stays off rather than
    enabling skips against rows the next stage cannot read.
    """
    reader = open_pipeline_rows_sidecar(json_path)
    if reader is not None:
        with reader:
            return next(reader, None) is not None
    payload = read_json(json_path, None)
    if payload is None:
        return False
    if isinstance(payload, list):
        return any(isinstance(row, dict) for row in payload)
    if isinstance(payload, dict) and isinstance(payload.get("jobs"), list):
        return any(isinstance(row, dict) for row in payload["jobs"])
    return False


def _streamed_seed_metadata(json_path: Path) -> tuple[int, set[str]] | None:
    """Stream the rows sidecar once for ``(line_count, published_source_names)``.

    ponytail: setup only needs these two facts to drive loader selection and
    progress counts — materializing 40k+ CanonicalJob objects here pinned them
    in RAM through the whole fetch window. The rows themselves are rehydrated
    from the same sidecar at finalize handoff (run_pipeline). Returns None when
    the sidecar is damaged mid-stream so setup can cold-seed instead of
    carrying a truncated feed.
    """
    count = 0
    names: set[str] = set()
    reader = open_pipeline_rows_sidecar(json_path)
    if reader is None:
        return count, names
    with reader:
        for row in reader:
            count += 1
            source_name = clean_text(row.get("source"))
            if source_name:
                names.add(source_name)
            source_bundle = row.get("sourceBundle")
            if isinstance(source_bundle, list):
                for item in source_bundle:
                    if isinstance(item, dict):
                        bundled_source = clean_text(item.get("source"))
                        if bundled_source:
                            names.add(bundled_source)
    if reader.damaged:
        return None
    return count, names


def _invoke_runtime_registry_refresh(
    callback: Callable[..., Any], active_rows: list[dict[str, Any]] | None
) -> None:
    try:
        parameters = inspect.signature(callback).parameters
        accepts_rows = any(
            parameter.kind
            in (
                inspect.Parameter.POSITIONAL_ONLY,
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
                inspect.Parameter.VAR_POSITIONAL,
            )
            for parameter in parameters.values()
        )
    except (TypeError, ValueError):
        accepts_rows = False
    if active_rows is not None and accepts_rows:
        callback(common_sources.filter_runtime_registry_rows(active_rows))
    else:
        callback()


def _retire_stuck_static_at_startup(
    *,
    active_path: Path,
    pending_path: Path,
    rejected_path: Path,
    state_path: Path,
    source_state_rows: dict[str, dict[str, Any]],
    circuit_breaker_failures: int,
    circuit_breaker_cooldown_minutes: int,
    started_at: str,
    refresh_runtime_registry: Callable[..., Any] | None,
    probe_fetch_text: Callable[[str, int], str] | None = None,
    probe_timeout_s: int = common_config.DEFAULT_TIMEOUT_S,
) -> dict[str, Any]:
    applied_state: dict[str, Any] = {}
    try:
        retirement_result = retire_stuck_static_sources(
            active_path=active_path,
            pending_path=pending_path,
            rejected_path=rejected_path,
            state_path=state_path,
            source_state_rows=source_state_rows,
            failures=circuit_breaker_failures,
            cooldown_minutes=circuit_breaker_cooldown_minutes,
            now_iso=started_at,
            apply=True,
            retired_by="jobs_pipeline_startup",
            backup_dir=active_path.parent / "backups",
            applied_state_out=applied_state,
            probe_fetch_text=probe_fetch_text,
            probe_timeout_s=probe_timeout_s,
        )
        startup_retirement = dict(retirement_result.get("summary") or {})
    except (OSError, RuntimeError, TypeError, ValueError) as exc:
        startup_retirement = build_fetch_failure_retirement_summary(
            candidates=[],
            skipped={},
            before={},
            failures=circuit_breaker_failures,
            cooldown_minutes=circuit_breaker_cooldown_minutes,
        )
        startup_retirement["error"] = clean_text(str(exc))
    if startup_retirement.get("retired") and callable(refresh_runtime_registry):
        try:
            applied = applied_state.get("state")
            active_rows = applied.get("active") if isinstance(applied, dict) else None
            _invoke_runtime_registry_refresh(
                refresh_runtime_registry,
                [dict(row) for row in active_rows if isinstance(row, dict)]
                if isinstance(active_rows, list)
                else None,
            )
        except (OSError, RuntimeError, TypeError, ValueError) as exc:
            # The loader filter below still keeps retired rows out of this run.
            startup_retirement["refreshError"] = clean_text(str(exc))
    return startup_retirement


def _record_startup_retirement(
    startup_retirement_sink: dict[str, Any] | None, startup_retirement: dict[str, Any]
) -> None:
    if startup_retirement_sink is not None:
        startup_retirement_sink["startupRetirement"] = startup_retirement


def _exclude_retired_loaders(
    selected_loaders: list[tuple[str, SourceLoader]],
    startup_retirement: dict[str, Any] | None,
) -> list[tuple[str, SourceLoader]]:
    if not isinstance(startup_retirement, dict):
        return selected_loaders
    retired_ids = {
        clean_text(value)
        for value in startup_retirement.get("retiredSourceIds") or []
        if clean_text(value)
    }
    if not retired_ids:
        return selected_loaders
    retired_loader_names = {f"static_source::{source_id}" for source_id in retired_ids}
    return [
        (name, loader)
        for name, loader in selected_loaders
        if clean_text(name) not in retired_loader_names
    ]


def _include_linked_static_validation_loaders(
    selected_loaders: list[tuple[str, SourceLoader]],
    *,
    enabled: bool,
    using_default_loaders: bool,
    source_state_rows: dict[str, dict[str, Any]],
) -> list[tuple[str, SourceLoader]]:
    if not using_default_loaders or not enabled:
        return selected_loaders
    existing_loader_names = {clean_text(name) for name, _loader in selected_loaders}
    validation_loaders = [
        item
        for item in static_sources_mod.build_linked_static_validation_loaders(source_state_rows)
        if clean_text(item[0]) not in existing_loader_names
    ]
    if not validation_loaders:
        return selected_loaders
    return sort_selected_loaders(
        [*selected_loaders, *validation_loaders],
        source_report_meta=SOURCE_REPORT_META,
        source_state_rows=source_state_rows,
    )


def prepare_pipeline_run(
    *,
    output_dir: Path,
    run_id: str = "",
    started_at_override: str = "",
    timeout_s: int = common_config.DEFAULT_TIMEOUT_S,
    retries: int = common_config.DEFAULT_RETRIES,
    backoff_s: float = common_config.DEFAULT_BACKOFF_S,
    fetch_text: Callable[[str, int], str] = default_fetch_text,
    source_loaders: list[tuple[str, SourceLoader]] | None = None,
    seed_from_existing_output: bool = False,
    source_ttl_minutes: int = 0,
    max_workers: int = 1,
    max_per_domain: int = 2,
    fetch_strategy: str = common_config.DEFAULT_FETCH_STRATEGY,
    adapter_http_concurrency: int = common_config.DEFAULT_ADAPTER_HTTP_CONCURRENCY,
    google_sheets_redirect_concurrency: int = 1,
    respect_source_cadence: bool = False,
    hot_source_cadence_minutes: int = common_config.DEFAULT_HOT_SOURCE_CADENCE_MINUTES,
    cold_source_cadence_minutes: int = common_config.DEFAULT_COLD_SOURCE_CADENCE_MINUTES,
    circuit_breaker_failures: int = common_config.DEFAULT_CIRCUIT_BREAKER_FAILURES,
    circuit_breaker_cooldown_minutes: int = common_config.DEFAULT_CIRCUIT_BREAKER_COOLDOWN_MINUTES,
    browser_fallback_cooldown_minutes: int = common_config.DEFAULT_BROWSER_FALLBACK_COOLDOWN_MINUTES,
    browser_fallback_max_workers: int = common_config.DEFAULT_BROWSER_FALLBACK_MAX_WORKERS,
    ignore_circuit_breaker: bool = False,
    social_enabled: bool = False,
    social_config_path: Path | None = None,
    social_lookback_minutes: int = common_config.DEFAULT_SOCIAL_LOOKBACK_MINUTES,
    static_detail_concurrency: int = common_config.DEFAULT_STATIC_DETAIL_CONCURRENCY,
    show_progress: bool = True,
    selection_exclusions: list[dict[str, Any]] | None = None,
    force_refresh_all: bool = False,
    include_linked_static_validation: bool = False,
    include_pending_provider_migration: bool = False,
    default_source_loaders: Callable[..., list[tuple[str, SourceLoader]]] | None = None,
    build_redirect_resolver_fn: Callable[..., Any] | None = None,
    refresh_runtime_registry: Callable[[], Any] | None = None,
    startup_retirement_sink: dict[str, Any] | None = None,
) -> PipelineRunSetup:
    output_dir = Path(output_dir)
    if default_source_loaders is None:
        raise ValueError("default_source_loaders is required")
    if build_redirect_resolver_fn is None:
        build_redirect_resolver_fn = transport_build_redirect_resolver
    paths = build_pipeline_paths(output_dir)
    ensure_review_state_files(paths.output_dir)
    # The previous terminal report is the only place the preserved run's
    # identity is recorded; setup's first progress write replaces it.
    previous_run_identity = read_preserved_run_identity(paths.report_path)
    # ponytail: incremental sidecar for fetched rows — keeps fetch RSS flat when
    # 2 317 sources each emit canonical jobs. Fail-safe: file lives in output_dir
    # so a crash leaves it on disk but the next run truncates it here.
    try:
        fetched_rows_writer: IncrementalFetchedRowsWriter | None = IncrementalFetchedRowsWriter(
            paths.output_dir
        )
    except Exception:
        fetched_rows_writer = None
    SOURCE_DIAGNOSTICS.clear()
    reset_location_quality_audit()
    reset_sector_quality_audit()

    started_at = clean_text(started_at_override) or now_iso()
    prep_progress = FetchPrepProgressWriter(
        run_id=run_id,
        started_at=started_at,
        report_path=str(paths.report_path),
        task_state_path=paths.task_state_path,
        active_snapshot_path=paths.active_task_snapshot_path,
        normalize_task_state_payload=normalize_task_state_payload,
        write_text_if_changed=write_hot_text_if_changed,
    )
    prep_progress.emit(
        "loading_state",
        "Loading fetch state",
        counts={"setupStep": 1},
        force=True,
    )
    source_reports = [row for row in (selection_exclusions or []) if isinstance(row, dict)]

    max_workers = max(1, int(max_workers or 1))
    max_per_domain = max(1, int(max_per_domain or 1))
    adapter_http_concurrency = max(1, int(adapter_http_concurrency or 1))
    google_sheets_redirect_concurrency = max(1, int(google_sheets_redirect_concurrency or 1))
    static_detail_concurrency = max(1, int(static_detail_concurrency or 1))
    hot_source_cadence_minutes = max(1, int(hot_source_cadence_minutes or 1))
    cold_source_cadence_minutes = max(1, int(cold_source_cadence_minutes or 1))

    fetch_text_impl, fetch_client, async_fetcher = resolve_fetch_text_impl(
        fetch_text=fetch_text,
        fetch_strategy=fetch_strategy,
        adapter_http_concurrency=adapter_http_concurrency,
    )
    static_listing_async_fetch = (
        (
            lambda client, _job, url, timeout_s, request=None: async_fetch_text_httpx(
                client, url, timeout_s, request=request
            )
        )
        if fetch_client == "httpx_async"
        else None
    )
    redirect_resolver = build_redirect_resolver_fn(
        timeout_s=timeout_s,
        max_connections=google_sheets_redirect_concurrency,
    )
    # ponytail: sub-stage emits inside loading_state; bench instruments per-read
    # cost without needing a profiler. Sibling emits above use setupStep=1 too.
    prep_progress.emit(
        "loading_state/read_source_state",
        "Loading source state",
        counts={"setupStep": 1},
    )
    source_state_rows = read_source_state(paths.source_state_path)
    prep_progress.emit(
        "loading_state/retire_stuck_static_sources",
        "Retiring stuck static sources",
        counts={"setupStep": 1, "sourceStateRows": len(source_state_rows)},
    )
    startup_retirement = _retire_stuck_static_at_startup(
        active_path=paths.output_dir / "source-registry-active.json",
        pending_path=paths.pending_registry_path,
        rejected_path=paths.output_dir / "source-registry-rejected.json",
        state_path=paths.source_state_path,
        source_state_rows=source_state_rows,
        circuit_breaker_failures=circuit_breaker_failures,
        circuit_breaker_cooldown_minutes=circuit_breaker_cooldown_minutes,
        started_at=started_at,
        refresh_runtime_registry=refresh_runtime_registry,
        probe_fetch_text=fetch_text_impl,
        probe_timeout_s=timeout_s,
    )
    _record_startup_retirement(startup_retirement_sink, startup_retirement)
    prep_progress.emit(
        "loading_state/seed_redirect_cache",
        "Seeding redirect cache",
        counts={"setupStep": 1, "sourceStateRows": len(source_state_rows)},
    )
    _seed_redirect_cache_from_state(
        redirect_resolver=redirect_resolver,
        source_state_rows=source_state_rows,
    )
    # Key kept for stage-ledger continuity; this now stats, not reads.
    prep_progress.emit(
        "loading_state/read_lifecycle_state",
        "Fingerprinting lifecycle state",
        counts={"setupStep": 1, "sourceStateRows": len(source_state_rows)},
    )
    # ponytail: finalize owns the only lifecycle parse. Setup used to parse the
    # multi-hundred-MB state tree just to report its row count, then drop it;
    # finalize now fills that same setupTiming count from its own parse. A run
    # that aborts before finalize therefore has no lifecycleRows count.
    lifecycle_rows: dict[str, dict[str, Any]] | None = None
    lifecycle_state_fingerprint_ = lifecycle_state_fingerprint(paths.lifecycle_state_path)
    prep_progress.emit(
        "loading_state",
        "Loading fetch state",
        counts={
            "setupStep": 1,
            "sourceStateRows": len(source_state_rows),
            "startupRetiredSources": int((startup_retirement or {}).get("retired") or 0),
        },
    )

    seed_existing_output_override = env_flag("BALUFFO_FETCH_SEED_EXISTING_OUTPUT", False)
    incremental_cache_enabled = bool(
        not force_refresh_all and _existing_output_has_rows(paths.json_path)
    )
    effective_seed_from_existing_output = bool(
        seed_from_existing_output or incremental_cache_enabled or seed_existing_output_override
    )
    # ponytail: defer the seeded rows — stream only their count and published
    # source names here; run_pipeline rehydrates the rows themselves from the
    # same sidecar at finalize handoff, keeping them out of the fetch window.
    canonical_rows: list[CanonicalJob] = []
    seeded_row_count = 0
    published_source_names: set[str] = set()
    if effective_seed_from_existing_output:
        seed_metadata = _streamed_seed_metadata(paths.json_path)
        if seed_metadata is None:
            # Damaged sidecar: cold-seed rather than carry a truncated feed or
            # enable incremental skips against rows finalize cannot read.
            effective_seed_from_existing_output = False
            incremental_cache_enabled = False
        else:
            seeded_row_count, published_source_names = seed_metadata
    prep_progress.emit(
        "seeding_existing_output",
        "Seeding existing output",
        counts={
            "setupStep": 2,
            "seedExistingOutput": effective_seed_from_existing_output,
            "incrementalCacheEnabled": incremental_cache_enabled,
        },
    )
    prep_progress.emit(
        "seeding_existing_output",
        "Seeding existing output",
        counts={
            "setupStep": 2,
            "seedExistingOutput": effective_seed_from_existing_output,
            "seededOutputRows": seeded_row_count,
        },
    )

    effective_social_config_path = (
        Path(social_config_path)
        if social_config_path
        else (output_dir / "social-sources-config.json")
    )
    prep_progress.emit(
        "selecting_sources",
        "Selecting sources",
        counts={"setupStep": 3, "seededOutputRows": seeded_row_count},
    )
    social_config = common_social.load_social_config(
        config_path=effective_social_config_path,
        enabled=bool(social_enabled),
        lookback_minutes=social_lookback_minutes,
    )
    selected_loaders, using_default_loaders = select_pipeline_loaders(
        source_loaders=source_loaders,
        social_enabled=bool(social_enabled),
        social_config=social_config,
        default_source_loaders=default_source_loaders,
    )
    selected_loaders = sort_selected_loaders(
        selected_loaders,
        source_report_meta=SOURCE_REPORT_META,
        source_state_rows=source_state_rows,
    )
    selected_loaders = _include_linked_static_validation_loaders(
        selected_loaders,
        enabled=include_linked_static_validation,
        using_default_loaders=using_default_loaders,
        source_state_rows=source_state_rows,
    )
    selected_loaders = _exclude_retired_loaders(selected_loaders, startup_retirement)
    prep_progress.emit(
        "selecting_sources",
        "Selecting sources",
        counts={
            "setupStep": 3,
            "selectedSourceCount": len(selected_loaders),
            "usingDefaultLoaders": using_default_loaders,
        },
    )
    prep_progress.emit(
        "applying_exclusions",
        "Applying source policy",
        counts={"setupStep": 4, "selectedSourceCount": len(selected_loaders)},
    )
    dynamic_static_suppression_policy: dict[str, Any] = {
        "eligibleCount": 0,
        "suppressedCount": 0,
        "pausedCount": 0,
        "warningCount": 0,
        "suppressedPairs": [],
        "pausedPairs": [],
        "warningPairs": [],
    }
    if using_default_loaders:
        prior_static_suppression_evidence = read_prior_static_suppression_evidence(
            paths.report_path
        )
        source_policy_review_state, _source_policy_review_state_warning = (
            read_source_policy_review_state_artifact(paths.source_policy_review_state_path)
        )
        (
            selected_loaders,
            dynamic_redundant_static,
            dynamic_static_suppression_policy,
        ) = apply_dynamic_redundant_static_exclusions(
            selected_loaders,
            source_state_rows=source_state_rows,
            build_excluded_source_report=lambda name, reason: build_excluded_source_report(
                name,
                reason,
                source_report_meta=SOURCE_REPORT_META,
            ),
            source_report_meta=SOURCE_REPORT_META,
            prior_static_suppression_evidence=prior_static_suppression_evidence,
            source_policy_review_state=source_policy_review_state,
        )
        source_reports.extend(dynamic_redundant_static)
    dynamic_excluded_count = max(
        0,
        int(dynamic_static_suppression_policy.get("suppressedCount") or 0)
        + int(dynamic_static_suppression_policy.get("pausedCount") or 0),
    )

    requested_browser_fallback_workers = int(browser_fallback_max_workers)
    effective_browser_fallback_workers = max_workers
    if requested_browser_fallback_workers >= 0:
        effective_browser_fallback_workers = max(
            0, min(requested_browser_fallback_workers, max_workers)
        )
    browser_fallback_enabled = (
        resolve_fetch_browser_fallback_helper() is not None
        and effective_browser_fallback_workers > 0
    )
    browser_fallback_cap = (
        effective_browser_fallback_workers
        if browser_fallback_enabled and effective_browser_fallback_workers > 0
        else 0
    )
    runtime_payload = build_pipeline_runtime_payload(
        selected_loaders=selected_loaders,
        max_workers=max_workers,
        max_per_domain=max_per_domain,
        fetch_strategy=fetch_strategy,
        fetch_client=fetch_client,
        adapter_http_concurrency=adapter_http_concurrency,
        static_detail_concurrency=static_detail_concurrency,
        google_sheets_redirect_concurrency=google_sheets_redirect_concurrency,
        seed_from_existing_output=effective_seed_from_existing_output,
        incremental_cache_enabled=incremental_cache_enabled,
        force_refresh_all=force_refresh_all,
        include_linked_static_validation=include_linked_static_validation,
        source_ttl_minutes=source_ttl_minutes,
        respect_source_cadence=respect_source_cadence,
        hot_source_cadence_minutes=hot_source_cadence_minutes,
        cold_source_cadence_minutes=cold_source_cadence_minutes,
        circuit_breaker_failures=circuit_breaker_failures,
        circuit_breaker_cooldown_minutes=circuit_breaker_cooldown_minutes,
        browser_fallback_cooldown_minutes=browser_fallback_cooldown_minutes,
        browser_fallback_enabled=browser_fallback_enabled,
        browser_fallback_cap=browser_fallback_cap,
        ignore_circuit_breaker=ignore_circuit_breaker,
        social_enabled=bool(social_enabled),
        effective_social_config_path=str(effective_social_config_path),
        social_config=social_config,
        default_social_lookback_minutes=common_config.DEFAULT_SOCIAL_LOOKBACK_MINUTES,
        default_social_min_confidence=common_config.DEFAULT_SOCIAL_MIN_CONFIDENCE,
        default_fetch_strategy=common_config.DEFAULT_FETCH_STRATEGY,
        default_static_detail_heuristics_profile=(
            common_config.DEFAULT_STATIC_DETAIL_HEURISTICS_PROFILE
        ),
        default_scrapy_validation_strict=common_config.DEFAULT_SCRAPY_VALIDATION_STRICT,
        default_canonical_strict_url=common_config.DEFAULT_CANONICAL_STRICT_URL,
        normalize_runtime_payload=normalize_runtime_payload,
    )
    runtime_payload["staticSuppressionPolicy"] = dynamic_static_suppression_policy
    runtime_payload["includePendingProviderMigration"] = bool(include_pending_provider_migration)
    # Post-setup invariant (2026-09-15 asset filter): configured listing
    # pages must be documents, not assets. The runtime filter prevents the
    # fetch waste; this monitor surfaces the stale registry rows so the data
    # gets repaired at the source. Nonzero sourceCount is the flag.
    runtime_payload["registryAssetPageAudit"] = registry_asset_page_audit(STUDIO_SOURCE_REGISTRY)
    runtime_payload["registryHygieneAudit"] = registry_hygiene_audit(
        STUDIO_SOURCE_REGISTRY,
        source_state_rows=source_state_rows,
        known_collision_urls=known_twin_career_urls() or (),
        observed_at=started_at,
        # Read-only: records which findings a human already adjudicated so they
        # stop re-reporting as fresh work. Applying a repair is a separate
        # operator action through the sanctioned registry transition paths.
        repair_review=read_registry_repair_review_artifact(paths.registry_repair_review_path)[0],
    )
    selected_loaders, incremental_skipped = apply_incremental_cache_exclusions(
        selected_loaders,
        incremental_cache_enabled=incremental_cache_enabled,
        force_refresh_all=force_refresh_all,
        source_state_rows=source_state_rows,
        get_incremental_cache_decision=get_incremental_cache_decision,
        build_excluded_source_report=lambda name, reason: build_excluded_source_report(
            name,
            reason,
            source_report_meta=SOURCE_REPORT_META,
        ),
        source_report_meta=SOURCE_REPORT_META,
        published_source_names=published_source_names if incremental_cache_enabled else None,
    )
    if incremental_skipped:
        source_reports.extend(incremental_skipped)
        runtime_payload["selectedSourceCount"] = len(selected_loaders)
    selected_loaders, cadence_skipped = apply_source_cadence_exclusions(
        selected_loaders,
        respect_source_cadence=respect_source_cadence,
        source_state_rows=source_state_rows,
        hot_source_cadence_minutes=hot_source_cadence_minutes,
        cold_source_cadence_minutes=cold_source_cadence_minutes,
        should_skip_source_by_cadence=should_skip_source_by_cadence,
        build_excluded_source_report=lambda name, reason: build_excluded_source_report(
            name,
            reason,
            source_report_meta=SOURCE_REPORT_META,
        ),
    )
    if cadence_skipped:
        source_reports.extend(cadence_skipped)
        runtime_payload["selectedSourceCount"] = len(selected_loaders)
    selected_loaders, excluded_by_circuit = apply_circuit_breaker_exclusions(
        selected_loaders,
        source_state_rows=source_state_rows,
        circuit_breaker_failures=circuit_breaker_failures,
        circuit_breaker_cooldown_minutes=circuit_breaker_cooldown_minutes,
        ignore_circuit_breaker=ignore_circuit_breaker,
        source_report_meta=SOURCE_REPORT_META,
    )
    source_reports.extend(excluded_by_circuit)
    prep_progress.emit(
        "applying_exclusions",
        "Applying source policy",
        counts={
            "setupStep": 4,
            "selectedSourceCount": len(selected_loaders),
            "dynamicExcludedSources": dynamic_excluded_count,
            "incrementalSkippedSources": len(incremental_skipped),
            "cadenceSkippedSources": len(cadence_skipped),
            "circuitBreakerExcludedSources": len(excluded_by_circuit),
            "excludedSourceCount": len(source_reports),
        },
    )
    prep_progress.emit(
        "initializing_runtime",
        "Initializing fetch runtime",
        counts={
            "setupStep": 5,
            "selectedSourceCount": len(selected_loaders),
            "seededOutputRows": seeded_row_count,
            "excludedSourceCount": len(source_reports),
        },
    )

    task_runtime = initialize_task_runtime(
        selected_loaders,
        run_id=run_id,
        started_at=started_at,
        show_progress=show_progress,
    )
    # ponytail: seeded count is streamed (rows themselves deferred to the
    # finalize handoff in run_pipeline).
    task_runtime.current_output_count = max(0, int(seeded_row_count))
    task_runtime.seeded_output_count = max(0, int(seeded_row_count))
    write_task_state = make_task_state_writer(
        runtime=task_runtime,
        run_id=run_id,
        started_at=started_at,
        report_path=str(paths.report_path),
        task_state_path=paths.task_state_path,
        active_snapshot_path=paths.active_task_snapshot_path,
        normalize_task_state_payload=normalize_task_state_payload,
        write_text_if_changed=write_hot_text_if_changed,
    )
    fetch_text_limited = make_fetch_text_limited(
        runtime=task_runtime,
        max_per_domain=max_per_domain,
        fetch_text_impl=fetch_text_impl,
        write_task_state=write_task_state,
    )
    fetch_text_static_limited = make_fetch_text_limited(
        runtime=task_runtime,
        max_per_domain=common_config.DEFAULT_STATIC_FETCH_MAX_PER_DOMAIN,
        fetch_text_impl=fetch_text_impl,
        write_task_state=write_task_state,
        gate_namespace="static",
        wait_reason_label="domain_gate",
        collect_wait_stats=True,
    )
    progress_phase = {"key": "selecting_sources", "label": "Selecting sources"}

    def write_progress_report_sync(force: bool = False) -> None:
        write_pipeline_progress_report(
            runtime=task_runtime,
            canonical_rows=canonical_rows,
            runtime_payload=runtime_payload,
            started_at=started_at,
            paths=paths,
            schema_version=SCHEMA_VERSION,
            normalize_fetch_report_payload=normalize_fetch_report_payload,
            write_text_if_changed=write_hot_text_if_changed,
            phase_key=str(progress_phase["key"]),
            phase_label=str(progress_phase["label"]),
            run_id=run_id,
            force=bool(force),
        )

    write_progress_report, stop_progress_reporter = make_progress_report_dispatcher(
        runtime=task_runtime,
        write_progress_report=write_progress_report_sync,
    )
    runtime_payload["setupTiming"] = prep_progress.timing_payload()
    write_progress_report(force=True)

    stage_config = SourceExecutionStageConfig(
        max_workers=max_workers,
        timeout_s=timeout_s,
        retries=retries,
        backoff_s=backoff_s,
        static_detail_concurrency=static_detail_concurrency,
        google_sheets_redirect_concurrency=google_sheets_redirect_concurrency,
        started_at=started_at,
        show_progress=show_progress,
        force_refresh_all=force_refresh_all,
        browser_fallback_cooldown_minutes=browser_fallback_cooldown_minutes,
        browser_fallback_max_workers=effective_browser_fallback_workers,
    )
    return PipelineRunSetup(
        paths=paths,
        started_at=started_at,
        source_reports=source_reports,
        canonical_rows=canonical_rows,
        selected_loaders=selected_loaders,
        using_default_loaders=using_default_loaders,
        source_state_rows=source_state_rows,
        lifecycle_rows=lifecycle_rows,
        lifecycle_state_fingerprint=lifecycle_state_fingerprint_,
        runtime_payload=runtime_payload,
        async_fetcher=async_fetcher,
        redirect_resolver=redirect_resolver,
        static_listing_async_fetch=static_listing_async_fetch,
        task_runtime=task_runtime,
        write_task_state=write_task_state,
        fetch_text_limited=fetch_text_limited,
        fetch_text_static_limited=fetch_text_static_limited,
        progress_phase=progress_phase,
        write_progress_report=write_progress_report,
        stop_progress_reporter=stop_progress_reporter,
        stage_config=stage_config,
        effective_seed_from_existing_output=effective_seed_from_existing_output,
        seeded_row_count=seeded_row_count,
        fetched_rows_writer=fetched_rows_writer,
        previous_run_identity=previous_run_identity,
        startup_retirement=startup_retirement,
        fetch_text_impl=fetch_text_impl,
    )
