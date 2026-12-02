from __future__ import annotations

import argparse
import os
import re
from collections.abc import Callable
from pathlib import Path
from typing import Any, cast

from src.jobs import registry as jobs_registry
from src.jobs.adapters.provider_api import BOARD_SCOPED_ADAPTERS
from src.jobs.common import config as common_config
from src.jobs.common import social as common_social
from src.jobs.interfaces import SourceLoader
from src.jobs.models import RawJob
from src.jobs.pipeline_loader_selection import build_excluded_source_report
from src.jobs.state_incremental import should_skip_source_by_ttl
from src.jobs.state_source_state import (
    read_previously_successful_sources,
    read_source_state,
    read_success_cache,
)
from src.jobs.text_utils import clean_text
from src.jobs_fetcher_registry import SOURCE_REPORT_META
from src.shared.json_shapes import as_json_list, as_json_object

DEFAULT_SOCIAL_LOOKBACK_MINUTES = common_config.DEFAULT_SOCIAL_LOOKBACK_MINUTES
load_social_config = common_social.load_social_config


class OnlySourcesSelectionError(ValueError):
    pass


# A board selection names one registered provider board the way the registry
# identifies it: ``<adapter>:<host>/<tenant>``. The host is part of the identity
# because the same tenant on the US and EU Greenhouse hosts is two different
# boards, so the family loader must be scoped to the exact host requested.
_BOARD_SELECTION_RE = re.compile(
    r"^(?P<adapter>[a-z0-9_]+):(?P<host>[a-z0-9][a-z0-9.-]*\.[a-z]{2,})/(?P<tenant>[a-z0-9][a-z0-9_-]*)$"
)


def _parse_board_selection(entry: str) -> tuple[str, str] | None:
    match = _BOARD_SELECTION_RE.match(entry.strip().lower())
    if match is None:
        return None
    return match.group("adapter"), f"{match.group('host')}/{match.group('tenant')}"


def _loader_names_by_adapter(loader_names: set[str]) -> dict[str, str]:
    by_adapter: dict[str, str] = {}
    for name in sorted(loader_names):
        adapter = clean_text(SOURCE_REPORT_META.get(name, {}).get("adapter")).lower()
        if adapter and adapter not in by_adapter:
            by_adapter[adapter] = name
    return by_adapter


def _board_scoped_loader(loader: Any, board_keys: frozenset[str]) -> SourceLoader:
    """Wrap a family loader so it only fetches the named boards.

    The wrapper deliberately mirrors the provider runner's keyword-only surface
    rather than accepting ``**kwargs``: the pipeline inspects the loader signature
    to decide what to pass, and a catch-all would forward heartbeat and progress
    hooks a provider runner does not take.
    """

    def scoped(
        *,
        fetch_text: Callable[[str, int], str],
        timeout_s: int,
        retries: int,
        backoff_s: float,
        source_state_rows: dict[str, dict[str, Any]] | None = None,
        force_refresh_all: bool = False,
        try_playwright: Any = None,
    ) -> list[RawJob]:
        return cast(
            list[RawJob],
            loader(
                fetch_text=fetch_text,
                timeout_s=timeout_s,
                retries=retries,
                backoff_s=backoff_s,
                source_state_rows=source_state_rows,
                force_refresh_all=force_refresh_all,
                try_playwright=try_playwright,
                board_keys=board_keys,
            ),
        )

    return scoped


def _default_loaders_for_args(
    args: argparse.Namespace,
    social_config: dict[str, Any],
    default_source_loaders: Callable[..., list[tuple[str, SourceLoader]]],
) -> list[tuple[str, SourceLoader]]:
    try:
        return default_source_loaders(
            social_enabled=bool(args.social_enabled),
            social_config=social_config,
        )
    except TypeError:
        return default_source_loaders()


def _resolve_only_sources_entries(
    only_sources: list[str],
    loader_names: set[str],
    adapter_loaders: dict[str, str],
) -> tuple[set[str], dict[str, set[str]], list[str]]:
    """Split ``--only-sources`` entries into loader names and board scopes."""
    wanted: set[str] = set()
    board_scopes: dict[str, set[str]] = {}
    unknown: list[str] = []
    for entry in only_sources:
        if entry in loader_names:
            wanted.add(entry)
            continue
        board = _parse_board_selection(entry)
        if board is None:
            unknown.append(entry)
            continue
        adapter, board_key = board
        if adapter not in BOARD_SCOPED_ADAPTERS:
            raise OnlySourcesSelectionError(
                f"--only-sources entry {entry} targets a board, but adapter '{adapter}' "
                "does not support board selection yet "
                f"(supported: {', '.join(sorted(BOARD_SCOPED_ADAPTERS))})"
            )
        loader_name = adapter_loaders.get(adapter)
        if loader_name is None:
            unknown.append(entry)
            continue
        wanted.add(loader_name)
        board_scopes.setdefault(loader_name, set()).add(board_key)
    return wanted, board_scopes, unknown


def _only_sources_selection(
    args: argparse.Namespace,
    default_loaders: list[tuple[str, SourceLoader]],
) -> tuple[list[tuple[str, SourceLoader]] | None, bool, list[dict[str, Any]], bool]:
    selection_exclusions: list[dict[str, Any]] = []
    only_sources = [
        clean_text(part) for part in str(args.only_sources or "").split(",") if clean_text(part)
    ]
    only_sources_file = clean_text(getattr(args, "only_sources_file", ""))
    if only_sources_file:
        # A failed-source retry can name 500+ long static URLs. Joined into
        # --only-sources that argv exceeds the Windows 32,767-character limit and
        # the launch dies with WinError 206, so the bridge writes them here.
        # A file we cannot read, or that lists nothing, must fail the run rather
        # than silently widening it to every source.
        path = Path(only_sources_file).expanduser()
        try:
            raw_names = path.read_text(encoding="utf-8")
        except OSError as exc:
            raise OnlySourcesSelectionError(
                f"Cannot read --only-sources-file {path}: {exc}"
            ) from exc
        file_names = [clean_text(line) for line in raw_names.splitlines() if clean_text(line)]
        if not file_names:
            raise OnlySourcesSelectionError(
                f"--only-sources-file {path} listed no source loader names"
            )
        only_sources.extend(file_names)
    if not only_sources:
        return None, False, selection_exclusions, False
    loader_names = {name for name, _loader in default_loaders}
    wanted, board_scopes, unknown = _resolve_only_sources_entries(
        only_sources, loader_names, _loader_names_by_adapter(loader_names)
    )
    source_loaders = [
        (
            name,
            _board_scoped_loader(loader, frozenset(board_scopes[name]))
            if name in board_scopes
            else loader,
        )
        for name, loader in default_loaders
        if name in wanted
    ]
    for name, _loader in default_loaders:
        if name in wanted:
            continue
        selection_exclusions.append(
            build_excluded_source_report(
                name, "only_sources_filter", source_report_meta=SOURCE_REPORT_META
            )
        )
    if not source_loaders:
        raise OnlySourcesSelectionError(
            f"No requested --only-sources entries matched available loaders: {', '.join(only_sources)}"
        )
    if unknown:
        print(
            f"[jobs_fetcher] WARN unknown --only-sources entries: {', '.join(unknown)}",
            flush=True,
        )
    seed_from_existing_output = not bool(getattr(args, "no_seed_existing_output", False))
    return source_loaders, seed_from_existing_output, selection_exclusions, True


def _successful_sources_to_skip(
    *,
    args: argparse.Namespace,
    selected: list[tuple[str, SourceLoader]],
) -> set[str]:
    source_state_path = Path(args.output_dir) / "jobs-source-state.json"
    state_rows = read_source_state(source_state_path)
    successful = {
        name
        for name, _ in selected
        if should_skip_source_by_ttl(name, state_rows, int(args.source_ttl_minutes or 0))
    }
    if successful:
        return successful
    previous_report = Path(args.output_dir) / "jobs-fetch-report.json"
    success_cache_path = Path(args.output_dir) / "jobs-success-cache.json"
    successful = read_success_cache(success_cache_path)
    return successful or read_previously_successful_sources(previous_report)


def _apply_skip_successful_selection(
    *,
    args: argparse.Namespace,
    source_loaders: list[tuple[str, SourceLoader]] | None,
    default_loaders: list[tuple[str, SourceLoader]],
    selection_exclusions: list[dict[str, Any]],
) -> tuple[list[tuple[str, SourceLoader]] | None, bool]:
    if not args.skip_successful_sources:
        return source_loaders, False
    selected = source_loaders if source_loaders is not None else list(default_loaders)
    successful = _successful_sources_to_skip(args=args, selected=selected)
    if successful:
        selected = [(name, loader) for name, loader in selected if name not in successful]
        for source_name in sorted(successful):
            selection_exclusions.append(
                build_excluded_source_report(
                    source_name, "skip_successful_ttl", source_report_meta=SOURCE_REPORT_META
                )
            )
    if not args.quiet:
        print(
            "[jobs_fetcher] Incremental mode: "
            f"skipping {len(successful)} previously successful sources; "
            f"running {len(selected)}",
            flush=True,
        )
    return selected, True


def _dedupe_selection_exclusions(
    selection_exclusions: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    deduped_selection_exclusions: list[dict[str, Any]] = []
    seen_selection_exclusions = set()
    for row in selection_exclusions:
        name = clean_text(row.get("name"))
        reason = clean_text(row.get("exclusionReason") or row.get("error"))
        token = f"{name}|{reason}"
        if not name or token in seen_selection_exclusions:
            continue
        seen_selection_exclusions.add(token)
        deduped_selection_exclusions.append(row)
    return deduped_selection_exclusions


def _run_pipeline_from_args(
    *,
    args: argparse.Namespace,
    run_pipeline: Callable[..., dict[str, Any]],
    source_loaders: list[tuple[str, SourceLoader]] | None,
    seed_from_existing_output: bool,
    selection_exclusions: list[dict[str, Any]],
    forced_only_sources: bool,
    env_run_id: str,
    env_started_at: str,
) -> dict[str, Any]:
    return run_pipeline(
        output_dir=Path(args.output_dir),
        run_id=env_run_id,
        started_at_override=env_started_at,
        timeout_s=args.timeout,
        retries=args.retries,
        backoff_s=args.backoff,
        preserve_previous_on_empty=not args.no_preserve_previous_on_empty,
        source_loaders=source_loaders,
        seed_from_existing_output=seed_from_existing_output,
        source_ttl_minutes=args.source_ttl_minutes,
        max_workers=args.max_workers,
        max_per_domain=args.max_per_domain,
        fetch_strategy=args.fetch_strategy,
        adapter_http_concurrency=args.adapter_http_concurrency,
        google_sheets_redirect_concurrency=args.google_sheets_redirect_concurrency,
        static_detail_concurrency=args.static_detail_concurrency,
        circuit_breaker_failures=args.circuit_breaker_failures,
        circuit_breaker_cooldown_minutes=args.circuit_breaker_cooldown_minutes,
        browser_fallback_cooldown_minutes=args.browser_fallback_cooldown_minutes,
        browser_fallback_max_workers=getattr(
            args,
            "browser_fallback_max_workers",
            common_config.DEFAULT_BROWSER_FALLBACK_MAX_WORKERS,
        ),
        circuit_breaker_zero_kept=args.circuit_breaker_zero_kept,
        respect_source_cadence=bool(args.respect_source_cadence),
        hot_source_cadence_minutes=args.hot_source_cadence_minutes,
        cold_source_cadence_minutes=args.cold_source_cadence_minutes,
        ignore_circuit_breaker=bool(args.ignore_circuit_breaker or forced_only_sources),
        social_enabled=bool(args.social_enabled),
        social_config_path=Path(args.social_config_path),
        social_lookback_minutes=int(
            args.social_lookback_minutes or DEFAULT_SOCIAL_LOOKBACK_MINUTES
        ),
        show_progress=not args.quiet,
        selection_exclusions=selection_exclusions,
        force_refresh_all=bool(args.force_refresh_all or forced_only_sources),
        include_linked_static_validation=bool(
            getattr(args, "include_linked_static_validation", False)
        ),
        include_pending_provider_migration=bool(
            getattr(args, "include_pending_provider_migration", False)
        ),
    )


def _print_timing_summary(label: str, rows: list[Any], value_key: str = "durationMs") -> None:
    if not rows:
        return
    summary = " | ".join(
        f"{clean_text(item.get('stage' if label == 'top-stages' else 'name'))}={int(item.get(value_key) or 0)}ms"
        for item in rows[:3]
        if isinstance(item, dict)
    )
    if summary:
        print(f"[jobs_fetcher] TIMING {label} {summary}", flush=True)


def _print_pipeline_summary(report: dict[str, Any]) -> int:
    summary = as_json_object(report.get("summary"))
    output_count = int(summary.get("outputCount") or 0)
    raw_kept_count = int(
        summary.get("rawKeptCount")
        or summary.get("sourceKeptCount")
        or summary.get("canonicalKept")
        or 0
    )
    seeded_canonical = int(summary.get("seededCanonicalCount") or 0)
    dedup_merged = int(summary.get("dedupMerged") or summary.get("mergedCount") or 0)
    failed_sources = int(summary.get("failedSources") or 0)
    runtime = as_json_object(report.get("runtime"))
    timing_summary = as_json_object(runtime.get("timingSummary"))
    stage_top = as_json_list(timing_summary.get("stageTop"))
    slowest_sources = as_json_list(runtime.get("slowestSources"))
    raw_label = (
        f"{raw_kept_count} raw kept from sources"
        + (f" + {seeded_canonical} seeded" if seeded_canonical > 0 else "")
        + " before dedup"
    )
    print(
        f"Jobs fetch completed. Final output: {output_count} deduplicated jobs "
        f"({raw_label}; {dedup_merged} merged). "
        f"Failed sources: {failed_sources}. Report: {report['outputs']['report']}"
    )
    _print_timing_summary("top-stages", stage_top)
    _print_timing_summary("slowest-sources", slowest_sources)
    return 0 if output_count > 0 else 2


def run_cli(
    args: argparse.Namespace,
    *,
    run_pipeline: Callable[..., dict[str, Any]],
    default_source_loaders: Callable[..., list[tuple[str, SourceLoader]]],
) -> int:
    previous_studio_source_registry: list[dict[str, Any]] | None = None
    try:
        previous_studio_source_registry = jobs_registry.activate_runtime_studio_source_registry(
            Path(args.output_dir) / "source-registry-active.json"
        )
        social_config = load_social_config(
            config_path=Path(args.social_config_path),
            enabled=bool(args.social_enabled),
            lookback_minutes=int(args.social_lookback_minutes or DEFAULT_SOCIAL_LOOKBACK_MINUTES),
        )
        default_loaders = _default_loaders_for_args(args, social_config, default_source_loaders)
        try:
            source_loaders, seed_from_existing_output, selection_exclusions, forced_only_sources = (
                _only_sources_selection(args, default_loaders)
            )
        except OnlySourcesSelectionError as exc:
            print(f"[jobs_fetcher] ERROR {exc}", flush=True)
            return 2
        skipped_loaders, skipped_seed = _apply_skip_successful_selection(
            args=args,
            source_loaders=source_loaders,
            default_loaders=default_loaders,
            selection_exclusions=selection_exclusions,
        )
        report = _run_pipeline_from_args(
            args=args,
            run_pipeline=run_pipeline,
            source_loaders=skipped_loaders,
            seed_from_existing_output=bool(seed_from_existing_output or skipped_seed),
            selection_exclusions=_dedupe_selection_exclusions(selection_exclusions),
            forced_only_sources=forced_only_sources,
            env_run_id=clean_text(os.environ.get("BALUFFO_FETCH_RUN_ID")),
            env_started_at=clean_text(os.environ.get("BALUFFO_FETCH_STARTED_AT")),
        )
        return _print_pipeline_summary(report)
    finally:
        jobs_registry.restore_studio_source_registry(previous_studio_source_registry)
