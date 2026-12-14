"""GameDevMap active dry-run audit helpers.

Resumable GameDevMap active-source dry-run reporting.

AI boundary owns: GameDevMap active audit dry-run execution, homepage checks, and candidate evidence.
AI boundary implement in: this file for GameDevMap active audit specifics; generic audit runtime stays in active_audit_runtime.
AI boundary search before contracts: GameDevMap parsing/candidates, active audit runtime, and GameDevMap tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused GameDevMap active audit tests.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import (
    UTC as UTC,
)
from datetime import (
    datetime as datetime,
)
from datetime import (
    timedelta as timedelta,
)
from functools import partial
from pathlib import Path
from typing import Any
from urllib.parse import urlparse as urlparse

from src import source_registry as source_registry_module
from src.shared.page_fetch_lifecycle import PageFetchLifecycle
from src.shared.utils import now_iso
from src.source_registry import unique_sources

from . import (
    active_audit_runtime,
    known_dead_boards,
)
from . import (
    audit_ledger as audit_ledger,
)
from . import (
    audit_report_summary as audit_report_summary,
)
from . import (
    browser_recovery as browser_recovery_helpers,
)
from . import (
    directory_page_recovery as directory_recovery_helpers,
)
from . import (
    recovery_url_planner as recovery_url_planner,
)
from .config import DEFAULT_DISCOVERY_CONFIG
from .derived_path_gate import DerivedPathVerdict as _DerivedPathVerdict
from .derived_path_gate import verify_derived_path as _verify_derived_path
from .directory_fetch import (
    fetch_directory_pages,
    resolve_directory_fetch_limits,
)
from .gamedevmap import (
    GAMEDEVMAP_CSV_URL,
    GAMEDEVMAP_INDEX_URL,
    _apply_gamedevmap_provenance,
    _gamedevmap_cache_signature,
    _gamedevmap_config_value,
    parse_gamedevmap_csv,
    select_gamedevmap_representative_rows,
)
from .gamedevmap_active_batch_plumbing import (
    _build_gamedevmap_active_loop_strategy as _build_gamedevmap_active_loop_strategy,
)
from .gamedevmap_active_batch_plumbing import (
    _build_gamedevmap_subtask_progress_callback as _build_gamedevmap_subtask_progress_callback,
)
from .gamedevmap_active_batch_plumbing import (
    _merge_gamedevmap_active_batch_candidates as _merge_gamedevmap_active_batch_candidates,
)
from .gamedevmap_active_batch_plumbing import (
    _prepare_gamedevmap_active_batch_rows as _prepare_gamedevmap_active_batch_rows,
)
from .gamedevmap_artifact_store import (
    DRY_RUN_SCHEMA_VERSION as DRY_RUN_SCHEMA_VERSION,
)
from .gamedevmap_artifact_store import (
    FAILURE_SAMPLE_LIMIT as FAILURE_SAMPLE_LIMIT,
)
from .gamedevmap_artifact_store import (
    _as_dict as _as_dict,
)
from .gamedevmap_artifact_store import (
    _as_list as _as_list,
)
from .gamedevmap_artifact_store import (
    _gamedevmap_artifact_is_fresh as _gamedevmap_artifact_is_fresh,
)
from .gamedevmap_artifact_store import (
    _gamedevmap_artifact_signature_matches as _gamedevmap_artifact_signature_matches,
)
from .gamedevmap_artifact_store import (
    _initial_artifact as _initial_artifact,
)
from .gamedevmap_artifact_store import (
    _load_browser_recovery_artifact as _load_browser_recovery_artifact,
)
from .gamedevmap_artifact_store import (
    _load_or_initialize_artifact as _load_or_initialize_artifact,
)
from .gamedevmap_artifact_store import (
    _mark_browser_recovery_probe_results as _mark_browser_recovery_probe_results,
)
from .gamedevmap_artifact_store import (
    _merge_browser_recovery_artifact_updates as _merge_browser_recovery_artifact_updates,
)
from .gamedevmap_artifact_store import (
    _safe_int as _safe_int,
)
from .gamedevmap_artifact_store import (
    _summarize_artifact as _summarize_artifact,
)
from .gamedevmap_artifact_store import (
    gamedevmap_active_dry_run_path as gamedevmap_active_dry_run_path,
)
from .gamedevmap_artifact_store import (
    write_homepage_analysis_child_receipt as write_homepage_analysis_child_receipt,
)
from .gamedevmap_artifact_store import (
    write_probe_lifecycle_receipt as write_probe_lifecycle_receipt,
)
from .gamedevmap_recovery_comparison import (
    _classify_lost_recovery as _classify_lost_recovery,
)
from .gamedevmap_recovery_comparison import (
    _index_current_rejections as _index_current_rejections,
)
from .gamedevmap_recovery_comparison import (
    _recovered_active_by_id as _recovered_active_by_id,
)
from .gamedevmap_recovery_comparison import (
    _validated_static_audit_candidate as _validated_static_audit_candidate,
)
from .gamedevmap_recovery_comparison import (
    apply_gamedevmap_lost_recovery_audit as apply_gamedevmap_lost_recovery_audit,
)
from .gamedevmap_recovery_comparison import (
    compare_gamedevmap_recovered_sources as compare_gamedevmap_recovered_sources,
)
from .gamedevmap_recovery_comparison import (
    gamedevmap_audit_report_summary as gamedevmap_audit_report_summary,
)
from .gamedevmap_recovery_comparison import (
    gamedevmap_validated_candidates_from_artifact as gamedevmap_validated_candidates_from_artifact,
)
from .gamedevmap_recovery_queue import (
    PRIMARY_RECOVERY_PATHS as PRIMARY_RECOVERY_PATHS,
)
from .gamedevmap_recovery_queue import (
    SECONDARY_RECOVERY_PATHS as SECONDARY_RECOVERY_PATHS,
)
from .gamedevmap_recovery_queue import (
    SOCIAL_PROFILE_HOSTS as SOCIAL_PROFILE_HOSTS,
)
from .gamedevmap_recovery_queue import (
    THIRD_PARTY_PROFILE_HOSTS as THIRD_PARTY_PROFILE_HOSTS,
)
from .gamedevmap_recovery_queue import (
    _candidate_url_key as _candidate_url_key,
)
from .gamedevmap_recovery_queue import (
    _filter_bad_provider_inferences as _filter_bad_provider_inferences,
)
from .gamedevmap_recovery_queue import (
    _host as _host,
)
from .gamedevmap_recovery_queue import (
    _host_in as _host_in,
)
from .gamedevmap_recovery_queue import (
    _no_careers_reason_detail as _no_careers_reason_detail,
)
from .gamedevmap_recovery_queue import (
    _probe_candidates_async as _probe_candidates_async,
)
from .gamedevmap_recovery_queue import (
    _provider_candidates_from_html_text as _provider_candidates_from_html_text,
)
from .gamedevmap_recovery_queue import (
    _queue_no_careers_recovery as _queue_no_careers_recovery,
)
from .gamedevmap_recovery_queue import (
    _recovery_job_label as _recovery_job_label,
)
from .gamedevmap_recovery_queue import (
    _rendered_page_has_static_job_evidence as _rendered_page_has_static_job_evidence,
)
from .gamedevmap_rejection import (
    _error_text,
    _gamedevmap_probe_failed_rejection,
    _gamedevmap_zero_jobs_rejection,
    _rejection,
    _row_url,
)
from .gamedevmap_rejection import (
    _normalize_failure_bucket as _normalize_failure_bucket,
)
from .gamedevmap_rerun import (
    _parse_rerun_reasons,
    _prune_rerun_rejections,
    _select_rerun_rows,
)
from .homepage_analysis_child import (
    HomepageAnalysisChild as HomepageAnalysisChild,
)
from .io_runtime import endpoint_url as endpoint_url
from .page_analysis import analyze_fetched_page
from .page_links import PageLinks, page_links_for
from .page_outcomes import (
    FetchedPageContext,
    PageOutcome,
    PageOutcomeStrategy,
    classify_fetched_page_with_strategy,
    static_page_outcome_builders,
)
from .phase_runtime_receipt import (
    PhaseRuntimeReceipt as PhaseRuntimeReceipt,
)
from .prevalidated_queue_policy import (
    apply_prevalidated_queue_overrides as apply_prevalidated_queue_overrides,
)
from .probe_failure_memory import ProbeFailureMemory as _ProbeFailureMemory
from .probe_failure_memory import store_path as _probe_failure_store_path
from .probe_runtime import (
    ProbeBatchLifecycle as ProbeBatchLifecycle,
)
from .probe_runtime import (
    candidate_id as probe_candidate_id,
)
from .probe_runtime import (
    classify_probe_results,
    rendered_static_probe_result,
)
from .provider_inference_filters import (
    split_bad_provider_inferences as split_bad_provider_inferences,
)
from .recovery_escalation import (
    enqueue_rejected_for_web_search as recovery_escalation_enqueue,
)
from .recovery_escalation import (
    escalate_rejected_rows as recovery_escalation_escalate,
)
from .recovery_escalation import (
    set_escalation_config as recovery_escalation_helpers_set_config,
)
from .recovery_escalation import (
    set_recheck_queue_path as recovery_escalation_helpers_set_recheck_queue_path,
)
from .reporting import emit_log
from .settled_guesses import (
    SettledGuesses as _SettledGuesses,
)
from .settled_guesses import (
    candidate_url as _candidate_url,
)
from .settled_guesses import (
    is_guess_path as _is_guess_path,
)
from .settled_guesses import (
    partition_static_candidates as _partition_static_candidates,
)
from .settled_guesses import (
    probe_key as _probe_key,
)
from .settled_guesses import (
    settled_guesses_from_artifact as _settled_guesses_from_artifact,
)
from .static_candidates import build_known_careers_url_candidate
from .web_search import (
    extract_jobish_links as extract_jobish_links,
)
from .web_search import (
    fetch_text,
    infer_web_candidate,
)
from .web_search import (
    infer_provider_candidates_from_html as infer_provider_candidates_from_html,
)

LAST_GAMEDEVMAP_AUDIT_REPORT_SUMMARY: dict[str, Any] = {}


def latest_gamedevmap_audit_report_summary() -> dict[str, Any]:
    return dict(LAST_GAMEDEVMAP_AUDIT_REPORT_SUMMARY)


def _gamedevmap_recovery_cache_scope(cfg: dict[str, Any]) -> str:
    value = str(cfg.get("activeAuditRecoveryCacheScope") or "run").strip().lower()
    return "batch" if value == "batch" else "run"


def _with_batch_scoped_recovery_cache(
    recovery_cache: dict[str, dict[str, Any]],
    callback: Callable[[dict[str, Any]], None] | None,
) -> Callable[[dict[str, Any]], None]:
    """Clear recovery bodies between batches while preserving wave-local reuse."""

    def progress_with_cache_scope(progress: dict[str, Any]) -> None:
        if str(progress.get("phase") or "") == "batch_start":
            recovery_cache.clear()
        if callback is not None:
            callback(progress)

    return progress_with_cache_scope


def _browser_queue_quarantine_index() -> dict[str, dict[str, Any]]:
    """Probe-failure quarantine the browser lane must respect, best effort."""
    try:
        memory = _ProbeFailureMemory(
            _probe_failure_store_path(Path(source_registry_module.ACTIVE_PATH).parent)
        )
        return memory.quarantine_index()
    except (OSError, TypeError, ValueError):
        return {}


_DERIVED_PATH_SETTLED_LIMIT = 200


def _remember_dropped_derived_path(browser_recovery: dict[str, Any], key: str) -> None:
    rows = browser_recovery.get("derivedPathSettled")
    keys = [str(item) for item in rows if str(item)] if isinstance(rows, list) else []
    if key and key not in keys:
        keys.append(key)
    browser_recovery["derivedPathSettled"] = keys[-_DERIVED_PATH_SETTLED_LIMIT:]


def _gate_browser_static_candidates(
    static_candidates: list[dict[str, Any]],
    *,
    browser_recovery: dict[str, Any],
    settled: _SettledGuesses,
    verify: Callable[[str], _DerivedPathVerdict] | None = None,
    verified_keys: set[str] | None = None,
) -> None:
    """Keep platform profiles, settled guesses and unverified guesses out of the lane.

    A guessed path is fetched once before it can become a probe. Only a real page
    keeps it; a 404/410, a block, another 4xx or a redirect to another host drops it
    and remembers the key, so no later wave probes it again. A kept key is remembered
    for this run too, so two rows on one path cost one verification fetch.
    """
    kept_keys = verified_keys if verified_keys is not None else set()
    kept, hosted_profile_skips, settled_guess_skips = _partition_static_candidates(
        static_candidates, settled=settled
    )
    verified = 0
    dropped = 0
    final: list[dict[str, Any]] = []
    for row in kept:
        url = _candidate_url(row)
        if verify is not None and _is_guess_path(url):
            key = _probe_key(url)
            if key and key in kept_keys:
                verified += 1
                final.append(row)
                continue
            verdict = verify(url)
            if not verdict.keep:
                dropped += 1
                if key:
                    settled.url_keys.add(key)
                    _remember_dropped_derived_path(browser_recovery, key)
                reasons = browser_recovery.get("derivedPathDropReasons")
                reason_counts = dict(reasons) if isinstance(reasons, dict) else {}
                if verdict.reason:
                    reason_counts[verdict.reason] = int(reason_counts.get(verdict.reason) or 0) + 1
                browser_recovery["derivedPathDropReasons"] = reason_counts
                continue
            verified += 1
            if key:
                kept_keys.add(key)
        final.append(row)
    static_candidates[:] = final
    # Written even at zero: an operator reads "0 verified, 0 dropped" as proof the
    # rule ran and found nothing, not as a missing field.
    for name, value in (
        ("hostedProfileSkipped", hosted_profile_skips),
        ("settledGuessSkipped", settled_guess_skips),
        ("derivedPathVerified", verified),
        ("derivedPathDropped", dropped),
    ):
        browser_recovery[name] = int(browser_recovery.get(name) or 0) + value


def _analyze_browser_recovery_fetches(
    *,
    fetch_results: list[tuple[dict[str, Any], str, str, int]],
    cfg: dict[str, Any],
    browser_recovery: dict[str, Any],
    processed: set[str],
    settled: _SettledGuesses | None = None,
    verify: Callable[[str], _DerivedPathVerdict] | None = None,
    verified_keys: set[str] | None = None,
) -> tuple[
    list[dict[str, Any]],
    list[dict[str, Any]],
    list[tuple[dict[str, Any], bool, int, str, int]],
]:
    index_url = str(cfg.get("indexUrl") or GAMEDEVMAP_INDEX_URL)

    def _handle_failure(
        row: dict[str, Any],
        source_url: str,
        error: str,
        _browser_recovery: dict[str, Any],
    ) -> list[dict[str, Any]]:
        return [
            _rejection(
                reason="no_careers_evidence",
                row={"studio": row.get("studio"), "url": source_url},
                error=error,
                reason_detail="browser_recovery_fetch_failed",
                failure_bucket="technical_failure",
            )
        ]

    def _analyze_success(
        row: dict[str, Any],
        source_url: str,
        html: str,
    ) -> browser_recovery_helpers.BrowserRecoveryPageAnalysis:
        provider_candidates: list[dict[str, Any]] = []
        static_candidates: list[dict[str, Any]] = []
        row_payload = {
            "studio": row.get("studio"),
            "url": source_url,
            "sourceDirectoryEntryUrl": row.get("sourceDirectoryEntryUrl"),
        }
        # P5: run the full page outcome first. Its own provider inference (inside
        # _gamedevmap_page_outcome) runs the same pure function that
        # _provider_candidates_from_html_text would run, so a further separate pass is
        # redundant on a page that yields no candidates. When the outcome found none we
        # skip the redundant pass A (per-page no-candidate CPU cleanup); a candidate
        # page still runs it for its distinct provenance, and a page that grows past
        # _append_analyzed_candidates' 1MB truncation still runs it so the outcome's
        # truncated view can never hide a provider URL the full html found. On a
        # candidate page pass A's rows are prepended so the assembled order is
        # unchanged (pass A rows, then the outcome's provider rows).
        outcome_providers: list[dict[str, Any]] = []
        found_candidates = _append_analyzed_candidates(
            page_url=source_url,
            html=html,
            row=row_payload,
            index_url=index_url,
            recovery_source="browser_rendered_homepage",
            provider_candidates=outcome_providers,
            static_candidates=static_candidates,
        )
        if found_candidates or len(html) > 1_000_000:
            provider_candidates.extend(
                _provider_candidates_from_html_text(
                    row=row_payload,
                    page_url=source_url,
                    html=html,
                    index_url=index_url,
                )
            )
        provider_candidates.extend(outcome_providers)
        _gate_browser_static_candidates(
            static_candidates,
            browser_recovery=browser_recovery,
            settled=settled or _SettledGuesses(),
            verify=verify,
            verified_keys=verified_keys,
        )
        return browser_recovery_helpers.BrowserRecoveryPageAnalysis(
            all_candidates=[*provider_candidates, *static_candidates],
            rendered_static_candidates=static_candidates,
        )

    def _finalize_candidates(
        candidates: list[dict[str, Any]],
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        return _filter_bad_provider_inferences(unique_sources(candidates))

    analysis = browser_recovery_helpers.analyze_browser_recovery_fetch_results(
        fetch_results=fetch_results,
        browser_recovery=browser_recovery,
        processed=processed,
        analyze_success=_analyze_success,
        handle_fetch_failure=_handle_failure,
        rendered_static_probe_result=lambda candidate, rendered_url, rendered_html: (
            rendered_static_probe_result(
                candidate,
                rendered_url=rendered_url,
                rendered_html=rendered_html,
            )
        ),
        finalize_candidates=_finalize_candidates,
    )
    return (
        analysis.all_candidates,
        list(analysis.rejected_rows or []),
        analysis.rendered_probe_results,
    )


def _analyze_browser_recovery_batch(
    cfg: dict[str, Any],
    *,
    settled: _SettledGuesses | None = None,
    verify: Callable[[str], _DerivedPathVerdict] | None = None,
):
    verified_keys: set[str] = set()

    def _analyze(
        fetch_results: list[tuple[dict[str, Any], str, str, int]],
        browser_recovery: dict[str, Any],
        processed: set[str],
    ) -> browser_recovery_helpers.BrowserRecoveryAnalysis:
        all_candidates, rejected, rendered_probe_results = _analyze_browser_recovery_fetches(
            fetch_results=fetch_results,
            cfg=cfg,
            browser_recovery=browser_recovery,
            processed=processed,
            settled=settled,
            verify=verify,
            verified_keys=verified_keys,
        )
        return browser_recovery_helpers.BrowserRecoveryAnalysis(
            all_candidates=all_candidates,
            rendered_probe_results=rendered_probe_results,
            rejected_rows=rejected,
        )

    return _analyze


def run_gamedevmap_browser_recovery(
    *,
    timeout_s: int,
    config: dict[str, Any] | None = None,
    fetcher=fetch_text,
    output_path: Path | None = None,
    run_id: str = "",
    started_at: str = "",
    browser_fetcher=None,
    max_rows: int | None = None,
    batch_observer: Callable[[Any], None] | None = None,
    path_resolver: Callable[..., tuple[str, int, str]] | None = None,
) -> dict[str, Any]:
    """Process one bounded wave of the saved browser queue, then save the artifact.

    `max_rows` overrides the configured wave limit for the caller's own budget, and
    `batch_observer` receives the finished assembly (selected rows, fetch results and
    probe results) so a caller can count what the wave really did without guessing.
    """
    cfg = dict(
        _gamedevmap_config_value(config, "gamedevmap", DEFAULT_DISCOVERY_CONFIG["gamedevmap"])
    )
    output_path = output_path or gamedevmap_active_dry_run_path()
    artifact = _load_browser_recovery_artifact(
        output_path=output_path,
        cfg=cfg,
        timeout_s=timeout_s,
        run_id=run_id,
        started_at=started_at,
    )
    browser_fetcher = browser_fetcher or browser_recovery_helpers.default_browser_fetcher()
    browser_recovery = _as_dict(artifact.get("browserRecovery"))
    settled = _settled_guesses_from_artifact(
        artifact,
        quarantine_index=_browser_queue_quarantine_index(),
    )
    candidates = [dict(row) for row in _as_list(artifact.get("browserRecoveryCandidates"))]
    limit = (
        max(0, int(max_rows))
        if max_rows is not None
        else max(0, int(cfg.get("activeAuditBrowserRecoveryLimit") or 0))
    )
    concurrency = max(1, int(cfg.get("activeAuditBrowserRecoveryConcurrency") or 2))
    browser_timeout_s = max(
        1,
        min(max(1, int(timeout_s)), int(cfg.get("activeAuditBrowserRecoveryTimeoutSeconds") or 15)),
    )
    assembly = browser_recovery_helpers.run_browser_recovery_assembly(
        rows=candidates,
        browser_recovery=browser_recovery,
        timeout_s=browser_timeout_s,
        fetcher=fetcher,
        browser_fetcher=browser_fetcher,
        concurrency=concurrency,
        analyze_fetches=_analyze_browser_recovery_batch(
            cfg,
            settled=settled,
            verify=lambda url: _verify_derived_path(
                url, timeout_s=browser_timeout_s, resolver=path_resolver
            ),
        ),
        merge_artifact_updates=lambda batch, combined_probe_results: (
            _merge_browser_recovery_artifact_updates(
                artifact=artifact,
                batch=batch,
                combined_probe_results=combined_probe_results,
            )
        ),
        recovered_rows=lambda: _as_list(artifact.get("activeCandidates")),
        recovered_predicate=lambda row: bool(row.get("gamedevmapBrowserRecovery")),
        limit=limit,
        probe_timeout_s=timeout_s,
        emit_log=emit_log,
        log_label="GameDevMap browser recovery",
        mark_probe_results=lambda results, rendered_count: _mark_browser_recovery_probe_results(
            results,
            rendered_count=rendered_count,
        ),
    )
    if batch_observer is not None:
        batch_observer(assembly)
    artifact["browserRecovery"] = browser_recovery
    completed_urls = {
        str(item).strip() for item in _as_list(artifact.get("completedUrls")) if str(item).strip()
    }
    active_audit_runtime.save_updated_active_audit_artifact(
        artifact,
        output_path,
        completed_identities=completed_urls,
        summarize=lambda current, identities: _summarize_artifact(
            current,
            parsed_rows=[],
            representative_rows=[],
            completed_urls=identities,
        ),
    )
    return artifact


def _gamedevmap_page_outcome(
    *,
    page_url: str,
    html: str,
    row: dict[str, Any],
    index_url: str,
    recovery_source: str = "",
    page_links: PageLinks | None = None,
) -> PageOutcome:
    links = page_links_for(html, page_links)
    studio = str(row.get("studio") or "").strip()
    context = FetchedPageContext(
        page_url=page_url,
        html=html,
        studio=studio,
        nl_priority=False,
        discovery_method="gamedevmap",
    )
    provider_rows, explicit_static, generic_static = static_page_outcome_builders(
        name_suffix="GameDevMap",
        evidence_source="gamedevmap",
        evidence_types=(
            ["gamedevmap_careers_url", "gamedevmap_recovery_page"]
            if recovery_source
            else ["gamedevmap_careers_url"]
        ),
        evidence_score=44 if recovery_source else 40,
        enabled_by_default=False,
    )

    def _mark_candidate(candidate: dict[str, Any]) -> dict[str, Any]:
        marked = dict(candidate)
        if recovery_source:
            marked["gamedevmapRecovery"] = True
            marked["gamedevmapRecoverySource"] = recovery_source
        return _apply_gamedevmap_provenance(
            marked,
            row,
            index_url=index_url,
            include_homepage_fetch=True,
        )

    def _provider_rows(
        rows: list[dict[str, Any]],
        outcome_context: FetchedPageContext,
    ) -> list[dict[str, Any]]:
        return [_mark_candidate(candidate) for candidate in provider_rows(rows, outcome_context)]

    def _explicit_static(
        explicit_careers_url: str,
        outcome_context: FetchedPageContext,
    ) -> dict[str, Any]:
        return _mark_candidate(explicit_static(explicit_careers_url, outcome_context))

    def _generic_static(
        candidate: dict[str, Any],
        outcome_context: FetchedPageContext,
    ) -> dict[str, Any]:
        return _mark_candidate(generic_static(candidate, outcome_context))

    return classify_fetched_page_with_strategy(
        context,
        PageOutcomeStrategy(
            provider_rows=_provider_rows,
            explicit_static=_explicit_static,
            generic_static=_generic_static,
            analyze_page=partial(analyze_fetched_page, page_links=links),
        ),
    )


def _append_analyzed_candidates(
    *,
    page_url: str,
    html: str,
    row: dict[str, Any],
    index_url: str,
    recovery_source: str,
    provider_candidates: list[dict[str, Any]],
    static_candidates: list[dict[str, Any]],
    page_links: PageLinks | None = None,
) -> bool:
    if len(html) > 1_000_000:
        html = f"{html[:500_000]}\n{html[-500_000:]}"
    outcome = _gamedevmap_page_outcome(
        page_url=page_url,
        html=html,
        row=row,
        index_url=index_url,
        recovery_source=recovery_source,
        page_links=page_links,
    )
    provider_candidates.extend(outcome.provider_candidates)
    static_candidates.extend(outcome.static_candidates)
    found_candidates = outcome.found_candidates
    if (
        recovery_source == "browser_rendered_homepage"
        and not found_candidates
        and _rendered_page_has_static_job_evidence(page_url, html)
    ):
        static_candidates.append(
            _apply_gamedevmap_provenance(
                build_known_careers_url_candidate(
                    page_url,
                    studio=str(row.get("studio") or "").strip(),
                    name_suffix="GameDevMap",
                    nl_priority=False,
                    discovery_method="gamedevmap",
                    evidence_source="gamedevmap",
                    evidence_types=[
                        "gamedevmap_careers_url",
                        "gamedevmap_browser_rendered_job_links",
                    ],
                    evidence_score=44,
                    enabled_by_default=False,
                    weak_signal=False,
                ),
                row,
                index_url=index_url,
                include_homepage_fetch=True,
            )
        )
        found_candidates = True
    return found_candidates


def _extract_candidates_from_homepages(
    *,
    batch_rows: list[dict[str, Any]],
    homepage_fetch_results: list[dict[str, Any]],
    index_url: str,
) -> tuple[
    list[dict[str, Any]],
    list[dict[str, Any]],
    list[dict[str, Any]],
    list[dict[str, Any]],
    list[dict[str, Any]],
    list[dict[str, Any]],
    int,
]:
    def _infer_direct_provider(row: dict[str, Any]) -> dict[str, Any] | None:
        studio = str(row.get("studio") or "").strip()
        inferred = infer_web_candidate(
            _row_url(row),
            studio,
            nl_priority=False,
            discovery_method="gamedevmap",
        )
        if inferred:
            inferred["careersUrl"] = _row_url(row)
            return _apply_gamedevmap_provenance(
                inferred,
                row,
                index_url=index_url,
                include_direct_url=True,
            )
        return None

    def _fetch_failure_rejection(row: dict[str, Any], result: dict[str, Any]) -> dict[str, Any]:
        return _rejection(
            reason="homepage_fetch_failed",
            row=row,
            error=_error_text(result),
            reason_detail="homepage_fetch_failed",
        )

    # The no-candidate handler runs immediately after this page's analysis, on the same body
    # object. Holding that body beside its index keeps one scan for both halves of the page; the
    # entry is dropped here when the page found candidates, and popped by its consumer otherwise.
    page_links_by_body: dict[int, tuple[str, PageLinks]] = {}

    def _analyze_homepage(
        row: dict[str, Any], target_url: str, html: str
    ) -> active_audit_runtime.HomepagePageOutcome:
        links = PageLinks(html)
        outcome = _gamedevmap_page_outcome(
            page_url=target_url,
            html=html,
            row=row,
            index_url=index_url,
            page_links=links,
        )
        if outcome.found_candidates:
            page_links_by_body.pop(id(html), None)
        else:
            page_links_by_body[id(html)] = (html, links)
        return active_audit_runtime.HomepagePageOutcome(
            provider_candidates=outcome.provider_candidates,
            static_candidates=outcome.static_candidates,
            found_candidates=outcome.found_candidates,
        )

    def _handle_no_candidate(
        row: dict[str, Any], target_url: str, html: str
    ) -> active_audit_runtime.NoCandidateOutcome:
        # This handler is only reached when the page outcome found no candidates, and
        # `classify_fetched_page` reports that only after `analyze_fetched_page` ran this same
        # provider inference on this same html and studio and returned no rows (its provider rows
        # pass through unfiltered). The queue's own pass would re-run it to find nothing again —
        # measured on a production arm at 5,874 calls / 15.3 s, 0 of them non-empty — and it
        # computed this same reason detail a second time (8.5 s beside this call's 8.6 s). So the
        # detail is computed once here and handed down, and the queue is told its pass is covered.
        # The analysis's link index is reused here too: reason detail and both recovery waves used
        # to rescan this body seven more times for hrefs.
        cached = page_links_by_body.pop(id(html), None)
        links = cached[1] if cached is not None and cached[0] is html else PageLinks(html)
        detail = _no_careers_reason_detail(target_url, html, page_links=links)
        provider_candidates: list[dict[str, Any]] = []
        primary_recovery_jobs: list[dict[str, Any]] = []
        secondary_recovery_jobs: list[dict[str, Any]] = []
        browser_recovery_candidates: list[dict[str, Any]] = []
        queued = _queue_no_careers_recovery(
            row=row,
            target_url=target_url,
            html=html,
            index_url=index_url,
            provider_candidates=provider_candidates,
            primary_recovery_jobs=primary_recovery_jobs,
            secondary_recovery_jobs=secondary_recovery_jobs,
            browser_recovery_candidates=browser_recovery_candidates,
            reason_detail=detail,
            provider_pass_done=True,
            page_links=links,
        )
        rejected_rows: list[dict[str, Any]] = []
        if not queued:
            rejected_rows.append(
                _rejection(
                    reason="no_careers_evidence",
                    row=row,
                    reason_detail=detail,
                )
            )
        return active_audit_runtime.NoCandidateOutcome(
            provider_candidates=provider_candidates,
            rejected_rows=rejected_rows,
            primary_recovery_jobs=primary_recovery_jobs,
            secondary_recovery_jobs=secondary_recovery_jobs,
            browser_recovery_candidates=browser_recovery_candidates,
        )

    result = active_audit_runtime.run_active_homepage_batch(
        batch_rows=batch_rows,
        homepage_fetch_results=homepage_fetch_results,
        row_url=_row_url,
        infer_direct_provider=_infer_direct_provider,
        fetch_failure_rejection=_fetch_failure_rejection,
        analyze_homepage=_analyze_homepage,
        handle_no_candidate=_handle_no_candidate,
    )

    return (
        result.provider_candidates,
        result.static_candidates,
        result.rejected_rows,
        result.primary_recovery_jobs,
        result.secondary_recovery_jobs,
        result.browser_recovery_candidates,
        result.homepages_fetched,
    )


def _apply_recovery_payload_to_group(
    *,
    payload: dict[str, Any],
    result: dict[str, Any],
    grouped: dict[str, dict[str, Any]],
    index_url: str,
    provider_candidates: list[dict[str, Any]],
    static_candidates: list[dict[str, Any]],
) -> str:
    row = _as_dict(payload.get("row"))
    homepage_url = str(payload.get("homepageUrl") or _row_url(row)).strip()
    group = grouped.setdefault(
        homepage_url,
        {
            "row": row,
            "reasonDetail": str(payload.get("homepageReasonDetail") or ""),
            "attempts": 0,
            "fetched": 0,
            "candidates": 0,
            "failures": 0,
        },
    )
    group["attempts"] = _safe_int(group.get("attempts")) + 1
    if not bool(result.get("ok")):
        group["failures"] = _safe_int(group.get("failures")) + 1
        return ""
    group["fetched"] = _safe_int(group.get("fetched")) + 1
    before = len(provider_candidates) + len(static_candidates)
    found = _append_analyzed_candidates(
        page_url=str(result.get("url") or "").strip(),
        html=str(result.get("text") or ""),
        row=row,
        index_url=index_url,
        recovery_source=str(payload.get("recoverySource") or "same_party_recovery_url"),
        provider_candidates=provider_candidates,
        static_candidates=static_candidates,
    )
    if not found:
        return ""
    group["candidates"] = _safe_int(group.get("candidates")) + (
        len(provider_candidates) + len(static_candidates) - before
    )
    return homepage_url


def _apply_recovery_results(
    *,
    recovery_fetch_results: list[dict[str, Any]],
    index_url: str,
    grouped: dict[str, dict[str, Any]] | None = None,
    finalize: bool = True,
    progress_label: str = "",
    progress_callback: Callable[[dict[str, Any]], None] | None = None,
) -> tuple[
    list[dict[str, Any]],
    list[dict[str, Any]],
    list[dict[str, Any]],
    list[dict[str, Any]],
    int,
    dict[str, dict[str, Any]],
    set[str],
]:
    def apply_payload(
        payload: dict[str, Any],
        result: dict[str, Any],
        grouped_rows: dict[str, dict[str, Any]],
        provider_candidates: list[dict[str, Any]],
        static_candidates: list[dict[str, Any]],
    ) -> str:
        return _apply_recovery_payload_to_group(
            payload=payload,
            result=result,
            grouped=grouped_rows,
            index_url=index_url,
            provider_candidates=provider_candidates,
            static_candidates=static_candidates,
        )

    def finalize_group(group: dict[str, Any]) -> list[dict[str, Any]]:
        if _safe_int(group.get("candidates")) > 0:
            return []
        detail = "recovery_pages_no_jobs"
        if _safe_int(group.get("fetched")) == 0 and _safe_int(group.get("failures")) > 0:
            detail = "recovery_fetch_failed"
        return [
            _rejection(
                reason="no_careers_evidence",
                row=_as_dict(group.get("row")),
                reason_detail=detail,
            )
        ]

    output = active_audit_runtime.apply_active_audit_recovery_fetch_results(
        recovery_fetch_results,
        grouped=grouped,
        finalize=finalize,
        apply_payload=apply_payload,
        finalize_group=finalize_group,
        progress_label=progress_label,
        progress_callback=progress_callback,
    )

    return (
        output.provider_candidates,
        output.static_candidates,
        output.rejected_rows,
        output.failures,
        output.pages_fetched,
        output.grouped_state,
        output.recovered_homepages,
    )


def _fetch_gamedevmap_active_homepages(
    rows: list[dict[str, Any]],
    *,
    timeout_s: int,
    fetcher,
    total_concurrency: int,
    per_host_concurrency: int,
    progress_callback: Callable[[dict[str, Any]], None] | None = None,
    receipt: PhaseRuntimeReceipt | None = None,
    page_fetch_lifecycle: PageFetchLifecycle | None = None,
) -> list[dict[str, Any]]:
    return fetch_directory_pages(
        timeout_s,
        [
            {
                "url": _row_url(row),
                "payload": row,
                "name": _row_url(row),
                "adapter": "gamedevmap",
                "failureStage": "homepage_fetch",
            }
            for row in rows
        ],
        fetcher=fetcher,
        total_concurrency=total_concurrency,
        per_host_concurrency=per_host_concurrency,
        progress_label="GameDevMap active dry run homepage fetch",
        emit_progress_log=False,
        receipt=receipt,
        page_fetch_lifecycle=page_fetch_lifecycle,
        progress_callback=(
            (
                lambda progress: progress_callback(
                    {
                        "phase": "homepage_fetch",
                        "phaseLabel": "Fetching studio homepages",
                        "phaseCompleted": progress.get("completed"),
                        "phaseTotal": progress.get("total"),
                    }
                )
            )
            if progress_callback is not None
            else None
        ),
    )


def _analyze_gamedevmap_active_homepages(
    homepage_fetch_results: list[dict[str, Any]],
    *,
    index_url: str,
) -> active_audit_runtime.ActiveHomepageBatchResult:
    (
        provider_rows,
        static_rows,
        rejected_rows,
        primary_recovery_jobs,
        secondary_recovery_jobs,
        browser_recovery_rows,
        homepages_fetched,
    ) = _extract_candidates_from_homepages(
        batch_rows=[],
        homepage_fetch_results=homepage_fetch_results,
        index_url=index_url,
    )
    return active_audit_runtime.ActiveHomepageBatchResult(
        provider_candidates=provider_rows,
        static_candidates=static_rows,
        rejected_rows=rejected_rows,
        primary_recovery_jobs=primary_recovery_jobs,
        secondary_recovery_jobs=secondary_recovery_jobs,
        browser_recovery_candidates=browser_recovery_rows,
        homepages_fetched=homepages_fetched,
    )


def _gamedevmap_recovery_fetch_phase(progress_label: str) -> str:
    """Which recovery wave a fetch label belongs to -- one spelling, used by progress and receipts."""
    return (
        "recovery_wave2_fetch"
        if "wave 2" in str(progress_label or "").lower()
        else "recovery_wave1_fetch"
    )


def _gamedevmap_recovery_analysis_phase(progress_label: str) -> str:
    """The analysis half of the same wave, so a run's CPU receipt names where the parsing went."""
    return (
        "recovery_wave2_analysis"
        if "wave 2" in str(progress_label or "").lower()
        else "recovery_wave1_analysis"
    )


def _fetch_gamedevmap_active_recovery(
    jobs: list[dict[str, Any]],
    progress_label: str,
    *,
    timeout_s: int,
    fetcher,
    total_concurrency: int,
    per_host_concurrency: int,
    recovery_cache: dict[str, dict[str, Any]],
    progress_callback: Callable[[dict[str, Any]], None] | None = None,
    receipt: PhaseRuntimeReceipt | None = None,
    page_fetch_lifecycles: list[PageFetchLifecycle] | None = None,
) -> active_audit_runtime.ActiveAuditRecoveryFetchResult:
    phase = _gamedevmap_recovery_fetch_phase(progress_label)
    results, unique_jobs, network_jobs = directory_recovery_helpers.fetch_recovery_jobs(
        timeout_s,
        jobs,
        fetcher=fetcher,
        total_concurrency=total_concurrency,
        per_host_concurrency=per_host_concurrency,
        progress_label=progress_label,
        recovery_cache=recovery_cache,
        page_fetch_lifecycles=page_fetch_lifecycles,
        # PhaseRuntimeReceipt stays on the injected fetcher boundary; PageFetchLifecycle is passed
        # how many jobs actually reach it, and `fetch_pages_batched` is what counts those lanes.
        fetch_pages=(
            partial(fetch_directory_pages, receipt=receipt)
            if receipt is not None
            else fetch_directory_pages
        ),
        progress_callback=(
            (
                lambda progress: progress_callback(
                    {
                        "phase": phase,
                        "phaseLabel": progress_label,
                        "phaseCompleted": progress.get("completed"),
                        "phaseTotal": progress.get("total"),
                    }
                )
            )
            if progress_callback is not None
            else None
        ),
    )
    return active_audit_runtime.ActiveAuditRecoveryFetchResult(
        results=results,
        unique_jobs=unique_jobs,
        network_jobs=network_jobs,
    )


def _apply_gamedevmap_active_recovery(
    recovery_fetch_results: list[dict[str, Any]],
    grouped: dict[str, Any] | None,
    finalize: bool,
    progress_label: str,
    *,
    index_url: str,
    progress_callback: Callable[[dict[str, Any]], None] | None = None,
) -> active_audit_runtime.ActiveAuditRecoveryApplicationResult:
    phase = _gamedevmap_recovery_analysis_phase(progress_label)
    (
        recovery_provider_rows,
        recovery_static_rows,
        recovery_rejected_rows,
        recovery_failures,
        recovery_pages_fetched,
        recovery_groups,
        recovered_homepages,
    ) = _apply_recovery_results(
        recovery_fetch_results=recovery_fetch_results,
        index_url=index_url,
        grouped=grouped,
        finalize=finalize,
        progress_label=progress_label,
        progress_callback=(
            (
                lambda progress: progress_callback(
                    {
                        "phase": phase,
                        "phaseLabel": progress_label,
                        "phaseCompleted": progress.get("completed"),
                        "phaseTotal": progress.get("total"),
                        "recoveryPayloads": progress.get("payloads"),
                    }
                )
            )
            if progress_callback is not None
            else None
        ),
    )
    escalated_rows, recovery_rejected_rows = recovery_escalation_escalate(recovery_rejected_rows)
    recovery_escalation_enqueue(recovery_rejected_rows)
    recovery_provider_rows = unique_sources([*recovery_provider_rows, *escalated_rows])
    return active_audit_runtime.ActiveAuditRecoveryApplicationResult(
        provider_candidates=recovery_provider_rows,
        static_candidates=recovery_static_rows,
        rejected_rows=recovery_rejected_rows,
        failures=recovery_failures,
        pages_fetched=recovery_pages_fetched,
        grouped_state=recovery_groups,
        recovered_homepages=recovered_homepages,
    )


def _build_gamedevmap_active_batch_strategy(
    *,
    artifact: dict[str, Any],
    index_url: str,
    timeout_s: int,
    fetcher,
    known_dead_memo: dict[str, dict[str, Any]] | None = None,
    known_dead_memo_path: Path | None = None,
    homepage_fetch_concurrency: int,
    per_host_concurrency: int,
    recovery_timeout_s: int,
    recovery_fetch_concurrency: int,
    recovery_per_host_concurrency: int,
    recovery_cache: dict[str, dict[str, Any]],
    probe_lifecycles: list[ProbeBatchLifecycle] | None = None,
    phase_receipts: list[PhaseRuntimeReceipt] | None = None,
    progress_callback: Callable[[dict[str, Any]], None] | None = None,
    page_fetch_lifecycles: list[PageFetchLifecycle] | None = None,
    analysis_child: HomepageAnalysisChild | None = None,
) -> active_audit_runtime.ActiveAuditBatchStrategy:
    # One receipt per batch, kept live: the deferred client close lands after the batch returns, so
    # the object is read again when the artifact is written rather than only at the batch's exit.
    receipts = probe_lifecycles if probe_lifecycles is not None else []
    # The run-wide CPU/lane receipts, and the current batch's slice of them. The runtime drains the
    # slice at the end of a batch's head and again at the end of its tail -- two drains rather than
    # one, because a pipelined loop starts the next batch's head before this batch's tail -- so what
    # the drain returns is exactly the phases the batch has run since the previous boundary.
    all_phase_receipts = phase_receipts if phase_receipts is not None else []
    all_page_fetch_lifecycles = page_fetch_lifecycles if page_fetch_lifecycles is not None else []
    batch_phase_receipts: list[PhaseRuntimeReceipt] = []

    def _run_phase(phase: str, call: Callable[[PhaseRuntimeReceipt], Any]) -> Any:
        """Run one lane phase with its receipt: wall and CPU here, lanes from the fetches below."""
        receipt = PhaseRuntimeReceipt(phase=phase)
        try:
            return call(receipt)
        finally:
            receipt.finish()
            batch_phase_receipts.append(receipt)
            all_phase_receipts.append(receipt)

    # The homepage analysis, when a worker is wired: `analysis_start` hands the batch over without
    # waiting, and `analysis_collect` picks the result up in the batch's tail -- a whole next-batch
    # fetch later. The phase receipt covers the collect, so it measures what the phase cost *this*
    # process: in the sequential path that is the analysis itself, and deferred it is the wait plus
    # the decode. The worker's own wall and CPU, the hand-off and the wait are in the transport's
    # receipt, published beside the artifact so the phase's real cost is never read from the
    # parent's share alone.
    analysis_start_hook: Callable[[list[dict[str, Any]]], Any] | None = None
    analysis_collect_hook: Callable[[Any], Any] | None = None
    if analysis_child is not None:
        # The hand-off is not the phase: between it and the collect sit the rest of the batch's tail
        # and the next batch's head, and a receipt created at the hand-off would report that whole
        # span as `homepage_analysis` -- measured live, 95 s of "analysis" per batch in an 831 s arm
        # whose real phase cost was 113 s in total. So the receipt is created where the parent is
        # actually inside the phase, at the collect, exactly as the inline path does it, and the
        # wait it could not hide is what `childWallS`/`parentWaitS` in the worker's receipt say.
        def _analysis_collect(handle: Any) -> Any:
            return _run_phase(
                "homepage_analysis",
                lambda _receipt: analysis_child.collect(handle),
            )

        analysis_start_hook = analysis_child.start
        analysis_collect_hook = _analysis_collect

    def _prepare_rows(rows: list[dict[str, Any]]) -> Any:
        # The batch's first phase, and the receipt that covers the inference itself: where the
        # batch's first CPU goes.
        return _run_phase(
            "direct_inference",
            lambda _receipt: _prepare_gamedevmap_active_batch_rows(rows, index_url=index_url),
        )

    def _drain_batch_phase_receipts() -> list[dict[str, Any]]:
        drained = [receipt.snapshot() for receipt in batch_phase_receipts]
        batch_phase_receipts.clear()
        return drained

    def _probe_with_lifecycle(all_candidates: list[dict[str, Any]]) -> Any:
        receipt = ProbeBatchLifecycle()
        receipts.append(receipt)
        memo = known_dead_memo if known_dead_memo is not None else {}
        return _run_phase(
            "probe",
            lambda phase_receipt: asyncio.run(
                known_dead_boards.probe_with_known_dead(
                    all_candidates,
                    memo,
                    probe=lambda rows: _probe_candidates_async(
                        rows,
                        timeout_s=timeout_s,
                        fetcher=fetcher,
                        lifecycle=receipt,
                        receipt=phase_receipt,
                    ),
                    memo_path=known_dead_memo_path,
                )
            ),
        )

    def _merge_candidates(
        direct_provider_rows: list[dict[str, Any]],
        provider_rows: list[dict[str, Any]],
        static_rows: list[dict[str, Any]],
        recovery_provider_rows: list[dict[str, Any]],
        recovery_static_rows: list[dict[str, Any]],
    ) -> Any:
        return _run_phase(
            "merge",
            lambda _receipt: _merge_gamedevmap_active_batch_candidates(
                direct_provider_rows,
                provider_rows,
                static_rows,
                recovery_provider_rows,
                recovery_static_rows,
            ),
        )

    def _latest_receipt() -> dict[str, Any]:
        return receipts[-1].snapshot() if receipts else {}

    def _new_page_fetch_lifecycle(phase: str) -> PageFetchLifecycle:
        lifecycle = PageFetchLifecycle(source="gamedevmap", phase=phase)
        all_page_fetch_lifecycles.append(lifecycle)
        return lifecycle

    return active_audit_runtime.build_active_audit_batch_strategy(
        prepare_rows=_prepare_rows,
        fetch_homepages=lambda rows: _run_phase(
            "homepage_fetch",
            lambda receipt: _fetch_gamedevmap_active_homepages(
                rows,
                timeout_s=timeout_s,
                fetcher=fetcher,
                total_concurrency=homepage_fetch_concurrency,
                per_host_concurrency=per_host_concurrency,
                progress_callback=progress_callback,
                receipt=receipt,
                page_fetch_lifecycle=(
                    _new_page_fetch_lifecycle("homepage_fetch") if rows else None
                ),
            ),
        ),
        analyze_homepages=lambda results: _run_phase(
            "homepage_analysis",
            lambda _receipt: _analyze_gamedevmap_active_homepages(results, index_url=index_url),
        ),
        analysis_start=analysis_start_hook,
        analysis_collect=analysis_collect_hook,
        fetch_recovery=lambda jobs, label: _run_phase(
            _gamedevmap_recovery_fetch_phase(label),
            lambda receipt: _fetch_gamedevmap_active_recovery(
                jobs,
                label,
                timeout_s=recovery_timeout_s,
                fetcher=fetcher,
                total_concurrency=recovery_fetch_concurrency,
                per_host_concurrency=recovery_per_host_concurrency,
                recovery_cache=recovery_cache,
                progress_callback=progress_callback,
                receipt=receipt,
                page_fetch_lifecycles=all_page_fetch_lifecycles,
            ),
        ),
        apply_recovery=lambda results, grouped, finalize, label: _run_phase(
            _gamedevmap_recovery_analysis_phase(label),
            lambda _receipt: _apply_gamedevmap_active_recovery(
                results,
                grouped,
                finalize,
                label,
                index_url=index_url,
                progress_callback=progress_callback,
            ),
        ),
        recovery_homepage_key=lambda job: str(
            _as_dict(job.get("payload")).get("homepageUrl") or ""
        ).strip(),
        merge_candidates=_merge_candidates,
        merge_artifact_updates=lambda all_candidates, browser_recovery_rows, homepage_failures, recovery_failures, rejected_rows: (
            active_audit_runtime.merge_active_audit_batch_artifact_updates(
                artifact,
                all_candidates=all_candidates,
                browser_recovery_rows=browser_recovery_rows,
                homepage_failures=homepage_failures,
                recovery_failures=recovery_failures,
                rejected_rows=rejected_rows,
                all_candidates_key="allCandidates",
                browser_candidates_key="browserRecoveryCandidates",
                rejected_key="rejectedForActivation",
                unique_rows=unique_sources,
                failure_sample_limit=FAILURE_SAMPLE_LIMIT,
            )
        ),
        update_summary=lambda batch_counts: active_audit_runtime.increment_active_audit_summary(
            artifact,
            batch_counts,
        ),
        probe_candidates=_probe_with_lifecycle,
        probe_lifecycle=_latest_receipt,
        phase_runtime=_drain_batch_phase_receipts,
        apply_probe_results=lambda probe_results: (
            active_audit_runtime.apply_active_audit_probe_results(
                artifact,
                probe_results,
                classify_probe_results=classify_probe_results,
                probe_failed_rejection=_gamedevmap_probe_failed_rejection,
                zero_jobs_rejection=_gamedevmap_zero_jobs_rejection,
                active_key="activeCandidates",
                zero_candidates_key="zeroJobCandidates",
                rejected_key="rejectedForActivation",
                identity_fn=probe_candidate_id,
            )
        ),
        row_identity=_row_url,
        append_timing=lambda batch_timing: active_audit_runtime.append_batch_timing(
            artifact,
            batch_timing,
        ),
        progress_callback=progress_callback,
    )


def run_gamedevmap_active_source_dry_run(
    *,
    timeout_s: int,
    config: dict[str, Any] | None = None,
    fetcher=fetch_text,
    output_path: Path | None = None,
    run_id: str = "",
    started_at: str = "",
    batch_size: int = 1000,
    reset: bool = False,
    max_batches: int = 0,
    rerun_reasons: str | list[str] | tuple[str, ...] | None = None,
    compare_artifact_path: Path | str | None = None,
    progress_callback: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    started = str(started_at or now_iso())
    cfg = dict(
        _gamedevmap_config_value(config, "gamedevmap", DEFAULT_DISCOVERY_CONFIG["gamedevmap"])
    )
    cfg["enabled"] = True
    csv_url = str(cfg.get("csvUrl") or GAMEDEVMAP_CSV_URL).strip() or GAMEDEVMAP_CSV_URL
    index_url = str(cfg.get("indexUrl") or GAMEDEVMAP_INDEX_URL).strip() or GAMEDEVMAP_INDEX_URL
    batch_size = max(1, int(batch_size or 1000))
    max_batches = max(0, int(max_batches or 0))
    parsed_rerun_reasons = set() if reset else _parse_rerun_reasons(rerun_reasons)
    fetch_concurrency, per_host_concurrency = resolve_directory_fetch_limits(cfg)
    homepage_fetch_concurrency = max(
        1, int(cfg.get("activeAuditHomepageFetchConcurrency") or fetch_concurrency)
    )
    recovery_fetch_concurrency = max(
        1, int(cfg.get("activeAuditRecoveryFetchConcurrency") or fetch_concurrency)
    )
    recovery_per_host_concurrency = max(
        1, int(cfg.get("activeAuditRecoveryPerHostConcurrency") or per_host_concurrency)
    )
    recovery_timeout_s = max(
        1,
        min(
            int(timeout_s),
            int(cfg.get("activeAuditRecoveryTimeoutSeconds") or min(int(timeout_s), 5)),
        ),
    )
    output_path = output_path or gamedevmap_active_dry_run_path()
    # The boards a previous run settled with a 404/410 from their own endpoint. Read once per run; the
    # probe entry writes it after each batch that learned something. Beside the artifact, so an
    # isolated data dir gets its own memo and a reset cannot lose the knowledge with the artifact.
    known_dead_memo_path = (
        output_path.parent / known_dead_boards.KNOWN_DEAD_BOARDS_FILENAME
        if known_dead_boards.memo_ttl_days() > 0
        else None
    )
    known_dead_memo = (
        known_dead_boards.load_memo(known_dead_memo_path)
        if known_dead_memo_path is not None
        else {}
    )
    recovery_escalation_helpers_set_recheck_queue_path(
        output_path.parent / "discovery-feed-recheck-queue.json"
    )
    recovery_escalation_helpers_set_config(cfg)

    emit_log("GameDevMap active-source dry run: fetching CSV.")
    csv_text = fetcher(csv_url, timeout_s)
    parsed_rows = parse_gamedevmap_csv(csv_text)
    representative_rows = select_gamedevmap_representative_rows(
        parsed_rows,
        allowed_categories=[
            str(item).strip() for item in (cfg.get("allowedCategories") or []) if str(item).strip()
        ],
        blocked_categories=[
            str(item).strip() for item in (cfg.get("blockedCategories") or []) if str(item).strip()
        ],
        require_ai_reviewed=bool(cfg.get("requireAiReviewed", False)),
        index_url=index_url,
    )
    artifact = _load_or_initialize_artifact(
        output_path,
        reset=reset,
        run_id=run_id,
        started_at=started,
        timeout_s=timeout_s,
        csv_url=csv_url,
        index_url=index_url,
        cfg=cfg,
        batch_size=batch_size,
        fetch_concurrency=fetch_concurrency,
        per_host_concurrency=per_host_concurrency,
        homepage_fetch_concurrency=homepage_fetch_concurrency,
        recovery_fetch_concurrency=recovery_fetch_concurrency,
        recovery_per_host_concurrency=recovery_per_host_concurrency,
        recovery_timeout_s=recovery_timeout_s,
    )
    completed_urls = {
        str(item).strip() for item in _as_list(artifact.get("completedUrls")) if str(item).strip()
    }
    if parsed_rerun_reasons:
        representative_rows, rerun_row_keys = _select_rerun_rows(
            artifact,
            representative_rows,
            parsed_rerun_reasons,
        )
        _prune_rerun_rejections(
            artifact,
            rerun_reasons=parsed_rerun_reasons,
            rerun_row_keys=rerun_row_keys,
        )
        completed_urls = set()
        progress = _as_dict(artifact.get("progress"))
        progress["rerunReasons"] = sorted(parsed_rerun_reasons)
        progress["complete"] = False
        progress["completedUrlsCount"] = 0
        artifact["progress"] = progress

    recovery_cache: dict[str, dict[str, Any]] = {}
    subtask_progress_callback = _build_gamedevmap_subtask_progress_callback(
        artifact=artifact,
        representative_rows=representative_rows,
        completed_urls=completed_urls,
        batch_size=batch_size,
        progress_callback=progress_callback,
    )
    if subtask_progress_callback is not None:
        subtask_progress_callback(
            {
                "phase": "audit_setup",
                "phaseLabel": "Preparing GameDevMap active audit",
                "completed": len(completed_urls),
                "total": len(representative_rows),
                "force": True,
            }
        )
    strategy_progress_callback = subtask_progress_callback
    if _gamedevmap_recovery_cache_scope(cfg) == "batch":
        strategy_progress_callback = _with_batch_scoped_recovery_cache(
            recovery_cache,
            subtask_progress_callback,
        )
    # Shared between the batch strategy (which fills them) and the loop strategy (which reports them
    # in the artifact's summary), so a run's receipts outlive the batch that produced them.
    probe_lifecycles: list[ProbeBatchLifecycle] = []
    phase_receipts: list[PhaseRuntimeReceipt] = []
    page_fetch_lifecycles: list[PageFetchLifecycle] = []
    # The homepage analysis runs in a worker process when one is supported -- the phase is the
    # audit's largest CPU consumer and the fetch waves leave the machine idle, so each batch is
    # analyzed beside the next batch's fetch. Any failure retires the transport and that batch (and
    # every later one) is analyzed here instead, so the audit cannot lose a batch to it.
    analysis_child = HomepageAnalysisChild(
        _analyze_gamedevmap_active_homepages,
        analysis_kwargs={"index_url": index_url},
        log=emit_log,
    )
    try:
        batch_strategy = _build_gamedevmap_active_batch_strategy(
            artifact=artifact,
            index_url=index_url,
            timeout_s=timeout_s,
            fetcher=fetcher,
            known_dead_memo=known_dead_memo,
            known_dead_memo_path=known_dead_memo_path,
            homepage_fetch_concurrency=homepage_fetch_concurrency,
            per_host_concurrency=per_host_concurrency,
            recovery_timeout_s=recovery_timeout_s,
            recovery_fetch_concurrency=recovery_fetch_concurrency,
            recovery_per_host_concurrency=recovery_per_host_concurrency,
            recovery_cache=recovery_cache,
            probe_lifecycles=probe_lifecycles,
            phase_receipts=phase_receipts,
            progress_callback=strategy_progress_callback,
            page_fetch_lifecycles=page_fetch_lifecycles,
            analysis_child=analysis_child,
        )
        loop_strategy = _build_gamedevmap_active_loop_strategy(
            artifact=artifact,
            output_path=output_path,
            parsed_rows=parsed_rows,
            representative_rows=representative_rows,
            completed_urls=completed_urls,
            compare_artifact_path=compare_artifact_path,
            batch_strategy=batch_strategy,
            probe_lifecycles=probe_lifecycles,
            phase_receipts=phase_receipts,
            page_fetch_lifecycles=page_fetch_lifecycles,
            progress_callback=subtask_progress_callback,
        )

        active_audit_runtime.run_active_audit_loop(
            artifact=artifact,
            source_rows=representative_rows,
            completed_identities=completed_urls,
            batch_size=batch_size,
            max_batches=max_batches,
            strategy=loop_strategy,
        )
    finally:
        analysis_child.close()

    # The artifact is tens of MB on a real walk, so the probe-wave receipt the Ops view polls is
    # published beside it. Both come from the same live receipts that filled the artifact's own
    # `summary.probeLifecycle`.

    write_probe_lifecycle_receipt(
        artifact_path=output_path,
        artifact=artifact,
        lifecycles=probe_lifecycles,
    )
    # Where the homepage analysis ran, batch by batch, with the worker's own wall and CPU: the
    # artifact's `homepage_analysis` phase receipt can only speak for the parent's share of a
    # deferred phase, so this is the file a reader measures the phase from.
    write_homepage_analysis_child_receipt(
        artifact_path=output_path,
        artifact=artifact,
        receipt=analysis_child.receipt(),
    )
    emit_log(f"GameDevMap active-source dry run written to {output_path}.")
    if subtask_progress_callback is not None:
        subtask_progress_callback(
            {
                "phase": "audit_complete",
                "phaseLabel": "Completed GameDevMap active audit",
                "completed": len(completed_urls),
                "total": len(representative_rows),
                "force": True,
            }
        )
    return artifact


def _active_audit_ttl_minutes(cfg: dict[str, Any]) -> int:
    raw = cfg.get("activeAuditTtlMinutes", 360)
    try:
        return max(0, int(raw))
    except (TypeError, ValueError):
        return 360


def run_gamedevmap_source_audit(
    *,
    timeout_s: int,
    config: dict[str, Any] | None = None,
    fetcher=fetch_text,
    output_path: Path | None = None,
    run_id: str = "",
    started_at: str = "",
    reset: bool = False,
    max_batches: int | None = None,
    rerun_reasons: str | list[str] | tuple[str, ...] | None = None,
    progress_callback: Callable[[dict[str, Any]], None] | None = None,
) -> tuple[dict[str, Any], bool]:
    cfg = dict(
        _gamedevmap_config_value(config, "gamedevmap", DEFAULT_DISCOVERY_CONFIG["gamedevmap"])
    )
    cfg["enabled"] = True
    output_path = output_path or gamedevmap_active_dry_run_path()
    parsed_rerun_reasons = _parse_rerun_reasons(rerun_reasons)
    batch_size = max(1, int(cfg.get("activeAuditBatchSize") or 1000))
    configured_max_batches = max(0, int(cfg.get("activeAuditMaxBatchesPerDiscoveryRun") or 0))
    effective_max_batches = configured_max_batches if max_batches is None else max(0, max_batches)
    expected_signature = _gamedevmap_cache_signature(cfg)

    def _emit_cache_hit_progress(artifact: dict[str, Any]) -> str:
        if progress_callback is not None:
            summary = _as_dict(artifact.get("summary"))
            completed = _safe_int(summary.get("completedUrls"), 0)
            if completed <= 0:
                completed = len(_as_list(artifact.get("completedUrls")))
            progress_callback(
                {
                    "phaseKey": "scanning_sources",
                    "phaseLabel": "Scanning GameDevMap directory",
                    "targetLabel": "GameDevMap active audit cache hit",
                    "counts": {
                        "subtaskKey": "gamedevmap_active_audit",
                        "subtaskLabel": "GameDevMap active audit",
                        "activeAuditPhase": "cache_hit",
                        "activeAuditCompletedUrls": completed,
                        "activeAuditTotalUrls": completed,
                        "activeAuditBatch": 0,
                        "activeAuditBatchSize": batch_size,
                        "activeAuditCandidates": len(_as_list(artifact.get("allCandidates"))),
                        "activeAuditFailures": len(_as_list(artifact.get("failures"))),
                    },
                    "force": True,
                }
            )
        return f"GameDevMap active-source audit cache hit: {output_path}."

    return active_audit_runtime.run_active_audit_cache(
        reset=reset,
        has_rerun_reasons=bool(parsed_rerun_reasons),
        load_artifact=lambda: source_registry_module.load_json_object(output_path, {}),
        signature_matches=lambda artifact: _gamedevmap_artifact_signature_matches(
            artifact,
            expected_signature=expected_signature,
        ),
        is_fresh=lambda artifact: _gamedevmap_artifact_is_fresh(
            artifact,
            expected_signature=expected_signature,
            ttl_minutes=_active_audit_ttl_minutes(cfg),
        ),
        refresh=lambda effective_reset: run_gamedevmap_active_source_dry_run(
            timeout_s=timeout_s,
            config=config,
            fetcher=fetcher,
            output_path=output_path,
            run_id=run_id,
            started_at=started_at,
            batch_size=batch_size,
            reset=effective_reset,
            max_batches=effective_max_batches,
            rerun_reasons=rerun_reasons,
            progress_callback=progress_callback,
        ),
        cache_hit_log=_emit_cache_hit_progress,
        emit_log_fn=emit_log,
    )


def discover_gamedevmap_audit_candidates(
    timeout_s: int,
    *,
    config: dict[str, Any] | None = None,
    fetcher=fetch_text,
    progress_callback: Callable[[dict[str, Any]], None] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    cfg = dict(
        _gamedevmap_config_value(config, "gamedevmap", DEFAULT_DISCOVERY_CONFIG["gamedevmap"])
    )
    if not bool(cfg.get("enabled")):
        emit_log("GameDevMap directory disabled, skipping.")
        return [], [], []
    artifact, cache_hit = run_gamedevmap_source_audit(
        timeout_s=timeout_s,
        config=config,
        fetcher=fetcher,
        progress_callback=progress_callback,
    )
    provider_candidates, static_candidates = gamedevmap_validated_candidates_from_artifact(
        artifact,
        promote_validated_static=bool(cfg.get("promoteValidatedStatic", True)),
        validated_static_queue_cap=max(0, int(cfg.get("validatedStaticQueueCap") or 0)),
        validated_static_domain_cap=max(0, int(cfg.get("validatedStaticDomainCap") or 0)),
    )
    global LAST_GAMEDEVMAP_AUDIT_REPORT_SUMMARY
    LAST_GAMEDEVMAP_AUDIT_REPORT_SUMMARY = gamedevmap_audit_report_summary(
        artifact,
        cache_hit=cache_hit,
    )
    emit_log(
        "GameDevMap audit candidates: "
        f"provider={len(provider_candidates)}, static={len(static_candidates)}, "
        f"cache={'hit' if cache_hit else 'refresh'}."
    )
    return (
        provider_candidates,
        static_candidates,
        [dict(row) for row in _as_list(artifact.get("failures")) if isinstance(row, dict)],
    )
