"""Jobs pipeline source result assembly helpers.

AI boundary owns: per-source result records, diagnostics aggregation, and source-state report rows.
AI boundary implement in: this file for source result shaping; execution loop and final report writes stay in sibling leaves.
AI boundary search before contracts: pipeline source loop, source reports contracts, fetch-report normalization, and source-state tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused source result tests.
"""

from __future__ import annotations

import inspect
import math
import time
from collections import Counter
from collections.abc import Mapping
from http.client import InvalidURL
from typing import Any

from src.jobs import fetch_counters
from src.jobs.canonicalize import (
    CanonicalNormalizer,
    GoogleSheetsCategoryLinkStatusResolver,
    GoogleSheetsProviderTitleResolver,
)
from src.jobs.common.config import SOURCE_DIAGNOSTICS
from src.jobs.common.taxonomy import (
    FailureBucket,
    classification_context_from_source_detail,
    classify_zero_kept,
    failure_bucket_from_zero_extract_context,
    has_details_broken_signal,
    map_error_to_failure_bucket,
)
from src.jobs.models import CanonicalJob
from src.jobs.pipeline_runtime_summary import update_fetch_work_item_progress
from src.jobs.row_payload import row_payload
from src.jobs.text_utils import clean_text, norm_text
from src.jobs_fetcher_registry import SOURCE_REPORT_META
from src.shared.failure_class import classify_source_failure
from src.shared.json_shapes import as_json_list, as_json_object, json_object_rows
from src.shared.utils import now_iso, parse_iso

from .pipeline_runtime_writers import bind_fetch_text_to_source
from .reporting_summary import format_source_error
from .state_source_records import source_rows_fingerprint

_CANONICAL_DROP_REASON_KEYS = (
    "missing_title",
    "missing_company",
    "missing_job_link",
    "invalid_url",
    "invalid_payload",
    "non_job_static_page",
    "google_sheets_category_row",
)
_GOOGLE_SHEETS_CATEGORY_LINK_STATUS_TIMEOUT_S = 4
# InvalidURL is here because a *source* can carry a malformed URL: observed live, a static
# board's templated detail link (`/careers/" + root + "/moonactive-position?uid=%22...`) reached
# urllib and raised http.client.InvalidURL, which escaped the worker future and killed a
# 2,046-source run at source 1,579. A URL that can never be fetched is a per-source failure
# with a message, exactly like a timeout -- not a reason to abandon the remaining 467 boards.
#
# The tuple is no longer the catch set: this boundary catches every Exception, because an
# adapter's KeyError or AttributeError killed a run the same way. The list now only decides
# whether the report keeps its old message shape or names the exception class.
_EXPECTED_SOURCE_OPERATION_EXCEPTIONS = (
    OSError,
    RuntimeError,
    TimeoutError,
    ValueError,
    InvalidURL,
)


class _SourceExecutionFailure(RuntimeError):
    """Expected per-source loader/canonicalizer failure safe to report as source error."""


def _source_execution_failure(exc: Exception) -> _SourceExecutionFailure:
    """Convert any per-source operation failure into the reportable source error.

    The loader and canonicalizer boundaries catch every ``Exception``: one adapter's bug
    must fail its own source, never the run. Expected transport/parse failures keep their
    message; anything else carries its type so the report names the bug class instead of
    reading like a timeout.
    """
    if isinstance(exc, _EXPECTED_SOURCE_OPERATION_EXCEPTIONS):
        return _SourceExecutionFailure(str(exc))
    return _SourceExecutionFailure(f"unexpected {type(exc).__name__}: {exc}")


def _source_counted_fetch_text(fetch_text: Any, source_name: str, counters: Any) -> Any:
    """Bind a gate limiter to its source, then count attempts through it.

    Binding has to come first: the limiter resolves its source from the calling
    thread, and the batch pool a static lane fetches from has no thread-local source,
    so the bound view is what keeps those waits booked instead of dropped.
    """
    return fetch_counters.wrap_fetch_text(
        bind_fetch_text_to_source(fetch_text, source_name), counters
    )


def _build_loader_kwargs(
    *,
    name: str,
    adapter_name: str,
    config: Any,
    fetch_text_limited: Any,
    fetch_text_static_limited: Any,
    static_listing_async_fetch: Any,
    source_state_rows: Any,
    guarded_try_playwright: Any,
    guarded_try_playwright_json: Any = None,
) -> dict[str, Any]:
    loader_kwargs: dict[str, Any] = {
        "fetch_text": fetch_text_limited,
        "timeout_s": config.timeout_s,
        "retries": config.retries,
        "backoff_s": config.backoff_s,
        "source_state_rows": source_state_rows,
        "force_refresh_all": config.force_refresh_all,
    }
    if adapter_name == "static":
        loader_kwargs["fetch_text"] = fetch_text_static_limited or fetch_text_limited
        loader_kwargs["static_detail_concurrency"] = config.static_detail_concurrency
        if static_listing_async_fetch is not None:
            loader_kwargs["listing_async_fetch"] = static_listing_async_fetch
        if guarded_try_playwright is not None:
            loader_kwargs["try_playwright"] = guarded_try_playwright
        # The rendered-JSON lane. Optional and additive: a loader that does not declare the
        # parameter never sees it, and `_accepted_loader_kwargs` filters it out otherwise.
        if guarded_try_playwright_json is not None:
            loader_kwargs["try_playwright_json"] = guarded_try_playwright_json
    elif adapter_name in {"ashby", "breezy", "jazzhr"} and guarded_try_playwright is not None:
        loader_kwargs["try_playwright"] = guarded_try_playwright
    if name == "scrapy_static_sources":
        loader_kwargs["max_workers"] = config.max_workers
    return loader_kwargs


def _accepted_loader_kwargs(loader: Any, loader_kwargs: dict[str, Any]) -> dict[str, Any]:
    signature = inspect.signature(loader)
    accepts_var_kwargs = any(
        parameter.kind == inspect.Parameter.VAR_KEYWORD
        for parameter in signature.parameters.values()
    )
    if accepts_var_kwargs:
        return loader_kwargs
    return {key: value for key, value in loader_kwargs.items() if key in signature.parameters}


def _default_adapter_for_loader(name: str, base_meta: Mapping[str, Any]) -> str:
    adapter = clean_text(base_meta.get("adapter"))
    if adapter:
        return adapter
    if clean_text(name).startswith("static_source::"):
        return "static"
    return "custom"


def _is_provider_family_adapter(adapter_name: str) -> bool:
    return norm_text(adapter_name) in {
        "ashby",
        "breezy",
        "greenhouse",
        "jazzhr",
        "lever",
        "oracle_hcm",
        "personio",
        "pinpoint",
        "recruitee",
        "smartrecruiters",
        "teamtailor",
        "workable",
    }


def _is_social_subsource_report(source_name: str, adapter_name: str) -> bool:
    return norm_text(adapter_name) == "social" and clean_text(source_name) in {
        "social_x",
        "social_mastodon",
    }


def _build_initial_report(
    *,
    name: str,
    base_meta: Mapping[str, Any],
) -> dict[str, Any]:
    return {
        "name": name,
        "status": "ok",
        "adapter": _default_adapter_for_loader(name, base_meta),
        "fetchStrategy": clean_text(base_meta.get("fetchStrategy")) or "auto",
        "studio": clean_text(base_meta.get("studio")) or "",
        "fetchedCount": 0,
        "keptCount": 0,
        "lowConfidenceDropped": 0,
        "error": "",
        "durationMs": 0,
        "loss": {
            "rawFetched": 0,
            "canonicalDropped": 0,
            "canonicalKept": 0,
            "dedupMerged": 0,
            "finalOutput": 0,
            "canonicalDropReasons": {
                "missing_title": 0,
                "missing_company": 0,
                "missing_job_link": 0,
                "invalid_url": 0,
                "invalid_payload": 0,
            },
            "scrapyRunnerRejectedValidation": 0,
            "scrapyParentInvalidPayload": 0,
            "staticNonJobUrlRejected": 0,
            "staticDuplicateLinkRejected": 0,
            "staticDetailParseEmpty": 0,
        },
    }


def _build_loader_callbacks(
    *,
    name: str,
    task_runtime: Any,
    task_rows: Any,
    task_lock: Any,
    write_task_state: Any,
) -> tuple[Any, Any]:
    last_heartbeat_write = 0.0

    def loader_heartbeat_callback() -> None:
        nonlocal last_heartbeat_write
        now_mono = time.perf_counter()
        if (now_mono - last_heartbeat_write) < 4.0:
            return
        last_heartbeat_write = now_mono
        updated = False
        with task_lock:
            row = task_rows.get(name)
            if (
                isinstance(row, dict)
                and row.get("status") == "running"
                and not row.get("_sourceCeilingExceeded")
            ):
                row["heartbeatAt"] = now_iso()
                updated = True
        if updated:
            write_task_state(force=True)

    def loader_progress_callback(
        *,
        phase_key: str = "",
        phase_label: str = "",
        counts: dict[str, Any] | None = None,
        target_label: str = "",
        target_url: str = "",
        wait_reason: str = "",
        event_level: str = "muted",
        message: str = "",
    ) -> None:
        with task_lock:
            row = task_rows.get(name)
            if isinstance(row, dict) and row.get("_sourceCeilingExceeded"):
                # The worker was abandoned at the source ceiling; its late progress
                # must not refresh the terminal row or rewrite the task artifact.
                return
        update_fetch_work_item_progress(
            task_runtime,
            name,
            phase_key=phase_key,
            phase_label=phase_label,
            counts=counts,
            target_label=target_label,
            target_url=target_url,
            wait_reason=wait_reason,
            emit_event=bool(message),
            event_level=event_level,
            event_message=message,
        )
        write_task_state()

    return loader_heartbeat_callback, loader_progress_callback


def _accepted_or_default_loader_kwargs(
    *,
    loader: Any,
    loader_kwargs: dict[str, Any],
    config: Any,
    heartbeat_callback: Any,
    progress_callback: Any,
) -> dict[str, Any]:
    try:
        return _accepted_loader_kwargs(loader, loader_kwargs)
    except (TypeError, ValueError):
        return {
            "fetch_text": loader_kwargs["fetch_text"],
            "timeout_s": config.timeout_s,
            "retries": config.retries,
            "backoff_s": config.backoff_s,
            "heartbeat_callback": heartbeat_callback,
            "progress_callback": progress_callback,
        }


def _run_loader_and_record_fetch(
    *,
    name: str,
    loader: Any,
    accepted_kwargs: dict[str, Any],
    report: dict[str, Any],
    report_loss: dict[str, Any],
    progress_callback: Any,
) -> tuple[list[Any], int]:
    loader_started = time.perf_counter()
    progress_callback(
        phase_key="loading_source",
        phase_label="Loading source",
        counts={"adapter": clean_text(report.get("adapter")) or "custom"},
        message=f"Loading source {name}.",
    )
    try:
        raw_rows = loader(**accepted_kwargs)
    except MemoryError:
        # An exhausted heap is a run-level abort, not one source's failure: the
        # broad handler below would turn it into an error row and keep going.
        raise
    except Exception as exc:  # one source's failure is not the run's
        raise _source_execution_failure(exc) from exc
    fetch_and_parse_ms = int((time.perf_counter() - loader_started) * 1000)
    report["fetchedCount"] = len(raw_rows)
    report_loss["rawFetched"] = int(len(raw_rows))
    progress_callback(
        phase_key="normalizing_rows",
        phase_label="Normalizing rows",
        counts={"fetchedCount": int(len(raw_rows)), "fetchMs": fetch_and_parse_ms},
        message=(
            f"Fetched source {name}: {int(len(raw_rows))} row"
            f"{'' if int(len(raw_rows)) == 1 else 's'} ready for normalization."
        ),
    )
    return raw_rows, fetch_and_parse_ms


def _canonicalize_source_rows(
    *,
    name: str,
    raw_rows: list[Any],
    config: Any,
    fetch_text_limited: Any,
    redirect_resolver: Any,
    report: dict[str, Any],
    report_loss: dict[str, Any],
    progress_callback: Any,
) -> tuple[list[CanonicalJob], dict[str, int], int]:
    title_hydration_resolver = None
    category_link_status_resolver = None
    if name.startswith("google_sheets"):
        title_hydration_resolver = GoogleSheetsProviderTitleResolver(
            fetch_text=fetch_text_limited,
            timeout_s=config.timeout_s,
            retries=config.retries,
            backoff_s=config.backoff_s,
        )
        category_link_status_resolver = GoogleSheetsCategoryLinkStatusResolver(
            timeout_s=min(
                int(config.timeout_s or _GOOGLE_SHEETS_CATEGORY_LINK_STATUS_TIMEOUT_S),
                _GOOGLE_SHEETS_CATEGORY_LINK_STATUS_TIMEOUT_S,
            )
        )
    normalizer = CanonicalNormalizer(
        source=name,
        fetched_at=config.started_at,
        resolve_redirect_url=redirect_resolver.resolve,
        redirect_resolver=redirect_resolver,
        redirect_concurrency=config.google_sheets_redirect_concurrency,
        title_hydration_resolver=title_hydration_resolver,
        category_link_status_resolver=category_link_status_resolver,
        progress_callback=progress_callback,
    )
    try:
        canonical_batch = normalizer.process(raw_rows)
    except MemoryError:
        raise
    except Exception as exc:  # one source's failure is not the run's
        raise _source_execution_failure(exc) from exc
    kept = len(canonical_batch)
    google_sheet_redirect_stats: dict[str, int] = {}
    if name.startswith("google_sheets"):
        google_sheet_redirect_stats = normalizer.stats
        canonicalization_ms = int(google_sheet_redirect_stats.get("canonicalize_ms") or 0)
    else:
        canonicalization_ms = int(normalizer.stats.get("canonicalize_ms") or 0)

    report["keptCount"] = kept
    report_loss["canonicalKept"] = int(kept)
    report_loss["canonicalDropped"] = max(0, int(len(raw_rows)) - int(kept))
    report_loss["canonicalDropReasons"] = {
        reason: int(normalizer.drop_reasons.get(reason, 0))
        for reason in _CANONICAL_DROP_REASON_KEYS
    }
    for reason, count in sorted(normalizer.drop_reasons.items()):
        reason_key = clean_text(reason)
        if reason_key:
            report_loss["canonicalDropReasons"][reason_key] = int(count)
    progress_callback(
        phase_key="normalized_rows",
        phase_label="Rows normalized",
        counts={
            "fetchedCount": int(len(raw_rows)),
            "keptCount": int(kept),
            "canonicalDropped": max(0, int(len(raw_rows)) - int(kept)),
            "canonicalizationMs": int(canonicalization_ms),
        },
        message=(
            f"Normalized source {name}: kept {int(kept)} of {int(len(raw_rows))} fetched rows."
        ),
    )
    return canonical_batch, google_sheet_redirect_stats, canonicalization_ms


def _apply_source_fingerprint(
    *,
    name: str,
    source_state_rows: Any,
    canonical_batch: list[CanonicalJob],
    report: dict[str, Any],
) -> None:
    current_fingerprint = source_rows_fingerprint([row_payload(row) for row in canonical_batch])
    previous_fingerprint = clean_text((source_state_rows.get(name) or {}).get("lastFingerprint"))
    report["sourceFingerprint"] = current_fingerprint
    report["fingerprintChanged"] = bool(current_fingerprint != previous_fingerprint)


def _non_negative_int(value: Any) -> int:
    try:
        return max(0, int(value or 0))
    except (TypeError, ValueError, OverflowError):
        return 0


def _apply_detail_drop_accounting(
    *,
    report: dict[str, Any],
    detail_rows: list[dict[str, Any]],
) -> None:
    """Roll a provider family's per-board parser accounting onto its rollup row.

    A fully filtered family is the case this exists for: every board answered with
    rows the parser dropped, the loader returned none, and the family row read
    fetched/kept 0/0 with no way to tell it from a family whose boards were empty.
    The per-board details already carry the evidence; the rollup row is what most
    readers open. Additive: rows whose details carry no parser accounting keep the
    exact shape they had.

    ``fetchedCount`` answers here what it answers on a board's detail row: how many
    rows the source returned. The loader only returns the rows that survived parsing,
    so the rollup is raised to the summed ``rawCount`` -- the isolated Penn Interactive
    run read ``fetchedCount 0`` on a family whose own detail said 25 fetched, 25 raw.

    ``report["loss"]`` is deliberately left loader-derived: these rows never reached
    canonicalisation, so ``loss.rawFetched`` stays 0 for a fully filtered family, and
    ``has_all_rows_canonical_dropped`` must not fire on the adapter's own drops.
    """
    raw_count = 0
    dropped_count = 0
    drop_reasons: Counter[str] = Counter()
    for detail in detail_rows:
        raw_count += _non_negative_int(detail.get("rawCount"))
        dropped_count += _non_negative_int(detail.get("droppedCount"))
        for reason, count in as_json_object(detail.get("dropReasons")).items():
            reason_key = clean_text(reason)
            if reason_key:
                drop_reasons[reason_key] += _non_negative_int(count)
    dropped_count = max(dropped_count, sum(drop_reasons.values()))
    if raw_count:
        report["rawCount"] = raw_count
        # Never lower it: a family with partial accounting keeps the larger of the
        # loader's row count and the raw rows its boards reported.
        report["fetchedCount"] = max(_non_negative_int(report.get("fetchedCount")), raw_count)
    if dropped_count:
        report["droppedCount"] = dropped_count
    if drop_reasons:
        report["dropReasons"] = dict(sorted(drop_reasons.items()))


def _apply_diagnostics(
    *,
    name: str,
    report: dict[str, Any],
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    diag = as_json_object(SOURCE_DIAGNOSTICS.get(name))
    if clean_text(diag.get("adapter")):
        report["adapter"] = clean_text(diag.get("adapter"))
    if clean_text(diag.get("studio")):
        report["studio"] = clean_text(diag.get("studio"))
    if clean_text(diag.get("providerUrl")):
        report["providerUrl"] = clean_text(diag.get("providerUrl"))
    pagination = as_json_object(diag.get("pagination"))
    for key in (
        "pagesFetched",
        "totalReported",
        "collectedCount",
        "paginationTruncated",
        "paginationPagesNotFetched",
        "paginationRemainingCount",
    ):
        if key in pagination:
            report[key] = pagination[key]

    details = diag.get("details")
    if isinstance(details, list) and details:
        report["details"] = details
    detail_rows = json_object_rows(details)
    _apply_detail_drop_accounting(report=report, detail_rows=detail_rows)
    return diag, detail_rows


def _apply_detail_cache_counts(
    *,
    report: dict[str, Any],
    detail_rows: list[dict[str, Any]],
    prefix: str,
) -> None:
    decision_counts = Counter(
        clean_text(detail.get("cacheDecision"))
        for detail in detail_rows
        if isinstance(detail, dict) and clean_text(detail.get("cacheDecision"))
    )
    report[f"{prefix}Count"] = len([detail for detail in detail_rows if isinstance(detail, dict)])
    report[f"{prefix}CacheDecisionCounts"] = dict(decision_counts)
    report[f"{prefix}SkippedCount"] = sum(
        1
        for detail in detail_rows
        if isinstance(detail, dict)
        and norm_text(detail.get("status")) == "excluded"
        and clean_text(detail.get("cacheDecision")) in {"skip_fresh", "cooldown_skip"}
    )
    report[f"{prefix}RevalidatedCount"] = sum(
        1
        for detail in detail_rows
        if isinstance(detail, dict) and clean_text(detail.get("cacheDecision")) == "revalidate_only"
    )
    report[f"{prefix}NotModifiedCount"] = sum(
        1
        for detail in detail_rows
        if isinstance(detail, dict)
        and clean_text(detail.get("cacheDecisionReason")) == "not_modified_304"
    )
    report[f"{prefix}RefreshedCount"] = sum(
        1
        for detail in detail_rows
        if isinstance(detail, dict) and norm_text(detail.get("status")) in {"ok", "error"}
    )


def _apply_provider_or_social_counts(
    *,
    name: str,
    report: dict[str, Any],
    detail_rows: list[dict[str, Any]],
) -> None:
    if not detail_rows:
        return
    adapter = clean_text(report.get("adapter"))
    if _is_provider_family_adapter(adapter):
        _apply_detail_cache_counts(report=report, detail_rows=detail_rows, prefix="board")
    if _is_social_subsource_report(name, adapter):
        _apply_detail_cache_counts(report=report, detail_rows=detail_rows, prefix="subsource")


def _static_detail_stats(detail_rows: list[dict[str, Any]]) -> dict[str, int]:
    totals = {
        "listing_fetch_ms": 0,
        "listing_prepare_ms": 0,
        "candidate_extraction_ms": 0,
        "detail_fetch_ms": 0,
        "domain_gate_wait_ms": 0,
        "domain_gate_wait_count": 0,
        "listing_batch_count": 0,
        "listing_pages_fetched": 0,
        "pagination_pages_not_fetched": 0,
        "detail_batch_count": 0,
        "detail_pages_skipped_by_adaptive_stop": 0,
        "detail_pages_deferred_by_time_slice": 0,
        "detail_candidates_capped": 0,
        "external_detail_links_capped": 0,
    }
    for detail in detail_rows:
        stats = as_json_object(detail.get("stats"))
        for key in totals:
            totals[key] += int(stats.get(key) or 0)
    return totals


def _apply_static_stage_timings(
    *,
    detail_rows: list[dict[str, Any]],
    task_rows: Any,
    task_lock: Any,
    name: str,
    stage_timings: dict[str, Any],
) -> None:
    totals = _static_detail_stats(detail_rows)
    stage_timings.update(
        {
            "listingFetch": int(totals["listing_fetch_ms"]),
            "listingPrepare": int(totals["listing_prepare_ms"]),
            "candidateExtraction": int(totals["candidate_extraction_ms"]),
            "detailFetch": int(totals["detail_fetch_ms"]),
        }
    )
    for detail in detail_rows:
        stats = as_json_object(detail.get("stats"))
        stats["domain_gate_wait_ms"] = int(totals["domain_gate_wait_ms"])
        stats["domain_gate_wait_count"] = int(totals["domain_gate_wait_count"])
        stats["listing_batch_count"] = int(totals["listing_batch_count"])
        stats["listing_pages_fetched"] = int(totals["listing_pages_fetched"])
        stats["pagination_pages_not_fetched"] = int(totals["pagination_pages_not_fetched"])
        stats["detail_batch_count"] = int(totals["detail_batch_count"])
        stats["detail_pages_skipped_by_adaptive_stop"] = int(
            totals["detail_pages_skipped_by_adaptive_stop"]
        )
        stats["detail_pages_deferred_by_time_slice"] = int(
            totals["detail_pages_deferred_by_time_slice"]
        )
        stats["detail_candidates_capped"] = int(totals["detail_candidates_capped"])
        stats["external_detail_links_capped"] = int(totals["external_detail_links_capped"])
    with task_lock:
        row = task_rows.get(name)
        if isinstance(row, dict):
            gate_wait_ms = int(row.get("_staticDomainGateWaitMs") or 0)
            gate_wait_count = int(row.get("_staticDomainGateWaitCount") or 0)
        else:
            gate_wait_ms = 0
            gate_wait_count = 0
    if detail_rows:
        first_stats = as_json_object(detail_rows[0].get("stats"))
        first_stats["domain_gate_wait_ms"] = int(gate_wait_ms)
        first_stats["domain_gate_wait_count"] = int(gate_wait_count)
        first_stats["listing_batch_count"] = int(totals["listing_batch_count"])
        first_stats["listing_pages_fetched"] = int(totals["listing_pages_fetched"])
        first_stats["pagination_pages_not_fetched"] = int(totals["pagination_pages_not_fetched"])
        first_stats["detail_batch_count"] = int(totals["detail_batch_count"])
        first_stats["detail_pages_skipped_by_adaptive_stop"] = int(
            totals["detail_pages_skipped_by_adaptive_stop"]
        )
        first_stats["detail_pages_deferred_by_time_slice"] = int(
            totals["detail_pages_deferred_by_time_slice"]
        )
        first_stats["detail_candidates_capped"] = int(totals["detail_candidates_capped"])
        first_stats["external_detail_links_capped"] = int(totals["external_detail_links_capped"])


def _apply_csv_stage_timings(
    *,
    detail_rows: list[dict[str, Any]],
    google_sheet_redirect_stats: dict[str, int],
    stage_timings: dict[str, Any],
) -> None:
    parse_csv_ms = 0
    for detail in detail_rows:
        stats = as_json_object(detail.get("stats"))
        parse_csv_ms += int(stats.get("parse_csv_ms") or 0)
        if google_sheet_redirect_stats:
            stats["redirect_candidates"] = int(
                google_sheet_redirect_stats.get("redirect_candidates") or 0
            )
            stats["redirect_resolved"] = int(
                google_sheet_redirect_stats.get("redirect_resolved") or 0
            )
            stats["redirect_cache_hits"] = int(
                google_sheet_redirect_stats.get("redirect_cache_hits") or 0
            )
            stats["redirect_transport_failures"] = int(
                google_sheet_redirect_stats.get("redirect_transport_failures") or 0
            )
            stats["redirect_short_circuits"] = int(
                google_sheet_redirect_stats.get("redirect_short_circuits") or 0
            )
            stats["redirect_unreachable_hosts"] = int(
                google_sheet_redirect_stats.get("redirect_unreachable_hosts") or 0
            )
            stats["redirect_resolve_ms"] = int(
                google_sheet_redirect_stats.get("redirect_resolve_ms") or 0
            )
            stats["canonicalize_ms"] = int(google_sheet_redirect_stats.get("canonicalize_ms") or 0)
            for hydration_key in (
                "title_hydration_candidates",
                "title_hydration_feed_fetches",
                "title_hydration_cache_hits",
                "title_hydration_repaired",
                "title_hydration_missed",
                "title_hydration_errors",
                "title_hydration_ms",
            ):
                stats[hydration_key] = int(google_sheet_redirect_stats.get(hydration_key) or 0)
            for link_status_key in (
                "category_link_status_candidates",
                "category_link_status_checked",
                "category_link_status_cache_hits",
                "category_link_status_stale_dropped",
                "category_link_status_errors",
                "category_link_status_ms",
            ):
                stats[link_status_key] = int(google_sheet_redirect_stats.get(link_status_key) or 0)
    stage_timings.update(
        {
            "parseCsv": int(parse_csv_ms),
            "redirectResolve": int(google_sheet_redirect_stats.get("redirect_resolve_ms") or 0),
        }
    )


def _apply_stage_timings(
    *,
    name: str,
    adapter_name: str,
    report: dict[str, Any],
    detail_rows: list[dict[str, Any]],
    task_rows: Any,
    task_lock: Any,
    fetch_and_parse_ms: int,
    canonicalization_ms: int,
    google_sheet_redirect_stats: dict[str, int],
) -> None:
    stage_timings = as_json_object(report.get("stageTimingsMs"))
    stage_timings["fetchAndParse"] = int(fetch_and_parse_ms)
    if adapter_name == "static":
        _apply_static_stage_timings(
            detail_rows=detail_rows,
            task_rows=task_rows,
            task_lock=task_lock,
            name=name,
            stage_timings=stage_timings,
        )
    if norm_text(report.get("adapter")) == "csv":
        _apply_csv_stage_timings(
            detail_rows=detail_rows,
            google_sheet_redirect_stats=google_sheet_redirect_stats,
            stage_timings=stage_timings,
        )
    stage_timings["canonicalization"] = int(canonicalization_ms)
    if any(int(value or 0) > 0 for value in stage_timings.values()):
        report["stageTimingsMs"] = stage_timings


def _apply_partial_errors_and_low_confidence(
    *,
    name: str,
    diag: dict[str, Any],
    report: dict[str, Any],
) -> None:
    partial_errors = [
        clean_text(err) for err in as_json_list(diag.get("partialErrors")) if clean_text(err)
    ]
    partial_failure = as_json_object(diag.get("partialFailure"))
    if partial_failure:
        report["partialFailure"] = partial_failure
    family_status = clean_text(diag.get("familyStatus"))
    if family_status:
        report["familyStatus"] = family_status
    if partial_errors:
        report["partialErrors"] = partial_errors
        summary = clean_text(partial_failure.get("summary"))
        entries = ([summary] if summary else []) + partial_errors[
            : max(0, 6 - (1 if summary else 0))
        ]
        report["error"] = "; ".join(format_source_error(name, err) for err in entries[:6])
    detail_rows = json_object_rows(diag.get("details"))
    if detail_rows and all(
        norm_text(detail.get("status")) in {"error", "failed"} for detail in detail_rows
    ):
        report["status"] = "error"
        if not clean_text(report.get("error")):
            detail_errors = [
                clean_text(detail.get("error")) or clean_text(detail.get("name"))
                for detail in detail_rows
                if clean_text(detail.get("error")) or clean_text(detail.get("name"))
            ]
            if detail_errors:
                report["error"] = "; ".join(
                    format_source_error(name, err) for err in detail_errors[:6]
                )
    report["lowConfidenceDropped"] = int(diag.get("lowConfidenceDropped") or 0)


def _apply_scrapy_loss(detail_rows: list[dict[str, Any]], report_loss: dict[str, Any]) -> None:
    runner_rejected = 0
    parent_invalid = 0
    for detail in detail_rows:
        stats = as_json_object(detail.get("stats"))
        runner_rejected += int(stats.get("jobs_rejected_validation") or 0)
        loss_detail = as_json_object(detail.get("loss"))
        parent_invalid += int(loss_detail.get("scrapyParentInvalidPayload") or 0)
    report_loss["scrapyRunnerRejectedValidation"] = int(runner_rejected)
    report_loss["scrapyParentInvalidPayload"] = int(parent_invalid)


def _apply_static_loss(detail_rows: list[dict[str, Any]], report_loss: dict[str, Any]) -> None:
    static_non_job = 0
    static_dup = 0
    static_empty = 0
    for detail in detail_rows:
        loss_detail = as_json_object(detail.get("loss"))
        static_non_job += int(loss_detail.get("staticNonJobUrlRejected") or 0)
        static_dup += int(loss_detail.get("staticDuplicateLinkRejected") or 0)
        static_empty += int(loss_detail.get("staticDetailParseEmpty") or 0)
    report_loss["staticNonJobUrlRejected"] = int(static_non_job)
    report_loss["staticDuplicateLinkRejected"] = int(static_dup)
    report_loss["staticDetailParseEmpty"] = int(static_empty)


def _apply_source_specific_loss(
    *,
    name: str,
    report: dict[str, Any],
    detail_rows: list[dict[str, Any]],
    report_loss: dict[str, Any],
) -> None:
    if name == "scrapy_static_sources":
        _apply_scrapy_loss(detail_rows, report_loss)
    if norm_text(report.get("adapter")) == "static":
        _apply_static_loss(detail_rows, report_loss)
    report["loss"] = report_loss


def _apply_static_detail_evidence_to_report(
    *,
    report: dict[str, Any],
    detail_rows: list[dict[str, Any]],
) -> None:
    """Surface adapter-stamped detail evidence on the source-level report.

    The source-level zero-kept classification runs on the report only, so the
    rows-flow details_broken evidence the adapter stamped on its detail entry
    (listingJobsFound + the detail counters) would otherwise vanish: the
    source-level bucket stayed js_required while the detail-level bucket was
    honestly details_broken (Mundfish, 2026-09-10 targeted pass). Projection
    only — the adapter's detail entry stays authoritative.
    """
    if norm_text(report.get("adapter")) != "static" or not detail_rows:
        return
    detail = detail_rows[0]
    deadline_kind = clean_text(detail.get("deadlineKind"))
    if deadline_kind:
        report["deadlineKind"] = deadline_kind
    stats = as_json_object(detail.get("stats"))
    for key, value in (
        ("candidateLinksFound", stats.get("candidate_links_found")),
        ("detailPagesVisited", stats.get("detail_pages_visited")),
        ("detailFetchFailedCount", stats.get("detail_fetch_failed")),
        ("listingJobsFound", detail.get("listingJobsFound")),
        ("detailCandidatesCapped", stats.get("detail_candidates_capped")),
        ("externalDetailLinksCapped", stats.get("external_detail_links_capped")),
        (
            "detailPagesDeferredByTimeSlice",
            stats.get("detail_pages_deferred_by_time_slice"),
        ),
        (
            "junkProvenanceRowsDropped",
            int(stats.get("junk_provenance_rows_dropped") or 0)
            + int(stats.get("junk_provenance_candidates_dropped") or 0),
        ),
    ):
        # Nonzero-only: zero is the context builder's default, so stamping it
        # would add surface noise to every healthy static report.
        if not int(value or 0) > 0:
            continue
        report[key] = int(value or 0)
    if has_details_broken_signal(classification_context_from_source_detail(report)):
        report["failureBucket"] = FailureBucket.DETAILS_BROKEN.value


def _static_truncation_totals(
    report: dict[str, Any], detail_rows: list[dict[str, Any]]
) -> dict[str, Any]:
    pages_fetched = 0
    total_reported = 0
    pages_not_fetched = 0
    external_capped = 0
    detail_deferred = 0
    detail_capped = 0
    tail_remaining = 0
    tail_cleared = 0
    tail_since = ""
    for detail in detail_rows:
        stats = as_json_object(detail.get("stats"))
        pages_fetched += _non_negative_int(stats.get("listing_pages_fetched"))
        pages_not_fetched += _non_negative_int(stats.get("pagination_pages_not_fetched"))
        external_capped += _non_negative_int(stats.get("external_detail_links_capped"))
        detail_deferred += _non_negative_int(stats.get("detail_pages_deferred_by_time_slice"))
        detail_capped += max(
            _non_negative_int(stats.get("detail_candidates_capped")),
            _non_negative_int(detail.get("detailCandidatesCapped")),
        )
        tail = detail.get("detailTail")
        tail_len = len([url for url in tail if clean_text(url)]) if isinstance(tail, list) else 0
        tail_remaining += max(tail_len, _non_negative_int(detail.get("detailTailRemaining")))
        tail_cleared += _non_negative_int(detail.get("detailTailClearedThisRun"))
        since = clean_text(detail.get("detailTailSince"))
        if since and (not tail_since or since < tail_since):
            tail_since = since
        total_reported += max(
            _non_negative_int(detail.get("listingJobsFound")),
            _non_negative_int(stats.get("candidate_links_found")),
            _non_negative_int(stats.get("jobs_emitted")),
            _non_negative_int(detail.get("keptCount")),
        )
    return {
        "pagesFetched": max(pages_fetched, _non_negative_int(report.get("pagesFetched"))),
        "totalReported": max(
            total_reported,
            _non_negative_int(report.get("totalReported")),
            _non_negative_int(report.get("keptCount")),
        ),
        "collected": _non_negative_int(report.get("keptCount")),
        "collectedCount": _non_negative_int(report.get("keptCount")),
        "paginationTruncated": bool(pages_not_fetched > 0 or report.get("paginationTruncated")),
        "paginationPagesNotFetched": max(
            pages_not_fetched, _non_negative_int(report.get("paginationPagesNotFetched"))
        ),
        "paginationRemainingCount": _non_negative_int(report.get("paginationRemainingCount")),
        "detailCandidatesCapped": max(
            detail_capped, _non_negative_int(report.get("detailCandidatesCapped"))
        ),
        "externalDetailLinksCapped": max(
            external_capped, _non_negative_int(report.get("externalDetailLinksCapped"))
        ),
        "detailPagesDeferredByTimeSlice": max(
            detail_deferred, _non_negative_int(report.get("detailPagesDeferredByTimeSlice"))
        ),
        "detailTailRemaining": max(
            tail_remaining, _non_negative_int(report.get("detailTailRemaining"))
        ),
        "detailTailClearedThisRun": max(
            tail_cleared, _non_negative_int(report.get("detailTailClearedThisRun"))
        ),
        "detailTailSince": tail_since or clean_text(report.get("detailTailSince")),
    }


def _apply_source_leftover(report: dict[str, Any], detail_rows: list[dict[str, Any]]) -> None:
    """Publish the per-source fetch leftover section (queued tail + unfetched pages)."""
    detail_tail_remaining = _non_negative_int(report.get("detailTailRemaining"))
    cleared = _non_negative_int(report.get("detailTailClearedThisRun"))
    detail_provider_remaining = 0
    for detail in detail_rows:
        detail_provider_remaining += _non_negative_int(detail.get("paginationRemainingCount"))
    provider_remaining = max(
        detail_provider_remaining, _non_negative_int(report.get("paginationRemainingCount"))
    )
    pages_not_fetched = _non_negative_int(report.get("paginationPagesNotFetched"))
    remaining = detail_tail_remaining + provider_remaining
    if remaining <= 0:
        remaining = pages_not_fetched
    oldest_age: float | None = None
    since = clean_text(report.get("detailTailSince"))
    if remaining > 0 and detail_tail_remaining > 0 and since:
        then = parse_iso(since)
        now = parse_iso(now_iso())
        if then is not None and now is not None:
            oldest_age = round(max(0.0, (now - then).total_seconds()), 1)
    if remaining > 0:
        runs: int | None = max(1, math.ceil(remaining / cleared)) if cleared > 0 else None
    else:
        runs = 0
    report["leftover"] = {
        "remainingCount": remaining,
        "clearedThisRun": cleared,
        "estimatedRunsToClear": runs,
        "oldestAgeSeconds": oldest_age,
        "oldestWaitingAt": since if detail_tail_remaining > 0 else "",
        "detailTailRemaining": detail_tail_remaining,
        "detailTailClearedThisRun": cleared,
        "providerRemainingCount": provider_remaining,
        "paginationPagesNotFetched": pages_not_fetched,
        "detailCandidatesCapped": _non_negative_int(report.get("detailCandidatesCapped")),
        "externalDetailLinksCapped": _non_negative_int(report.get("externalDetailLinksCapped")),
    }


def _apply_truncation_report_fields(
    *, report: dict[str, Any], detail_rows: list[dict[str, Any]]
) -> None:
    """Project truncation counts onto every source row in the fetch report."""
    if norm_text(report.get("adapter")) == "static":
        report.update(_static_truncation_totals(report, detail_rows))
        _apply_source_leftover(report, detail_rows)
        return
    response_pages = 0
    detail_pages = 0
    detail_total_reported = 0
    detail_pages_not_fetched = 0
    detail_remaining = 0
    detail_truncated = False
    for detail in detail_rows:
        stats = as_json_object(detail.get("stats"))
        response_pages += _non_negative_int(stats.get("downloader/response_count"))
        detail_pages += _non_negative_int(detail.get("pagesFetched"))
        detail_total_reported += _non_negative_int(detail.get("totalReported"))
        detail_pages_not_fetched += _non_negative_int(detail.get("paginationPagesNotFetched"))
        detail_remaining += _non_negative_int(detail.get("paginationRemainingCount"))
        detail_truncated = detail_truncated or bool(detail.get("paginationTruncated"))
    report["pagesFetched"] = max(
        response_pages,
        detail_pages,
        _non_negative_int(report.get("pagesFetched")),
    )
    report["totalReported"] = max(
        _non_negative_int(report.get("totalReported")),
        detail_total_reported,
        _non_negative_int(report.get("fetchedCount")),
        _non_negative_int(report.get("rawCount")),
    )
    report["collected"] = _non_negative_int(report.get("keptCount"))
    report["collectedCount"] = _non_negative_int(report.get("keptCount"))
    report["paginationTruncated"] = bool(report.get("paginationTruncated") or detail_truncated)
    report["paginationPagesNotFetched"] = max(
        detail_pages_not_fetched, _non_negative_int(report.get("paginationPagesNotFetched"))
    )
    report["paginationRemainingCount"] = max(
        detail_remaining, _non_negative_int(report.get("paginationRemainingCount"))
    )
    report["detailCandidatesCapped"] = _non_negative_int(report.get("detailCandidatesCapped"))
    report["detailTailRemaining"] = _non_negative_int(report.get("detailTailRemaining"))
    report["detailTailClearedThisRun"] = _non_negative_int(report.get("detailTailClearedThisRun"))
    report["externalDetailLinksCapped"] = _non_negative_int(report.get("externalDetailLinksCapped"))
    report["detailPagesDeferredByTimeSlice"] = _non_negative_int(
        report.get("detailPagesDeferredByTimeSlice")
    )
    _apply_source_leftover(report, detail_rows)


def _report_has_empty_confirmation(report: dict[str, Any]) -> bool:
    if bool(report.get("emptyConfirmed")) or (
        norm_text(report.get("classification")) == "empty_confirmed"
    ):
        return True
    for detail in as_json_list(report.get("details")):
        if not isinstance(detail, dict):
            continue
        if bool(detail.get("emptyConfirmed")) or (
            norm_text(detail.get("classification")) == "empty_confirmed"
        ):
            return True
    return False


def _is_not_modified_304(entry: Mapping[str, Any]) -> bool:
    if int(entry.get("httpStatus") or 0) == 304:
        return True
    reason = norm_text(entry.get("cacheDecisionReason"))
    if reason == "not_modified_304":
        return True
    return norm_text(entry.get("error")) == "not_modified_304"


def _detail_rows_have_honest_status(report: Mapping[str, Any]) -> bool:
    details = [item for item in as_json_list(report.get("details")) if isinstance(item, Mapping)]
    if not details:
        return False
    statuses = [norm_text(detail.get("status")) for detail in details]
    return bool(statuses) and all(status in {"ok", "excluded"} for status in statuses)


def _detail_rows_have_error(report: Mapping[str, Any]) -> bool:
    return any(
        norm_text(detail.get("status")) == "error"
        for detail in as_json_list(report.get("details"))
        if isinstance(detail, Mapping)
    )


def _apply_honest_zero_status(report: dict[str, Any]) -> None:
    if report.get("status") != "ok" or _report_has_empty_confirmation(report):
        return
    # A cached 304 or a row whose detail returned ok/excluded did not fail. Promoting
    # those rows to error is what turned 1,467 cached/empty sources into "failures".
    if _detail_rows_have_honest_status(report):
        return
    if not _detail_rows_have_error(report) and (
        _is_not_modified_304(report)
        or any(
            isinstance(detail, Mapping) and _is_not_modified_304(detail)
            for detail in as_json_list(report.get("details"))
        )
    ):
        return
    fetched_count = int(report.get("fetchedCount") or 0)
    kept_count = int(report.get("keptCount") or 0)
    adapter_name = norm_text(report.get("adapter"))
    # Social feeds filter their own fetched posts, so an empty result is a valid
    # filtered feed. Custom test/script loaders keep their historical contract.
    if adapter_name in {"social", "custom"}:
        return
    zero_processed = fetched_count == 0 and kept_count == 0
    zero_static_jobs = adapter_name in {"static", "scrapy_static"} and kept_count == 0
    if not (zero_processed or zero_static_jobs):
        return
    report["status"] = "error"
    if not clean_text(report.get("error")):
        report["error"] = (
            "no entries processed" if zero_processed else "no jobs extracted from source pages"
        )


def _first_detail_status(report: Mapping[str, Any]) -> str:
    statuses = [
        norm_text(detail.get("status"))
        for detail in as_json_list(report.get("details"))
        if isinstance(detail, Mapping) and norm_text(detail.get("status"))
    ]
    if "error" in statuses:
        return "error"
    if statuses:
        return statuses[0]
    return norm_text(report.get("detailStatus"))


def _details_include_dead_listing(report: Mapping[str, Any]) -> bool:
    for detail in as_json_list(report.get("details")):
        if not isinstance(detail, Mapping):
            continue
        if norm_text(detail.get("classification")) == FailureBucket.DEAD_LISTING_PAGE.value or (
            "dead listing page" in norm_text(detail.get("error"))
        ):
            return True
    return False


def _classify_report_outcome(
    *,
    report: dict[str, Any],
) -> None:
    detail_status = _first_detail_status(report)
    if detail_status:
        report["detailStatus"] = detail_status
    _apply_honest_zero_status(report)
    cls_context = classification_context_from_source_detail(report)
    zero_kept_classification = classify_zero_kept(cls_context)
    failure_bucket = map_error_to_failure_bucket(cls_context)
    if _details_include_dead_listing(report):
        failure_bucket = FailureBucket.DEAD_LISTING_PAGE
    elif (
        int(report.get("keptCount") or 0) == 0
        and report["status"] != "excluded"
        and failure_bucket == FailureBucket.UNKNOWN
    ):
        failure_bucket = failure_bucket_from_zero_extract_context(
            cls_context,
            zero_kept_classification.value,
        )
    # ponytail: a source that SUCCEEDED and kept jobs must not inherit a failure
    # bucket from a partial per-board error. Provider families aggregate many
    # boards, and a single dead board (HTTP 404) puts that board's error text on
    # the family row; "404" is in _has_site_changed_signal (taxonomy.py:156), so
    # `bool(report.get("error"))` alone used to stamp the whole family
    # `site_changed`. Observed on greenhouse_boards: status=ok, keptCount=1126,
    # 61/61 boards refreshed, yet failureBucket=site_changed escalated to
    # action=source_policy_review/priority=100 and a
    # `hide_source_after_review` recommendation for a top-yielding source.
    # Partial failures stay visible via providerUrl/partial errors and the
    # board* counters, so suppressing the family-level bucket here loses no
    # signal; a source that kept nothing or truly errored still gets its bucket.
    succeeded_with_output = report["status"] == "ok" and int(report.get("keptCount") or 0) > 0
    if (
        report["status"] == "error" or report.get("error") or int(report.get("keptCount") or 0) == 0
    ) and not succeeded_with_output:
        report["failureBucket"] = failure_bucket.value
    if int(report.get("keptCount") or 0) == 0 and report["status"] != "excluded":
        report["zeroKeptClassification"] = zero_kept_classification.value
    # Retry policy reads this, not `error`: one token per row that answers "can the
    # same URL plausibly succeed next run?". Kept at the end so the per-page details
    # and the failureBucket above are already in place.
    report["failureClass"] = classify_source_failure(
        status=report["status"],
        kept_count=int(report.get("keptCount") or 0),
        error=report.get("error"),
        details=report.get("details"),
        failure_bucket=report.get("failureBucket"),
    )


def execute_loader(
    *,
    name: str,
    loader,
    config,
    fetch_text_limited,
    fetch_text_static_limited,
    static_listing_async_fetch,
    source_state_rows,
    redirect_resolver,
    task_runtime,
    task_rows,
    task_lock,
    thread_local,
    write_task_state,
    guarded_try_playwright,
    guarded_try_playwright_json=None,
) -> tuple[dict[str, Any], list[CanonicalJob]]:
    source_started = time.perf_counter()
    base_meta = as_json_object(SOURCE_REPORT_META.get(name))
    report = _build_initial_report(name=name, base_meta=base_meta)
    report_loss = as_json_object(report.get("loss"))
    adapter_name = norm_text(report.get("adapter"))
    # S2: per-source HTTP counters. Off unless BALUFFO_FETCH_COUNTERS is set; with it off
    # `wrap_fetch_text` hands back the same callable objects, so this branch cannot change
    # behavior on the disabled path. Both per-source fetch callables share one counter, so
    # a static source's detail fetches and listing fetches land in the same row.
    source_counters = fetch_counters.start_source_counters()
    counted_fetch_text = _source_counted_fetch_text(fetch_text_limited, name, source_counters)
    counted_static_fetch_text = (
        _source_counted_fetch_text(fetch_text_static_limited, name, source_counters)
        if fetch_text_static_limited
        else fetch_text_static_limited
    )
    canonical_batch: list[CanonicalJob] = []
    heartbeat_callback, progress_callback = _build_loader_callbacks(
        name=name,
        task_runtime=task_runtime,
        task_rows=task_rows,
        task_lock=task_lock,
        write_task_state=write_task_state,
    )

    try:
        thread_local.source_name = name
        loader_kwargs = _build_loader_kwargs(
            name=name,
            adapter_name=adapter_name,
            config=config,
            fetch_text_limited=counted_fetch_text,
            fetch_text_static_limited=counted_static_fetch_text,
            static_listing_async_fetch=static_listing_async_fetch,
            source_state_rows=source_state_rows,
            guarded_try_playwright=guarded_try_playwright,
            guarded_try_playwright_json=guarded_try_playwright_json,
        )
        loader_kwargs["heartbeat_callback"] = heartbeat_callback
        loader_kwargs["progress_callback"] = progress_callback
        accepted_kwargs = _accepted_or_default_loader_kwargs(
            loader=loader,
            loader_kwargs=loader_kwargs,
            config=config,
            heartbeat_callback=heartbeat_callback,
            progress_callback=progress_callback,
        )
        raw_rows, fetch_and_parse_ms = _run_loader_and_record_fetch(
            name=name,
            loader=loader,
            accepted_kwargs=accepted_kwargs,
            report=report,
            report_loss=report_loss,
            progress_callback=progress_callback,
        )
        canonical_batch, redirect_stats, canonicalization_ms = _canonicalize_source_rows(
            name=name,
            raw_rows=raw_rows,
            config=config,
            fetch_text_limited=counted_fetch_text,
            redirect_resolver=redirect_resolver,
            report=report,
            report_loss=report_loss,
            progress_callback=progress_callback,
        )
        _apply_source_fingerprint(
            name=name,
            source_state_rows=source_state_rows,
            canonical_batch=canonical_batch,
            report=report,
        )
        diag, detail_rows = _apply_diagnostics(name=name, report=report)
        _apply_provider_or_social_counts(
            name=name,
            report=report,
            detail_rows=detail_rows,
        )
        _apply_stage_timings(
            name=name,
            adapter_name=adapter_name,
            report=report,
            detail_rows=detail_rows,
            task_rows=task_rows,
            task_lock=task_lock,
            fetch_and_parse_ms=fetch_and_parse_ms,
            canonicalization_ms=canonicalization_ms,
            google_sheet_redirect_stats=redirect_stats,
        )
        _apply_partial_errors_and_low_confidence(name=name, diag=diag, report=report)
        _apply_source_specific_loss(
            name=name,
            report=report,
            detail_rows=detail_rows,
            report_loss=report_loss,
        )
        _apply_static_detail_evidence_to_report(
            report=report,
            detail_rows=detail_rows,
        )
        _apply_truncation_report_fields(report=report, detail_rows=detail_rows)
    except _SourceExecutionFailure as exc:
        report["status"] = "error"
        report["error"] = format_source_error(name, exc)
        diag, detail_rows = _apply_diagnostics(name=name, report=report)
        _apply_provider_or_social_counts(
            name=name,
            report=report,
            detail_rows=detail_rows,
        )
        _apply_partial_errors_and_low_confidence(name=name, diag=diag, report=report)
        _apply_source_specific_loss(
            name=name,
            report=report,
            detail_rows=detail_rows,
            report_loss=report_loss,
        )
        _apply_static_detail_evidence_to_report(
            report=report,
            detail_rows=detail_rows,
        )
        _apply_truncation_report_fields(report=report, detail_rows=detail_rows)
    finally:
        thread_local.source_name = ""

    report["durationMs"] = int((time.perf_counter() - source_started) * 1000)
    fetch_counters.fold_source_counters(report, source_counters)
    _classify_report_outcome(report=report)
    return report, canonical_batch
