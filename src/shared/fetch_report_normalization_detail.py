"""Fetch-report detail rows: detail stats, detail items, and bridge source rows.

AI boundary owns: fetch-report detail-stat and detail-item normalization plus the bridge-facing source row entry point.
AI boundary implement in: this leaf for detail-row normalization; `coerce_fetch_report_detail_row` and the literal parser it calls, `_detail_row_from_literal`, live in `fetch_report_normalization_primitives` and are only imported here. The exception ratchet still reaches them because it patches `fetch_report_normalization.ast`, the shared stdlib `ast` module object, so replacing `literal_eval` on it also hits the primitive's call site.
AI boundary search before contracts: bridge report normalizer, jobs detail contracts, and static-rows detail accounting tests.
AI boundary verify: `python -m pytest tests/bridge/test_report_normalizer_exception_ratchet.py tests/jobs_static/test_static_rows_detail_error_accounting.py -q`.
"""

from __future__ import annotations

from typing import Any

from src.shared.coerce import as_text as _clean_text
from src.shared.fetch_report_normalization_loss import normalize_fetch_report_loss
from src.shared.fetch_report_normalization_primitives import (
    _board_timing_fields,
    _clamped_int,
    _clean_label,
    _clean_pages,
    _normalize_text,
    _parser_accounting_fields,
    _truncation_report_fields,
    coerce_fetch_report_detail_row,
    normalize_fetch_report_source_row_base,
)
from src.shared.fetch_report_normalization_row_enrichment import (
    enrich_fetch_report_dead_listing_fields,
    enrich_fetch_report_source_row_metadata,
    enrich_jobs_fetch_report_provider_migration_fields,
)
from src.shared.json_shapes import as_json_list, as_json_object

_DETAIL_STAT_KEYS = (
    "downloader/request_count downloader/response_count downloader/response_status_count/200 "
    "retry/count item_scraped_count candidate_links_found detail_pages_visited detail_fetch_failed "
    "jobs_emitted fetch_cache_hits detail_yield_percent domain_gate_wait_ms domain_gate_wait_count "
    "redirect_candidates redirect_resolved redirect_cache_hits redirect_transport_failures "
    "redirect_short_circuits redirect_unreachable_hosts title_hydration_candidates "
    "title_hydration_feed_fetches title_hydration_cache_hits title_hydration_repaired "
    "title_hydration_missed title_hydration_errors title_hydration_ms "
    "category_link_status_candidates category_link_status_checked category_link_status_cache_hits "
    "category_link_status_stale_dropped category_link_status_errors category_link_status_ms "
    "parse_csv_ms listing_fetch_ms listing_browser_fallbacks listing_terminal_reason "
    "listing_batch_count listing_pages_fetched pagination_pages_discovered "
    "pagination_pages_not_fetched candidate_extraction_ms detail_fetch_ms detail_batch_count "
    "detail_pages_skipped_by_adaptive_stop detail_pages_deferred_by_time_slice "
    "detail_candidates_capped external_detail_links_capped detail_skipped_by_listing_fingerprint "
    "redirect_resolve_ms jobs_rejected_validation dead_listing_pages_rejected finish_reason"
).split()
_DETAIL_STAT_TEXT_KEYS = frozenset({"listing_terminal_reason", "finish_reason"})


def _detail_stat_value(stats: dict[str, Any], key: str, clean_text_func: Any) -> Any:
    if key in _DETAIL_STAT_TEXT_KEYS:
        return clean_text_func(stats.get(key))
    return _clamped_int(stats.get(key), 0, 0)


def normalize_fetch_report_detail_stats(
    stats: dict[str, Any],
    *,
    clean_text_func: Any = _clean_text,
) -> dict[str, Any]:
    return {key: _detail_stat_value(stats, key, clean_text_func) for key in _DETAIL_STAT_KEYS}


def _copy_detail_cooldown_fields(
    clean_item: dict[str, Any], item: dict[str, Any], clean_text_func: Any
) -> None:
    for key in (
        "quarantinedUntilAt",
        "cooldownReason",
        "cacheDecision",
        "cacheDecisionReason",
        "exclusionReason",
    ):
        value = clean_text_func(item.get(key))
        if value:
            clean_item[key] = value


def _detail_truncation_fields(item: dict[str, Any], *, clean_text_func: Any) -> dict[str, Any]:
    fields = _truncation_report_fields(item)
    if isinstance(item.get("detailTail"), list):
        fields["detailTail"] = _clean_pages(item.get("detailTail"), clean_text_func=clean_text_func)
    return fields


def normalize_jobs_fetch_report_detail_item(
    item: dict[str, Any],
    *,
    clean_text_func: Any = _clean_text,
    normalize_text_func: Any | None = _normalize_text,
) -> dict[str, Any]:
    normalize = normalize_text_func or clean_text_func
    clean_item: dict[str, Any] = {
        "adapter": clean_text_func(item.get("adapter")),
        "studio": clean_text_func(item.get("studio")),
        "name": clean_text_func(item.get("name")),
        "status": normalize(item.get("status")) or "error",
        "fetchedCount": _clamped_int(item.get("fetchedCount"), 0, 0),
        "keptCount": _clamped_int(item.get("keptCount"), 0, 0),
        "durationMs": _clamped_int(item.get("durationMs"), 0, 0),
        "fetchMs": _clamped_int(item.get("fetchMs"), 0, 0),
        "parseMs": _clamped_int(item.get("parseMs"), 0, 0),
        # Rows-flow evidence for the details_broken signal: how many job-like
        # cards the live board showed before per-row verification aborted.
        "listingJobsFound": _clamped_int(item.get("listingJobsFound"), 0, 0),
        "error": clean_text_func(item.get("error")),
        "classification": clean_text_func(item.get("classification")) or "",
        "browserFallbackRecommended": bool(item.get("browserFallbackRecommended")),
    }
    deadline_kind = clean_text_func(item.get("deadlineKind"))
    if deadline_kind:
        clean_item["deadlineKind"] = deadline_kind
    clean_item.update(_board_timing_fields(item))
    enrich_fetch_report_source_row_metadata(
        clean_item,
        item,
        clean_text_func=clean_text_func,
    )

    item_bucket = _clean_label(item.get("failureBucket"), clean_text_func=clean_text_func)
    if item_bucket:
        clean_item["failureBucket"] = item_bucket
    item_zk = _clean_label(item.get("zeroKeptClassification"), clean_text_func=clean_text_func)
    if item_zk:
        clean_item["zeroKeptClassification"] = item_zk

    enrich_jobs_fetch_report_provider_migration_fields(
        clean_item,
        item,
        clean_text_func=clean_text_func,
        normalize_text_func=normalize_text_func,
    )
    enrich_fetch_report_dead_listing_fields(
        clean_item,
        item,
        clean_text_func=clean_text_func,
    )

    clean_item.update(_parser_accounting_fields(item, clean_text_func=clean_text_func))
    clean_item.update(_detail_truncation_fields(item, clean_text_func=clean_text_func))

    top_reject_reasons = as_json_list(item.get("top_reject_reasons"))
    if top_reject_reasons:
        clean_item["top_reject_reasons"] = [
            clean_text_func(reason) for reason in top_reject_reasons if clean_text_func(reason)
        ][:5]

    stats = as_json_object(item.get("stats"))
    if stats:
        clean_item["stats"] = normalize_fetch_report_detail_stats(
            stats,
            clean_text_func=clean_text_func,
        )
    loss = as_json_object(item.get("loss"))
    if loss:
        clean_item["loss"] = normalize_fetch_report_loss(
            loss,
            clean_text_func=clean_text_func,
        )

    source_id = clean_text_func(item.get("sourceId"))
    if source_id:
        clean_item["sourceId"] = source_id
    _copy_detail_cooldown_fields(clean_item, item, clean_text_func)
    slug = clean_text_func(item.get("slug"))
    if slug:
        clean_item["slug"] = slug
    provider_url = clean_text_func(item.get("providerUrl"))
    if provider_url:
        clean_item["providerUrl"] = provider_url
    clean_pages = _clean_pages(item.get("pages"), clean_text_func=clean_text_func)
    if clean_pages:
        clean_item["pages"] = clean_pages
    return clean_item


def apply_jobs_fetch_report_details(
    target: dict[str, Any],
    src: dict[str, Any],
    *,
    clean_text_func: Any = _clean_text,
    normalize_text_func: Any | None = _normalize_text,
) -> None:
    details = as_json_list(src.get("details"))
    if not details:
        return
    clean_details: list[Any] = []
    for item in details:
        if isinstance(item, dict):
            clean_details.append(
                normalize_jobs_fetch_report_detail_item(
                    item,
                    clean_text_func=clean_text_func,
                    normalize_text_func=normalize_text_func,
                )
            )
            continue
        text = clean_text_func(item)
        if text:
            clean_details.append(text)
    if clean_details:
        target["details"] = clean_details


def normalize_bridge_fetch_report_source_row(row: Any) -> dict[str, Any] | None:
    if not isinstance(row, dict):
        return None
    normalized_details: list[dict[str, Any]] = []
    for detail in as_json_list(row.get("details")):
        parsed_detail = coerce_fetch_report_detail_row(detail)
        if parsed_detail:
            normalized_details.append(parsed_detail)
    normalized_row = normalize_fetch_report_source_row_base(
        row,
        lowercase_status=True,
        lowercase_adapter=True,
        last_status_fallback_status=True,
        last_status_lowercase=True,
        last_checked_fallback_last_seen=True,
        last_success_fallback_last_successful=True,
        health_score_default=0,
        health_score_max=100,
        count_max=1_000_000,
        duration_max=86_400_000,
    )
    normalized_row.update(
        {
            "classification": _clean_text(row.get("classification")),
            "failureBucket": _clean_text(row.get("failureBucket")),
            "zeroKeptClassification": _clean_text(row.get("zeroKeptClassification")),
            "browserFallbackRecommended": bool(row.get("browserFallbackRecommended")),
            "exclusionReason": _clean_text(row.get("exclusionReason")),
            "coveredByProviderSourceId": _clean_text(row.get("coveredByProviderSourceId")),
            "coveredByProviderAdapter": _clean_text(row.get("coveredByProviderAdapter")),
            "providerCoverageStatus": _clean_text(row.get("providerCoverageStatus")),
            "providerCoverageConsecutiveSuccesses": _clamped_int(
                row.get("providerCoverageConsecutiveSuccesses")
            ),
            "providerCoverageLatestKeptCount": _clamped_int(
                row.get("providerCoverageLatestKeptCount")
            ),
            "migrationSourceIdentity": _clean_text(row.get("migrationSourceIdentity")),
            "cacheDecision": _clean_text(row.get("cacheDecision")),
            "cacheDecisionReason": _clean_text(row.get("cacheDecisionReason")),
            "details": normalized_details,
        }
    )
    deadline_kind = _clean_text(row.get("deadlineKind"))
    if deadline_kind:
        normalized_row["deadlineKind"] = deadline_kind
    return normalized_row
