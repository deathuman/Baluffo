"""Source-state helpers for the jobs pipeline.

AI boundary owns: source-state row updates, status normalization, and per-source runtime state helpers.
AI boundary implement in: this file for source-state mutation semantics; final report shaping stays in pipeline/reporting leaves.
AI boundary search before contracts: pipeline source results, source-state records, and source lifecycle tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused source-state tests.
"""

from __future__ import annotations

from typing import Any

from src.jobs.common.browser_fallback_policy import (
    DEFAULT_BROWSER_FALLBACK_COOLDOWN_MINUTES,
    apply_source_browser_fallback_cooldown,
)
from src.jobs.text_utils import clean_text, normalize_url
from src.shared.zero_extraction import zero_extraction_reason

from .state_source_records import (
    append_excluded_default_sources,
    apply_browser_escalation_state,
    apply_circuit_breaker_exclusions,
    apply_errored_source_state,
    apply_excluded_source_state,
    apply_provider_coverage_state,
    apply_rendered_empty_state,
    apply_stage_timings,
    apply_static_detail_stats,
    apply_structured_migration_state,
    apply_successful_source_state,
    apply_zero_extraction_source_state,
    browser_fallback_state_row,
    build_browser_fallback_circuit_breaker,
    circuit_breaker_until,
    derive_source_health_fields,
    excluded_source_skip_reason,
    normalize_source_state_payload,
    normalized_http_page_validators,
    read_previously_successful_sources,
    read_source_state,
    read_success_cache,
    refresh_next_eligible_check_at,
    set_browser_fallback_state,
    should_skip_static_source_for_structured_migration,
    snapshot_prior_source_state,
    source_rows_fingerprint,
    write_source_state,
    write_success_cache,
)


def _apply_report_to_entry(
    source_state_rows: dict[str, dict[str, Any]],
    *,
    source_name: str,
    report: dict[str, Any],
    canonical_rows: list[dict[str, Any]],
    finished_at: str,
    circuit_breaker_failures: int,
    circuit_breaker_cooldown_minutes: int,
    circuit_breaker_zero_kept: int,
    browser_fallback_cooldown_minutes: int = DEFAULT_BROWSER_FALLBACK_COOLDOWN_MINUTES,
) -> None:
    entry = dict(source_state_rows.get(source_name) or {})
    prior_state = snapshot_prior_source_state(entry)
    # The row the state update reads: the aggregate plus, for a single-board source, the
    # entry's own answer (status, exclusion, validators). See ``_state_report_view``.
    report = _state_report_view(report)
    _copy_report_fields(entry, report, finished_at)
    _apply_browser_state(
        entry,
        report,
        finished_at,
        circuit_breaker_cooldown_minutes,
        browser_fallback_cooldown_minutes,
    )

    details = apply_static_detail_stats(entry, report)
    apply_stage_timings(entry, report)
    # S6: persist rendered-empty confirmations before the status appliers so
    # the stamp survives an errored run (the errored applier may quarantine
    # but must not erase the accumulated evidence).
    apply_rendered_empty_state(entry, report=report, finished_at=finished_at)

    _apply_status_state(
        entry,
        report=report,
        source_name=source_name,
        canonical_rows=canonical_rows,
        finished_at=finished_at,
        circuit_breaker_failures=circuit_breaker_failures,
        circuit_breaker_cooldown_minutes=circuit_breaker_cooldown_minutes,
        circuit_breaker_zero_kept=circuit_breaker_zero_kept,
    )

    apply_structured_migration_state(
        entry,
        report=report,
        finished_at=finished_at,
        prior_state=prior_state,
    )
    apply_provider_coverage_state(
        entry,
        report=report,
        source_name=source_name,
        canonical_rows=canonical_rows,
        finished_at=finished_at,
    )
    entry.update(derive_source_health_fields(entry))
    source_state_rows[source_name] = entry
    _apply_detail_reports(
        source_state_rows,
        details=details,
        canonical_rows=canonical_rows,
        finished_at=finished_at,
        circuit_breaker_failures=circuit_breaker_failures,
        circuit_breaker_cooldown_minutes=circuit_breaker_cooldown_minutes,
        circuit_breaker_zero_kept=circuit_breaker_zero_kept,
        browser_fallback_cooldown_minutes=browser_fallback_cooldown_minutes,
    )


_ENTRY_VIEW_KEYS = (
    "cacheDecision",
    "cacheDecisionReason",
    "exclusionReason",
    "providerUrl",
    "httpStatus",
    "httpEtag",
    "httpLastModified",
    "httpPageValidators",
    "httpPageSeedAt",
    "httpProbeEchoAt",
    "httpProbeAsked",
    "httpProbeSentEtag",
    "httpProbeSentLastModified",
    "httpProbeEtag",
    "httpProbeLastModified",
    "httpProbeUnstableAt",
    "clearHttpEtag",
    "clearHttpLastModified",
    "clearHttpProbeEcho",
    "clearHttpProbeIgnored",
    "clearHttpProbeUnstable",
)


def _state_report_view(report: dict[str, Any]) -> dict[str, Any]:
    """The report row as the source-state update should read it.

    A static loader's own row *aggregates* the board it fetched: the answer that decides
    what happens next -- the exclusion and its reason, the validators, the HTTP status --
    is recorded on the entry report, which the pipeline publishes in ``details`` under the
    studio's name. Reading only the aggregate loses that answer for the loader name the
    cache decision looks up: a read-earned ETag never earns its 304, and a 304 never keeps
    the board asleep, because the row is a plain success that ran now.

    Hoist only when the entry is unambiguous. A source with several entries has no single
    answer to carry up, and guessing one would ask the board with another board's tag.
    """
    details = report.get("details")
    if not (isinstance(details, list) and len(details) == 1 and isinstance(details[0], dict)):
        return report
    entry = details[0]
    view = dict(report)
    row_status = clean_text(report.get("status"))
    entry_status = clean_text(entry.get("status"))
    if entry_status and (not row_status or row_status == "ok"):
        # ``ok`` on the row only says the fetch did not raise; the entry knows whether the
        # board was read, skipped as unchanged, or failed.
        view["status"] = entry_status
    for key in _ENTRY_VIEW_KEYS:
        if view.get(key) in (None, "", 0, [], {}):
            value = entry.get(key)
            if value not in (None, "", 0, [], {}):
                view[key] = value
    return view


def _store_fetch_provenance(entry: dict[str, Any], report: dict[str, Any]) -> None:
    """Record which endpoint answered, so validators cannot outlive their URL.

    A board's state is keyed by its name, so without this the tags above are
    indistinguishable from tags earned at a different URL -- and a host move (a
    Greenhouse board corrected from the US to the EU API) would ask the new endpoint
    with the old one's tag.
    """
    fetch_url = (
        clean_text(report.get("providerUrl"))
        or clean_text(report.get("sourceUrl"))
        or clean_text(report.get("listingUrl"))
    )
    if fetch_url:
        entry["lastFetchUrl"] = normalize_url(fetch_url)


def _copy_report_quarantine(entry: dict[str, Any], report: dict[str, Any]) -> None:
    quarantined_until = clean_text(report.get("quarantinedUntilAt"))
    if quarantined_until:
        entry["quarantinedUntilAt"] = quarantined_until
    cooldown_reason = clean_text(report.get("cooldownReason"))
    if cooldown_reason:
        entry["cooldownReason"] = cooldown_reason


def _copy_report_fields(
    entry: dict[str, Any],
    report: dict[str, Any],
    finished_at: str,
) -> None:
    entry["lastRunAt"] = finished_at
    entry["lastCheckedAt"] = finished_at
    entry["lastStatus"] = clean_text(report.get("status"))
    entry["lastAdapter"] = clean_text(report.get("adapter")) or clean_text(entry.get("lastAdapter"))
    for key in ("sourceId", "sourceIdentity", "listingUrl", "sourceUrl"):
        value = clean_text(report.get(key))
        if value:
            entry[key] = value
    entry["lastDurationMs"] = int(report.get("durationMs") or 0)
    entry["lastFetchedCount"] = int(report.get("fetchedCount") or 0)
    entry["lastKeptCount"] = int(report.get("keptCount") or 0)
    entry["lastJobsFound"] = int(report.get("keptCount") or 0)
    _copy_report_quarantine(entry, report)
    entry["cacheDecision"] = clean_text(report.get("cacheDecision")) or clean_text(
        entry.get("cacheDecision")
    )
    entry["cacheDecisionReason"] = clean_text(report.get("cacheDecisionReason")) or clean_text(
        entry.get("cacheDecisionReason")
    )
    if clean_text(report.get("listingFingerprint")):
        entry["lastListingFingerprint"] = clean_text(report.get("listingFingerprint"))
        entry["lastListingCheckedAt"] = clean_text(report.get("listingCheckedAt")) or finished_at
    if clean_text(report.get("httpEtag")):
        entry["lastHttpEtag"] = clean_text(report.get("httpEtag"))
    elif bool(report.get("clearHttpEtag")):
        # A 200 probe that carried no ETag: the board stopped publishing the one
        # on file, so persisting it would keep asking with a retired tag.
        entry.pop("lastHttpEtag", None)
    if clean_text(report.get("httpLastModified")):
        entry["lastHttpLastModified"] = clean_text(report.get("httpLastModified"))
    elif bool(report.get("clearHttpLastModified")):
        entry.pop("lastHttpLastModified", None)
    if "httpPageValidators" in report:
        # A multi-page probe reports every configured page's current validator,
        # and its presence is the whole answer: a map that lost its last entry
        # retires the field instead of leaving tags the board no longer serves.
        page_validators = normalized_http_page_validators(report.get("httpPageValidators"))
        if page_validators:
            entry["lastHttpPageValidators"] = page_validators
        else:
            entry.pop("lastHttpPageValidators", None)
    if clean_text(report.get("httpPageSeedAt")):
        entry["lastHttpPageSeedAt"] = clean_text(report.get("httpPageSeedAt"))
    echo_at = clean_text(report.get("httpProbeEchoAt"))
    if echo_at:
        # Retirement takes two consecutive asks. A single echo can be a CDN cache miss on
        # the HEAD, and the cost of believing it is a week of full reads for a board that
        # would have answered 304, while the gain is one HEAD per window. A candidate left
        # by an earlier ask is what turns this echo into proof. The equality check keeps a
        # report applied twice in one run from confirming itself.
        prior_echo = clean_text(entry.get("lastHttpProbeEchoAt"))
        if prior_echo and prior_echo != echo_at:
            entry["lastHttpProbeIgnoredAt"] = echo_at
        entry["lastHttpProbeEchoAt"] = echo_at
    elif bool(report.get("clearHttpProbeEcho")):
        entry.pop("lastHttpProbeEchoAt", None)
    unstable_at = clean_text(report.get("httpProbeUnstableAt"))
    if unstable_at:
        # The read that followed a conditional 200 published a third validator, so no
        # stored tag can match this board and the HEAD in front of its next read can only
        # answer 200. A board that publishes once between the two requests looks the same
        # from here, so one window is an observation; a second consecutive one retires the
        # probe, and a 304 or a stable pair clears the streak.
        prior_unstable = clean_text(entry.get("lastHttpProbeUnstableAt"))
        if prior_unstable and prior_unstable != unstable_at:
            entry["lastHttpProbeIgnoredAt"] = unstable_at
        entry["lastHttpProbeUnstableAt"] = unstable_at
    elif bool(report.get("clearHttpProbeUnstable")):
        entry.pop("lastHttpProbeUnstableAt", None)
    if bool(report.get("clearHttpProbeIgnored")):
        entry.pop("lastHttpProbeIgnoredAt", None)
        entry.pop("lastHttpProbeUnstableAt", None)
    if int(report.get("httpStatus") or 0) > 0:
        entry["lastHttpStatus"] = int(report.get("httpStatus") or 0)
    _store_fetch_provenance(entry, report)


def _apply_browser_state(
    entry: dict[str, Any],
    report: dict[str, Any],
    finished_at: str,
    circuit_breaker_cooldown_minutes: int,
    browser_fallback_cooldown_minutes: int = DEFAULT_BROWSER_FALLBACK_COOLDOWN_MINUTES,
) -> None:
    apply_browser_escalation_state(
        entry,
        report=report,
        finished_at=finished_at,
        circuit_breaker_cooldown_minutes=circuit_breaker_cooldown_minutes,
    )
    apply_source_browser_fallback_cooldown(
        entry,
        report=report,
        finished_at=finished_at,
        cooldown_minutes=browser_fallback_cooldown_minutes,
    )
    if entry["lastKeptCount"] > 0:
        for key in (
            "browserEscalationEligible",
            "browserEscalationEligibleAt",
            "browserEscalationEligibilityReason",
        ):
            entry.pop(key, None)


def _apply_status_state(
    entry: dict[str, Any],
    *,
    report: dict[str, Any],
    source_name: str,
    canonical_rows: list[dict[str, Any]],
    finished_at: str,
    circuit_breaker_failures: int,
    circuit_breaker_cooldown_minutes: int,
    circuit_breaker_zero_kept: int,
) -> None:
    skip_reason = ""
    zero_reason = zero_extraction_reason(report)
    if zero_reason:
        apply_zero_extraction_source_state(
            entry,
            report=report,
            source_name=source_name,
            canonical_rows=canonical_rows,
            finished_at=finished_at,
            circuit_breaker_cooldown_minutes=circuit_breaker_cooldown_minutes,
            circuit_breaker_zero_kept=circuit_breaker_zero_kept,
            reason=zero_reason,
            preserve_failure_count=not clean_text(entry.get("lastNonEmptyAt")),
        )
    elif entry["lastStatus"] == "ok":
        apply_successful_source_state(
            entry,
            report=report,
            source_name=source_name,
            canonical_rows=canonical_rows,
            finished_at=finished_at,
            circuit_breaker_cooldown_minutes=circuit_breaker_cooldown_minutes,
            circuit_breaker_zero_kept=circuit_breaker_zero_kept,
        )
    elif entry["lastStatus"] == "error":
        apply_errored_source_state(
            entry,
            report=report,
            finished_at=finished_at,
            circuit_breaker_failures=circuit_breaker_failures,
            circuit_breaker_cooldown_minutes=circuit_breaker_cooldown_minutes,
            source_name=source_name,
        )
    elif entry["lastStatus"] == "excluded":
        skip_reason = excluded_source_skip_reason(report)
        apply_excluded_source_state(entry, report=report, finished_at=finished_at)
    else:
        return
    refresh_next_eligible_check_at(
        entry,
        source_name=source_name,
        finished_at=finished_at,
        skip_reason=skip_reason,
    )


def _apply_detail_reports(
    source_state_rows: dict[str, dict[str, Any]],
    *,
    details: list[dict[str, Any]],
    canonical_rows: list[dict[str, Any]],
    finished_at: str,
    circuit_breaker_failures: int,
    circuit_breaker_cooldown_minutes: int,
    circuit_breaker_zero_kept: int,
    browser_fallback_cooldown_minutes: int = DEFAULT_BROWSER_FALLBACK_COOLDOWN_MINUTES,
) -> None:
    for item in details:
        detail_name = clean_text(item.get("name")) if isinstance(item, dict) else ""
        if detail_name:
            _apply_report_to_entry(
                source_state_rows,
                source_name=detail_name,
                report=item,
                canonical_rows=canonical_rows,
                finished_at=finished_at,
                circuit_breaker_failures=circuit_breaker_failures,
                circuit_breaker_cooldown_minutes=circuit_breaker_cooldown_minutes,
                circuit_breaker_zero_kept=circuit_breaker_zero_kept,
                browser_fallback_cooldown_minutes=browser_fallback_cooldown_minutes,
            )


def update_source_state_rows(
    *,
    source_state_rows: dict[str, dict[str, Any]],
    source_reports: list[dict[str, Any]],
    canonical_rows: list[dict[str, Any]],
    finished_at: str,
    circuit_breaker_failures: int,
    circuit_breaker_cooldown_minutes: int,
    circuit_breaker_zero_kept: int = 3,
    browser_fallback_cooldown_minutes: int = DEFAULT_BROWSER_FALLBACK_COOLDOWN_MINUTES,
) -> dict[str, dict[str, Any]]:
    next_rows = dict(source_state_rows or {})
    for report in source_reports:
        source_name = clean_text(report.get("name")) if isinstance(report, dict) else ""
        if not source_name:
            continue
        _apply_report_to_entry(
            next_rows,
            source_name=source_name,
            report=report,
            canonical_rows=canonical_rows,
            finished_at=finished_at,
            circuit_breaker_failures=circuit_breaker_failures,
            circuit_breaker_cooldown_minutes=circuit_breaker_cooldown_minutes,
            circuit_breaker_zero_kept=circuit_breaker_zero_kept,
            browser_fallback_cooldown_minutes=browser_fallback_cooldown_minutes,
        )
    return next_rows


__all__ = [
    "source_rows_fingerprint",
    "normalize_source_state_payload",
    "should_skip_static_source_for_structured_migration",
    "read_source_state",
    "write_source_state",
    "circuit_breaker_until",
    "apply_circuit_breaker_exclusions",
    "append_excluded_default_sources",
    "update_source_state_rows",
    "read_previously_successful_sources",
    "read_success_cache",
    "browser_fallback_state_row",
    "build_browser_fallback_circuit_breaker",
    "set_browser_fallback_state",
    "write_success_cache",
]
