"""Incremental fetch TTL, cadence, and cache-decision helpers.

AI boundary owns: incremental fetch cache decisions, TTL/cadence policy, and source freshness helpers.
AI boundary implement in: this file for incremental decision policy; persisted source-state rows stay in state_source_* leaves.
AI boundary search before contracts: pipeline source execution, source state records, and incremental fetch tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused incremental state tests.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

from src.jobs.common.datetime_utils import parse_datetime
from src.jobs.text_utils import clean_text, norm_text
from src.jobs_fetcher_registry import SOURCE_REPORT_META
from src.shared.source_counter_aliases import read_counter

from .common import config as common_config

DEFAULT_INCREMENTAL_FETCH_ENABLED = common_config.DEFAULT_INCREMENTAL_FETCH_ENABLED
DEFAULT_INCREMENTAL_PROVIDER_STABLE_MINUTES = (
    common_config.DEFAULT_INCREMENTAL_PROVIDER_STABLE_MINUTES
)
DEFAULT_INCREMENTAL_STATIC_LISTING_MINUTES = (
    common_config.DEFAULT_INCREMENTAL_STATIC_LISTING_MINUTES
)
DEFAULT_INCREMENTAL_EMPTY_SOURCE_MINUTES = common_config.DEFAULT_INCREMENTAL_EMPTY_SOURCE_MINUTES
DEFAULT_INCREMENTAL_EMPTY_SOURCE_MIN_ZERO_RUNS = int(
    common_config.DEFAULT_INCREMENTAL_EMPTY_SOURCE_MIN_ZERO_RUNS
)
DEFAULT_INCREMENTAL_DEAD_SOURCE_MINUTES = common_config.DEFAULT_INCREMENTAL_DEAD_SOURCE_MINUTES

# A board that answered and kept nothing gets a recheck window of its own. It is not a
# failure, so the failure circuit breaker does not cover it, and returning it every run
# is the single largest recurring fetch cost: 227 of the 526 failed rows in
# fetch_a7225e7489 were `no_jobs`.
NO_JOBS_RECHECK_MINUTES = 7 * 24 * 60

_STATIC_DEAD_SOURCE_TOKENS = (
    "dead_listing_page",
    "parser_stale",
    "fetch_ok_extract_zero",
    "js_required",
    "site_changed",
    "anti_bot_or_challenge",
    "empty_confirmed",
    "needs_review",
)

# Skip reasons that mean the board was never actually fetched. A run that skips a source
# for one of these has learned nothing new about it, so it must not push the source's
# next-eligible time forward.
#
# ``not_modified_304`` is included deliberately even though it is a real HTTP exchange: a
# 304 asserts the cached copy is current, which is a reason to leave the deadline alone
# rather than to extend it. ``static_revalidated_fresh`` is the window a 304 then earns;
# it is the same kind of skip, and sliding the deadline on it would let the run cadence
# decide when the probe happens instead of the listing window.
NON_FETCH_SKIP_REASONS = frozenset(
    {
        "cache_within_freshness_window",
        "dynamic_redundant_provider",
        "not_modified_304",
        "skip_fresh",
        "static_empty_fresh",
        "static_revalidated_fresh",
        "within_freshness_window",
        "no_jobs_recheck_due_later",
    }
)

# Stored decision reasons that mean the last listing exchange was a 304 (or the skip it
# earned). A board in this state has a current stored copy and a validator to ask with, so
# its next move is a window skip or another HEAD -- never a full read.
_REVALIDATED_DECISION_REASONS = frozenset({"not_modified_304", "static_revalidated_fresh"})


def is_non_fetch_skip_reason(reason: Any) -> bool:
    """Whether this skip reason means the board was not fetched for its own sake.

    Advancing a deadline on a skip makes eligibility a function of how often the pipeline
    runs rather than of the configured freshness window, so a source skipped often enough
    is never fetched at all.
    """
    token = norm_text(reason)
    return bool(token) and any(marker in token for marker in NON_FETCH_SKIP_REASONS)


def _has_stored_validators(entry: dict[str, Any]) -> bool:
    """Whether the board has a tag to ask a conditional probe with.

    A single-page board stores one ETag/Last-Modified pair; a multi-page board
    stores one per configured page and keeps the first page's pair too. Either
    is enough for the board to skip its window after a 304.
    """
    if clean_text(entry.get("lastHttpEtag")) or clean_text(entry.get("lastHttpLastModified")):
        return True
    page_validators = entry.get("lastHttpPageValidators")
    return bool(isinstance(page_validators, dict) and page_validators)


def _zero_kept_streak(entry: dict[str, Any]) -> int:
    # Canonical-first via the shared policy leaf (Phase 3 of the counter
    # collapse); zeroKeptStreak is a defensive third spelling covered by the
    # alias map (zero occurrences in real state, audited 2026-09-09).
    return int(read_counter(entry, "consecutiveZeroKept") or 0)


def _has_consecutive_failures(entry: dict[str, Any]) -> bool:
    return int(entry.get("consecutiveFailures") or 0) > 0


def should_skip_source_by_ttl(
    source_name: str,
    state_rows: dict[str, dict[str, Any]],
    ttl_minutes: int,
) -> bool:
    if ttl_minutes <= 0:
        return False
    entry = state_rows.get(source_name)
    if not isinstance(entry, dict):
        return False
    if _has_consecutive_failures(entry):
        return False
    last_success = parse_datetime(entry.get("lastSuccessAt"))
    if not last_success:
        return False
    age_seconds = max(0.0, (datetime.now(UTC) - last_success).total_seconds())
    return age_seconds < float(ttl_minutes * 60)


def should_skip_source_by_cadence(
    source_name: str,
    state_rows: dict[str, dict[str, Any]],
    *,
    hot_minutes: int,
    cold_minutes: int,
) -> bool:
    entry = state_rows.get(source_name)
    if not isinstance(entry, dict):
        return False
    if _has_consecutive_failures(entry):
        return False
    baseline = parse_datetime(entry.get("lastSuccessAt"))
    if not baseline:
        return False
    cadence_minutes = max(1, int(cold_minutes or 1))
    last_changed = parse_datetime(entry.get("lastChangedAt"))
    if last_changed:
        age_since_change_seconds = max(0.0, (datetime.now(UTC) - last_changed).total_seconds())
        if age_since_change_seconds <= 24 * 60 * 60:
            cadence_minutes = max(1, int(hot_minutes or 1))
    age_seconds = max(0.0, (datetime.now(UTC) - baseline).total_seconds())
    return age_seconds < float(cadence_minutes * 60)


def adapter_for_cache(source_name: str, entry: dict[str, Any], adapter: str = "") -> str:
    explicit = clean_text(adapter)
    if explicit:
        return explicit
    if clean_text(source_name).startswith("static_source::"):
        return "static"
    from_meta = clean_text(SOURCE_REPORT_META.get(source_name, {}).get("adapter"))
    if from_meta:
        return from_meta
    return clean_text(entry.get("lastAdapter"))


def decision_window_minutes(entry: dict[str, Any], *, adapter: str) -> int:
    last_kept = int(entry.get("lastKeptCount") or entry.get("lastJobsFound") or 0)
    last_status = norm_text(entry.get("lastStatus"))
    last_error = norm_text(entry.get("lastError"))
    if adapter == "static":
        if last_status == "error" and any(
            token in last_error for token in _STATIC_DEAD_SOURCE_TOKENS
        ):
            return DEFAULT_INCREMENTAL_DEAD_SOURCE_MINUTES
        if last_kept <= 0:
            return DEFAULT_INCREMENTAL_EMPTY_SOURCE_MINUTES
        return DEFAULT_INCREMENTAL_STATIC_LISTING_MINUTES
    if last_kept <= 0:
        return DEFAULT_INCREMENTAL_EMPTY_SOURCE_MINUTES
    changed_at = parse_datetime(entry.get("lastChangedAt"))
    if changed_at:
        age_since_change_seconds = max(0.0, (datetime.now(UTC) - changed_at).total_seconds())
        if age_since_change_seconds <= 24 * 60 * 60:
            return common_config.DEFAULT_HOT_SOURCE_CADENCE_MINUTES
    return DEFAULT_INCREMENTAL_PROVIDER_STABLE_MINUTES


def compute_no_jobs_next_check_at(checked_at: str) -> str:
    """When a zero-kept board is worth asking again, or ``""`` for an unreadable clock."""
    checked_dt = parse_datetime(checked_at)
    if not checked_dt:
        return ""
    return (checked_dt + timedelta(minutes=NO_JOBS_RECHECK_MINUTES)).isoformat()


def compute_next_eligible_check_at(entry: dict[str, Any], *, adapter: str, checked_at: str) -> str:
    checked_dt = parse_datetime(checked_at)
    if not checked_dt:
        return ""
    window_minutes = decision_window_minutes(entry, adapter=adapter)
    return (checked_dt + timedelta(minutes=max(1, int(window_minutes or 1)))).isoformat()


def _is_rate_limit_cooldown(entry: dict[str, Any]) -> bool:
    persisted_reason = norm_text(entry.get("cooldownReason"))
    if persisted_reason in {"http_429", "429", "rate_limit", "rate_limit_cooldown"}:
        return True
    last_error = norm_text(entry.get("lastError"))
    return (
        "429" in last_error
        or "too many requests" in last_error
        or "rate limit" in last_error
        or "rate_limit" in last_error
    )


def _quarantine_decision(entry: dict[str, Any], now_dt: datetime) -> dict[str, str] | None:
    quarantined_until = parse_datetime(entry.get("quarantinedUntilAt"))
    if quarantined_until and quarantined_until > now_dt:
        # A provider board's circuit breaker lives on its own state row.  The
        # family loader still runs, but this board does no network work.
        reason = (
            "rate_limit_cooldown" if _is_rate_limit_cooldown(entry) else "circuit_breaker_active"
        )
        return {"cacheDecision": "cooldown_skip", "cacheDecisionReason": reason}
    return None


def _no_jobs_recheck_decision(entry: dict[str, Any], now_dt: datetime) -> dict[str, str] | None:
    no_jobs_recheck = parse_datetime(entry.get("nextCheckAt"))
    if (
        no_jobs_recheck
        and no_jobs_recheck > now_dt
        and str(entry.get("lastStatus") or "").lower() != "error"
    ):
        # A board that answered and kept nothing waits its recheck window instead of
        # returning every run. The reason keeps the skip visible: the row is reported
        # as excluded, not hidden.
        return {
            "cacheDecision": "skip_fresh",
            "cacheDecisionReason": "no_jobs_recheck_due_later",
        }
    return None


def _next_eligible_decision(
    entry: dict[str, Any], now_dt: datetime, effective_adapter: str
) -> dict[str, str] | None:
    next_eligible = parse_datetime(entry.get("nextEligibleCheckAt"))
    if not next_eligible or next_eligible <= now_dt:
        return None
    if effective_adapter == "static" and not _has_fetch_success_history(entry):
        return {"cacheDecision": "run_now", "cacheDecisionReason": "no_success_history"}
    return _future_next_eligible_decision(entry)


def _early_provider_cache_decision(
    entry: dict[str, Any],
    now_dt: datetime,
    effective_adapter: str,
    respect_quarantine: bool,
) -> dict[str, str] | None:
    if respect_quarantine:
        quarantine = _quarantine_decision(entry, now_dt)
        if quarantine:
            return quarantine
    if effective_adapter != "static" and norm_text(entry.get("lastStatus")) == "error":
        # A failed provider board must retry automatically on the next run; the
        # freshness window it may have earned before the failure cannot park it.
        # Quarantine still owns repeated failures and circuit braking.
        return {"cacheDecision": "run_now", "cacheDecisionReason": "provider_error_retry"}
    return None


def get_incremental_cache_decision(
    source_name: str,
    state_rows: dict[str, dict[str, Any]],
    *,
    adapter: str = "",
    force_refresh_all: bool = False,
    respect_quarantine: bool = False,
) -> dict[str, str]:
    if force_refresh_all or not DEFAULT_INCREMENTAL_FETCH_ENABLED:
        return {"cacheDecision": "run_now", "cacheDecisionReason": "force_refresh_all"}
    entry = state_rows.get(source_name)
    if not isinstance(entry, dict):
        return {"cacheDecision": "run_now", "cacheDecisionReason": "no_cache_state"}
    effective_adapter = adapter_for_cache(source_name, entry, adapter=adapter)
    now_dt = datetime.now(UTC)
    early_decision = _early_provider_cache_decision(
        entry, now_dt, effective_adapter, respect_quarantine
    )
    if early_decision:
        return early_decision
    no_jobs_recheck = _no_jobs_recheck_decision(entry, now_dt)
    if no_jobs_recheck:
        return no_jobs_recheck
    next_eligible = _next_eligible_decision(entry, now_dt, effective_adapter)
    if next_eligible:
        return next_eligible
    personio_decision = _personio_cooldown_decision(entry, now_dt, effective_adapter)
    if personio_decision:
        return personio_decision
    last_success = parse_datetime(entry.get("lastSuccessAt"))
    if not last_success:
        return {"cacheDecision": "run_now", "cacheDecisionReason": "no_success_history"}
    age_seconds = max(0.0, (now_dt - last_success).total_seconds())
    if effective_adapter == "static":
        return _static_cache_decision(entry, age_seconds)
    return _provider_cache_decision(entry, age_seconds, now_dt)


def _has_fetch_success_history(entry: dict[str, Any]) -> bool:
    return bool(
        parse_datetime(entry.get("lastSuccessAt"))
        or parse_datetime(entry.get("lastSuccessfulFetchAt"))
        or parse_datetime(entry.get("lastNonEmptyAt"))
    )


def _future_next_eligible_decision(entry: dict[str, Any]) -> dict[str, str]:
    last_decision = clean_text(entry.get("cacheDecision")) or "skip_fresh"
    last_reason = clean_text(entry.get("cacheDecisionReason")) or "within_freshness_window"
    if last_decision == "run_now":
        last_decision = "skip_fresh"
        last_reason = "within_freshness_window"
    return {"cacheDecision": last_decision, "cacheDecisionReason": last_reason}


def _personio_cooldown_decision(
    entry: dict[str, Any],
    now_dt: datetime,
    adapter: str,
) -> dict[str, str] | None:
    if adapter != "personio":
        return None
    last_error = norm_text(entry.get("lastError"))
    last_failure_at = parse_datetime(entry.get("lastFailureAt"))
    cooldown_cutoff = now_dt - timedelta(
        minutes=max(1, int(common_config.DEFAULT_INCREMENTAL_EMPTY_SOURCE_MINUTES))
    )
    if "429" in last_error and last_failure_at and last_failure_at >= cooldown_cutoff:
        return {
            "cacheDecision": "cooldown_skip",
            "cacheDecisionReason": "personio_rate_limited",
        }
    return None


def _static_cache_decision(entry: dict[str, Any], age_seconds: float) -> dict[str, str]:
    last_kept = int(entry.get("lastKeptCount") or entry.get("lastJobsFound") or 0)
    last_status = norm_text(entry.get("lastStatus"))
    last_error = norm_text(entry.get("lastError"))
    if (
        clean_text(entry.get("lastListingFingerprint"))
        and last_kept > 0
        and age_seconds < float(DEFAULT_INCREMENTAL_STATIC_LISTING_MINUTES * 60)
    ):
        return {"cacheDecision": "listing_only", "cacheDecisionReason": "static_listing_fresh"}
    if (
        last_status == "error"
        and any(token in last_error for token in _STATIC_DEAD_SOURCE_TOKENS)
        and age_seconds < float(DEFAULT_INCREMENTAL_DEAD_SOURCE_MINUTES * 60)
    ):
        return {
            "cacheDecision": "skip_fresh",
            "cacheDecisionReason": "static_dead_or_stale_fresh",
        }
    if (
        last_kept <= 0
        and age_seconds < float(DEFAULT_INCREMENTAL_EMPTY_SOURCE_MINUTES * 60)
        and _zero_kept_streak(entry) >= DEFAULT_INCREMENTAL_EMPTY_SOURCE_MIN_ZERO_RUNS
    ):
        return {"cacheDecision": "skip_fresh", "cacheDecisionReason": "static_empty_fresh"}
    if (
        last_kept <= 0
        and last_status != "error"
        and (
            _zero_kept_streak(entry) >= DEFAULT_INCREMENTAL_EMPTY_SOURCE_MIN_ZERO_RUNS
            or (_zero_kept_streak(entry) >= 1 and _has_stored_validators(entry))
        )
        and age_seconds >= float(DEFAULT_INCREMENTAL_EMPTY_SOURCE_MINUTES * 60)
    ):
        # Zero-kept boards are where most of the static fetch cost sits: a board
        # with no jobs can only reproduce that zero by downloading the same
        # document again. Once its empty window has expired it asks the same
        # cheap question a kept board asks. A single zero-kept run without a
        # validator is still not trusted -- it falls through to the full read,
        # which is also what makes the streak grow until the window applies. A
        # stored validator is its own confirmation: a 304 says the document that
        # read zero is the document served now, which is exactly the finding the
        # second read used to buy. Rendered-card boards keep the full read, but
        # that is decided in the flow, which knows the host.
        return {
            "cacheDecision": "revalidate_only",
            "cacheDecisionReason": "static_empty_revalidate_due",
        }
    if (
        last_kept > 0
        and last_status != "error"
        and age_seconds >= float(DEFAULT_INCREMENTAL_STATIC_LISTING_MINUTES * 60)
    ):
        # A board that kept jobs and is past the listing window asks the cheap
        # question first: the flow sends a HEAD (seeding ETag/Last-Modified on
        # the first run), and a 304 completes the source without fetching or
        # parsing. Boards whose last run failed stay on run_now -- a 304 would
        # clear the failure without ever fetching them.
        return {"cacheDecision": "revalidate_only", "cacheDecisionReason": "static_revalidate_due"}
    if norm_text(
        entry.get("cacheDecisionReason")
    ) in _REVALIDATED_DECISION_REASONS and _has_stored_validators(entry):
        if last_kept <= 0 and _zero_kept_streak(entry) >= 1:
            # A zero-kept board's 304 is the confirmation its streak was waiting
            # for, so it satisfies the empty window rather than the listing one:
            # the board waits that window out instead of repeating the read the
            # probe just replaced. Past the window the branch above has already
            # returned the next probe. A board that kept jobs and got a 304 has no
            # zero streak, and keeps the listing window below.
            return {
                "cacheDecision": "skip_fresh",
                "cacheDecisionReason": "static_empty_fresh",
            }
        # The previous run answered 304, and its report kept nothing, so lastKeptCount
        # no longer says the board has jobs. The validators still do. The listing read
        # has its own window: the 304 refreshed the success clock, so the board waits
        # that window out and then asks again, instead of spending a HEAD on every run
        # in between. A 200 falls through to the full read as soon as it is due.
        if age_seconds < float(DEFAULT_INCREMENTAL_STATIC_LISTING_MINUTES * 60):
            return {
                "cacheDecision": "skip_fresh",
                "cacheDecisionReason": "static_revalidated_fresh",
            }
        return {"cacheDecision": "revalidate_only", "cacheDecisionReason": "static_revalidate_due"}
    return {"cacheDecision": "run_now", "cacheDecisionReason": "static_refresh_due"}


def _provider_cache_decision(
    entry: dict[str, Any],
    age_seconds: float,
    now_dt: datetime,
) -> dict[str, str]:
    last_kept = int(entry.get("lastKeptCount") or entry.get("lastJobsFound") or 0)
    has_validators = bool(
        clean_text(entry.get("lastHttpEtag")) or clean_text(entry.get("lastHttpLastModified"))
    )
    if (
        last_kept <= 0
        and age_seconds < float(DEFAULT_INCREMENTAL_EMPTY_SOURCE_MINUTES * 60)
        and _zero_kept_streak(entry) >= DEFAULT_INCREMENTAL_EMPTY_SOURCE_MIN_ZERO_RUNS
    ):
        return {"cacheDecision": "skip_fresh", "cacheDecisionReason": "empty_source_fresh"}
    changed_at = parse_datetime(entry.get("lastChangedAt"))
    if changed_at:
        age_since_change_seconds = max(0.0, (now_dt - changed_at).total_seconds())
        if age_since_change_seconds <= 24 * 60 * 60 and age_seconds < float(
            common_config.DEFAULT_HOT_SOURCE_CADENCE_MINUTES * 60
        ):
            return {"cacheDecision": "skip_fresh", "cacheDecisionReason": "provider_hot_fresh"}
    if age_seconds < float(DEFAULT_INCREMENTAL_PROVIDER_STABLE_MINUTES * 60):
        if has_validators:
            return {
                "cacheDecision": "revalidate_only",
                "cacheDecisionReason": "provider_stable_revalidate",
            }
        return {"cacheDecision": "skip_fresh", "cacheDecisionReason": "provider_stable_fresh"}
    return {"cacheDecision": "run_now", "cacheDecisionReason": "provider_refresh_due"}
