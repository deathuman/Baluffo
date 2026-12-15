"""Shared defaults/constants for jobs fetching pipeline."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from src.baluffo_config import get_storage_defaults

DEFAULT_TIMEOUT_S = 15
DEFAULT_RETRIES = 2
DEFAULT_BACKOFF_S = 1.2
DEFAULT_FETCH_STRATEGY = "auto"
DEFAULT_FETCH_MAX_WORKERS = 16
DEFAULT_FETCH_MAX_PER_DOMAIN = 3
DEFAULT_STATIC_FETCH_MAX_PER_DOMAIN = 6
DEFAULT_ADAPTER_HTTP_CONCURRENCY = 48
DEFAULT_GOOGLE_SHEETS_REDIRECT_CONCURRENCY = 8
DEFAULT_HOT_SOURCE_CADENCE_MINUTES = 15
DEFAULT_COLD_SOURCE_CADENCE_MINUTES = 60
DEFAULT_SOURCE_TTL_MINUTES = 360
DEFAULT_CIRCUIT_BREAKER_FAILURES = 3
DEFAULT_CIRCUIT_BREAKER_ZERO_KEPT = 3
DEFAULT_CIRCUIT_BREAKER_COOLDOWN_MINUTES = 180
DEFAULT_BROWSER_FALLBACK_COOLDOWN_MINUTES = 30
DEFAULT_BROWSER_FALLBACK_MAX_WORKERS = -1
DEFAULT_INCREMENTAL_FETCH_ENABLED = True
DEFAULT_INCREMENTAL_PROVIDER_STABLE_MINUTES = 60
DEFAULT_INCREMENTAL_STATIC_LISTING_MINUTES = 180
DEFAULT_INCREMENTAL_EMPTY_SOURCE_MINUTES = 12 * 60
DEFAULT_INCREMENTAL_EMPTY_SOURCE_MIN_ZERO_RUNS = 2
DEFAULT_INCREMENTAL_DEAD_SOURCE_MINUTES = 24 * 60

# Fetch stage hard ceiling, per source. Adapter budgets bound individual requests,
# but a loader can wedge outside them: a 7.8 MB detail page spent 66 minutes in a
# pure parse against a 90 s static budget and held a 2 036-source run open. The
# stage abandons a source that has not returned inside this wall clock, records it
# as a timeout, and keeps its slot counted. 900 s is above the 90 s static budget
# plus its six pagination extensions (630 s) and below the 1200 s fetch-child wait.
# 0 disables the ceiling.
DEFAULT_FETCH_SOURCE_CEILING_S = 900.0
FETCH_SOURCE_CEILING_ENV = "BALUFFO_FETCH_SOURCE_CEILING_S"

UNKNOWN_COMPANY_LABEL = "Unknown company"
UNTRUSTWORTHY_COMPANY_LABELS = {
    "game",
    "tech",
    "game company",
    "tech company",
    "gaming company",
    "technology company",
    "giant enemy crab",
    "farbridge",
    "enduring games",
}

_STORAGE_DEFAULTS = get_storage_defaults()
DEFAULT_OUTPUT_DIR = Path(_STORAGE_DEFAULTS["data_dir"])
DEFAULT_SOCIAL_CONFIG_PATH = Path(_STORAGE_DEFAULTS["social_sources_config_path"])
DEFAULT_SOCIAL_LOOKBACK_MINUTES = 30
DEFAULT_SOCIAL_MIN_CONFIDENCE = 40
REMOTE_OK_URLS = [
    "https://remoteok.com/api",
    "https://remoteok.io/api",
]
REMOTIVE_API_URLS = [
    "https://remotive.com/api/remote-jobs",
]
GAMES_INDUSTRY_URLS = [
    "https://jobs.gamesindustry.biz",
    "https://jobs.gamesindustry.biz/jobs",
]
EPIC_CAREERS_API_URL = "https://greenhouse-service.debc.live.use1a.on.epicgames.com/api/job"
WELLFOUND_URLS = [
    "https://wellfound.com/jobs?query=game+developer",
    "https://wellfound.com/jobs?query=unity",
    "https://wellfound.com/jobs?query=unreal",
]
DEFAULT_STATIC_DETAIL_HEURISTICS_PROFILE = "balanced"
DEFAULT_STATIC_DETAIL_CONCURRENCY = 10
DEFAULT_SCRAPY_VALIDATION_STRICT = True
DEFAULT_CANONICAL_STRICT_URL = False

SOURCE_REGISTRY_ACTIVE_PATH = DEFAULT_OUTPUT_DIR / "source-registry-active.json"
SOURCE_REGISTRY_PENDING_PATH = DEFAULT_OUTPUT_DIR / "source-registry-pending.json"
SOURCE_APPROVAL_STATE_PATH = DEFAULT_OUTPUT_DIR / "source-approval-state.json"
SCRAPY_BROWSER_QUEUE_PATH = DEFAULT_OUTPUT_DIR / "jobs-browser-fallback-queue.json"

# Classifications that cause a static/scrapy_static source to be added to the browser fallback queue.
# Keep in sync with plugins/static/_heuristics.py CLASSIFICATION_* constants.
STATIC_CLASSIFICATIONS_FOR_BROWSER_QUEUE: frozenset = frozenset(
    {
        "anti_bot_or_challenge",
        "blocked_or_challenge",
        "rate_limited",
        "timeout",
    }
)

REQUIRED_FIELDS = [
    "title",
    "company",
    "city",
    "country",
    "workType",
    "contractType",
    "jobLink",
    "sector",
    "profession",
]

OPTIONAL_FIELDS = [
    "source",
    "sourceJobId",
    "fetchedAt",
    "postedAt",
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
    "dedupKey",
    "qualityScore",
    "focusScore",
    "sourceBundleCount",
    "sourceBundle",
    "locations",
    "locationSummary",
]

OUTPUT_FIELDS = ["id", *REQUIRED_FIELDS, "companyType", "description", *OPTIONAL_FIELDS]
LIGHTWEIGHT_OUTPUT_FIELDS = [
    "id",
    "title",
    "company",
    "city",
    "country",
    "workType",
    "contractType",
    "jobLink",
    "sector",
    "profession",
    "locations",
    "locationSummary",
    "source",
    "fetchedAt",
    "postedAt",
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
    "qualityScore",
    "focusScore",
    "sourceBundleCount",
]

OUTPUT_SIZE_GUARDRAIL_LIMITS = {
    "json": 80_000_000,
    "lightJson": 60_000_000,
}

SUPPORTED_REDIRECT_HOSTS = {"gracklehq.com", "www.gracklehq.com"}
DEFAULT_HTTP_HEADERS = {
    "User-Agent": "BaluffoJobsFetcher/1.0 (+https://github.com/)",
    "Accept": "application/json,text/html,text/csv,*/*",
}
DEFAULT_REDIRECT_HEADERS = {
    "User-Agent": DEFAULT_HTTP_HEADERS["User-Agent"],
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
}

LIFECYCLE_REMOVE_TO_ARCHIVE_DAYS = 14
LIFECYCLE_ARCHIVE_RETENTION_DAYS = 120
AVAILABILITY_OVERDUE_FAILURE_COUNT = 2
AVAILABILITY_OVERDUE_DAYS = 7
AVAILABILITY_HISTORY_DAYS = 30

STRICT_GAME_ONLY_ENABLED = os.environ.get("BALUFFO_STRICT_GAME_ONLY", "").strip() in (
    "1",
    "true",
    "yes",
)

# Origin-aware guest-view junk guard (hold-tail 2026-09-13, Fusebox/Konami
# junk class): static sources whose registry origin is NOT LinkedIn keep
# harvesting LinkedIn guest-view URLs that can never re-verify for the
# logged-out fetcher (HTTP 999), stranding them as verification_overdue
# floor rows. The guard is fail-open by default and fails closed per-run
# only while this flag is set (rollback = unset the env var).
GUEST_JUNK_GUARD_ENABLED = os.environ.get("BALUFFO_GUEST_JUNK_GUARD", "1").strip().lower() in (
    "1",
    "true",
    "yes",
)

# Bandai trace follow-up (2026-09-14): rendered-card detail verification burns
# the per-source budget re-fetching JS-shell detail pages the parser can only
# ever reject (hrmos tenants: 38 × ~0.65s ≈ the whole 25s budget). The rows
# lane skips a detail host after two verifications whose fetched HTML is
# shell-shaped AND parsed zero rows; shell shape alone never skips (the hrmos
# listing page carries Next.js/`__NEXT_DATA__` tokens yet is fully
# server-rendered). Fail-open: unset the env var to restore fetch-always.
STATIC_SHELL_DETAIL_SKIP_ENABLED = os.environ.get(
    "BALUFFO_STATIC_SHELL_DETAIL_SKIP", "1"
).strip().lower() in (
    "1",
    "true",
    "yes",
)

# Inline detail fan-out (2026-10-30): the rendered-card verification lane fetched
# every card's detail page one at a time on the source thread, so a board's inline
# time was the SUM of its page latencies -- measured at 2 981 s across a
# full-population arm, 70.2% of the whole detail cost (see
# docs/snapshots/fetch-pipeline-detail-request-audit-2026-10-30.md). With this on,
# `_prefetch_inline_detail_pages` fetches the same HTML concurrently, bounded by
# `static_detail_concurrency` lanes and the same per-request timeout/retry settings,
# and the row loop still emits, counts and aborts in card order. Off by default:
# the concurrency shape is the one part no offline replay can settle.
# Fail-open: set BALUFFO_STATIC_INLINE_DETAIL_FANOUT=1 to enable.
STATIC_INLINE_DETAIL_FANOUT_ENABLED = os.environ.get(
    "BALUFFO_STATIC_INLINE_DETAIL_FANOUT", "0"
).strip().lower() in (
    "1",
    "true",
    "yes",
)

# Bandai trace remediation (2), 2026-09-14: provisional-artifact demotion with
# no fallback. Demoted cards queued as detail candidates died unconverted when
# the conversion stage never ran (budget death) — the card itself carried the
# posting evidence. The rows lane now verifies the demoted card inline against
# its own detail URL (probable-detail URLs only, job-like titles only) and
# falls back to the card row on empty, matching the non-provisional lane.
# Fail-open: unset the env var to restore queue-only demotion.
PROVISIONAL_CARD_FALLBACK_ENABLED = os.environ.get(
    "BALUFFO_PROVISIONAL_CARD_FALLBACK", "1"
).strip().lower() in (
    "1",
    "true",
    "yes",
)

# sms.playstation.com follow-up (2026-09-15): the seed row carried five
# webpack bundle URLs in its pages list, fetched every pass as JS shells and
# escalated through the browser fallback; the raw-URL detail-candidate scan
# can likewise harvest <script src>/<link href> links out of any document.
# Documents must never become listing pages or detail candidates — filter
# static-asset URLs at the listing intake, the pagination-discovered queue,
# and both detail-candidate doors. Fail-open: unset the env var to restore
# fetch-as-registered / queue-as-seen.
STATIC_ASSET_URL_FILTER_ENABLED = os.environ.get(
    "BALUFFO_STATIC_ASSET_URL_FILTER", "1"
).strip().lower() in (
    "1",
    "true",
    "yes",
)


def fetch_source_ceiling_s() -> float:
    """Resolve the hard per-source fetch ceiling; a value <= 0 disables it."""
    raw = str(os.environ.get(FETCH_SOURCE_CEILING_ENV, "") or "").strip()
    if not raw:
        return DEFAULT_FETCH_SOURCE_CEILING_S
    try:
        value = float(raw)
    except ValueError:
        return DEFAULT_FETCH_SOURCE_CEILING_S
    return value if value > 0 else 0.0


TARGET_PROFESSIONS = {"technical-artist", "environment-artist"}

# Mutable diagnostics map used across fetch runs.
SOURCE_DIAGNOSTICS: dict[str, dict[str, Any]] = {}
