"""Read-only per-source quality scores for observability.

The registry never uses this module to retire, approve, or demote a source.
Scores are derived from data Baluffo already persists and are exposed on the
registry source table, ``/ops/health``, and the dashboard health payload.

Formula (source-quality-v1)
---------------------------
``score = clamp(100 - penalties, 0, 100)``

Penalties are additive:

* Fresh yield (latest non-excluded fetch run): missing history -10; kept 0 -22;
  kept 1..4 -8.
* Last successful fetch age: never -12; > 14 days -25; > 7 days -16; > 2 days -8.
* Recent reliability (newest up to 10 non-excluded fetch runs):
  failure rate * 30 (cap 30); timeout rate * 15 (cap 15, timeouts are a subset
  of failures). A nonzero failure, timeout, or duplicate count floors that
  penalty at 1.
* Weak/empty signals: HTTP 200 with zero jobs -18 (-28 when the zero-job streak
  is 3 or more); past-jobs page -15.
* Duplicate/conflict share of published distinct jobs (a distinct job counts
  when another source entry shares its job key): ``min(25, round(40 * share))``.
* Dead-listing share: ``min(50, round(50 * share))``, with a floor of 25 when
  the latest run is a dead listing page with zero kept jobs.
* Published rows in the current feed: 0 rows -10.

Bands:

* ``good``: score >= 75
* ``watch``: 55 <= score < 75
* ``weak``: 30 <= score < 55
* ``dead``: score < 30, or the latest run is a dead listing page with zero kept

Reasons are ordered by the largest penalty first.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable, Iterable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from src.pipeline_io import write_atomic_if_changed
from src.shared.dead_listing import is_dead_listing_page
from src.shared.json_io import read_json, read_json_object
from src.shared.text_utils import clean_text
from src.shared.utils import parse_iso
from src.source_registry_identity import source_identity
from src.source_registry_pending_cleanup import WEAK_STATIC_REPROBE_IDS

SOURCE_QUALITY_SCHEMA_VERSION = 1
SOURCE_QUALITY_FORMULA_VERSION = "source-quality-v1"
SOURCE_QUALITY_FILENAME = "source-quality-scores.json"
SOURCE_QUALITY_RECENT_RUN_LIMIT = 10
SOURCE_QUALITY_GOOD_MIN = 75
SOURCE_QUALITY_WATCH_MIN = 55
SOURCE_QUALITY_WEAK_MIN = 30
SOURCE_QUALITY_BANDS = ("good", "watch", "weak", "dead")
SOURCE_QUALITY_BAND_ORDER = {"dead": 0, "weak": 1, "watch": 2, "good": 3}
SOURCE_QUALITY_MAX_REASONS = 5
_STORAGE_ERRORS = (OSError, RuntimeError, sqlite3.Error, TypeError, ValueError)
_PAST_JOBS_TOKENS = ("past_jobs", "past-job", "past job", "pastjob", "past_jobs_page")
_WEAK_SIGNAL_KEYS = ("weakSignal", "lastProbeWeakSignal")
_WEAK_STATIC_PAST_JOBS_IDS = frozenset(
    clean_text(value).lower().rstrip("/") for value in WEAK_STATIC_REPROBE_IDS
)
_URL_FIELDS = (
    "url",
    "source_url",
    "sourceUrl",
    "listing_url",
    "listingUrl",
    "careers_url",
    "careersUrl",
    "board_url",
    "boardUrl",
    "api_url",
    "apiUrl",
    "feed_url",
    "feedUrl",
)
_ALIAS_FIELDS = ("id", "sourceId", "sourceIdentity", "sourceKey", "source", "name", "sourceName")


def _safe_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError, OverflowError):
        return default


def _safe_float(value: Any, default: float = 0.0) -> float:
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        return default
    return parsed if parsed == parsed else default


def _clamped_share(value: Any) -> float:
    return max(0.0, min(1.0, _safe_float(value, 0.0)))


def _append_alias(out: list[str], seen: set[str], value: Any) -> None:
    text = clean_text(value).lower()
    if not text or text in seen:
        return
    seen.add(text)
    out.append(text)


def source_quality_aliases(row: Mapping[str, Any]) -> list[str]:
    """Return ordered lookup aliases for a registry, report, or feed row."""
    aliases: list[str] = []
    seen: set[str] = set()
    for key in _ALIAS_FIELDS:
        _append_alias(aliases, seen, row.get(key))
    source_id = clean_text(row.get("id") or row.get("sourceId") or row.get("sourceIdentity"))
    adapter = clean_text(row.get("adapter")).lower()
    if source_id:
        _append_alias(aliases, seen, f"static_source::{source_id}")
    slug = clean_text(row.get("slug") or row.get("account") or row.get("company_id"))
    if adapter and slug:
        _append_alias(aliases, seen, slug)
        _append_alias(aliases, seen, f"{adapter}:{slug}")
        _append_alias(aliases, seen, f"{adapter}:slug:{slug}")
    for field in _URL_FIELDS:
        raw_url = clean_text(row.get(field)).lower()
        if not raw_url:
            continue
        normalized = raw_url.rstrip("/")
        _append_alias(aliases, seen, raw_url)
        _append_alias(aliases, seen, normalized)
        if normalized:
            _append_alias(aliases, seen, f"static:listing_url:{normalized}")
            _append_alias(aliases, seen, f"static_source::static:listing_url:{normalized}")
    return aliases


def _row_aliases(row: Mapping[str, Any], alias_hint: str = "") -> list[str]:
    aliases: list[str] = []
    seen: set[str] = set()
    _append_alias(aliases, seen, alias_hint)
    for alias in source_quality_aliases(row):
        _append_alias(aliases, seen, alias)
    return aliases


def _index_by_aliases(
    items: Iterable[tuple[str, Mapping[str, Any]]],
) -> dict[str, dict[str, Any]]:
    index: dict[str, dict[str, Any]] = {}
    for alias_hint, raw_row in items:
        if not isinstance(raw_row, Mapping):
            continue
        row = dict(raw_row)
        for alias in _row_aliases(row, alias_hint):
            index.setdefault(alias, row)
    return index


def _index_multi_by_aliases(
    items: Iterable[tuple[str, Mapping[str, Any]]],
) -> dict[str, list[dict[str, Any]]]:
    index: dict[str, list[dict[str, Any]]] = {}
    for alias_hint, raw_row in items:
        if not isinstance(raw_row, Mapping):
            continue
        row = dict(raw_row)
        for alias in _row_aliases(row, alias_hint):
            index.setdefault(alias, []).append(row)
    return index


def _first_match(aliases: Iterable[str], index: Mapping[str, dict[str, Any]]) -> dict[str, Any]:
    for alias in aliases:
        row = index.get(alias)
        if row:
            return row
    return {}


def _matching_rows(
    aliases: Iterable[str], index: Mapping[str, list[dict[str, Any]]]
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    seen: set[int] = set()
    for alias in aliases:
        for row in index.get(alias, ()):
            marker = id(row)
            if marker in seen:
                continue
            seen.add(marker)
            rows.append(row)
    return rows


def source_quality_band(score: int, *, dead_override: bool = False) -> str:
    """Assign a quality band from the documented score thresholds."""
    if dead_override or score < SOURCE_QUALITY_WEAK_MIN:
        return "dead"
    if score < SOURCE_QUALITY_WATCH_MIN:
        return "weak"
    if score < SOURCE_QUALITY_GOOD_MIN:
        return "watch"
    return "good"


def _normalize_inputs(inputs: Mapping[str, Any]) -> dict[str, Any]:
    recent_run_count = max(0, _safe_int(inputs.get("recentRunCount")))
    recent_failure_count = max(0, _safe_int(inputs.get("recentFailureCount")))
    recent_timeout_count = max(0, _safe_int(inputs.get("recentTimeoutCount")))
    failure_rate = (
        recent_failure_count / recent_run_count
        if recent_run_count > 0
        else _clamped_share(inputs.get("recentFailureRate"))
    )
    timeout_rate = (
        recent_timeout_count / recent_run_count
        if recent_run_count > 0
        else _clamped_share(inputs.get("recentTimeoutRate"))
    )
    published = max(0, _safe_int(inputs.get("publishedRowCount")))
    duplicate_count = max(0, _safe_int(inputs.get("duplicateOrConflictCount")))
    duplicate_share = _clamped_share(inputs.get("duplicateOrConflictShare"))
    if "duplicateOrConflictShare" not in inputs:
        duplicate_share = min(1.0, duplicate_count / published) if published > 0 else 0.0
    dead_count = max(0, _safe_int(inputs.get("deadListingPageCount")))
    dead_share = _clamped_share(inputs.get("deadListingShare"))
    age_raw = inputs.get("lastSuccessAgeDays")
    age_days = (
        None if age_raw is None or str(age_raw).strip() == "" else max(0.0, _safe_float(age_raw))
    )
    has_history = (
        bool(inputs.get("hasFetchHistory"))
        or recent_run_count > 0
        or bool(clean_text(inputs.get("lastRunAt")))
    )
    normalized = {
        "hasFetchHistory": has_history,
        "lastRunAt": clean_text(inputs.get("lastRunAt")),
        "lastKeptCount": max(0, _safe_int(inputs.get("lastKeptCount"))),
        "lastStatus": clean_text(inputs.get("lastStatus")).lower(),
        "lastHttpStatus": max(0, _safe_int(inputs.get("lastHttpStatus"))),
        "lastSuccessfulFetchAt": clean_text(inputs.get("lastSuccessfulFetchAt")),
        "lastSuccessAgeDays": None if age_days is None else round(age_days, 2),
        "recentRunCount": recent_run_count,
        "recentFailureCount": recent_failure_count,
        "recentTimeoutCount": recent_timeout_count,
        "recentFailureRate": round(failure_rate, 4),
        "recentTimeoutRate": round(timeout_rate, 4),
        "consecutiveZeroKept": max(0, _safe_int(inputs.get("consecutiveZeroKept"))),
        "zeroJobHttp200": bool(inputs.get("zeroJobHttp200")),
        "pastJobsPage": bool(inputs.get("pastJobsPage")),
        "publishedRowCount": published,
        "duplicateOrConflictCount": duplicate_count,
        "duplicateOrConflictShare": round(duplicate_share, 4),
        "deadListingPageCount": dead_count,
        "deadListingShare": round(dead_share, 4),
        "latestDeadListing": bool(inputs.get("latestDeadListing")),
    }
    return normalized


def _yield_penalty(data: Mapping[str, Any]) -> tuple[int, str] | None:
    if not data["hasFetchHistory"]:
        return (10, "no fetch history yet")
    last_kept = int(data["lastKeptCount"])
    if last_kept <= 0:
        return (22, "last run kept 0 jobs")
    if last_kept < 5:
        return (8, f"last run kept {last_kept} jobs")
    return None


def _success_age_penalty(age_days: Any) -> tuple[int, str] | None:
    if age_days is None:
        return (12, "no successful fetch recorded")
    if age_days > 14:
        return (25, f"last successful fetch was {round(age_days)} days ago")
    if age_days > 7:
        return (16, f"last successful fetch was {round(age_days)} days ago")
    if age_days > 2:
        return (8, f"last successful fetch was {round(age_days)} days ago")
    return None


def _rate_penalty(count: int, rate_value: Any, cap: int) -> int:
    penalty = min(cap, round(float(rate_value) * cap))
    if count > 0:
        penalty = max(1, penalty)
    return max(0, penalty)


def _reliability_penalties(data: Mapping[str, Any]) -> list[tuple[int, str]]:
    run_count = int(data["recentRunCount"])
    if run_count <= 0:
        return []
    failure_count = int(data["recentFailureCount"])
    timeout_count = int(data["recentTimeoutCount"])
    penalties: list[tuple[int, str]] = []
    failure_penalty = _rate_penalty(failure_count, data["recentFailureRate"], 30)
    if failure_penalty > 0:
        penalties.append((failure_penalty, f"{failure_count} of {run_count} recent runs failed"))
    timeout_penalty = _rate_penalty(timeout_count, data["recentTimeoutRate"], 15)
    if timeout_penalty > 0:
        penalties.append((timeout_penalty, f"{timeout_count} of {run_count} recent runs timed out"))
    return penalties


def _signal_penalties(data: Mapping[str, Any]) -> list[tuple[int, str]]:
    penalties: list[tuple[int, str]] = []
    if data["zeroJobHttp200"]:
        streak = int(data["consecutiveZeroKept"])
        if streak >= 3:
            penalties.append((28, f"HTTP 200 with zero jobs ({streak} in a row)"))
        else:
            penalties.append((18, "HTTP 200 with zero jobs"))
    if data["pastJobsPage"]:
        penalties.append((15, "past-jobs page detected"))
    return penalties


def _duplicate_penalty(data: Mapping[str, Any]) -> tuple[int, str] | None:
    duplicate_share = float(data["duplicateOrConflictShare"])
    if duplicate_share <= 0:
        return None
    penalty = min(25, round(duplicate_share * 40))
    if int(data["duplicateOrConflictCount"]) > 0:
        penalty = max(1, penalty)
    if penalty <= 0:
        return None
    return (penalty, f"duplicate or conflict share {duplicate_share:.0%}")


def _dead_listing_penalty(data: Mapping[str, Any]) -> tuple[int, str] | None:
    dead_share = float(data["deadListingShare"])
    penalty = min(50, round(dead_share * 50))
    if data["latestDeadListing"] and int(data["lastKeptCount"]) <= 0:
        penalty = max(penalty, 25)
    if penalty <= 0:
        return None
    return (penalty, f"dead listing share {dead_share:.0%}")


def _published_penalty(data: Mapping[str, Any]) -> tuple[int, str] | None:
    if int(data["publishedRowCount"]) <= 0:
        return (10, "no rows in the published feed")
    return None


def evaluate_source_quality(inputs: Mapping[str, Any]) -> dict[str, Any]:
    """Apply the one documented formula and return score, band, reasons, inputs."""
    data = _normalize_inputs(inputs)
    penalties: list[tuple[int, str]] = []
    for item in (_yield_penalty(data), _success_age_penalty(data["lastSuccessAgeDays"])):
        if item is not None:
            penalties.append(item)
    penalties.extend(_reliability_penalties(data))
    penalties.extend(_signal_penalties(data))
    for item in (
        _duplicate_penalty(data),
        _dead_listing_penalty(data),
        _published_penalty(data),
    ):
        if item is not None:
            penalties.append(item)
    penalties.sort(key=lambda item: item[0], reverse=True)
    total_penalty = sum(points for points, _reason in penalties)
    score = max(0, min(100, 100 - total_penalty))
    dead_override = bool(data["latestDeadListing"]) and int(data["lastKeptCount"]) <= 0
    band = source_quality_band(score, dead_override=dead_override)
    reasons = [f"{reason} (-{points})" for points, reason in penalties]
    return {
        "score": score,
        "band": band,
        "reasons": reasons,
        "penalties": [{"points": points, "reason": reason} for points, reason in penalties],
        "inputs": data,
    }


def load_source_quality_payload(data_dir: Path | str) -> dict[str, Any]:
    """Load the persisted latest scores; missing or corrupt state returns ``{}``."""
    path = Path(data_dir).expanduser() / SOURCE_QUALITY_FILENAME
    payload = read_json_object(path, {})
    if not isinstance(payload, dict) or not payload:
        return {}
    sources = payload.get("sources")
    normalized_sources = (
        {
            clean_text(key): dict(value)
            for key, value in sources.items()
            if clean_text(key) and isinstance(value, Mapping)
        }
        if isinstance(sources, dict)
        else {}
    )
    return {**payload, "sources": normalized_sources}


def write_source_quality_payload(data_dir: Path | str, payload: Mapping[str, Any]) -> None:
    """Persist the latest scores atomically in the runtime data directory."""
    path = Path(data_dir).expanduser() / SOURCE_QUALITY_FILENAME
    write_atomic_if_changed(
        path,
        json.dumps(dict(payload), ensure_ascii=False, indent=1, sort_keys=False) + "\n",
    )


def source_quality_lookup_index(payload: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    """Map lowercase aliases to stored source quality records."""
    if not isinstance(payload, Mapping):
        return {}
    sources = payload.get("sources")
    if not isinstance(sources, Mapping):
        return {}
    index: dict[str, dict[str, Any]] = {}
    for key, raw_record in sources.items():
        if not isinstance(raw_record, Mapping):
            continue
        record = dict(raw_record)
        candidates = [key, record.get("name"), record.get("id")]
        aliases = record.get("aliases")
        if isinstance(aliases, list):
            candidates.extend(aliases)
        for candidate in candidates:
            alias = clean_text(candidate).lower()
            if alias and alias not in index:
                index[alias] = record
    return index


def find_source_quality_record(
    row: Mapping[str, Any], index: Mapping[str, dict[str, Any]]
) -> dict[str, Any]:
    if not index or not isinstance(row, Mapping):
        return {}
    for alias in _row_aliases(row):
        record = index.get(alias)
        if record:
            return dict(record)
    return {}


def _source_quality_title(score: int, band: str, reasons: list[str], updated_at: str) -> str:
    title = f"Source quality {score}/100 ({band})"
    if reasons:
        title += f": {'; '.join(reasons)}"
    if updated_at:
        title += f" · Updated {updated_at}"
    return title


def apply_source_quality_to_registry_row(
    row: Mapping[str, Any], index: Mapping[str, dict[str, Any]]
) -> dict[str, Any]:
    """Attach additive quality fields to a registry row without mutating it."""
    record = find_source_quality_record(row, index)
    if not record:
        return dict(row)
    annotated = dict(row)
    score = max(0, _safe_int(record.get("score")))
    band = clean_text(record.get("band")).lower()
    annotated["qualityScore"] = score
    annotated["qualityBand"] = band
    raw_reasons = record.get("reasons")
    reasons = (
        [clean_text(item) for item in raw_reasons if clean_text(item)]
        if isinstance(raw_reasons, list)
        else []
    )
    reasons = reasons[:SOURCE_QUALITY_MAX_REASONS]
    if reasons:
        annotated["qualityReasons"] = reasons
    updated_at = clean_text(record.get("computedAt"))
    annotated["qualityUpdatedAt"] = updated_at
    if band:
        annotated["qualityLabel"] = f"Quality {score} · {band}"
        annotated["qualityTitle"] = _source_quality_title(score, band, reasons, updated_at)
    return annotated


def build_source_quality_summary(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Build the compact health payload view of the latest scores."""
    if not isinstance(payload, Mapping) or not payload:
        return {}
    raw_sources = payload.get("sources")
    sources = raw_sources if isinstance(raw_sources, Mapping) else {}
    computed_at = clean_text(payload.get("computedAt"))
    counts = {band: 0 for band in SOURCE_QUALITY_BANDS}
    rows: list[dict[str, Any]] = []
    for key, raw_record in sources.items():
        if not isinstance(raw_record, Mapping):
            continue
        band = clean_text(raw_record.get("band")).lower()
        if band not in counts:
            band = "watch"
        counts[band] += 1
        raw_reasons = raw_record.get("reasons")
        reasons = (
            [clean_text(item) for item in raw_reasons if clean_text(item)]
            if isinstance(raw_reasons, list)
            else []
        )
        rows.append(
            {
                "id": clean_text(raw_record.get("key")) or clean_text(key),
                "name": clean_text(raw_record.get("name")) or clean_text(key),
                "score": max(0, _safe_int(raw_record.get("score"))),
                "band": band,
                "reasons": reasons[:3],
                "updatedAt": clean_text(raw_record.get("computedAt")) or computed_at,
            }
        )
    rows.sort(
        key=lambda row: (
            SOURCE_QUALITY_BAND_ORDER.get(str(row.get("band") or ""), 99),
            int(row.get("score") or 0),
            str(row.get("name") or "").lower(),
        )
    )
    return {
        "computedAt": computed_at,
        "formulaVersion": clean_text(payload.get("formulaVersion"))
        or SOURCE_QUALITY_FORMULA_VERSION,
        "totalSources": len(rows),
        "counts": counts,
        "sources": rows,
    }


def _default_now_utc() -> datetime:
    return datetime.now(UTC)


def _default_now_iso() -> str:
    return _default_now_utc().isoformat().replace("+00:00", "Z")


def _age_days(stamp: Any, now_dt: datetime) -> float | None:
    text = clean_text(stamp)
    if not text:
        return None
    parsed = parse_iso(text)
    if parsed is None:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    if now_dt.tzinfo is None:
        now_dt = now_dt.replace(tzinfo=UTC)
    try:
        return max(0.0, (now_dt - parsed).total_seconds() / 86400.0)
    except TypeError:
        return None


def _load_state_rows(data_dir: Path) -> dict[str, dict[str, Any]]:
    payload = read_json_object(data_dir / "jobs-source-state.json", {})
    rows = payload.get("sources")
    if not isinstance(rows, dict):
        return {}
    return {
        clean_text(key): dict(value)
        for key, value in rows.items()
        if clean_text(key) and isinstance(value, Mapping)
    }


def _load_registry_state_from_files(data_dir: Path) -> dict[str, list[dict[str, Any]]]:
    state: dict[str, list[dict[str, Any]]] = {}
    for bucket, filename in (
        ("active", "source-registry-active.json"),
        ("pending", "source-registry-pending.json"),
        ("rejected", "source-registry-rejected.json"),
    ):
        path = data_dir / filename
        payload = read_json(path, [])
        if not isinstance(payload, list) or not payload:
            payload = read_json(path.with_name(path.name + ".gz"), [])
        state[bucket] = (
            [dict(row) for row in payload if isinstance(row, Mapping)]
            if isinstance(payload, list)
            else []
        )
    return state


def _load_report(data_dir: Path) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    report = read_json_object(data_dir / "jobs-fetch-report.json", {})
    raw_rows = report.get("sources")
    rows = (
        [dict(row) for row in raw_rows if isinstance(row, Mapping)]
        if isinstance(raw_rows, list)
        else []
    )
    return report, rows


def _load_candidate_rows(data_dir: Path) -> list[dict[str, Any]]:
    payload = read_json(data_dir / "source-discovery-candidates.json", [])
    if isinstance(payload, dict):
        payload = payload.get("candidates")
    return (
        [dict(row) for row in payload if isinstance(row, Mapping)]
        if isinstance(payload, list)
        else []
    )


def _load_recent_runs(data_dir: Path) -> list[dict[str, Any]]:
    try:
        from src.bridge.storage_health import get_storage_store
        from src.storage.baluffo_store import DEFAULT_DB_NAME
        from src.storage.source_runtime import SourceRuntimeStore

        if not (data_dir / DEFAULT_DB_NAME).exists():
            return []
        store = get_storage_store(data_dir)
        return SourceRuntimeStore(store).recent_source_runs(
            run_limit=SOURCE_QUALITY_RECENT_RUN_LIMIT
        )
    except _STORAGE_ERRORS:
        return []


def _published_stats_from_store(data_dir: Path) -> list[dict[str, Any]] | None:
    try:
        from src.bridge.storage_health import get_storage_store
        from src.storage.baluffo_store import DEFAULT_DB_NAME
        from src.storage.job_runtime import JobRuntimeStore

        if not (data_dir / DEFAULT_DB_NAME).exists():
            return None
        store = get_storage_store(data_dir)
        return JobRuntimeStore(store).current_source_publication_stats()
    except _STORAGE_ERRORS:
        return None


def _source_token(value: Any) -> str:
    return clean_text(value).lower()


def _bundle_source_names(row: Mapping[str, Any]) -> set[str]:
    names: set[str] = set()
    bundle = row.get("sourceBundle")
    if isinstance(bundle, list):
        for item in bundle:
            if not isinstance(item, Mapping):
                continue
            name = _source_token(
                item.get("source") or item.get("sourceName") or item.get("sourceId")
            )
            if name:
                names.add(name)
    if not names:
        fallback = _source_token(row.get("source") or row.get("sourceName") or row.get("sourceId"))
        if fallback:
            names.add(fallback)
    return names


def _accumulate_published_rows(
    payload: list[Any],
    totals: dict[str, int],
    shared: dict[str, int],
) -> None:
    for raw_row in payload:
        if not isinstance(raw_row, Mapping):
            continue
        names = _bundle_source_names(dict(raw_row))
        for name in names:
            totals[name] = totals.get(name, 0) + 1
            if len(names) > 1:
                shared[name] = shared.get(name, 0) + 1


def _published_stats_from_json(data_dir: Path) -> list[dict[str, Any]]:
    for filename in ("jobs-unified-light.json", "jobs-unified.json"):
        payload = read_json(data_dir / filename, [])
        if not isinstance(payload, list) or not payload:
            continue
        totals: dict[str, int] = {}
        shared: dict[str, int] = {}
        _accumulate_published_rows(payload, totals, shared)
        if totals:
            return [
                {
                    "sourceKey": name,
                    "publishedRowCount": count,
                    "duplicateOrConflictCount": shared.get(name, 0),
                }
                for name, count in totals.items()
            ]
    return []


def _load_published_index(data_dir: Path) -> dict[str, dict[str, Any]]:
    stats = _published_stats_from_store(data_dir)
    if stats is None:
        stats = _published_stats_from_json(data_dir)
    return _index_by_aliases(
        (clean_text(row.get("sourceKey") or row.get("sourceName")), row) for row in stats
    )


def _has_past_jobs_text(row: Mapping[str, Any]) -> bool:
    if not isinstance(row, Mapping):
        return False
    text = " ".join(
        clean_text(row.get(key)).lower()
        for key in (
            "classification",
            "failureBucket",
            "zeroKeptClassification",
            "error",
            "lastError",
            "lastZeroExtractionReason",
            "reason",
            "lastFailureBucket",
            "weakSignalReason",
        )
    )
    return any(token in text for token in _PAST_JOBS_TOKENS)


def _row_matches_weak_static_ids(row: Mapping[str, Any]) -> bool:
    aliases = _row_aliases(row)
    return any(alias.rstrip("/") in _WEAK_STATIC_PAST_JOBS_IDS for alias in aliases)


def _row_is_past_jobs_page(
    rows: Iterable[Mapping[str, Any]],
    *,
    last_kept: int,
) -> bool:
    materialized = [row for row in rows if isinstance(row, Mapping)]
    if last_kept <= 0 and any(_row_matches_weak_static_ids(row) for row in materialized):
        return True
    if any(_has_past_jobs_text(row) for row in materialized):
        return True
    weak_signal = any(bool(row.get(key)) for row in materialized for key in _WEAK_SIGNAL_KEYS)
    if not weak_signal or last_kept > 0:
        return False
    return any(
        max(
            _safe_int(row.get("jobsFound")),
            _safe_int(row.get("sampleCount")),
            _safe_int(row.get("lastJobsFound")),
            _safe_int(row.get("lastProbeJobsFound")),
        )
        > 0
        for row in materialized
    )


def _row_is_timeout(row: Mapping[str, Any]) -> bool:
    status = clean_text(row.get("status")).lower()
    if status == "timeout":
        return True
    for key in ("error", "classification", "failureBucket", "lastError"):
        text = clean_text(row.get(key)).lower()
        if "timeout" in text or "timed out" in text:
            return True
    return False


def _run_status(row: Mapping[str, Any]) -> str:
    status = clean_text(row.get("status")).lower()
    if status in {"success", "healthy", "active"}:
        return "ok"
    if status in {"failed", "failure"}:
        return "error"
    return status


def _dead_count(row: Mapping[str, Any]) -> int:
    count = max(0, _safe_int(row.get("deadListingPageCount")))
    if count == 0 and is_dead_listing_page(dict(row)):
        return 1
    return count


def _run_sort_key(row: Mapping[str, Any]) -> tuple[str, str]:
    finished = clean_text(row.get("finishedAt")) or clean_text(row.get("lastRunAt"))
    started = clean_text(row.get("startedAt"))
    run_id = clean_text(row.get("runId"))
    return (finished or started, run_id)


def _descriptor_key(row: Mapping[str, Any], alias_hint: str, aliases: list[str]) -> str:
    raw_alias = clean_text(alias_hint).lower()
    if not raw_alias:
        raw_alias = clean_text(source_identity(dict(row))).lower()
    return raw_alias or aliases[0]


def _merge_descriptor_aliases(
    existing: dict[str, Any], aliases: list[str], aliases_seen: set[str]
) -> None:
    existing_aliases = existing["aliases"]
    existing_seen = set(existing_aliases)
    for alias in aliases:
        if alias not in existing_seen:
            existing_seen.add(alias)
            existing_aliases.append(alias)
            aliases_seen.add(alias)


def _add_descriptor(
    descriptors: dict[str, dict[str, Any]],
    aliases_seen: set[str],
    row: Mapping[str, Any],
    *,
    alias_hint: str = "",
    name_override: str = "",
    skip_if_alias_seen: bool = False,
) -> None:
    aliases = _row_aliases(row, alias_hint)
    if not aliases:
        return
    if skip_if_alias_seen and any(alias in aliases_seen for alias in aliases):
        return
    key = _descriptor_key(row, alias_hint, aliases)
    source_name = clean_text(name_override) or clean_text(row.get("name")) or key
    existing = descriptors.get(key)
    if existing:
        _merge_descriptor_aliases(existing, aliases, aliases_seen)
        if not existing.get("name"):
            existing["name"] = source_name
        return
    descriptors[key] = {
        "key": key,
        "name": source_name,
        "aliases": list(aliases),
        "row": dict(row),
    }
    aliases_seen.update(aliases)


def _build_descriptors(
    registry_state: Mapping[str, Any],
    state_rows: Mapping[str, Mapping[str, Any]],
    report_rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    descriptors: dict[str, dict[str, Any]] = {}
    aliases_seen: set[str] = set()
    for bucket in ("active", "pending", "rejected"):
        for raw_row in registry_state.get(bucket) or []:
            if isinstance(raw_row, Mapping):
                _add_descriptor(descriptors, aliases_seen, raw_row)
    for raw_alias, raw_row in state_rows.items():
        _add_descriptor(
            descriptors, aliases_seen, raw_row, alias_hint=raw_alias, skip_if_alias_seen=True
        )
    for report_row in report_rows:
        report_name = clean_text(report_row.get("name"))
        _add_descriptor(
            descriptors,
            aliases_seen,
            report_row,
            alias_hint=report_name,
            name_override=report_name,
            skip_if_alias_seen=True,
        )
    return list(descriptors.values())


def _merge_recent_runs(
    run_rows: list[dict[str, Any]], report_evidence: Mapping[str, Any]
) -> list[dict[str, Any]]:
    runs = [dict(row) for row in run_rows if _run_status(row) != "excluded"]
    if report_evidence and _run_status(report_evidence) != "excluded":
        report_run_id = clean_text(report_evidence.get("runId"))
        has_same_run = bool(report_run_id) and any(
            clean_text(row.get("runId")) == report_run_id for row in runs
        )
        if not has_same_run:
            runs.append(dict(report_evidence))
    runs.sort(key=_run_sort_key, reverse=True)
    return runs[:SOURCE_QUALITY_RECENT_RUN_LIMIT]


def _state_is_excluded(state_row: Mapping[str, Any]) -> bool:
    if not state_row:
        return False
    status = state_row.get("lastStatus") or state_row.get("status")
    return _run_status({"status": status}) == "excluded"


def _state_status(state_row: Mapping[str, Any]) -> str:
    if not state_row or _state_is_excluded(state_row):
        return ""
    return _run_status({"status": state_row.get("lastStatus") or state_row.get("status")})


def _resolve_latest_run(state_row: Mapping[str, Any], runs: list[dict[str, Any]]) -> dict[str, Any]:
    state_status = _state_status(state_row)
    if runs:
        latest = runs[0]
        return {
            "status": _run_status(latest),
            "kept": max(0, _safe_int(latest.get("keptCount"))),
            "runAt": clean_text(latest.get("finishedAt"))
            or clean_text(latest.get("startedAt"))
            or clean_text(latest.get("lastRunAt")),
            "hasHistory": True,
        }
    if _state_is_excluded(state_row):
        return {"status": "", "kept": 0, "runAt": "", "hasHistory": False}
    run_at = (
        clean_text(state_row.get("lastRunAt"))
        or clean_text(state_row.get("lastCheckedAt"))
        or clean_text(state_row.get("lastSeenInFetchAt"))
    )
    return {
        "status": state_status,
        "kept": max(0, _safe_int(state_row.get("lastKeptCount"))),
        "runAt": run_at,
        "hasHistory": bool(run_at or state_status),
    }


def _http_status_from_row(row: Mapping[str, Any]) -> int:
    for key in ("lastHttpStatus", "httpStatus"):
        status = _safe_int(row.get(key))
        if status > 0:
            return status
    return 0


def _resolve_http_status(state_row: Mapping[str, Any], latest_run: Mapping[str, Any]) -> int:
    if latest_run:
        status = _http_status_from_row(latest_run)
        if status > 0 or _state_is_excluded(state_row):
            return status
        return _http_status_from_row(state_row)
    if _state_is_excluded(state_row):
        return 0
    return _http_status_from_row(state_row)


def _resolve_latest_dead(latest_run: Mapping[str, Any], state_row: Mapping[str, Any]) -> bool:
    if latest_run:
        return is_dead_listing_page(dict(latest_run))
    if not state_row or _state_is_excluded(state_row):
        return False
    return is_dead_listing_page(dict(state_row))


def _resolve_state_zero_streak(state_row: Mapping[str, Any]) -> int:
    if _state_is_excluded(state_row):
        return 0
    return max(0, _safe_int(state_row.get("consecutiveZeroKept")))


def _past_jobs_evidence(
    registry_row: Mapping[str, Any],
    candidate_row: Mapping[str, Any],
    state_row: Mapping[str, Any],
    latest_run: Mapping[str, Any],
) -> tuple[Mapping[str, Any], ...]:
    rows: list[Mapping[str, Any]] = [registry_row, candidate_row]
    if not _state_is_excluded(state_row):
        rows.append(state_row)
    rows.append(latest_run)
    return tuple(rows)


def _resolve_success_at(
    state_row: Mapping[str, Any],
    runs: list[dict[str, Any]],
    latest_run: Mapping[str, Any],
    latest_status: str,
    last_run_at: str,
) -> str:
    success_at = clean_text(
        state_row.get("lastSuccessfulFetchAt") or state_row.get("lastSuccessAt")
    )
    if not success_at:
        for run in runs:
            if _run_status(run) == "ok":
                success_at = clean_text(run.get("finishedAt")) or clean_text(run.get("startedAt"))
                break
    if not success_at and latest_run and latest_status == "ok":
        success_at = last_run_at
    return success_at


def _zero_streak(runs: list[dict[str, Any]]) -> int:
    streak = 0
    for run in runs:
        is_zero_ok = _run_status(run) == "ok" and max(0, _safe_int(run.get("keptCount"))) == 0
        if not is_zero_ok:
            break
        streak += 1
    return streak


def _dead_listing_metrics(runs: list[dict[str, Any]], latest_dead: bool) -> tuple[int, float]:
    dead_total = sum(_dead_count(run) for run in runs)
    if not runs and latest_dead:
        dead_total = 1
    observed_total = sum(
        max(0, _safe_int(run.get("fetchedCount"))) or max(0, _safe_int(run.get("keptCount")))
        for run in runs
    )
    dead_share = (
        min(1.0, dead_total / max(1, observed_total + dead_total)) if dead_total > 0 else 0.0
    )
    return dead_total, dead_share


def _published_metrics(published_row: Mapping[str, Any]) -> tuple[int, int, float]:
    published_count = max(0, _safe_int(published_row.get("publishedRowCount")))
    duplicate_count = max(0, _safe_int(published_row.get("duplicateOrConflictCount")))
    duplicate_share = min(1.0, duplicate_count / published_count) if published_count > 0 else 0.0
    return published_count, duplicate_count, duplicate_share


def _build_inputs(
    *,
    descriptor: Mapping[str, Any],
    state_row: Mapping[str, Any],
    report_evidence: Mapping[str, Any],
    run_rows: list[dict[str, Any]],
    candidate_row: Mapping[str, Any],
    published_row: Mapping[str, Any],
    now_dt: datetime,
) -> dict[str, Any]:
    raw_registry_row = descriptor.get("row")
    registry_row: Mapping[str, Any] = (
        raw_registry_row if isinstance(raw_registry_row, Mapping) else {}
    )
    runs = _merge_recent_runs(run_rows, report_evidence)
    latest_run: Mapping[str, Any] = runs[0] if runs else {}
    latest_info = _resolve_latest_run(state_row, runs)
    latest_status = str(latest_info["status"])
    last_kept = int(latest_info["kept"])
    last_run_at = str(latest_info["runAt"])
    has_history = bool(latest_info["hasHistory"])
    last_http_status = _resolve_http_status(state_row, latest_run)
    success_at = _resolve_success_at(state_row, runs, latest_run, latest_status, last_run_at)
    age_days = _age_days(success_at, now_dt) if success_at else None
    failures = [run for run in runs if _run_status(run) in {"error", "timeout"}]
    timeouts = [run for run in failures if _row_is_timeout(run)]
    state_zero_streak = _resolve_state_zero_streak(state_row)
    consecutive_zero = max(state_zero_streak, _zero_streak(runs))
    zero_job_http200 = (
        has_history and latest_status == "ok" and last_kept == 0 and last_http_status == 200
    )
    latest_dead = _resolve_latest_dead(latest_run, state_row)
    dead_total, dead_share = _dead_listing_metrics(runs, latest_dead)
    published_count, duplicate_count, duplicate_share = _published_metrics(published_row)
    past_jobs_page = _row_is_past_jobs_page(
        _past_jobs_evidence(registry_row, candidate_row, state_row, latest_run),
        last_kept=last_kept,
    )
    return {
        "hasFetchHistory": has_history,
        "lastRunAt": last_run_at,
        "lastKeptCount": last_kept,
        "lastStatus": latest_status,
        "lastHttpStatus": last_http_status,
        "lastSuccessfulFetchAt": success_at,
        "lastSuccessAgeDays": age_days,
        "recentRunCount": len(runs),
        "recentFailureCount": len(failures),
        "recentTimeoutCount": len(timeouts),
        "recentFailureRate": len(failures) / len(runs) if runs else 0.0,
        "recentTimeoutRate": len(timeouts) / len(runs) if runs else 0.0,
        "consecutiveZeroKept": consecutive_zero,
        "zeroJobHttp200": zero_job_http200,
        "pastJobsPage": past_jobs_page,
        "publishedRowCount": published_count,
        "duplicateOrConflictCount": duplicate_count,
        "duplicateOrConflictShare": duplicate_share,
        "deadListingPageCount": dead_total,
        "deadListingShare": dead_share,
        "latestDeadListing": latest_dead,
    }


def compute_source_quality_payload(
    *,
    data_dir: Path | str,
    registry_state: Mapping[str, Any] | None,
    now_iso: Callable[[], str] | None = None,
    now_utc: Callable[[], datetime] | None = None,
) -> dict[str, Any]:
    """Compute the persisted source-quality payload from current runtime data."""
    resolved_data_dir = Path(data_dir).expanduser()
    now_iso_fn = now_iso or _default_now_iso
    now_utc_fn = now_utc or _default_now_utc
    computed_at = clean_text(now_iso_fn()) or _default_now_iso()
    now_dt = now_utc_fn() or _default_now_utc()
    if now_dt.tzinfo is None:
        now_dt = now_dt.replace(tzinfo=UTC)

    state = registry_state if isinstance(registry_state, Mapping) else None
    if state is None:
        state = _load_registry_state_from_files(resolved_data_dir)
    state_rows = _load_state_rows(resolved_data_dir)
    report, report_rows = _load_report(resolved_data_dir)
    candidate_rows = _load_candidate_rows(resolved_data_dir)
    recent_runs = _load_recent_runs(resolved_data_dir)

    state_index = _index_by_aliases(state_rows.items())
    report_index = _index_by_aliases((clean_text(row.get("name")), row) for row in report_rows)
    candidate_index = _index_by_aliases(
        (clean_text(row.get("name") or row.get("id")), row) for row in candidate_rows
    )
    recent_index = _index_multi_by_aliases(
        (clean_text(row.get("name")), row) for row in recent_runs
    )
    published_index = _load_published_index(resolved_data_dir)
    descriptors = _build_descriptors(state, state_rows, report_rows)

    report_run_id = clean_text(report.get("runId"))
    report_finished_at = clean_text(report.get("finishedAt"))
    report_started_at = clean_text(report.get("startedAt"))
    records: dict[str, dict[str, Any]] = {}
    for descriptor in descriptors:
        aliases = list(descriptor.get("aliases") or [])
        state_row = _first_match(aliases, state_index)
        report_row = _first_match(aliases, report_index)
        report_evidence: dict[str, Any] = {}
        if report_row and _run_status(report_row) != "excluded":
            report_evidence = dict(report_row)
            if report_run_id:
                report_evidence.setdefault("runId", report_run_id)
            if report_finished_at:
                report_evidence.setdefault("finishedAt", report_finished_at)
            if report_started_at:
                report_evidence.setdefault("startedAt", report_started_at)
        candidate_row = _first_match(aliases, candidate_index)
        published_row = _first_match(aliases, published_index)
        run_rows = _matching_rows(aliases, recent_index)
        inputs = _build_inputs(
            descriptor=descriptor,
            state_row=state_row,
            report_evidence=report_evidence,
            run_rows=run_rows,
            candidate_row=candidate_row,
            published_row=published_row,
            now_dt=now_dt,
        )
        evaluation = evaluate_source_quality(inputs)
        key = clean_text(descriptor.get("key")) or aliases[0]
        records[key] = {
            "key": key,
            "name": clean_text(descriptor.get("name")) or key,
            "aliases": aliases[:16],
            "score": evaluation["score"],
            "band": evaluation["band"],
            "reasons": evaluation["reasons"],
            "inputs": evaluation["inputs"],
            "computedAt": computed_at,
        }
    return {
        "schemaVersion": SOURCE_QUALITY_SCHEMA_VERSION,
        "formulaVersion": SOURCE_QUALITY_FORMULA_VERSION,
        "computedAt": computed_at,
        "sources": records,
    }


def refresh_source_quality_scores(
    *,
    data_dir: Path | str,
    registry_state: Mapping[str, Any] | None,
    now_iso: Callable[[], str] | None = None,
    now_utc: Callable[[], datetime] | None = None,
) -> dict[str, Any]:
    """Compute and persist the latest scores; returns the written payload."""
    payload = compute_source_quality_payload(
        data_dir=data_dir,
        registry_state=registry_state,
        now_iso=now_iso,
        now_utc=now_utc,
    )
    write_source_quality_payload(data_dir, payload)
    return payload


__all__ = [
    "SOURCE_QUALITY_BANDS",
    "SOURCE_QUALITY_FILENAME",
    "SOURCE_QUALITY_FORMULA_VERSION",
    "SOURCE_QUALITY_GOOD_MIN",
    "SOURCE_QUALITY_SCHEMA_VERSION",
    "SOURCE_QUALITY_WATCH_MIN",
    "SOURCE_QUALITY_WEAK_MIN",
    "apply_source_quality_to_registry_row",
    "build_source_quality_summary",
    "compute_source_quality_payload",
    "evaluate_source_quality",
    "find_source_quality_record",
    "load_source_quality_payload",
    "refresh_source_quality_scores",
    "source_quality_aliases",
    "source_quality_band",
    "source_quality_lookup_index",
    "write_source_quality_payload",
]
