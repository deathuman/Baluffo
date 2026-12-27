"""Shared fetch-report task progress helpers.

AI boundary owns: shared task-progress extraction and normalization for fetch-report payloads.
AI boundary implement in: this file for cross-surface progress helpers; callers own bridge-specific payload shape.
AI boundary search before contracts: fetch-report route leaves, jobs report contracts, and live-task helpers.
AI boundary verify: `npm run lint:repo-guardrails` plus focused fetch-report progress tests.
"""

from __future__ import annotations

from typing import Any

from src.shared.coerce import as_float as _safe_float
from src.shared.json_shapes import as_json_object, json_object_rows
from src.shared.text_utils import clean_text, norm_text


def _clamped_int(value: Any, default: int = 0, maximum: int = 1_000_000_000) -> int:
    try:
        parsed = int(value)
    except (TypeError, ValueError, OverflowError):
        parsed = int(default)
    return max(0, min(maximum, parsed))


def normalize_fetch_task_progress(
    payload: Any, *, default_active_when_missing: bool = False
) -> dict[str, Any]:
    src = as_json_object(payload)
    mode = clean_text(src.get("mode")).lower()
    if mode not in {"determinate", "indeterminate"}:
        mode = "indeterminate"
    counts: dict[str, Any] = {}
    for key, value in as_json_object(src.get("counts")).items():
        clean_key = clean_text(key)
        if not clean_key:
            continue
        if isinstance(value, bool):
            counts[clean_key] = bool(value)
        elif isinstance(value, (int, float)) and not isinstance(value, bool):
            counts[clean_key] = _clamped_int(value)
        else:
            text = clean_text(value)
            if text:
                counts[clean_key] = text
    ratio = max(0.0, min(1.0, _safe_float(src.get("ratio"))))
    active = bool(src.get("active")) if "active" in src else bool(default_active_when_missing)
    return {
        "active": active,
        "phaseKey": clean_text(src.get("phaseKey")),
        "phaseLabel": clean_text(src.get("phaseLabel")),
        "mode": mode,
        "ratio": ratio,
        "targetLabel": clean_text(src.get("targetLabel")),
        "targetUrl": clean_text(src.get("targetUrl")),
        "updatedAt": clean_text(src.get("updatedAt")),
        "counts": counts,
    }


def _summary_count(summary: dict[str, Any], *keys: str) -> int | None:
    for key in keys:
        if key in summary:
            return _clamped_int(summary.get(key))
    return None


KEPT_MEASURE_KEYS = (
    "rawKeptCount",
    "sourceKeptCount",
    "canonicalKept",
    "seededCanonicalCount",
)


def has_kept_measures(payload: Any) -> bool:
    """True when a payload names any raw-kept / canonical / seeded measure.

    Presence of any of these means the payload carries a real answer, even when
    that answer is an explicit zero, so consumers must not fall back to
    ``outputCount``.
    """
    summary = as_json_object(payload)
    return any(key in summary for key in KEPT_MEASURE_KEYS)


FINAL_OUTPUT_KEYS = ("finalOutputCount", "finalOutput", "uniqueOutputCount")


def strip_final_output_aliases(payload: dict[str, Any]) -> None:
    """Remove every final alias from an active summary or counts mapping."""
    for key in FINAL_OUTPUT_KEYS:
        payload.pop(key, None)


_ACTIVE_TASK_STATUSES = {"active", "queued", "starting", "started", "running", "aborting"}


def strip_active_fetch_final_aliases(row: dict[str, Any], *, task_type: str = "") -> None:
    """Remove final aliases from an active fetch task row, in place.

    Generic task-row compactors copy summary and counts wholesale. A row written
    by an older build can still carry the removed provisional mirror, so this
    row-level guard keeps those active projections on the raw contract.
    """
    resolved_type = clean_text(task_type or row.get("taskType") or row.get("type")).lower()
    if resolved_type != "fetch":
        return
    progress_key = (
        "taskProgress"
        if isinstance(row.get("taskProgress"), dict)
        else "progress"
        if isinstance(row.get("progress"), dict)
        else ""
    )
    progress = as_json_object(row.get(progress_key)) if progress_key else {}
    status = clean_text(row.get("status") or row.get("lifecycleStatus")).lower()
    if not (
        bool(row.get("active")) or bool(progress.get("active")) or status in _ACTIVE_TASK_STATUSES
    ):
        return
    summary = as_json_object(row.get("summary"))
    if summary:
        summary = dict(summary)
        strip_final_output_aliases(summary)
        row["summary"] = summary
    counts = as_json_object(progress.get("counts"))
    if counts:
        progress = dict(progress)
        counts = dict(counts)
        strip_final_output_aliases(counts)
        progress["counts"] = counts
        row[progress_key] = progress


def _failure_marker(value: Any) -> str:
    # Live fetch summaries carry ``error`` as a count (``0``/``3``); only a
    # non-empty string names an error.
    return value.strip() if isinstance(value, str) else ""


def fetch_failure_code(summary: Any) -> str:
    """The error code a failed fetch summary carries, if any."""
    summary_obj = as_json_object(summary)
    return _failure_marker(summary_obj.get("errorCode")) or _failure_marker(
        summary_obj.get("error")
    )


FETCH_CANCELED_STATUSES = frozenset({"canceled", "cancelled", "aborted"})


def fetch_summary_is_failed(summary: Any) -> bool:
    """The one failure rule for a fetch summary: explicit failure or an error."""
    summary_obj = as_json_object(summary)
    status = clean_text(summary_obj.get("status")).lower()
    return bool(status in {"error", "failed", "failure"} or fetch_failure_code(summary_obj))


def fetch_summary_is_terminal_success(summary: Any) -> bool:
    """A finished fetch summary that did not fail, cancel or abort."""
    summary_obj = as_json_object(summary)
    status = clean_text(summary_obj.get("status")).lower()
    return (
        bool(clean_text(summary_obj.get("finishedAt")))
        and status not in FETCH_CANCELED_STATUSES
        and not fetch_summary_is_failed(summary_obj)
    )


def is_raw_output_basis(payload: Any) -> bool:
    """True when a payload declares that its ``outputCount`` is pre-dedup."""
    return clean_text(as_json_object(payload).get("outputBasis")).lower() == "raw_kept"


def resolve_final_output_count(summary: Any) -> int | None:
    """Deduplicated published rows, or None when the payload keeps output raw.

    Precedence:
    1. The first positive final alias (``finalOutputCount``, ``finalOutput``,
       ``uniqueOutputCount``), so a legacy ``outputCount`` 12 beside
       ``finalOutputCount`` 9 publishes 9.
    2. ``outputCount`` for a payload that does not declare ``outputBasis:
       raw_kept``: terminal reports written before the split used it as the
       deduplicated count.
    3. A zero final alias when no positive output exists at all: live payloads
       default the field to 0, so that zero is not an explicit answer. This
       only applies to payloads that do not declare ``raw_kept``.
    4. On a raw-basis payload, None: the raw count stays raw and must never be
       published as deduplicated output. A defaulted zero-final is not a real
       zero either.
    """
    summary_obj = as_json_object(summary)
    raw_basis = is_raw_output_basis(summary_obj)
    output_count = _summary_count(summary_obj, "outputCount")
    zero_alias: int | None = None
    for key in FINAL_OUTPUT_KEYS:
        value = _summary_count(summary_obj, key)
        if value is None:
            continue
        if value > 0:
            return value
        if zero_alias is None:
            zero_alias = value
    if raw_basis:
        return None
    return output_count if output_count else zero_alias


def resolve_raw_kept_count(summary: Any) -> int:
    """Rows this run's sources kept before dedup; 0 is a real answer.

    Presence, never truthiness, decides the case, so an explicit zero survives:
    1. ``rawKeptCount`` (or its ``sourceKeptCount`` alias) is present -> use it.
       A run whose sources kept nothing must not fall back to the carried pool.
    2. only the canonical pool is present -> pool minus ``seededCanonicalCount``;
       an absent seeded count reads as 0, which is the pre-split payload shape.
    3. neither measure is present -> 0.
    """
    summary_obj = as_json_object(summary)
    explicit = _summary_count(summary_obj, "rawKeptCount", "sourceKeptCount")
    if explicit is not None:
        return explicit
    canonical = _summary_count(summary_obj, "canonicalKept")
    if canonical is None:
        return 0
    seeded = _summary_count(summary_obj, "seededCanonicalCount")
    return max(0, canonical - (0 if seeded is None else seeded))


def resolve_seeded_canonical_count(summary: Any) -> int:
    """Rows carried/seeded into the canonical pool from existing output."""
    summary_obj = as_json_object(summary)
    explicit = _summary_count(summary_obj, "seededCanonicalCount")
    if explicit is not None:
        return explicit
    canonical = _summary_count(summary_obj, "canonicalKept")
    if canonical is None:
        return 0
    return max(0, canonical - resolve_raw_kept_count(summary_obj))


def resolve_canonical_kept_count(summary: Any) -> int:
    """Pre-dedup canonical pool: source-kept rows plus seeded rows."""
    summary_obj = as_json_object(summary)
    explicit = _summary_count(summary_obj, "canonicalKept")
    if explicit is not None:
        return explicit
    return resolve_raw_kept_count(summary_obj) + resolve_seeded_canonical_count(summary_obj)


def split_source_kept_counts(source_rows: Any, canonical_kept: Any) -> tuple[int, int]:
    """Split a run's canonical pool into source-kept rows and seeded rows.

    Presence of ``keptCount`` on the ok rows decides, so an explicit zero survives:
    1. ok rows carrying ``keptCount`` -> their sum (0 is a real answer); the rest
       of the pool is carried/seeded. An ok source that kept nothing counts as 0.
    2. ok rows without it (older row shape) -> the pool is the only measure, so it
       all counts as source-kept and nothing is seeded.
    3. no ok rows but source rows exist -> every row was excluded or failed, so
       this run's sources kept nothing and the whole pool is carried output. This
       is the all-excluded run: it must not report carried rows as source-kept.
    4. no source rows at all -> the legacy fallback in case 2.
    """
    rows = json_object_rows(source_rows)
    canonical = max(0, _clamped_int(canonical_kept))
    ok_rows = [row for row in rows if norm_text(row.get("status")) == "ok"]
    if any("keptCount" in row for row in ok_rows):
        raw_kept = sum(_clamped_int(row.get("keptCount")) for row in ok_rows)
    elif ok_rows or not rows:
        raw_kept = canonical
    else:
        raw_kept = 0
    return raw_kept, max(0, canonical - raw_kept)


def split_running_output_count(output_count: Any, seeded_output_count: Any) -> dict[str, int]:
    """Split an in-flight running total into source-kept rows and seeded rows.

    The running total is the seed plus every completed source's kept rows, so
    ``rawKeptCount`` must exclude the seed or an untouched seeded run reads as if
    its sources had kept the carried rows. The seed is clamped to the total: a
    seed larger than the running count can only come from a stale tick.
    """
    total = max(0, _clamped_int(output_count))
    seeded = min(max(0, _clamped_int(seeded_output_count)), total)
    return {
        "outputCount": total,
        "canonicalKept": total,
        "rawKeptCount": total - seeded,
        "seededCanonicalCount": seeded,
    }


def estimated_runs_to_clear(remaining: int, cleared: int) -> int | None:
    """Estimate runs left to clear a backlog at this run's cleared count.

    Returns 0 when nothing remains, and None when nothing was cleared this run.
    """
    if remaining <= 0:
        return 0
    if cleared <= 0:
        return None
    return max(1, (remaining + cleared - 1) // cleared)


def _pool_kept_counts(summary: dict[str, Any]) -> dict[str, Any]:
    """The canonical-pool kept counts a fetch summary names, if any."""
    counts: dict[str, Any] = {}
    for key in ("canonicalKept", "seededCanonicalCount"):
        value = _summary_count(summary, key)
        if value is not None:
            counts[key] = value
    return counts


def _finished_kept_counts(summary: dict[str, Any]) -> dict[str, Any]:
    """The kept measures of a finished fetch summary, in contract order.

    A finished summary reports its source-kept share even when it names only the
    canonical pool; with no kept measure at all the raw keys stay out.
    """
    counts = _pool_kept_counts(summary)
    if not has_kept_measures(summary):
        return counts
    raw_kept = resolve_raw_kept_count(summary)
    return {"rawKeptCount": raw_kept, "sourceKeptCount": raw_kept, **counts}


def _running_kept_counts(summary: dict[str, Any]) -> dict[str, Any]:
    """The kept measures of a running fetch summary: only what it names."""
    counts = _pool_kept_counts(summary)
    raw_kept = _summary_count(summary, "rawKeptCount", "sourceKeptCount")
    if raw_kept is None:
        return counts
    return {"rawKeptCount": raw_kept, "sourceKeptCount": raw_kept, **counts}


def derive_fetch_task_progress(
    payload: Any,
    summary: Any,
    *,
    include_task_counts: bool = False,
    max_completed_source_count_with_resolved: bool = True,
    source_count_default: int | None = None,
) -> dict[str, Any]:
    src = as_json_object(payload)
    summary_obj = as_json_object(summary)
    finished_at = clean_text(src.get("finishedAt"))
    successful = _clamped_int(summary_obj.get("successfulSources"), maximum=1_000_000)
    failed = _clamped_int(summary_obj.get("failedSources"), maximum=1_000_000)
    excluded = _clamped_int(summary_obj.get("excludedSources"), maximum=1_000_000)
    resolved = successful + failed + excluded
    output_count = _clamped_int(summary_obj.get("outputCount"))
    source_count = _clamped_int(
        summary_obj.get("sourceCount"),
        resolved if source_count_default is None else source_count_default,
        maximum=1_000_000,
    )
    terminal_status = clean_text(src.get("status")).lower()
    error_code = clean_text(summary_obj.get("errorCode") or summary_obj.get("error"))
    failed_terminal = bool(finished_at and (terminal_status in {"error", "failed"} or error_code))
    if finished_at:
        completed_source_count = (
            max(source_count, resolved)
            if max_completed_source_count_with_resolved
            else source_count
        )
        counts: dict[str, Any] = {
            "resolvedSources": resolved,
            "sourceCount": completed_source_count,
            "outputCount": output_count,
            "failedSources": failed,
            "excludedSources": excluded,
        }
        if include_task_counts:
            counts.update(
                {
                    "totalTasks": completed_source_count,
                    "queuedTasks": 0,
                    "runningTasks": 0,
                    "completedTasks": resolved,
                }
            )
        counts.update(_finished_kept_counts(summary_obj))
        final_output = resolve_final_output_count(summary_obj)
        if final_output is None and is_raw_output_basis(summary_obj):
            # Raw-basis terminal artifact: the count stays raw and no
            # deduplicated final is invented for it.
            counts["outputBasis"] = "raw_kept"
        else:
            resolved_final = 0 if final_output is None else final_output
            counts["outputCount"] = resolved_final
            counts["finalOutputCount"] = resolved_final
            counts["outputBasis"] = "deduplicated"
        return {
            "active": False,
            "phaseKey": "failed" if failed_terminal else "completed",
            "phaseLabel": "Failed" if failed_terminal else "Completed",
            "mode": "determinate",
            "ratio": 1.0,
            "counts": {
                **counts,
                **({"errorCode": error_code} if failed_terminal and error_code else {}),
            },
        }
    ratio = 0.0
    mode = "indeterminate"
    if source_count > 0 and resolved <= source_count:
        mode = "determinate"
        ratio = max(0.0, min(1.0, resolved / max(1, source_count)))
    active_counts: dict[str, Any] = {
        "resolvedSources": resolved,
        "sourceCount": source_count,
        "outputCount": output_count,
        "failedSources": failed,
        "excludedSources": excluded,
    }
    active_counts.update(_running_kept_counts(summary_obj))
    active_counts["outputBasis"] = clean_text(summary_obj.get("outputBasis")) or "raw_kept"

    if active_counts["outputBasis"] == "deduplicated":
        final_output = _summary_count(summary_obj, "finalOutputCount", "finalOutput")
        if final_output is not None:
            active_counts["finalOutputCount"] = final_output
    return {
        "active": True,
        "phaseKey": "executing_sources",
        "phaseLabel": "Executing sources",
        "mode": mode,
        "ratio": ratio,
        "counts": active_counts,
    }
