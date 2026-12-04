"""Fetch live-task payload helpers.

AI boundary owns: fetch-specific live task payload collection and summary shaping.
AI boundary implement in: this file for fetch live rows; generic live normalization stays in shared.live_task and ops_live_payload.
AI boundary search before contracts: ops task live dispatch, fetch report routes, and admin fetcher progress tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused fetch live-task tests.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, NamedTuple, cast

from src.bridge import ops_live_payload as _ops_live_payload
from src.bridge import run_history_api as _run_history_api
from src.bridge.fetch_report_summary import (
    load_fetch_report_prefix_summary,
    load_fetch_report_summary_artifact,
    task_artifact_supersedes_summary,
)
from src.shared.fetch_report_progress import (
    FINAL_OUTPUT_KEYS,
    has_kept_measures,
    is_raw_output_basis,
    resolve_final_output_count,
    resolve_raw_kept_count,
    strip_final_output_aliases,
)
from src.shared.json_shapes import as_json_object, copy_json_object, json_object_rows
from src.shared.live_task import (
    append_live_task_event,
    normalize_live_task_payload,
    normalize_live_task_progress,
)
from src.source_registry_io import load_runtime_evidence

from . import ops_task_projection as ops_task_projection_mod


def build_fetch_report_work_items(
    report: dict[str, Any],
    *,
    active: bool,
    run_id: str,
    started_at: str,
    finished_at: str,
) -> list[dict[str, Any]]:
    sources = json_object_rows(report.get("sources"))
    runtime = as_json_object(report.get("runtime"))
    lifecycle = as_json_object(runtime.get("lifecycle"))
    heartbeat_at = str(lifecycle.get("heartbeatAt") or runtime.get("heartbeatAt") or "").strip()
    task_progress = normalize_live_task_progress(report.get("taskProgress"))
    phase_key = str(task_progress.get("phaseKey") or "executing_sources").strip()
    phase_label = str(task_progress.get("phaseLabel") or "Executing sources").strip()
    work_items: list[dict[str, Any]] = []
    for index, row in enumerate(sources):
        name = str(row.get("name") or "").strip() or f"source_{index + 1}"
        raw_status = str(row.get("status") or "").strip().lower()
        item_status = (
            raw_status if raw_status in {"queued", "running", "ok", "error", "excluded"} else ""
        )
        if not item_status:
            item_status = "running" if active and not finished_at else "ok"
        emitted_jobs = _ops_live_payload.coerce_non_negative_int(row.get("keptCount"))
        fetched_count = _ops_live_payload.coerce_non_negative_int(row.get("fetchedCount"))
        low_confidence_dropped = _ops_live_payload.coerce_non_negative_int(
            row.get("lowConfidenceDropped")
        )
        target_label = str(row.get("studio") or row.get("adapter") or name).strip()
        error_text = str(row.get("error") or "").strip()
        work_items.append(
            {
                "id": name,
                "name": name,
                "status": item_status,
                "startedAt": started_at,
                "finishedAt": (finished_at if item_status in {"ok", "error", "excluded"} else ""),
                "durationMs": _ops_live_payload.coerce_non_negative_int(row.get("durationMs")),
                "heartbeatAt": heartbeat_at,
                "progress": {
                    "phaseKey": phase_key,
                    "phaseLabel": phase_label,
                    "counts": {
                        "fetchedCount": fetched_count,
                        "keptCount": emitted_jobs,
                        "emittedJobs": emitted_jobs,
                        "lowConfidenceDropped": low_confidence_dropped,
                    },
                    "targetLabel": target_label,
                    "updatedAt": heartbeat_at or finished_at or started_at,
                },
                "error": error_text,
                "taskType": "fetch",
                "runId": run_id,
            }
        )
    return work_items


def build_fetch_report_recent_events(
    report: dict[str, Any],
    *,
    run_id: str,
    active: bool,
) -> list[dict[str, Any]]:
    normalized_events = json_object_rows(report.get("recentEvents"))
    if normalized_events:
        return normalized_events
    runtime = as_json_object(report.get("runtime"))
    lifecycle = as_json_object(runtime.get("lifecycle"))
    heartbeat_at = str(lifecycle.get("heartbeatAt") or runtime.get("heartbeatAt") or "").strip()
    task_progress = normalize_live_task_progress(report.get("taskProgress"))
    counts = _ops_live_payload.fetch_progress_counts(report)
    events: list[dict[str, Any]] = []
    if heartbeat_at and active:
        total_sources = _ops_live_payload.coerce_non_negative_int(counts.get("sourceCount"))
        resolved_sources = _ops_live_payload.coerce_non_negative_int(counts.get("resolvedSources"))
        running_tasks = _ops_live_payload.coerce_non_negative_int(counts.get("runningTasks"))
        queued_tasks = _ops_live_payload.coerce_non_negative_int(counts.get("queuedTasks"))
        # ``fetch_progress_counts`` fills absent measures with 0, so presence has to
        # be read from the payloads themselves: taskProgress first, then the summary.
        raw_kept = _resolve_raw_kept(
            (
                as_json_object(task_progress.get("counts")),
                as_json_object(report.get("summary")),
            )
        )
        output_count = (
            raw_kept
            if raw_kept is not None
            else _ops_live_payload.coerce_non_negative_int(counts.get("outputCount"))
        )
        failed_sources = _ops_live_payload.coerce_non_negative_int(counts.get("failedSources"))
        excluded_sources = _ops_live_payload.coerce_non_negative_int(counts.get("excludedSources"))
        resolved_label = (
            f"{resolved_sources}/{total_sources} sources resolved"
            if total_sources > 0
            else f"{resolved_sources} sources resolved"
        )
        events = append_live_task_event(
            events,
            {
                "timestamp": heartbeat_at,
                "level": "muted",
                "taskType": "fetch",
                "runId": run_id,
                "phaseKey": str(task_progress.get("phaseKey") or "executing_sources"),
                "message": (
                    f"{str(task_progress.get('phaseLabel') or 'Executing sources').strip()}: "
                    f"{resolved_label}, running {running_tasks}, queued {queued_tasks}, "
                    f"raw kept {output_count} (pre-dedup), failed {failed_sources}, "
                    f"excluded {excluded_sources}."
                ),
            },
        )
    return events


def _projection_row_for_task(
    projection: _run_history_api.LifecycleProjection,
    *,
    task_type: str,
    run_id: str,
) -> dict[str, Any]:
    clean_task_type = str(task_type or "").strip().lower()
    clean_run_id = str(run_id or "").strip()
    for row in reversed(projection.rows):
        if not isinstance(row, dict):
            continue
        row_task_type = str(row.get("taskType") or row.get("type") or "").strip().lower()
        row_run_id = str(row.get("runId") or row.get("id") or "").strip()
        if row_task_type == clean_task_type and (not clean_run_id or row_run_id == clean_run_id):
            return dict(row)
    return {}


def _task_artifact_matches_run(fetch_tasks: dict[str, Any], *, current_run_id: str) -> bool:
    """Return whether a task artifact belongs to the current run, active or not."""
    artifact_run_id = str(fetch_tasks.get("runId") or "").strip()
    return bool(artifact_run_id and current_run_id and artifact_run_id == current_run_id)


def _terminal_task_artifact(fetch_tasks: dict[str, Any], *, current_run_id: str) -> dict[str, Any]:
    """Return the current run's final task artifact, or no terminal evidence."""
    if not _task_artifact_matches_run(fetch_tasks, current_run_id=current_run_id):
        return {}
    return fetch_tasks if str(fetch_tasks.get("finishedAt") or "").strip() else {}


def _first_present_count(source: Mapping[str, Any], *keys: str) -> int | None:
    for key in keys:
        if key in source:
            return _ops_live_payload.coerce_non_negative_int(source.get(key))
    return None


def _resolve_raw_kept(
    candidates: tuple[Mapping[str, Any], ...],
) -> int | None:
    """First explicit source-kept count, then the shared canonical-minus-seeded rule."""
    for candidate in candidates:
        value = _first_present_count(candidate, "rawKeptCount", "sourceKeptCount")
        if value is not None:
            return value
    # The pool and its seeded rows can arrive in different artifacts, so the
    # fallback reads the candidates as one payload (earlier candidates win).
    merged: dict[str, Any] = {}
    for candidate in reversed(candidates):
        merged.update(candidate)
    if has_kept_measures(merged):
        return resolve_raw_kept_count(merged)
    return None


def _resolve_seeded_canonical(
    candidates: tuple[Mapping[str, Any], ...],
) -> int | None:
    for candidate in candidates:
        value = _first_present_count(candidate, "seededCanonicalCount")
        if value is not None:
            return value
    return None


def _resolve_final_output(
    candidates: tuple[Mapping[str, Any], ...],
) -> int | None:
    """Resolve output without publishing a defaulted zero as a real zero.

    Precedence, evaluated per candidate because each artifact carries its own
    ``outputBasis``:
    1. The first positive final alias in candidate order.
    2. A positive raw ``outputCount`` is a fallback even when the candidate has
       no final aliases or only defaulted zero final aliases — unless that
       candidate declares ``outputBasis: raw_kept``, whose raw count must stay
       raw.
    3. A zero final alias with no positive raw output is an explicit zero result
       and stops candidate fallback. A later zero-only candidate cannot undo a
       positive raw fallback already supplied by a higher-priority candidate.
    4. With no positive final or raw output at all, use the first raw
       ``outputCount`` so a true zero remains zero.
    """
    raw_fallback: int | None = None
    saw_raw_output = False
    for candidate in candidates:
        raw_basis = is_raw_output_basis(candidate)
        candidate_output = _first_present_count(candidate, "outputCount")
        has_zero_final = False
        for key in FINAL_OUTPUT_KEYS:
            value = _first_present_count(candidate, key)
            if value is None:
                continue
            if value > 0:
                return value
            if not raw_basis:
                has_zero_final = True
        raw_output = None if raw_basis else candidate_output
        saw_raw_output = saw_raw_output or raw_output is not None
        # A higher-priority defaulted zero already supplied a positive raw
        # fallback; keep scanning only for a later positive final alias.
        if raw_fallback is not None:
            continue
        if has_zero_final and (raw_output is None or raw_output <= 0):
            return 0
        if raw_output is not None and raw_output > 0:
            raw_fallback = raw_output
    if raw_fallback is not None:
        return raw_fallback
    return 0 if saw_raw_output else None


_FALLBACK_COUNT_KEYS = (
    "resolvedSources",
    "outputCount",
    "failedSources",
    "excludedSources",
    "completedTasks",
)


def _max_count(candidates: tuple[Mapping[str, Any], ...], key: str) -> int:
    return max(
        [_ops_live_payload.coerce_non_negative_int(candidate.get(key)) for candidate in candidates],
        default=0,
    )


class _FetchCountSources(NamedTuple):
    """Raw and normalized fetch count artifacts with fixed precedence."""

    task_counts_raw: dict[str, Any]
    task_summary_raw: dict[str, Any]
    snapshot_counts_raw: dict[str, Any]
    report_counts_raw: dict[str, Any]
    task_counts: dict[str, Any]
    snapshot_counts: dict[str, Any]
    report_counts: dict[str, Any]
    snapshot_summary_raw: dict[str, Any]
    report_summary_raw: dict[str, Any]
    payload_summary_raw: dict[str, Any]

    def active_raw_candidates(self) -> tuple[Mapping[str, Any], ...]:
        return (
            self.task_counts_raw,
            self.snapshot_counts_raw,
            self.report_counts_raw,
            self.snapshot_summary_raw,
            self.report_summary_raw,
            self.payload_summary_raw,
        )

    def terminal_raw_candidates(self) -> tuple[Mapping[str, Any], ...]:
        # Terminal reports own source-kept rows; task artifacts can still carry
        # the older canonical pre-dedup count.
        return (
            self.snapshot_summary_raw,
            self.report_summary_raw,
            self.payload_summary_raw,
            self.task_counts_raw,
            self.snapshot_counts_raw,
            self.report_counts_raw,
        )

    def seeded_candidates(self) -> tuple[Mapping[str, Any], ...]:
        return (
            self.task_counts_raw,
            self.snapshot_counts_raw,
            self.report_counts_raw,
            self.snapshot_summary_raw,
            self.report_summary_raw,
            self.payload_summary_raw,
        )

    def terminal_output_candidates(self) -> tuple[Mapping[str, Any], ...]:
        # The terminal report is authoritative over a possibly stale lifecycle
        # snapshot summary.
        return (
            self.report_summary_raw,
            self.snapshot_summary_raw,
            self.payload_summary_raw,
        )

    def fallback_counts(self) -> tuple[Mapping[str, Any], ...]:
        return (self.snapshot_counts, self.report_counts, self.task_counts)

    def fallback_max(self, key: str) -> int:
        return _max_count(self.fallback_counts(), key)


def _selected_fetch_source_count(
    sources: _FetchCountSources,
    *,
    default: int,
    task_matches_current: bool,
    report_runtime: dict[str, Any],
) -> int:
    if task_matches_current and _ops_live_payload.count_present(
        sources.task_counts_raw, "sourceCount"
    ):
        return _ops_live_payload.coerce_non_negative_int(sources.task_counts.get("sourceCount"))
    if _ops_live_payload.count_present(
        sources.snapshot_counts_raw, "sourceCount", "selectedSourceCount"
    ):
        return _ops_live_payload.coerce_non_negative_int(sources.snapshot_counts.get("sourceCount"))
    if _ops_live_payload.count_present(
        sources.report_counts_raw, "sourceCount"
    ) or _ops_live_payload.count_present(report_runtime, "selectedSourceCount"):
        return _ops_live_payload.coerce_non_negative_int(sources.report_counts.get("sourceCount"))
    return _ops_live_payload.coerce_non_negative_int(default)


def _terminal_output_basis(summary: Mapping[str, Any], progress: Mapping[str, Any]) -> str:
    """The merged counts' basis, used only when no artifact supplies a final.

    ``taskProgress.counts`` is the payload being published, so its declared
    basis leads; the artifact summary covers legacy progress that recorded no
    basis. Report/snapshot/payload summaries that carry a positive final alias
    are resolved by ``_resolve_final_output`` on that artifact's own basis.
    """
    for candidate in (as_json_object(progress.get("counts")), summary, progress):
        basis = str(candidate.get("outputBasis") or "").strip().lower()
        if basis:
            return basis
    return "deduplicated"


def _apply_summary_output_fields(
    summary: dict[str, Any], counts: dict[str, Any], *, active: bool
) -> None:
    """Align summary and counts output fields; an active payload keeps no final alias."""
    for key in ("rawKeptCount", "sourceKeptCount", "canonicalKept", "seededCanonicalCount"):
        if key in counts:
            summary[key] = counts[key]
    basis = str(counts.get("outputBasis") or "raw_kept").strip().lower()
    summary["outputBasis"] = basis
    output_count = _ops_live_payload.coerce_non_negative_int(counts.get("outputCount"))
    summary["outputCount"] = output_count
    if active:
        # An active payload publishes only the pre-dedup running total; there
        # is no deduplicated answer yet, in either the summary or the counts.
        strip_final_output_aliases(summary)
        strip_final_output_aliases(counts)
    elif basis == "raw_kept":
        # Raw-basis terminal artifact: no deduplicated final to publish.
        strip_final_output_aliases(summary)
    else:
        summary["finalOutput"] = output_count
        summary["finalOutputCount"] = _ops_live_payload.coerce_non_negative_int(
            counts.get("finalOutputCount", output_count)
        )
        summary["uniqueOutputCount"] = output_count


def _active_task_artifact_matches_current(
    context: Any,
    fetch_tasks: dict[str, Any],
    *,
    current_run_id: str,
) -> bool:
    artifact_run_id = str(fetch_tasks.get("runId") or "").strip()
    if current_run_id and artifact_run_id and artifact_run_id != current_run_id:
        return False
    if not (
        _ops_live_payload.live_task_signal_is_recent(
            _ops_live_payload.live_task_heartbeat_at(cast(dict[str, Any], fetch_tasks)),
            parse_iso=context.deps.parse_iso,
            now_utc=context.deps.now_utc,
        )
        or _ops_live_payload.live_task_artifact_recently_updated(
            context.paths.jobs_fetch_tasks,
            now_utc=context.deps.now_utc(),
        )
    ):
        return False
    task_progress = as_json_object(fetch_tasks.get("taskProgress"))
    return bool(
        not str(fetch_tasks.get("finishedAt") or "").strip()
        and (
            fetch_tasks.get("active")
            or task_progress.get("active")
            or artifact_run_id
            or str(fetch_tasks.get("startedAt") or "").strip()
            or bool(fetch_tasks.get("recentEvents"))
        )
    )


def _set_max_count(counts: dict[str, Any], key: str, *values: Any) -> None:
    counts[key] = max(
        _ops_live_payload.coerce_non_negative_int(counts.get(key)),
        *[_ops_live_payload.coerce_non_negative_int(value) for value in values],
    )


def _merged_count_base(
    progress: Mapping[str, Any],
    summary: Mapping[str, Any],
    *,
    source_count: int | None = None,
) -> dict[str, Any]:
    """Merge source/work counts common to active and terminal fetch views."""
    counts = copy_json_object(progress.get("counts"))
    # A canonical count, including zero, is authoritative. The summary fallback
    # only covers legacy artifacts that never published taskProgress.counts.
    if source_count is not None:
        counts["sourceCount"] = _ops_live_payload.coerce_non_negative_int(source_count)
    elif "sourceCount" in counts:
        counts["sourceCount"] = _ops_live_payload.coerce_non_negative_int(counts.get("sourceCount"))
    else:
        counts["sourceCount"] = _ops_live_payload.coerce_non_negative_int(
            summary.get("sourceCount")
        )
    _set_max_count(counts, "failedSources", summary.get("failedSources"), summary.get("error"))
    _set_max_count(
        counts, "excludedSources", summary.get("excludedSources"), summary.get("excluded")
    )
    successful_sources = _ops_live_payload.coerce_non_negative_int(
        summary.get("successfulSources") or summary.get("ok")
    )
    _set_max_count(
        counts,
        "resolvedSources",
        successful_sources
        + _ops_live_payload.coerce_non_negative_int(counts.get("failedSources"))
        + _ops_live_payload.coerce_non_negative_int(counts.get("excludedSources")),
    )
    _set_max_count(counts, "completedTasks", counts.get("resolvedSources"))
    _set_max_count(counts, "runningTasks", summary.get("runningTasks"), summary.get("running"))
    _set_max_count(counts, "queuedTasks", summary.get("queuedTasks"), summary.get("queued"))
    return counts


def _apply_raw_output_counts(
    counts: dict[str, Any],
    *,
    raw_kept_count: int | None,
    seeded_canonical: int | None,
) -> None:
    if raw_kept_count is not None:
        counts["rawKeptCount"] = raw_kept_count
        counts["sourceKeptCount"] = raw_kept_count
    if seeded_canonical is not None:
        counts["seededCanonicalCount"] = seeded_canonical


def _merged_terminal_fetch_counts(
    progress: Mapping[str, Any],
    *,
    summary: Mapping[str, Any],
    fallback_counts: tuple[Mapping[str, Any], ...] = (),
    source_count: int | None = None,
    raw_candidates: tuple[Mapping[str, Any], ...] | None = None,
    seeded_candidates: tuple[Mapping[str, Any], ...] | None = None,
    output_candidates: tuple[Mapping[str, Any], ...] | None = None,
    legacy_raw_candidates: tuple[Mapping[str, Any], ...] = (),
) -> dict[str, Any]:
    """Build one terminal fetch count set from progress and legacy artifacts."""
    counts = _merged_count_base(progress, summary, source_count=source_count)
    if fallback_counts:
        for key in _FALLBACK_COUNT_KEYS:
            counts[key] = _max_count(fallback_counts, key)
    raw_kept_count = _resolve_raw_kept(
        raw_candidates if raw_candidates is not None else (summary, counts)
    )
    if raw_kept_count is None:
        for candidate in legacy_raw_candidates:
            raw_kept_count = _first_present_count(candidate, "outputCount")
            if raw_kept_count is not None:
                break
    _apply_raw_output_counts(
        counts,
        raw_kept_count=raw_kept_count,
        seeded_canonical=_resolve_seeded_canonical(
            seeded_candidates if seeded_candidates is not None else (counts, summary)
        ),
    )
    raw_basis = _terminal_output_basis(summary, progress) == "raw_kept"
    final_output = _resolve_final_output(
        output_candidates if output_candidates is not None else (summary,)
    )
    if final_output is None and not raw_basis:
        # No artifact supplied a final alias; the merged counts themselves may
        # still be deduplicated (for example a completed terminal taskProgress).
        final_output = resolve_final_output_count(counts)
    if final_output is not None:
        counts["outputCount"] = _ops_live_payload.coerce_non_negative_int(final_output)
        counts["finalOutputCount"] = counts["outputCount"]
        counts["outputBasis"] = "deduplicated"
    elif raw_basis:
        # A raw-basis terminal artifact has no deduplicated final to publish.
        counts.pop("finalOutputCount", None)
        counts["outputBasis"] = "raw_kept"
    else:
        counts["finalOutputCount"] = _ops_live_payload.coerce_non_negative_int(
            counts.get("outputCount")
        )
        counts["outputBasis"] = "deduplicated"
    _normalize_completed_source_counts(counts, terminal=True)
    return counts


def _merged_terminal_summary_counts(
    progress: Mapping[str, Any], summary: Mapping[str, Any]
) -> dict[str, Any]:
    return _merged_terminal_fetch_counts(progress, summary=summary)


def _merged_terminal_detail_counts(
    progress: Mapping[str, Any],
    *,
    summary: Mapping[str, Any],
    sources: _FetchCountSources,
    source_count: int,
) -> dict[str, Any]:
    return _merged_terminal_fetch_counts(
        progress,
        summary=summary,
        fallback_counts=sources.fallback_counts(),
        source_count=source_count,
        raw_candidates=sources.terminal_raw_candidates(),
        seeded_candidates=sources.seeded_candidates(),
        output_candidates=sources.terminal_output_candidates(),
        legacy_raw_candidates=(sources.task_counts_raw,),
    )


def _merged_active_detail_counts(
    progress: Mapping[str, Any],
    *,
    sources: _FetchCountSources,
    source_count: int,
    task_matches_current: bool,
    task_has_live_evidence: bool,
) -> dict[str, Any]:
    """Merge active detail counts, where live task state outranks snapshots."""
    counts = copy_json_object(progress.get("counts"))
    raw_kept_count = _resolve_raw_kept(sources.active_raw_candidates())
    if raw_kept_count is None:
        raw_kept_count = _first_present_count(counts, "outputCount")
    for key in _FALLBACK_COUNT_KEYS:
        counts[key] = sources.fallback_max(key)
    _apply_raw_output_counts(
        counts,
        raw_kept_count=raw_kept_count,
        seeded_canonical=_resolve_seeded_canonical(sources.seeded_candidates()),
    )
    counts["sourceCount"] = source_count
    if (
        task_matches_current
        and task_has_live_evidence
        and (
            _ops_live_payload.count_present(sources.task_counts_raw, "runningTasks", "running")
            or _ops_live_payload.count_present(sources.task_summary_raw, "runningTasks", "running")
        )
    ):
        counts["runningTasks"] = _ops_live_payload.coerce_non_negative_int(
            sources.task_counts.get("runningTasks")
        )
    elif _ops_live_payload.count_present(sources.snapshot_counts_raw, "runningTasks", "running"):
        counts["runningTasks"] = _ops_live_payload.coerce_non_negative_int(
            sources.snapshot_counts.get("runningTasks")
        )
    else:
        counts["runningTasks"] = _ops_live_payload.coerce_non_negative_int(
            sources.report_counts.get("runningTasks")
        )
    if (
        task_matches_current
        and task_has_live_evidence
        and (
            _ops_live_payload.count_present(sources.task_counts_raw, "queuedTasks", "queued")
            or _ops_live_payload.count_present(sources.task_summary_raw, "queuedTasks", "queued")
        )
    ):
        counts["queuedTasks"] = _ops_live_payload.coerce_non_negative_int(
            sources.task_counts.get("queuedTasks")
        )
    elif _ops_live_payload.count_present(sources.snapshot_counts_raw, "queuedTasks", "queued"):
        counts["queuedTasks"] = _ops_live_payload.coerce_non_negative_int(
            sources.snapshot_counts.get("queuedTasks")
        )
    elif _ops_live_payload.count_present(sources.report_counts_raw, "queuedTasks", "queued"):
        counts["queuedTasks"] = _ops_live_payload.coerce_non_negative_int(
            sources.report_counts.get("queuedTasks")
        )
    else:
        counts["queuedTasks"] = 0
    counts["outputBasis"] = "raw_kept"
    _normalize_completed_source_counts(counts, terminal=False)
    return counts


def _merged_active_summary_counts(
    progress: dict[str, Any],
    summary: dict[str, Any],
) -> dict[str, Any]:
    counts = _merged_count_base(progress, summary)
    # Keep the pre-dedup total distinct from the final output. During an active
    # run ``outputCount`` itself is the raw kept total; the terminal summary
    # replaces it with the deduplicated count and keeps this field intact.
    raw_kept_count = _resolve_raw_kept((counts, summary))
    if raw_kept_count is None:
        raw_kept_count = _first_present_count(counts, "outputCount")
    _apply_raw_output_counts(
        counts,
        raw_kept_count=raw_kept_count,
        seeded_canonical=_resolve_seeded_canonical((counts, summary)),
    )
    _set_max_count(counts, "outputCount", summary.get("outputCount"))
    # During an active run ``outputCount`` is the raw kept total. A snapshot
    # can briefly hold the final report count while the task is still
    # active; keep the running output at least at raw kept so the basis stays
    # truthful until the terminal projection publishes the deduped value.
    if raw_kept_count is not None:
        counts["outputCount"] = max(
            _ops_live_payload.coerce_non_negative_int(counts.get("outputCount")),
            raw_kept_count,
        )
    counts["outputBasis"] = "raw_kept"
    _normalize_completed_source_counts(counts, terminal=False)
    return counts


def _apply_fetch_projection_view(
    progress: dict[str, Any],
    counts: dict[str, Any],
    summary: dict[str, Any],
    *,
    active: bool,
) -> None:
    """Apply the shared active/inactive progress view and summary counts."""
    if active:
        progress["active"] = True
        if not str(progress.get("phaseKey") or "").strip():
            progress["phaseKey"] = "executing_sources"
        if not str(progress.get("phaseLabel") or "").strip():
            progress["phaseLabel"] = "Executing sources"
        source_count = _ops_live_payload.coerce_non_negative_int(counts.get("sourceCount"))
        resolved_sources = _ops_live_payload.coerce_non_negative_int(counts.get("resolvedSources"))
        if source_count > 0:
            progress["mode"] = "determinate"
            progress["ratio"] = min(1.0, resolved_sources / max(1, source_count))
        elif str(progress.get("mode") or "").strip().lower() not in {
            "determinate",
            "indeterminate",
        }:
            progress["mode"] = "indeterminate"
    else:
        progress["active"] = False
    progress["counts"] = counts
    _apply_summary_output_fields(summary, counts, active=active)


def _terminal_task_projection(
    *,
    terminal_task_artifact: Mapping[str, Any],
    snapshot: _run_history_api.ChildTaskSnapshot | None,
    report_payload: dict[str, Any],
) -> dict[str, Any]:
    """Terminal status, progress and heartbeat from the run's final artifacts."""
    progress = as_json_object(terminal_task_artifact.get("taskProgress"))
    if not progress:
        progress = as_json_object(report_payload.get("taskProgress"))
    status = (
        str(
            terminal_task_artifact.get("status")
            or (snapshot.terminal_status if snapshot is not None else "")
            or report_payload.get("status")
            or ""
        )
        .strip()
        .lower()
    )
    return {
        "progress": progress,
        "status": status,
        "heartbeatAt": str(terminal_task_artifact.get("heartbeatAt") or "").strip(),
    }


def _normalize_completed_source_counts(
    counts: dict[str, Any],
    *,
    terminal: bool = False,
) -> None:
    """A completed fetch has no running or queued source work left."""
    source_count = _ops_live_payload.coerce_non_negative_int(counts.get("sourceCount"))
    resolved_sources = _ops_live_payload.coerce_non_negative_int(counts.get("resolvedSources"))
    if not terminal and (source_count <= 0 or resolved_sources < source_count):
        return
    counts["runningTasks"] = 0
    counts["queuedTasks"] = 0


def _synthetic_summary_event(
    *,
    run_id: str,
    heartbeat_at: str,
    active: bool,
    progress: dict[str, Any],
) -> dict[str, Any] | None:
    if not active or not heartbeat_at:
        return None
    counts = as_json_object(progress.get("counts"))
    total_sources = _ops_live_payload.coerce_non_negative_int(counts.get("sourceCount"))
    resolved_sources = _ops_live_payload.coerce_non_negative_int(counts.get("resolvedSources"))
    running_tasks = _ops_live_payload.coerce_non_negative_int(counts.get("runningTasks"))
    queued_tasks = _ops_live_payload.coerce_non_negative_int(counts.get("queuedTasks"))
    raw_kept = _resolve_raw_kept((counts,))
    output_count = (
        raw_kept
        if raw_kept is not None
        else _ops_live_payload.coerce_non_negative_int(counts.get("outputCount"))
    )
    failed_sources = _ops_live_payload.coerce_non_negative_int(counts.get("failedSources"))
    resolved_label = (
        f"{resolved_sources}/{total_sources} sources resolved"
        if total_sources > 0
        else f"{resolved_sources} sources resolved"
    )
    return {
        "timestamp": heartbeat_at,
        "level": "muted",
        "taskType": "fetch",
        "runId": run_id,
        "phaseKey": str(progress.get("phaseKey") or "executing_sources"),
        "message": (
            f"{str(progress.get('phaseLabel') or 'Executing sources').strip()}: "
            f"{resolved_label}, running {running_tasks}, queued {queued_tasks}, "
            f"raw kept {output_count} (pre-dedup), failed {failed_sources}."
        ),
    }


def _phase_priority(progress: dict[str, Any]) -> int:
    phase = str(progress.get("phaseKey") or progress.get("phase") or "").strip().lower()
    order = {
        "loading_state": 10,
        "seeding_existing_output": 20,
        "selecting_sources": 30,
        "applying_exclusions": 40,
        "initializing_runtime": 50,
        "execute_sources": 60,
        "executing_sources": 60,
        "finalizing_sources": 65,
        "merging_results": 70,
        "writing_outputs": 80,
        "finalizing_fetch": 90,
        "completed": 100,
    }
    return order.get(phase, 0)


def _prefer_later_progress(current: dict[str, Any], candidate: dict[str, Any]) -> dict[str, Any]:
    if not candidate:
        return current
    if _phase_priority(candidate) > _phase_priority(current):
        return candidate
    return current


def build_fetch_live_summary_payload(
    context: Any,
    *,
    projection: _run_history_api.LifecycleProjection,
    task_state: dict[str, Any],
) -> dict[str, Any]:
    fetch_state = as_json_object(task_state.get("fetch"))
    fetch_snapshot = projection.child_tasks.get("fetch")
    snapshot_run_id = str(fetch_snapshot.run_id if fetch_snapshot else "").strip()
    snapshot_row = _projection_row_for_task(
        projection,
        task_type="fetch",
        run_id=snapshot_run_id,
    )
    fetch_tasks = normalize_live_task_payload(
        as_json_object(load_runtime_evidence(context.paths.jobs_fetch_tasks, {})),
        task_type="fetch",
    )
    summary_artifact = as_json_object(
        load_fetch_report_summary_artifact(context.paths.jobs_fetch_report)
    )
    task_artifact_current = _active_task_artifact_matches_current(
        context,
        cast(dict[str, Any], fetch_tasks),
        current_run_id=snapshot_run_id,
    )
    terminal_task_artifact = _terminal_task_artifact(
        cast(dict[str, Any], fetch_tasks), current_run_id=snapshot_run_id
    )
    terminal_projection = _terminal_task_projection(
        terminal_task_artifact=terminal_task_artifact,
        snapshot=fetch_snapshot,
        report_payload={},
    )
    live_source = fetch_tasks if task_artifact_current else {}

    run_id = str(
        snapshot_run_id or live_source.get("runId") or fetch_state.get("runId") or ""
    ).strip()
    active = bool(fetch_snapshot and fetch_snapshot.active) or bool(live_source.get("active"))
    summary_artifact_matches_run = bool(
        run_id and str(summary_artifact.get("runId") or "").strip() == run_id
    )
    started_at = str(
        (fetch_snapshot.started_at if fetch_snapshot else "")
        or live_source.get("startedAt")
        or fetch_state.get("startedAt")
        or ""
    ).strip()
    finished_at = str(
        (fetch_snapshot.finished_at if fetch_snapshot else "")
        or live_source.get("finishedAt")
        or ""
    ).strip()
    heartbeat_at = str(
        live_source.get("heartbeatAt")
        or terminal_projection.get("heartbeatAt")
        or snapshot_row.get("heartbeatAt")
        or as_json_object(snapshot_row.get("taskProgress")).get("updatedAt")
        or as_json_object(live_source.get("taskProgress")).get("updatedAt")
        or ""
    ).strip()
    summary = {
        **(dict(fetch_snapshot.summary) if fetch_snapshot is not None else {}),
        # The current run's terminal task artifact is report-independent
        # evidence, so it can replace a stale lifecycle snapshot summary even
        # when the bounded report-summary sidecar is unavailable.
        **as_json_object(terminal_task_artifact.get("summary")),
        **as_json_object(live_source.get("summary")),
    }
    summary_artifact_summary = as_json_object(summary_artifact.get("summary"))
    if summary_artifact_matches_run and summary_artifact_summary:
        summary = {**summary, **summary_artifact_summary}
    elif not active and run_id:
        # A legacy task summary may carry only the raw pre-dedup count. Use the
        # bounded full-report prefix so summary agrees with detail's report.
        report_prefix = load_fetch_report_prefix_summary(context.paths.jobs_fetch_report)
        if (
            str(report_prefix.get("runId") or "").strip() == run_id
            and str(report_prefix.get("finishedAt") or "").strip()
        ):
            summary = {**summary, **as_json_object(report_prefix.get("summary"))}
    progress_source = (
        as_json_object(live_source.get("taskProgress"))
        if live_source.get("taskProgress")
        else (
            dict(fetch_snapshot.task_progress)
            if fetch_snapshot is not None
            else as_json_object(fetch_state.get("taskProgress"))
        )
    )
    if summary_artifact_matches_run:
        progress_source = _prefer_later_progress(
            as_json_object(progress_source),
            as_json_object(summary_artifact.get("taskProgress")),
        )
    if not active:
        terminal_progress = as_json_object(terminal_projection.get("progress"))
        if terminal_progress:
            progress_source = terminal_progress
    progress = normalize_live_task_progress(progress_source)
    counts = (
        _merged_active_summary_counts(cast(dict[str, Any], progress), summary)
        if active
        else _merged_terminal_summary_counts(progress, summary)
    )
    _apply_fetch_projection_view(cast(dict[str, Any], progress), counts, summary, active=active)

    recent_events = list(as_json_object(live_source).get("recentEvents") or [])
    if not recent_events:
        event = _synthetic_summary_event(
            run_id=run_id,
            heartbeat_at=heartbeat_at,
            active=active,
            progress=cast(dict[str, Any], progress),
        )
        if event:
            recent_events = [event]

    payload = {
        "taskType": "fetch",
        "status": "running"
        if active
        else str(
            terminal_projection.get("status")
            or (fetch_snapshot.terminal_status if fetch_snapshot else "")
            or live_source.get("status")
            or ""
        )
        .strip()
        .lower(),
        "active": active,
        "runId": run_id,
        "startedAt": started_at,
        "finishedAt": "" if active else finished_at,
        "heartbeatAt": heartbeat_at,
        "taskProgress": progress,
        "summary": summary,
        "recentEvents": recent_events,
        "outputs": {
            **(dict(fetch_snapshot.outputs) if fetch_snapshot is not None else {}),
            **as_json_object(live_source.get("outputs")),
        },
    }
    return cast(
        dict[str, Any],
        normalize_live_task_payload(
            payload,
            task_type="fetch",
            run_id=run_id,
            started_at=started_at,
            finished_at="" if active else finished_at,
        ),
    )


def build_fetch_live_payload(
    context: Any,
    *,
    projection: _run_history_api.LifecycleProjection,
    task_state: dict[str, Any],
) -> dict[str, Any]:
    fetch_state = as_json_object(task_state.get("fetch"))
    fetch_report = context.deps.normalize_fetch_report_contract(
        load_runtime_evidence(context.paths.jobs_fetch_report, {})
    )
    fetch_snapshot = projection.child_tasks.get("fetch")
    projected = ops_task_projection_mod.resolve_projected_live_context(
        context,
        task_type="fetch",
        report_payload=fetch_report,
        task_state_entry=fetch_state,
        snapshot=fetch_snapshot,
    )
    current_run_id = str(projected.get("runId") or "").strip()
    fetch_tasks_raw = load_runtime_evidence(context.paths.jobs_fetch_tasks, {})
    fetch_tasks = normalize_live_task_payload(
        as_json_object(fetch_tasks_raw),
        task_type="fetch",
    )
    fetch_task_progress = as_json_object(fetch_tasks.get("taskProgress"))
    task_counts_raw = copy_json_object(fetch_task_progress.get("counts"))
    task_summary_raw = copy_json_object(fetch_tasks.get("summary"))
    task_artifact_matches_current = _task_artifact_matches_run(
        cast(dict[str, Any], fetch_tasks), current_run_id=current_run_id
    )
    # The report file still holds the previous run until this run writes its
    # own. The view's own identity is the supersession evidence: a newer run
    # (named by the lifecycle even before its task artifact exists) must not
    # inherit the old report's counts, work items, events or progress.
    current_view_identity = {
        "runId": current_run_id,
        "startedAt": str(projected.get("startedAt") or "").strip(),
        "finishedAt": str(projected.get("finishedAt") or "").strip(),
    }
    report_superseded = task_artifact_supersedes_summary(current_view_identity, fetch_report)
    report_view = {} if report_superseded else fetch_report
    terminal_task_artifact = _terminal_task_artifact(
        cast(dict[str, Any], fetch_tasks), current_run_id=current_run_id
    )
    task_artifact_recent = bool(
        _ops_live_payload.live_task_signal_is_recent(
            _ops_live_payload.live_task_heartbeat_at(cast(dict[str, Any], fetch_tasks)),
            parse_iso=context.deps.parse_iso,
            now_utc=context.deps.now_utc,
        )
        or _ops_live_payload.live_task_artifact_recently_updated(
            context.paths.jobs_fetch_tasks,
            now_utc=context.deps.now_utc(),
        )
    )
    task_artifact_has_live_evidence = bool(
        not str(fetch_tasks.get("finishedAt") or "").strip()
        and (
            fetch_tasks.get("active")
            or fetch_task_progress.get("active")
            or str(fetch_tasks.get("runId") or "").strip()
            or str(fetch_tasks.get("startedAt") or "").strip()
            or bool(fetch_tasks.get("workItems"))
            or bool(fetch_tasks.get("recentEvents"))
        )
        and task_artifact_recent
    )
    fetch_live_source = (
        fetch_tasks if (task_artifact_matches_current and task_artifact_has_live_evidence) else {}
    )
    payload = ops_task_projection_mod.normalize_projected_live_payload(
        context,
        task_type="fetch",
        live_source=cast(dict[str, Any], fetch_live_source),
        report_payload=report_view,
        task_state_entry=fetch_state,
        snapshot=fetch_snapshot,
    )
    active = bool(payload.get("active"))
    if not active:
        terminal_projection = _terminal_task_projection(
            terminal_task_artifact=terminal_task_artifact,
            snapshot=fetch_snapshot,
            report_payload=report_view,
        )
        terminal_progress = as_json_object(terminal_projection.get("progress"))
        if terminal_progress:
            payload["taskProgress"] = terminal_progress
        terminal_status = str(terminal_projection.get("status") or "").strip().lower()
        if terminal_status:
            payload["status"] = terminal_status
        terminal_heartbeat_at = str(terminal_projection.get("heartbeatAt") or "").strip()
        if terminal_heartbeat_at:
            payload["heartbeatAt"] = terminal_heartbeat_at
    if not payload.get("workItems"):
        # A terminal run's own task artifact is not a live source, so its work
        # items are the only current detail once the report is gated out.
        terminal_work_items = (
            json_object_rows(terminal_task_artifact.get("workItems")) if report_superseded else []
        )
        payload["workItems"] = terminal_work_items or build_fetch_report_work_items(
            report_view,
            active=active,
            run_id=str(payload.get("runId") or current_run_id),
            started_at=str(payload.get("startedAt") or projected.get("startedAt") or ""),
            finished_at=str(payload.get("finishedAt") or ""),
        )
    if not payload.get("recentEvents"):
        payload["recentEvents"] = build_fetch_report_recent_events(
            report_view,
            run_id=str(payload.get("runId") or current_run_id),
            active=active,
        )
    if report_superseded:
        terminal_outputs = as_json_object(terminal_task_artifact.get("outputs"))
        if terminal_outputs:
            payload["outputs"] = {
                **as_json_object(payload.get("outputs")),
                **terminal_outputs,
            }
    payload_task_progress = as_json_object(payload.get("taskProgress"))
    payload_task_progress_is_meaningful = bool(
        payload_task_progress.get("active")
        or str(payload_task_progress.get("phaseKey") or "").strip()
        or str(payload_task_progress.get("phaseLabel") or "").strip()
        or any(
            _ops_live_payload.coerce_non_negative_int(value) > 0
            for value in as_json_object(payload_task_progress.get("counts")).values()
        )
    )
    merged_progress = normalize_live_task_progress(
        payload_task_progress
        if payload_task_progress_is_meaningful
        else (
            fetch_snapshot.task_progress
            if fetch_snapshot is not None
            else as_json_object(report_view.get("taskProgress"))
        )
    )
    snapshot_counts = _ops_live_payload.fetch_progress_counts(
        {"taskProgress": fetch_snapshot.task_progress} if fetch_snapshot is not None else {}
    )
    snapshot_counts_raw = (
        copy_json_object(as_json_object(fetch_snapshot.task_progress).get("counts"))
        if fetch_snapshot is not None
        else {}
    )
    task_counts = (
        _ops_live_payload.fetch_progress_counts(cast(dict[str, Any], fetch_tasks))
        if task_artifact_matches_current
        else {}
    )
    snapshot_summary_raw = (
        as_json_object(fetch_snapshot.summary) if fetch_snapshot is not None else {}
    )
    report_counts = _ops_live_payload.fetch_progress_counts(report_view)
    report_counts_raw = copy_json_object(
        as_json_object(report_view.get("taskProgress")).get("counts")
    )
    report_summary_raw = as_json_object(report_view.get("summary"))
    payload_summary_raw = as_json_object(payload.get("summary"))
    sources = _FetchCountSources(
        task_counts_raw=task_counts_raw,
        task_summary_raw=task_summary_raw,
        snapshot_counts_raw=snapshot_counts_raw,
        report_counts_raw=report_counts_raw,
        task_counts=task_counts,
        snapshot_counts=snapshot_counts,
        report_counts=report_counts,
        snapshot_summary_raw=snapshot_summary_raw,
        report_summary_raw=report_summary_raw,
        payload_summary_raw=payload_summary_raw,
    )
    source_count = _selected_fetch_source_count(
        sources,
        default=_ops_live_payload.coerce_non_negative_int(payload_summary_raw.get("sourceCount")),
        task_matches_current=task_artifact_matches_current,
        report_runtime=as_json_object(report_view.get("runtime")),
    )
    if active:
        merged_counts = _merged_active_detail_counts(
            merged_progress,
            sources=sources,
            source_count=source_count,
            task_matches_current=task_artifact_matches_current,
            task_has_live_evidence=task_artifact_has_live_evidence,
        )
    else:
        merged_counts = _merged_terminal_detail_counts(
            merged_progress,
            summary=payload_summary_raw,
            sources=sources,
            source_count=source_count,
        )
    _apply_fetch_projection_view(
        cast(dict[str, Any], merged_progress),
        merged_counts,
        payload_summary_raw,
        active=active,
    )
    payload["taskProgress"] = merged_progress
    payload["summary"] = payload_summary_raw
    return cast(dict[str, Any], normalize_live_task_payload(payload, task_type="fetch"))
