"""Compact per-run source timing records and the cross-run source cost ledger.

AI boundary owns: the small per-run source record written when a terminal fetch
report lands, and the aggregation `/ops/fetcher-metrics` exposes as
``sourceCostLedger``.
AI boundary implement in: this leaf only; the terminal write seam is
``pipeline_io._backup_fetch_report_before_overwrite``.
AI boundary search before contracts: the fetch-report history slots, the fetcher
metrics payload, and the `/ops/fetcher-metrics` route tests.
AI boundary verify: the focused fetch-source-ledger tests plus the changed-mode
pre-commit gate.

The record exists so the cross-run view never re-parses full history slots: one
entry holds the run's own wall clock, its source count and total source time, and
the ten slowest source rows. Retention matches the history slots (48 runs).
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

from src.report_history_slots import HISTORY_KEEP
from src.shared.coerce import as_dict as _as_dict
from src.shared.coerce import as_list as _as_list
from src.shared.coerce import as_text as _clean_text
from src.shared.json_io import read_json
from src.shared.utils import int_or_default as _safe_int
from src.shared.utils import parse_iso

SOURCE_LEDGER_FILE_NAME = "fetch-source-timings.json"
SOURCE_LEDGER_KEEP = HISTORY_KEEP
SOURCE_LEDGER_TOP_SOURCES = 10
# The newest runs whose cost is compared against the rest of the window. Three
# is enough to ride out one odd run and small enough that the baseline keeps
# most of the window; one baseline run is always kept out of the recent slice.
SOURCE_LEDGER_RECENT_RUNS = 3


def wall_clock_duration_ms(report: dict[str, Any]) -> int:
    """Run elapsed time from the report's own timestamps.

    ``runtime.timingSummary.totalDurationMs`` is the sum of per-source durations
    (documented at 81 h for a 7.97 h run), so it is never used as the run clock.
    """
    started = parse_iso(report.get("startedAt"))
    finished = parse_iso(report.get("finishedAt"))
    if started is None or finished is None:
        return 0
    return max(0, int((finished - started).total_seconds() * 1000))


def build_source_record(report: dict[str, Any]) -> dict[str, Any] | None:
    """The compact per-run record, or None when the report is not terminal."""
    if not _clean_text(report.get("finishedAt")):
        return None
    rows: list[dict[str, Any]] = []
    for row in _as_list(report.get("sources")):
        if not isinstance(row, dict):
            continue
        name = _clean_text(row.get("name"))[:200]
        if not name:
            continue
        # The final report row is the run row; the state-enriched variant of the
        # same row carries the stage timings under `lastStageTimingsMs`.
        stage_timings = _as_dict(row.get("stageTimingsMs")) or _as_dict(
            row.get("lastStageTimingsMs")
        )
        rows.append(
            {
                "name": name,
                "durationMs": max(0, _safe_int(row.get("durationMs"), 0)),
                "keptCount": max(0, _safe_int(row.get("keptCount"), 0)),
                "detailFetchMs": max(0, _safe_int(stage_timings.get("detailFetch"), 0)),
            }
        )
    rows.sort(key=lambda row: (-row["durationMs"], row["name"].lower()))
    return {
        "runId": _clean_text(report.get("runId"))[:120],
        "finishedAt": _clean_text(report.get("finishedAt"))[:64],
        "wallClockDurationMs": wall_clock_duration_ms(report),
        "sourceCount": len(rows),
        "sourceDurationMs": sum(row["durationMs"] for row in rows),
        "sources": rows[:SOURCE_LEDGER_TOP_SOURCES],
    }


def load_source_records(data_dir: Path) -> list[dict[str, Any]]:
    raw = read_json(Path(data_dir) / SOURCE_LEDGER_FILE_NAME, [])
    return [row for row in _as_list(raw) if isinstance(row, dict)]


def _write_source_records(data_dir: Path, records: list[dict[str, Any]]) -> None:
    path = Path(data_dir) / SOURCE_LEDGER_FILE_NAME
    tmp = path.with_name(f"{path.name}.tmp")
    tmp.write_text(json.dumps(records, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, path)


def _merge_records(
    existing: list[dict[str, Any]], incoming: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    by_key: dict[str, dict[str, Any]] = {}
    for record in [*existing, *incoming]:
        key = _clean_text(record.get("runId")) or _clean_text(record.get("finishedAt"))
        if key:
            by_key[key] = record
    ordered = sorted(by_key.values(), key=lambda row: _clean_text(row.get("finishedAt")))
    return ordered[-SOURCE_LEDGER_KEEP:]


def upsert_source_record(data_dir: Path, report: dict[str, Any]) -> None:
    """Record one terminal run's source timings; best-effort, silent on IO failure."""
    record = build_source_record(report)
    if record is None:
        return
    try:
        _write_source_records(
            Path(data_dir), _merge_records(load_source_records(data_dir), [record])
        )
    except OSError:
        pass


def backfill_source_records(data_dir: Path) -> int:
    """Rebuild records from the existing history slots; returns how many it recorded.

    The one-time path for data written before the record existed: it reuses the
    history corpus reader so slot naming, caps and corrupt-slot skipping stay in
    one place.
    """
    from src.bridge.fetch_report_history import read_fetch_report_history_slots

    root = Path(data_dir)
    slots = read_fetch_report_history_slots(data_dir=root, max_slots=SOURCE_LEDGER_KEEP)
    records = [record for _, report in slots if (record := build_source_record(report)) is not None]
    if not records:
        return 0
    try:
        _write_source_records(root, _merge_records(load_source_records(root), records))
    except OSError:
        return 0
    return len(records)


def build_source_cost_ledger(records: list[dict[str, Any]], *, window_runs: int) -> dict[str, Any]:
    """Rank sources across the newest ``window_runs`` records by wall-clock cost.

    Each row carries its share of the window's source time, its share of the
    window's run wall clock (which can exceed 1 when sources run concurrently),
    cost per kept job, its detail-fetch share of its own duration, and how many
    runs it was hot in: one of the run's three slowest sources and at least twice
    an equal share of its source time.

    The newest ``SOURCE_LEDGER_RECENT_RUNS`` runs are also compared against the
    rest of the window as a per-appearance average (``deltaPct``): each side
    averages only the runs where the source made the top ten, because absence
    from the record is not zero cost. A source missing from either segment gets
    no delta — absence from the recent runs can mean it left the top ten, which
    is not a saving.
    """
    clean = [record for record in records if isinstance(record, dict)]
    clean.sort(key=lambda record: _clean_text(record.get("finishedAt")))
    window = clean[-max(1, int(window_runs)) :]
    recent_count = min(SOURCE_LEDGER_RECENT_RUNS, max(0, len(window) - 1))
    baseline_count = len(window) - recent_count
    total_wall_ms = sum(
        max(0, _safe_int(record.get("wallClockDurationMs"), 0)) for record in window
    )
    total_source_ms = sum(max(0, _safe_int(record.get("sourceDurationMs"), 0)) for record in window)

    totals: dict[str, dict[str, int | float]] = {}
    for run_index, record in enumerate(window):
        is_recent = run_index >= baseline_count
        rows = [row for row in _as_list(record.get("sources")) if isinstance(row, dict)]
        run_source_ms = max(0, _safe_int(record.get("sourceDurationMs"), 0))
        run_source_count = max(0, _safe_int(record.get("sourceCount"), 0))
        # Never below 25%: on thousands of sources a 2/n share is meaningless.
        hot_share = max(0.25, 2.0 / run_source_count) if run_source_count > 1 else 1.0
        for rank, row in enumerate(rows[:SOURCE_LEDGER_TOP_SOURCES]):
            name = _clean_text(row.get("name"))[:200]
            if not name:
                continue
            duration_ms = max(0, _safe_int(row.get("durationMs"), 0))
            entry = totals.setdefault(
                name,
                {
                    "runs": 0,
                    "durationMs": 0,
                    "keptCount": 0,
                    "detailFetchMs": 0,
                    "hotRuns": 0,
                    "worstRunSourceShare": 0.0,
                    "recentAppearances": 0,
                    "recentDurationMs": 0,
                    "baselineAppearances": 0,
                    "baselineDurationMs": 0,
                },
            )
            entry["runs"] = int(entry["runs"]) + 1
            if is_recent:
                entry["recentAppearances"] = int(entry["recentAppearances"]) + 1
                entry["recentDurationMs"] = int(entry["recentDurationMs"]) + duration_ms
            else:
                entry["baselineAppearances"] = int(entry["baselineAppearances"]) + 1
                entry["baselineDurationMs"] = int(entry["baselineDurationMs"]) + duration_ms
            entry["durationMs"] = int(entry["durationMs"]) + duration_ms
            entry["keptCount"] = int(entry["keptCount"]) + max(
                0, _safe_int(row.get("keptCount"), 0)
            )
            entry["detailFetchMs"] = int(entry["detailFetchMs"]) + max(
                0, _safe_int(row.get("detailFetchMs"), 0)
            )
            run_share = duration_ms / run_source_ms if run_source_ms else 0.0
            entry["worstRunSourceShare"] = max(float(entry["worstRunSourceShare"]), run_share)
            if run_source_count > 1 and rank < 3 and run_share >= hot_share:
                entry["hotRuns"] = int(entry["hotRuns"]) + 1

    ranked = sorted(totals.items(), key=lambda item: (-int(item[1]["durationMs"]), item[0].lower()))
    sources: list[dict[str, Any]] = []
    for name, entry in ranked:
        duration_ms = int(entry["durationMs"])
        kept_count = int(entry["keptCount"])
        detail_ms = int(entry["detailFetchMs"])
        recent_appearances = int(entry["recentAppearances"])
        recent_ms = int(entry["recentDurationMs"])
        baseline_appearances = int(entry["baselineAppearances"])
        baseline_ms = int(entry["baselineDurationMs"])
        baseline_avg_ms = baseline_ms / baseline_appearances if baseline_appearances else 0.0
        recent_avg_ms = recent_ms / recent_appearances if recent_appearances else 0.0
        delta_pct = (
            round((recent_avg_ms / baseline_avg_ms - 1) * 100, 1)
            if recent_appearances and baseline_avg_ms > 0
            else None
        )
        sources.append(
            {
                "name": name,
                "runs": int(entry["runs"]),
                "totalDurationMs": duration_ms,
                "wallClockShare": round(duration_ms / total_wall_ms, 4) if total_wall_ms else 0.0,
                "shareOfSourceTime": round(duration_ms / total_source_ms, 4)
                if total_source_ms
                else 0.0,
                "keptCount": kept_count,
                "msPerKeptJob": round(duration_ms / kept_count, 1) if kept_count else None,
                "hotRuns": int(entry["hotRuns"]),
                "worstRunSourceShare": round(float(entry["worstRunSourceShare"]), 4),
                "detailFetchMs": detail_ms,
                # Clamped: a stage timer can over-report against the row duration.
                "detailFetchShare": round(min(1.0, detail_ms / duration_ms), 4)
                if duration_ms
                else 0.0,
                "recentMs": recent_ms,
                "baselineMs": baseline_ms,
                "recentAppearances": recent_appearances,
                "baselineAppearances": baseline_appearances,
                "deltaPct": delta_pct,
            }
        )
    return {
        "window": {
            "runs": len(window),
            "runsAvailable": len(clean),
            "latestRunId": _clean_text(window[-1].get("runId")) if window else "",
            "oldestRunId": _clean_text(window[0].get("runId")) if window else "",
            "totalWallClockMs": total_wall_ms,
            "totalSourceDurationMs": total_source_ms,
            "recentRuns": recent_count,
            "baselineRuns": baseline_count,
        },
        "sources": sources,
    }
