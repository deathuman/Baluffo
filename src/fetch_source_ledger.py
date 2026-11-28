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
# A run is "dominated" by a source when it is one of the run's three slowest and
# takes at least this share of the run's source time. The 2/sourceCount term keeps
# the flag meaningful on small runs (2 sources => 90%, not 50%), and the ceiling
# keeps a two-source run flaggable without demanding a perfect 100%.
_HOT_SHARE_FLOOR = 0.25
_HOT_SHARE_CEILING = 0.9
_HOT_TOP_N = 3


def _wall_clock_ms(report: dict[str, Any]) -> int:
    """Run elapsed time from the report's own timestamps.

    ``runtime.timingSummary.totalDurationMs`` is the sum of per-source durations
    (documented at 81 h for a 7.97 h run), so it is never used as the run clock.
    """
    started = parse_iso(report.get("startedAt"))
    finished = parse_iso(report.get("finishedAt"))
    if started is None or finished is None:
        timing = _as_dict(_as_dict(report.get("runtime")).get("timingSummary"))
        return max(0, _safe_int(timing.get("wallClockDurationMs"), 0))
    return max(0, int((finished - started).total_seconds() * 1000))


def build_source_record(report: dict[str, Any]) -> dict[str, Any] | None:
    """The compact per-run record, or None when the report is not terminal."""
    if not isinstance(report, dict) or not _clean_text(report.get("finishedAt")):
        return None
    rows: list[dict[str, Any]] = []
    for row in _as_list(report.get("sources")):
        if not isinstance(row, dict):
            continue
        name = _clean_text(row.get("name"))[:200]
        if not name:
            continue
        rows.append(
            {
                "name": name,
                "adapter": _clean_text(row.get("adapter"))[:64],
                "status": _clean_text(row.get("status"))[:32],
                "durationMs": max(0, _safe_int(row.get("durationMs"), 0)),
                "keptCount": max(0, _safe_int(row.get("keptCount"), 0)),
                "detailFetchMs": max(
                    0, _safe_int(_as_dict(row.get("stageTimingsMs")).get("detailFetch"), 0)
                ),
            }
        )
    rows.sort(key=lambda row: (-row["durationMs"], row["name"].lower()))
    return {
        "runId": _clean_text(report.get("runId"))[:120],
        "finishedAt": _clean_text(report.get("finishedAt"))[:64],
        "wallClockDurationMs": _wall_clock_ms(report),
        "sourceCount": len(rows),
        "sourceDurationMs": sum(row["durationMs"] for row in rows),
        "sources": rows[:SOURCE_LEDGER_TOP_SOURCES],
    }


def _record_key(record: dict[str, Any]) -> str:
    return _clean_text(record.get("runId")) or _clean_text(record.get("finishedAt"))


def load_source_records(data_dir: Path) -> list[dict[str, Any]]:
    path = Path(data_dir) / SOURCE_LEDGER_FILE_NAME
    raw = read_json(path, [])
    return [row for row in raw if isinstance(row, dict)] if isinstance(raw, list) else []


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
        key = _record_key(record)
        if key:
            by_key[key] = record
    ordered = sorted(by_key.values(), key=lambda row: _clean_text(row.get("finishedAt")))
    return ordered[-SOURCE_LEDGER_KEEP:]


def upsert_source_record(data_dir: Path, report: dict[str, Any]) -> bool:
    """Record one terminal run's source timings; best-effort, never raises on IO."""
    record = build_source_record(report)
    if record is None:
        return False
    try:
        records = _merge_records(load_source_records(data_dir), [record])
        _write_source_records(data_dir, records)
    except OSError:
        return False
    return True


def backfill_source_records(data_dir: Path) -> int:
    """Rebuild records from the existing history slots; returns the slot count read.

    The one-time path for data written before the record existed: it reuses the
    history corpus reader so slot naming, caps and corrupt-slot skipping stay in
    one place.
    """
    from src.bridge.fetch_report_history import read_fetch_report_history_slots

    slots = read_fetch_report_history_slots(data_dir=Path(data_dir), max_slots=SOURCE_LEDGER_KEEP)
    records = [record for _, report in slots if (record := build_source_record(report)) is not None]
    if not records:
        return 0
    try:
        _write_source_records(
            Path(data_dir), _merge_records(load_source_records(data_dir), records)
        )
    except OSError:
        return 0
    return len(records)


def _hot_share_threshold(source_count: int) -> float:
    if source_count <= 1:
        return 1.0
    return max(_HOT_SHARE_FLOOR, min(2.0 / source_count, _HOT_SHARE_CEILING))


def build_source_cost_ledger(records: list[dict[str, Any]], *, window_runs: int) -> dict[str, Any]:
    """Rank sources across the newest ``window_runs`` records by wall-clock cost.

    Each row carries its share of the window's source time, its share of the
    window's run wall clock (which can exceed 1 when sources run concurrently),
    cost per kept job, and how many runs it dominated under
    ``_hot_share_threshold``.
    """
    clean = [record for record in records if isinstance(record, dict)]
    clean.sort(key=lambda record: _clean_text(record.get("finishedAt")))
    limit = max(1, int(window_runs or 1))
    window = clean[-limit:]
    total_wall_ms = sum(
        max(0, _safe_int(record.get("wallClockDurationMs"), 0)) for record in window
    )
    total_source_ms = sum(max(0, _safe_int(record.get("sourceDurationMs"), 0)) for record in window)

    totals: dict[str, dict[str, int | float]] = {}
    for record in window:
        rows = [row for row in _as_list(record.get("sources")) if isinstance(row, dict)]
        run_source_ms = max(0, _safe_int(record.get("sourceDurationMs"), 0))
        run_source_count = max(0, _safe_int(record.get("sourceCount"), len(rows)))
        hot_threshold = _hot_share_threshold(run_source_count)
        for index, row in enumerate(rows[:SOURCE_LEDGER_TOP_SOURCES]):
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
                },
            )
            entry["runs"] = int(entry["runs"]) + 1
            entry["durationMs"] = int(entry["durationMs"]) + duration_ms
            entry["keptCount"] = int(entry["keptCount"]) + max(
                0, _safe_int(row.get("keptCount"), 0)
            )
            entry["detailFetchMs"] = int(entry["detailFetchMs"]) + max(
                0, _safe_int(row.get("detailFetchMs"), 0)
            )
            run_share = duration_ms / run_source_ms if run_source_ms else 0.0
            entry["worstRunSourceShare"] = max(float(entry["worstRunSourceShare"]), run_share)
            if run_source_count > 1 and index < _HOT_TOP_N and run_share >= hot_threshold:
                entry["hotRuns"] = int(entry["hotRuns"]) + 1

    ranked = sorted(totals.items(), key=lambda item: (-int(item[1]["durationMs"]), item[0].lower()))
    sources: list[dict[str, Any]] = []
    for name, entry in ranked:
        duration_ms = int(entry["durationMs"])
        kept_count = int(entry["keptCount"])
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
                "detailFetchMs": int(entry["detailFetchMs"]),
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
        },
        "hotRule": (
            "hot when a source is one of the run's three slowest and takes at least "
            f"max({int(_HOT_SHARE_FLOOR * 100)}%, 2/sourceCount) of the run's source time"
        ),
        "sources": sources,
    }
