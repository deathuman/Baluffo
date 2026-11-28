"""Cross-run per-source cost ledger over the fetch-report history slots.

AI boundary owns: the read-only aggregate that ranks sources by wall-clock share and
cost per kept job, and the per-run dominance flag.
AI boundary implement in: this leaf only; it reads history slots through the
``fetch_report_history`` reader and never writes.
AI boundary search before contracts: the fetch-report history route, the history slot
writer, and the bridge route inventory.
AI boundary verify: the focused cost-ledger tests plus the changed-mode pre-commit gate.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from src.bridge.fetch_report_history import read_fetch_report_history_slots
from src.shared.coerce import as_dict as _as_dict
from src.shared.coerce import as_list as _as_list
from src.shared.coerce import as_text as _clean_text
from src.shared.utils import int_or_default as _safe_int

DEFAULT_LEDGER_RUNS = 12
# The history writer retains 48 slots; a ledger never needs to read past them.
MAX_LEDGER_RUNS = 48
MAX_LEDGER_SOURCES = 200
DOMINANCE_SHARE_THRESHOLD = 0.5


def _source_rows(report: dict[str, Any]) -> list[dict[str, Any]]:
    return [row for row in _as_list(report.get("sources")) if isinstance(row, dict)]


def _run_wall_clock_ms(report: dict[str, Any], rows: list[dict[str, Any]]) -> int:
    """The run's own wall clock: explicit fields first, source durations as fallback.

    Reports written by different pipeline versions disagree on where the run
    duration lives, so read the three shapes the writers use before falling back
    to the sum of source durations.
    """
    for value in (
        report.get("durationMs"),
        _as_dict(report.get("summary")).get("durationMs"),
        _as_dict(report.get("runtime")).get("totalDurationMs"),
    ):
        duration_ms = _safe_int(value, 0)
        if duration_ms > 0:
            return duration_ms
    return sum(max(0, _safe_int(row.get("durationMs"), 0)) for row in rows)


def _share(duration_ms: int, run_wall_ms: int) -> float:
    """A source's fraction of one run's wall clock, clamped to 0..1."""
    if run_wall_ms <= 0:
        return 0.0
    return min(1.0, max(0.0, duration_ms / run_wall_ms))


def build_fetch_report_cost_ledger(
    *,
    data_dir: Path,
    max_runs: int = DEFAULT_LEDGER_RUNS,
    dominance_threshold: float = DOMINANCE_SHARE_THRESHOLD,
) -> dict[str, Any]:
    """Aggregate the newest history window into one row per source.

    Each row carries its total wall-clock time, its share of the window's run wall
    clock, its cost per kept job, and how many runs it dominated. A run is
    dominated when one source's share reaches ``dominance_threshold`` and the run
    has more than one source: a single-source run is not dominated by anything.
    Read-only; unreadable slots are skipped by the corpus reader.
    """
    bounded_runs = max(1, min(MAX_LEDGER_RUNS, int(max_runs or DEFAULT_LEDGER_RUNS)))
    threshold = min(1.0, max(0.0, float(dominance_threshold)))
    slots = read_fetch_report_history_slots(data_dir=Path(data_dir), max_slots=bounded_runs)

    totals: dict[str, dict[str, float | int]] = {}
    run_ids: list[str] = []
    total_wall_ms = 0
    for slot_name, report in slots:
        rows = _source_rows(report)
        run_wall_ms = _run_wall_clock_ms(report, rows)
        total_wall_ms += run_wall_ms
        run_ids.append(_clean_text(report.get("runId"))[:120] or slot_name)
        multi_source_run = len(rows) > 1
        for row in rows:
            name = _clean_text(row.get("name"))[:200]
            if not name:
                continue
            duration_ms = max(0, _safe_int(row.get("durationMs"), 0))
            kept_count = max(0, _safe_int(row.get("keptCount"), 0))
            entry = totals.setdefault(
                name,
                {"runs": 0, "durationMs": 0, "keptCount": 0, "dominantRuns": 0, "worstShare": 0.0},
            )
            entry["runs"] = int(entry["runs"]) + 1
            entry["durationMs"] = int(entry["durationMs"]) + duration_ms
            entry["keptCount"] = int(entry["keptCount"]) + kept_count
            share = _share(duration_ms, run_wall_ms)
            entry["worstShare"] = max(float(entry["worstShare"]), share)
            if multi_source_run and share >= threshold:
                entry["dominantRuns"] = int(entry["dominantRuns"]) + 1

    ranked = sorted(totals.items(), key=lambda item: (-int(item[1]["durationMs"]), item[0].lower()))
    sources: list[dict[str, Any]] = []
    for name, entry in ranked[:MAX_LEDGER_SOURCES]:
        duration_ms = int(entry["durationMs"])
        kept_count = int(entry["keptCount"])
        sources.append(
            {
                "name": name,
                "runs": int(entry["runs"]),
                "totalDurationMs": duration_ms,
                "wallClockShare": round(duration_ms / total_wall_ms, 4) if total_wall_ms else 0.0,
                "keptCount": kept_count,
                "msPerKeptJob": round(duration_ms / kept_count, 1) if kept_count else None,
                "dominantRuns": int(entry["dominantRuns"]),
                "worstRunShare": round(float(entry["worstShare"]), 4),
            }
        )
    return {
        "ok": True,
        "window": {
            "runs": len(slots),
            "maxRuns": bounded_runs,
            "latestRunId": run_ids[0] if run_ids else "",
            "oldestRunId": run_ids[-1] if run_ids else "",
            "totalWallClockMs": total_wall_ms,
        },
        "dominanceThreshold": threshold,
        "sourceCount": len(totals),
        "sourcesTruncated": len(totals) > MAX_LEDGER_SOURCES,
        "sources": sources,
    }
