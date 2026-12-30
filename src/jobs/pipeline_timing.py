from __future__ import annotations

import time
from typing import Any, cast

from src.shared.json_shapes import as_json_object, json_object_rows


def process_cpu_seconds() -> float | None:
    """Process CPU seconds, or None when the platform cannot report them."""
    try:
        import psutil
    except ImportError:
        return None
    try:
        times = psutil.Process().cpu_times()
    except Exception:
        return None
    return max(0.0, float(times.user) + float(times.system))


class PipelinePhaseClock:
    """Wall and CPU time per child phase, published into the report runtime payload.

    The report carries per-source stage timings but nothing about the phases around
    them, so the gap between wall clock and summed source time (setup, source
    execution, merge, finalize, writes) had no owner. Each phase costs one
    perf_counter plus one optional psutil call.
    """

    def __init__(self, started_mono: float, started_cpu: float | None) -> None:
        self._at = started_mono
        self._cpu = started_cpu
        self.rows: list[dict[str, object]] = []

    def close(self, phase: str) -> None:
        now = time.perf_counter()
        cpu = process_cpu_seconds()
        row: dict[str, object] = {
            "phase": str(phase),
            "durationMs": max(0, int((now - self._at) * 1000)),
        }
        if self._cpu is not None and cpu is not None:
            row["cpuSeconds"] = round(max(0.0, cpu - self._cpu), 3)
        self.rows.append(row)
        self._at = now
        self._cpu = cpu

    def publish(self, runtime_payload: dict[str, Any]) -> None:
        runtime_payload["phaseTimings"] = [dict(row) for row in self.rows]


def _first_dict(value: Any) -> dict[str, Any]:
    for item in json_object_rows(value):
        return cast(dict[str, Any], item)
    return {}


def _detail_stats(detail: dict[str, Any]) -> dict[str, Any]:
    return cast(dict[str, Any], as_json_object(detail.get("stats")))


def _detail_stat_int(detail: dict[str, Any], key: str) -> int:
    return max(0, int(_detail_stats(detail).get(key) or 0))


def percentile_ms(values: list[int], percentile: float) -> int:
    if not values:
        return 0
    ordered = sorted(max(0, int(value or 0)) for value in values)
    if len(ordered) == 1:
        return int(ordered[0])
    index = int(round((len(ordered) - 1) * max(0.0, min(1.0, float(percentile)))))
    return int(ordered[index])


_ADAPTER_FIELDS = "sourceCount durationMs fetchedCount keptCount errorCount zeroKeptCount".split()
_LISTING_TIMEOUT_REASONS = frozenset(
    {"listing_budget_exhausted", "listing_timeout", "listing_timeout_after_browser_fallback"}
)


def _raw_int(value: Any) -> int:
    return int(value or 0)


def _row_int(row: dict[str, Any], key: str) -> int:
    return max(0, _raw_int(row.get(key)))


def _detail_row_value(row: dict[str, Any], key: str) -> int:
    return _raw_int(_detail_stats(_first_dict(row.get("details"))).get(key))


def _detail_fetch_ms(row: dict[str, Any]) -> int:
    return _raw_int(as_json_object(row.get("stageTimingsMs")).get("detailFetch"))


def _source_row(row: dict[str, Any], clean_fn, *, detail_ms: int | None = None) -> dict[str, Any]:
    return {
        "name": clean_fn(row.get("name")),
        "adapter": clean_fn(row.get("adapter")),
        "durationMs": _row_int(row, "durationMs"),
        **({"detailFetchMs": detail_ms} if detail_ms is not None else {}),
        "keptCount": _row_int(row, "keptCount"),
    }


def _adapter_timing_row(
    item: dict[str, int | str], rows: list[dict[str, Any]], clean_text_fn, percentile_ms_fn
) -> dict[str, Any]:
    adapter = str(item.get("adapter") or "custom")
    return {
        "adapter": adapter,
        "sourceCount": _raw_int(item.get("sourceCount")),
        "durationMs": _raw_int(item.get("durationMs")),
        "medianDurationMs": percentile_ms_fn(
            [
                _row_int(row, "durationMs")
                for row in rows
                if (clean_text_fn(row.get("adapter")) or "custom") == adapter
            ],
            0.5,
        ),
        "fetchedCount": _raw_int(item.get("fetchedCount")),
        "keptCount": _raw_int(item.get("keptCount")),
        "errorCount": _raw_int(item.get("errorCount")),
        "zeroKeptCount": _raw_int(item.get("zeroKeptCount")),
    }


def _static_detail_timing_summary(details: list[dict[str, Any]]) -> dict[str, int]:
    waits, batches, fallbacks = (
        sum(_detail_stat_int(detail, key) for detail in details)
        for key in ("domain_gate_wait_ms", "detail_batch_count", "listing_browser_fallbacks")
    )
    adaptive_stops = sum(
        1
        for detail in details
        if _detail_stat_int(detail, "detail_pages_skipped_by_adaptive_stop") > 0
    )
    timeout_stops = sum(
        1
        for detail in details
        if str(_detail_stats(detail).get("listing_terminal_reason") or "").strip()
        in _LISTING_TIMEOUT_REASONS
    )
    return {
        "staticDomainGateWaitMs": int(waits),
        "staticDetailBatchCount": int(batches),
        "staticAdaptiveStops": int(adaptive_stops),
        "staticListingTimeoutStops": int(timeout_stops),
        # The detail key keeps its old name; the number it carries is attempts taken.
        "staticListingBrowserFallbackAttempts": int(fallbacks),
    }


def build_runtime_timing_summary(
    source_reports: list[dict[str, Any]],
    *,
    wall_clock_duration_ms: int = 0,
    clean_text_fn,
    norm_text_fn,
    percentile_ms_fn,
) -> dict[str, Any]:
    rows = json_object_rows(source_reports)
    durations = [_row_int(row, "durationMs") for row in rows]
    stage_keys = [
        "fetchAndParse",
        "listingFetch",
        # ponytail: pre-extraction listing work (playwright-fallback passes + the
        # zero-kept guard re-read). Additive key; see static_listing_runner
        # _prepare_listing_htmls.
        "listingPrepare",
        "parseCsv",
        "candidateExtraction",
        "detailFetch",
        "redirectResolve",
        "canonicalization",
    ]
    stage_totals: dict[str, int] = {key: 0 for key in stage_keys}
    for row in rows:
        stage_timings = as_json_object(row.get("stageTimingsMs"))
        for key in stage_keys:
            stage_totals[key] += _row_int(stage_timings, key)
    adapter_totals: dict[str, dict[str, int | str]] = {}
    for row in rows:
        adapter_name = clean_text_fn(row.get("adapter")) or "custom"
        adapter_row = adapter_totals.setdefault(
            adapter_name, {"adapter": adapter_name, **{key: 0 for key in _ADAPTER_FIELDS}}
        )
        kept_count = _row_int(row, "keptCount")
        increments = {
            "sourceCount": 1,
            "durationMs": _row_int(row, "durationMs"),
            "fetchedCount": _row_int(row, "fetchedCount"),
            "keptCount": kept_count,
            "errorCount": int(norm_text_fn(row.get("status")) == "error"),
            "zeroKeptCount": int(kept_count <= 0),
        }
        for key, increment in increments.items():
            adapter_row[key] = _raw_int(adapter_row.get(key)) + increment

    adapter_timings = [
        _adapter_timing_row(item, rows, clean_text_fn, percentile_ms_fn)
        for item in adapter_totals.values()
    ]
    adapter_timings.sort(key=lambda item: int(item.get("durationMs") or 0), reverse=True)
    slowest_sources = [
        {
            **_source_row(row, clean_text_fn),
            "detailPagesVisited": _detail_row_value(row, "detail_pages_visited"),
            "detailYieldPct": _detail_row_value(row, "detail_yield_percent"),
        }
        for row in sorted(rows, key=lambda item: _raw_int(item.get("durationMs")), reverse=True)[
            :10
        ]
    ]
    stage_top = [
        {"stage": key, "durationMs": int(value)}
        for key, value in sorted(stage_totals.items(), key=lambda item: int(item[1]), reverse=True)
        if int(value) > 0
    ][:5]
    high_cost_low_yield = [
        _source_row(row, clean_text_fn)
        for row in sorted(
            [
                row
                for row in rows
                if _row_int(row, "durationMs") >= 20_000 and _row_int(row, "keptCount") <= 1
            ],
            key=lambda item: _raw_int(item.get("durationMs")),
            reverse=True,
        )[:5]
    ]
    detail_heavy_sources = [
        _source_row(row, clean_text_fn, detail_ms=max(0, _detail_fetch_ms(row)))
        for row in sorted(
            [row for row in rows if max(0, _detail_fetch_ms(row)) > 0],
            key=_detail_fetch_ms,
            reverse=True,
        )[:10]
    ]
    static_detail_rows = [
        first_detail
        for row in rows
        if (clean_text_fn(row.get("adapter")) or "custom") == "static"
        for first_detail in [_first_dict(row.get("details"))]
        if first_detail
    ]
    return {
        "totalDurationMs": int(sum(durations)),
        "wallClockDurationMs": max(0, int(wall_clock_duration_ms or 0)),
        "medianSourceDurationMs": percentile_ms_fn(durations, 0.5),
        "p95SourceDurationMs": percentile_ms_fn(durations, 0.95),
        "stageTotalsMs": stage_totals,
        "stageTop": stage_top,
        "adapterTimings": adapter_timings,
        "slowestAdapters": adapter_timings[:5],
        "highCostLowYieldSources": high_cost_low_yield,
        "detailHeavySources": detail_heavy_sources,
        "slowestSources": slowest_sources,
        **_static_detail_timing_summary(static_detail_rows),
    }
