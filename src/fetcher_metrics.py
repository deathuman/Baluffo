#!/usr/bin/env python3
"""Compute fetcher performance metrics from report/history artifacts."""

from __future__ import annotations

import argparse
import json
import re
from datetime import UTC, datetime
from pathlib import Path
from statistics import median
from typing import Any
from urllib.parse import urlparse

from src.fetch_source_ledger import build_source_cost_ledger
from src.jobs.common.contracts_fetch_report import count_source_statuses
from src.jobs.common.contracts_provider_coverage import normalize_provider_coverage_payload
from src.jobs.common.contracts_provider_static_overlap import (
    normalize_provider_static_overlap_payload,
)
from src.jobs.common.contracts_redundant_static_proposals import (
    normalize_redundant_static_proposals_payload,
)
from src.jobs.common.contracts_source_health import normalize_source_health_payload
from src.jobs.common.contracts_static_suppression_policy import (
    normalize_static_suppression_policy_payload,
)
from src.shared.failure_class import resolve_failure_class
from src.shared.fetch_report_progress import (
    resolve_final_output_count,
    resolve_raw_kept_count,
    resolve_seeded_canonical_count,
)
from src.shared.json_io import read_json
from src.shared.json_shapes import as_json_list, as_json_object, copy_json_object, json_object_rows
from src.shared.utils import parse_iso


def sanitize_source_label(value: Any, *, max_len: int = 64) -> str:
    text = str(value or "")
    lower = text.lower()
    if lower.startswith("static_source::static:listing_url:"):
        raw_url = text.split("static_source::static:listing_url:", 1)[1].strip()
        parsed = urlparse(raw_url)
        host = (parsed.netloc or "").strip().lower()
        path = (parsed.path or "").strip()
        if host:
            text = f"static:{host}{path}"
        else:
            text = "static-source"
    elif lower.startswith("static_source::auto:"):
        text = "static-source"
    elif lower.startswith("static_source::"):
        text = text.split("static_source::", 1)[1].strip() or "static-source"
    clean = "".join(ch for ch in text if ch.isprintable())
    clean = " ".join(clean.split())
    if not clean:
        return "unknown-source"
    if len(clean) > max_len:
        return f"{clean[: max_len - 3].rstrip()}..."
    return clean


def _as_int(value: Any) -> int:
    try:
        return int(value or 0)
    except (TypeError, ValueError, OverflowError):
        return 0


def summarize_source_rows(rows: list[dict[str, Any]]) -> dict[str, Any]:
    total = max(1, len(rows))
    status_counts = count_source_statuses(rows)
    durations: list[tuple[str, int, int]] = []
    for row in rows:
        durations.append(
            (
                sanitize_source_label(row.get("name")),
                max(0, _as_int(row.get("durationMs"))),
                max(0, _as_int(row.get("keptCount"))),
            )
        )
    durations.sort(key=lambda item: item[1], reverse=True)
    return {
        **status_counts,
        "sourceFailureRate": round(status_counts["failedSources"] / total, 4),
        # keptCount travels with the duration: a slow source that still kept jobs
        # reads differently from one that was cut before it produced anything.
        "slowestSources": [
            {"name": name, "durationMs": ms, "keptCount": kept}
            for name, ms, kept in durations[:5]
            if name
        ],
    }


# Mirrors the Admin panel's classifyFetcherFailureBucket: the bucket order is the
# order the panel renders, and the classifier reads "adapter error" as one string.
_FAILURE_BUCKET_ORDER = (
    "extract_zero",
    "blocked_or_challenge",
    "timeout",
    "provider_rate_limited",
    "provider_not_found_or_bad_config",
    "uncategorized",
)
_PROVIDER_ADAPTERS = frozenset(
    {
        "ashby",
        "personio",
        "greenhouse",
        "lever",
        "smartrecruiters",
        "workable",
        "recruitee",
        "pinpoint",
        "breezy",
        "jazzhr",
        "teamtailor",
    }
)


def _normalize_status_token(value: Any) -> str:
    token = str(value or "").strip().lower()
    if not token:
        return ""
    if token in {"n/a", "na", "unknown", "not_run", "not run yet"}:
        return "not_run"
    if token in {"success", "healthy"}:
        return "ok"
    if token in {"failed", "failure"}:
        return "error"
    return token


def _coerce_detail_row(detail: Any) -> dict[str, Any] | None:
    if isinstance(detail, dict):
        return detail
    if not isinstance(detail, str):
        return None
    raw = detail.strip()
    if not raw.startswith("{") or not raw.endswith("}"):
        return None
    candidates = [raw]
    py_like = re.sub(r"\bNone\b", "null", raw)
    py_like = re.sub(r"\bTrue\b", "true", py_like)
    py_like = re.sub(r"\bFalse\b", "false", py_like)
    if py_like != raw:
        candidates.append(py_like)
    if '"' not in raw:
        candidates.append(py_like.replace("'", '"'))
    for attempt in candidates:
        try:
            parsed = json.loads(attempt)
        except (TypeError, ValueError):
            continue
        if isinstance(parsed, dict):
            return parsed
    return None


def _has_failure_signal(row: dict[str, Any] | None) -> bool:
    if not isinstance(row, dict):
        return False
    if _normalize_status_token(row.get("status")) == "error":
        return True
    return bool(str(row.get("error") or "").strip())


def _classify_failure_bucket(row: dict[str, Any]) -> str:
    adapter = str(row.get("adapter") or row.get("_groupAdapter") or "").strip().lower()
    error = str(row.get("error") or "").strip().lower()
    low = f"{adapter} {error}".strip()
    if re.search(
        r"fetch_ok_extract_zero|extract[_ -]?zero|no jobs extracted|no jobs parsed"
        r"|empty extract|parsed 0 jobs|keptcount.?0",
        low,
    ):
        return "extract_zero"
    if re.search(
        r"blocked|challenge|captcha|cloudflare|access denied|forbidden|http 403"
        r"|status 403|linkedin 999|http 999",
        low,
    ):
        return "blocked_or_challenge"
    if re.search(r"timed out|timeout|time out|read timed out", low):
        return "timeout"
    if adapter in _PROVIDER_ADAPTERS and re.search(r"http 429|rate limit|too many requests", low):
        return "provider_rate_limited"
    if adapter in _PROVIDER_ADAPTERS and re.search(
        r"http 404|not found|bad config|missing board|missing feed|missing slug"
        r"|missing board_url|missing feed_url|invalid .*host",
        low,
    ):
        return "provider_not_found_or_bad_config"
    return "uncategorized"


def _failure_groups(report: dict[str, Any]) -> list[dict[str, Any]]:
    """Source rows, or the work-item projection when the report has no sources."""
    source_groups = json_object_rows(report.get("sources"))
    if source_groups:
        return source_groups
    groups: list[dict[str, Any]] = []
    for item in json_object_rows(report.get("workItems")):
        groups.append(
            {
                **item,
                "name": item.get("name") or item.get("id") or "unknown",
                "adapter": item.get("adapter")
                or as_json_object(item.get("progress")).get("targetLabel")
                or "",
            }
        )
    return groups


def _push_deadline_row(
    deadline_rows: list[dict[str, Any]],
    seen: set[str],
    row: Any,
    fallback_adapter: str = "",
) -> None:
    """Keep one row per static source and deadline kind."""
    if not isinstance(row, dict):
        return
    adapter = str(row.get("adapter") or fallback_adapter or "").strip().lower()
    if adapter != "static":
        return
    kind = str(row.get("deadlineKind") or "").strip()
    if not kind:
        return
    name = str(row.get("name") or row.get("studio") or "unknown").strip() or "unknown"
    key = f"{name.lower()}|{kind}"
    if key in seen:
        return
    seen.add(key)
    deadline_rows.append({"name": name, "kind": kind, "error": str(row.get("error") or "").strip()})


def _push_bucket_row(
    buckets: dict[str, dict[str, Any]], bucket_key: str, row: dict[str, Any]
) -> None:
    bucket = buckets.setdefault(bucket_key, {"key": bucket_key, "count": 0, "examples": []})
    bucket["count"] += 1
    name = str(row.get("name") or row.get("studio") or row.get("_groupName") or "unknown").strip()
    examples = bucket["examples"]
    if name and name not in examples and len(examples) < 4:
        examples.append(name)


def _group_detail_rows(group: dict[str, Any]) -> list[dict[str, Any]]:
    rows = (_coerce_detail_row(raw) for raw in as_json_list(group.get("details")))
    return [row for row in rows if isinstance(row, dict)]


def _record_group_failures(
    group: dict[str, Any],
    buckets: dict[str, dict[str, Any]],
    deadline_rows: list[dict[str, Any]],
    seen_deadlines: set[str],
) -> int:
    """Record one group's deadline cuts and failure buckets; return its failing detail count."""
    details = _group_detail_rows(group)
    deadline_details = [
        detail for detail in details if str(detail.get("deadlineKind") or "").strip()
    ]
    if deadline_details:
        for detail in deadline_details:
            _push_deadline_row(
                deadline_rows, seen_deadlines, detail, str(group.get("adapter") or "")
            )
    else:
        _push_deadline_row(deadline_rows, seen_deadlines, group)
    failing_details = [detail for detail in details if _has_failure_signal(detail)]
    if failing_details:
        for detail in failing_details:
            _push_bucket_row(
                buckets,
                _classify_failure_bucket(
                    {
                        **detail,
                        "_groupName": str(group.get("name") or ""),
                        "_groupAdapter": str(group.get("adapter") or ""),
                    }
                ),
                detail,
            )
        return len(failing_details)
    if _has_failure_signal(group):
        _push_bucket_row(buckets, _classify_failure_bucket(group), group)
    return 0


def summarize_failure_report(report: dict[str, Any]) -> dict[str, Any]:
    """Port of the Admin panel's deriveFetcherFailureSummary.

    Carried by /ops/fetcher-metrics so the Ops panel can show what failed without
    loading the full jobs-fetch-report.json: the Ops surface only ever reads the
    metrics payload, and /ops/fetch-report?view=summary strips `sources`, which is
    where the deadline cuts and failure buckets come from.
    """
    summary = as_json_object(report.get("summary"))
    task_counts = as_json_object(as_json_object(report.get("taskProgress")).get("counts"))
    summary_failed = max(
        0, _as_int(summary.get("failedSources")), _as_int(task_counts.get("failedSources"))
    )
    buckets: dict[str, dict[str, Any]] = {}
    deadline_rows: list[dict[str, Any]] = []
    seen_deadlines: set[str] = set()
    top_level_failed = 0
    detail_failure_count = 0
    for group in _failure_groups(report):
        if _normalize_status_token(group.get("status")) == "error":
            top_level_failed += 1
        detail_failure_count += _record_group_failures(
            group, buckets, deadline_rows, seen_deadlines
        )
    return {
        "topLevelFailedSources": max(top_level_failed, summary_failed),
        "detailFailureCount": detail_failure_count,
        "buckets": [buckets[key] for key in _FAILURE_BUCKET_ORDER if key in buckets],
        "deadlineRows": deadline_rows,
    }


def failure_class_counts(report: dict[str, Any]) -> dict[str, int]:
    """Failure class -> failed-row count for one fetch report.

    The report stamps ``failureClass`` on every source row, including a successful
    zero-kept row (``no_jobs``). That row is a coverage result, not a failure, so it is
    not counted here. Counting only failed rows keeps the class total equal to the
    failed-source total, and a class spike then means a code change or a batch of dead
    boards, not the ordinary zero-kept population.
    """
    rows = report.get("sources")
    if not isinstance(rows, list):
        rows = []
    counts: dict[str, int] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        if str(row.get("status") or "").lower() not in {"error", "failed"}:
            continue
        failure_class = resolve_failure_class(row)
        if not failure_class:
            continue
        counts[failure_class] = counts.get(failure_class, 0) + 1
    return counts


def compare_failure_class_counts(
    current: dict[str, int],
    previous: dict[str, int] | None,
    *,
    threshold: float = 2.0,
    minimum: int = 3,
) -> list[dict[str, Any]]:
    """Classes that doubled (or appeared) since the previous run.

    ``minimum`` keeps a single new row from raising a report line: one 429 is a fact,
    twelve are a change. The comparison is per class, so a run that trades 300 dead
    boards for 300 timeouts raises two alarms instead of one net zero. ``None`` means
    there is no baseline yet: every class would look new, so no alarm is raised.
    """
    if previous is None:
        return []
    alarms: list[dict[str, Any]] = []
    for failure_class, count in sorted(current.items()):
        count = int(count or 0)
        if count < max(1, int(minimum)):
            continue
        prior = int(previous.get(failure_class, 0) or 0)
        if prior == 0:
            alarms.append(
                {
                    "class": failure_class,
                    "current": count,
                    "previous": 0,
                    "ratio": None,
                    "reason": "new",
                }
            )
            continue
        if count >= prior * float(threshold):
            alarms.append(
                {
                    "class": failure_class,
                    "current": count,
                    "previous": prior,
                    "ratio": round(count / prior, 2),
                    "reason": "doubled",
                }
            )
    return alarms


def percentile(values: list[int], pct: float) -> int:
    if not values:
        return 0
    ordered = sorted(int(max(0, value)) for value in values)
    if len(ordered) == 1:
        return int(ordered[0])
    index = int(round((len(ordered) - 1) * max(0.0, min(1.0, float(pct)))))
    return int(ordered[index])


def summarize_run_history(rows: list[dict[str, Any]], window: int) -> dict[str, Any]:
    clean_rows = [
        row
        for row in rows
        if isinstance(row, dict) and str(row.get("type") or "").lower() == "fetch"
    ]
    clean_rows.sort(
        key=lambda row: parse_iso(row.get("finishedAt") or row.get("startedAt")) or datetime.min,
        reverse=True,
    )
    sampled = clean_rows[: max(1, int(window or 1))]
    durations: list[int] = []
    for row in sampled:
        try:
            durations.append(max(0, int(row.get("durationMs") or 0)))
        except (TypeError, ValueError):
            continue
    if not durations:
        return {
            "windowRuns": 0,
            "medianDurationMs": 0,
            "averageDurationMs": 0,
            "latestDurationMs": 0,
        }
    return {
        "windowRuns": len(durations),
        "medianDurationMs": int(median(durations)),
        "averageDurationMs": int(sum(durations) / max(1, len(durations))),
        "latestDurationMs": int(durations[0]),
    }


def wall_clock_duration_ms(report: dict[str, Any]) -> int:
    """Elapsed run time from the report's own timestamps, or 0 when it never finished.

    `runtime.timingSummary.totalDurationMs` is a sum of per-source durations, and the
    report normalizer clamps it at 24 h. Using it as the run's duration made the panel
    report a 7.97 h run as 24 h (the raw per-source sum was 81.07 h).
    """
    started = parse_iso(report.get("startedAt"))
    finished = parse_iso(report.get("finishedAt"))
    if started is None or finished is None:
        return 0
    return max(0, int((finished - started).total_seconds() * 1000))


def build_metrics(
    report: dict[str, Any],
    history: list[dict[str, Any]],
    window: int,
    *,
    source_records: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    summary = as_json_object(report.get("summary"))
    sources = json_object_rows(report.get("sources"))
    input_count = int(summary.get("inputCount") or 0)
    output_count = int(summary.get("outputCount") or 0)
    raw_kept_count = resolve_raw_kept_count(summary)
    seeded_canonical = resolve_seeded_canonical_count(summary)
    output_basis = str(summary.get("outputBasis") or "deduplicated").strip() or "deduplicated"
    # Explicit final aliases win; a raw-basis summary with no final alias keeps
    # its running total raw.
    final_output_count = resolve_final_output_count(summary) or 0
    merged = int(summary.get("mergedCount") or summary.get("dedupMerged") or 0)
    duplicate_rate = round((merged / input_count), 4) if input_count > 0 else 0.0
    output_yield_rate = round((output_count / input_count), 4) if input_count > 0 else 0.0
    runtime = as_json_object(report.get("runtime"))
    timing_summary = as_json_object(runtime.get("timingSummary"))
    durations = [max(0, int(row.get("durationMs") or 0)) for row in sources]
    stage_total_ms = max(0, int(timing_summary.get("totalDurationMs") or 0))
    source_duration_ms = sum(durations)
    wall_clock_ms = wall_clock_duration_ms(report)
    source_health = normalize_source_health_payload(report.get("sourceHealth"), sources)
    provider_coverage = normalize_provider_coverage_payload(report.get("providerCoverage"))
    provider_static_overlap = normalize_provider_static_overlap_payload(
        report.get("providerStaticOverlap"), source_rows=sources
    )
    static_suppression_policy = normalize_static_suppression_policy_payload(
        report.get("staticSuppressionPolicy")
    )
    redundant_static_proposals = normalize_redundant_static_proposals_payload(
        report.get("redundantStaticProposals")
    )
    dedup_evidence = copy_json_object(report.get("dedupEvidence"))
    source_policy_recommendation_export = as_json_object(
        report.get("sourcePolicyRecommendationExport")
    )
    return {
        "generatedAt": datetime.now(UTC).isoformat(),
        "latestRun": {
            # The report's own run id, so the panel can name the run it is showing.
            "runId": str(report.get("runId") or ""),
            "startedAt": str(report.get("startedAt") or ""),
            "finishedAt": str(report.get("finishedAt") or ""),
            # Elapsed, not the clamped per-source sum; the sum stays available as
            # sourceDurationMs so "81 h of source time over 2,526 sources" is readable.
            "durationMs": wall_clock_ms or stage_total_ms or source_duration_ms,
            "wallClockDurationMs": wall_clock_ms,
            "sourceDurationMs": source_duration_ms,
            "inputCount": input_count,
            "outputCount": output_count,
            "rawKeptCount": raw_kept_count,
            "sourceKeptCount": raw_kept_count,
            "seededCanonicalCount": seeded_canonical,
            "finalOutputCount": final_output_count,
            "outputBasis": output_basis,
            "mergedCount": merged,
            "dedupMerged": merged,
            "duplicateRate": duplicate_rate,
            "outputYieldRate": output_yield_rate,
            "medianSourceDurationMs": int(
                timing_summary.get("medianSourceDurationMs") or percentile(durations, 0.5)
            ),
            "p95SourceDurationMs": int(
                timing_summary.get("p95SourceDurationMs") or percentile(durations, 0.95)
            ),
            "stageTotalsMs": copy_json_object(timing_summary.get("stageTotalsMs")),
            "stageTop": list(as_json_list(timing_summary.get("stageTop"))),
            "highCostLowYieldSources": list(
                as_json_list(timing_summary.get("highCostLowYieldSources"))
            ),
            "sourceHealth": source_health,
            "dedupEvidence": dedup_evidence,
            "dedupReviewStateReadWarning": str(report.get("dedupReviewStateReadWarning") or ""),
            "dedupReviewStateExport": copy_json_object(report.get("dedupReviewStateExport")),
            "dedupReviewStateSummary": copy_json_object(report.get("dedupReviewStateSummary")),
            # Browser diagnostics are run-level evidence, not per-source rows: the health
            # probe answers whether Chromium can launch and render at all, and the demand
            # counters split a broken environment from an empty page. Carried here so the
            # Admin Ops view does not need the full jobs-fetch-report.json.
            "browserFallbackHealth": copy_json_object(runtime.get("browserFallbackHealth")),
            "browserFallbackDemand": copy_json_object(runtime.get("browserFallbackDemand")),
            "providerCoverage": provider_coverage,
            "providerStaticOverlap": provider_static_overlap,
            "staticSuppressionPolicy": static_suppression_policy,
            "redundantStaticProposals": redundant_static_proposals,
            "sourcePolicyRecommendationExport": source_policy_recommendation_export,
            **summarize_source_rows(sources),
        },
        "history": summarize_run_history(history, window=window),
        # Cross-run per-source cost, read from the compact per-run records the
        # terminal report write leaves behind (never the full history slots).
        "sourceCostLedger": build_source_cost_ledger(source_records or [], window_runs=window),
        "failureSummary": summarize_failure_report(report),
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Summarize fetcher performance metrics.")
    parser.add_argument(
        "--data-dir", default="data", help="Directory containing fetcher artifacts."
    )
    parser.add_argument(
        "--window-runs", type=int, default=20, help="Number of recent fetch runs to include."
    )
    parser.add_argument("--output", default="", help="Optional output JSON file path.")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    data_dir = Path(args.data_dir)
    report_path = data_dir / "jobs-fetch-report.json"
    history_path = data_dir / "admin-run-history.json"
    report = read_json(report_path, {})
    history = read_json(history_path, [])
    metrics = build_metrics(
        as_json_object(report),
        json_object_rows(history),
        window=max(1, int(args.window_runs or 1)),
    )
    payload = json.dumps(metrics, indent=2, ensure_ascii=False)
    output = str(args.output or "").strip()
    if output:
        Path(output).write_text(payload, encoding="utf-8")
    else:
        print(payload)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
