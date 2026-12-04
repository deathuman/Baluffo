"""Count semantics for a fetch run's raw-kept / seeded / output split.

The three shapes that must survive every surface: a run whose sources kept
nothing but carried seeded rows, an explicit ``rawKeptCount: 0`` payload, and an
all-excluded run whose whole canonical pool is carried output. Live and active
projections are covered in ``test_fetch_live_count_semantics.py``.
"""

from __future__ import annotations

from typing import Any

from src.bridge.ops_health import summarize_fetch_report
from src.fetcher_metrics import build_metrics
from src.jobs.common.contracts_fetch_report import normalize_fetch_report_payload
from src.jobs.finalize_output import _completed_task_progress
from src.jobs.models import CanonicalJob
from src.jobs.pipeline_cli import _preserved_output_state, _print_pipeline_summary
from src.jobs.reporting_summary import build_pipeline_summary
from src.shared.fetch_report_progress import (
    resolve_canonical_kept_count,
    resolve_raw_kept_count,
    resolve_seeded_canonical_count,
    split_running_output_count,
    split_source_kept_counts,
)


def _seeded_only_summary() -> dict[str, Any]:
    """87 carried rows, 0 kept from the two sources this run evaluated."""
    return {
        "rawKeptCount": 0,
        "sourceKeptCount": 0,
        "canonicalKept": 87,
        "seededCanonicalCount": 87,
        "outputCount": 87,
        "finalOutput": 87,
        "uniqueOutputCount": 87,
        "finalOutputCount": 87,
        "outputBasis": "deduplicated",
        "sourceCount": 2,
        "successfulSources": 0,
        "failedSources": 0,
        "excludedSources": 2,
    }


def _excluded_rows() -> list[dict[str, Any]]:
    return [
        {"name": "cached", "status": "excluded", "exclusionReason": "skip_fresh"},
        {"name": "cooldown", "status": "excluded", "exclusionReason": "cooldown_skip"},
    ]


def test_resolvers_keep_an_explicit_zero_raw_kept_count() -> None:
    summary = _seeded_only_summary()

    assert resolve_raw_kept_count(summary) == 0
    assert resolve_seeded_canonical_count(summary) == 87
    assert resolve_canonical_kept_count(summary) == 87


def test_resolvers_derive_the_split_when_only_the_pool_is_present() -> None:
    summary = {"canonicalKept": 87, "seededCanonicalCount": 87}

    assert resolve_raw_kept_count(summary) == 0
    assert resolve_seeded_canonical_count(summary) == 87
    assert resolve_canonical_kept_count(summary) == 87


def test_resolvers_read_a_pre_split_pool_as_source_kept() -> None:
    summary = {"canonicalKept": 87}

    assert resolve_raw_kept_count(summary) == 87
    assert resolve_seeded_canonical_count(summary) == 0
    assert resolve_canonical_kept_count(summary) == 87


def test_resolvers_read_a_payload_without_measures_as_zero() -> None:
    assert resolve_raw_kept_count({}) == 0
    assert resolve_seeded_canonical_count({}) == 0
    assert resolve_canonical_kept_count({}) == 0


def test_split_source_kept_counts_treats_an_excluded_run_as_carried_output() -> None:
    raw_kept, seeded = split_source_kept_counts(_excluded_rows(), 87)

    assert (raw_kept, seeded) == (0, 87)


def test_split_source_kept_counts_keeps_an_explicit_zero_kept_source() -> None:
    raw_kept, seeded = split_source_kept_counts(
        [{"name": "quiet", "status": "ok", "fetchedCount": 0, "keptCount": 0}], 87
    )

    assert (raw_kept, seeded) == (0, 87)


def test_split_source_kept_counts_reads_rows_without_kept_counts_as_source_kept() -> None:
    raw_kept, seeded = split_source_kept_counts(
        [{"name": "legacy", "status": "ok", "fetchedCount": 4}], 5
    )

    assert (raw_kept, seeded) == (5, 0)


def test_split_running_output_count_clamps_a_stale_seed_to_the_total() -> None:
    assert split_running_output_count(10, 87) == {
        "outputCount": 10,
        "canonicalKept": 10,
        "rawKeptCount": 0,
        "seededCanonicalCount": 10,
    }


def test_pipeline_summary_reports_an_all_excluded_run_as_seeded_only() -> None:
    carried_rows = [CanonicalJob(id=f"job-{index}", title=f"Job {index}") for index in range(87)]
    summary = build_pipeline_summary(
        {"outputCount": 87},
        carried_rows,
        _excluded_rows(),
        87,
        False,
        0,
        2,
        0,
        json_bytes=0,
        light_json_bytes=0,
    )

    assert summary["rawKeptCount"] == 0
    assert summary["sourceKeptCount"] == 0
    assert summary["canonicalKept"] == 87
    assert summary["seededCanonicalCount"] == 87
    assert summary["outputCount"] == 87
    assert summary["finalOutput"] == 87


def test_pipeline_summary_reports_a_seeded_only_run_from_an_ok_zero_kept_source() -> None:
    summary = build_pipeline_summary(
        {},
        [],
        [{"name": "quiet", "status": "ok", "fetchedCount": 0, "keptCount": 0}],
        87,
        False,
        1,
        0,
        0,
        json_bytes=0,
        light_json_bytes=0,
    )

    assert summary["rawKeptCount"] == 0
    assert summary["seededCanonicalCount"] == 87
    assert summary["canonicalKept"] == 87


def test_completed_task_progress_keeps_the_seeded_split() -> None:
    progress = _completed_task_progress(_seeded_only_summary())
    counts = progress["counts"]

    assert counts["outputCount"] == 87
    assert counts["rawKeptCount"] == 0
    assert counts["sourceKeptCount"] == 0
    assert counts["canonicalKept"] == 87
    assert counts["seededCanonicalCount"] == 87
    assert counts["finalOutputCount"] == 87


def test_pipeline_summary_dropped_excludes_seeded_rows_from_the_funnel() -> None:
    summary = build_pipeline_summary(
        {},
        [],
        [{"name": "greenhouse", "status": "ok", "fetchedCount": 10, "keptCount": 5}],
        92,
        False,
        1,
        0,
        0,
        json_bytes=0,
        light_json_bytes=0,
    )

    assert summary["rawFetched"] == 10
    assert summary["rawKeptCount"] == 5
    assert summary["seededCanonicalCount"] == 87
    assert summary["canonicalDropped"] == 5


def test_cli_summary_keeps_an_explicit_zero_raw_kept_count(capsys: Any) -> None:
    code = _print_pipeline_summary(
        {
            "summary": _seeded_only_summary(),
            "outputs": {"report": "data/jobs-fetch-report.json"},
        }
    )

    out = capsys.readouterr().out
    assert code == 0
    assert "Final output: 87 deduplicated jobs" in out
    assert "0 raw kept from sources + 87 seeded before dedup" in out
    # A legacy summary has no funnel keys; do not turn absence into zeros.
    assert "0 fetched" not in out
    assert "0 dropped" not in out
    assert "(0 skipped)" not in out


def test_normalized_terminal_report_keeps_the_seeded_split() -> None:
    payload = normalize_fetch_report_payload(
        {
            "runId": "fetch_seeded",
            "startedAt": "2026-12-02T10:00:00+00:00",
            "finishedAt": "2026-12-02T10:01:00+00:00",
            "summary": _seeded_only_summary(),
            "sources": _excluded_rows(),
        }
    )
    counts = payload["taskProgress"]["counts"]

    assert counts["outputCount"] == 87
    assert counts["rawKeptCount"] == 0
    assert counts["sourceKeptCount"] == 0
    assert counts["canonicalKept"] == 87
    assert counts["seededCanonicalCount"] == 87


def test_normalizer_derives_raw_kept_when_only_the_pool_is_present() -> None:
    payload = normalize_fetch_report_payload(
        {
            "runId": "fetch_pool_only",
            "startedAt": "2026-12-02T10:00:00+00:00",
            "finishedAt": "2026-12-02T10:01:00+00:00",
            "summary": {
                "canonicalKept": 87,
                "seededCanonicalCount": 87,
                "outputCount": 87,
                "outputBasis": "deduplicated",
                "sourceCount": 2,
                "excludedSources": 2,
            },
            "sources": _excluded_rows(),
        }
    )
    counts = payload["taskProgress"]["counts"]

    assert counts["rawKeptCount"] == 0
    assert counts["sourceKeptCount"] == 0
    assert counts["seededCanonicalCount"] == 87


def test_fetcher_metrics_keeps_the_seeded_split() -> None:
    metrics = build_metrics(
        {
            "startedAt": "2026-12-02T10:00:00+00:00",
            "finishedAt": "2026-12-02T10:01:00+00:00",
            "summary": _seeded_only_summary(),
            "sources": _excluded_rows(),
        },
        [],
        window=5,
    )
    latest = metrics["latestRun"]

    assert latest["rawKeptCount"] == 0
    assert latest["sourceKeptCount"] == 0
    assert latest["seededCanonicalCount"] == 87
    assert latest["outputCount"] == 87


def test_ops_health_summary_keeps_the_seeded_split() -> None:
    summary = summarize_fetch_report(
        {"summary": _seeded_only_summary(), "sources": _excluded_rows()}
    )

    assert summary["outputCount"] == 87
    assert summary["rawKeptCount"] == 0
    assert summary["sourceKeptCount"] == 0
    assert summary["seededCanonicalCount"] == 87


def test_pipeline_summary_adds_the_loss_funnel_and_preserved_run_keys() -> None:
    summary = build_pipeline_summary(
        {},
        [],
        [
            {
                "name": "fresh_cache",
                "status": "excluded",
                "exclusionReason": "skip_fresh",
                "fetchedCount": 0,
                "keptCount": 0,
            },
            {
                "name": "excluded_without_reason",
                "status": "excluded",
                "fetchedCount": 0,
                "keptCount": 0,
            },
            {"name": "greenhouse", "status": "ok", "fetchedCount": 4, "keptCount": 4},
        ],
        0,
        True,
        1,
        0,
        0,
        json_bytes=0,
        light_json_bytes=0,
        preserved_run_identity={
            "runId": "fetch_original",
            "startedAt": "2026-12-01T09:00:00+00:00",
            "finishedAt": "2026-12-01T09:05:00+00:00",
        },
    )

    assert summary["rawFetched"] == 4
    assert summary["excludedSources"] == 2
    assert summary["skippedSources"] == 1
    assert summary["preservedPreviousOutput"] is True
    assert summary["preservedRunId"] == "fetch_original"
    assert summary["preservedRunStartedAt"] == "2026-12-01T09:00:00+00:00"
    assert summary["preservedRunFinishedAt"] == "2026-12-01T09:05:00+00:00"

    normal = build_pipeline_summary(
        {},
        [],
        [],
        0,
        False,
        0,
        0,
        0,
        json_bytes=0,
        light_json_bytes=0,
    )
    assert normal["skippedSources"] == 0
    assert normal["preservedPreviousOutput"] is False
    assert normal["preservedRunId"] == ""
    assert normal["preservedRunStartedAt"] == ""
    assert normal["preservedRunFinishedAt"] == ""


def test_cli_summary_shows_the_loss_funnel_and_preserved_run(capsys: Any) -> None:
    code = _print_pipeline_summary(
        {
            "summary": {
                "outputCount": 87,
                "rawFetched": 120,
                "canonicalDropped": 33,
                "rawKeptCount": 87,
                "sourceKeptCount": 87,
                "canonicalKept": 87,
                "seededCanonicalCount": 0,
                "dedupMerged": 0,
                "excludedSources": 5,
                "skippedSources": 3,
                "failedSources": 1,
                "preservedPreviousOutput": True,
                "preservedRunId": "fetch_original",
                "preservedRunStartedAt": "2026-12-01T09:00:00+00:00",
                "preservedRunFinishedAt": "2026-12-01T09:05:00+00:00",
            },
            "outputs": {"report": "data/jobs-fetch-report.json"},
        }
    )

    out = capsys.readouterr().out
    assert code == 0
    assert "87 deduplicated jobs (120 fetched rows, 33 dropped rows" in out
    assert "Excluded sources: 5, of which 3 skipped." in out
    assert (
        "Preserved previous output: yes (run fetch_original started 2026-12-01T09:00:00+00:00)."
        in out
    )


def test_preserved_output_state_names_unknown_and_absent_runs() -> None:
    assert _preserved_output_state({"preservedPreviousOutput": False}) == "no"
    assert _preserved_output_state({"preservedPreviousOutput": True}) == (
        "yes (preserved run unknown)"
    )
    assert _preserved_output_state({}) == "unknown"
