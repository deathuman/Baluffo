"""Final-output precedence for fetch payloads.

A legacy terminal artifact keeps the raw pre-dedup total in ``outputCount``
beside the deduplicated ``finalOutputCount`` (12 beside 9). Every reader must
prefer the explicit final alias, and a payload that declares
``outputBasis: raw_kept`` with no final alias must stay raw instead of having its
raw count published as deduplicated output. An active summary publishes no final
alias at all.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

if TYPE_CHECKING:
    from src.jobs.pipeline_runtime_summary import PipelineTaskRuntime

from src.bridge.admin_task_runtime import _output_count_from_summary
from src.bridge.ops_health import summarize_fetch_report
from src.bridge.ops_task_fetch_live import (
    _apply_summary_output_fields,
    _FetchCountSources,
    _merged_terminal_detail_counts,
    _merged_terminal_summary_counts,
    _resolve_final_output,
)
from src.bridge.task_launch_fetch_lifecycle import (
    _compact_fetch_lifecycle_counts,
    _compact_fetch_lifecycle_summary,
)
from src.fetcher_metrics import build_metrics
from src.jobs.common.contracts_fetch_report import normalize_fetch_report_payload
from src.jobs.pipeline_runtime_summary import build_active_pipeline_summary
from src.shared.fetch_report_progress import is_raw_output_basis, resolve_final_output_count


def _legacy_terminal_summary() -> dict[str, Any]:
    """A legacy terminal artifact: 12 raw rows deduplicated into 9."""
    return {
        "sourceCount": 2,
        "successfulSources": 2,
        "failedSources": 0,
        "excludedSources": 0,
        "outputCount": 12,
        "finalOutputCount": 9,
        "finalOutput": 12,
        "uniqueOutputCount": 9,
        "rawKeptCount": 12,
        "sourceKeptCount": 12,
        "canonicalKept": 12,
        "outputBasis": "raw_kept",
    }


def _raw_terminal_summary() -> dict[str, Any]:
    """A terminal artifact that only knows its raw pre-dedup total."""
    return {
        "sourceCount": 2,
        "successfulSources": 2,
        "failedSources": 0,
        "excludedSources": 0,
        "outputCount": 12,
        "rawKeptCount": 12,
        "sourceKeptCount": 12,
        "canonicalKept": 12,
        "outputBasis": "raw_kept",
    }


def _report_payload(summary: dict[str, Any]) -> dict[str, Any]:
    return {
        "runId": "fetch_legacy_final_output",
        "startedAt": "2026-12-02T10:00:00+00:00",
        "finishedAt": "2026-12-02T10:03:00+00:00",
        "summary": summary,
        "sources": [
            {"name": "source-a", "status": "ok"},
            {"name": "source-b", "status": "ok"},
        ],
    }


def test_resolver_prefers_every_explicit_final_alias() -> None:
    assert resolve_final_output_count(_legacy_terminal_summary()) == 9
    assert resolve_final_output_count({"outputCount": 12, "finalOutput": 9}) == 9
    assert resolve_final_output_count({"outputCount": 12, "uniqueOutputCount": 9}) == 9
    assert (
        resolve_final_output_count(
            {"outputCount": 12, "finalOutputCount": 9, "outputBasis": "raw_kept"}
        )
        == 9
    )


def test_resolver_keeps_a_raw_basis_payload_raw() -> None:
    raw = _raw_terminal_summary()

    assert is_raw_output_basis(raw) is True
    assert resolve_final_output_count(raw) is None
    assert resolve_final_output_count({"outputCount": 12, "outputBasis": "raw_kept"}) is None


def test_resolver_reads_a_payload_without_a_basis_as_deduplicated() -> None:
    assert resolve_final_output_count({"outputCount": 12}) == 12
    assert resolve_final_output_count({"outputCount": 12, "outputBasis": "deduplicated"}) == 12
    assert resolve_final_output_count({}) is None


def test_resolver_treats_a_defaulted_final_zero_as_defaulted() -> None:
    assert resolve_final_output_count({"outputCount": 12, "finalOutputCount": 0}) == 12
    assert resolve_final_output_count({"outputCount": 0, "finalOutputCount": 0}) == 0
    assert resolve_final_output_count({"finalOutputCount": 0}) == 0
    # Raw basis: a defaulted zero is not a deduplicated final.
    assert (
        resolve_final_output_count(
            {"outputCount": 12, "finalOutputCount": 0, "outputBasis": "raw_kept"}
        )
        is None
    )
    assert (
        resolve_final_output_count(
            {"outputCount": 0, "finalOutputCount": 0, "outputBasis": "raw_kept"}
        )
        is None
    )


def test_normalizer_publishes_the_explicit_final_alias() -> None:
    payload = normalize_fetch_report_payload(_report_payload(_legacy_terminal_summary()))
    counts = payload["taskProgress"]["counts"]

    assert counts["outputCount"] == 9
    assert counts["finalOutputCount"] == 9
    assert counts["outputBasis"] == "deduplicated"
    assert counts["rawKeptCount"] == 12


def test_normalizer_keeps_a_raw_basis_payload_raw() -> None:
    payload = normalize_fetch_report_payload(_report_payload(_raw_terminal_summary()))
    counts = payload["taskProgress"]["counts"]

    assert counts["outputCount"] == 12
    assert "finalOutputCount" not in counts
    assert counts["outputBasis"] == "raw_kept"
    assert counts["rawKeptCount"] == 12


def test_live_terminal_counts_publish_the_explicit_final_alias() -> None:
    counts = _merged_terminal_summary_counts(
        {"counts": {"outputCount": 12, "rawKeptCount": 12, "outputBasis": "raw_kept"}},
        _legacy_terminal_summary(),
    )

    assert counts["outputCount"] == 9
    assert counts["finalOutputCount"] == 9
    assert counts["outputBasis"] == "deduplicated"
    assert counts["rawKeptCount"] == 12


def test_live_terminal_counts_keep_a_raw_basis_payload_raw() -> None:
    counts = _merged_terminal_summary_counts(
        {"counts": {"outputCount": 12, "rawKeptCount": 12}},
        _raw_terminal_summary(),
    )

    assert counts["outputCount"] == 12
    assert "finalOutputCount" not in counts
    assert counts["outputBasis"] == "raw_kept"


def test_live_terminal_counts_still_publish_a_legacy_dedup_payload() -> None:
    counts = _merged_terminal_summary_counts(
        {"counts": {"outputCount": 12}},
        {"outputCount": 12},
    )

    assert counts["outputCount"] == 12
    assert counts["finalOutputCount"] == 12
    assert counts["outputBasis"] == "deduplicated"


def test_live_terminal_detail_counts_take_a_legacy_report_final() -> None:
    # A pre-alias report carries its deduplicated count in ``outputCount`` with
    # no basis; the raw-basis live payload must not suppress it.
    sources = _FetchCountSources(
        task_counts_raw={},
        task_summary_raw={},
        snapshot_counts_raw={},
        report_counts_raw={"outputCount": 9},
        task_counts={},
        snapshot_counts={},
        report_counts={"outputCount": 9},
        snapshot_summary_raw={},
        report_summary_raw={"outputCount": 9},
        payload_summary_raw={"outputCount": 12, "outputBasis": "raw_kept"},
    )

    counts = _merged_terminal_detail_counts(
        {"counts": {"outputCount": 12, "outputBasis": "raw_kept"}},
        summary=sources.payload_summary_raw,
        sources=sources,
        source_count=2,
    )

    assert counts["outputCount"] == 9
    assert counts["finalOutputCount"] == 9
    assert counts["outputBasis"] == "deduplicated"


def test_live_terminal_summary_stays_raw_on_a_raw_basis_payload() -> None:
    summary = dict(_raw_terminal_summary())
    counts = _merged_terminal_summary_counts({"counts": {"outputCount": 12}}, summary)

    _apply_summary_output_fields(summary, counts, active=False)

    assert summary["outputCount"] == 12
    assert summary["outputBasis"] == "raw_kept"
    assert "finalOutputCount" not in summary
    assert "finalOutput" not in summary
    assert "uniqueOutputCount" not in summary


def test_live_resolver_reads_each_candidates_own_basis() -> None:
    raw = {"outputCount": 12, "outputBasis": "raw_kept"}

    assert _resolve_final_output((raw,)) is None
    assert _resolve_final_output(({**raw, "finalOutputCount": 9},)) == 9
    assert _resolve_final_output(({**raw, "finalOutputCount": 0},)) is None
    # A legacy report summary without a basis is deduplicated, and outranks a
    # raw-basis payload summary that follows it.
    assert _resolve_final_output(({"outputCount": 9}, raw)) == 9


def test_live_terminal_counts_take_a_legacy_report_final_beside_raw_progress() -> None:
    counts = _merged_terminal_summary_counts(
        {"counts": {"outputCount": 12, "outputBasis": "raw_kept"}},
        {"outputCount": 9},
    )

    assert counts["outputCount"] == 9
    assert counts["finalOutputCount"] == 9
    assert counts["outputBasis"] == "deduplicated"


def test_launch_baseline_prefers_the_explicit_final_alias() -> None:
    assert _output_count_from_summary({"summary": _legacy_terminal_summary()}) == 9
    assert _output_count_from_summary({"summary": {"outputCount": 12, "finalOutput": 9}}) == 9
    assert _output_count_from_summary({"summary": {"uniqueOutputCount": 9}}) == 9
    assert _output_count_from_summary({"summary": _raw_terminal_summary()}) is None
    assert _output_count_from_summary({"summary": {"sourceCount": 2}}) is None
    assert _output_count_from_summary(None) is None


def test_ops_health_counts_prefer_the_explicit_final_alias() -> None:
    legacy = summarize_fetch_report(
        {"summary": _legacy_terminal_summary(), "sources": [{"name": "source-a", "status": "ok"}]}
    )
    raw = summarize_fetch_report(
        {"summary": _raw_terminal_summary(), "sources": [{"name": "source-a", "status": "ok"}]}
    )

    assert legacy["outputCount"] == 9
    assert legacy["finalOutputCount"] == 9
    assert legacy["outputBasis"] == "deduplicated"
    assert legacy["rawKeptCount"] == 12
    assert raw["outputCount"] == 12
    assert raw["finalOutputCount"] is None
    assert raw["outputBasis"] == "raw_kept"


def _active_pipeline_summary() -> dict[str, Any]:
    # The real active-run summary carries only the pre-dedup running total.
    return build_active_pipeline_summary(
        runtime=cast(
            "PipelineTaskRuntime",
            SimpleNamespace(
                current_output_count=12,
                seeded_output_count=0,
                current_raw_fetched_count=12,
            ),
        ),
        rows_snapshot=[{"name": "source-a", "status": "running"}],
    )


def test_active_summary_publishes_no_provisional_final_output() -> None:
    summary = _active_pipeline_summary()

    assert summary["outputCount"] == 12
    assert summary["outputBasis"] == "raw_kept"
    assert "finalOutput" not in summary
    assert "finalOutputCount" not in summary
    assert resolve_final_output_count(summary) is None


def test_active_live_summary_drops_every_final_alias() -> None:
    summary: dict[str, Any] = {
        "outputCount": 12,
        "outputBasis": "raw_kept",
        "finalOutput": 12,
        "finalOutputCount": 12,
    }
    counts: dict[str, Any] = {
        "outputCount": 12,
        "outputBasis": "raw_kept",
        "finalOutput": 12,
        "finalOutputCount": 12,
        "uniqueOutputCount": 12,
    }

    _apply_summary_output_fields(summary, counts, active=True)

    for payload in (summary, counts):
        assert payload["outputCount"] == 12
        assert payload["outputBasis"] == "raw_kept"
        assert "finalOutput" not in payload
        assert "finalOutputCount" not in payload
        assert "uniqueOutputCount" not in payload


def test_active_lifecycle_compaction_strips_final_aliases() -> None:
    summary = _compact_fetch_lifecycle_summary(
        {
            "outputCount": 12,
            "finalOutput": 12,
            "finalOutputCount": 12,
            "outputBasis": "raw_kept",
        }
    )
    counts = _compact_fetch_lifecycle_counts(
        {"outputCount": 12, "finalOutputCount": 12, "outputBasis": "raw_kept"}
    )

    for payload in (summary, counts):
        assert payload["outputCount"] == 12
        assert payload["outputBasis"] == "raw_kept"
        assert "finalOutput" not in payload
        assert "finalOutputCount" not in payload


def test_ops_health_keeps_an_active_raw_summary_raw() -> None:
    summary = summarize_fetch_report(
        {
            "summary": _active_pipeline_summary(),
            "sources": [{"name": "source-a", "status": "running"}],
        }
    )

    assert summary["outputCount"] == 12
    assert summary["finalOutputCount"] is None
    assert summary["outputBasis"] == "raw_kept"


def test_fetcher_metrics_keep_an_active_raw_summary_raw() -> None:
    metrics = build_metrics(
        {"summary": _active_pipeline_summary(), "sources": []},
        [],
        5,
    )

    assert metrics["latestRun"]["finalOutputCount"] == 0
    assert metrics["latestRun"]["outputBasis"] == "raw_kept"
