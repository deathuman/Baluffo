"""Active and live fetch payloads carry the raw-kept / seeded split.

A seeded run that has not completed a source must report 0 source-kept rows while
its running total and seeded count stay at the carried pool size.
"""

from __future__ import annotations

from typing import Any

from src.bridge.active_task_snapshot import live_summary_from_snapshot
from src.bridge.fetch_report_summary import compact_fetch_report_summary_payload
from src.bridge.live_fetch_report import build_live_fetch_report
from src.bridge.ops_task_fetch_live import (
    _apply_summary_output_fields,
    _synthetic_summary_event,
    build_fetch_report_recent_events,
)
from src.jobs.pipeline_runtime_summary import (
    PipelineTaskRuntime,
    build_active_pipeline_summary,
    build_fetch_live_task_payload_from_snapshot,
    build_fetch_task_progress_payload,
    capture_fetch_task_payload_snapshot,
)


def _seeded_active_live_payload() -> dict[str, Any]:
    return {
        "runId": "fetch_seeded",
        "startedAt": "2026-12-02T10:00:00+00:00",
        "active": True,
        "summary": {
            "outputCount": 87,
            "rawKeptCount": 0,
            "sourceKeptCount": 0,
            "canonicalKept": 87,
            "seededCanonicalCount": 87,
            "outputBasis": "raw_kept",
            "sourceCount": 2,
            "failedSources": 0,
            "excludedSources": 0,
        },
        "taskProgress": {
            "active": True,
            "phaseKey": "executing_sources",
            "phaseLabel": "Executing sources",
            "mode": "determinate",
            "ratio": 0.0,
            "counts": {
                "sourceCount": 2,
                "resolvedSources": 0,
                "outputCount": 87,
                "rawKeptCount": 0,
                "sourceKeptCount": 0,
                "canonicalKept": 87,
                "seededCanonicalCount": 87,
                "outputBasis": "raw_kept",
                "failedSources": 0,
                "excludedSources": 0,
            },
        },
        "workItems": [],
    }


def test_live_fetch_report_keeps_the_seeded_split() -> None:
    report = build_live_fetch_report(_seeded_active_live_payload())

    for projected in (report["summary"], report["taskProgress"]["counts"]):
        assert projected["outputCount"] == 87
        assert projected["rawKeptCount"] == 0
        assert projected["sourceKeptCount"] == 0
        assert projected["canonicalKept"] == 87
        assert projected["seededCanonicalCount"] == 87


def test_live_fetch_report_strips_legacy_final_aliases_from_an_active_payload() -> None:
    payload = _seeded_active_live_payload()
    aliases = {"finalOutput": 87, "finalOutputCount": 87, "uniqueOutputCount": 87}
    payload["summary"].update(aliases)
    payload["taskProgress"]["counts"].update(aliases)

    report = build_live_fetch_report(payload)

    for projected in (report["summary"], report["taskProgress"]["counts"]):
        assert projected["outputCount"] == 87
        assert projected["outputBasis"] == "raw_kept"
        assert "finalOutput" not in projected
        assert "finalOutputCount" not in projected
        assert "uniqueOutputCount" not in projected


def test_compact_active_projection_strips_legacy_final_aliases() -> None:
    payload = _seeded_active_live_payload()
    aliases = {"finalOutput": 87, "finalOutputCount": 87, "uniqueOutputCount": 87}
    payload["summary"].update(aliases)
    payload["taskProgress"]["counts"].update(aliases)

    compact = compact_fetch_report_summary_payload(payload)

    for projected in (compact["summary"], compact["taskProgress"]["counts"]):
        assert projected["outputCount"] == 87
        assert projected["outputBasis"] == "raw_kept"
        assert "finalOutput" not in projected
        assert "finalOutputCount" not in projected
        assert "uniqueOutputCount" not in projected
    # The projection copies an active counts mapping instead of mutating the
    # caller's payload.
    assert payload["taskProgress"]["counts"]["finalOutputCount"] == 87


def test_hot_snapshot_projection_strips_legacy_active_fetch_aliases() -> None:
    row = _seeded_active_live_payload()
    row["taskType"] = "fetch"
    aliases = {"finalOutput": 87, "finalOutputCount": 87, "uniqueOutputCount": 87}
    row["summary"].update(aliases)
    row["taskProgress"]["counts"].update(aliases)
    snapshot = {
        "schemaVersion": 1,
        "snapshotAt": "2026-12-02T10:00:05+00:00",
        "tasks": [row],
    }

    projected = live_summary_from_snapshot(snapshot, "fetch")

    assert projected is not None
    for view in (projected["summary"], projected["taskProgress"]["counts"]):
        assert view["outputCount"] == 87
        assert view["outputBasis"] == "raw_kept"
        assert "finalOutput" not in view
        assert "finalOutputCount" not in view
        assert "uniqueOutputCount" not in view
    # Projecting the snapshot must not rewrite the stored row.
    assert row["summary"]["finalOutputCount"] == 87


def test_live_fetch_report_reads_a_pre_split_artifact_as_raw_kept() -> None:
    report = build_live_fetch_report(
        {
            "runId": "fetch_legacy",
            "startedAt": "2026-12-02T10:00:00+00:00",
            "active": True,
            "summary": {"outputCount": 12},
            "taskProgress": {"counts": {"sourceCount": 3, "resolvedSources": 1, "outputCount": 12}},
            "workItems": [],
        }
    )

    assert report["summary"]["rawKeptCount"] == 12
    assert report["summary"]["canonicalKept"] == 12
    assert report["summary"]["seededCanonicalCount"] == 0
    assert report["taskProgress"]["counts"]["rawKeptCount"] == 12


def test_live_fetch_report_reads_a_seeded_only_split_as_zero_raw_kept() -> None:
    report = build_live_fetch_report(
        {
            "runId": "fetch_seeded_only",
            "startedAt": "2026-12-02T10:00:00+00:00",
            "active": True,
            "summary": {"outputCount": 87},
            "taskProgress": {"counts": {"sourceCount": 2, "seededCanonicalCount": 87}},
            "workItems": [],
        }
    )

    assert report["summary"]["outputCount"] == 87
    assert report["summary"]["rawKeptCount"] == 0
    assert report["summary"]["canonicalKept"] == 87
    assert report["summary"]["seededCanonicalCount"] == 87


def test_live_event_subtracts_the_seeded_rows_from_a_canonical_pool() -> None:
    event = _synthetic_summary_event(
        run_id="fetch_pool_only",
        heartbeat_at="2026-12-02T10:00:30+00:00",
        active=True,
        progress={
            "phaseKey": "executing_sources",
            "phaseLabel": "Executing sources",
            "counts": {
                "sourceCount": 2,
                "resolvedSources": 0,
                "canonicalKept": 87,
                "seededCanonicalCount": 87,
            },
        },
    )

    assert event is not None
    assert "raw kept 0 (pre-dedup)" in event["message"]


def test_synthetic_live_event_reports_zero_raw_kept_for_a_seeded_run() -> None:
    event = _synthetic_summary_event(
        run_id="fetch_seeded",
        heartbeat_at="2026-12-02T10:00:30+00:00",
        active=True,
        progress={
            "phaseKey": "executing_sources",
            "phaseLabel": "Executing sources",
            "counts": {
                "sourceCount": 2,
                "resolvedSources": 0,
                "outputCount": 87,
                "rawKeptCount": 0,
                "sourceKeptCount": 0,
                "canonicalKept": 87,
                "seededCanonicalCount": 87,
            },
        },
    )

    assert event is not None
    assert "raw kept 0 (pre-dedup)" in event["message"]


def test_live_event_reads_the_raw_count_from_task_progress_presence() -> None:
    events = build_fetch_report_recent_events(
        {
            "taskProgress": {
                "phaseKey": "executing_sources",
                "phaseLabel": "Executing sources",
                "counts": {
                    "sourceCount": 2,
                    "resolvedSources": 0,
                    "outputCount": 87,
                    "rawKeptCount": 0,
                    "canonicalKept": 87,
                    "seededCanonicalCount": 87,
                },
            },
            "runtime": {"lifecycle": {"heartbeatAt": "2026-12-02T10:00:30+00:00"}},
        },
        run_id="fetch_seeded",
        active=True,
    )

    assert events
    assert "raw kept 0 (pre-dedup)" in events[0]["message"]


def test_live_event_merges_a_split_pool_across_artifacts() -> None:
    events = build_fetch_report_recent_events(
        {
            "taskProgress": {
                "phaseKey": "executing_sources",
                "phaseLabel": "Executing sources",
                "counts": {"sourceCount": 2, "canonicalKept": 87},
            },
            "summary": {"outputCount": 87, "seededCanonicalCount": 87},
            "runtime": {"lifecycle": {"heartbeatAt": "2026-12-02T10:00:30+00:00"}},
        },
        run_id="fetch_split_artifacts",
        active=True,
    )

    assert events
    assert "raw kept 0 (pre-dedup)" in events[0]["message"]


def test_summary_output_fields_copy_the_kept_split() -> None:
    summary: dict[str, Any] = {"outputCount": 0}

    _apply_summary_output_fields(
        summary,
        {
            "outputCount": 87,
            "rawKeptCount": 0,
            "canonicalKept": 87,
            "seededCanonicalCount": 87,
            "outputBasis": "raw_kept",
        },
        active=True,
    )

    assert summary["rawKeptCount"] == 0
    assert summary["canonicalKept"] == 87
    assert summary["seededCanonicalCount"] == 87


def test_active_pipeline_summary_excludes_seeded_rows_from_raw_kept() -> None:
    summary = build_active_pipeline_summary(
        runtime=PipelineTaskRuntime(current_output_count=110, seeded_output_count=87),
        rows_snapshot=[],
    )

    assert summary["outputCount"] == 110
    assert summary["canonicalKept"] == 110
    assert summary["rawKeptCount"] == 23
    assert summary["sourceKeptCount"] == 23
    assert summary["seededCanonicalCount"] == 87
    assert summary["outputBasis"] == "raw_kept"


def test_active_task_progress_excludes_seeded_rows_from_raw_kept() -> None:
    progress = build_fetch_task_progress_payload(
        phase_key="executing_sources",
        phase_label="Executing sources",
        task_rows={},
        output_count=110,
        seeded_output_count=87,
    )
    counts = progress["counts"]

    assert counts["outputCount"] == 110
    assert counts["rawKeptCount"] == 23
    assert counts["sourceKeptCount"] == 23
    assert counts["canonicalKept"] == 110
    assert counts["seededCanonicalCount"] == 87


def test_active_task_progress_without_a_seed_keeps_the_total_as_raw_kept() -> None:
    progress = build_fetch_task_progress_payload(
        phase_key="executing_sources",
        phase_label="Executing sources",
        task_rows={},
        output_count=12,
    )
    counts = progress["counts"]

    assert counts["rawKeptCount"] == 12
    assert counts["sourceKeptCount"] == 12
    assert counts["canonicalKept"] == 12
    assert counts["seededCanonicalCount"] == 0


def test_live_task_payload_carries_the_seeded_basis() -> None:
    payload = build_fetch_live_task_payload_from_snapshot(
        capture_fetch_task_payload_snapshot(
            PipelineTaskRuntime(
                run_id="fetch_seeded", current_output_count=110, seeded_output_count=87
            )
        ),
        report_path="data/jobs-fetch-report.json",
    )

    assert payload["summary"]["rawKeptCount"] == 23
    assert payload["summary"]["canonicalKept"] == 110
    assert payload["summary"]["seededCanonicalCount"] == 87
    assert payload["taskProgress"]["counts"]["rawKeptCount"] == 23
    assert payload["taskProgress"]["counts"]["seededCanonicalCount"] == 87
