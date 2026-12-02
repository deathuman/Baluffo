import json
from pathlib import Path
from typing import Any

import src.admin_bridge as admin_bridge
from src import jobs_fetcher as jf
from src.bridge.fetch_report_summary import (
    compact_fetch_report_summary_payload,
    load_fetch_task_identity_artifact,
    task_artifact_supersedes_summary,
)
from src.jobs.common.contracts_fetch_report import normalize_fetch_report_payload
from src.shared.json_io import read_json
from tests.helpers.source_loaders import empty_loader
from tests.helpers.temp_paths import workspace_tmpdir


def _truth_job(title: str = "Operational Truth Engineer") -> dict[str, Any]:
    return {
        "title": title,
        "company": "Truth Studio",
        "city": "Remote",
        "country": "Remote",
        "workType": "Remote",
        "contractType": "Full-time",
        "jobLink": f"https://example.com/jobs/{title.lower().replace(' ', '-')}",
        "sector": "Game",
        "sourceJobId": title.lower().replace(" ", "-"),
        "postedAt": "2026-03-01",
    }


def test_lifecycle_summary_carries_active_junk_class_flag_to_wire() -> None:
    """The zero-active-stock invariant (2026-09-14 widget survey) must reach
    the report payload — nonzero ``activeJunkClassRowCount`` is the alert."""
    payload = normalize_fetch_report_payload(
        {
            "summary": {"sourceCount": 1, "outputCount": 1},
            "lifecycleSummary": {
                "activeCount": 10,
                "guestJunkDrainedCount": 2,
                "activeJunkClassRowCount": 3,
            },
        }
    )
    lifecycle = payload["lifecycleSummary"]
    assert lifecycle["activeJunkClassRowCount"] == 3
    assert lifecycle["guestJunkDrainedCount"] == 2

    blank = normalize_fetch_report_payload({"summary": {"sourceCount": 1}, "lifecycleSummary": {}})
    assert blank["lifecycleSummary"]["activeJunkClassRowCount"] == 0


def _assert_completed_fetch_report_truth(report: dict[str, Any], output_dir: Path) -> None:
    summary = report.get("summary") or {}
    progress = report.get("taskProgress") or {}
    counts = progress.get("counts") or {}
    sources = report.get("sources") or []
    output_rows = read_json(output_dir / "jobs-unified.json", [])
    source_count = int(summary.get("sourceCount") or 0)
    failed_sources = int(summary.get("failedSources") or 0)
    output_count = int(summary.get("outputCount") or 0)
    source_health = report.get("sourceHealth") or {}
    lifecycle_summary = report.get("lifecycleSummary") or {}
    finalization_timing = (report.get("runtime") or {}).get("finalizationTiming") or {}

    assert str(report.get("finishedAt") or "")
    assert progress.get("active") is False
    assert progress.get("phaseKey") == "completed"
    assert progress.get("phaseLabel") == "Completed"
    assert float(progress.get("ratio") or 0) == 1.0
    if source_count:
        assert sources
    assert source_count == len(sources)
    assert failed_sources == sum(1 for row in sources if row.get("status") == "error")
    assert output_count == len(output_rows)
    assert int(counts.get("sourceCount") or 0) == source_count
    assert int(counts.get("failedSources") or 0) == failed_sources
    assert int(counts.get("outputCount") or 0) == output_count
    assert int(source_health.get("totalSources") or 0) == source_count
    assert int(source_health.get("failedSources") or 0) == failed_sources
    assert int(source_health.get("okSources") or 0) == int(summary.get("successfulSources") or 0)
    assert int(source_health.get("excludedSources") or 0) == int(
        summary.get("excludedSources") or 0
    )
    assert int(lifecycle_summary.get("activeCount") or 0) == int(
        summary.get("lifecycleActiveCount") or 0
    )
    assert int(lifecycle_summary.get("likelyRemovedCount") or 0) == int(
        summary.get("lifecycleLikelyRemovedCount") or 0
    )
    assert set(finalization_timing) == {
        "deduplicatingMs",
        "reconciling_identitiesMs",
        "applying_lifecycleMs",
        "running_quality_auditsMs",
        "writing_outputsMs",
        # Report-assembly tail after the writing_outputs phase timer stops.
        "tailTimingSummaryMs",
        "tailSummaryPayloadMs",
        "tailDedupEvidenceMs",
        "tailReportNormalizeMs",
        "tailSourceStateMs",
        "tailProviderOverlapMs",
        "tailHealthSummaryMs",
        "tailAssemblyMs",
    }
    assert all(int(value) >= 0 for value in finalization_timing.values())


def test_completed_fetch_report_truth_overrides_stale_summary_counts() -> None:
    payload = normalize_fetch_report_payload(
        {
            "finishedAt": "2026-03-23T16:18:10.053424+00:00",
            "summary": {
                "sourceCount": 99,
                "successfulSources": 99,
                "failedSources": 99,
                "excludedSources": 99,
            },
            "sources": [
                {"name": "ok_source", "status": "ok"},
                {"name": "bad_source", "status": "error"},
                {"name": "skip_source", "status": "excluded"},
                {"name": "blank_source"},
            ],
        }
    )

    summary = payload["summary"]
    assert summary["sourceCount"] == 4
    assert summary["successfulSources"] == 1
    # A stored report row without a status normalizes to "error" by contract.
    assert summary["failedSources"] == 2
    assert summary["excludedSources"] == 1


def test_completed_fetch_report_operational_truth_matches_sources_and_output() -> None:
    def ok_loader(**_: object):
        return [_truth_job()]

    def failing_loader(**_: object):
        raise RuntimeError("boom")

    with workspace_tmpdir("jobs-fetch-operational-truth") as tmp:
        out = Path(tmp)
        report = jf.run_pipeline(
            output_dir=out,
            source_loaders=[("ok_source", ok_loader), ("failing_source", failing_loader)],
            show_progress=False,
            preserve_previous_on_empty=False,
        )

        _assert_completed_fetch_report_truth(report, out)
        assert int((report.get("summary") or {}).get("sourceCount") or 0) == 2
        assert int((report.get("summary") or {}).get("failedSources") or 0) == 1


def test_completed_fetch_report_zero_output_overwrites_stale_output() -> None:
    def ok_loader(**_: object):
        return [_truth_job("Initial Truth Engineer")]

    with workspace_tmpdir("jobs-fetch-operational-truth-empty") as tmp:
        out = Path(tmp)
        first = jf.run_pipeline(
            output_dir=out,
            source_loaders=[("truth_source", ok_loader)],
            show_progress=False,
            preserve_previous_on_empty=False,
        )
        second = jf.run_pipeline(
            output_dir=out,
            source_loaders=[("truth_source", empty_loader)],
            show_progress=False,
            preserve_previous_on_empty=False,
            force_refresh_all=True,
        )

        assert int((first.get("summary") or {}).get("outputCount") or 0) == 1
        _assert_completed_fetch_report_truth(second, out)
        assert read_json(out / "jobs-unified.json", []) == []
        assert int((second.get("summary") or {}).get("outputCount") or 0) == 0


def test_completed_fetch_report_includes_operational_skips_not_only_source_nonselections() -> None:
    def ok_loader(**_: object):
        return [_truth_job()]

    with workspace_tmpdir("jobs-fetch-operational-truth-skips") as tmp:
        out = Path(tmp)
        report = jf.run_pipeline(
            output_dir=out,
            source_loaders=[("ok_source", ok_loader)],
            selection_exclusions=[
                {
                    "name": "cache_skipped_source",
                    "status": "excluded",
                    "adapter": "static",
                    "fetchStrategy": "auto",
                    "studio": "",
                    "fetchedCount": 0,
                    "keptCount": 0,
                    "error": "cache_skip",
                    "exclusionReason": "cache_skip",
                    "durationMs": 0,
                },
                {
                    "name": "non_selected_source",
                    "status": "excluded",
                    "adapter": "static",
                    "fetchStrategy": "auto",
                    "studio": "",
                    "fetchedCount": 0,
                    "keptCount": 0,
                    "error": "only_sources_filter",
                    "exclusionReason": "only_sources_filter",
                    "durationMs": 0,
                },
            ],
            show_progress=False,
            preserve_previous_on_empty=False,
        )

        _assert_completed_fetch_report_truth(report, out)
        source_names = {str(row.get("name") or "") for row in report.get("sources") or []}
        assert "ok_source" in source_names
        assert "cache_skipped_source" in source_names
        assert "non_selected_source" not in source_names
        assert int((report.get("summary") or {}).get("sourceCount") or 0) == 2
        assert int((report.get("summary") or {}).get("excludedSources") or 0) == 1


def test_bridge_normalizer_finished_fetch_report_forces_terminal_progress() -> None:
    payload = admin_bridge.normalize_fetch_report_contract(
        {
            "startedAt": "2026-03-23T16:16:54.905369+00:00",
            "finishedAt": "2026-03-23T16:18:10.053424+00:00",
            "taskProgress": {
                "active": True,
                "phaseKey": "executing_sources",
                "phaseLabel": "Executing sources",
                "mode": "determinate",
                "ratio": 0.25,
                "counts": {"resolvedSources": 1, "sourceCount": 2, "outputCount": 3},
            },
            "summary": {
                "outputCount": 3,
                "failedSources": 1,
                "excludedSources": 0,
                "sourceCount": 2,
                "successfulSources": 1,
            },
            "sources": [
                {"name": "ok_source", "status": "ok", "fetchedCount": 3, "keptCount": 3},
                {"name": "bad_source", "status": "error", "error": "timeout"},
            ],
        }
    )

    progress = payload.get("taskProgress") or {}
    counts = progress.get("counts") or {}
    assert progress.get("active") is False
    assert progress.get("phaseKey") == "completed"
    assert progress.get("phaseLabel") == "Completed"
    assert float(progress.get("ratio") or 0) == 1.0
    assert int(counts.get("sourceCount") or 0) == 2
    assert int(counts.get("failedSources") or 0) == 1
    assert int(counts.get("outputCount") or 0) == 3


def test_bridge_normalizer_unfinished_fetch_report_keeps_active_progress() -> None:
    payload = admin_bridge.normalize_fetch_report_contract(
        {
            "startedAt": "2026-03-23T16:16:54.905369+00:00",
            "finishedAt": "",
            "taskProgress": {
                "active": True,
                "phaseKey": "executing_sources",
                "phaseLabel": "Executing sources",
                "mode": "determinate",
                "ratio": 0.25,
                "counts": {"resolvedSources": 1, "sourceCount": 2, "outputCount": 3},
            },
            "summary": {"outputCount": 3, "failedSources": 0, "sourceCount": 2},
        }
    )

    progress = payload.get("taskProgress") or {}
    assert progress.get("active") is True
    assert progress.get("phaseKey") == "executing_sources"
    assert progress.get("phaseLabel") == "Executing sources"


def test_availability_health_survives_bridge_and_summary_normalization() -> None:
    payload = admin_bridge.normalize_fetch_report_contract(
        {
            "availabilitySummary": {
                "monitorableRowCount": 12,
                "repairedIdentityCount": 2,
                "shadowClassifierCounts": {"direct_live": 3},
            },
            "availabilityHealth": {
                "status": "degraded",
                "degradedCoverage": True,
                "identity": {"unresolvedIdentityConflictCount": 1},
            },
            "sourceDirectConflicts": [
                {
                    "availabilityId": f"availability_{index}",
                    "sourceStatus": "available",
                    "directKind": "direct_closed",
                    "checkedAt": "2026-07-16T10:00:00+00:00",
                }
                for index in range(120)
            ],
            "sweepCoverage": {"selectedCount": 10, "rows": [{"private": True}]},
            "shadowClassifierCounts": {"direct_closed": 4},
            "runtime": {
                "finalizationTiming": {
                    "deduplicatingMs": 120,
                    "reconciling_identitiesMs": 30,
                    "unsupportedMs": 999,
                }
            },
            "outputs": {"csv": "removed.csv", "changed": {"csv": True, "json": True}},
        }
    )
    compact = compact_fetch_report_summary_payload(payload)

    assert payload["availabilitySummary"]["monitorableRowCount"] == 12
    assert payload["availabilityHealth"]["identity"]["unresolvedIdentityConflictCount"] == 1
    assert len(payload["sourceDirectConflicts"]) == 100
    assert "rows" not in payload["sweepCoverage"]
    assert "csv" not in payload["outputs"]
    assert "csv" not in payload["outputs"]["changed"]
    assert compact["availabilitySummary"] == payload["availabilitySummary"]
    assert compact["runtime"]["finalizationTiming"] == {
        "deduplicatingMs": 120,
        "reconciling_identitiesMs": 30,
    }


def test_task_artifact_supersedes_only_a_newer_run() -> None:
    assert task_artifact_supersedes_summary(
        {"runId": "new", "active": True, "startedAt": "2026-07-02T10:10:00Z"},
        {"runId": "old", "finishedAt": "2026-07-02T10:05:00Z"},
    )
    assert task_artifact_supersedes_summary(
        {
            "runId": "new",
            "status": "ok",
            "startedAt": "2026-07-02T10:10:00Z",
            "finishedAt": "2026-07-02T10:15:00Z",
        },
        {
            "runId": "old",
            "status": "ok",
            "startedAt": "2026-07-02T09:55:00Z",
            "finishedAt": "2026-07-02T10:05:00Z",
        },
    )
    assert task_artifact_supersedes_summary(
        {"runId": "new", "finishedAt": "2026-07-02T10:20:00Z"},
        {"runId": "old", "finishedAt": "2026-07-02T10:05:00Z"},
    )
    assert not task_artifact_supersedes_summary(
        {"runId": "old", "active": True, "startedAt": "2026-07-02T09:00:00Z"},
        {"runId": "new", "finishedAt": "2026-07-02T10:05:00Z"},
    )
    assert not task_artifact_supersedes_summary(
        {
            "runId": "old",
            "status": "ok",
            "startedAt": "2026-07-02T09:00:00Z",
            "finishedAt": "2026-07-02T09:10:00Z",
        },
        {"runId": "new", "active": True, "startedAt": "2026-07-02T10:05:00Z"},
    )
    assert not task_artifact_supersedes_summary(
        {"runId": "task", "finishedAt": "2026-07-02T10:20:00Z"},
        {
            "runId": "summary",
            "startedAt": "2026-07-02T10:00:00Z",
            "finishedAt": "2026-07-02T10:30:00Z",
        },
    )
    assert not task_artifact_supersedes_summary(
        {"runId": "same", "active": True}, {"runId": "same"}
    )


def test_task_identity_prefix_stops_before_large_work_items(tmp_path: Path) -> None:
    task_path = tmp_path / "jobs-fetch-tasks.json"
    task_path.write_text(
        json.dumps(
            {
                "taskType": "fetch",
                "status": "running",
                "active": True,
                "runId": "fetch_active",
                "startedAt": "2026-07-02T10:10:00Z",
                "finishedAt": "",
                "heartbeatAt": "2026-07-02T10:10:05Z",
                "taskProgress": {
                    "active": True,
                    "phaseKey": "executing_sources",
                    "counts": {"sourceCount": 1200},
                },
                "workItems": [
                    {"id": f"source_{index}", "status": "running", "error": "x" * 1024}
                    for index in range(500)
                ],
                "recentEvents": [{"message": "x" * 1024} for _ in range(200)],
                "summary": {"outputCount": 4},
            }
        ),
        encoding="utf-8",
    )
    assert task_path.stat().st_size > 256 * 1024

    identity = load_fetch_task_identity_artifact(tmp_path / "jobs-fetch-report.json")

    assert identity["runId"] == "fetch_active"
    assert identity["active"] is True
    assert identity["taskProgress"]["counts"]["sourceCount"] == 1200
    assert "workItems" not in identity
    assert "summary" not in identity


def test_compact_summary_source_count_uses_task_counts_only() -> None:
    compact = compact_fetch_report_summary_payload(
        {
            "sourceCount": 99,
            "sources": [{"name": "ignored_a"}, {"name": "ignored_b"}],
            "summary": {"sourceCount": 88, "totalSources": 77},
            "taskProgress": {"counts": {"sourceCount": 7}},
        },
        detail_level="summary",
    )

    assert compact["sourceCount"] == 7
    assert compact["summary"]["sourceCount"] == 7
    assert "totalSources" not in compact["summary"]
    assert compact["taskProgress"]["counts"]["sourceCount"] == 7

    summary_only = compact_fetch_report_summary_payload(
        {"summary": {"sourceCount": 5, "totalSources": 4}},
        detail_level="summary",
    )
    assert summary_only["sourceCount"] == 0
    assert summary_only["summary"]["sourceCount"] == 0
    assert "totalSources" not in summary_only["summary"]


def test_jobs_normalizer_preserves_bounded_finalization_timings() -> None:
    payload = normalize_fetch_report_payload(
        {
            "runtime": {
                "finalizationTiming": {
                    "deduplicatingMs": 120,
                    "writing_outputsMs": 240,
                    "unsupportedMs": 999,
                }
            }
        }
    )

    assert payload["runtime"]["finalizationTiming"] == {
        "deduplicatingMs": 120,
        "writing_outputsMs": 240,
    }
