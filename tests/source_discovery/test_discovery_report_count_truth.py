from __future__ import annotations

from collections import Counter
from pathlib import Path
from typing import Any

from src import source_registry as sr
from src.source_discovery.reporting_progress import build_stage_summary
from tests.helpers.temp_paths import workspace_tmpdir


def _stage_summary(candidates: list[dict[str, Any]]) -> dict[str, Any]:
    return build_stage_summary(
        candidates,
        found_endpoint_count=len(candidates),
        generated_count_by_stage={},
        survived_dedupe_count_by_stage={},
        probed_count_by_stage={},
        queued_count_by_stage={},
        probed=len(candidates),
        healthy=len(candidates),
        failures=[],
        skipped_duplicate_count=0,
        skipped_invalid=0,
        skipped_low_evidence_probe_count=0,
        validation_skipped_count=0,
        probe_failed_count=0,
        queue_filtered_count=0,
        adapter_counter=Counter(),
        method_counter=Counter(),
        duplicate_reasons={},
    )


def test_stage_summary_does_not_count_candidate_live_state_as_approved() -> None:
    summary = _stage_summary(
        [
            {"candidateState": "live"},
            {"candidateState": "validated"},
        ]
    )

    assert summary["approvedCandidateCount"] == 0
    assert summary["liveCandidateCount"] == 1


def test_auto_approval_counts_only_rows_moved_this_run() -> None:
    with workspace_tmpdir("source-registry-approved-truth") as tmp:
        approval_path = Path(tmp) / "source-approval-state.json"
        report: dict[str, Any] = {
            "summary": {
                "queuedCandidateCount": 1,
                "approvedCandidateCount": 26,
                "liveCandidateCount": 26,
            },
            "runtime": {"autoApproval": {"enabled": True, "approvedCount": 26}},
            "candidates": [
                {
                    "id": "static:listing_url:https://live.example/careers",
                    "adapter": "static",
                    "name": "Already Live",
                    "jobsFound": 2,
                    "candidateState": "live",
                    "registryState": "active",
                }
            ],
        }
        next_state, approved = sr.apply_discovery_auto_approval(
            {"active": [], "pending": [], "rejected": []},
            report,
            auto_approve_enabled=True,
            approval_state_path=approval_path,
            now_iso_fn=lambda: "2026-12-24T00:00:00Z",
        )

        assert approved == 0
        assert next_state["active"] == []
        assert report["summary"]["approvedCandidateCount"] == 0
        assert report["summary"]["liveCandidateCount"] == 1
        assert report["runtime"]["autoApproval"]["approvedCount"] == 0
        assert not approval_path.exists()
