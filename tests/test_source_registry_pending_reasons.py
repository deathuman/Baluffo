from __future__ import annotations

from pathlib import Path
from typing import Any

from src import source_registry as sr
from tests.helpers.temp_paths import workspace_tmpdir


def _row(row_id: str, **overrides: Any) -> dict[str, Any]:
    return {
        "id": row_id,
        "adapter": "greenhouse",
        "name": row_id,
        "jobsFound": 5,
        "sampleCount": 5,
        "weakSignal": False,
        "status": "healthy",
        "candidateState": "validated",
        "registryState": "pending",
        **overrides,
    }


def test_every_unapproved_pending_row_receives_a_clear_stored_reason() -> None:
    active_ashby = {
        "id": "ashby:api_url:https://api.ashbyhq.com/posting-api/job-board/acme",
        "adapter": "ashby",
        "name": "Acme",
        "api_url": "https://api.ashbyhq.com/posting-api/job-board/acme",
        "registryState": "active",
    }
    pending_rows = [
        _row("pending-weak", weakSignal=True),
        _row("pending-nojobs", jobsFound=0, sampleCount=0),
        _row("pending-deferred", deferred=True, deferReason="adapter_cap"),
        _row("pending-error", lastProbeError="fetch timed out"),
        _row(
            "ashby:board_url:https://jobs.ashbyhq.com/acme",
            adapter="ashby",
            slug="acme",
            board_url="https://jobs.ashbyhq.com/acme",
        ),
        _row("pending-routing"),
        _row("pending-lane", weakSignal=True, pendingReason="gamedevmap"),
    ]
    report: dict[str, Any] = {"summary": {}, "runtime": {}, "candidates": []}

    with workspace_tmpdir("source-registry-pending-reasons") as tmp:
        next_state, approved = sr.apply_discovery_auto_approval(
            {"active": [active_ashby], "pending": pending_rows, "rejected": []},
            report,
            auto_approve_enabled=True,
            approval_state_path=Path(tmp) / "source-approval-state.json",
            blocked_ids={"pending-routing"},
            now_iso_fn=lambda: "2026-12-24T00:00:00Z",
        )

    reasons = {row["id"]: row.get("pendingReason") for row in next_state["pending"]}
    assert approved == 0
    assert reasons == {
        "pending-weak": "weak_signal",
        "pending-nojobs": "no_jobs",
        "pending-deferred": "deferred_candidate",
        "pending-error": "probe_error",
        "ashby:board_url:https://jobs.ashbyhq.com/acme": "duplicate_of_existing",
        "pending-routing": "routing_conflict",
        "pending-lane": "gamedevmap",
    }


def test_auto_approval_off_still_stores_a_wait_reason() -> None:
    with workspace_tmpdir("source-registry-pending-reason-off") as tmp:
        next_state, approved = sr.apply_discovery_auto_approval(
            {"active": [], "pending": [_row("pending-clean")], "rejected": []},
            {"summary": {}, "runtime": {}, "candidates": []},
            auto_approve_enabled=False,
            approval_state_path=Path(tmp) / "source-approval-state.json",
            now_iso_fn=lambda: "2026-12-24T00:00:00Z",
        )

    assert approved == 0
    assert next_state["pending"][0]["pendingReason"] == "auto_approval_disabled"
