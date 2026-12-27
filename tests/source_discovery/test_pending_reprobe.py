"""Tests for the stale-pending re-probe rule and its auto-approval hand-off.

Each test names the rule it pins: the bounded stale pass, the 24-hour block skip,
the fresh-jobs plus board-identity requirement, and the conflict reason that only
loses a tie.
"""

from __future__ import annotations

import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest import mock

import pytest

from src.source_discovery import orchestrator_finalize, orchestrator_probe, pending_reprobe
from src.source_discovery.orchestrator_runtime import DiscoveryRunDeps, DiscoveryRunState
from src.source_discovery.pending_reprobe import (
    DECISION_APPROVE,
    DECISION_KEEP_PENDING,
    apply_probe_result,
    approval_plan,
    decide,
    merge_results,
    probe_input,
    resolve_pending_reprobe_policy,
    select_stale_rows,
)
from src.source_registry_auto_approval import (
    AUTO_APPROVAL_REPROBE_EVIDENCE_SOURCE,
    apply_discovery_auto_approval,
)

NOW = "2026-12-14T12:00:00+00:00"


def _ago(hours: float) -> str:
    return (datetime(2026, 12, 14, 12, tzinfo=UTC) - timedelta(hours=hours)).isoformat()


def _greenhouse_row(row_id: str = "greenhouse:slug:acme", **overrides: Any) -> dict[str, Any]:
    slug = row_id.rsplit(":", 1)[-1]
    row: dict[str, Any] = {
        "id": row_id,
        "adapter": "greenhouse",
        "slug": slug,
        "name": slug.title(),
        "board_url": f"https://boards.greenhouse.io/{slug}",
        "registryState": "pending",
    }
    row.update(overrides)
    return row


def _ashby_board() -> dict[str, Any]:
    return {
        "id": "ashby:board_url:https://jobs.ashbyhq.com/acme",
        "adapter": "ashby",
        "slug": "acme",
        "name": "Acme",
        "board_url": "https://jobs.ashbyhq.com/acme",
        "registryState": "pending",
    }


def _ashby_api_twin() -> dict[str, Any]:
    return {
        "id": "ashby:api_url:https://api.ashbyhq.com/posting-api/job-board/acme",
        "adapter": "ashby",
        "api_url": "https://api.ashbyhq.com/posting-api/job-board/acme",
        "name": "Acme",
        "registryState": "active",
    }


def test_policy_defaults_to_measured_time_slice_and_zero_disables_the_pass() -> None:
    default = resolve_pending_reprobe_policy({})
    assert default.per_run == 0
    assert default.time_budget_s == 30.0
    assert default.enabled is True
    assert resolve_pending_reprobe_policy(None).enabled is True
    disabled = resolve_pending_reprobe_policy(
        {"pendingReprobePerRun": 0, "pendingReprobeTimeBudgetSeconds": 0}
    )
    assert disabled.enabled is False
    assert resolve_pending_reprobe_policy({"pendingReprobePerRun": "bad"}).per_run == 0
    assert resolve_pending_reprobe_policy({"pendingReprobePerRun": 7}).per_run == 7
    assert (
        resolve_pending_reprobe_policy({"pendingReprobeTimeBudgetSeconds": 12}).time_budget_s
        == 12.0
    )


def test_select_takes_the_oldest_evidence_inside_the_budget() -> None:
    rows = [
        _greenhouse_row(f"greenhouse:slug:board-{index}", lastProbedAt=_ago(30 + index))
        for index in range(60)
    ]

    selection = select_stale_rows(rows, limit=40, at=NOW)

    assert len(selection.rows) == 40
    assert selection.stale_count == 60
    assert selection.settled_count == 0
    # Oldest first, and the newest third of the table waits for a later run.
    selected_stamps = [row["lastProbedAt"] for row in selection.rows]
    assert selected_stamps == sorted(row["lastProbedAt"] for row in rows)[:40]
    assert rows[0]["lastProbedAt"] not in selected_stamps


def test_select_skips_evidence_younger_than_24_hours() -> None:
    selection = select_stale_rows([_greenhouse_row(lastProbedAt=_ago(1))], limit=40, at=NOW)

    assert selection.rows == []
    assert selection.settled_count == 1
    assert selection.settled_by_reason == {"fresh_evidence": 1}


@pytest.mark.parametrize(
    "overrides",
    [
        {"lastProbeStatus": "403"},
        {"lastProbeStatus": "429"},
        {"lastProbeStatus": "451"},
        {"lastProbeStatus": "error", "lastProbeError": "fetch timed out after 6s"},
        {"lastProbeStatus": "error", "lastProbeError": "connection reset by peer"},
    ],
)
def test_a_recent_block_or_transport_error_is_skipped(overrides: dict[str, Any]) -> None:
    row = _greenhouse_row(lastProbedAt=_ago(2), **overrides)

    selection = select_stale_rows([row], limit=40, at=NOW)

    assert selection.rows == []
    assert selection.settled_by_reason == {"block_cooldown": 1}


def test_a_block_older_than_24_hours_is_probed_again() -> None:
    row = _greenhouse_row(lastProbedAt=_ago(25), lastProbeStatus="429")

    selection = select_stale_rows([row], limit=40, at=NOW)

    assert [item["id"] for item in selection.rows] == [row["id"]]
    assert selection.settled_count == 0


def test_probe_input_restores_the_locator_its_id_records() -> None:
    row = {
        "id": "greenhouse:slug:acme",
        "adapter": "greenhouse",
        "name": "Acme",
        "careersUrl": "https://acme.example/careers",
        "lastProbedAt": _ago(72),
    }

    candidate = probe_input(row)

    assert candidate["slug"] == "acme"
    assert candidate["listing_url"] == "https://acme.example/careers"
    assert "slug" not in row


def test_probe_input_drops_the_stored_evidence() -> None:
    row = _greenhouse_row(
        lastProbedAt=_ago(72),
        lastProbeError="HTTP Error 403",
        lastProbeStatus="403",
        weakSignal=True,
        deferred=True,
    )

    candidate = probe_input(row)

    for field_name in ("lastProbeError", "lastProbeStatus", "weakSignal", "deferred"):
        assert field_name not in candidate
    assert candidate["board_url"] == row["board_url"]


def test_merge_results_writes_the_fresh_result_onto_its_own_row() -> None:
    stale = _greenhouse_row(
        lastProbedAt=_ago(72),
        jobsFound=0,
        weakSignal=True,
        deferred=True,
        lastProbeError="HTTP Error 403",
        lastProbeStatus="403",
    )
    other = _greenhouse_row("greenhouse:slug:other", lastProbedAt=_ago(72))
    probed = probe_input(stale)

    merged = merge_results([stale, other], [(probed, True, 7, "", 12)], at=NOW)

    assert merged[0]["jobsFound"] == 7
    assert merged[0]["sampleCount"] == 7
    assert merged[0]["lastProbeStatus"] == "ok"
    assert merged[0]["lastProbeError"] == ""
    assert merged[0]["probeEvidenceSource"] == AUTO_APPROVAL_REPROBE_EVIDENCE_SOURCE
    assert merged[0]["reprobeEvidenceAt"] == NOW
    assert "weakSignal" not in merged[0]
    assert "deferred" not in merged[0]
    # A row that was not probed keeps its own evidence untouched.
    assert "probeEvidenceSource" not in merged[1]


def test_a_failed_probe_records_the_block_for_the_next_cooldown() -> None:
    row = _greenhouse_row(lastProbedAt=_ago(72), jobsFound=4)
    probed = probe_input(row)

    updated = apply_probe_result(
        row, (probed, False, 0, "Client error '429 Too Many Requests'", 5), at=NOW
    )

    assert updated["lastProbeStatus"] == "429"
    assert updated["lastProbeHttpStatus"] == 429
    assert updated["lastProbedAt"] == NOW
    # A failed probe is not a fresh opening count.
    assert updated["jobsFound"] == 4
    assert pending_reprobe.probe_ended_in_block(updated) is True


def test_approval_needs_jobs_and_no_active_or_pending_twin() -> None:
    fresh = _greenhouse_row(
        jobsFound=4,
        sampleCount=4,
        lastProbedAt=NOW,
        probeEvidenceSource=AUTO_APPROVAL_REPROBE_EVIDENCE_SOURCE,
    )

    assert decide(fresh).action == DECISION_APPROVE

    no_jobs = {**fresh, "jobsFound": 0, "sampleCount": 0}
    assert decide(no_jobs).reason == "no_jobs"

    # The api-url and board-url locators of one Ashby tenant are the same board.
    ashby = {**_ashby_board(), "jobsFound": 6, "sampleCount": 6}
    assert decide(ashby, active_rows=[_ashby_api_twin()]).reason == "duplicate_of_active"
    assert decide(ashby, pending_rows=[_ashby_api_twin()]).reason == "duplicate_of_pending"


def test_conflict_demote_reason_only_loses_the_tie() -> None:
    demoted = _greenhouse_row(
        jobsFound=5,
        sampleCount=5,
        lastProbedAt=NOW,
        pendingReason="registry_conflict_safe_auto_demote",
    )

    # Nothing else objects, so the fresh measurement decides.
    decision = decide(demoted)
    assert decision.action == DECISION_APPROVE
    assert decision.conflict_demote_reason == "registry_conflict_safe_auto_demote"

    # A weak duplicate is the objection: the row stays pending for review.
    twin = {**demoted, "id": "greenhouse:slug:acme-twin"}
    assert decide(demoted, pending_rows=[twin]).action == DECISION_KEEP_PENDING

    # A weak signal is the objection: the row stays pending for review.
    assert decide({**demoted, "weakSignal": True}).reason == "weak_signal"

    [plan] = approval_plan([demoted], pending_rows=[])
    assert plan.action == DECISION_APPROVE


def test_gamedevmap_weak_row_stays_out_of_auto_approval_after_a_fresh_probe() -> None:
    weak = {
        "id": "static:listing_url:https://studio.example/careers",
        "adapter": "static",
        "name": "Studio",
        "listing_url": "https://studio.example/careers",
        "careersUrl": "https://studio.example/careers",
        "discoveryMethod": "gamedevmap",
        "pendingReason": "gamedevmap",
        "weakSignal": True,
        "jobsFound": 1,
        "sampleCount": 1,
        "lastProbedAt": _ago(72),
        "registryState": "pending",
    }
    probed = probe_input(weak)

    updated = apply_probe_result(weak, (probed, True, 6, "", 10), at=NOW)

    assert updated["jobsFound"] == 6
    assert updated["weakSignal"] is True
    assert updated["lastProbeWeakSignal"] is True
    assert decide(updated).action == DECISION_KEEP_PENDING
    assert decide(updated).reason == "weak_signal"


def test_active_host_duplicate_blocks_static_auto_approval(tmp_path: Path) -> None:
    pending = {
        "id": "static:listing_url:https://studio.example/new-careers",
        "adapter": "static",
        "name": "Studio",
        "listing_url": "https://studio.example/new-careers",
        "careersUrl": "https://studio.example/new-careers",
        "jobsFound": 4,
        "sampleCount": 4,
        "lastProbedAt": NOW,
        "probeEvidenceSource": AUTO_APPROVAL_REPROBE_EVIDENCE_SOURCE,
        "registryState": "pending",
    }
    active = {
        "id": "greenhouse:slug:studio",
        "adapter": "greenhouse",
        "name": "Studio",
        "listing_url": "https://studio.example/careers",
        "careersUrl": "https://studio.example/careers",
        "jobsFound": 3,
        "registryState": "active",
    }

    decision = decide(pending, active_rows=[active])
    assert decision.action == DECISION_KEEP_PENDING
    assert decision.reason == "duplicate_of_active"

    state, approved = _approve(pending, tmp_path=tmp_path, active=[active])
    assert approved == 0
    assert [row["id"] for row in state["active"]] == [active["id"]]
    assert [row["id"] for row in state["pending"]] == [pending["id"]]


def _approve(
    row: dict[str, Any], *, tmp_path: Path, active: list[dict[str, Any]] | None = None
) -> tuple[dict[str, list[dict[str, Any]]], int]:
    return apply_discovery_auto_approval(
        {"active": list(active or []), "pending": [dict(row)], "rejected": []},
        {"summary": {}, "runtime": {}, "candidates": []},
        auto_approve_enabled=True,
        approval_state_path=tmp_path / "approval.json",
        record_approval_state=False,
        now_iso_fn=lambda: NOW,
    )


def test_auto_approval_needs_the_fresh_reprobe_stamp_to_lift_the_conflict_veto(
    tmp_path: Path,
) -> None:
    stored = _greenhouse_row(
        jobsFound=5,
        sampleCount=5,
        lastProbedAt=_ago(72),
        pendingReason="registry_conflict_safe_auto_demote",
    )
    _state, approved = _approve(stored, tmp_path=tmp_path)
    assert approved == 0

    fresh = {
        **stored,
        "lastProbedAt": NOW,
        "probeEvidenceSource": AUTO_APPROVAL_REPROBE_EVIDENCE_SOURCE,
        "reprobeEvidenceAt": NOW,
    }
    state, approved = _approve(fresh, tmp_path=tmp_path)
    assert approved == 1
    assert [row["id"] for row in state["active"]] == [fresh["id"]]

    # A real duplicate of an active board still does not approve, fresh stamp or not.
    duplicate_state, duplicate_approved = _approve(
        _ashby_conflict_fresh(), tmp_path=tmp_path, active=[_ashby_api_twin()]
    )
    assert duplicate_approved == 0
    assert duplicate_state["pending"][0]["id"] == _ashby_board()["id"]


def _ashby_conflict_fresh() -> dict[str, Any]:
    return {
        **_ashby_board(),
        "jobsFound": 6,
        "sampleCount": 6,
        "lastProbedAt": NOW,
        "probeEvidenceSource": AUTO_APPROVAL_REPROBE_EVIDENCE_SOURCE,
        "reprobeEvidenceAt": NOW,
        "pendingReason": "registry_conflict_adjudication_auto_demote",
    }


def _deps(tmp_path: Path, *, thresholds: dict[str, Any] | None = None) -> DiscoveryRunDeps:
    return DiscoveryRunDeps(
        timeout_s=5,
        top_n=10,
        preset_name="test",
        mode="dynamic",
        include_web_search=False,
        effective_config={},
        thresholds=dict(thresholds or {}),
        run_id="run-reprobe",
        started_at="2026-12-14T11:59:00+00:00",
        run_started_mono=time.perf_counter(),
        fetcher=None,
        top_cap_bypassed=False,
        sheet_static_probe_cap_bypassed=False,
        queue_domain_cap=10,
        queue_adapter_caps={},
        url_patch_manifest_path=tmp_path / "patches.json",
        url_patch_manifest_enabled=False,
    )


def _finalize(
    tmp_path: Path,
    *,
    state: DiscoveryRunState,
    root: Any,
    thresholds: dict[str, Any] | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    staged: dict[str, Any] = {}
    state.write_progress_report = mock.Mock()  # type: ignore[method-assign]
    with (
        mock.patch.object(orchestrator_finalize, "root", root),
        mock.patch.object(orchestrator_finalize, "now_iso", lambda: NOW),
        mock.patch.object(orchestrator_finalize, "build_m5_strategic_backlog", lambda **_: {}),
        mock.patch.object(
            orchestrator_finalize, "build_candidate_review_payload", lambda *_, **__: {}
        ),
    ):
        report = orchestrator_finalize.finalize_run(
            deps=_deps(tmp_path, thresholds=thresholds), state=state
        )
    return report, staged


def test_finalize_reports_a_settled_row_and_probes_a_stale_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    stale = _greenhouse_row(lastProbedAt=_ago(72), jobsFound=0)
    fresh = _greenhouse_row("greenhouse:slug:fresh", lastProbedAt=_ago(1))
    staged: dict[str, Any] = {}

    async def fake_batch(rows: list[dict[str, Any]], **_kwargs: Any) -> list[Any]:
        return [(dict(row), True, 6, "", 5) for row in rows]

    monkeypatch.setattr(orchestrator_probe, "_run_probe_batch", fake_batch)

    class Root:
        DEFAULT_APPROVAL_STATE_PATH = tmp_path / "source-approval-state.json"

        def emit_log(self, message: str) -> None:
            return None

        def async_probe_candidate(self, *_args: Any, **_kwargs: Any) -> Any:
            raise AssertionError("the batch stub must replace the real probe")

        def _discovery_report_write_path(self) -> Path:
            return tmp_path / "source-discovery-report.json"

        def save_json_atomic(self, path: Path, payload: Any) -> None:
            return None

        def apply_discovery_approval_to_authority(self, **kwargs: Any) -> Any:
            staged["pending"] = kwargs["pending_rows"]
            approved_rows = [row for row in staged["pending"] if int(row.get("jobsFound") or 0) > 0]
            return (
                {"active": approved_rows, "pending": [], "rejected": []},
                len(approved_rows),
                "json",
            )

    state = DiscoveryRunState(pending_existing=[stale, fresh])
    report = _finalize(tmp_path, state=state, root=Root())[0]

    counters = report["summary"]["pendingReprobe"]
    assert counters["reprobed"] == 1
    assert counters["skippedSettled"] == 1
    assert counters["approved"] == 1
    assert counters["keptPending"] == 0
    assert staged["pending"][0]["jobsFound"] == 6
    assert staged["pending"][0]["probeEvidenceSource"] == AUTO_APPROVAL_REPROBE_EVIDENCE_SOURCE


def test_finalize_counts_a_row_settled_for_an_unusable_shape(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    stale = _greenhouse_row("greenhouse:slug:larian-studios", lastProbedAt=_ago(72))

    async def fake_batch(rows: list[dict[str, Any]], **_kwargs: Any) -> list[Any]:
        return [(dict(row), False, 0, "missing adapter or URL", 5) for row in rows]

    monkeypatch.setattr(orchestrator_probe, "_run_probe_batch", fake_batch)

    class Root:
        DEFAULT_APPROVAL_STATE_PATH = tmp_path / "source-approval-state.json"

        def emit_log(self, message: str) -> None:
            return None

        def async_probe_candidate(self, *_args: Any, **_kwargs: Any) -> Any:
            raise AssertionError("the batch stub must replace the real probe")

        def _discovery_report_write_path(self) -> Path:
            return tmp_path / "source-discovery-report.json"

        def save_json_atomic(self, path: Path, payload: Any) -> None:
            return None

        def apply_discovery_approval_to_authority(self, **kwargs: Any) -> Any:
            return (
                {"active": [], "pending": kwargs["pending_rows"], "rejected": []},
                0,
                "json",
            )

    state = DiscoveryRunState(pending_existing=[stale])
    report = _finalize(tmp_path, state=state, root=Root())[0]

    counters = report["summary"]["pendingReprobe"]
    assert counters["settledUnusable"] == 1
    assert counters["settledRepeatedFailure"] == 0
    assert counters["reprobed"] == 1


def test_finalize_publishes_zero_counters_when_nothing_is_stale(tmp_path: Path) -> None:
    staged: dict[str, Any] = {}

    class Root:
        DEFAULT_APPROVAL_STATE_PATH = tmp_path / "source-approval-state.json"

        def emit_log(self, message: str) -> None:
            return None

        def async_probe_candidate(self, *_args: Any, **_kwargs: Any) -> Any:
            raise AssertionError("no stale row must not probe")

        def _discovery_report_write_path(self) -> Path:
            return tmp_path / "source-discovery-report.json"

        def save_json_atomic(self, path: Path, payload: Any) -> None:
            return None

        def apply_discovery_approval_to_authority(self, **kwargs: Any) -> Any:
            staged["pending"] = kwargs["pending_rows"]
            return ({"active": [], "pending": staged["pending"], "rejected": []}, 0, "json")

    state = DiscoveryRunState(pending_existing=[_greenhouse_row(lastProbedAt=_ago(1))])
    report = _finalize(tmp_path, state=state, root=Root())[0]

    assert report["summary"]["pendingReprobe"] == {
        "reprobed": 0,
        "approved": 0,
        "keptPending": 0,
        "skippedSettled": 1,
        "skippedByReason": {"fresh_evidence": 1},
        "settledUnusable": 0,
        "settledRepeatedFailure": 0,
        "waiting": 0,
        "queuedForNextRun": 0,
        "doneThisRun": 0,
        "estimatedRunsToClear": 0,
        "oldestWaitingAt": "",
        "oldestAgeSeconds": None,
        "deferredByTimeSlice": 0,
        "timeBudgetSeconds": 30.0,
        "timeSliceElapsedMs": 0,
        "timeSliceExhausted": False,
    }


def test_finalize_explicit_pending_count_runs_with_zero_time_budget(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows = [
        _greenhouse_row(f"greenhouse:slug:cap-{index}", lastProbedAt=_ago(72 + index))
        for index in range(5)
    ]

    async def fake_batch(batch_rows: list[dict[str, Any]], **_kwargs: Any) -> list[Any]:
        return [(dict(row), True, 6, "", 5) for row in batch_rows]

    monkeypatch.setattr(orchestrator_probe, "_run_probe_batch", fake_batch)

    class Root:
        DEFAULT_APPROVAL_STATE_PATH = tmp_path / "source-approval-state.json"

        def emit_log(self, message: str) -> None:
            return None

        def async_probe_candidate(self, *_args: Any, **_kwargs: Any) -> Any:
            raise AssertionError("the batch stub must replace the real probe")

        def _discovery_report_write_path(self) -> Path:
            return tmp_path / "source-discovery-report.json"

        def save_json_atomic(self, path: Path, payload: Any) -> None:
            return None

        def apply_discovery_approval_to_authority(self, **kwargs: Any) -> Any:
            return ({"active": [], "pending": kwargs["pending_rows"], "rejected": []}, 0, "json")

    state = DiscoveryRunState(pending_existing=rows)
    report = _finalize(
        tmp_path,
        state=state,
        root=Root(),
        thresholds={"pendingReprobePerRun": 2, "pendingReprobeTimeBudgetSeconds": 0},
    )[0]
    counters = report["summary"]["pendingReprobe"]

    assert counters["doneThisRun"] == 2
    assert counters["waiting"] == 3
    assert counters["estimatedRunsToClear"] == 2
    assert counters["timeBudgetSeconds"] == 0.0
    assert counters["timeSliceExhausted"] is False


def test_finalize_pending_reprobe_time_slice_keeps_leftover_queued(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows = [
        _greenhouse_row(f"greenhouse:slug:board-{index}", lastProbedAt=_ago(72 + index))
        for index in range(60)
    ]

    seen_kwargs: list[dict[str, Any]] = []

    async def fake_batch(batch_rows: list[dict[str, Any]], **kwargs: Any) -> list[Any]:
        seen_kwargs.append(dict(kwargs))
        return [(dict(row), True, 6, "", 5) for row in batch_rows]

    monkeypatch.setattr(orchestrator_probe, "_run_probe_batch", fake_batch)
    ticks = iter([0.0, 0.0, 30.0, 30.0])
    monkeypatch.setattr(orchestrator_finalize, "_monotonic", lambda: next(ticks))

    class Root:
        DEFAULT_APPROVAL_STATE_PATH = tmp_path / "source-approval-state.json"

        def emit_log(self, message: str) -> None:
            return None

        def async_probe_candidate(self, *_args: Any, **_kwargs: Any) -> Any:
            raise AssertionError("the batch stub must replace the real probe")

        def _discovery_report_write_path(self) -> Path:
            return tmp_path / "source-discovery-report.json"

        def save_json_atomic(self, path: Path, payload: Any) -> None:
            return None

        def apply_discovery_approval_to_authority(self, **kwargs: Any) -> Any:
            return ({"active": [], "pending": kwargs["pending_rows"], "rejected": []}, 0, "json")

    state = DiscoveryRunState(pending_existing=rows)
    report = _finalize(tmp_path, state=state, root=Root())[0]
    counters = report["summary"]["pendingReprobe"]

    assert counters["reprobed"] == 40
    assert counters["doneThisRun"] == 40
    assert counters["waiting"] == 20
    assert counters["queuedForNextRun"] == 20
    assert counters["deferredByTimeSlice"] == 20
    assert counters["estimatedRunsToClear"] == 1
    assert counters["timeBudgetSeconds"] == 30.0
    assert counters["timeSliceElapsedMs"] == 30000
    assert counters["timeSliceExhausted"] is True
    assert seen_kwargs[0]["timeout_s"] == 5
    assert orchestrator_finalize._pending_probe_batch_timeout_s(420, 30.0) == 15
    # The 40 oldest rows were probed (indexes 59..20); the oldest waiting row is
    # index 19, whose evidence is 91 hours old at the run timestamp.
    assert counters["oldestWaitingAt"] == _ago(91)
    assert counters["oldestAgeSeconds"] == pytest.approx(91 * 3600.0, abs=0.1)
    leftover = report["summary"]["leftover"]
    assert leftover["remainingCount"] == 20
    assert leftover["clearedThisRun"] == 40
    assert leftover["estimatedRunsToClear"] == 1
    assert leftover["oldestAgeSeconds"] == pytest.approx(91 * 3600.0, abs=0.1)
    assert leftover["byQueue"]["pendingReprobe"]["remainingCount"] == 20
    assert leftover["byQueue"]["patternProbe"]["remainingCount"] == 0
    untouched = [
        row
        for row in state.pending_existing
        if row["lastProbedAt"] in {r["lastProbedAt"] for r in rows}
    ]
    assert len(untouched) == 20
