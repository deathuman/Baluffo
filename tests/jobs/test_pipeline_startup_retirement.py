"""Autonomous start-of-run retirement of stuck static sources."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from src.jobs.fetch_failure_retirement import retire_stuck_static_sources
from src.jobs.state_source_records import read_source_state
from src.jobs_fetcher import run_pipeline
from src.source_registry_io import load_json_array
from src.source_registry_state import (
    REGISTRY_REASON_FETCH_FAILURE_RETIRE,
    transition_registry_to_active,
)
from tests.helpers.startup_retirement import (
    _NOW,
    _dead_static_probe,
    _provider_active,
    _state_row,
    _static_active,
    _write_registry,
)


def test_shared_stuck_rule_retires_only_open_24h_static_past_threshold(
    tmp_path: Path,
) -> None:
    stuck = _static_active("https://stuck.example/careers", "Stuck Studio (GameDevMap)")
    six = _static_active("https://six.example/careers", "Six (GameDevMap)")
    young = _static_active("https://young.example/careers", "Young (GameDevMap)")
    expired = _static_active("https://expired.example/careers", "Expired (GameDevMap)")
    missing_failure_time = _static_active("https://unknown.example/careers", "Unknown (GameDevMap)")
    provider = _provider_active("greenhouse:slug:board", "Provider Board (Greenhouse)")
    non_static = {
        "id": "remote_ok:main",
        "name": "Remote OK",
        "adapter": "remote_ok",
        "studio": "Remote OK",
        "enabledByDefault": True,
        "registryState": "active",
    }
    active_rows = [stuck, six, young, expired, missing_failure_time, provider, non_static]
    old_failure = "2026-12-13T02:00:00+00:00"
    open_until = "2026-12-20T02:00:00+00:00"
    state_rows = {
        f"static_source::{stuck['id']}": _state_row(
            11, last_failure_at=old_failure, quarantined_until_at=open_until
        ),
        f"static_source::{six['id']}": _state_row(
            6, last_failure_at=old_failure, quarantined_until_at=open_until
        ),
        f"static_source::{young['id']}": _state_row(
            7,
            last_failure_at="2026-12-16T00:00:00+00:00",
            quarantined_until_at=open_until,
        ),
        f"static_source::{expired['id']}": _state_row(
            7,
            last_failure_at=old_failure,
            quarantined_until_at="2026-12-16T01:00:00+00:00",
        ),
        f"static_source::{missing_failure_time['id']}": {
            "lastStatus": "excluded",
            "consecutiveFailures": 11,
            "quarantinedUntilAt": open_until,
        },
        "Provider Board (Greenhouse)": _state_row(
            10, last_failure_at=old_failure, quarantined_until_at=open_until
        ),
        "Remote OK": _state_row(10, last_failure_at=old_failure, quarantined_until_at=open_until),
    }
    paths = _write_registry(tmp_path, state_rows=state_rows, active_rows=active_rows)
    before_state = read_source_state(paths["state"])

    result = retire_stuck_static_sources(
        active_path=paths["active"],
        pending_path=paths["pending"],
        rejected_path=paths["rejected"],
        state_path=paths["state"],
        source_state_rows=state_rows,
        failures=6,
        cooldown_minutes=7 * 24 * 60,
        now_iso=_NOW,
        apply=True,
        expect_count=1,
        require_expect_count=True,
        retired_by="jobs_pipeline_startup",
        backup_dir=tmp_path / "backups",
    )

    summary = result["summary"]
    assert summary["requested"] == 1
    assert summary["retired"] == 1
    assert summary["retiredSourceIds"] == [stuck["id"]]
    assert summary["after"]["activeSourceCount"] == 6
    assert summary["after"]["hiddenPendingCount"] == 1
    assert summary["policy"]["reason"] == REGISTRY_REASON_FETCH_FAILURE_RETIRE
    assert summary["policy"]["retirementThreshold"] == 7
    assert summary["policy"]["minimumQuarantineMinutes"] == 24 * 60
    assert result["skipped"][six["id"]] == "below_retirement_threshold"
    assert result["skipped"][young["id"]] == "quarantine_open_under_minimum"
    assert result["skipped"][expired["id"]] == "quarantine_not_open"
    assert result["skipped"][missing_failure_time["id"]] == "quarantine_started_at_missing"
    assert result["skipped"][provider["id"]] == "not_static"
    assert result["skipped"][non_static["id"]] == "not_static"

    active_after = load_json_array(paths["active"], [])
    assert {row["id"] for row in active_after} == {
        six["id"],
        young["id"],
        expired["id"],
        missing_failure_time["id"],
        provider["id"],
        non_static["id"],
    }
    pending_after = load_json_array(paths["pending"], [])
    assert [row["id"] for row in pending_after] == [stuck["id"]]
    retired = pending_after[0]
    assert retired["registryState"] == "pending"
    assert retired["pendingReason"] == REGISTRY_REASON_FETCH_FAILURE_RETIRE
    assert retired["retiredReason"] == REGISTRY_REASON_FETCH_FAILURE_RETIRE
    assert retired["candidateState"] == "hidden"
    assert retired["hiddenFromDefault"] is True
    assert retired["enabledByDefault"] is False
    assert retired["retiredAt"] == _NOW
    assert retired["retiredBy"] == "jobs_pipeline_startup"
    assert retired["retirementEvidence"]["consecutiveFailures"] == 11
    assert retired["retirementEvidence"]["retirementThreshold"] == 7
    assert retired["retirementEvidence"]["lastFailureAt"] == old_failure
    assert retired["retirementEvidence"]["quarantinedUntilAt"] == open_until
    assert Path(summary["backupManifest"]).is_file()
    assert read_source_state(paths["state"]) == before_state

    # The normal approve transition clears the hidden/retired blocker.
    restored = transition_registry_to_active(
        retired,
        reason="registry_approve",
        actor="registry_manual_approve",
        at="2026-12-16T03:00:00+00:00",
    )
    assert restored["registryState"] == "active"
    assert restored["candidateState"] == "live"
    assert restored["enabledByDefault"] is True
    assert restored["hiddenFromDefault"] is False

    second = retire_stuck_static_sources(
        active_path=paths["active"],
        pending_path=paths["pending"],
        rejected_path=paths["rejected"],
        state_path=paths["state"],
        source_state_rows=state_rows,
        failures=6,
        cooldown_minutes=7 * 24 * 60,
        now_iso=_NOW,
        apply=True,
        expect_count=0,
        require_expect_count=True,
        retired_by="jobs_pipeline_startup",
        backup_dir=tmp_path / "backups",
    )
    assert second["summary"]["requested"] == 0
    assert second["summary"]["retired"] == 0
    assert second["summary"]["retiredSourceIds"] == []
    assert len(list((tmp_path / "backups").glob("registry-retirement-backup.*.json"))) == 1
    assert [row["id"] for row in load_json_array(paths["pending"], [])] == [stuck["id"]]


def test_start_of_run_retires_stuck_static_before_fetching_and_shows_in_report(
    tmp_path: Path,
) -> None:
    calls = {"dead": 0, "healthy": 0}
    dead = _static_active("https://dead.example/careers", "Dead Studio (GameDevMap)")
    healthy = _static_active("https://healthy.example/careers", "Healthy Studio (GameDevMap)")
    six = _static_active("https://six.example/careers", "Six (GameDevMap)")
    young = _static_active("https://young.example/careers", "Young (GameDevMap)")
    provider = _provider_active("greenhouse:slug:board", "Provider Board (Greenhouse)")
    non_static = {
        "id": "remote_ok:main",
        "name": "Remote OK",
        "adapter": "remote_ok",
        "studio": "Remote OK",
        "enabledByDefault": True,
        "registryState": "active",
    }
    old_failure = "2026-12-13T02:00:00+00:00"
    open_until = "2026-12-20T02:00:00+00:00"
    state_rows = {
        f"static_source::{dead['id']}": _state_row(
            11, last_failure_at=old_failure, quarantined_until_at=open_until
        ),
        f"static_source::{healthy['id']}": {
            "lastStatus": "ok",
            "consecutiveFailures": 0,
            "lastSuccessAt": "2026-12-15T02:00:00+00:00",
        },
        f"static_source::{six['id']}": _state_row(
            6, last_failure_at=old_failure, quarantined_until_at=open_until
        ),
        f"static_source::{young['id']}": _state_row(
            7,
            last_failure_at="2026-12-16T00:00:00+00:00",
            quarantined_until_at=open_until,
        ),
        "Provider Board (Greenhouse)": _state_row(
            10, last_failure_at=old_failure, quarantined_until_at=open_until
        ),
        "Remote OK": _state_row(10, last_failure_at=old_failure, quarantined_until_at=open_until),
    }
    paths = _write_registry(
        tmp_path,
        state_rows=state_rows,
        active_rows=[dead, healthy, six, young, provider, non_static],
    )

    def dead_loader(**_: object) -> list[dict[str, Any]]:
        calls["dead"] += 1
        raise AssertionError("a retired stuck static source was fetched")

    def healthy_loader(**_: object) -> list[dict[str, Any]]:
        calls["healthy"] += 1
        return [
            {
                "title": "Technical Artist",
                "company": "Healthy Studio",
                "city": "Remote",
                "country": "Remote",
                "workType": "Remote",
                "contractType": "Full-time",
                "jobLink": "https://healthy.example/jobs/1",
                "sector": "Game",
                "sourceJobId": "healthy-1",
                "postedAt": "2026-12-15",
            }
        ]

    dead_name = f"static_source::{dead['id']}"
    healthy_name = f"static_source::{healthy['id']}"
    report = run_pipeline(
        output_dir=tmp_path,
        run_id="fetch_startup_retirement",
        started_at_override=_NOW,
        source_loaders=[(dead_name, dead_loader), (healthy_name, healthy_loader)],
        fetch_text=_dead_static_probe,
        show_progress=False,
        force_refresh_all=True,
        circuit_breaker_failures=6,
        circuit_breaker_cooldown_minutes=7 * 24 * 60,
    )

    assert calls == {"dead": 0, "healthy": 1}
    summary = report["summary"]
    assert summary["registryRetiredSourceCount"] == 1
    assert summary["registryRetiredStartupCount"] == 1
    assert summary["registryRetiredFinalizeCount"] == 0
    assert summary["registryRetiredSourceIds"] == [dead["id"]]
    retirement = report["registryRetirement"]
    assert retirement["requested"] == 1
    assert retirement["retired"] == 1
    assert retirement["retiredSourceIds"] == [dead["id"]]
    assert retirement["before"]["activeSourceCount"] == 6
    assert retirement["after"]["activeSourceCount"] == 5
    assert retirement["authority"] == "json"
    assert retirement["startup"]["retired"] == 1
    assert retirement["finalize"]["retired"] == 0
    assert Path(retirement["backupManifest"]).is_file()

    active_after = load_json_array(paths["active"], [])
    assert {row["id"] for row in active_after} == {
        healthy["id"],
        six["id"],
        young["id"],
        provider["id"],
        non_static["id"],
    }
    pending_after = load_json_array(paths["pending"], [])
    assert [row["id"] for row in pending_after] == [dead["id"]]
    retired = pending_after[0]
    assert retired["pendingReason"] == REGISTRY_REASON_FETCH_FAILURE_RETIRE
    assert retired["retiredReason"] == REGISTRY_REASON_FETCH_FAILURE_RETIRE
    assert retired["retiredBy"] == "jobs_pipeline_startup"
    assert retired["retiredAt"] == _NOW
    assert retired["hiddenFromDefault"] is True
    assert retired["retirementEvidence"]["consecutiveFailures"] == 11
    persisted_state = read_source_state(paths["state"])
    dead_state = persisted_state[f"static_source::{dead['id']}"]
    assert dead_state["consecutiveFailures"] == 11
    assert dead_state["lastFailureAt"] == old_failure
    assert dead_state["quarantinedUntilAt"] == open_until
    persisted_summary = json.loads(
        (tmp_path / "jobs-fetch-report-summary.json").read_text(encoding="utf-8")
    )
    assert persisted_summary["summary"]["registryRetiredSourceCount"] == 1
    assert persisted_summary["registryRetirement"]["retiredSourceIds"] == [dead["id"]]

    manifests = list((tmp_path / "backups").glob("registry-retirement-backup.*.json"))
    assert len(manifests) == 1
    manifest_labels = {
        item["label"] for item in json.loads(manifests[0].read_text(encoding="utf-8"))["files"]
    }
    assert {"state", "registry_active", "registry_pending", "registry_rejected"} <= manifest_labels

    second_report = run_pipeline(
        output_dir=tmp_path,
        run_id="fetch_startup_retirement_second",
        started_at_override="2026-12-16T04:00:00+00:00",
        source_loaders=[(healthy_name, healthy_loader)],
        fetch_text=_dead_static_probe,
        show_progress=False,
        force_refresh_all=True,
        circuit_breaker_failures=6,
        circuit_breaker_cooldown_minutes=7 * 24 * 60,
    )
    second_summary = second_report["summary"]
    assert second_summary["registryRetiredSourceCount"] == 0
    assert second_summary["registryRetiredStartupCount"] == 0
    assert second_summary["registryRetiredSourceIds"] == []
    assert second_report["registryRetirement"]["retired"] == 0
    assert [row["id"] for row in load_json_array(paths["pending"], [])] == [dead["id"]]
    assert len(list((tmp_path / "backups").glob("registry-retirement-backup.*.json"))) == 1
