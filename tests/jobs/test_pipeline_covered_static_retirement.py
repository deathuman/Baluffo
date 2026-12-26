"""Startup retirement for static sources prefiltered by provider coverage."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from src.jobs.fetch_failure_retirement import retire_stuck_static_sources
from src.jobs_fetcher import run_pipeline
from src.source_registry_io import load_json_array
from src.source_registry_state import REGISTRY_REASON_FETCH_FAILURE_RETIRE
from tests.helpers.startup_retirement import (
    _NOW,
    _dead_static_probe,
    _provider_active,
    _state_row,
    _static_active,
    _write_registry,
)


def test_start_of_run_retires_prefiltered_covered_static_source(tmp_path: Path) -> None:
    covered = _static_active("https://www.keenswh.com/careers/", "Keen Software House (GameDevMap)")
    provider = _provider_active(
        "greenhouse:slug:kswh", "Keen Software House (Greenhouse)", slug="kswh"
    )
    state_rows = {
        f"static_source::{covered['id']}": _state_row(
            7,
            last_failure_at="2026-12-13T02:00:00+00:00",
            quarantined_until_at="2026-12-16T01:00:00+00:00",
        ),
    }
    paths = _write_registry(
        tmp_path,
        state_rows=state_rows,
        active_rows=[covered, provider],
    )
    calls = {"covered": 0, "provider": 0}

    def covered_loader(**_: object) -> list[dict[str, Any]]:
        calls["covered"] += 1
        raise AssertionError("a prefiltered retired static source was fetched")

    def provider_loader(**_: object) -> list[dict[str, Any]]:
        calls["provider"] += 1
        return []

    report = run_pipeline(
        output_dir=tmp_path,
        run_id="fetch_covered_static_retirement",
        started_at_override=_NOW,
        source_loaders=[
            (f"static_source::{covered['id']}", covered_loader),
            ("greenhouse_boards", provider_loader),
        ],
        fetch_text=_dead_static_probe,
        show_progress=False,
        force_refresh_all=True,
        circuit_breaker_failures=6,
        circuit_breaker_cooldown_minutes=7 * 24 * 60,
    )

    assert calls == {"covered": 0, "provider": 1}
    assert report["summary"]["registryRetiredSourceIds"] == [covered["id"]]
    retirement = report["registryRetirement"]
    assert retirement["startup"]["retired"] == 1
    assert [row["id"] for row in load_json_array(paths["active"], [])] == [provider["id"]]
    pending = load_json_array(paths["pending"], [])
    assert [row["id"] for row in pending] == [covered["id"]]
    assert pending[0]["pendingReason"] == REGISTRY_REASON_FETCH_FAILURE_RETIRE
    assert pending[0]["retiredBy"] == "jobs_pipeline_startup"
    assert pending[0]["retirementEvidence"]["consecutiveFailures"] == 7


def test_startup_keeps_prefiltered_covered_static_with_quarantine_not_ready(
    tmp_path: Path,
) -> None:
    young = _static_active("https://www.keenswh.com/careers/", "Keen Software House (GameDevMap)")
    no_quarantine = _static_active("https://www.play.co/career", "Playco (GameDevMap)")
    keen_provider = _provider_active(
        "greenhouse:slug:kswh", "Keen Software House (Greenhouse)", slug="kswh"
    )
    playco_provider = _provider_active(
        "lever:account:playco", "Playco (Lever)", slug="playco", adapter="lever"
    )
    playco_provider["account"] = "playco"
    state_rows = {
        f"static_source::{young['id']}": _state_row(
            7,
            last_failure_at="2026-12-16T01:00:00+00:00",
            quarantined_until_at="2026-12-20T02:00:00+00:00",
        ),
        f"static_source::{no_quarantine['id']}": {
            "lastStatus": "excluded",
            "consecutiveFailures": 7,
            "lastFailureAt": "2026-12-13T02:00:00+00:00",
            "lastError": "no jobs extracted from source pages",
        },
    }
    paths = _write_registry(
        tmp_path,
        state_rows=state_rows,
        active_rows=[young, no_quarantine, keen_provider, playco_provider],
    )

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
        expect_count=0,
        require_expect_count=True,
        retired_by="jobs_pipeline_startup",
        backup_dir=tmp_path / "backups",
    )

    assert result["summary"]["requested"] == 0
    assert result["summary"]["retired"] == 0
    assert result["skipped"][young["id"]] == "quarantine_open_under_minimum"
    assert result["skipped"][no_quarantine["id"]] == "quarantine_not_open"
    assert load_json_array(paths["pending"], []) == []
    assert {row["id"] for row in load_json_array(paths["active"], [])} == {
        young["id"],
        no_quarantine["id"],
        keen_provider["id"],
        playco_provider["id"],
    }


def test_startup_keeps_prefiltered_covered_static_with_healthy_recent_success(
    tmp_path: Path,
) -> None:
    healthy = _static_active("https://www.keenswh.com/careers/", "Keen Software House (GameDevMap)")
    provider = _provider_active(
        "greenhouse:slug:kswh", "Keen Software House (Greenhouse)", slug="kswh"
    )
    state_rows = {
        f"static_source::{healthy['id']}": {
            "lastStatus": "ok",
            "consecutiveFailures": 0,
            "lastSuccessAt": "2026-12-15T02:00:00+00:00",
        },
    }
    paths = _write_registry(
        tmp_path,
        state_rows=state_rows,
        active_rows=[healthy, provider],
    )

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
        expect_count=0,
        require_expect_count=True,
        retired_by="jobs_pipeline_startup",
        backup_dir=tmp_path / "backups",
    )

    assert result["summary"]["requested"] == 0
    assert result["summary"]["retired"] == 0
    assert result["skipped"][healthy["id"]] == "below_retirement_threshold"
    assert load_json_array(paths["pending"], []) == []
    assert {row["id"] for row in load_json_array(paths["active"], [])} == {
        healthy["id"],
        provider["id"],
    }
