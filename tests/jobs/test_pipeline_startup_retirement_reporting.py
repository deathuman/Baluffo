"""Reporting and live-shaped checks for autonomous static retirement."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from src.bridge.fetch_report_summary import compact_fetch_report_summary_payload
from src.jobs.fetch_failure_retirement import merge_registry_retirement_summaries
from src.jobs.reporting_summary import registry_retirement_summary_fields
from src.jobs.state_source_records import read_source_state
from src.jobs_fetcher import run_pipeline
from src.source_registry_io import load_json_array
from src.source_registry_state import REGISTRY_REASON_FETCH_FAILURE_RETIRE
from tests.helpers.startup_retirement import (
    _NOW,
    _dead_static_probe,
    _state_row,
    _static_active,
    _write_registry,
)


def test_merge_startup_and_finalize_retirement_summary_fields() -> None:
    startup = {
        "requested": 2,
        "retired": 2,
        "retiredSourceIds": ["static:a", "static:b"],
        "skippedReasons": {"below_retirement_threshold": 5},
        "before": {"activeSourceCount": 10},
        "after": {"activeSourceCount": 8},
        "authority": "json",
        "evidenceSample": [{"sourceId": "static:a"}],
        "backupManifest": "/tmp/backup.json",
    }
    finalize = {
        "requested": 1,
        "retired": 1,
        "retiredSourceIds": ["static:c"],
        "skippedReasons": {"not_failed_this_run": 2},
        "before": {"activeSourceCount": 8},
        "after": {"activeSourceCount": 7},
        "authority": "sqlite",
        "evidenceSample": [{"sourceId": "static:c"}],
    }
    merged = merge_registry_retirement_summaries(startup, finalize)
    assert merged["requested"] == 3
    assert merged["retired"] == 3
    assert merged["retiredSourceIds"] == ["static:a", "static:b", "static:c"]
    assert merged["skippedReasons"] == {
        "below_retirement_threshold": 5,
        "not_failed_this_run": 2,
    }
    assert merged["before"]["activeSourceCount"] == 10
    assert merged["after"]["activeSourceCount"] == 7
    assert merged["authority"] == "sqlite"
    assert merged["backupManifest"] == "/tmp/backup.json"
    assert merged["startup"]["retired"] == 2
    assert merged["finalize"]["retired"] == 1
    fields = registry_retirement_summary_fields(merged)
    assert fields == {
        "registryRetiredSourceCount": 3,
        "registryRetiredSourceIds": ["static:a", "static:b", "static:c"],
        "registryRetiredStartupCount": 2,
        "registryRetiredFinalizeCount": 1,
    }
    sidecar = compact_fetch_report_summary_payload(
        {"runId": "run_1", "summary": fields, "registryRetirement": merged}
    )
    assert sidecar["summary"]["registryRetiredSourceCount"] == 3
    assert sidecar["summary"]["registryRetiredSourceIds"] == ["static:a", "static:b", "static:c"]
    assert sidecar["summary"]["registryRetiredStartupCount"] == 2
    assert sidecar["summary"]["registryRetiredFinalizeCount"] == 1
    assert sidecar["registryRetirement"]["retired"] == 3


def test_failed_run_report_keeps_startup_retirement_visible(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from src.jobs import pipeline as pipeline_mod

    dead = _static_active("https://dead.example/careers", "Dead Studio (GameDevMap)")
    state_rows = {
        f"static_source::{dead['id']}": _state_row(
            11,
            last_failure_at="2026-12-13T02:00:00+00:00",
            quarantined_until_at="2026-12-20T02:00:00+00:00",
        )
    }
    paths = _write_registry(tmp_path, state_rows=state_rows, active_rows=[dead])

    def explode(**_kwargs: Any) -> dict[str, Any]:
        raise RuntimeError("forced finalize failure")

    monkeypatch.setattr(pipeline_mod.pipeline_finalize_pkg, "finalize_pipeline_run", explode)
    with pytest.raises(RuntimeError, match="forced finalize failure"):
        run_pipeline(
            output_dir=tmp_path,
            run_id="fetch_startup_retirement_failed",
            started_at_override=_NOW,
            source_loaders=[],
            fetch_text=_dead_static_probe,
            show_progress=False,
            preserve_previous_on_empty=False,
            circuit_breaker_failures=6,
            circuit_breaker_cooldown_minutes=7 * 24 * 60,
        )

    report = json.loads((tmp_path / "jobs-fetch-report.json").read_text(encoding="utf-8"))
    summary = report["summary"]
    assert summary["registryRetiredSourceCount"] == 1
    assert summary["registryRetiredStartupCount"] == 1
    assert summary["registryRetiredFinalizeCount"] == 0
    assert summary["registryRetiredSourceIds"] == [dead["id"]]
    retirement = report["registryRetirement"]
    assert retirement["retired"] == 1
    assert retirement["retiredSourceIds"] == [dead["id"]]
    assert retirement["startup"]["retired"] == 1
    assert retirement["finalize"]["retired"] == 0
    sidecar = json.loads((tmp_path / "jobs-fetch-report-summary.json").read_text(encoding="utf-8"))
    assert sidecar["summary"]["registryRetiredSourceCount"] == 1
    assert sidecar["summary"]["registryRetiredStartupCount"] == 1
    assert sidecar["registryRetirement"]["retiredSourceIds"] == [dead["id"]]
    assert [row["id"] for row in load_json_array(paths["pending"], [])] == [dead["id"]]


def test_setup_failure_after_startup_retirement_keeps_retirement_visible(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from src.jobs import pipeline_run_setup as pipeline_run_setup_mod

    dead = _static_active("https://dead.example/careers", "Dead Studio (GameDevMap)")
    state_rows = {
        f"static_source::{dead['id']}": _state_row(
            11,
            last_failure_at="2026-12-13T02:00:00+00:00",
            quarantined_until_at="2026-12-20T02:00:00+00:00",
        )
    }
    paths = _write_registry(tmp_path, state_rows=state_rows, active_rows=[dead])

    def explode(**_kwargs: Any) -> Any:
        raise RuntimeError("forced setup failure")

    monkeypatch.setattr(pipeline_run_setup_mod.common_social, "load_social_config", explode)
    with pytest.raises(RuntimeError, match="forced setup failure"):
        run_pipeline(
            output_dir=tmp_path,
            run_id="fetch_startup_retirement_setup_failed",
            started_at_override=_NOW,
            source_loaders=[],
            fetch_text=_dead_static_probe,
            show_progress=False,
            preserve_previous_on_empty=False,
            circuit_breaker_failures=6,
            circuit_breaker_cooldown_minutes=7 * 24 * 60,
        )

    report = json.loads((tmp_path / "jobs-fetch-report.json").read_text(encoding="utf-8"))
    summary = report["summary"]
    assert summary["registryRetiredSourceCount"] == 1
    assert summary["registryRetiredStartupCount"] == 1
    assert summary["registryRetiredFinalizeCount"] == 0
    assert summary["registryRetiredSourceIds"] == [dead["id"]]
    assert report["registryRetirement"]["retiredSourceIds"] == [dead["id"]]
    assert [row["id"] for row in load_json_array(paths["pending"], [])] == [dead["id"]]


def test_live_shaped_557_stuck_static_rows_are_retired_by_next_run(tmp_path: Path) -> None:
    old_failure = "2026-12-12T01:22:00+00:00"
    open_until = "2026-12-19T01:24:02+00:00"
    active_rows: list[dict[str, Any]] = []
    state_rows: dict[str, dict[str, Any]] = {}
    for index in range(557):
        url = f"https://live-{index}.example/careers"
        row = _static_active(url, f"Live Studio {index} (GameDevMap)")
        active_rows.append(row)
        state_rows[f"static_source::{row['id']}"] = _state_row(
            11,
            last_failure_at=old_failure,
            quarantined_until_at=open_until,
        )
    paths = _write_registry(tmp_path, state_rows=state_rows, active_rows=active_rows)

    report = run_pipeline(
        output_dir=tmp_path,
        run_id="fetch_live_557_retirement",
        started_at_override=_NOW,
        source_loaders=[],
        fetch_text=_dead_static_probe,
        show_progress=False,
        preserve_previous_on_empty=False,
        circuit_breaker_failures=6,
        circuit_breaker_cooldown_minutes=7 * 24 * 60,
    )

    summary = report["summary"]
    assert summary["activeSourceCount"] == 0
    assert summary["registryRetiredSourceCount"] == 557
    assert summary["registryRetiredStartupCount"] == 557
    assert summary["registryRetiredFinalizeCount"] == 0
    assert len(summary["registryRetiredSourceIds"]) == 557
    assert report["registryRetirement"]["retired"] == 557
    assert report["registryRetirement"]["requested"] == 557
    assert report["registryRetirement"]["after"]["activeSourceCount"] == 0
    assert report["registryRetirement"]["after"]["hiddenPendingCount"] == 557
    assert load_json_array(paths["active"], []) == []
    pending_after = load_json_array(paths["pending"], [])
    assert len(pending_after) == 557
    assert all(row["hiddenFromDefault"] is True for row in pending_after)
    assert all(
        row["pendingReason"] == REGISTRY_REASON_FETCH_FAILURE_RETIRE for row in pending_after
    )
    persisted_state = read_source_state(paths["state"])
    assert set(state_rows) <= set(persisted_state)
    assert all(persisted_state[key]["consecutiveFailures"] == 11 for key in state_rows)
    assert Path(report["registryRetirement"]["backupManifest"]).is_file()
