"""Pipeline finalize publishes coverage and retires failed quarantined rows."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from src import source_registry_io_load as load_module
from src.source_registry_io import load_json_array
from src.source_registry_state import REGISTRY_REASON_FETCH_FAILURE_RETIRE
from tests.helpers.startup_retirement import _dead_static_probe
from tests.test_pipeline_finalize_terminal_harness import _run_finalize

_DEAD_ID = "static:listing_url:https://dead.example/careers"
_STATE_KEY = f"static_source::{_DEAD_ID}"


def test_finalize_reports_coverage_then_retires_a_failed_quarantined_row(
    tmp_path: Path, monkeypatch: Any
) -> None:
    active = [
        {
            "id": _DEAD_ID,
            "name": "Dead (GameDevMap)",
            "adapter": "static",
            "studio": "Dead",
            "listing_url": "https://dead.example/careers",
            "careersUrl": "https://dead.example/careers",
            "enabledByDefault": True,
            "registryState": "active",
        }
    ]
    (tmp_path / "source-registry-active.json").write_text(json.dumps(active), encoding="utf-8")
    (tmp_path / "source-registry-pending.json").write_text("[]", encoding="utf-8")
    (tmp_path / "source-registry-rejected.json").write_text("[]", encoding="utf-8")
    updated_state = {
        _STATE_KEY: {
            "name": _STATE_KEY,
            "lastStatus": "error",
            "consecutiveFailures": 7,
            "lastError": "HTTP 404",
            "lastFailureAt": "2026-06-21T09:30:00+00:00",
            "quarantinedUntilAt": "2026-06-28T09:30:00+00:00",
        }
    }
    error_row = {
        "name": _STATE_KEY,
        "adapter": "static",
        "status": "error",
        "error": "HTTP 404",
        "keptCount": 0,
        "fetchedCount": 0,
    }
    report, _calls, paths, _progress_phase = _run_finalize(
        tmp_path,
        monkeypatch,
        source_reports=[error_row],
        detailed_source_rows=[dict(error_row)],
        source_state_rows={},
        updated_source_state_rows=updated_state,
        provider_probe_fetch_text=_dead_static_probe,
    )
    coverage = report["sourceCoverage"]
    assert coverage["scope"] == "active_registry_read_view"
    assert coverage["activeSourceCount"] == 1
    assert coverage["fetchedOk"] == 0
    assert coverage["failed"] == 1
    assert coverage["skippedByPolicy"] == 0
    assert coverage["preFiltered"] == 0
    assert coverage["reconciled"] is True
    assert report["summary"]["coverageActiveSourceCount"] == 1
    assert report["summary"]["coverageReconciled"] is True

    retirement = report["registryRetirement"]
    assert retirement["requested"] == 1
    assert retirement["retired"] == 1
    assert retirement["retiredSourceIds"] == [_DEAD_ID]
    assert retirement["before"]["activeSourceCount"] == 1
    assert retirement["after"]["activeSourceCount"] == 0
    assert retirement["after"]["hiddenPendingCount"] == 1
    assert retirement["authority"] == "json"

    active_after = load_json_array(paths.output_dir / "source-registry-active.json", [])
    assert active_after == []
    pending_after = load_json_array(paths.pending_registry_path, [])
    assert len(pending_after) == 1
    retired = pending_after[0]
    assert retired["id"] == _DEAD_ID
    assert retired["registryState"] == "pending"
    assert retired["pendingReason"] == REGISTRY_REASON_FETCH_FAILURE_RETIRE
    assert retired["hiddenFromDefault"] is True
    assert retired["retiredBy"] == "jobs_pipeline_finalize"
    assert retired["retirementEvidence"]["consecutiveFailures"] == 7
    assert retired["retirementEvidence"]["retirementThreshold"] == 7


def test_finalize_retirement_reads_each_registry_bucket_once(
    tmp_path: Path, monkeypatch: Any
) -> None:
    active = [
        {
            "id": _DEAD_ID,
            "name": "Dead (GameDevMap)",
            "adapter": "static",
            "studio": "Dead",
            "listing_url": "https://dead.example/careers",
            "careersUrl": "https://dead.example/careers",
            "enabledByDefault": True,
            "registryState": "active",
        }
    ]
    (tmp_path / "source-registry-active.json").write_text(json.dumps(active), encoding="utf-8")
    (tmp_path / "source-registry-pending.json").write_text("[]", encoding="utf-8")
    (tmp_path / "source-registry-rejected.json").write_text("[]", encoding="utf-8")
    updated_state = {
        _STATE_KEY: {
            "name": _STATE_KEY,
            "lastStatus": "error",
            "consecutiveFailures": 7,
            "lastError": "HTTP 404",
            "lastFailureAt": "2026-06-21T09:30:00+00:00",
            "quarantinedUntilAt": "2026-06-28T09:30:00+00:00",
        }
    }
    error_row = {
        "name": _STATE_KEY,
        "adapter": "static",
        "status": "error",
        "error": "HTTP 404",
        "keptCount": 0,
        "fetchedCount": 0,
    }
    read_paths: list[str] = []
    original_bucket_load = load_module._load_json_array_from_storage_checked

    def counting_bucket_load(
        path: Path, fallback: list[dict[str, Any]], **kwargs: Any
    ) -> tuple[list[dict[str, Any]] | None, str]:
        read_paths.append(Path(path).name)
        return original_bucket_load(path, fallback, **kwargs)

    monkeypatch.setattr(load_module, "_load_json_array_from_storage_checked", counting_bucket_load)
    report, _calls, _paths, _progress_phase = _run_finalize(
        tmp_path,
        monkeypatch,
        source_reports=[error_row],
        detailed_source_rows=[dict(error_row)],
        source_state_rows={},
        updated_source_state_rows=updated_state,
        provider_probe_fetch_text=_dead_static_probe,
    )

    assert report["registryRetirement"]["retired"] == 1
    assert sorted(read_paths) == [
        "source-registry-active.json",
        "source-registry-pending.json",
        "source-registry-rejected.json",
    ]


def test_finalize_reports_retired_ids_with_the_active_row_case(
    tmp_path: Path, monkeypatch: Any
) -> None:
    from types import SimpleNamespace

    from src.jobs import fetch_failure_retirement, pipeline_finalize

    upper_id = "static:listing_url:https://Dead.Example/Careers"
    active_row = {
        "id": upper_id,
        "name": "Dead (GameDevMap)",
        "adapter": "static",
        "listing_url": "https://Dead.Example/Careers",
        "careersUrl": "https://Dead.Example/Careers",
        "registryState": "active",
    }
    state = {
        f"static_source::{upper_id}": {
            "lastStatus": "error",
            "consecutiveFailures": 7,
            "lastFailureAt": "2026-12-15T19:00:00+00:00",
        }
    }

    def fake_apply(**kwargs: Any) -> tuple[dict[str, Any], dict[str, Any], str]:
        retired_rows = kwargs["retired_rows"]
        return (
            {"active": [], "pending": retired_rows, "rejected": []},
            {
                "retired": len(retired_rows),
                "matchedSourceIds": [upper_id.lower()],
                "missingActiveIds": [],
            },
            "json",
        )

    monkeypatch.setattr(
        fetch_failure_retirement, "apply_registry_retirement_delta_to_authority", fake_apply
    )
    result = pipeline_finalize._apply_fetch_failure_retirement(
        paths=SimpleNamespace(output_dir=tmp_path, pending_registry_path=tmp_path / "pending.json"),
        view_before={"active": [active_row], "pending": [], "rejected": []},
        active_rows=[active_row],
        report_rows=[
            {
                "name": f"static_source::{upper_id}",
                "adapter": "static",
                "status": "error",
            }
        ],
        source_state_rows=state,
        prior_source_state_rows={},
        circuit_breaker_failures=6,
        circuit_breaker_cooldown_minutes=7 * 24 * 60,
        finished_at="2026-12-15T20:18:24+00:00",
        probe_fetch_text=_dead_static_probe,
    )
    assert result["retired"] == 1
    assert result["retiredSourceIds"] == [upper_id]


def test_finalize_retires_a_provider_derived_static_row_from_its_name_state_row(
    tmp_path: Path, monkeypatch: Any
) -> None:
    lemon_id = "static:listing_url:https://lemonskystudios.bamboohr.com/careers"
    state_key = "Lemon Sky Studios (Sheet)"
    active = [
        {
            "id": lemon_id,
            "name": state_key,
            "adapter": "static",
            "studio": "Lemon Sky Studios",
            "listing_url": "https://lemonskystudios.bamboohr.com/careers",
            "careersUrl": "https://lemonskystudios.bamboohr.com/careers",
            "enabledByDefault": True,
            "registryState": "active",
        }
    ]
    (tmp_path / "source-registry-active.json").write_text(json.dumps(active), encoding="utf-8")
    (tmp_path / "source-registry-pending.json").write_text("[]", encoding="utf-8")
    (tmp_path / "source-registry-rejected.json").write_text("[]", encoding="utf-8")
    prior_state = {
        state_key: {
            "lastStatus": "excluded",
            "consecutiveFailures": 10,
            "lastFailureAt": "2026-06-21T09:30:00+00:00",
            "quarantinedUntilAt": "2026-06-20T09:30:00+00:00",
        }
    }
    updated_state = {
        state_key: {
            **prior_state[state_key],
            "lastStatus": "error",
            "consecutiveFailures": 11,
            "lastError": "timeout",
        }
    }
    detail = {
        "adapter": "bamboohr",
        "name": state_key,
        "sourceId": lemon_id,
        "status": "error",
        "error": "timeout",
        "fetchedCount": 0,
        "keptCount": 0,
    }
    family_row = {
        "name": "bamboohr_sources",
        "adapter": "bamboohr",
        "status": "error",
        "error": "timeout",
        "keptCount": 0,
        "fetchedCount": 0,
        "details": [detail],
    }
    report, _calls, paths, _phase = _run_finalize(
        tmp_path,
        monkeypatch,
        source_reports=[family_row],
        detailed_source_rows=[dict(family_row)],
        source_state_rows=prior_state,
        updated_source_state_rows=updated_state,
        provider_probe_fetch_text=_dead_static_probe,
    )
    coverage = report["sourceCoverage"]
    assert coverage["activeSourceCount"] == 1
    assert coverage["failed"] == 1
    assert coverage["reconciled"] is True
    retirement = report["registryRetirement"]
    assert retirement["retired"] == 1
    assert retirement["retiredSourceIds"] == [lemon_id]
    pending_after = load_json_array(paths.pending_registry_path, [])
    assert len(pending_after) == 1
    retired = pending_after[0]
    assert retired["id"] == lemon_id
    assert retired["pendingReason"] == REGISTRY_REASON_FETCH_FAILURE_RETIRE
    assert retired["retirementEvidence"]["sourceStateKey"] == state_key
    assert retired["retirementEvidence"]["consecutiveFailures"] == 11
    assert load_json_array(paths.output_dir / "source-registry-active.json", []) == []


def test_finalize_marks_coverage_unreconciled_when_registry_view_read_fails(
    tmp_path: Path, monkeypatch: Any
) -> None:
    from src.jobs import pipeline_finalize

    def fail_read(**_kwargs: Any) -> Any:
        raise OSError("registry read failed")

    monkeypatch.setattr(pipeline_finalize, "load_registry_read_view", fail_read)
    report, _calls, _paths, _phase = _run_finalize(tmp_path, monkeypatch)
    coverage = report["sourceCoverage"]
    assert coverage["activeSourceCount"] == 0
    assert coverage["reconciled"] is False
    assert coverage["error"] == "registry read failed"
    assert report["summary"]["coverageReconciled"] is False
    assert report["registryRetirement"]["registryViewError"] == "registry read failed"


def test_finalize_without_registry_files_keeps_an_empty_reconciled_scope(
    tmp_path: Path, monkeypatch: Any
) -> None:
    report, _calls, _paths, _phase = _run_finalize(tmp_path, monkeypatch)
    coverage = report["sourceCoverage"]
    assert coverage["activeSourceCount"] == 0
    assert coverage["accountedSourceCount"] == 0
    assert coverage["reconciled"] is True
    assert report["registryRetirement"]["retired"] == 0
    assert report["registryRetirement"]["authority"] == "unchanged"
