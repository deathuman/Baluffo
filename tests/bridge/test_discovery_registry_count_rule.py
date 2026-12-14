"""The run report and the live summary must count the registry by one rule.

On the live host a run finalized active=3094/pending=864 while the exact summary
read three minutes later said active=3084/pending=874. The same stored rows were
counted twice: once by the run's publish-time tally and once by the registry read
view, which re-derives the split -- identity normalization, the repeated-zero-job
hide, deferred and duplicate labels, and the safe conflict automation -- on every
read.

These tests build rows on each boundary the read view uses and assert the terminal
report carries the same counts the summary serves.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from src.bridge.registry_service import RegistryPaths, RegistryService
from src.source_registry import save_registry_state_atomic
from tests.bridge.test_discovery_service_hardening import _make_service

_NOW = "2026-12-14T18:08:00+00:00"

_PROVIDER = {
    "id": "greenhouse:slug:studio",
    "name": "Studio Provider",
    "studio": "Studio",
    "adapter": "greenhouse",
    "slug": "studio",
    "api_url": "https://boards-api.greenhouse.io/v1/boards/studio/jobs",
    "registryState": "active",
    "candidateState": "live",
    "jobsFound": 4,
}

# A weaker static copy on the provider's host: the read view demotes it to pending.
_STATIC_TWIN = {
    "id": "static:listing_url:https://studio.example/careers",
    "name": "Studio Static",
    "studio": "Studio",
    "adapter": "static",
    "listing_url": "https://studio.example/careers",
    "pages": ["https://studio.example/careers"],
    "registryState": "active",
    "candidateState": "live",
    "jobsFound": 0,
}

# An active row and a pending row flagged as its duplicate. The pending row is
# not a second copy of the active one; the duplicate flag only marks it in the
# summary, so both stay in their own bucket.
_DUPLICATE_ACTIVE = {
    "id": "static:listing_url:https://dup.example/careers",
    "name": "Dup Studio",
    "studio": "Dup",
    "adapter": "static",
    "listing_url": "https://dup.example/careers",
    "pages": ["https://dup.example/careers"],
    "registryState": "active",
    "candidateState": "live",
    "jobsFound": 2,
}
_DUPLICATE_PENDING = {
    "id": "static:listing_url:https://dup-variant.example/careers",
    "name": "Dup Studio Variant",
    "studio": "Dup",
    "adapter": "static",
    "listing_url": "https://dup-variant.example/careers",
    "pages": ["https://dup-variant.example/careers"],
    "registryState": "pending",
    "candidateState": "validated",
    "jobsFound": 1,
    "duplicateOfSourceId": _DUPLICATE_ACTIVE["id"],
}

_DEFERRED_PENDING = {
    "id": "static:listing_url:https://deferred.example/careers",
    "name": "Deferred Studio",
    "studio": "Deferred",
    "adapter": "static",
    "listing_url": "https://deferred.example/careers",
    "pages": ["https://deferred.example/careers"],
    "registryState": "pending",
    "candidateState": "validated",
    "deferred": True,
    "deferReason": "low_evidence",
    "jobsFound": 1,
}

# Repeated zero-job pending row: the read view hides it from the default table.
_HIDDEN_PENDING = {
    "id": "static:listing_url:https://hidden.example/careers",
    "name": "Hidden Studio",
    "studio": "Hidden",
    "adapter": "static",
    "listing_url": "https://hidden.example/careers",
    "pages": ["https://hidden.example/careers"],
    "registryState": "pending",
    "candidateState": "validated",
    "jobsFound": 0,
    "deferCount": 5,
}

# A row the stale-pending re-probe settled this run.
_SETTLED_PENDING = {
    "id": "greenhouse:slug:settled",
    "name": "Settled Studio",
    "studio": "Settled",
    "adapter": "greenhouse",
    "slug": "settled",
    "api_url": "https://boards-api.greenhouse.io/v1/boards/settled/jobs",
    "registryState": "pending",
    "candidateState": "validated",
    "jobsFound": 2,
    "probeEvidenceSource": "pending_reprobe",
    "lastProbedAt": _NOW,
    "lastProbeStatus": "ok",
}


def _paths(tmp_path: Path) -> dict[str, Path]:
    return {
        "active": tmp_path / "source-registry-active.json",
        "pending": tmp_path / "source-registry-pending.json",
        "rejected": tmp_path / "source-registry-rejected.json",
    }


def _reader(tmp_path: Path) -> RegistryService:
    return RegistryService(
        paths=RegistryPaths(**_paths(tmp_path)),
        default_active=[],
        normalize_manual_static=lambda row: row,
        runtime_store_factory=None,
    )


def _write_boundary_state(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    save_registry_state_atomic(
        paths["active"],
        paths["pending"],
        paths["rejected"],
        {
            "active": [dict(_PROVIDER), dict(_STATIC_TWIN), dict(_DUPLICATE_ACTIVE)],
            "pending": [
                dict(_DUPLICATE_PENDING),
                dict(_DEFERRED_PENDING),
                dict(_HIDDEN_PENDING),
                dict(_SETTLED_PENDING),
            ],
            "rejected": [],
        },
    )
    (tmp_path / "source-registry-tombstones.json").write_text("{}", encoding="utf-8")
    (tmp_path / "jobs-source-state.json").write_text("{}", encoding="utf-8")


def _report(
    report_path: Path, *, counts: dict[str, int], status: str = "completed"
) -> dict[str, Any]:
    payload = {
        "runId": "discovery_count_rule",
        "startedAt": "2026-12-14T18:02:43+00:00",
        "finishedAt": _NOW,
        "summary": {},
        "runtime": {
            "autoApproval": {"enabled": False, "approvedCount": 0, "status": "completed"},
            "registryFinalization": {"status": status, **counts},
        },
        "candidates": [],
        "failures": [],
    }
    report_path.write_text(json.dumps(payload), encoding="utf-8")
    return payload


def _service(tmp_path: Path, report_path: Path, reader: RegistryService) -> Any:
    return _make_service(
        tmp_path,
        report_path=report_path,
        now_iso=_NOW,
        load_state=reader.load_state,
        persist_state_and_auto_sync=lambda state, **_kwargs: reader.persist_state(state),
    )


def test_report_counts_match_the_summary_on_boundary_rows(tmp_path: Path) -> None:
    _write_boundary_state(tmp_path)
    reader = _reader(tmp_path)
    report_path = tmp_path / "source-discovery-report.json"
    # The run's publish-time tally: every stored row counted in its own bucket.
    report = _report(report_path, counts={"activeCount": 3, "pendingCount": 4, "rejectedCount": 0})
    service = _service(tmp_path, report_path, reader)

    service._reconcile_terminal_discovery_registry_state(
        run_id=str(report["runId"]),
        finished_at=_NOW,
        report=report,
    )

    exact = reader.get_exact_summary_payload()
    finalization = report["runtime"]["registryFinalization"]
    assert (exact["activeCount"], exact["pendingCount"]) != (3, 4), (
        "the fixture must exercise the read view, not just the stored buckets"
    )
    assert (
        finalization["activeCount"],
        finalization["pendingCount"],
        finalization["rejectedCount"],
    ) == (exact["activeCount"], exact["pendingCount"], exact["rejectedCount"])

    saved = json.loads(report_path.read_text(encoding="utf-8"))
    assert saved["runtime"]["registryFinalization"] == finalization


def test_report_counts_read_the_registry_after_a_merge(tmp_path: Path) -> None:
    _write_boundary_state(tmp_path)
    reader = _reader(tmp_path)
    report_path = tmp_path / "source-discovery-report.json"
    restaged = {
        "id": "static:listing_url:https://restaged.example/careers",
        "name": "Restaged Studio",
        "studio": "Restaged",
        "adapter": "static",
        "listing_url": "https://restaged.example/careers",
        "pages": ["https://restaged.example/careers"],
        "registryState": "pending",
        "candidateState": "validated",
        "jobsFound": 3,
    }
    report = _report(
        report_path,
        counts={"activeCount": 3, "pendingCount": 5, "rejectedCount": 0},
        status="failed",
    )
    report["runtime"]["registryFinalization"]["pendingRows"] = [restaged]
    service = _service(tmp_path, report_path, reader)

    service._reconcile_terminal_discovery_registry_state(
        run_id=str(report["runId"]),
        finished_at=_NOW,
        report=report,
    )

    exact = reader.get_exact_summary_payload()
    finalization = report["runtime"]["registryFinalization"]
    assert (
        finalization["activeCount"],
        finalization["pendingCount"],
        finalization["rejectedCount"],
    ) == (exact["activeCount"], exact["pendingCount"], exact["rejectedCount"])
    assert any(row.get("id") == restaged["id"] for row in reader.load_state()["pending"]), (
        "the restaged row must reach the authority"
    )
