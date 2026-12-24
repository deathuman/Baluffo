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
import time
from pathlib import Path
from typing import Any
from unittest import mock

from src import source_registry as source_registry_module
from src.bridge.registry_service import RegistryPaths, RegistryService
from src.source_discovery import orchestrator_finalize
from src.source_discovery.orchestrator_runtime import DiscoveryRunDeps, DiscoveryRunState
from src.source_registry import (
    load_json_array,
    save_json_atomic,
    save_registry_state_atomic,
)
from src.source_registry_authority_apply import apply_discovery_approval_to_authority
from tests.bridge.test_discovery_service_hardening import _make_service
from tests.helpers.pipeline_service_factory import make_pipeline_service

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

_PARKED_PENDING = {
    "id": "static:listing_url:https://parked.example/careers",
    "name": "Parked Studio",
    "studio": "Parked",
    "adapter": "static",
    "listing_url": "https://parked.example/careers",
    "pages": ["https://parked.example/careers"],
    "registryState": "pending",
    "candidateState": "hidden",
    "pendingReason": "fetch_failure_retire",
    "hiddenFromDefault": True,
    "jobsFound": 0,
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


# Two active static rows on the same host with a parent/child listing path.
# Without fetch evidence both rows have no job counts, so the listing-variant
# automation stays blocked. Fetch source-state evidence (40 kept vs 0 kept) makes
# the weaker variant demotable, moving the split after discovery published.
_STATIC_VARIANT_WINNER = {
    "id": "static:listing_url:https://www.rockstargames.com/careers/openings",
    "name": "Rockstar Games",
    "studio": "Rockstar Games",
    "adapter": "static",
    "listing_url": "https://www.rockstargames.com/careers/openings",
    "pages": ["https://www.rockstargames.com/careers/openings"],
    "registryState": "active",
    "candidateState": "live",
}
_STATIC_VARIANT_LOSER = {
    "id": "static:listing_url:https://www.rockstargames.com/careers",
    "name": "Rockstar Games",
    "studio": "Rockstar Games",
    "adapter": "static",
    "listing_url": "https://www.rockstargames.com/careers",
    "pages": ["https://www.rockstargames.com/careers"],
    "registryState": "active",
    "candidateState": "live",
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
                dict(_PARKED_PENDING),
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

    assert finalization["pendingParkedCount"] == exact["pendingParkedCount"]
    assert finalization["pendingReviewBacklogCount"] == exact["pendingReviewBacklogCount"]
    assert finalization["pendingParkedByReason"]["fetch_failure_retire"] == 1
    assert report["summary"]["pendingParkedCount"] == exact["pendingParkedCount"]
    assert report["summary"]["pendingReviewBacklogCount"] == exact["pendingReviewBacklogCount"]
    assert report["summary"]["pendingCount"] == exact["pendingCount"]

    saved = json.loads(report_path.read_text(encoding="utf-8"))
    assert saved["runtime"]["registryFinalization"] == finalization


def _write_fetch_source_state(tmp_path: Path) -> None:
    evidence = {
        "schemaVersion": 1,
        "sources": {
            _STATIC_VARIANT_WINNER["id"]: {
                "sourceId": _STATIC_VARIANT_WINNER["id"],
                "adapter": "static",
                "listingUrl": _STATIC_VARIANT_WINNER["listing_url"],
                "lastStatus": "ok",
                "lastKeptCount": 40,
                "lastJobsFound": 40,
                "lastRunAt": "2026-12-15T01:17:00+00:00",
                "lastSuccessfulFetchAt": "2026-12-15T01:17:00+00:00",
            },
            _STATIC_VARIANT_LOSER["id"]: {
                "sourceId": _STATIC_VARIANT_LOSER["id"],
                "adapter": "static",
                "listingUrl": _STATIC_VARIANT_LOSER["listing_url"],
                "lastStatus": "ok",
                "lastKeptCount": 0,
                "lastJobsFound": 0,
                "lastRunAt": "2026-12-15T01:17:00+00:00",
                "lastSuccessfulFetchAt": "2026-12-15T01:17:00+00:00",
            },
        },
    }
    (tmp_path / "jobs-source-state.json").write_text(json.dumps(evidence), encoding="utf-8")


def _finalize_worker_run(
    tmp_path: Path, *, active: list[dict[str, Any]], pending: list[dict[str, Any]]
) -> tuple[dict[str, Any], Path]:
    paths = _paths(tmp_path)
    report_path = tmp_path / "source-discovery-report.json"

    class Root:
        DEFAULT_APPROVAL_STATE_PATH = tmp_path / "source-approval-state.json"

        def emit_log(self, message: str) -> None:
            pass

        def async_probe_candidate(self, *_args: Any, **_kwargs: Any) -> Any:
            raise AssertionError("no row must probe in this test")

        def _discovery_report_write_path(self) -> Path:
            return report_path

        def save_json_atomic(self, path: Path, payload: Any) -> None:
            Path(path).write_text(json.dumps(payload), encoding="utf-8")

        def apply_discovery_approval_to_authority(self, **kwargs: Any) -> Any:
            kwargs["active_path"] = paths["active"]
            kwargs["pending_path"] = paths["pending"]
            kwargs["rejected_path"] = paths["rejected"]
            kwargs["save_registry_state_atomic"] = save_registry_state_atomic
            kwargs["save_json_atomic"] = save_json_atomic
            kwargs["load_json_array"] = load_json_array
            return apply_discovery_approval_to_authority(**kwargs)

    deps = DiscoveryRunDeps(
        timeout_s=5,
        top_n=10,
        preset_name="test",
        mode="dynamic",
        include_web_search=False,
        effective_config={"autoApproveHealthyPendingOnComplete": False},
        thresholds={},
        run_id="discovery_counts_at_rest",
        started_at="2026-12-15T00:00:00+00:00",
        run_started_mono=time.perf_counter(),
        fetcher=None,
        top_cap_bypassed=False,
        sheet_static_probe_cap_bypassed=False,
        queue_domain_cap=10,
        queue_adapter_caps={},
        url_patch_manifest_path=tmp_path / "patches.json",
        url_patch_manifest_enabled=False,
    )
    state = DiscoveryRunState(
        active=[dict(row) for row in active],
        pending_existing=[dict(row) for row in pending],
    )
    state.write_progress_report = mock.Mock()  # type: ignore[method-assign]
    with (
        mock.patch.object(orchestrator_finalize, "root", Root()),
        mock.patch.object(orchestrator_finalize, "build_m5_strategic_backlog", lambda **_: {}),
        mock.patch.object(
            orchestrator_finalize, "build_candidate_review_payload", lambda *_, **__: {}
        ),
        mock.patch.object(
            orchestrator_finalize, "_reprobe_stale_pending_rows", lambda **_kwargs: None
        ),
        mock.patch.object(
            source_registry_module,
            "DISCOVERY_CANDIDATES_PATH",
            tmp_path / "source-discovery-candidates.json",
        ),
        mock.patch.object(
            source_registry_module, "M5_STRATEGIC_BACKLOG_PATH", tmp_path / "m5-backlog.json"
        ),
    ):
        report = orchestrator_finalize.finalize_run(deps=deps, state=state)
    return report, report_path


def test_finalize_refresh_writes_read_view_counts_without_a_report_read(
    tmp_path: Path,
) -> None:
    """A pipeline run ends with the stored discovery report on the live read view.

    The worker publish counts the read view with the evidence it has. The fetch
    stage then rewrites the fetch evidence (jobs-source-state.json), the safe
    listing-variant automation demotes a weaker static variant, and the split
    moves. The pipeline's finalisation step writes the live counts into the
    stored report before any report read: the stored report already equals the
    live summary, and the GET-path reconciliation finds nothing to change.
    """
    _write_boundary_state(tmp_path)
    active_rows: list[dict[str, Any]] = [
        dict(_PROVIDER),
        dict(_STATIC_TWIN),
        dict(_DUPLICATE_ACTIVE),
        dict(_STATIC_VARIANT_WINNER),
        dict(_STATIC_VARIANT_LOSER),
    ]
    pending_rows: list[dict[str, Any]] = [
        dict(_DUPLICATE_PENDING),
        dict(_DEFERRED_PENDING),
        dict(_HIDDEN_PENDING),
        dict(_SETTLED_PENDING),
        dict(_PARKED_PENDING),
    ]
    paths = _paths(tmp_path)
    save_registry_state_atomic(
        paths["active"],
        paths["pending"],
        paths["rejected"],
        {"active": active_rows, "pending": pending_rows, "rejected": []},
    )
    reader = _reader(tmp_path)
    report_path = tmp_path / "source-discovery-report.json"

    report, report_path = _finalize_worker_run(tmp_path, active=active_rows, pending=pending_rows)
    publish_exact = reader.get_exact_summary_payload()
    publish_finalization = report["runtime"]["registryFinalization"]
    assert (
        publish_finalization["activeCount"],
        publish_finalization["pendingCount"],
        publish_finalization["rejectedCount"],
    ) == (
        publish_exact["activeCount"],
        publish_exact["pendingCount"],
        publish_exact["rejectedCount"],
    )

    # Fetch source-state evidence lands after discovery published.
    _write_fetch_source_state(tmp_path)
    live_exact = reader.get_exact_summary_payload()
    assert live_exact["activeCount"] == publish_exact["activeCount"] - 1
    assert live_exact["pendingCount"] == publish_exact["pendingCount"] + 1
    assert live_exact["pendingParkedCount"] == publish_exact["pendingParkedCount"] + 1
    assert live_exact["pendingReviewBacklogCount"] == publish_exact["pendingReviewBacklogCount"]
    stored = json.loads(report_path.read_text(encoding="utf-8"))
    assert stored["runtime"]["registryFinalization"]["activeCount"] != live_exact["activeCount"]

    discovery_service = _service(tmp_path, report_path, reader)
    pipeline = make_pipeline_service(
        refresh_discovery_report_counts=discovery_service.refresh_terminal_discovery_report_counts,
    )
    pipeline._finalize_discovery_report_counts()  # noqa: SLF001 - the pipeline step

    stored = json.loads(report_path.read_text(encoding="utf-8"))
    finalization = stored["runtime"]["registryFinalization"]
    assert (
        finalization["activeCount"],
        finalization["pendingCount"],
        finalization["rejectedCount"],
    ) == (
        live_exact["activeCount"],
        live_exact["pendingCount"],
        live_exact["rejectedCount"],
    )
    assert finalization["pendingParkedCount"] == live_exact["pendingParkedCount"]
    assert finalization["pendingReviewBacklogCount"] == live_exact["pendingReviewBacklogCount"]
    assert stored["summary"]["pendingParkedCount"] == live_exact["pendingParkedCount"]
    assert stored["summary"]["pendingReviewBacklogCount"] == live_exact["pendingReviewBacklogCount"]

    # The report-read reconciliation is now a no-op: no persist, no extra sync.
    persisted: list[Any] = []

    def persist_state(state: Any, **_kwargs: Any) -> Any:
        persisted.append(state)
        return state

    service = _make_service(
        tmp_path,
        report_path=report_path,
        now_iso=_NOW,
        load_state=reader.load_state,
        persist_state_and_auto_sync=persist_state,
    )
    _report_after, approved, did_persist = service._reconcile_terminal_discovery_registry_state(  # noqa: SLF001
        run_id=str(stored["runId"]),
        finished_at=str(stored["finishedAt"]),
        report=stored,
    )
    assert approved == 0
    assert did_persist is False
    assert persisted == []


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
