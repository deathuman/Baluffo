"""A discovery publish must store and report the registry view readers show.

On the live host a run finalized active=3097/pending=861 while every registry
reader showed 3084/874. The 13-row difference was the safe auto-heal, which a
read applies and the publish did not. These tests reproduce a registry change
during a run and pin the report counts and the summary the fetch KPIs read.
"""

from __future__ import annotations

import json
import time
import types
from pathlib import Path
from typing import Any, cast
from unittest import mock

from src.bridge.registry_service import RegistryPaths, RegistryService
from src.source_discovery import orchestrator_finalize
from src.source_discovery.orchestrator_runtime import DiscoveryRunDeps, DiscoveryRunState
from src.source_registry import load_json_array, save_json_atomic, save_registry_state_atomic
from src.source_registry_authority_apply import apply_discovery_approval_to_authority
from src.source_registry_identity import source_identity

_NOW = "2026-12-14T13:18:00+00:00"

# A provider board and a weaker static copy on the same host. The read view
# demotes the static copy; the stored rows keep both active.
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
_RUN_PENDING = {
    "id": "static:listing_url:https://other.example/careers",
    "name": "Other Static",
    "studio": "Other",
    "adapter": "static",
    "listing_url": "https://other.example/careers",
    "pages": ["https://other.example/careers"],
    "registryState": "pending",
    "candidateState": "validated",
    "jobsFound": 3,
}


class _JsonAuthorityRuntime:
    def __init__(self) -> None:
        self.store = types.SimpleNamespace(
            get_authority_modes=lambda: {"sourceRegistry": "json"},
        )


def _paths(tmp_path: Path) -> dict[str, Path]:
    return {
        "active": tmp_path / "source-registry-active.json",
        "pending": tmp_path / "source-registry-pending.json",
        "rejected": tmp_path / "source-registry-rejected.json",
    }


def _write_state(
    tmp_path: Path, *, active: list[dict[str, Any]], pending: list[dict[str, Any]]
) -> None:
    paths = _paths(tmp_path)
    save_registry_state_atomic(
        paths["active"],
        paths["pending"],
        paths["rejected"],
        {
            "active": active,
            "pending": pending,
            "rejected": [],
        },
    )
    (tmp_path / "source-registry-tombstones.json").write_text("{}", encoding="utf-8")
    (tmp_path / "jobs-source-state.json").write_text("{}", encoding="utf-8")


def _service(tmp_path: Path) -> RegistryService:
    return RegistryService(
        paths=RegistryPaths(**_paths(tmp_path)),
        default_active=[],
        normalize_manual_static=lambda row: row,
        runtime_store_factory=cast(Any, _JsonAuthorityRuntime),
    )


def _publish(tmp_path: Path, pending_rows: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    paths = _paths(tmp_path)
    state, _approved, _authority = apply_discovery_approval_to_authority(
        active_path=paths["active"],
        pending_path=paths["pending"],
        rejected_path=paths["rejected"],
        pending_rows=pending_rows,
        report={"runId": "discovery_view_1", "summary": {}, "runtime": {}, "candidates": []},
        auto_approve_enabled=False,
        tombstones={},
        approval_state_path=tmp_path / "source-approval-state.json",
        now_iso_fn=lambda: _NOW,
        save_registry_state_atomic=save_registry_state_atomic,
        save_json_atomic=save_json_atomic,
        load_json_array=load_json_array,
    )
    return state


def _ids(rows: list[dict[str, Any]]) -> list[str]:
    return sorted(source_identity(row) for row in rows)


def test_publish_stores_and_reports_the_view_the_summary_reads(tmp_path: Path) -> None:
    _write_state(tmp_path, active=[dict(_PROVIDER), dict(_STATIC_TWIN)], pending=[])
    service = _service(tmp_path)

    published = _publish(tmp_path, [dict(_RUN_PENDING)])

    assert _ids(published["active"]) == [_PROVIDER["id"]]
    assert _ids(published["pending"]) == sorted([str(_STATIC_TWIN["id"]), str(_RUN_PENDING["id"])])
    # The report counts the state this publish returns, so the log line and
    # runtime.registryFinalization carry the same view.
    finalization = {
        "activeCount": len(published["active"]),
        "pendingCount": len(published["pending"]),
        "rejectedCount": len(published["rejected"]),
    }
    assert finalization == {"activeCount": 1, "pendingCount": 2, "rejectedCount": 0}

    # The exports and the summary /ops/fetch-kpis reads show the same counts.
    stored = {
        "active": load_json_array(_paths(tmp_path)["active"], []),
        "pending": load_json_array(_paths(tmp_path)["pending"], []),
    }
    assert _ids(stored["active"]) == [_PROVIDER["id"]]
    assert _ids(stored["pending"]) == sorted([str(_STATIC_TWIN["id"]), str(_RUN_PENDING["id"])])
    cheap = service.get_summary_payload()
    exact = service.get_exact_summary_payload()
    assert (cheap["activeCount"], cheap["pendingCount"]) == (1, 2)
    assert (exact["activeCount"], exact["pendingCount"]) == (1, 2)


def test_mid_run_registry_write_reaches_the_published_view(tmp_path: Path) -> None:
    """The run loaded one active row; a provider lands while it runs."""
    _write_state(tmp_path, active=[dict(_STATIC_TWIN)], pending=[])
    # Simulate the mid-run registry change (a heal or a direct registry write)
    # that makes the static row a weaker duplicate.
    save_json_atomic(_paths(tmp_path)["active"], [dict(_PROVIDER), dict(_STATIC_TWIN)])

    published = _publish(tmp_path, [])

    assert _ids(published["active"]) == [_PROVIDER["id"]]
    assert _ids(published["pending"]) == [_STATIC_TWIN["id"]]
    summary = _service(tmp_path).get_summary_payload()
    assert (summary["activeCount"], summary["pendingCount"]) == (1, 1)


def test_finalize_report_and_log_carry_the_view_counts(tmp_path: Path) -> None:
    """The run report and its finalize line end at the counts readers show."""
    _write_state(tmp_path, active=[dict(_STATIC_TWIN)], pending=[])
    # A provider for the same host lands after the run loaded its snapshot.
    save_json_atomic(_paths(tmp_path)["active"], [dict(_PROVIDER), dict(_STATIC_TWIN)])
    logs: list[str] = []
    report_path = tmp_path / "source-discovery-report.json"
    paths = _paths(tmp_path)

    class Root:
        DEFAULT_APPROVAL_STATE_PATH = tmp_path / "source-approval-state.json"

        def emit_log(self, message: str) -> None:
            logs.append(message)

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
        effective_config={},
        thresholds={},
        run_id="discovery_view_report",
        started_at="2026-12-14T13:15:00+00:00",
        run_started_mono=time.perf_counter(),
        fetcher=None,
        top_cap_bypassed=False,
        sheet_static_probe_cap_bypassed=False,
        queue_domain_cap=10,
        queue_adapter_caps={},
        url_patch_manifest_path=tmp_path / "patches.json",
        url_patch_manifest_enabled=False,
    )
    state = DiscoveryRunState(active=[dict(_STATIC_TWIN)], pending_existing=[])
    state.write_progress_report = mock.Mock()  # type: ignore[method-assign]
    with (
        mock.patch.object(orchestrator_finalize, "root", Root()),
        mock.patch.object(
            orchestrator_finalize.source_registry_module,
            "DISCOVERY_CANDIDATES_PATH",
            tmp_path / "source-discovery-candidates.json",
        ),
        mock.patch.object(
            orchestrator_finalize.source_registry_module,
            "M5_STRATEGIC_BACKLOG_PATH",
            tmp_path / "m5-strategic-backlog.json",
        ),
        mock.patch.object(orchestrator_finalize, "build_m5_strategic_backlog", lambda **_: {}),
        mock.patch.object(
            orchestrator_finalize, "build_candidate_review_payload", lambda *_, **__: {}
        ),
    ):
        report = orchestrator_finalize.finalize_run(deps=deps, state=state)

    finalization = report["runtime"]["registryFinalization"]
    assert finalization["activeCount"] == 1
    assert finalization["pendingCount"] == 1
    assert finalization["status"] == "completed"
    assert any(
        message.startswith("Discovery registry finalization complete: active=1, pending=1")
        for message in logs
    )
    summary = _service(tmp_path).get_summary_payload()
    assert (summary["activeCount"], summary["pendingCount"]) == (1, 1)
