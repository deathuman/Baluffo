"""Regression tests for one shared registry load per operation."""

from __future__ import annotations

import copy
import gzip
import json
import os
import shutil
import sqlite3
import threading
import time
from contextlib import contextmanager, nullcontext
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

from src import source_registry_io_load as load_module
from src.bridge import registry_service as registry_service_module
from src.bridge.api import BridgeApi
from src.bridge.discovery_service_registry import apply_discovery_auto_approval
from src.bridge.registry_service import RegistryPaths, RegistryService
from src.bridge.registry_tombstones import load_tombstones as load_registry_tombstones
from src.bridge.routes.post_routes_admin import handle_post
from src.bridge.storage_health import close_storage_stores, get_storage_store
from src.bridge.sync_service import SyncService
from src.bridge.sync_state import ACTIVE_SYNC_RUNS, ACTIVE_SYNC_THREADS, SYNC_STATE_LOCK
from src.jobs import pipeline_run_setup
from src.jobs.fetch_failure_retirement import retire_stuck_static_sources
from src.source_registry import load_json_array, save_json_atomic, save_registry_state_atomic
from src.source_registry_authority_apply import (
    apply_discovery_approval_to_authority,
    load_registry_read_view_with_snapshot,
    registry_storage_signature,
)
from src.source_registry_io_journal import _json_journal_record_text
from src.source_registry_read_view import apply_registry_read_view
from src.storage.baluffo_store import DEFAULT_DB_NAME
from tests.bridge.test_discovery_service_hardening import _make_service
from tests.bridge.test_registry_conflict_auto_demote_route import _safe_auto_demote_state
from tests.bridge.test_sync_service import _FakeSourceSync
from tests.helpers.bridge_api import FakeHandler
from tests.helpers.startup_retirement import (
    _NOW as _RETIREMENT_NOW,
)
from tests.helpers.startup_retirement import (
    _dead_static_probe,
    _provider_active,
    _state_row,
    _static_active,
    _write_registry,
)

_ADMIN_NOW = "2026-12-18T12:00:00+00:00"


class _JsonAuthorityStore:
    def __init__(self) -> None:
        self.store = SimpleNamespace(
            get_authority_modes=lambda: {"sourceRegistry": "json"},
            set_authority_mode=lambda *_args, **_kwargs: None,
        )


def _paths(root: Path) -> dict[str, Path]:
    return {
        "active": root / "source-registry-active.json",
        "pending": root / "source-registry-pending.json",
        "rejected": root / "source-registry-rejected.json",
    }


def _write_state(root: Path, state: dict[str, list[dict[str, Any]]]) -> dict[str, Path]:
    paths = _paths(root)
    for bucket, path in paths.items():
        path.write_text(json.dumps(state.get(bucket, []), ensure_ascii=False), encoding="utf-8")
    (root / "source-registry-tombstones.json").write_text("{}", encoding="utf-8")
    (root / "jobs-source-state.json").write_text("{}", encoding="utf-8")
    return paths


def _service(root: Path) -> RegistryService:
    return RegistryService(
        paths=RegistryPaths(**_paths(root)),
        default_active=[],
        normalize_manual_static=lambda row: row,
        runtime_store_factory=cast(Any, _JsonAuthorityStore),
    )


def _bridge_api(service: RegistryService, root: Path) -> BridgeApi:
    api = BridgeApi(
        runtime_config=None,
        DISCOVERY_REPORT_PATH=root / "source-discovery-report.json",
        JOBS_FETCH_REPORT_PATH=root / "jobs-fetch-report.json",
        APPROVAL_STATE_PATH=root / "source-approval-state.json",
        DISCOVERY_LOG_PATH=root / "source-discovery.log",
        FETCHER_LOG_PATH=root / "fetcher.log",
        STARTUP_METRICS_PATH=root / "startup-metrics.json",
        registry=service,
        persist_state_and_auto_sync=lambda state, *, reason: service.persist_state(state),
        now_iso=lambda: _ADMIN_NOW,
    )
    return api


def _post(api: Any, path: str, payload: dict[str, Any]) -> dict[str, Any]:
    handler = FakeHandler()
    assert handle_post(handler, api=api, path=path, payload=payload) is True
    result: dict[str, Any] = handler.sent[-1]["payload"]
    return result


def test_load_state_shares_sidecar_tombstone_and_source_state_reads(
    tmp_path: Path, monkeypatch: Any
) -> None:
    paths = _write_state(
        tmp_path,
        {
            "active": [{"id": "active-1", "name": "Active", "adapter": "static"}],
            "pending": [{"id": "pending-1", "name": "Pending", "adapter": "static"}],
            "rejected": [],
        },
    )
    service = _service(tmp_path)
    sidecar_reads: list[Path] = []
    tombstone_reads: list[Path] = []
    source_state_reads: list[Path] = []
    bucket_reads: list[str] = []

    original_bucket_load = load_module._load_json_array_from_storage_checked

    def counting_bucket_load(
        path: Path, fallback: list[dict[str, Any]], **kwargs: Any
    ) -> tuple[list[dict[str, Any]] | None, str]:
        bucket_reads.append(Path(path).name)
        return original_bucket_load(path, fallback, **kwargs)

    monkeypatch.setattr(load_module, "_load_json_array_from_storage_checked", counting_bucket_load)
    original_object_load = load_module._load_json_object_from_storage_checked

    def counting_object_load(path: Path, fallback: dict[str, Any]) -> tuple[dict[str, Any], str]:
        if Path(path).name.startswith("source-registry-metadata"):
            sidecar_reads.append(Path(path))
        return original_object_load(path, fallback)

    monkeypatch.setattr(load_module, "_load_json_object_from_storage_checked", counting_object_load)
    original_tombstones = registry_service_module.load_registry_tombstones

    def counting_tombstones(path: Path) -> dict[str, dict[str, Any]]:
        if Path(path).name == "source-registry-tombstones.json":
            tombstone_reads.append(Path(path))
        return original_tombstones(path)

    monkeypatch.setattr(registry_service_module, "load_registry_tombstones", counting_tombstones)
    original_load_object = registry_service_module.load_json_object

    def counting_load_object(path: Path, default: Any) -> dict[str, Any]:
        if Path(path).name == "jobs-source-state.json":
            source_state_reads.append(Path(path))
        return original_load_object(path, default)

    monkeypatch.setattr(registry_service_module, "load_json_object", counting_load_object)

    operation = service.operation() if hasattr(service, "operation") else nullcontext()
    with operation:
        first = service.load_state()
        second = service.load_state()
        state_with_source, source_payload = service.load_state_with_source_state()
        summary = service.get_summary_payload()

    assert first == second == state_with_source
    assert source_payload == {}
    assert summary["activeCount"] == 1
    assert len(sidecar_reads) == 1
    assert len(tombstone_reads) == 1
    assert len(source_state_reads) == 1
    assert sorted(bucket_reads) == [
        "source-registry-active.json",
        "source-registry-pending.json",
        "source-registry-rejected.json",
    ]
    assert paths["active"].exists()


def test_admin_approve_route_loads_compares_and_saves_once(
    tmp_path: Path, monkeypatch: Any
) -> None:
    _write_state(
        tmp_path,
        {
            "active": [
                {
                    "id": "static:active",
                    "name": "Active",
                    "adapter": "static",
                    "registryState": "active",
                }
            ],
            "pending": [
                {
                    "id": "static:pending",
                    "name": "Pending",
                    "adapter": "static",
                    "registryState": "pending",
                    "jobsFound": 3,
                }
            ],
            "rejected": [],
        },
    )
    service = _service(tmp_path)
    api = _bridge_api(service, tmp_path)
    bucket_reads: list[Path] = []
    original_bucket_load = load_module._load_json_array_from_storage_checked

    def counting_bucket_load(
        path: Path, fallback: list[dict[str, Any]], **kwargs: Any
    ) -> tuple[list[dict[str, Any]] | None, str]:
        bucket_reads.append(Path(path))
        return original_bucket_load(path, fallback, **kwargs)

    monkeypatch.setattr(load_module, "_load_json_array_from_storage_checked", counting_bucket_load)
    saves: list[int] = []
    original_save = registry_service_module.save_registry_state_atomic

    def counting_save(*args: Any, **kwargs: Any) -> None:
        saves.append(1)
        original_save(*args, **kwargs)

    monkeypatch.setattr(registry_service_module, "save_registry_state_atomic", counting_save)

    payload = _post(api, "/registry/approve", {"ids": ["static:pending"]})

    assert payload["approved"] == 1
    assert len(bucket_reads) == 3
    assert len(saves) == 1


def test_terminal_reconcile_does_not_hold_lock_during_read_or_plan(
    tmp_path: Path, monkeypatch: Any
) -> None:
    report_path = tmp_path / "source-discovery-report.json"
    now = "2026-12-18T12:00:00+00:00"
    report = {
        "runId": "discovery_lock_scope",
        "startedAt": "2026-12-18T11:55:00+00:00",
        "finishedAt": now,
        "summary": {},
        "runtime": {
            "autoApproval": {"enabled": False, "approvedCount": 0, "status": "completed"},
            "registryFinalization": {
                "status": "failed",
                "pendingCount": 1,
                "pendingRows": [
                    {
                        "id": "static:listing_url:https://new.example/careers",
                        "name": "New Studio",
                        "adapter": "static",
                        "studio": "New",
                        "listing_url": "https://new.example/careers",
                        "registryState": "pending",
                    }
                ],
            },
        },
        "candidates": [],
        "failures": [],
    }
    state: dict[str, list[dict[str, Any]]] = {
        "active": [{"id": "static:active", "name": "Active", "adapter": "static"}],
        "pending": [],
        "rejected": [],
    }
    lock_state: dict[str, Any] = {"held": False, "entries": 0, "violations": []}

    @contextmanager
    def recording_lock(*_args: Any, **_kwargs: Any):
        lock_state["entries"] += 1
        lock_state["held"] = True
        try:
            yield
        finally:
            lock_state["held"] = False

    monkeypatch.setattr(
        "src.bridge.discovery_service_registry.source_registry_write_lock", recording_lock
    )
    real_auto_approval = apply_discovery_auto_approval

    def slow_auto_approval(*args: Any, **kwargs: Any) -> Any:
        if lock_state["held"]:
            lock_state["violations"].append("plan")
        time.sleep(0.005)
        return real_auto_approval(*args, **kwargs)

    monkeypatch.setattr(
        "src.bridge.discovery_service_registry.apply_discovery_auto_approval", slow_auto_approval
    )

    def load_state() -> dict[str, list[dict[str, Any]]]:
        if lock_state["held"]:
            lock_state["violations"].append("load")
        return copy.deepcopy(state)

    persisted: list[dict[str, Any]] = []

    def persist_state(
        next_state: dict[str, list[dict[str, Any]]], **_kwargs: Any
    ) -> dict[str, Any]:
        persisted.append(copy.deepcopy(next_state))
        return next_state

    service = _make_service(
        tmp_path,
        report_path=report_path,
        now_iso=now,
        load_state=load_state,
        persist_state_and_auto_sync=persist_state,
    )
    service._reconcile_terminal_discovery_registry_state(  # noqa: SLF001
        run_id=str(report["runId"]), finished_at=now, report=report
    )

    assert len(persisted) == 1
    assert lock_state["entries"] >= 1
    assert lock_state["violations"] == []


def test_discovery_publish_reuses_shared_current_state(tmp_path: Path) -> None:
    paths = _write_state(
        tmp_path,
        {
            "active": [
                {
                    "id": "greenhouse:slug:studio",
                    "name": "Studio (Greenhouse)",
                    "adapter": "greenhouse",
                    "slug": "studio",
                    "api_url": "https://boards-api.greenhouse.io/v1/boards/studio/jobs",
                    "registryState": "active",
                }
            ],
            "pending": [],
            "rejected": [],
        },
    )
    shared_state = {
        "active": load_json_array(paths["active"], []),
        "pending": load_json_array(paths["pending"], []),
        "rejected": load_json_array(paths["rejected"], []),
    }
    signature = registry_storage_signature(paths["active"], paths["pending"], paths["rejected"])
    loaded: list[Path] = []

    def counting_loader(
        path: Path, default: list[dict[str, Any]] | None = None, **kwargs: Any
    ) -> Any:
        loaded.append(Path(path))
        return load_json_array(path, default, **kwargs)

    state, approved, authority = apply_discovery_approval_to_authority(
        active_path=paths["active"],
        pending_path=paths["pending"],
        rejected_path=paths["rejected"],
        pending_rows=[
            {
                "id": "static:listing_url:https://new.example/careers",
                "name": "New Studio",
                "adapter": "static",
                "studio": "New",
                "listing_url": "https://new.example/careers",
                "registryState": "pending",
            }
        ],
        report={"runId": "shared_state_publish", "summary": {}, "runtime": {}, "candidates": []},
        auto_approve_enabled=False,
        tombstones={},
        approval_state_path=tmp_path / "source-approval-state.json",
        now_iso_fn=lambda: _ADMIN_NOW,
        save_registry_state_atomic=save_registry_state_atomic,
        save_json_atomic=save_json_atomic,
        load_json_array=counting_loader,
        current_state=shared_state,
        current_state_signature=signature,
    )

    assert approved == 0
    assert authority == "json"
    assert [row["id"] for row in state["pending"]] == [
        "static:listing_url:https://new.example/careers"
    ]
    assert loaded == []


def test_retirement_reuses_read_view_snapshot_and_refreshes_from_applied_state(
    tmp_path: Path, monkeypatch: Any
) -> None:
    stuck = _static_active("https://stuck.example/careers", "Stuck Studio (GameDevMap)")
    provider = _provider_active("greenhouse:slug:board", "Provider Board (Greenhouse)")
    state_rows = {
        f"static_source::{stuck['id']}": _state_row(
            11,
            last_failure_at="2026-12-13T02:00:00+00:00",
            quarantined_until_at="2026-12-20T02:00:00+00:00",
        )
    }
    paths = _write_registry(tmp_path, state_rows=state_rows, active_rows=[stuck, provider])
    bucket_reads: list[Path] = []
    original_bucket_load = load_module._load_json_array_from_storage_checked

    def counting_bucket_load(
        path: Path, fallback: list[dict[str, Any]], **kwargs: Any
    ) -> tuple[list[dict[str, Any]] | None, str]:
        bucket_reads.append(Path(path))
        return original_bucket_load(path, fallback, **kwargs)

    monkeypatch.setattr(load_module, "_load_json_array_from_storage_checked", counting_bucket_load)
    applied: dict[str, Any] = {}
    result = retire_stuck_static_sources(
        active_path=paths["active"],
        pending_path=paths["pending"],
        rejected_path=paths["rejected"],
        state_path=paths["state"],
        source_state_rows=state_rows,
        failures=6,
        cooldown_minutes=7 * 24 * 60,
        now_iso=_RETIREMENT_NOW,
        apply=True,
        retired_by="jobs_pipeline_startup",
        backup_dir=tmp_path / "backups",
        applied_state_out=applied,
        probe_fetch_text=_dead_static_probe,
    )

    assert result["summary"]["retired"] == 1
    assert len(bucket_reads) == 3
    assert [row["id"] for row in applied["state"]["active"]] == [provider["id"]]

    second_dir = tmp_path / "startup"
    second_dir.mkdir()
    placeholder = {
        "id": "greenhouse:slug:examplestudio",
        "name": "Example Studio GmbH (Greenhouse)",
        "studio": "Example Studio GmbH",
        "slug": "examplestudio",
        "adapter": "greenhouse",
        "careersUrl": "https://boards.greenhouse.io/examplestudio",
        "registryState": "active",
    }
    startup_paths = _write_registry(
        second_dir, state_rows=state_rows, active_rows=[stuck, provider, placeholder]
    )
    refreshed: list[list[dict[str, Any]]] = []
    startup = pipeline_run_setup._retire_stuck_static_at_startup(  # noqa: SLF001
        active_path=startup_paths["active"],
        pending_path=startup_paths["pending"],
        rejected_path=startup_paths["rejected"],
        state_path=startup_paths["state"],
        source_state_rows=state_rows,
        circuit_breaker_failures=6,
        circuit_breaker_cooldown_minutes=7 * 24 * 60,
        started_at=_RETIREMENT_NOW,
        refresh_runtime_registry=lambda rows: refreshed.append(list(rows)),
        probe_fetch_text=_dead_static_probe,
    )
    assert startup["retired"] == 1
    assert len(refreshed) == 1
    assert [row["id"] for row in refreshed[0]] == [provider["id"]]


def test_summary_loads_sidecar_once_and_caches_json_review_index(
    tmp_path: Path, monkeypatch: Any
) -> None:
    paths = _paths(tmp_path)
    save_registry_state_atomic(
        paths["active"],
        paths["pending"],
        paths["rejected"],
        {
            "active": [{"id": "active-1", "name": "Active", "adapter": "static"}],
            "pending": [
                {
                    "id": "pending-1",
                    "name": "Pending",
                    "adapter": "static",
                    "pendingReason": "duplicate source",
                    "registryState": "pending",
                }
            ],
            "rejected": [],
        },
    )
    (tmp_path / "source-registry-tombstones.json").write_text("{}", encoding="utf-8")
    (tmp_path / "jobs-source-state.json").write_text("{}", encoding="utf-8")
    service = _service(tmp_path)
    sidecar_reads: list[Path] = []
    original_object_load = load_module._load_json_object_from_storage_checked

    def counting_object_load(path: Path, fallback: dict[str, Any]) -> tuple[dict[str, Any], str]:
        if Path(path).name.startswith("source-registry-metadata"):
            sidecar_reads.append(Path(path))
        return original_object_load(path, fallback)

    monkeypatch.setattr(load_module, "_load_json_object_from_storage_checked", counting_object_load)

    service.get_summary_payload()
    assert len(sidecar_reads) == 1
    sidecar_reads.clear()
    service.get_exact_summary_payload()
    assert len(sidecar_reads) == 1

    builds: list[int] = []
    original_build = registry_service_module.build_pending_review_index

    def counting_build(state: dict[str, list[dict[str, Any]]]) -> Any:
        builds.append(1)
        return original_build(state)

    monkeypatch.setattr(registry_service_module, "build_pending_review_index", counting_build)
    first = service.get_compact_table_payload(buckets=["pending"], limit_per_bucket=10)
    second = service.get_compact_table_payload(buckets=["pending"], limit_per_bucket=10)
    assert first["summary"]["pendingCount"] == second["summary"]["pendingCount"]
    assert len(builds) == 1


def test_conflict_auto_demote_route_reads_source_state_once(
    tmp_path: Path, monkeypatch: Any
) -> None:
    service = _service(tmp_path)
    service.persist_state(_safe_auto_demote_state())
    api = _bridge_api(service, tmp_path)
    reads: list[Path] = []
    original_load_object = registry_service_module.load_json_object

    def counting_service_object(path: Path, default: Any) -> dict[str, Any]:
        if Path(path).name == "jobs-source-state.json":
            reads.append(Path(path))
        return original_load_object(path, default)

    monkeypatch.setattr(registry_service_module, "load_json_object", counting_service_object)
    api.load_json_object = counting_service_object

    payload = _post(
        api,
        "/registry/conflicts/auto-demote-safe",
        {"action": "auto_demote_same_adapter_provider_alias", "ids": []},
    )

    assert payload["ok"] is True
    assert len(reads) == 1


def test_sync_pull_summarizes_without_second_registry_load(tmp_path: Path) -> None:
    with SYNC_STATE_LOCK:
        ACTIVE_SYNC_RUNS.clear()
        ACTIVE_SYNC_THREADS.clear()
    source_sync = _FakeSourceSync()
    local_state = {
        "active": [{"adapter": "static", "listing_url": "https://local.example/jobs"}],
        "pending": [],
        "rejected": [],
    }
    load_calls: list[int] = []
    summarized: list[dict[str, Any]] = []

    def load_state() -> dict[str, list[dict[str, Any]]]:
        load_calls.append(1)
        return copy.deepcopy(local_state)

    def persist_state(state: dict[str, list[dict[str, Any]]]) -> dict[str, list[dict[str, Any]]]:
        return copy.deepcopy(state)

    def summarize_state(state: dict[str, list[dict[str, Any]]]) -> dict[str, int]:
        summarized.append(copy.deepcopy(state))
        return {
            "activeCount": len(state["active"]),
            "pendingCount": len(state["pending"]),
            "rejectedCount": len(state["rejected"]),
        }

    service = SyncService(
        data_dir=tmp_path,
        source_sync=source_sync,
        bridge_log=lambda level, message, **fields: None,
        load_state=load_state,
        persist_state=persist_state,
        summarize_state=summarize_state,
        ops_state_lock=threading.RLock(),
        get_security_defaults=lambda: {"github_app_enabled_default": True},
    )
    service.update_saved_sync_settings({"enabled": True})
    result = service.sync_pull_sources()

    assert result["ok"] is True
    assert len(load_calls) == 1
    assert summarized
    assert [row["listing_url"] for row in summarized[-1]["active"]] == ["https://a.com/jobs"]


def test_sqlite_mismatch_repairs_export_without_loading_json_content(
    tmp_path: Path, monkeypatch: Any
) -> None:
    active_path = tmp_path / "source-registry-active.json"
    pending_path = tmp_path / "source-registry-pending.json"
    rejected_path = tmp_path / "source-registry-rejected.json"
    try:
        store = get_storage_store(tmp_path)
        service = RegistryService(
            paths=RegistryPaths(
                active=active_path,
                pending=pending_path,
                rejected=rejected_path,
            ),
            default_active=[{"id": "a", "name": "Active", "adapter": "static"}],
            normalize_manual_static=lambda row: row,
        )
        service.load_state()
        save_json_atomic(
            active_path,
            [{"id": "json-only", "name": "JSON", "adapter": "static"}],
        )
        json_loads: list[int] = []
        original_json_load = service._load_json_state_normalized

        def counting_json_load() -> dict[str, list[dict[str, Any]]]:
            json_loads.append(1)
            return original_json_load()

        monkeypatch.setattr(service, "_load_json_state_normalized", counting_json_load)
        state = service.load_state()

        assert store.get_authority_modes()["sourceRegistry"] == "sqlite"
        assert [row["id"] for row in state["active"]] == ["a"]
        assert [row["id"] for row in load_json_array(active_path, [])] == ["a"]
        assert json_loads == []
    finally:
        close_storage_stores()


def test_save_state_creates_absent_rejected_bucket_with_cached_snapshot(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    active_row = {"id": "active-1", "name": "Active", "adapter": "static"}
    paths["active"].write_text(json.dumps([active_row]), encoding="utf-8")
    paths["pending"].write_text("[]", encoding="utf-8")
    rejected_cache: dict[str, Any] = {}
    assert load_json_array(paths["rejected"], [], storage_cache=rejected_cache) == []
    assert rejected_cache["status"] == "absent"
    save_registry_state_atomic(
        paths["active"],
        paths["pending"],
        paths["rejected"],
        {"active": [active_row], "pending": [], "rejected": []},
        storage_snapshot={"rejected": rejected_cache},
    )
    assert list(tmp_path.glob("source-registry-rejected*"))


def _write_gzip_json(path: Path, payload: Any) -> None:
    path.write_bytes(gzip.compress(json.dumps(payload, ensure_ascii=False).encode("utf-8")))


def _file_only_snapshot_matches(
    copy_dir: Path,
) -> tuple[dict[str, list[dict[str, Any]]], str, dict[str, Any]]:
    paths = _paths(copy_dir)
    before = sorted(path.name for path in copy_dir.iterdir())
    view, authority, snapshot = load_registry_read_view_with_snapshot(
        active_path=paths["active"],
        pending_path=paths["pending"],
        rejected_path=paths["rejected"],
    )
    assert authority == "json"
    assert snapshot["generation"] is None
    assert snapshot["current"] == {
        bucket: load_json_array(paths[bucket], []) for bucket in ("active", "pending", "rejected")
    }
    assert snapshot["tombstones"] == load_registry_tombstones(
        copy_dir / "source-registry-tombstones.json"
    )
    assert view == apply_registry_read_view(snapshot["current"], snapshot["source_state_payload"])
    after = sorted(path.name for path in copy_dir.iterdir())
    assert after == before
    assert not any(name.startswith(DEFAULT_DB_NAME) for name in after)
    assert not any("authority" in name.lower() for name in after)
    return view, authority, snapshot


def test_authority_snapshot_without_database(tmp_path: Path) -> None:
    family = tmp_path / "family"
    family.mkdir()
    active_row = {
        "id": "static:listing_url:https://gzip.example/careers",
        "name": "Gzip Active",
        "adapter": "static",
        "registryState": "active",
    }
    _write_gzip_json(family / "source-registry-active.json.gz", [active_row])
    metadata = {active_row["id"]: {"listing_url": "https://gzip.example/careers"}}
    _write_gzip_json(family / "source-registry-metadata.json.gz", metadata)
    stale_pending = {
        "id": "static:listing_url:https://stale.example/careers",
        "name": "Stale Pending",
        "adapter": "static",
        "registryState": "pending",
    }
    live_pending = {
        "id": "static:listing_url:https://live.example/careers",
        "name": "Live Pending",
        "adapter": "static",
        "registryState": "pending",
        "pendingReason": "discovery_candidate",
    }
    _write_gzip_json(family / "source-registry-pending.json.gz", [stale_pending])
    journal_path = family / "source-registry-pending.jsonl"
    journal_path.write_text(_json_journal_record_text([live_pending]), encoding="utf-8")
    rejected_row = {
        "id": "static:listing_url:https://base.example/careers",
        "name": "Base Rejected",
        "adapter": "static",
        "registryState": "rejected",
    }
    (family / "source-registry-rejected.json").write_text(
        json.dumps([rejected_row]), encoding="utf-8"
    )
    (family / "source-registry-tombstones.json").write_text(
        json.dumps(
            {
                "Deleted:One": {
                    "sourceId": "Deleted:One",
                    "deletedAt": "2026-12-01T00:00:00+00:00",
                    "deletedBy": "registry_manual_delete",
                    "reason": "registry_delete",
                    "bucket": "pending",
                    "source": {"id": "Deleted:One", "name": "Deleted", "adapter": "static"},
                }
            }
        ),
        encoding="utf-8",
    )

    copy_dir = tmp_path / "copied"
    shutil.copytree(family, copy_dir)
    os.utime(copy_dir / "source-registry-pending.json.gz", (1000, 1000))
    os.utime(copy_dir / "source-registry-pending.jsonl", (2000, 2000))

    view, _authority, snapshot = _file_only_snapshot_matches(copy_dir)

    assert [row["id"] for row in snapshot["current"]["active"]] == [active_row["id"]]
    assert snapshot["current"]["active"][0]["listing_url"] == "https://gzip.example/careers"
    assert [row["id"] for row in snapshot["current"]["pending"]] == [live_pending["id"]]
    assert [row["id"] for row in snapshot["current"]["rejected"]] == [rejected_row["id"]]
    assert "deleted:one" in snapshot["tombstones"]
    assert view["active"][0]["id"] == active_row["id"]

    missing_dir = tmp_path / "missing"
    missing_dir.mkdir()
    missing_paths = _paths(missing_dir)
    missing_view, missing_authority, missing_snapshot = load_registry_read_view_with_snapshot(
        active_path=missing_paths["active"],
        pending_path=missing_paths["pending"],
        rejected_path=missing_paths["rejected"],
    )
    assert missing_view == {"active": [], "pending": [], "rejected": []}
    assert missing_authority == "json"
    assert missing_snapshot["generation"] is None
    assert missing_snapshot["tombstones"] == {}
    assert list(missing_dir.iterdir()) == []

    proof_input = os.environ.get("BALUFFO_PROOF_INPUT")
    if proof_input:
        source_dir = Path(proof_input).expanduser().resolve()
        assert source_dir.is_dir()
        db_path = source_dir / DEFAULT_DB_NAME
        assert db_path.is_file()
        connection = sqlite3.connect(f"{db_path.as_uri()}?mode=ro", uri=True)
        try:
            row = connection.execute(
                "SELECT current_generation FROM source_registry_state WHERE id = 1"
            ).fetchone()
        finally:
            connection.close()
        assert row and str(row[0] or "").strip()
        proof_dir = tmp_path / "proof-input-copy"
        proof_dir.mkdir()
        for base in (
            "source-registry-active",
            "source-registry-pending",
            "source-registry-rejected",
            "source-registry-tombstones",
            "source-registry-metadata",
        ):
            for suffix in (".json", ".json.gz", ".jsonl"):
                candidate = source_dir / f"{base}{suffix}"
                if candidate.is_file():
                    shutil.copy2(candidate, proof_dir / candidate.name)
        _proof_view, _proof_authority, _proof_snapshot = _file_only_snapshot_matches(proof_dir)
