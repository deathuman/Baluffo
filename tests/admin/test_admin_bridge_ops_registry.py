from __future__ import annotations

import os
import sqlite3
from pathlib import Path
from typing import Any

import pytest

from src import admin_bridge
from src.bridge import registry_tombstones
from src.bridge.routes.post_routes_admin import handle_post
from src.bridge.storage_health import close_storage_stores, get_storage_store
from src.source_registry import (
    ensure_source_id,
    save_json_atomic,
    source_identity,
    source_url_fingerprint,
)
from src.storage.baluffo_store import DEFAULT_DB_NAME, BaluffoStore
from src.storage.source_registry_runtime import (
    SourceRegistryRuntimeStore,
    source_registry_state_hash,
    source_registry_tombstone_hash,
)
from tests.helpers.bridge_api import FakeHandler, build_admin_bridge_api


def test_add_manual_source_adds_and_deduplicates(admin_bridge_entrypoint_root):
    api = build_admin_bridge_api()

    added = api.add_manual_source("https://example.teamtailor.com/jobs/")
    assert added["status"] == "added"
    assert added.get("sourceId")

    duplicate = api.add_manual_source("https://example.teamtailor.com/jobs?utm=abc")
    assert duplicate["status"] == "duplicate"
    assert str(duplicate.get("sourceId") or "").lower() == str(added.get("sourceId") or "").lower()


def test_add_manual_source_rejects_invalid_url(admin_bridge_entrypoint_root):
    api = build_admin_bridge_api()
    invalid = api.add_manual_source("not-a-url")
    assert invalid["status"] == "invalid"


def test_add_manual_source_uses_static_fallback_for_unsupported_provider(
    admin_bridge_entrypoint_root,
):
    api = build_admin_bridge_api()
    added = api.add_manual_source("https://milestone.it/careers/")
    assert added["status"] == "added"
    source = added.get("source") or {}
    assert str(source.get("adapter") or "").lower() == "static"
    assert source.get("pages") == ["https://milestone.it/careers"]
    assert "generic website scraping fallback" in str(added.get("message") or "").lower()


def test_add_manual_source_recognises_the_modern_greenhouse_host(
    admin_bridge_entrypoint_root,
):
    api = build_admin_bridge_api()
    added = api.add_manual_source("https://job-boards.greenhouse.io/example-studio/jobs/123")

    assert added["status"] == "added"
    source = added.get("source") or {}
    assert source.get("adapter") == "greenhouse"
    assert source.get("slug") == "examplestudio"
    assert source.get("manualFallback") is None


def test_add_manual_source_routes_eu_lever_to_the_eu_api(admin_bridge_entrypoint_root):
    api = build_admin_bridge_api()
    added = api.add_manual_source("https://jobs.eu.lever.co/quanticdream")

    assert added["status"] == "added"
    source = added.get("source") or {}
    assert source.get("adapter") == "lever"
    assert source.get("api_url") == "https://api.eu.lever.co/v0/postings/quanticdream?mode=json"
    assert source.get("board_url") == "https://jobs.eu.lever.co/quanticdream"


@pytest.mark.parametrize(
    ("url", "tenant"),
    [
        ("https://careers.codewizards.io/jobs", "codewizards"),
        ("https://careers.fingersoft.com/jobs", "fingersoft"),
    ],
)
def test_add_manual_source_routes_a_measured_teamtailor_custom_domain(
    admin_bridge_entrypoint_root,
    url: str,
    tenant: str,
):
    api = build_admin_bridge_api()
    added = api.add_manual_source(url)

    assert added["status"] == "added"
    source = added.get("source") or {}
    assert source.get("adapter") == "teamtailor"
    assert source.get("tenant") == tenant
    assert source.get("listing_url") == url
    assert added.get("sourceId") == f"teamtailor:listing_url:{url}"


def test_add_manual_source_does_not_merge_into_the_static_fingersoft_seed_row(
    admin_bridge_entrypoint_root,
):
    api = build_admin_bridge_api()
    static_row = ensure_source_id(
        {
            "name": "Fingersoft (GameDevMap)",
            "studio": "Fingersoft",
            "company": "Fingersoft",
            "adapter": "static",
            "pages": ["https://fingersoft.com/jobs/"],
            "listing_url": "https://fingersoft.com/jobs/",
            "enabledByDefault": True,
        }
    )
    api.persist_state_and_auto_sync(
        {"active": [static_row], "pending": [], "rejected": []},
        reason="unit_test_seed",
    )

    added = api.add_manual_source("https://careers.fingersoft.com/jobs")

    assert added["status"] == "added"
    assert added["sourceId"] == "teamtailor:listing_url:https://careers.fingersoft.com/jobs"


def test_add_manual_source_static_fallback_deduplicates_by_normalized_url(
    admin_bridge_entrypoint_root,
):
    api = build_admin_bridge_api()
    first = api.add_manual_source("https://milestone.it/careers/")
    second = api.add_manual_source("https://milestone.it/careers?utm=x")
    assert first["status"] == "added"
    assert second["status"] == "duplicate"
    assert str(first.get("sourceId") or "").lower() == str(second.get("sourceId") or "").lower()


def test_add_manual_source_respects_local_tombstones(admin_bridge_entrypoint_root, monkeypatch):
    api = build_admin_bridge_api()
    tombstone_path = admin_bridge_entrypoint_root / "source-registry-tombstones.json"
    monkeypatch.setattr(registry_tombstones, "TOMBSTONES_PATH", tombstone_path)

    added = api.add_manual_source("https://example.teamtailor.com/jobs/")
    source_id = str(added.get("sourceId") or "")
    assert added["status"] == "added"
    assert source_id

    api.save_tombstones(
        {
            source_id: {
                "sourceId": source_id,
                "deletedAt": "2026-04-09T00:00:00Z",
                "deletedBy": "test",
                "reason": "registry_delete",
                "bucket": "pending",
                "source": added.get("source") or {},
            }
        }
    )

    blocked = api.add_manual_source("https://example.teamtailor.com/jobs/?utm=abc")
    assert blocked["status"] == "tombstoned"
    assert str(blocked.get("sourceId") or "").lower() == source_id.lower()


def test_trigger_source_check_returns_error_for_missing_source(admin_bridge_entrypoint_root):
    api = build_admin_bridge_api()
    result = api.trigger_source_check("missing-source-id")
    assert not result["started"]
    assert "not found" in str(result["error"]).lower()


def test_trigger_source_check_updates_pending_source_on_success(
    admin_bridge_entrypoint_root,
    monkeypatch,
):
    api = build_admin_bridge_api()
    added = api.add_manual_source("https://example.teamtailor.com/jobs")
    source_id = str(added.get("sourceId") or "")
    assert source_id

    monkeypatch.setattr(
        "src.admin_bridge.discovery.probe_candidate",
        lambda *_args, **_kwargs: (True, 4, ""),
    )
    result = api.trigger_source_check(source_id)
    assert result["started"]
    assert result["ok"]
    assert result["jobsFound"] == 4
    pending = api.load_state()["pending"]
    updated = next((row for row in pending if api.source_identity(row) == source_id.lower()), {})
    assert int(updated.get("jobsFound") or 0) == 4
    assert str(updated.get("lastProbeError") or "") == ""


def test_trigger_source_check_returns_failed_result_on_probe_error(
    admin_bridge_entrypoint_root,
    monkeypatch,
):
    api = build_admin_bridge_api()
    added = api.add_manual_source("https://another.teamtailor.com/jobs")
    source_id = str(added.get("sourceId") or "")
    assert source_id

    monkeypatch.setattr(
        "src.admin_bridge.discovery.probe_candidate",
        lambda *_args, **_kwargs: (False, 0, "timeout"),
    )
    result = api.trigger_source_check(source_id)
    assert result["started"]
    assert not result["ok"]
    assert "timeout" in str(result["error"]).lower()


def test_trigger_source_check_reconstructs_greenhouse_api_url_when_missing(
    admin_bridge_entrypoint_root,
    monkeypatch,
):
    api = build_admin_bridge_api()
    row = ensure_source_id(
        {
            "name": "Larian Studios",
            "studio": "Larian Studios",
            "adapter": "greenhouse",
            "slug": "larian-studios",
            "enabledByDefault": True,
        }
    )
    state = api.load_state()
    state["active"] = [row]
    state["pending"] = []
    state["rejected"] = []
    api.persist_state_and_auto_sync(state, reason="unit_test_seed")
    source_id = source_identity(row)

    calls = {"count": 0}

    def fake_probe(candidate, *_args, **_kwargs):  # noqa: ANN001
        calls["count"] += 1
        if calls["count"] == 1:
            return False, 0, "missing adapter or URL"
        assert (
            str(candidate.get("api_url") or "")
            == "https://boards-api.greenhouse.io/v1/boards/larian-studios/jobs?content=true"
        )
        return True, 9, ""

    monkeypatch.setattr("src.admin_bridge.discovery.probe_candidate", fake_probe)
    result = api.trigger_source_check(source_id)
    assert result["started"]
    assert result["ok"]
    assert int(result["jobsFound"]) == 9


def test_registry_delete_removes_selected_ids_from_all_buckets(admin_bridge_entrypoint_root):
    api = build_admin_bridge_api()
    active_row = ensure_source_id(
        {
            "name": "Active Source",
            "studio": "Active Studio",
            "adapter": "static",
            "pages": ["https://active.example.com/careers"],
            "listing_url": "https://active.example.com/careers",
            "enabledByDefault": True,
        }
    )
    pending_row = ensure_source_id(
        {
            "name": "Pending Source",
            "studio": "Pending Studio",
            "adapter": "static",
            "pages": ["https://pending.example.com/careers"],
            "listing_url": "https://pending.example.com/careers",
            "enabledByDefault": False,
        }
    )
    rejected_row = ensure_source_id(
        {
            "name": "Rejected Source",
            "studio": "Rejected Studio",
            "adapter": "static",
            "pages": ["https://rejected.example.com/careers"],
            "listing_url": "https://rejected.example.com/careers",
            "enabledByDefault": False,
        }
    )

    api.persist_state_and_auto_sync(
        {"active": [active_row], "pending": [pending_row], "rejected": [rejected_row]},
        reason="unit_test_seed",
    )
    state = api.load_state()
    selected = {api.source_identity(active_row), api.source_identity(rejected_row)}
    before = len(state["active"]) + len(state["pending"]) + len(state["rejected"])
    state["active"] = [row for row in state["active"] if api.source_identity(row) not in selected]
    state["pending"] = [row for row in state["pending"] if api.source_identity(row) not in selected]
    state["rejected"] = [
        row for row in state["rejected"] if api.source_identity(row) not in selected
    ]
    state = api.persist_state_and_auto_sync(state, reason="unit_test_delete")
    after = len(state["active"]) + len(state["pending"]) + len(state["rejected"])

    assert before - after == 2
    assert len(state["active"]) == 0
    assert len(state["pending"]) == 1
    assert len(state["rejected"]) == 0


def test_registry_delete_can_match_by_url_fingerprint(admin_bridge_entrypoint_root):
    api = build_admin_bridge_api()
    pending_row = ensure_source_id(
        {
            "name": "Pending URL Match",
            "studio": "Pending URL Match",
            "adapter": "static",
            "pages": ["https://url-delete.example.com/careers/"],
            "listing_url": "https://url-delete.example.com/careers/",
            "enabledByDefault": False,
        }
    )
    api.persist_state_and_auto_sync(
        {"active": [], "pending": [pending_row], "rejected": []},
        reason="unit_test_seed",
    )

    state = api.load_state()
    selected_urls = {"https://url-delete.example.com/careers"}

    def keep_row(row):
        row_url = source_url_fingerprint(row)
        if row_url and row_url in selected_urls:
            return False
        return True

    state["pending"] = [row for row in state["pending"] if keep_row(row)]
    state = api.persist_state_and_auto_sync(state, reason="unit_test_delete")
    assert len(state["pending"]) == 0


def test_load_state_normalizes_static_www_studio_placeholder(admin_bridge_entrypoint_root):
    api = build_admin_bridge_api()
    pending_row = {
        "name": "Www (Manual Website)",
        "studio": "Www",
        "company": "Www",
        "adapter": "static",
        "pages": ["https://www.nixxes.com/jobs"],
        "listing_url": "https://www.nixxes.com/jobs",
        "enabledByDefault": False,
    }
    api.persist_state_and_auto_sync(
        {"active": [], "pending": [pending_row], "rejected": []},
        reason="unit_test_seed",
    )
    state = api.load_state()
    row = state["pending"][0]
    assert str(row.get("studio") or "") == "Nixxes"
    assert str(row.get("name") or "") == "Nixxes (Manual Website)"


def _manual_check_row(tenant: str, label: str) -> dict[str, Any]:
    return ensure_source_id(
        {
            "name": f"{label} (Teamtailor)",
            "studio": label,
            "company": label,
            "adapter": "teamtailor",
            "tenant": tenant,
            "listing_url": f"https://{tenant}.teamtailor.com/jobs",
            "enabledByDefault": True,
        }
    )


def _manual_check_tombstone(source_id: str, bucket: str) -> dict[str, Any]:
    return {
        "sourceId": source_id,
        "deletedAt": "2026-12-20T00:00:00+00:00",
        "deletedBy": "registry_manual_delete",
        "reason": "registry_delete",
        "bucket": bucket,
    }


def _seed_sqlite_authority(
    root: Path,
    *,
    state: dict[str, list[dict[str, Any]]],
    tombstones: dict[str, dict[str, Any]],
) -> None:
    with BaluffoStore(root, defer_maintenance=True) as store:
        SourceRegistryRuntimeStore(store).replace_state(
            state=state, tombstones=tombstones, reason="manual-check-test"
        )
        store.set_authority_mode("sourceRegistry", "sqlite", reason="manual-check-test")
    close_storage_stores()


def _sqlite_identity(root: Path) -> tuple[str, str, str, str]:
    with BaluffoStore(root, defer_maintenance=True) as store:
        runtime = SourceRegistryRuntimeStore(store)
        generation = runtime.current_generation()
        return (
            str(store.get_authority_modes().get("sourceRegistry") or "").strip().lower(),
            generation,
            source_registry_state_hash(runtime.state_for_generation(generation)),
            source_registry_tombstone_hash(runtime.tombstones_for_generation(generation)),
        )


def _raw_generation(
    root: Path,
) -> tuple[str, dict[str, list[dict[str, Any]]], dict[str, dict[str, Any]]]:
    with BaluffoStore(root, defer_maintenance=True) as store:
        runtime = SourceRegistryRuntimeStore(store)
        generation = runtime.current_generation()
        return (
            generation,
            runtime.state_for_generation(generation),
            runtime.tombstones_for_generation(generation),
        )


def _install_source_check_spies(
    monkeypatch: pytest.MonkeyPatch, *, real_persist: bool = False
) -> dict[str, list[str]]:
    calls: dict[str, list[str]] = {"probe": [], "persist": [], "sync": []}

    def fake_probe(candidate: dict[str, Any], *_args: Any, **_kwargs: Any) -> tuple[bool, int, str]:
        calls["probe"].append(source_identity(candidate))
        return True, 4, ""

    monkeypatch.setattr("src.admin_bridge.discovery.probe_candidate", fake_probe)
    original_persist = admin_bridge.persist_state_and_auto_sync

    def spy_persist(state: Any, *, reason: str = "") -> Any:
        calls["persist"].append(reason)
        if real_persist:
            return original_persist(state, reason=reason)
        return state

    monkeypatch.setattr("src.admin_bridge.persist_state_and_auto_sync", spy_persist)

    def spy_sync(reason: str) -> bool:
        calls["sync"].append(reason)
        return False

    monkeypatch.setattr("src.admin_bridge._maybe_trigger_auto_sync_push", spy_sync)
    return calls


def _post_source_check(api: Any, source_id: str) -> dict[str, Any]:
    handler = FakeHandler()
    handled = handle_post(
        handler,
        api=api,
        path="/discovery/check-source",
        payload={"sourceId": source_id},
    )
    assert handled is True
    return dict(handler.sent[-1])


def _disable_export_repair(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "src.bridge.registry_service.repair_json_export_from_authority",
        lambda *_args, **_kwargs: None,
    )


def test_trigger_source_check_refuses_sqlite_only_tombstone_without_probe_or_write(
    admin_bridge_entrypoint_root: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = admin_bridge_entrypoint_root
    _disable_export_repair(monkeypatch)
    row = _manual_check_row("deletedcheck", "Deleted Check")
    source_id = source_identity(row).lower()
    _seed_sqlite_authority(
        root,
        state={"active": [row], "pending": [], "rejected": []},
        tombstones={source_id: _manual_check_tombstone(source_id, "active")},
    )
    tombstone_path = root / "source-registry-tombstones.json"
    assert registry_tombstones.load_tombstones(tombstone_path) == {}
    before = _sqlite_identity(root)
    calls = _install_source_check_spies(monkeypatch)
    api = build_admin_bridge_api()

    response = _post_source_check(api, source_id)

    assert response["status"] == 400
    assert response["payload"] == {
        "started": False,
        "error": "Source is deleted locally. Restore it first.",
    }
    assert calls == {"probe": [], "persist": [], "sync": []}
    assert registry_tombstones.load_tombstones(tombstone_path) == {}
    assert _sqlite_identity(root) == before


def test_trigger_source_check_allows_live_row_with_export_only_tombstone(
    admin_bridge_entrypoint_root: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = admin_bridge_entrypoint_root
    _disable_export_repair(monkeypatch)
    row = _manual_check_row("livecheck", "Live Check")
    source_id = source_identity(row).lower()
    _seed_sqlite_authority(
        root,
        state={"active": [], "pending": [row], "rejected": []},
        tombstones={},
    )
    tombstone_path = root / "source-registry-tombstones.json"
    save_json_atomic(tombstone_path, {source_id: _manual_check_tombstone(source_id, "pending")})
    calls = _install_source_check_spies(monkeypatch, real_persist=True)
    api = build_admin_bridge_api()

    response = _post_source_check(api, source_id)

    assert response["status"] == 200
    payload = response["payload"]
    assert payload["started"] is True
    assert payload["ok"] is True
    assert int(payload["jobsFound"]) == 4
    assert calls["probe"] == [source_id]
    assert calls["persist"] == ["source_check_updated"]
    updated = next(row for row in api.load_state()["pending"] if source_identity(row) == source_id)
    assert int(updated.get("jobsFound") or 0) == 4
    assert not updated.get("lastProbeError")
    assert source_id not in registry_tombstones.load_tombstones(tombstone_path)


def test_trigger_source_check_refuses_indeterminate_tombstone_read(
    admin_bridge_entrypoint_root: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = admin_bridge_entrypoint_root
    row = _manual_check_row("unverified", "Unverified Check")
    source_id = source_identity(row).lower()
    _seed_sqlite_authority(
        root,
        state={"active": [], "pending": [row], "rejected": []},
        tombstones={},
    )
    before = _sqlite_identity(root)
    api = build_admin_bridge_api()
    service = admin_bridge._get_registry_service()

    def fail_tombstones(_self: Any) -> dict[str, dict[str, Any]]:
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(SourceRegistryRuntimeStore, "current_tombstones", fail_tombstones)
    assert service.load_tombstones() == {}
    calls = _install_source_check_spies(monkeypatch)

    response = _post_source_check(api, source_id)

    assert response["status"] == 400
    assert response["payload"] == {
        "started": False,
        "error": "Could not verify source deletion status. Try again.",
    }
    assert calls == {"probe": [], "persist": [], "sync": []}
    assert _sqlite_identity(root) == before


def test_trigger_source_check_refuses_unreadable_json_tombstone_when_file_authority(
    admin_bridge_entrypoint_root: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = admin_bridge_entrypoint_root
    row = _manual_check_row("fileauthority", "File Authority")
    source_id = source_identity(row).lower()
    save_json_atomic(root / "source-registry-active.json", [row])
    save_json_atomic(root / "source-registry-pending.json", [])
    save_json_atomic(root / "source-registry-rejected.json", [])
    store = get_storage_store(root)
    store.set_authority_mode("sourceRegistry", "json", reason="manual-check-test")
    close_storage_stores()
    calls = _install_source_check_spies(monkeypatch)
    api = build_admin_bridge_api()
    for path in (
        root / "source-registry-tombstones.json.gz",
        root / "source-registry-tombstones.json",
    ):
        path.write_text("{broken", encoding="utf-8")

    response = _post_source_check(api, source_id)

    assert response["status"] == 400
    assert response["payload"] == {
        "started": False,
        "error": "Could not verify source deletion status. Try again.",
    }
    assert calls == {"probe": [], "persist": [], "sync": []}


def test_trigger_source_check_refuses_corrupt_tombstone_before_fresh_sqlite_seed(
    admin_bridge_entrypoint_root: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = admin_bridge_entrypoint_root
    row = _manual_check_row("freshseed", "Fresh Seed")
    source_id = source_identity(row).lower()
    save_json_atomic(root / "source-registry-active.json", [row])
    save_json_atomic(root / "source-registry-pending.json", [])
    save_json_atomic(root / "source-registry-rejected.json", [])
    store = get_storage_store(root)
    assert store.get_authority_modes().get("sourceRegistry") == "sqlite"
    close_storage_stores()
    calls = _install_source_check_spies(monkeypatch)
    api = build_admin_bridge_api()
    for path in (
        root / "source-registry-tombstones.json.gz",
        root / "source-registry-tombstones.json",
    ):
        path.write_text("{broken", encoding="utf-8")

    response = _post_source_check(api, source_id)

    assert response["status"] == 400
    assert response["payload"] == {
        "started": False,
        "error": "Could not verify source deletion status. Try again.",
    }
    assert calls == {"probe": [], "persist": [], "sync": []}
    close_storage_stores()
    with BaluffoStore(root, defer_maintenance=True) as check_store:
        runtime = SourceRegistryRuntimeStore(check_store)
        assert check_store.get_authority_modes().get("sourceRegistry") == "sqlite"
        assert runtime.current_generation() == ""


@pytest.mark.parametrize("tombstone_state", ["missing", "empty"])
def test_trigger_source_check_allows_live_row_with_legitimate_empty_json_tombstones(
    admin_bridge_entrypoint_root: Path,
    monkeypatch: pytest.MonkeyPatch,
    tombstone_state: str,
) -> None:
    root = admin_bridge_entrypoint_root
    row = _manual_check_row("jsonempty", "JSON Empty")
    source_id = source_identity(row).lower()
    save_json_atomic(root / "source-registry-active.json", [row])
    save_json_atomic(root / "source-registry-pending.json", [])
    save_json_atomic(root / "source-registry-rejected.json", [])
    store = get_storage_store(root)
    store.set_authority_mode("sourceRegistry", "json", reason="manual-check-test")
    close_storage_stores()
    calls = _install_source_check_spies(monkeypatch, real_persist=True)
    api = build_admin_bridge_api()
    for path in root.glob("source-registry-tombstones.json*"):
        if path.is_file():
            path.unlink()
    if tombstone_state == "empty":
        save_json_atomic(root / "source-registry-tombstones.json", {})

    response = _post_source_check(api, source_id)

    assert response["status"] == 200
    assert response["payload"]["started"] is True
    assert response["payload"]["ok"] is True
    assert calls["probe"] == [source_id]
    assert calls["persist"] == ["source_check_updated"]


def _copy_database(source_dir: Path, target_dir: Path) -> None:
    target_dir.mkdir(parents=True, exist_ok=True)
    source_connection = sqlite3.connect(
        f"{(source_dir / DEFAULT_DB_NAME).as_uri()}?mode=ro", uri=True
    )
    target_connection = sqlite3.connect(target_dir / DEFAULT_DB_NAME)
    try:
        source_connection.backup(target_connection)
    finally:
        target_connection.close()
        source_connection.close()


def _remove_registry_exports(root: Path) -> None:
    for pattern in (
        "source-registry-active.json*",
        "source-registry-pending.json*",
        "source-registry-rejected.json*",
        "source-registry-tombstones.json*",
        "source-registry-metadata.json*",
    ):
        for path in root.glob(pattern):
            if path.is_file():
                path.unlink()


def _write_divergent_manual_exports(root: Path, live_row: dict[str, Any]) -> None:
    live_id = source_identity(live_row).lower()
    _remove_registry_exports(root)
    save_json_atomic(root / "source-registry-active.json", [dict(live_row)])
    save_json_atomic(root / "source-registry-pending.json", [])
    save_json_atomic(root / "source-registry-rejected.json", [])
    save_json_atomic(
        root / "source-registry-tombstones.json",
        {live_id: _manual_check_tombstone(live_id, "pending")},
    )


def test_manual_check_uses_authoritative_tombstones(
    admin_bridge_entrypoint_root: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = admin_bridge_entrypoint_root
    proof_input = os.environ.get("BALUFFO_PROOF_INPUT")
    if proof_input:
        source_dir = Path(proof_input).expanduser().resolve()
        assert source_dir.is_dir()
        assert (source_dir / DEFAULT_DB_NAME).is_file()
        _copy_database(source_dir, root)
        _remove_registry_exports(root)
    else:
        live = _manual_check_row("checklive", "Live Check")
        deleted = _manual_check_row("checkdeleted", "Deleted Check")
        deleted_id = source_identity(deleted).lower()
        _seed_sqlite_authority(
            root,
            state={"active": [], "pending": [live, deleted], "rejected": []},
            tombstones={deleted_id: _manual_check_tombstone(deleted_id, "pending")},
        )
        _remove_registry_exports(root)
    assert not list(root.glob("source-registry-*.json*"))

    before = _sqlite_identity(root)
    generation, raw, tombstones = _raw_generation(root)
    assert before[0] == "sqlite"
    assert generation and generation == before[1]
    assert source_registry_state_hash(raw) == before[2]
    assert source_registry_tombstone_hash(tombstones) == before[3]
    assert tombstones
    tombstone_keys = {str(key).strip().lower() for key in tombstones if str(key).strip()}
    deleted_id = next(iter(sorted(tombstone_keys)))
    filtered_rows = [
        row
        for bucket in ("active", "pending", "rejected")
        for row in registry_tombstones.filter_tombstoned_rows(raw.get(bucket) or [], tombstones)
        if isinstance(row, dict)
    ]
    live_row = next(
        row
        for row in filtered_rows
        if str(row.get("adapter") or "").strip().lower() not in {"", "static"}
        and source_identity(row).lower() not in tombstone_keys
    )
    live_id = source_identity(live_row).lower()
    _disable_export_repair(monkeypatch)
    calls = _install_source_check_spies(monkeypatch)
    api = build_admin_bridge_api()

    deleted_response = _post_source_check(api, deleted_id)

    assert deleted_response["status"] == 400
    assert deleted_response["payload"] == {
        "started": False,
        "error": "Source is deleted locally. Restore it first.",
    }
    assert calls == {"probe": [], "persist": [], "sync": []}
    assert _sqlite_identity(root) == before
    assert not list(root.glob("source-registry-*.json*"))

    _write_divergent_manual_exports(root, live_row)
    assert live_id in registry_tombstones.load_tombstones(root / "source-registry-tombstones.json")
    live_response = _post_source_check(api, live_id)

    assert live_response["status"] == 200
    live_payload = live_response["payload"]
    assert live_payload["started"] is True
    assert live_payload["ok"] is True
    assert int(live_payload["jobsFound"]) == 4
    assert calls["probe"] == [live_id]
    assert calls["persist"] == ["source_check_updated"]
    assert _sqlite_identity(root) == before
    assert live_id in registry_tombstones.load_tombstones(root / "source-registry-tombstones.json")
