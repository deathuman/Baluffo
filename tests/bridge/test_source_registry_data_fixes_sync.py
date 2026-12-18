"""Startup data fixes for the astragon duplicate and Critical Reflex BambooHR route."""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

from src.bridge import source_registry_data_fixes_sync as fixes
from src.bridge import source_registry_seed_sync as seed_sync
from src.bridge.registry_tombstones import load_tombstones
from src.bridge.storage_health import get_storage_store
from src.source_registry import load_json_array, save_json_atomic
from src.source_registry_io import save_registry_state_atomic, source_registry_bucket_paths

NOW = "2026-12-18T12:00:00+00:00"
OLD_NOW = "2026-12-01T00:00:00+00:00"


def _legacy_astragon_apex_row() -> dict[str, Any]:
    return {
        "id": fixes.ASTAGON_APEX_ID,
        "name": "Astragon Entertainment (GameDevMap)",
        "studio": "Astragon Entertainment",
        "company": "Astragon Entertainment",
        "adapter": "static",
        "pages": ["https://astragon.com/company/vacancies"],
        "listing_url": "https://astragon.com/company/vacancies",
        "careersUrl": "https://astragon.com/company/vacancies",
        "registryState": "active",
        "enabledByDefault": True,
    }


def _legacy_critical_reflex_row() -> dict[str, Any]:
    return dict(fixes.CRITICAL_REFLEX_BAMBOOHR_ROW) | {
        "id": fixes.CRITICAL_REFLEX_STATIC_ID,
        "name": "Critical Reflex (GameDevMap)",
        "adapter": "static",
        "pages": ["https://criticalreflex.com/jobs"],
        "listing_url": "https://criticalreflex.com/jobs",
        "careersUrl": "https://criticalreflex.com/jobs",
        "discoveryStage": "generic_static",
    }


def _write_state(root: Path, state: dict[str, list[dict[str, Any]]]) -> None:
    for bucket in ("active", "pending", "rejected"):
        (root / f"source-registry-{bucket}.json").write_text(
            json.dumps(state[bucket]), encoding="utf-8"
        )
    get_storage_store(root).set_authority_mode("sourceRegistry", "json", reason="test fixture")


def _upgrade_state() -> dict[str, list[dict[str, Any]]]:
    return {
        "active": [
            copy.deepcopy(dict(seed_sync.CANONICAL_ACTIVE_ROWS[0])),
            copy.deepcopy(dict(seed_sync.CANONICAL_ACTIVE_ROWS[1])),
            copy.deepcopy(fixes.ASTAGON_WWW_ROW),
            _legacy_astragon_apex_row(),
            _legacy_critical_reflex_row(),
        ],
        "pending": [],
        "rejected": [],
    }


def _write_old_marker(root: Path) -> None:
    save_json_atomic(
        seed_sync._marker_path(root),
        {
            "schemaVersion": 1,
            "appliedMigrations": {
                seed_sync.MIGRATION_ID: {
                    "appliedAt": OLD_NOW,
                    "backupPath": str(root / "old-backup"),
                }
            },
        },
    )


def _storage_snapshot(root: Path) -> dict[str, bytes]:
    return {
        path.name: path.read_bytes()
        for path in root.iterdir()
        if path.is_file() and path.name.startswith("source-registry-")
    }


def test_startup_seed_sync_retires_duplicate_astragon_and_routes_critical_reflex(
    tmp_path: Path,
) -> None:
    _write_state(tmp_path, _upgrade_state())
    _write_old_marker(tmp_path)
    before = _storage_snapshot(tmp_path)

    receipt = seed_sync.run_seed_sync(tmp_path, now_iso_fn=lambda: NOW)

    assert receipt["ok"] is True
    assert receipt["status"] == "applied"
    assert receipt["migrationId"] == fixes.MIGRATION_ID
    assert receipt["changed"] is True
    assert receipt["changedCount"] == 3
    assert receipt["addedActiveRows"] == [fixes.CRITICAL_REFLEX_BAMBOOHR_ID]
    assert [entry["id"] for entry in receipt["retiredRows"]] == [
        fixes.ASTAGON_APEX_ID,
        fixes.CRITICAL_REFLEX_STATIC_ID,
    ]
    assert receipt["verification"] == {"ok": True}
    backup_dir = Path(receipt["backupPath"])
    assert backup_dir.is_dir()
    assert backup_dir.parent == tmp_path
    assert any(
        (backup_dir / name).read_bytes() == payload
        for name, payload in before.items()
        if name == "source-registry-active.json"
    )

    active = load_json_array(tmp_path / "source-registry-active.json", [])
    active_by_id = {row["id"]: row for row in active}
    assert set(active_by_id) == {
        seed_sync.RIOT_GREENHOUSE_ID,
        seed_sync.BIT11_RECRUITEE_ID,
        fixes.ASTAGON_WWW_ID,
        fixes.CRITICAL_REFLEX_BAMBOOHR_ID,
    }
    assert active_by_id[fixes.CRITICAL_REFLEX_BAMBOOHR_ID]["adapter"] == "bamboohr"
    assert (
        active_by_id[fixes.CRITICAL_REFLEX_BAMBOOHR_ID]["careersUrl"]
        == "https://criticalreflex.bamboohr.com/careers"
    )

    tombstones = load_tombstones(tmp_path / seed_sync.TOMBSTONES_FILENAME)
    assert set(tombstones) == {fixes.ASTAGON_APEX_ID, fixes.CRITICAL_REFLEX_STATIC_ID}
    assert tombstones[fixes.ASTAGON_APEX_ID]["coveredBySourceId"] == fixes.ASTAGON_WWW_ID
    assert (
        tombstones[fixes.CRITICAL_REFLEX_STATIC_ID]["coveredBySourceId"]
        == fixes.CRITICAL_REFLEX_BAMBOOHR_ID
    )
    assert tombstones[fixes.ASTAGON_APEX_ID]["migrationId"] == fixes.MIGRATION_ID
    assert tombstones[fixes.CRITICAL_REFLEX_STATIC_ID]["deletedBy"] == seed_sync.DELETED_BY

    marker = seed_sync._load_marker(tmp_path)
    assert seed_sync.MIGRATION_ID in marker["appliedMigrations"]
    assert marker["appliedMigrations"][fixes.MIGRATION_ID] == {
        "appliedAt": NOW,
        "backupPath": str(backup_dir),
    }
    assert marker["appliedMigrations"][seed_sync.MIGRATION_ID]["appliedAt"] == OLD_NOW

    after_first = _storage_snapshot(tmp_path)
    backups = sorted(tmp_path.glob(f"{seed_sync.BACKUP_PREFIX}*"))
    second = seed_sync.run_seed_sync(tmp_path, now_iso_fn=lambda: NOW)
    assert second["ok"] is True
    assert second["status"] == "noop"
    assert second["changed"] is False
    assert second["backupPath"] == ""
    assert _storage_snapshot(tmp_path) == after_first
    assert sorted(tmp_path.glob(f"{seed_sync.BACKUP_PREFIX}*")) == backups


def test_data_fixes_restore_backup_when_state_save_fails(tmp_path: Path, monkeypatch: Any) -> None:
    state = _upgrade_state()
    state["active"] = [
        row
        for row in state["active"]
        if row["id"] not in {seed_sync.RIOT_GREENHOUSE_ID, seed_sync.BIT11_RECRUITEE_ID}
    ]
    _write_state(tmp_path, state)
    before = _storage_snapshot(tmp_path)
    active_path, pending_path, rejected_path = source_registry_bucket_paths(tmp_path)

    def fail_save(_active, _pending, _rejected, _state) -> None:
        active_path.write_text("partial", encoding="utf-8")
        raise RuntimeError("disk full")

    monkeypatch.setattr(seed_sync, "save_registry_state_atomic", fail_save)
    receipt = fixes.run_data_fixes_sync(tmp_path, now_iso_fn=lambda: NOW)

    assert receipt["ok"] is False
    assert receipt["errorCode"] == "save_failed"
    assert receipt["error"] == "cannot save registry state: disk full"
    assert _storage_snapshot(tmp_path) == before
    assert not seed_sync._marker_path(tmp_path).exists()
    assert len(list(tmp_path.glob(f"{seed_sync.BACKUP_PREFIX}*"))) == 1


def test_data_fixes_rejects_unexpected_conflicting_rows(tmp_path: Path) -> None:
    state = _upgrade_state()
    state["active"].append(
        {
            "id": "static:listing_url:https://astragon.com/company/jobs",
            "name": "astragon old alias",
            "studio": "astragon Development (Team17)",
            "adapter": "static",
            "registryState": "active",
            "listing_url": "https://astragon.com/company/jobs",
        }
    )
    _write_state(tmp_path, state)
    before = _storage_snapshot(tmp_path)

    receipt = fixes.run_data_fixes_sync(tmp_path, now_iso_fn=lambda: NOW)

    assert receipt["ok"] is False
    assert receipt["errorCode"] == "unexpected_conflicting_rows"
    assert receipt["conflicts"] == [
        {"id": "static:listing_url:https://astragon.com/company/jobs", "bucket": "active"}
    ]
    assert _storage_snapshot(tmp_path) == before
    assert list(tmp_path.glob(f"{seed_sync.BACKUP_PREFIX}*")) == []


def test_data_fixes_verification_failure_restores_backup(tmp_path: Path, monkeypatch: Any) -> None:
    state = _upgrade_state()
    unrelated_id = "static:listing_url:https://example.invalid/careers"
    state["active"].append(
        {
            "id": unrelated_id,
            "name": "Example Studio",
            "adapter": "static",
            "listing_url": "https://example.invalid/careers",
        }
    )
    _write_state(tmp_path, state)
    before = _storage_snapshot(tmp_path)
    original_save = save_registry_state_atomic

    def corrupt_save(active, pending, rejected, next_state) -> None:
        corrupted = copy.deepcopy(next_state)
        for row in corrupted["active"]:
            if row.get("id") == unrelated_id:
                row["name"] = "Corrupted Studio"
        original_save(active, pending, rejected, corrupted)

    monkeypatch.setattr(seed_sync, "save_registry_state_atomic", corrupt_save)
    receipt = fixes.run_data_fixes_sync(tmp_path, now_iso_fn=lambda: NOW)

    assert receipt["ok"] is False
    assert receipt["errorCode"] == "verification_failed"
    assert receipt["verification"]["ok"] is False
    assert _storage_snapshot(tmp_path) == before
    assert len(list(tmp_path.glob(f"{seed_sync.BACKUP_PREFIX}*"))) == 1
