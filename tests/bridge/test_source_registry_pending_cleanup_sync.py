"""Startup pending cleanup migration: retire dead weak pages and merge chains."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from src.bridge import source_registry_data_fixes_sync as fixes
from src.bridge import source_registry_seed_sync as seed_sync
from src.bridge.registry_tombstones import load_tombstones
from src.bridge.storage_health import get_storage_store
from src.source_registry import load_json_array, save_json_atomic
from src.source_registry_pending_cleanup import (
    MIGRATION_ID as CLEANUP_ID,
)
from src.source_registry_pending_cleanup import WEAK_STATIC_DEAD_IDS

NOW = "2026-12-18T12:00:00+00:00"
OLD_NOW = "2026-12-01T00:00:00+00:00"
DEAD_URL = "http://tmesistudio.com/careers"
DEAD_ID = f"static:listing_url:{DEAD_URL}"
CANONICAL_URL = "https://www.studio.example/careers"
CANONICAL_ID = f"static:listing_url:{CANONICAL_URL}"
DUPLICATE_URL = "https://www.studio.example/jobs"
DUPLICATE_ID = f"static:listing_url:{DUPLICATE_URL}"
HEALTHY_ID = "static:listing_url:https://healthy.example/careers"


def _row(url: str, **overrides: Any) -> dict[str, Any]:
    return {
        "id": f"static:listing_url:{url}",
        "name": "Studio",
        "studio": "Studio",
        "adapter": "static",
        "listing_url": url,
        "careersUrl": url,
        "registryState": "pending",
        **overrides,
    }


def _write_state(root: Path) -> None:
    pending = [
        _row(DEAD_URL, weakSignal=True, jobsFound=0),
        _row(CANONICAL_URL, jobsFound=3),
        _row(DUPLICATE_URL, jobsFound=0, weakSignal=True),
        _row("https://healthy.example/careers"),
    ]
    state = {"active": [], "pending": pending, "rejected": []}
    for bucket in ("active", "pending", "rejected"):
        (root / f"source-registry-{bucket}.json").write_text(
            json.dumps(state[bucket]), encoding="utf-8"
        )
    get_storage_store(root).set_authority_mode("sourceRegistry", "json", reason="test fixture")


def _write_previous_markers(root: Path) -> None:
    save_json_atomic(
        seed_sync._marker_path(root),
        {
            "schemaVersion": 1,
            "appliedMigrations": {
                seed_sync.MIGRATION_ID: {"appliedAt": OLD_NOW, "backupPath": "old"},
                fixes.MIGRATION_ID: {"appliedAt": OLD_NOW, "backupPath": "old"},
            },
        },
    )


def _storage_snapshot(root: Path) -> dict[str, bytes]:
    return {
        path.name: path.read_bytes()
        for path in root.iterdir()
        if path.is_file() and path.name.startswith("source-registry-")
    }


def test_startup_sequence_retires_dead_page_and_merges_chain_with_backup_marker(
    tmp_path: Path,
) -> None:
    _write_state(tmp_path)
    _write_previous_markers(tmp_path)
    before = _storage_snapshot(tmp_path)
    assert DEAD_ID in WEAK_STATIC_DEAD_IDS

    receipt = seed_sync.run_seed_sync(tmp_path, now_iso_fn=lambda: NOW)

    assert receipt["ok"] is True
    assert receipt["status"] == "applied"
    assert receipt["migrationId"] == CLEANUP_ID
    assert receipt["changed"] is True
    assert receipt["changedCount"] == 2
    assert [entry["id"] for entry in receipt["retiredRows"]] == [DEAD_ID]
    assert [entry["id"] for entry in receipt["mergedRows"]] == [DUPLICATE_ID]
    assert receipt["mergedRows"][0]["coveredBySourceId"] == CANONICAL_ID
    assert receipt["mergedChainCount"] == 1
    assert receipt["pendingCleanup"]["retire"] == 1
    assert receipt["pendingCleanup"]["merge_rows"] == 1
    assert receipt["verification"] == {"ok": True}

    backup_dir = Path(receipt["backupPath"])
    assert backup_dir.is_dir()
    assert backup_dir.parent == tmp_path
    assert (backup_dir / "source-registry-pending.json").read_bytes() == before[
        "source-registry-pending.json"
    ]

    pending = load_json_array(tmp_path / "source-registry-pending.json", [])
    assert [row["id"] for row in pending] == [
        CANONICAL_ID,
        HEALTHY_ID,
    ]
    tombstones = load_tombstones(tmp_path / seed_sync.TOMBSTONES_FILENAME)
    assert set(tombstones) == {DEAD_ID, DUPLICATE_ID}
    assert tombstones[DEAD_ID]["coveredBySourceId"] == ""
    assert tombstones[DUPLICATE_ID]["coveredBySourceId"] == CANONICAL_ID
    assert tombstones[DEAD_ID]["migrationId"] == CLEANUP_ID
    assert tombstones[DUPLICATE_ID]["migrationId"] == CLEANUP_ID
    assert tombstones[DEAD_ID]["deletedBy"] == seed_sync.DELETED_BY

    marker = seed_sync._load_marker(tmp_path)
    assert marker["appliedMigrations"][CLEANUP_ID] == {
        "appliedAt": NOW,
        "backupPath": str(backup_dir),
    }

    after_first = _storage_snapshot(tmp_path)
    backups = sorted(tmp_path.glob(f"{seed_sync.BACKUP_PREFIX}*"))
    second = seed_sync.run_seed_sync(tmp_path, now_iso_fn=lambda: NOW)
    assert second["ok"] is True
    assert second["status"] == "noop"
    assert second["changed"] is False
    assert second["backupPath"] == ""
    assert _storage_snapshot(tmp_path) == after_first
    assert sorted(tmp_path.glob(f"{seed_sync.BACKUP_PREFIX}*")) == backups


def test_merged_row_verification_requires_the_canonical_row_to_stay_live() -> None:
    plan = {
        "retiredRows": [],
        "mergedRows": [{"id": DUPLICATE_ID, "coveredBySourceId": CANONICAL_ID}],
        "tombstonedIds": [DUPLICATE_ID],
    }
    tombstones = {DUPLICATE_ID: {"coveredBySourceId": CANONICAL_ID}}
    live_state: dict[str, list[dict[str, Any]]] = {
        "active": [],
        "pending": [{**_row(CANONICAL_URL), "id": CANONICAL_ID}],
        "rejected": [],
    }
    assert seed_sync._verify_retired_rows(live_state, tombstones, plan) == []

    missing_state: dict[str, list[dict[str, Any]]] = {"active": [], "pending": [], "rejected": []}
    problems = seed_sync._verify_retired_rows(missing_state, tombstones, plan)
    assert problems == [f"merged canonical row {CANONICAL_ID} is not live"]


def test_pending_cleanup_restores_backup_when_state_save_fails(
    tmp_path: Path, monkeypatch: Any
) -> None:
    _write_state(tmp_path)
    _write_previous_markers(tmp_path)
    before = _storage_snapshot(tmp_path)

    def fail_save(*_args: Any) -> None:
        (tmp_path / "source-registry-active.json").write_text("partial", encoding="utf-8")
        raise RuntimeError("disk full")

    monkeypatch.setattr(seed_sync, "save_registry_state_atomic", fail_save)
    receipt = seed_sync.run_seed_sync(tmp_path, now_iso_fn=lambda: NOW)

    assert receipt["ok"] is False
    assert receipt["errorCode"] == "save_failed"
    assert receipt["error"] == "cannot save registry state: disk full"
    assert _storage_snapshot(tmp_path) == before
    marker = seed_sync._load_marker(tmp_path)
    assert CLEANUP_ID not in marker["appliedMigrations"]
    assert len(list(tmp_path.glob(f"{seed_sync.BACKUP_PREFIX}*"))) == 1
