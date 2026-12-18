"""Startup seed sync for the Riot Games and 11 Bit Studios provider cutover."""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

from src.bridge import source_registry_seed_sync as seed_sync
from src.bridge.registry_tombstones import load_tombstones
from src.bridge.storage_health import close_storage_stores, get_storage_store
from src.source_registry import load_json_array, save_json_atomic
from src.source_registry_io import save_registry_state_atomic, source_registry_bucket_paths

NOW = "2026-12-18T12:00:00+00:00"
UNRELATED_ID = "static:listing_url:https://example.invalid/careers"
RIOT_STATIC_ID = "static:listing_url:https://www.riotgames.com/en/work-with-us"
RIOT_JOBS_ID = "static:listing_url:https://www.riotgames.com/en/work-with-us/jobs"
RIOT_ALIAS_ID = "static:listing_url:https://www.riotgames.com/work-with-us"
BIT11_STATIC_ID = "static:listing_url:https://11bitstudios.com/jobs/"
BIT11_ALIAS_ID = "static:listing_url:https://careers.11bitstudios.com"
CANONICAL_IDS = {seed_sync.RIOT_GREENHOUSE_ID, seed_sync.BIT11_RECRUITEE_ID}


def _legacy_state() -> dict[str, list[dict[str, Any]]]:
    return {
        "active": [
            {
                "id": RIOT_STATIC_ID,
                "name": "Riot Games (Sheet)",
                "adapter": "static",
                "studio": "Riot Games",
                "company": "Riot Games",
                "registryState": "active",
                "jobsFound": 186,
                "careersUrl": "https://www.riotgames.com/en/work-with-us",
                "listing_url": "https://www.riotgames.com/en/work-with-us",
                "pages": ["https://www.riotgames.com/en/work-with-us"],
            },
            {
                "id": seed_sync.BIT11_RECRUITEE_ID,
                "name": "11bitstudios.recruitee.com (recruitee)",
                "adapter": "recruitee",
                "studio": "11bitstudios.recruitee.com",
                "registryState": "active",
                "api_url": seed_sync.BIT11_RECRUITEE_ID.split(":", 2)[2],
                "careersUrl": seed_sync.BIT11_RECRUITEE_ID.split(":", 2)[2],
                "jobsFound": 5,
                "sampleCount": 5,
                "lastProbedAt": "2026-10-04T21:38:20+00:00",
            },
            {
                "id": BIT11_STATIC_ID,
                "name": "11 Bit Studios (Sheet)",
                "adapter": "static",
                "studio": "11 Bit Studios",
                "registryState": "active",
                "careersUrl": "https://11bitstudios.com/jobs/",
                "listing_url": "https://11bitstudios.com/jobs/",
            },
            {
                "id": UNRELATED_ID,
                "name": "Example Studio",
                "adapter": "static",
                "studio": "Example Studio",
                "registryState": "active",
                "careersUrl": "https://example.invalid/careers",
                "listing_url": "https://example.invalid/careers",
            },
        ],
        "pending": [
            {
                "id": RIOT_JOBS_ID,
                "name": "Riot Games (Manual Website)",
                "adapter": "static",
                "studio": "Riot Games",
                "registryState": "pending",
                "pendingReason": "registry_conflict_safe_auto_demote",
                "listing_url": "https://www.riotgames.com/en/work-with-us/jobs",
            },
            {
                "id": RIOT_ALIAS_ID,
                "name": "Riot Games (Manual Website)",
                "adapter": "static",
                "studio": "Riot Games",
                "registryState": "pending",
                "pendingReason": "repeated_zero_jobs",
                "hiddenFromDefault": True,
                "listing_url": "https://www.riotgames.com/work-with-us",
            },
            {
                "id": BIT11_ALIAS_ID,
                "name": "11bit Studios (Manual Website)",
                "adapter": "static",
                "studio": "11bit Studios",
                "registryState": "pending",
                "pendingReason": "manual",
                "listing_url": "https://careers.11bitstudios.com",
            },
        ],
        "rejected": [],
    }


def _write_state(root: Path, state: dict[str, list[dict[str, Any]]] | None = None) -> None:
    payload = state or _legacy_state()
    for bucket in ("active", "pending", "rejected"):
        (root / f"source-registry-{bucket}.json").write_text(
            json.dumps(payload[bucket]), encoding="utf-8"
        )
    get_storage_store(root).set_authority_mode("sourceRegistry", "json", reason="test fixture")


def _storage_snapshot(root: Path) -> dict[str, bytes]:
    return {
        path.name: path.read_bytes()
        for path in root.iterdir()
        if path.is_file() and path.name.startswith("source-registry-")
    }


def _backup_dirs(root: Path) -> list[Path]:
    return sorted(root.glob(f"{seed_sync.BACKUP_PREFIX}*"))


def test_seed_sync_first_run_loads_each_bucket_once(tmp_path: Path, monkeypatch: Any) -> None:
    _write_state(tmp_path)
    loads: list[str] = []
    original_load = seed_sync.load_json_array_with_status

    def counting_load(path: Path, default: Any = None, **kwargs: Any) -> Any:
        loads.append(Path(path).name)
        return original_load(path, default, **kwargs)

    monkeypatch.setattr(seed_sync, "load_json_array_with_status", counting_load)
    receipt = seed_sync.run_seed_sync(tmp_path, now_iso_fn=lambda: NOW)

    assert receipt["ok"] is True
    assert receipt["status"] == "applied"
    assert receipt["changedCount"] == 7
    assert len(loads) == 3


def test_seed_sync_migrates_live_shape_and_is_idempotent(tmp_path: Path) -> None:
    _write_state(tmp_path)
    before = _storage_snapshot(tmp_path)

    receipt = seed_sync.run_seed_sync(tmp_path, now_iso_fn=lambda: NOW)

    assert receipt["ok"] is True
    assert receipt["status"] == "applied"
    assert receipt["changed"] is True
    assert receipt["changedCount"] == 7
    assert receipt["addedActiveRows"] == [seed_sync.RIOT_GREENHOUSE_ID]
    assert receipt["updatedActiveRows"] == [seed_sync.BIT11_RECRUITEE_ID]
    assert len(receipt["retiredRows"]) == 5
    assert len(receipt["tombstonedIds"]) == 5
    assert receipt["verification"] == {"ok": True}
    backup_dir = Path(receipt["backupPath"])
    assert backup_dir.is_dir()
    assert backup_dir.parent == tmp_path
    for name in ("source-registry-active.json", "source-registry-pending.json"):
        assert (backup_dir / name).read_bytes() == before[name]

    active = load_json_array(tmp_path / "source-registry-active.json", [])
    pending = load_json_array(tmp_path / "source-registry-pending.json", [])
    rejected = load_json_array(tmp_path / "source-registry-rejected.json", [])
    active_by_id = {row["id"]: row for row in active}
    assert set(active_by_id) == CANONICAL_IDS | {UNRELATED_ID}
    assert pending == []
    assert rejected == []
    riot = active_by_id[seed_sync.RIOT_GREENHOUSE_ID]
    assert riot == seed_sync.CANONICAL_ACTIVE_ROWS[0]
    bit11 = active_by_id[seed_sync.BIT11_RECRUITEE_ID]
    assert bit11["name"] == "11 Bit Studios (Recruitee)"
    assert bit11["studio"] == "11 Bit Studios"
    assert bit11["company"] == "11 Bit Studios"
    assert bit11["subdomain"] == "11bitstudios"
    assert bit11["careersUrl"] == "https://11bitstudios.recruitee.com/"
    assert bit11["jobsFound"] == 7
    assert active_by_id[UNRELATED_ID]["studio"] == "Example Studio"

    tombstones = load_tombstones(tmp_path / seed_sync.TOMBSTONES_FILENAME)
    assert set(tombstones) == set(seed_sync.RETIRED_ROWS)
    for row_id, info in seed_sync.RETIRED_ROWS.items():
        record = tombstones[row_id]
        assert record["reason"] == info["reason"]
        assert record["coveredBySourceId"] == info["coveredBySourceId"]
        assert record["deletedBy"] == seed_sync.DELETED_BY
        assert record["deletedAt"] == NOW
        assert record["migrationId"] == seed_sync.MIGRATION_ID

    marker = seed_sync._load_marker(tmp_path)
    assert marker["appliedMigrations"][seed_sync.MIGRATION_ID]["appliedAt"] == NOW
    assert marker["appliedMigrations"][seed_sync.MIGRATION_ID]["backupPath"] == str(backup_dir)
    after_first = _storage_snapshot(tmp_path)
    backups_after_first = _backup_dirs(tmp_path)
    second = seed_sync.run_seed_sync(tmp_path, now_iso_fn=lambda: NOW)
    assert second["ok"] is True
    assert second["status"] == "noop"
    assert second["changed"] is False
    assert second["changedCount"] == 0
    assert second["backupPath"] == ""
    assert _storage_snapshot(tmp_path) == after_first
    assert _backup_dirs(tmp_path) == backups_after_first


def test_seed_sync_applies_to_gzip_journal_storage(tmp_path: Path) -> None:
    active_path, pending_path, rejected_path = source_registry_bucket_paths(tmp_path)
    save_registry_state_atomic(active_path, pending_path, rejected_path, _legacy_state())
    existing_id = "static:listing_url:https://example.invalid/old"
    save_json_atomic(
        tmp_path / seed_sync.TOMBSTONES_FILENAME,
        {
            existing_id: {
                "sourceId": existing_id,
                "deletedAt": "2026-01-01T00:00:00+00:00",
                "deletedBy": "admin",
                "reason": "manual_delete",
                "bucket": "active",
            }
        },
    )
    before = _storage_snapshot(tmp_path)
    assert (tmp_path / "source-registry-active.jsonl").exists()

    receipt = seed_sync.run_seed_sync(tmp_path, now_iso_fn=lambda: NOW)

    assert receipt["status"] == "applied"
    assert set(load_tombstones(tmp_path / seed_sync.TOMBSTONES_FILENAME)) == set(
        seed_sync.RETIRED_ROWS
    ) | {existing_id}
    active = load_json_array(active_path, [])
    assert {row["id"] for row in active} == CANONICAL_IDS | {UNRELATED_ID}
    assert any((Path(receipt["backupPath"]) / name).exists() for name in before)
    after = _storage_snapshot(tmp_path)
    second = seed_sync.run_seed_sync(tmp_path, now_iso_fn=lambda: NOW)
    assert second["status"] == "noop"
    assert _storage_snapshot(tmp_path) == after


def test_seed_sync_marker_keeps_later_operator_deletions(tmp_path: Path) -> None:
    _write_state(tmp_path)
    assert seed_sync.run_seed_sync(tmp_path, now_iso_fn=lambda: NOW)["status"] == "applied"
    active_path, pending_path, rejected_path = source_registry_bucket_paths(tmp_path)
    active = [
        row
        for row in load_json_array(active_path, [])
        if row.get("id") != seed_sync.RIOT_GREENHOUSE_ID
    ]
    save_registry_state_atomic(
        active_path, pending_path, rejected_path, {"active": active, "pending": [], "rejected": []}
    )
    after_delete = _storage_snapshot(tmp_path)

    receipt = seed_sync.run_seed_sync(tmp_path, now_iso_fn=lambda: NOW)

    assert receipt["status"] == "noop"
    assert _storage_snapshot(tmp_path) == after_delete
    assert seed_sync.RIOT_GREENHOUSE_ID not in {
        row["id"] for row in load_json_array(active_path, [])
    }


def test_seed_sync_respects_canonical_tombstone_and_rejected_row(tmp_path: Path) -> None:
    rejected = copy.deepcopy(dict(seed_sync.CANONICAL_ACTIVE_ROWS[1]))
    rejected["registryState"] = "rejected"
    rejected["pendingReason"] = "manual_reject"
    state = {
        "active": [copy.deepcopy(_legacy_state()["active"][3])],
        "pending": [],
        "rejected": [rejected],
    }
    _write_state(tmp_path, state)
    save_json_atomic(
        tmp_path / seed_sync.TOMBSTONES_FILENAME,
        {
            seed_sync.RIOT_GREENHOUSE_ID: {
                "sourceId": seed_sync.RIOT_GREENHOUSE_ID,
                "deletedAt": NOW,
                "deletedBy": "admin",
                "reason": "manual_delete",
                "bucket": "active",
            }
        },
    )
    before = _storage_snapshot(tmp_path)

    receipt = seed_sync.run_seed_sync(tmp_path, now_iso_fn=lambda: NOW)

    assert receipt["status"] == "noop"
    assert _storage_snapshot(tmp_path) == before
    assert not (tmp_path / seed_sync.MARKER_FILENAME).exists()
    assert {row["id"] for row in load_json_array(tmp_path / "source-registry-active.json", [])} == {
        UNRELATED_ID
    }
    rejected_rows = load_json_array(tmp_path / "source-registry-rejected.json", [])
    assert [(row["id"], row["registryState"]) for row in rejected_rows] == [
        (seed_sync.BIT11_RECRUITEE_ID, "rejected")
    ]


def test_seed_sync_preserves_newer_observations_on_canonical_rows(tmp_path: Path) -> None:
    active = copy.deepcopy([dict(row) for row in seed_sync.CANONICAL_ACTIVE_ROWS])
    active[0]["jobsFound"] = 150
    active[0]["lastProbedAt"] = "2026-12-20T00:00:00+00:00"
    active[1]["jobsFound"] = 9
    _write_state(tmp_path, {"active": active, "pending": [], "rejected": []})
    before = _storage_snapshot(tmp_path)

    receipt = seed_sync.run_seed_sync(tmp_path, now_iso_fn=lambda: NOW)

    assert receipt["status"] == "noop"
    assert receipt["changed"] is False
    assert _storage_snapshot(tmp_path) == before
    rows = load_json_array(tmp_path / "source-registry-active.json", [])
    assert (
        next(row for row in rows if row["id"] == seed_sync.RIOT_GREENHOUSE_ID)["jobsFound"] == 150
    )


def test_seed_sync_absent_registry_is_noop_without_writes(tmp_path: Path) -> None:
    entries_before = sorted(path.name for path in tmp_path.iterdir())
    receipt = seed_sync.run_seed_sync(tmp_path, now_iso_fn=lambda: NOW)
    assert receipt["ok"] is True
    assert receipt["status"] == "noop"
    assert receipt["changed"] is False
    assert sorted(path.name for path in tmp_path.iterdir()) == entries_before


def test_seed_sync_skips_non_json_authority(tmp_path: Path) -> None:
    _write_state(tmp_path)
    get_storage_store(tmp_path).set_authority_mode(
        "sourceRegistry", "sqlite", reason="test fixture"
    )
    close_storage_stores()
    before = _storage_snapshot(tmp_path)
    try:
        receipt = seed_sync.run_seed_sync(tmp_path, now_iso_fn=lambda: NOW)
    finally:
        close_storage_stores()
    assert receipt["ok"] is True
    assert receipt["status"] == "skipped"
    assert receipt["errorCode"] == "unsupported_authority"
    assert receipt["changed"] is False
    assert _storage_snapshot(tmp_path) == before
    assert _backup_dirs(tmp_path) == []


def test_seed_sync_backup_failure_leaves_storage_unchanged(tmp_path: Path, monkeypatch) -> None:
    _write_state(tmp_path)
    before = _storage_snapshot(tmp_path)

    def fail_backup(_data_dir: Path) -> Path:
        raise OSError("no space left")

    monkeypatch.setattr(seed_sync, "_backup_storage", fail_backup)
    receipt = seed_sync.run_seed_sync(tmp_path, now_iso_fn=lambda: NOW)
    assert receipt["ok"] is False
    assert receipt["errorCode"] == "backup_failed"
    assert _storage_snapshot(tmp_path) == before
    assert _backup_dirs(tmp_path) == []


def test_seed_sync_save_failure_restores_backup(tmp_path: Path, monkeypatch) -> None:
    _write_state(tmp_path)
    before = _storage_snapshot(tmp_path)

    def fail_save(_active, _pending, _rejected, _state) -> None:
        (tmp_path / "source-registry-active.jsonl").write_text("partial", encoding="utf-8")
        raise RuntimeError("disk full")

    monkeypatch.setattr(seed_sync, "save_registry_state_atomic", fail_save)
    receipt = seed_sync.run_seed_sync(tmp_path, now_iso_fn=lambda: NOW)
    assert receipt["ok"] is False
    assert receipt["errorCode"] == "save_failed"
    assert "disk full" in receipt["error"]
    assert _storage_snapshot(tmp_path) == before
    assert len(_backup_dirs(tmp_path)) == 1


def test_seed_sync_marker_failure_restores_backup(tmp_path: Path, monkeypatch) -> None:
    _write_state(tmp_path)
    before = _storage_snapshot(tmp_path)

    def fail_marker(data_dir: Path, *, now_iso: str, backup_dir: Path) -> None:
        (data_dir / seed_sync.MARKER_FILENAME).write_text('{"partial": true}', encoding="utf-8")
        raise OSError("marker disk full")

    monkeypatch.setattr(seed_sync, "_write_marker", fail_marker)
    receipt = seed_sync.run_seed_sync(tmp_path, now_iso_fn=lambda: NOW)
    assert receipt["ok"] is False
    assert receipt["errorCode"] == "marker_failed"
    assert "marker disk full" in receipt["error"]
    assert _storage_snapshot(tmp_path) == before
    assert len(_backup_dirs(tmp_path)) == 1


def test_seed_sync_rejects_corrupt_tombstone_storage(tmp_path: Path) -> None:
    _write_state(tmp_path)
    (tmp_path / seed_sync.TOMBSTONES_FILENAME).write_text("{broken", encoding="utf-8")
    before = _storage_snapshot(tmp_path)
    receipt = seed_sync.run_seed_sync(tmp_path, now_iso_fn=lambda: NOW)
    assert receipt["ok"] is False
    assert receipt["errorCode"] == "read_failed"
    assert "tombstones" in receipt["error"]
    assert _storage_snapshot(tmp_path) == before
    assert _backup_dirs(tmp_path) == []


def test_seed_sync_verification_failure_restores_backup(tmp_path: Path, monkeypatch) -> None:
    _write_state(tmp_path)
    before = _storage_snapshot(tmp_path)
    original_save = seed_sync.save_registry_state_atomic

    def corrupt_save(active, pending, rejected, state) -> None:
        corrupted = copy.deepcopy(state)
        for row in corrupted["active"]:
            if row.get("id") == UNRELATED_ID:
                row["studio"] = "Corrupted Studio"
        original_save(active, pending, rejected, corrupted)

    monkeypatch.setattr(seed_sync, "save_registry_state_atomic", corrupt_save)
    receipt = seed_sync.run_seed_sync(tmp_path, now_iso_fn=lambda: NOW)
    assert receipt["ok"] is False
    assert receipt["errorCode"] == "verification_failed"
    assert receipt["verification"]["ok"] is False
    assert _storage_snapshot(tmp_path) == before
    assert len(_backup_dirs(tmp_path)) == 1


def test_seed_sync_rejects_unexpected_conflicting_rows(tmp_path: Path) -> None:
    state = _legacy_state()
    state["active"].append(
        {
            "id": "static:listing_url:https://www.riotgames.com/legacy-alias",
            "name": "Riot Games (Manual Website)",
            "adapter": "static",
            "studio": "Riot Games",
            "registryState": "active",
            "listing_url": "https://www.riotgames.com/legacy-alias",
        }
    )
    _write_state(tmp_path, state)
    before = _storage_snapshot(tmp_path)
    receipt = seed_sync.run_seed_sync(tmp_path, now_iso_fn=lambda: NOW)
    assert receipt["ok"] is False
    assert receipt["errorCode"] == "unexpected_conflicting_rows"
    assert receipt["conflicts"] == [
        {"id": "static:listing_url:https://www.riotgames.com/legacy-alias", "bucket": "active"}
    ]
    assert _storage_snapshot(tmp_path) == before
    assert _backup_dirs(tmp_path) == []


def test_seed_sync_lock_timeout_returns_timeout_receipt(tmp_path: Path, monkeypatch) -> None:
    _write_state(tmp_path)
    before = _storage_snapshot(tmp_path)

    def raise_timeout(*_args, **_kwargs):
        raise seed_sync.SourceRegistryWriteLockTimeout("busy")

    monkeypatch.setattr(seed_sync, "source_registry_write_lock", raise_timeout)
    receipt = seed_sync.run_seed_sync(tmp_path, now_iso_fn=lambda: NOW)
    assert receipt["ok"] is False
    assert receipt["status"] == "timeout"
    assert receipt["errorCode"] == "lock_timeout"
    assert _storage_snapshot(tmp_path) == before
