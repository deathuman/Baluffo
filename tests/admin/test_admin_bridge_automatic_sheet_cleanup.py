"""Autonomous dead-sheet cleanup at bridge startup.

The app must clean the live registry without an admin token or external
command: once at startup, with live expected counts, backup/verify/restore,
no writes on a no-op or non-JSON authority, and one Operations Activity row
only when rows changed. Duplicate repoints and Robot Squid stay unchanged.
"""

from __future__ import annotations

import json
import threading
import time
from pathlib import Path
from typing import Any
from unittest import mock

from src import admin_bridge
from src import source_registry_io as source_registry_io_mod
from src import source_registry_io_load as source_registry_io_load_mod
from src.bridge import source_registry_sheet_cleanup as sheet_cleanup_mod
from src.bridge import source_registry_sheet_cleanup_automatic as automatic_mod
from src.bridge.source_registry_sheet_cleanup import URL_FIXES
from src.bridge.storage_health import close_storage_stores, get_storage_store
from src.source_registry import load_json_array, save_registry_state_atomic

DEAD_URL = (
    "https://docs.google.com/spreadsheets/d/"
    "1nHKWmwElNhap2It0jY7QHaRIdWojhaKt6Mll4UBOTT4/edit?gid=567781753"
)
MAGLAB_ID = "static:listing_url:https://maglab.com.tr/career/"
MAGLAB_TARGET = "https://www.maglab.com.tr/careers"
OFFROAD_ID = "static:listing_url:https://offroadgames.co/join-us.html"
REBELLION_ID = "static:listing_url:https://careers.rebellion.com/#vacancies"
APPLOVIN_ID = "static:listing_url:https://www.applovin.com/jobs/"
ROBOTSQUID_ID = "static:listing_url:https://www.robotsquid.com/careers"
OLD_URLS = {
    MAGLAB_ID: "https://maglab.com.tr/career/",
    OFFROAD_ID: "https://offroadgames.co/join-us.html",
    REBELLION_ID: "https://careers.rebellion.com/#vacancies",
    APPLOVIN_ID: "https://www.applovin.com/en",
    ROBOTSQUID_ID: "https://www.robotsquid.com/careers",
}


def _row(source_id: str, name: str, url: str, *, state: str = "active") -> dict[str, Any]:
    return {
        "id": source_id,
        "name": name,
        "adapter": "static",
        "studio": name.split(" (")[0],
        "registryState": state,
        "pendingReason": "site_changed_static_source" if state == "pending" else "",
        "evidenceSource": "game_studios_sheet",
        "careersUrl": url,
        "listing_url": url,
        "pages": [url],
        "sourceDirectoryEntryUrl": url,
        "discoveryMethod": "sheet_directory",
        "discoveryStage": "sheet_directory",
        "evidenceTypes": ["sheet_directory", "sheet_row", "sheet_roles_open_yes"],
        "sourceDirectory": "game_studios_sheet",
        "sourceDirectoryUrl": DEAD_URL,
        "keepMe": "unchanged",
    }


def _seed_fixture(root: Path) -> None:
    active = [
        _row(MAGLAB_ID, "MagicLab Game Technologies (Sheet)", OLD_URLS[MAGLAB_ID]),
        _row(OFFROAD_ID, "Offroad Games (Sheet)", OLD_URLS[OFFROAD_ID]),
        _row(REBELLION_ID, "Rebellion (Sheet)", OLD_URLS[REBELLION_ID]),
        _row(APPLOVIN_ID, "AppLovin (Sheet)", OLD_URLS[APPLOVIN_ID]),
    ]
    pending = [_row(ROBOTSQUID_ID, "Robot Squid (Sheet)", OLD_URLS[ROBOTSQUID_ID], state="pending")]
    for path in root.glob("source-registry-*"):
        if path.is_file():
            path.unlink()
    (root / "source-registry-active.json").write_text(json.dumps(active), encoding="utf-8")
    (root / "source-registry-pending.json").write_text(json.dumps(pending), encoding="utf-8")
    (root / "source-registry-rejected.json").write_text("[]\n", encoding="utf-8")
    get_storage_store(root).set_authority_mode("sourceRegistry", "json", reason="test fixture")


def _storage_snapshot(root: Path) -> dict[str, bytes]:
    return {
        path.name: path.read_bytes()
        for path in root.iterdir()
        if path.is_file() and path.name.startswith("source-registry-")
    }


def _backup_dirs(root: Path) -> list[Path]:
    return sorted(root.glob("source-registry-sheet-cleanup-backup-*"))


def _startup_cleanup_rows() -> list[dict[str, Any]]:
    return [
        row
        for row in admin_bridge.get_lifecycle_recent_runs()
        if str(row.get("type") or "") == automatic_mod.TASK_TYPE
    ]


def _startup_mocks():
    return (
        mock.patch(
            "src.bridge.admin_task_runtime.cleanup_runtime_evidence_journals",
            return_value={"checked": 0, "quarantined": [], "errors": []},
        ),
        mock.patch(
            "src.bridge.admin_task_runtime.compact_registry_journals",
            return_value={"checked": 0, "compacted": [], "errors": []},
        ),
        mock.patch.object(admin_bridge, "cleanup_stale_startup_tasks", return_value={}),
        mock.patch.object(admin_bridge, "schedule_startup_sync_pull", return_value={}),
        mock.patch.object(
            admin_bridge.admin_entrypoint_services_mod,
            "get_pipeline_schedule_service",
            return_value=mock.Mock(
                start_background_polling=mock.Mock(return_value={"started": False})
            ),
        ),
        mock.patch.object(
            admin_bridge,
            "_get_discovery_service",
            return_value=mock.Mock(drain_pending_registry_reconciliation=mock.Mock(return_value=0)),
        ),
        mock.patch(
            "src.bridge.admin_task_runtime.run_seed_sync",
            return_value={
                "ok": True,
                "status": "noop",
                "changed": False,
                "changedCount": 0,
            },
        ),
    )


def _run_startup() -> dict[str, Any]:
    patches = _startup_mocks()
    for patcher in patches:
        patcher.start()
    try:
        result: dict[str, Any] = admin_bridge.on_bridge_started()
        return result
    finally:
        for patcher in reversed(patches):
            patcher.stop()


def _run_cleanup(root: Path) -> dict[str, Any]:
    return automatic_mod.run_automatic_sheet_cleanup(
        root,
        lifecycle=admin_bridge._TASK_LIFECYCLE,
        now_iso=admin_bridge.now_iso,  # noqa: SLF001
    )


def test_startup_cleanup_runs_once_cleans_and_records_activity(
    admin_bridge_entrypoint_root: Path,
) -> None:
    _seed_fixture(admin_bridge_entrypoint_root)
    cleanup = _run_cleanup(admin_bridge_entrypoint_root)
    assert cleanup["ok"] is True
    assert cleanup["status"] == "applied"
    assert cleanup["changed"] is True
    assert cleanup["changedCount"] == 5
    assert cleanup["activeSheetRows"] == 4
    assert cleanup["pendingSheetRows"] == 1
    assert cleanup["duplicateUrlFixesSkipped"] == 3
    assert cleanup["unresolvedUrlFixesSkipped"] == 1
    assert cleanup["activityRecorded"] is True
    assert Path(cleanup["backupPath"]).is_dir()
    active = {
        row["id"]: row
        for row in load_json_array(admin_bridge_entrypoint_root / "source-registry-active.json")
    }
    pending = {
        row["id"]: row
        for row in load_json_array(admin_bridge_entrypoint_root / "source-registry-pending.json")
    }
    assert active[MAGLAB_ID]["careersUrl"] == MAGLAB_TARGET
    for source_id in (OFFROAD_ID, REBELLION_ID, APPLOVIN_ID, ROBOTSQUID_ID):
        row = pending[source_id] if source_id == ROBOTSQUID_ID else active[source_id]
        assert row["careersUrl"] == OLD_URLS[source_id]
        assert row["listing_url"] == OLD_URLS[source_id]
        assert "sourceDirectory" not in row
        assert row["evidenceSource"] == "url"
    assert active[MAGLAB_ID]["keepMe"] == "unchanged"

    rows = _startup_cleanup_rows()
    assert len(rows) == 1
    row = rows[0]
    assert row["status"] == "ok"
    assert row["lifecycleStatus"] == "succeeded"
    summary = row["summary"]
    assert summary["activeSheetRows"] == 4
    assert summary["pendingSheetRows"] == 1
    assert summary["changedRows"] == 5
    assert summary["duplicateUrlFixesSkipped"] == 3
    assert summary["unresolvedUrlFixesSkipped"] == 1
    assert row["taskProgress"]["phaseLabel"] == "Sheet cleanup"
    stored_before = _storage_snapshot(admin_bridge_entrypoint_root)
    backups_before = _backup_dirs(admin_bridge_entrypoint_root)
    entries_before = sorted(path.name for path in admin_bridge_entrypoint_root.iterdir())
    second = _run_cleanup(admin_bridge_entrypoint_root)
    assert second["status"] == "noop"
    assert second["changed"] is False
    assert second["changedCount"] == 0
    assert second["backupPath"] == ""
    assert second["activityRecorded"] is False
    assert _storage_snapshot(admin_bridge_entrypoint_root) == stored_before
    assert _backup_dirs(admin_bridge_entrypoint_root) == backups_before
    assert sorted(path.name for path in admin_bridge_entrypoint_root.iterdir()) == entries_before
    assert len(_startup_cleanup_rows()) == 1

    # P8 moves JSON authority to SQLite before startup cleanup, so the retired
    # JSON-only cleanup step skips without changing the migrated rows.
    startup = _run_startup()
    assert startup["sheetCleanup"]["status"] == "skipped"
    assert startup["sheetCleanup"]["errorCode"] == "unsupported_authority"
    assert startup["sheetCleanup"]["changed"] is False
    assert len(_startup_cleanup_rows()) == 1


def test_startup_cleanup_noop_writes_nothing_on_clean_registry(
    admin_bridge_entrypoint_root: Path,
) -> None:
    clean = {
        "id": MAGLAB_ID,
        "name": "MagicLab",
        "adapter": "static",
        "registryState": "active",
        "careersUrl": MAGLAB_TARGET,
        "listing_url": MAGLAB_TARGET,
        "pages": [MAGLAB_TARGET],
    }
    (admin_bridge_entrypoint_root / "source-registry-active.json").write_text(
        json.dumps([clean]), encoding="utf-8"
    )
    (admin_bridge_entrypoint_root / "source-registry-pending.json").write_text(
        "[]\n", encoding="utf-8"
    )
    (admin_bridge_entrypoint_root / "source-registry-rejected.json").write_text(
        "[]\n", encoding="utf-8"
    )
    get_storage_store(admin_bridge_entrypoint_root).set_authority_mode(
        "sourceRegistry", "json", reason="test fixture"
    )
    stored_before = _storage_snapshot(admin_bridge_entrypoint_root)
    entries_before = sorted(path.name for path in admin_bridge_entrypoint_root.iterdir())

    result = _run_cleanup(admin_bridge_entrypoint_root)

    assert result["ok"] is True
    assert result["status"] == "noop"
    assert result["changed"] is False
    assert result["backupPath"] == ""
    assert result["activityRecorded"] is False
    assert _storage_snapshot(admin_bridge_entrypoint_root) == stored_before
    assert sorted(path.name for path in admin_bridge_entrypoint_root.iterdir()) == entries_before
    assert _backup_dirs(admin_bridge_entrypoint_root) == []
    assert _startup_cleanup_rows() == []


def test_startup_cleanup_failure_restores_storage_and_does_not_block_startup(
    admin_bridge_entrypoint_root: Path, monkeypatch
) -> None:
    _seed_fixture(admin_bridge_entrypoint_root)
    before = _storage_snapshot(admin_bridge_entrypoint_root)
    continued: list[str] = []

    def fail_after_journal(_active, _pending, _rejected, _state) -> None:
        (admin_bridge_entrypoint_root / "source-registry-active.jsonl").write_text(
            "new journal", encoding="utf-8"
        )
        raise RuntimeError("disk full")

    monkeypatch.setattr(sheet_cleanup_mod, "save_registry_state_atomic", fail_after_journal)

    def record_stale_cleanup(*_args, **_kwargs) -> dict:
        continued.append("stale_cleanup")
        return {}

    cleanup = _run_cleanup(admin_bridge_entrypoint_root)

    assert cleanup["ok"] is False
    assert cleanup["status"] == "failed"
    assert cleanup["errorCode"] == "save_failed"
    assert "disk full" in cleanup["error"]
    assert cleanup["changed"] is False
    assert cleanup["activityRecorded"] is True
    assert Path(cleanup["backupPath"]).is_dir()
    assert _storage_snapshot(admin_bridge_entrypoint_root) == before
    assert not (admin_bridge_entrypoint_root / "source-registry-active.jsonl").exists()
    patches = list(_startup_mocks())
    patches[2] = mock.patch.object(
        admin_bridge,
        "cleanup_stale_startup_tasks",
        side_effect=record_stale_cleanup,
    )
    for patcher in patches:
        patcher.start()
    try:
        startup = admin_bridge.on_bridge_started()
    finally:
        for patcher in reversed(patches):
            patcher.stop()
    assert startup["sheetCleanup"]["status"] == "skipped"
    assert startup["sheetCleanup"]["errorCode"] == "unsupported_authority"
    assert continued == ["stale_cleanup"]
    rows = _startup_cleanup_rows()
    assert len(rows) == 1
    row = rows[0]
    assert row["lifecycleStatus"] == "failed"
    assert row["terminalReason"] == "save_failed"
    assert row["summary"]["errorCode"] == "save_failed"
    assert "disk full" in row["summary"]["error"]
    assert row["summary"]["backupPath"] == cleanup["backupPath"]
    assert row["taskProgress"]["phaseKey"] == "failed"


def test_startup_cleanup_skips_non_json_authority(
    admin_bridge_entrypoint_root: Path,
) -> None:
    _seed_fixture(admin_bridge_entrypoint_root)
    get_storage_store(admin_bridge_entrypoint_root).set_authority_mode(
        "sourceRegistry", "sqlite", reason="test fixture"
    )
    close_storage_stores()
    before_files = _storage_snapshot(admin_bridge_entrypoint_root)
    before_entries = sorted(path.name for path in admin_bridge_entrypoint_root.iterdir())

    result = _run_cleanup(admin_bridge_entrypoint_root)

    assert result["ok"] is True
    assert result["status"] == "skipped"
    assert result["errorCode"] == "unsupported_authority"
    assert result["changed"] is False
    assert result["activityRecorded"] is False
    assert _storage_snapshot(admin_bridge_entrypoint_root) == before_files
    assert sorted(path.name for path in admin_bridge_entrypoint_root.iterdir()) == before_entries
    assert _startup_cleanup_rows() == []


def test_automatic_cleanup_deadline_blocks_write_after_backup(
    admin_bridge_entrypoint_root: Path, monkeypatch
) -> None:
    _seed_fixture(admin_bridge_entrypoint_root)
    before = _storage_snapshot(admin_bridge_entrypoint_root)
    now = [100.0]
    original_backup = sheet_cleanup_mod._backup_storage  # noqa: SLF001

    def slow_backup(data_dir: Path) -> Path:
        backup_dir = original_backup(data_dir)
        now[0] = 200.0
        return backup_dir

    monkeypatch.setattr(sheet_cleanup_mod, "time", mock.Mock(monotonic=lambda: now[0]))
    monkeypatch.setattr(sheet_cleanup_mod, "_backup_storage", slow_backup)
    status, receipt = sheet_cleanup_mod.cleanup_sheet_metadata_automatic(
        admin_bridge_entrypoint_root,
        deadline_monotonic=150.0,
    )

    assert status == 1
    assert receipt["errorCode"] == "cleanup_timeout"
    assert "before save" in str(receipt["error"])
    assert _storage_snapshot(admin_bridge_entrypoint_root) == before
    assert len(_backup_dirs(admin_bridge_entrypoint_root)) == 1
    assert _startup_cleanup_rows() == []


def test_automatic_cleanup_deadline_after_save_keeps_verified_work(
    admin_bridge_entrypoint_root: Path, monkeypatch
) -> None:
    _seed_fixture(admin_bridge_entrypoint_root)
    now = [100.0]
    original_save = sheet_cleanup_mod.save_registry_state_atomic

    def slow_save(*args: Any, **kwargs: Any) -> None:
        original_save(*args, **kwargs)
        now[0] = 200.0

    monkeypatch.setattr(sheet_cleanup_mod, "time", mock.Mock(monotonic=lambda: now[0]))
    monkeypatch.setattr(sheet_cleanup_mod, "save_registry_state_atomic", slow_save)
    status, receipt = sheet_cleanup_mod.cleanup_sheet_metadata_automatic(
        admin_bridge_entrypoint_root,
        deadline_monotonic=150.0,
    )

    assert status == 0
    assert receipt["ok"] is True
    assert receipt["changed"] is True
    assert receipt["changedCount"] == 5
    assert len(_backup_dirs(admin_bridge_entrypoint_root)) == 1
    assert _startup_cleanup_rows() == []
    active = load_json_array(admin_bridge_entrypoint_root / "source-registry-active.json")
    rows = {row["id"]: row for row in active}
    assert rows[MAGLAB_ID]["careersUrl"] == MAGLAB_TARGET
    assert "sourceDirectory" not in rows[MAGLAB_ID]


def test_activity_failure_does_not_hide_applied_cleanup(
    admin_bridge_entrypoint_root: Path,
) -> None:
    _seed_fixture(admin_bridge_entrypoint_root)

    class FailingLifecycle:
        def start_run(self, *_args, **_kwargs) -> None:
            raise KeyError("activity store down")

        def fail_run(self, *_args, **_kwargs) -> None:
            raise KeyError("activity store down")

    result = automatic_mod.run_automatic_sheet_cleanup(
        admin_bridge_entrypoint_root,
        lifecycle=FailingLifecycle(),
        now_iso=admin_bridge.now_iso,
    )

    assert result["ok"] is True
    assert result["status"] == "applied"
    assert result["changed"] is True
    assert result["changedCount"] == 5
    assert result["activityRecorded"] is False
    assert Path(result["backupPath"]).is_dir()
    active = load_json_array(admin_bridge_entrypoint_root / "source-registry-active.json")
    rows = {row["id"]: row for row in active}
    assert rows[MAGLAB_ID]["careersUrl"] == MAGLAB_TARGET


def test_startup_cleanup_timeout_is_hard_capped(tmp_path: Path, monkeypatch) -> None:
    release = threading.Event()

    def blocked_cleanup(*_args, **_kwargs):
        release.wait(5.0)
        return 0, {"ok": True, "applied": False, "changed": False, "perRowChanges": []}

    monkeypatch.setattr(automatic_mod, "cleanup_sheet_metadata_automatic", blocked_cleanup)
    started = time.monotonic()
    try:
        result = automatic_mod.run_automatic_sheet_cleanup(
            tmp_path,
            timeout_s=0.05,
            lock_timeout_s=0.05,
        )
    finally:
        release.set()
    elapsed = time.monotonic() - started

    assert elapsed < 1.0  # timing-ok: hard cap must return promptly
    assert result["ok"] is False
    assert result["status"] == "timeout"
    assert result["errorCode"] == "cleanup_timeout"
    assert result["changed"] is False
    assert result["activityRecorded"] is False


def test_startup_cleanup_timeout_records_one_failed_activity_row(
    admin_bridge_entrypoint_root: Path, monkeypatch
) -> None:
    release = threading.Event()

    def blocked_cleanup(*_args, **_kwargs):
        release.wait(5.0)
        return 0, {"ok": True, "applied": False, "changed": False, "perRowChanges": []}

    monkeypatch.setattr(automatic_mod, "cleanup_sheet_metadata_automatic", blocked_cleanup)
    try:
        result = automatic_mod.run_automatic_sheet_cleanup(
            admin_bridge_entrypoint_root,
            lifecycle=admin_bridge._TASK_LIFECYCLE,  # noqa: SLF001
            now_iso=admin_bridge.now_iso,
            timeout_s=0.05,
            lock_timeout_s=0.05,
        )
    finally:
        release.set()

    assert result["status"] == "timeout"
    assert result["errorCode"] == "cleanup_timeout"
    assert result["activityRecorded"] is True
    rows = _startup_cleanup_rows()
    assert len(rows) == 1
    row = rows[0]
    assert row["lifecycleStatus"] == "failed"
    assert row["terminalReason"] == "cleanup_timeout"
    assert row["summary"]["errorCode"] == "cleanup_timeout"
    assert row["taskProgress"]["phaseKey"] == "timeout"
    time.sleep(0.05)
    assert len(_startup_cleanup_rows()) == 1


def test_startup_cleanup_on_live_sized_registry_finishes_and_cleans(
    admin_bridge_entrypoint_root: Path,
) -> None:
    active: list[dict[str, Any]] = []
    pending: list[dict[str, Any]] = []
    for path in admin_bridge_entrypoint_root.glob("source-registry-*"):
        if path.is_file():
            path.unlink()
    get_storage_store(admin_bridge_entrypoint_root).set_authority_mode(
        "sourceRegistry", "json", reason="test fixture"
    )
    fix_items = list(URL_FIXES.items())
    for index in range(2529):
        if index < len(fix_items):
            source_id, target = fix_items[index]
            if ":listing_url:" in source_id:
                old_url = source_id.split(":listing_url:", 1)[1]
            else:
                old_url = "https://old-heartmachine.example/careers"
            active.append(_row(source_id, f"Studio {index} (Sheet)", old_url))
        elif index < 412:
            url = f"https://sheet{index}.example/careers"
            active.append(_row(f"static:listing_url:{url}", f"Sheet {index} (Sheet)", url))
        else:
            url = f"https://static{index}.example/careers"
            active.append(
                {
                    "id": f"static:listing_url:{url}",
                    "name": f"Static {index} (static)",
                    "adapter": "static",
                    "registryState": "active",
                    "evidenceSource": "gamedevmap",
                    "careersUrl": url,
                    "listing_url": url,
                    "pages": [url],
                    "sourceDirectoryEntryUrl": url,
                    "discoveryMethod": "gamedevmap",
                    "discoveryStage": "generic_static",
                    "evidenceTypes": ["gamedevmap_directory"],
                    "sourceDirectory": "gamedevmap",
                    "sourceDirectoryUrl": "https://www.gamedevmap.com/",
                    "notes": "live-sized registry row " * 8,
                }
            )
    for index in range(1429):
        if index == 0:
            pending.append(
                _row(ROBOTSQUID_ID, "Robot Squid (Sheet)", OLD_URLS[ROBOTSQUID_ID], state="pending")
            )
        elif index < 49:
            url = f"https://pending{index}.example/careers"
            pending.append(
                _row(f"static:listing_url:{url}", f"Pending {index} (Sheet)", url, state="pending")
            )
        else:
            url = f"https://pendingstatic{index}.example/careers"
            pending.append(
                {
                    "id": f"static:listing_url:{url}",
                    "name": f"Pending Static {index} (static)",
                    "adapter": "static",
                    "registryState": "pending",
                    "evidenceSource": "gamedevmap",
                    "careersUrl": url,
                    "listing_url": url,
                    "pages": [url],
                    "sourceDirectoryEntryUrl": url,
                    "discoveryMethod": "gamedevmap",
                    "discoveryStage": "generic_static",
                    "evidenceTypes": ["gamedevmap_directory"],
                    "sourceDirectory": "gamedevmap",
                    "sourceDirectoryUrl": "https://www.gamedevmap.com/",
                }
            )
    save_registry_state_atomic(
        admin_bridge_entrypoint_root / "source-registry-active.json",
        admin_bridge_entrypoint_root / "source-registry-pending.json",
        admin_bridge_entrypoint_root / "source-registry-rejected.json",
        {"active": active, "pending": pending, "rejected": []},
    )

    started = time.monotonic()
    result = automatic_mod.run_automatic_sheet_cleanup(
        admin_bridge_entrypoint_root,
        lifecycle=admin_bridge._TASK_LIFECYCLE,  # noqa: SLF001
        now_iso=admin_bridge.now_iso,
        timeout_s=15.0,
        lock_timeout_s=10.0,
    )
    elapsed = time.monotonic() - started

    assert elapsed < 10.0  # timing-ok: live-sized cleanup must be well inside the 15s cap
    assert result["ok"] is True
    assert result["status"] == "applied"
    assert result["changedCount"] == 461
    assert result["activeSheetRows"] == 412
    assert result["pendingSheetRows"] == 49
    assert result["duplicateUrlFixesSkipped"] == 2
    assert result["unresolvedUrlFixesSkipped"] == 1
    assert result["activityRecorded"] is True
    assert Path(result["backupPath"]).is_dir()
    loaded_active = load_json_array(admin_bridge_entrypoint_root / "source-registry-active.json")
    loaded_pending = load_json_array(admin_bridge_entrypoint_root / "source-registry-pending.json")
    assert len(loaded_active) == 2529
    assert len(loaded_pending) == 1429
    assert all("sourceDirectory" not in row for row in loaded_active if "(Sheet)" in row["name"])
    rows = _startup_cleanup_rows()
    assert len(rows) == 1
    assert rows[0]["lifecycleStatus"] == "succeeded"
    assert rows[0]["summary"]["changedRows"] == 461
    assert rows[0]["summary"]["activeSheetRows"] == 412
    assert rows[0]["summary"]["pendingSheetRows"] == 49


def _normal_registry_row(index: int, state: str) -> dict[str, Any]:
    url = f"https://catalog{index}.example/careers"
    return {
        "id": f"static:listing_url:{url}",
        "name": f"Catalog {index} (static)",
        "adapter": "static",
        "studio": f"Catalog {index}",
        "registryState": state,
        "pendingReason": "",
        "evidenceSource": "gamedevmap",
        "careersUrl": url,
        "listing_url": url,
        "pages": [url],
        "sourceDirectoryEntryUrl": url,
        "discoveryMethod": "gamedevmap",
        "discoveryStage": "generic_static",
        "evidenceTypes": ["gamedevmap_directory"],
        "sourceDirectory": "gamedevmap",
        "sourceDirectoryUrl": "https://www.gamedevmap.com/",
        "keepMe": "unchanged",
    }


def test_startup_cleanup_317_sheet_rows_with_repoint_index_meets_deadline(
    admin_bridge_entrypoint_root: Path, monkeypatch
) -> None:
    active: list[dict[str, Any]] = []
    pending: list[dict[str, Any]] = []
    for path in admin_bridge_entrypoint_root.glob("source-registry-*"):
        if path.is_file():
            path.unlink()
    get_storage_store(admin_bridge_entrypoint_root).set_authority_mode(
        "sourceRegistry", "json", reason="test slow sheet cleanup"
    )
    for index in range(2529):
        if index == 0:
            active.append(
                _row(MAGLAB_ID, "MagicLab Game Technologies (Sheet)", OLD_URLS[MAGLAB_ID])
            )
        elif index < 280:
            url = f"https://sheetstudio{index}.example/careers"
            active.append(_row(f"static:listing_url:{url}", f"Sheet Studio {index} (Sheet)", url))
        else:
            active.append(_normal_registry_row(index, "active"))
    for index in range(1429):
        if index < 37:
            url = f"https://sheetpending{index}.example/careers"
            pending.append(
                _row(
                    f"static:listing_url:{url}",
                    f"Sheet Pending {index} (Sheet)",
                    url,
                    state="pending",
                )
            )
        else:
            pending.append(_normal_registry_row(10000 + index, "pending"))
    save_registry_state_atomic(
        admin_bridge_entrypoint_root / "source-registry-active.json",
        admin_bridge_entrypoint_root / "source-registry-pending.json",
        admin_bridge_entrypoint_root / "source-registry-rejected.json",
        {"active": active, "pending": pending, "rejected": []},
    )

    now = [100.0]
    metadata_loads: list[int] = []
    repoint_builds: list[int] = []
    original_metadata_load = source_registry_io_load_mod._load_json_object_from_storage_checked  # noqa: SLF001

    def slow_metadata_load(path: Path, fallback: dict[str, Any]) -> tuple[dict[str, Any], str]:
        if Path(path).name == "source-registry-metadata.json.gz":
            metadata_loads.append(1)
            now[0] += 1.9
        return original_metadata_load(path, fallback)

    original_write = source_registry_io_mod._write_json_payload_atomic  # noqa: SLF001

    def slow_metadata_write(path: Path, payload: Any, **kwargs: Any) -> bool:
        if Path(path).name in {
            "source-registry-metadata.json",
            "source-registry-metadata.json.gz",
        }:
            now[0] += 1.5
        return original_write(path, payload, **kwargs)

    original_build = sheet_cleanup_mod.build_repoint_index

    def slow_repoint_build(**kwargs: Any) -> Any:
        repoint_builds.append(1)
        now[0] += 1.0
        return original_build(**kwargs)

    monkeypatch.setattr(sheet_cleanup_mod, "time", mock.Mock(monotonic=lambda: now[0]))
    monkeypatch.setattr(automatic_mod, "time", mock.Mock(monotonic=lambda: now[0]))
    monkeypatch.setattr(
        source_registry_io_load_mod,
        "_load_json_object_from_storage_checked",
        slow_metadata_load,
    )
    monkeypatch.setattr(source_registry_io_mod, "_write_json_payload_atomic", slow_metadata_write)
    monkeypatch.setattr(sheet_cleanup_mod, "build_repoint_index", slow_repoint_build)

    started_virtual = now[0]
    result = automatic_mod.run_automatic_sheet_cleanup(
        admin_bridge_entrypoint_root,
        lifecycle=admin_bridge._TASK_LIFECYCLE,  # noqa: SLF001
        now_iso=admin_bridge.now_iso,
        timeout_s=15.0,
        lock_timeout_s=10.0,
    )
    virtual_elapsed = now[0] - started_virtual

    assert virtual_elapsed < 15.0
    assert len(metadata_loads) == 1
    assert len(repoint_builds) == 1
    assert result["ok"] is True
    assert result["status"] == "applied"
    assert result["changedCount"] == 317
    assert result["activeSheetRows"] == 280
    assert result["pendingSheetRows"] == 37
    assert result["activityRecorded"] is True
    loaded_active = load_json_array(admin_bridge_entrypoint_root / "source-registry-active.json")
    loaded_pending = load_json_array(admin_bridge_entrypoint_root / "source-registry-pending.json")
    active_by_id = {row["id"]: row for row in loaded_active}
    pending_by_id = {row["id"]: row for row in loaded_pending}
    assert len(loaded_active) == 2529
    assert len(loaded_pending) == 1429
    assert active_by_id[MAGLAB_ID]["careersUrl"] == MAGLAB_TARGET
    for row in [*active_by_id.values(), *pending_by_id.values()]:
        if "(Sheet)" not in str(row.get("name") or ""):
            continue
        assert "sourceDirectory" not in row
        assert "sourceDirectoryUrl" not in row
        assert row["evidenceSource"] == "url"
        assert row["discoveryMethod"] == "seed"
        assert row["discoveryStage"] == "curated_seed"
        assert row["evidenceTypes"] == ["seed_curated"]
        assert row["keepMe"] == "unchanged"
    assert (
        active_by_id["static:listing_url:https://catalog1000.example/careers"]["sourceDirectory"]
        == "gamedevmap"
    )


def test_startup_cleanup_keeps_late_verified_save_and_repairs_timeout_row(
    admin_bridge_entrypoint_root: Path, monkeypatch
) -> None:
    _seed_fixture(admin_bridge_entrypoint_root)
    save_started = threading.Event()
    release = threading.Event()
    original_save = sheet_cleanup_mod.save_registry_state_atomic

    def slow_save(*args: Any, **kwargs: Any) -> None:
        save_started.set()
        release.wait(2.0)
        original_save(*args, **kwargs)

    monkeypatch.setattr(sheet_cleanup_mod, "save_registry_state_atomic", slow_save)
    try:
        result = automatic_mod.run_automatic_sheet_cleanup(
            admin_bridge_entrypoint_root,
            lifecycle=admin_bridge._TASK_LIFECYCLE,  # noqa: SLF001
            now_iso=admin_bridge.now_iso,
            timeout_s=0.2,
            lock_timeout_s=0.1,
        )
        assert save_started.wait(2.0)
    finally:
        release.set()

    assert result["status"] == "timeout"
    assert result["errorCode"] == "cleanup_timeout"
    deadline = time.monotonic() + 3.0
    rows: list[dict[str, Any]] = []
    while time.monotonic() < deadline:
        rows = _startup_cleanup_rows()
        if rows and rows[0].get("lifecycleStatus") == "succeeded":
            break
        time.sleep(0.02)
    assert len(rows) == 1
    row = rows[0]
    assert row["lifecycleStatus"] == "succeeded"
    assert row["terminalReason"] == "completed"
    assert row["summary"]["changedRows"] == 5
    assert row["summary"].get("errorCode") in {"", None}
    loaded = load_json_array(admin_bridge_entrypoint_root / "source-registry-active.json")
    rows_by_id = {item["id"]: item for item in loaded}
    assert rows_by_id[MAGLAB_ID]["careersUrl"] == MAGLAB_TARGET
    assert "sourceDirectory" not in rows_by_id[MAGLAB_ID]
