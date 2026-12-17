"""The sheet cleanup tool preserves rows and is safe to apply.

It must remove only dead-sheet provenance keys on selected rows, apply only the
verified URL fixes, preserve ids/statuses/URLs elsewhere, require expected row
counts on apply, back up before writing, restore on failure, and be idempotent.
The fixture uses the live lean-row + metadata-sidecar storage layout.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import os
import time
from pathlib import Path

import pytest

from src.bridge import source_registry_sheet_cleanup as tool
from src.bridge.storage_health import close_storage_stores, get_storage_store
from src.source_registry import load_json_array
from src.source_registry_io import registry_storage_files


@pytest.fixture(autouse=True)
def _close_registry_stores():
    yield
    close_storage_stores()


CORE_FIELDS = (
    "id",
    "name",
    "adapter",
    "studio",
    "registryState",
    "pendingReason",
    "stateChangedAt",
    "stateChangedBy",
    "lastPromotedAt",
    "lastDemotedAt",
)
DEAD_URL = (
    "https://docs.google.com/spreadsheets/d/"
    "1nHKWmwElNhap2It0jY7QHaRIdWojhaKt6Mll4UBOTT4/edit?gid=567781753"
)
GSC_ID = "static:listing_url:https://gscgameworld.peopleforce.io/careers"
MAGLAB_ID = "static:listing_url:https://maglab.com.tr/career/"
YODO1_ID = "teamtailor:listing_url:https://careers.yodo1.com/jobs"
HEART_ID = "smartrecruiters:company_id:heartmachine"
ROBOTSQUID_ID = "static:listing_url:https://www.robotsquid.com/careers"
UNRELATED_ID = "greenhouse:slug:example"
PENDING_OTHER_ID = "manual:example:other"
MAGLAB_TARGET = "https://www.maglab.com.tr/careers"
HEART_TARGET = "https://www.heartmachine.com/careers"
URL_FIX_CASES = (
    (
        "static:listing_url:https://offroadgames.co/join-us.html",
        "https://offroadgames.co/join-us.html",
        "https://careers.legodigitalplay.com/jobs",
    ),
    (
        "static:listing_url:https://careers.rebellion.com/#vacancies",
        "https://careers.rebellion.com/#vacancies",
        "https://apply.workable.com/rebellion/",
    ),
    (MAGLAB_ID, "https://maglab.com.tr/career/", MAGLAB_TARGET),
    (
        "static:listing_url:https://www.zenimaxonline.com/careers",
        "https://www.zenimaxonline.com/en-us/careers",
        "https://careers.zenimax.com/us/en/zenimax-online-careers",
    ),
    (
        "static:listing_url:https://www.applovin.com/jobs/",
        "https://www.applovin.com/en",
        "https://www.applovin.com/en/careers",
    ),
    (HEART_ID, "https://careers.smartrecruiters.com/HeartMachine", HEART_TARGET),
)


def _write_gzip_json(path: Path, payload: object) -> None:
    with gzip.open(path, mode="wt", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False)


def _write_journal_payload(path: Path, payload: list[dict[str, object]]) -> None:
    serialized = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
    record = {
        "schemaVersion": 1,
        "contentHash": hashlib.sha256(serialized.encode("utf-8")).hexdigest(),
        "payload": payload,
    }
    path.write_text(json.dumps(record, ensure_ascii=False), encoding="utf-8")
    stamp = time.time() + 5
    os.utime(path, (stamp, stamp))


def _write_lean_registry(
    root: Path,
    active: list[dict[str, object]],
    pending: list[dict[str, object]],
) -> None:
    metadata: dict[str, dict[str, object]] = {}
    for bucket, rows in (("active", active), ("pending", pending)):
        core_rows = []
        for row in rows:
            core = {key: row[key] for key in CORE_FIELDS if key in row}
            sparse = {key: value for key, value in row.items() if key not in core}
            if sparse:
                metadata[str(row["id"])] = sparse
            core_rows.append(core)
        _write_gzip_json(root / f"source-registry-{bucket}.json.gz", core_rows)
    _write_gzip_json(root / "source-registry-metadata.json.gz", metadata)
    _write_gzip_json(root / "source-registry-rejected.json.gz", [])
    store = get_storage_store(root)
    store.set_authority_mode("sourceRegistry", "json", reason="test fixture")
    close_storage_stores()


def _row(
    source_id: str,
    name: str,
    url: str,
    *,
    state: str = "active",
    sheet: bool = True,
    evidence: str = "game_studios_sheet",
    pages: list[str] | None = None,
) -> dict[str, object]:
    row: dict[str, object] = {
        "id": source_id,
        "name": name,
        "adapter": "static" if source_id.startswith("static:") else "teamtailor",
        "studio": name.split(" (")[0],
        "registryState": state,
        "pendingReason": "site_changed_static_source" if state == "pending" else "",
        "stateChangedAt": "2026-09-09T08:30:04+00:00",
        "stateChangedBy": "test",
        "evidenceSource": evidence,
        "careersUrl": url,
        "listing_url": url,
        "pages": pages if pages is not None else [url],
        "sourceDirectoryEntryUrl": url,
        "discoveryMethod": "sheet_directory" if sheet else "gamedevmap",
        "discoveryStage": "sheet_directory" if sheet else "generic_static",
        "evidenceTypes": (
            ["sheet_directory", "sheet_row", "sheet_roles_open_yes"]
            if sheet
            else ["gamedevmap_directory"]
        ),
        "keepMe": "unchanged",
    }
    if sheet:
        row["sourceDirectory"] = "game_studios_sheet"
        row["sourceDirectoryUrl"] = DEAD_URL
    else:
        row["sourceDirectory"] = "gamedevmap"
        row["sourceDirectoryUrl"] = "https://www.gamedevmap.com/"
    return row


def _seed_fixture(root: Path) -> tuple[list[dict[str, object]], list[dict[str, object]]]:
    active = [
        _row(GSC_ID, "GSC Game World (Sheet)", "https://gscgameworld.peopleforce.io/careers"),
        _row(MAGLAB_ID, "MagicLab Game Technologies (Sheet)", "https://maglab.com.tr/career/"),
        {
            **_row(YODO1_ID, "Yodo1 Games (Teamtailor)", "https://careers.yodo1.com/jobs"),
            "adapter": "teamtailor",
            "sourceDirectory": "not-the-dead-sheet",
        },
        _row(HEART_ID, "Heart Machine (Sheet)", "https://careers.smartrecruiters.com/HeartMachine"),
        _row(
            UNRELATED_ID,
            "Example (GameDevMap)",
            "https://example.com/careers",
            sheet=False,
            evidence="gamedevmap",
        ),
    ]
    # Yodo1 is tied only by evidenceSource; no sourceDirectory fields exist on it.
    active[2].pop("sourceDirectory")
    active[2].pop("sourceDirectoryUrl")
    active[2].pop("sourceDirectoryEntryUrl")
    active[2]["discoveryMethod"] = "adapter_migration"
    active[2]["discoveryStage"] = "adapter_migration"
    active[2].pop("evidenceTypes")
    pending = [
        _row(
            ROBOTSQUID_ID,
            "Robot Squid (Sheet)",
            "https://www.robotsquid.com/careers",
            state="pending",
        ),
        _row(
            PENDING_OTHER_ID,
            "Other (manual)",
            "https://other.example/jobs",
            state="pending",
            sheet=False,
            evidence="manual",
        ),
    ]
    _write_lean_registry(root, active, pending)
    return active, pending


def test_dry_run_reports_plan_without_writing(tmp_path: Path) -> None:
    _seed_fixture(tmp_path)
    before_files = {path.name: path.read_bytes() for path in registry_storage_files(tmp_path)}
    status, receipt = tool.cleanup_sheet_metadata(tmp_path, apply=False)
    assert status == 0
    assert receipt["ok"] is True
    assert receipt["applied"] is False
    assert receipt["changed"] is False
    assert receipt["changedCount"] == 5
    assert receipt["sheetRows"] == {"active": 4, "pending": 1, "total": 5}
    gsc_change = next(item for item in receipt["perRowChanges"] if item["id"] == GSC_ID)
    assert {"discoveryMethod", "discoveryStage", "evidenceTypes"} <= set(
        gsc_change["fieldsChanged"]
    )
    assert receipt["backupPath"] is None
    assert receipt["verification"] is None
    fixes = {item["id"]: item for item in receipt["urlFixes"]}
    assert fixes[MAGLAB_ID]["newUrl"] == MAGLAB_TARGET
    assert fixes[MAGLAB_ID]["status"] == "would_change"
    assert fixes[HEART_ID]["newUrl"] == HEART_TARGET
    assert (
        fixes["static:listing_url:https://careers.rebellion.com/#vacancies"]["status"] == "missing"
    )
    assert receipt["skippedCounts"]["unresolvedUrlFix"] == 1
    assert any(
        row["id"] == ROBOTSQUID_ID and row["reason"] == "unresolved_url_fix"
        for row in receipt["skippedRows"]
    )
    assert {
        path.name: path.read_bytes() for path in registry_storage_files(tmp_path)
    } == before_files


def test_apply_cleans_metadata_and_preserves_rows(tmp_path: Path) -> None:
    _seed_fixture(tmp_path)
    status, receipt = tool.cleanup_sheet_metadata(
        tmp_path,
        apply=True,
        expect_active_sheet_rows=4,
        expect_pending_sheet_rows=1,
    )
    assert status == 0, receipt
    assert receipt["ok"] is True
    assert receipt["applied"] is True
    assert receipt["changed"] is True
    assert receipt["backupPath"]
    assert receipt["verification"] == {"ok": True}
    assert receipt["sheetRows"] == {"active": 4, "pending": 1, "total": 5}

    backup = Path(receipt["backupPath"])
    assert (backup / "source-registry-active.json.gz").exists()
    assert (backup / "source-registry-metadata.json.gz").exists()

    active = {row["id"]: row for row in load_json_array(tmp_path / "source-registry-active.json")}
    pending = {row["id"]: row for row in load_json_array(tmp_path / "source-registry-pending.json")}
    assert list(active) == [GSC_ID, MAGLAB_ID, YODO1_ID, HEART_ID, UNRELATED_ID]
    assert list(pending) == [ROBOTSQUID_ID, PENDING_OTHER_ID]
    for row in (
        active[GSC_ID],
        active[MAGLAB_ID],
        active[YODO1_ID],
        active[HEART_ID],
        pending[ROBOTSQUID_ID],
    ):
        assert "sourceDirectory" not in row
        assert "sourceDirectoryUrl" not in row
        assert row.get("evidenceSource") != "game_studios_sheet"
        assert tool._dead_sheet_paths(row) == []
        assert tool._sheet_provenance_paths(row) == []
    assert active[GSC_ID]["evidenceSource"] == "url"
    assert active[GSC_ID]["registryState"] == "active"
    assert active[GSC_ID]["listing_url"] == "https://gscgameworld.peopleforce.io/careers"
    assert active[GSC_ID]["pages"] == ["https://gscgameworld.peopleforce.io/careers"]
    assert active[GSC_ID]["discoveryMethod"] == "seed"
    assert active[GSC_ID]["discoveryStage"] == "curated_seed"
    assert active[GSC_ID]["evidenceTypes"] == ["seed_curated"]
    assert active[GSC_ID]["keepMe"] == "unchanged"

    assert active[MAGLAB_ID]["registryState"] == "active"
    assert active[MAGLAB_ID]["careersUrl"] == MAGLAB_TARGET
    assert active[MAGLAB_ID]["listing_url"] == MAGLAB_TARGET
    assert active[MAGLAB_ID]["pages"] == [MAGLAB_TARGET]
    assert active[MAGLAB_ID]["sourceDirectoryEntryUrl"] == MAGLAB_TARGET

    assert active[HEART_ID]["registryState"] == "active"
    assert active[HEART_ID]["careersUrl"] == HEART_TARGET
    assert active[HEART_ID]["listing_url"] == HEART_TARGET
    assert active[HEART_ID]["pages"] == [HEART_TARGET]
    assert active[HEART_ID]["sourceDirectoryEntryUrl"] == HEART_TARGET

    assert active[YODO1_ID]["evidenceSource"] == "url"
    assert active[YODO1_ID]["careersUrl"] == "https://careers.yodo1.com/jobs"
    assert active[YODO1_ID]["discoveryMethod"] == "adapter_migration"
    assert active[YODO1_ID]["discoveryStage"] == "adapter_migration"
    assert "evidenceTypes" not in active[YODO1_ID]

    assert pending[ROBOTSQUID_ID]["registryState"] == "pending"
    assert pending[ROBOTSQUID_ID]["careersUrl"] == "https://www.robotsquid.com/careers"
    assert pending[ROBOTSQUID_ID]["listing_url"] == "https://www.robotsquid.com/careers"

    unrelated = active[UNRELATED_ID]
    assert unrelated["sourceDirectory"] == "gamedevmap"
    assert unrelated["sourceDirectoryUrl"] == "https://www.gamedevmap.com/"
    assert unrelated["evidenceSource"] == "gamedevmap"
    assert unrelated["careersUrl"] == "https://example.com/careers"
    assert pending[PENDING_OTHER_ID]["sourceDirectory"] == "gamedevmap"

    before_second = {path.name: path.read_bytes() for path in registry_storage_files(tmp_path)}
    status2, second = tool.cleanup_sheet_metadata(
        tmp_path,
        apply=True,
        expect_active_sheet_rows=0,
        expect_pending_sheet_rows=0,
    )
    assert status2 == 0
    assert second["sheetRows"] == {"active": 0, "pending": 0, "total": 0}
    assert second["changed"] is False
    assert second["backupPath"] is None
    assert {
        path.name: path.read_bytes() for path in registry_storage_files(tmp_path)
    } == before_second
    assert any(
        row["id"] == GSC_ID and row["reason"] == "already_clean" for row in second["skippedRows"]
    )


def test_apply_requires_matching_expected_counts(tmp_path: Path) -> None:
    _seed_fixture(tmp_path)
    before = {path.name: path.read_bytes() for path in registry_storage_files(tmp_path)}

    status, receipt = tool.cleanup_sheet_metadata(tmp_path, apply=True)
    assert status == 2
    assert receipt["ok"] is False
    assert "--expect-active-sheet-rows" in receipt["error"]
    assert {path.name: path.read_bytes() for path in registry_storage_files(tmp_path)} == before

    status, receipt = tool.cleanup_sheet_metadata(
        tmp_path,
        apply=True,
        expect_active_sheet_rows=3,
        expect_pending_sheet_rows=1,
    )
    assert status == 2
    assert receipt["actualSheetRows"] == {"active": 4, "pending": 1, "total": 5}
    assert receipt["expectedSheetRows"] == {"active": 3, "pending": 1, "total": 4}
    assert {path.name: path.read_bytes() for path in registry_storage_files(tmp_path)} == before


def test_existing_journal_is_backed_up_and_cleaned(tmp_path: Path) -> None:
    active, pending = _seed_fixture(tmp_path)
    journal_path = tmp_path / "source-registry-active.jsonl"
    _write_journal_payload(journal_path, active)
    status, receipt = tool.cleanup_sheet_metadata(
        tmp_path,
        apply=True,
        expect_active_sheet_rows=4,
        expect_pending_sheet_rows=1,
    )
    assert status == 0, receipt
    assert receipt["sheetRows"] == {"active": 4, "pending": 1, "total": 5}
    assert (Path(receipt["backupPath"]) / "source-registry-active.jsonl").exists()
    loaded = {row["id"]: row for row in load_json_array(tmp_path / "source-registry-active.json")}
    assert "sourceDirectory" not in loaded[GSC_ID]
    assert loaded[MAGLAB_ID]["careersUrl"] == MAGLAB_TARGET
    assert len(pending) == 2


def test_save_failure_restores_original_storage(tmp_path: Path, monkeypatch) -> None:
    _seed_fixture(tmp_path)
    original = {path.name: path.read_bytes() for path in registry_storage_files(tmp_path)}

    def fail_after_journal(_active, _pending, _rejected, _state) -> None:
        (tmp_path / "source-registry-active.jsonl").write_text("new journal", encoding="utf-8")
        raise RuntimeError("disk full")

    monkeypatch.setattr(tool, "save_registry_state_atomic", fail_after_journal)
    status, receipt = tool.cleanup_sheet_metadata(
        tmp_path,
        apply=True,
        expect_active_sheet_rows=4,
        expect_pending_sheet_rows=1,
    )
    assert status == 1
    assert receipt["ok"] is False
    assert "disk full" in receipt["error"]
    assert receipt["backupPath"]
    restored = {path.name: path.read_bytes() for path in registry_storage_files(tmp_path)}
    assert restored == original
    assert not (tmp_path / "source-registry-active.jsonl").exists()
