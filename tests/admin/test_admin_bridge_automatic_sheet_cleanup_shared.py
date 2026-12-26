"""Shared assertions retained from the retired manual sheet-cleanup tests.

These exercise the automatic JSON cleanup core through its startup entry point:
tenant/provenance, duplicate avoidance, backup/restore, authority refusal and
verification checks. Startup wrapper behavior stays in
test_admin_bridge_automatic_sheet_cleanup.py.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import os
import time
from pathlib import Path

import pytest

from src.bridge import source_registry_sheet_cleanup as sheet_cleanup_mod
from src.bridge.source_registry_sheet_cleanup_repoint import find_repoint_duplicate
from src.bridge.storage_health import close_storage_stores, get_storage_store
from src.source_registry import load_json_array
from src.source_registry_authority_apply import read_source_registry_authority_mode
from src.storage.baluffo_store import BaluffoStore

DEAD_URL = (
    "https://docs.google.com/spreadsheets/d/"
    "1nHKWmwElNhap2It0jY7QHaRIdWojhaKt6Mll4UBOTT4/edit?gid=567781753"
)
MAGLAB_ID = "static:listing_url:https://maglab.com.tr/career/"
MAGLAB_TARGET = "https://www.maglab.com.tr/careers"
ROBOTSQUID_ID = "static:listing_url:https://www.robotsquid.com/careers"

# Shared legacy-layout assertions moved from the retired manual sheet-cleanup tests.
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
GSC_ID = "static:listing_url:https://gscgameworld.peopleforce.io/careers"
YODO1_ID = "teamtailor:listing_url:https://careers.yodo1.com/jobs"
HEART_ID = "smartrecruiters:company_id:heartmachine"
UNRELATED_ID = "greenhouse:slug:example"
PENDING_OTHER_ID = "manual:example:other"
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
SKIPPED_DUPLICATE_IDS = {
    "static:listing_url:https://offroadgames.co/join-us.html",
    "static:listing_url:https://careers.rebellion.com/#vacancies",
}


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


def _lean_row(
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


def _registry_snapshot(root: Path) -> dict[str, bytes]:
    return {
        path.name: path.read_bytes()
        for path in root.iterdir()
        if path.is_file() and path.name.startswith("source-registry-")
    }


def _lean_seed_fixture(
    root: Path,
) -> tuple[list[dict[str, object]], list[dict[str, object]]]:
    active = [
        _lean_row(GSC_ID, "GSC Game World (Sheet)", "https://gscgameworld.peopleforce.io/careers"),
        _lean_row(MAGLAB_ID, "MagicLab Game Technologies (Sheet)", "https://maglab.com.tr/career/"),
        {
            **_lean_row(YODO1_ID, "Yodo1 Games (Teamtailor)", "https://careers.yodo1.com/jobs"),
            "adapter": "teamtailor",
            "sourceDirectory": "not-the-dead-sheet",
        },
        _lean_row(
            HEART_ID, "Heart Machine (Sheet)", "https://careers.smartrecruiters.com/HeartMachine"
        ),
        _lean_row(
            UNRELATED_ID,
            "Example (GameDevMap)",
            "https://example.com/careers",
            sheet=False,
            evidence="gamedevmap",
        ),
    ]
    active[2].pop("sourceDirectory")
    active[2].pop("sourceDirectoryUrl")
    active[2].pop("sourceDirectoryEntryUrl")
    active[2]["discoveryMethod"] = "adapter_migration"
    active[2]["discoveryStage"] = "adapter_migration"
    active[2].pop("evidenceTypes")
    pending = [
        _lean_row(
            ROBOTSQUID_ID,
            "Robot Squid (Sheet)",
            "https://www.robotsquid.com/careers",
            state="pending",
        ),
        _lean_row(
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


def test_apply_cleans_metadata_and_preserves_rows(tmp_path: Path) -> None:
    _lean_seed_fixture(tmp_path)
    status, receipt = sheet_cleanup_mod.cleanup_sheet_metadata_automatic(tmp_path)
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
        assert sheet_cleanup_mod._dead_sheet_paths(row) == []
        assert sheet_cleanup_mod._sheet_provenance_paths(row) == []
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

    before_second = {path.name: path.read_bytes() for path in tmp_path.iterdir() if path.is_file()}
    status2, second = sheet_cleanup_mod.cleanup_sheet_metadata_automatic(tmp_path)
    assert status2 == 0
    assert second["sheetRows"] == {"active": 0, "pending": 0, "total": 0}
    assert second["changed"] is False
    assert second["backupPath"] is None
    assert {
        path.name: path.read_bytes() for path in tmp_path.iterdir() if path.is_file()
    } == before_second
    assert any(
        row["id"] == GSC_ID and row["reason"] == "already_clean" for row in second["skippedRows"]
    )


def test_existing_journal_is_backed_up_and_cleaned(tmp_path: Path) -> None:
    active, pending = _lean_seed_fixture(tmp_path)
    journal_path = tmp_path / "source-registry-active.jsonl"
    _write_journal_payload(journal_path, active)
    status, receipt = sheet_cleanup_mod.cleanup_sheet_metadata_automatic(tmp_path)
    assert status == 0, receipt
    assert receipt["sheetRows"] == {"active": 4, "pending": 1, "total": 5}
    assert (Path(receipt["backupPath"]) / "source-registry-active.jsonl").exists()
    loaded = {row["id"]: row for row in load_json_array(tmp_path / "source-registry-active.json")}
    assert "sourceDirectory" not in loaded[GSC_ID]
    assert loaded[MAGLAB_ID]["careersUrl"] == MAGLAB_TARGET
    assert len(pending) == 2


def test_verified_url_fixes_skip_shared_boards_and_apply_the_rest(tmp_path: Path) -> None:
    studio_names = {
        "static:listing_url:https://offroadgames.co/join-us.html": "Offroad Games",
        "static:listing_url:https://careers.rebellion.com/#vacancies": "Rebellion",
        "static:listing_url:https://www.applovin.com/jobs/": "AppLovin",
    }
    active = [
        _lean_row(row_id, f"{studio_names.get(row_id, row_id)} (Sheet)", old_url)
        for row_id, old_url, _target in URL_FIX_CASES
    ]
    _write_lean_registry(tmp_path, active, [])
    status, receipt = sheet_cleanup_mod.cleanup_sheet_metadata_automatic(tmp_path)
    assert status == 0, receipt
    loaded = {row["id"]: row for row in load_json_array(tmp_path / "source-registry-active.json")}
    skipped_ids = set(studio_names)
    assert receipt["skippedCounts"]["duplicateUrlFix"] == 3
    fixes = {item["id"]: item for item in receipt["urlFixes"]}
    for row_id, old_url, target in URL_FIX_CASES:
        row = loaded[row_id]
        expected_url = old_url if row_id in skipped_ids else target
        assert row["careersUrl"] == expected_url
        assert row["listing_url"] == expected_url
        assert row["pages"] == [expected_url]
        assert row["sourceDirectoryEntryUrl"] == expected_url
        assert "sourceDirectory" not in row
        assert "sourceDirectoryUrl" not in row
        assert row["evidenceSource"] == "url"
        assert row["discoveryMethod"] == "seed"
        assert row["discoveryStage"] == "curated_seed"
        assert row["evidenceTypes"] == ["seed_curated"]
        if row_id in skipped_ids:
            assert fixes[row_id]["status"] == "skipped_duplicate"
            assert fixes[row_id]["matchedState"] == "curated"
        else:
            assert fixes[row_id]["status"] == "changed"


def test_cleaned_evidence_types_keep_valid_non_sheet_values(tmp_path: Path) -> None:
    row = _lean_row(GSC_ID, "GSC Game World (Sheet)", "https://gscgameworld.peopleforce.io/careers")
    row["evidenceTypes"] = [
        "provider_url",
        "web_provider_url",
        "sheet_directory",
        "sheet_row",
        "sheet_roles_open_yes",
    ]
    _write_lean_registry(tmp_path, [row], [])

    status, receipt = sheet_cleanup_mod.cleanup_sheet_metadata_automatic(tmp_path)

    assert status == 0, receipt
    loaded = {
        item["id"]: item for item in load_json_array(tmp_path / "source-registry-active.json")
    }
    cleaned = loaded[GSC_ID]
    assert cleaned["discoveryMethod"] == "seed"
    assert cleaned["discoveryStage"] == "curated_seed"
    assert cleaned["evidenceTypes"] == ["web_provider_url", "seed_curated"]
    assert sheet_cleanup_mod._sheet_provenance_paths(cleaned) == []


def test_partially_cleaned_row_with_sheet_provenance_is_repaired(tmp_path: Path) -> None:
    row = _lean_row(GSC_ID, "GSC Game World (Sheet)", "https://gscgameworld.peopleforce.io/careers")
    row.pop("sourceDirectory")
    row.pop("sourceDirectoryUrl")
    row["evidenceSource"] = "url"
    _write_lean_registry(tmp_path, [row], [])

    status, receipt = sheet_cleanup_mod.cleanup_sheet_metadata_automatic(tmp_path)

    assert status == 0, receipt
    assert receipt["sheetRows"] == {"active": 1, "pending": 0, "total": 1}
    loaded = {
        item["id"]: item for item in load_json_array(tmp_path / "source-registry-active.json")
    }
    cleaned = loaded[GSC_ID]
    assert cleaned["discoveryMethod"] == "seed"
    assert cleaned["discoveryStage"] == "curated_seed"
    assert cleaned["evidenceTypes"] == ["seed_curated"]
    assert sheet_cleanup_mod._sheet_provenance_paths(cleaned) == []

    status2, second = sheet_cleanup_mod.cleanup_sheet_metadata_automatic(tmp_path)
    assert status2 == 0
    assert second["changed"] is False
    assert second["sheetRows"] == {"active": 0, "pending": 0, "total": 0}


def test_duplicate_registered_or_shared_targets_stay_unrepointed(tmp_path: Path) -> None:
    offroad_id = "static:listing_url:https://offroadgames.co/join-us.html"
    rebellion_id = "static:listing_url:https://careers.rebellion.com/#vacancies"
    applovin_id = "static:listing_url:https://www.applovin.com/jobs/"
    rows: list[dict[str, object]] = [
        _lean_row(offroad_id, "Offroad Games (Sheet)", "https://offroadgames.co/join-us.html"),
        _lean_row(
            rebellion_id,
            "Rebellion (Sheet)",
            "https://careers.rebellion.com/#vacancies",
        ),
        _lean_row(applovin_id, "AppLovin (Sheet)", "https://www.applovin.com/jobs/"),
        _lean_row(MAGLAB_ID, "MagicLab Game Technologies (Sheet)", "https://maglab.com.tr/career/"),
        _lean_row(
            "static:listing_url:https://careers.legodigitalplay.com",
            "careers.legodigitalplay.com (static)",
            "https://careers.legodigitalplay.com",
            sheet=False,
            evidence="gamedevmap",
        ),
        _lean_row(
            "static:listing_url:https://www.applovin.com/en/careers",
            "AppLovin (GameDevMap)",
            "https://www.applovin.com/en/careers",
            sheet=False,
            evidence="gamedevmap",
        ),
        {
            "id": "workable:account:rebellion",
            "name": "Rebellion (workable)",
            "adapter": "workable",
            "account": "rebellion",
            "registryState": "active",
            "careersUrl": "https://apply.workable.com",
            "api_url": "https://apply.workable.com/api/v1/widget/accounts/rebellion?details=true",
        },
    ]
    _write_lean_registry(tmp_path, rows, [])

    status, receipt = sheet_cleanup_mod.cleanup_sheet_metadata_automatic(tmp_path)

    assert status == 0, receipt
    assert receipt["verification"] == {"ok": True}
    assert receipt["skippedCounts"]["duplicateUrlFix"] == 3
    loaded = {row["id"]: row for row in load_json_array(tmp_path / "source-registry-active.json")}
    for row_id in (offroad_id, rebellion_id, applovin_id):
        assert loaded[row_id]["discoveryMethod"] == "seed"
        assert loaded[row_id]["evidenceSource"] == "url"
        assert "sourceDirectory" not in loaded[row_id]
    assert loaded[offroad_id]["careersUrl"] == "https://offroadgames.co/join-us.html"
    assert loaded[rebellion_id]["careersUrl"] == "https://careers.rebellion.com/#vacancies"
    assert loaded[applovin_id]["careersUrl"] == "https://www.applovin.com/jobs/"
    assert loaded[MAGLAB_ID]["careersUrl"] == MAGLAB_TARGET
    fix_status = {item["id"]: item for item in receipt["urlFixes"]}
    assert fix_status[offroad_id]["status"] == "skipped_duplicate"
    assert fix_status[offroad_id]["matchedSourceId"] == (
        "static:listing_url:https://careers.legodigitalplay.com"
    )
    assert fix_status[rebellion_id]["matchedSourceId"] == "workable:account:rebellion"
    assert fix_status[applovin_id]["matchedSourceId"] == (
        "static:listing_url:https://www.applovin.com/en/careers"
    )
    assert fix_status[MAGLAB_ID]["status"] == "changed"
    skipped = {row["id"]: row for row in receipt["skippedRows"]}
    assert skipped[rebellion_id]["reason"] == "duplicate_url_target"


def test_repoint_duplicate_keeps_different_tenants_on_shared_provider_hosts_apart() -> None:
    row = _lean_row(
        "static:listing_url:https://studio.example/careers",
        "Brand New Studio (Sheet)",
        "https://studio.example/careers",
    )
    cases: tuple[tuple[str, dict[str, object]], ...] = (
        (
            "https://apply.workable.com/brand-new-studio/",
            {
                "id": "workable:account:keywords-intl1",
                "adapter": "workable",
                "account": "keywords-intl1",
            },
        ),
        (
            "https://jobs.ashbyhq.com/brand-new-studio",
            {
                "id": "ashby:board_url:https://jobs.ashbyhq.com/moonactive",
                "adapter": "ashby",
                "board_url": "https://jobs.ashbyhq.com/moonactive",
            },
        ),
        (
            "https://jobs.lever.co/brand-new-studio",
            {
                "id": "lever:account:amanotes",
                "adapter": "lever",
                "account": "amanotes",
                "listing_url": "https://jobs.lever.co/amanotes",
            },
        ),
        (
            "https://job-boards.greenhouse.io/brand-new-studio",
            {
                "id": "greenhouse:slug:example",
                "adapter": "greenhouse",
                "slug": "example",
                "listing_url": "https://job-boards.greenhouse.io/example",
            },
        ),
        (
            "https://jobs.smartrecruiters.com/BrandNewStudio",
            {
                "id": "smartrecruiters:company_id:heartmachine",
                "adapter": "smartrecruiters",
                "company_id": "heartmachine",
                "listing_url": "https://jobs.smartrecruiters.com/HeartMachine",
            },
        ),
        (
            "https://app.dover.com/jobs/brand-new-studio",
            {
                "id": "dover:slug:hatsulabs",
                "adapter": "dover",
                "slug": "hatsulabs",
                "listing_url": "https://app.dover.com/jobs/hatsulabs",
            },
        ),
    )
    for target, existing in cases:
        match = find_repoint_duplicate(row, target, active_rows=[existing])
        assert match is None, f"{target}: {match}"


def test_repoint_duplicate_still_matches_same_provider_tenant() -> None:
    row = _lean_row(
        "static:listing_url:https://studio.example/careers",
        "Rebellion (Sheet)",
        "https://studio.example/careers",
    )
    existing: dict[str, object] = {
        "id": "workable:account:rebellion",
        "adapter": "workable",
        "account": "rebellion",
        "careersUrl": "https://apply.workable.com",
        "api_url": "https://apply.workable.com/api/v1/widget/accounts/rebellion?details=true",
    }

    match = find_repoint_duplicate(
        row,
        "https://apply.workable.com/rebellion/",
        active_rows=[existing],
    )

    assert match == {
        "matchedSourceId": "workable:account:rebellion",
        "matchedState": "active",
    }


def test_repoint_duplicate_reuses_the_shared_curated_coverage_loader(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    catalogue = tmp_path / "curated_coverage_boards.json"
    board = {"adapter": "static", "studio": "Shared", "listing_url": "https://s.example/careers"}
    catalogue.write_text(json.dumps([board]), encoding="utf-8")
    monkeypatch.setattr("src.source_discovery.config.COVERAGE_BOARDS_PATH", catalogue)
    row = _lean_row(
        "static:listing_url:https://o.example/careers",
        "Other (Sheet)",
        "https://o.example/careers",
    )

    match = find_repoint_duplicate(row, "https://s.example/careers")

    assert match == {
        "matchedSourceId": "curated:static:https://s.example/careers",
        "matchedState": "curated",
    }


def test_repoint_duplicate_does_not_project_static_url_into_unrelated_provider_adapters() -> None:
    row = _lean_row(
        "static:listing_url:https://studio.example/careers",
        "Brand New Studio (Sheet)",
        "https://studio.example/careers",
    )
    for existing in (
        {"id": "dover:slug:jobs", "adapter": "dover"},
        {"id": "oracle_hcm:slug:jobs", "adapter": "oracle_hcm"},
        {"id": "workday:slug:jobs", "adapter": "workday"},
    ):
        assert (
            find_repoint_duplicate(row, "https://studio.example/jobs", active_rows=[existing])
            is None
        )
    placeholder = {
        "id": "pinpoint:subdomain:other",
        "adapter": "pinpoint",
        "subdomain": "other",
        "listing_url": "https://app.pinpointhq.com/other",
    }
    for target in ("https://app.pinpointhq.com/postings.json", "https://[bad"):
        assert find_repoint_duplicate(row, target, active_rows=[placeholder]) is None


def test_authority_mode_read_leaves_closed_database_untouched(tmp_path: Path) -> None:
    store = BaluffoStore(tmp_path, defer_maintenance=True)
    try:
        store.set_authority_mode("sourceRegistry", "json", reason="test fixture")
    finally:
        store.close()
    before = {path.name: path.read_bytes() for path in tmp_path.iterdir() if path.is_file()}

    assert read_source_registry_authority_mode(tmp_path) == "json"

    assert {path.name: path.read_bytes() for path in tmp_path.iterdir() if path.is_file()} == before


def test_malformed_url_on_another_row_does_not_block_plan(tmp_path: Path) -> None:
    broken = _lean_row(
        "static:listing_url:https://broken.example:bad/careers",
        "Broken (static)",
        "https://broken.example:bad/careers",
        sheet=False,
        evidence="gamedevmap",
    )
    maglab = _lean_row(MAGLAB_ID, "MagicLab (Sheet)", "https://maglab.com.tr/career/")
    _write_lean_registry(tmp_path, [broken, maglab], [])

    status, receipt = sheet_cleanup_mod.cleanup_sheet_metadata_automatic(tmp_path)

    assert status == 0, receipt
    fixes = {item["id"]: item for item in receipt["urlFixes"]}
    assert fixes[MAGLAB_ID]["status"] == "changed"


def test_cleaned_provenance_values_use_existing_schema() -> None:
    from src.source_discovery.config import DISCOVERY_STAGES, EVIDENCE_TYPES_SET

    assert sheet_cleanup_mod.SHEET_DISCOVERY_METHOD == "seed"
    assert sheet_cleanup_mod.SHEET_DISCOVERY_STAGE in DISCOVERY_STAGES
    assert sheet_cleanup_mod.SHEET_EVIDENCE_TYPE in EVIDENCE_TYPES_SET
    assert all(
        mapped in EVIDENCE_TYPES_SET
        for mapped in sheet_cleanup_mod.LEGACY_EVIDENCE_TYPE_MAP.values()
    )


@pytest.mark.parametrize("shape", ("full", "minimal"))
@pytest.mark.parametrize(("source_id", "target"), list(sheet_cleanup_mod.URL_FIXES.items()))
def test_url_fix_rows_with_fields_already_at_target_verify_clean(
    tmp_path: Path, source_id: str, target: str, shape: str
) -> None:
    row = _lean_row(source_id, "Already Fixed (Sheet)", target)
    if shape == "minimal":
        for key in (
            "sourceDirectoryEntryUrl",
            "discoveryMethod",
            "discoveryStage",
            "evidenceTypes",
        ):
            row.pop(key, None)
    _write_lean_registry(tmp_path, [row], [])

    status, receipt = sheet_cleanup_mod.cleanup_sheet_metadata_automatic(tmp_path)

    assert status == 0, receipt
    assert receipt["ok"] is True
    assert receipt["applied"] is True
    assert receipt["verification"] == {"ok": True}
    assert receipt["changedCount"] == 1
    fixes = {item["id"]: item for item in receipt["urlFixes"]}
    expected_status = (
        "skipped_duplicate" if source_id in SKIPPED_DUPLICATE_IDS else "already_applied"
    )
    assert fixes[source_id]["status"] == expected_status
    loaded = {
        item["id"]: item for item in load_json_array(tmp_path / "source-registry-active.json")
    }
    cleaned = loaded[source_id]
    assert cleaned["careersUrl"] == target
    assert cleaned["listing_url"] == target
    assert cleaned["pages"] == [target]
    assert "sourceDirectory" not in cleaned
    assert "sourceDirectoryUrl" not in cleaned
    assert cleaned["evidenceSource"] == "url"
    if shape == "full":
        assert cleaned["sourceDirectoryEntryUrl"] == target


def test_verification_failure_restores_storage(tmp_path: Path, monkeypatch) -> None:
    _lean_seed_fixture(tmp_path)
    before = _registry_snapshot(tmp_path)

    def fail_verify(_before_state, _after_state, plan=None):
        return ["forced verification failure"]

    monkeypatch.setattr(sheet_cleanup_mod, "_verify_state", fail_verify)
    status, receipt = sheet_cleanup_mod.cleanup_sheet_metadata_automatic(tmp_path)

    assert status == 1
    assert receipt["errorCode"] == "verification_failed"
    assert "forced verification failure" in receipt["error"]
    assert receipt["verification"] == {
        "ok": False,
        "problems": ["forced verification failure"],
    }
    assert receipt["backupPath"]
    assert Path(receipt["backupPath"]).is_dir()
    assert _registry_snapshot(tmp_path) == before


def test_authority_read_failure_blocks_write(tmp_path: Path, monkeypatch) -> None:
    _lean_seed_fixture(tmp_path)
    before = _registry_snapshot(tmp_path)

    def fail_authority(_data_dir):
        raise RuntimeError("store unavailable")

    monkeypatch.setattr(sheet_cleanup_mod, "_read_authority_mode", fail_authority)
    status, receipt = sheet_cleanup_mod.cleanup_sheet_metadata_automatic(tmp_path)

    assert status == 1
    assert receipt["errorCode"] == "authority_read_failed"
    assert "store unavailable" in receipt["error"]
    assert _registry_snapshot(tmp_path) == before


def test_verify_state_flags_pages_url_mismatch() -> None:
    row_id = MAGLAB_ID
    old_url = "https://maglab.com.tr/career/"
    target = MAGLAB_TARGET
    before_row = _lean_row(row_id, "Example (Sheet)", old_url)
    after_row = dict(before_row)
    after_row["careersUrl"] = target
    after_row["listing_url"] = target
    after_row["pages"] = [old_url]
    after_row["sourceDirectoryEntryUrl"] = target
    after_row.pop("sourceDirectory", None)
    after_row.pop("sourceDirectoryUrl", None)
    after_row["evidenceSource"] = "url"
    after_row["discoveryMethod"] = "seed"
    after_row["discoveryStage"] = "curated_seed"
    after_row["evidenceTypes"] = ["seed_curated"]
    before = {"active": [before_row], "pending": [], "rejected": []}
    after = {"active": [after_row], "pending": [], "rejected": []}

    problems = sheet_cleanup_mod._verify_state(before, after)

    assert any("pages still carries the old URL" in problem for problem in problems)


def test_verify_state_flags_uncleaned_sheet_provenance() -> None:
    before_row = _lean_row(
        GSC_ID,
        "GSC Game World (Sheet)",
        "https://gscgameworld.peopleforce.io/careers",
    )
    after_row = dict(before_row)
    after_row.pop("sourceDirectory", None)
    after_row.pop("sourceDirectoryUrl", None)
    after_row["evidenceSource"] = "url"
    before = {"active": [before_row], "pending": [], "rejected": []}
    after = {"active": [after_row], "pending": [], "rejected": []}

    problems = sheet_cleanup_mod._verify_state(before, after)

    assert any("discoveryMethod" in problem for problem in problems)
    assert any("discoveryStage" in problem for problem in problems)
    assert any("evidenceTypes" in problem for problem in problems)
