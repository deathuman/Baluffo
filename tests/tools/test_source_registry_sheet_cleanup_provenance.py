"""Sheet cleanup replaces legacy discovery provenance with valid schema values."""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import pytest

from src.bridge.source_registry_sheet_cleanup_repoint import find_repoint_duplicate
from src.source_registry import load_json_array
from src.source_registry_authority_apply import read_source_registry_authority_mode
from src.storage.baluffo_store import BaluffoStore
from tests.tools.test_source_registry_sheet_cleanup import (
    GSC_ID,
    MAGLAB_ID,
    MAGLAB_TARGET,
    URL_FIX_CASES,
    _row,
    _write_lean_registry,
    tool,
)


def test_verified_url_fixes_skip_shared_boards_and_apply_the_rest(tmp_path: Path) -> None:
    studio_names = {
        "static:listing_url:https://offroadgames.co/join-us.html": "Offroad Games",
        "static:listing_url:https://careers.rebellion.com/#vacancies": "Rebellion",
        "static:listing_url:https://www.applovin.com/jobs/": "AppLovin",
    }
    active = [
        _row(row_id, f"{studio_names.get(row_id, row_id)} (Sheet)", old_url)
        for row_id, old_url, _target in URL_FIX_CASES
    ]
    _write_lean_registry(tmp_path, active, [])
    status, receipt = tool.cleanup_sheet_metadata(
        tmp_path,
        apply=True,
        expect_active_sheet_rows=6,
        expect_pending_sheet_rows=0,
    )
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


def test_dry_run_on_json_only_dir_creates_no_storage_or_lock_files(tmp_path: Path) -> None:
    active = [_row(MAGLAB_ID, "MagicLab (Sheet)", "https://maglab.com.tr/career/")]
    for name, payload in (
        ("source-registry-active.json.gz", active),
        ("source-registry-pending.json.gz", []),
        ("source-registry-rejected.json.gz", []),
        ("source-registry-metadata.json.gz", {}),
    ):
        with gzip.open(tmp_path / name, mode="wt", encoding="utf-8") as handle:
            json.dump(payload, handle)
    before = sorted(path.name for path in tmp_path.iterdir())

    status, receipt = tool.cleanup_sheet_metadata(tmp_path, apply=False)

    assert status == 0, receipt
    assert receipt["authorityMode"] == "json"
    assert sorted(path.name for path in tmp_path.iterdir()) == before


def test_cleaned_evidence_types_keep_valid_non_sheet_values(tmp_path: Path) -> None:
    row = _row(GSC_ID, "GSC Game World (Sheet)", "https://gscgameworld.peopleforce.io/careers")
    row["evidenceTypes"] = [
        "provider_url",
        "web_provider_url",
        "sheet_directory",
        "sheet_row",
        "sheet_roles_open_yes",
    ]
    _write_lean_registry(tmp_path, [row], [])

    status, receipt = tool.cleanup_sheet_metadata(
        tmp_path,
        apply=True,
        expect_active_sheet_rows=1,
        expect_pending_sheet_rows=0,
    )

    assert status == 0, receipt
    loaded = {
        item["id"]: item for item in load_json_array(tmp_path / "source-registry-active.json")
    }
    cleaned = loaded[GSC_ID]
    assert cleaned["discoveryMethod"] == "seed"
    assert cleaned["discoveryStage"] == "curated_seed"
    assert cleaned["evidenceTypes"] == ["web_provider_url", "seed_curated"]
    assert tool._sheet_provenance_paths(cleaned) == []


def test_partially_cleaned_row_with_sheet_provenance_is_repaired(tmp_path: Path) -> None:
    row = _row(GSC_ID, "GSC Game World (Sheet)", "https://gscgameworld.peopleforce.io/careers")
    row.pop("sourceDirectory")
    row.pop("sourceDirectoryUrl")
    row["evidenceSource"] = "url"
    _write_lean_registry(tmp_path, [row], [])

    status, receipt = tool.cleanup_sheet_metadata(
        tmp_path,
        apply=True,
        expect_active_sheet_rows=1,
        expect_pending_sheet_rows=0,
    )

    assert status == 0, receipt
    assert receipt["sheetRows"] == {"active": 1, "pending": 0, "total": 1}
    loaded = {
        item["id"]: item for item in load_json_array(tmp_path / "source-registry-active.json")
    }
    cleaned = loaded[GSC_ID]
    assert cleaned["discoveryMethod"] == "seed"
    assert cleaned["discoveryStage"] == "curated_seed"
    assert cleaned["evidenceTypes"] == ["seed_curated"]
    assert tool._sheet_provenance_paths(cleaned) == []

    status2, second = tool.cleanup_sheet_metadata(
        tmp_path,
        apply=True,
        expect_active_sheet_rows=0,
        expect_pending_sheet_rows=0,
    )
    assert status2 == 0
    assert second["changed"] is False
    assert second["sheetRows"] == {"active": 0, "pending": 0, "total": 0}


def test_duplicate_registered_or_shared_targets_stay_unrepointed(tmp_path: Path) -> None:
    offroad_id = "static:listing_url:https://offroadgames.co/join-us.html"
    rebellion_id = "static:listing_url:https://careers.rebellion.com/#vacancies"
    applovin_id = "static:listing_url:https://www.applovin.com/jobs/"
    rows: list[dict[str, object]] = [
        _row(offroad_id, "Offroad Games (Sheet)", "https://offroadgames.co/join-us.html"),
        _row(
            rebellion_id,
            "Rebellion (Sheet)",
            "https://careers.rebellion.com/#vacancies",
        ),
        _row(applovin_id, "AppLovin (Sheet)", "https://www.applovin.com/jobs/"),
        _row(MAGLAB_ID, "MagicLab Game Technologies (Sheet)", "https://maglab.com.tr/career/"),
        _row(
            "static:listing_url:https://careers.legodigitalplay.com",
            "careers.legodigitalplay.com (static)",
            "https://careers.legodigitalplay.com",
            sheet=False,
            evidence="gamedevmap",
        ),
        _row(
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

    status, receipt = tool.cleanup_sheet_metadata(
        tmp_path,
        apply=True,
        expect_active_sheet_rows=4,
        expect_pending_sheet_rows=0,
    )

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
    row = _row(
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
    row = _row(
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
    row = _row(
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
    row = _row(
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
    broken = _row(
        "static:listing_url:https://broken.example:bad/careers",
        "Broken (static)",
        "https://broken.example:bad/careers",
        sheet=False,
        evidence="gamedevmap",
    )
    maglab = _row(MAGLAB_ID, "MagicLab (Sheet)", "https://maglab.com.tr/career/")
    _write_lean_registry(tmp_path, [broken, maglab], [])

    status, receipt = tool.cleanup_sheet_metadata(tmp_path, apply=False)

    assert status == 0, receipt
    fixes = {item["id"]: item for item in receipt["urlFixes"]}
    assert fixes[MAGLAB_ID]["status"] == "would_change"


def test_cleaned_provenance_values_use_existing_schema() -> None:
    from src.source_discovery.config import DISCOVERY_STAGES, EVIDENCE_TYPES_SET

    assert tool.SHEET_DISCOVERY_METHOD == "seed"
    assert tool.SHEET_DISCOVERY_STAGE in DISCOVERY_STAGES
    assert tool.SHEET_EVIDENCE_TYPE in EVIDENCE_TYPES_SET
    assert all(mapped in EVIDENCE_TYPES_SET for mapped in tool.LEGACY_EVIDENCE_TYPE_MAP.values())
