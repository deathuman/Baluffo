"""Sheet cleanup replaces legacy discovery provenance with valid schema values."""

from __future__ import annotations

from pathlib import Path

from src.source_registry import load_json_array
from tests.tools.test_source_registry_sheet_cleanup import (
    GSC_ID,
    URL_FIX_CASES,
    _row,
    _write_lean_registry,
    tool,
)


def test_all_six_verified_url_fixes_are_applied(tmp_path: Path) -> None:
    active = [_row(row_id, row_id, old_url) for row_id, old_url, _target in URL_FIX_CASES]
    _write_lean_registry(tmp_path, active, [])
    status, receipt = tool.cleanup_sheet_metadata(
        tmp_path,
        apply=True,
        expect_active_sheet_rows=6,
        expect_pending_sheet_rows=0,
    )
    assert status == 0, receipt
    loaded = {row["id"]: row for row in load_json_array(tmp_path / "source-registry-active.json")}
    for row_id, _old_url, target in URL_FIX_CASES:
        row = loaded[row_id]
        assert row["careersUrl"] == target
        assert row["listing_url"] == target
        assert row["pages"] == [target]
        assert row["sourceDirectoryEntryUrl"] == target
        assert "sourceDirectory" not in row
        assert "sourceDirectoryUrl" not in row
        assert row["evidenceSource"] == "url"
        assert row["discoveryMethod"] == "seed"
        assert row["discoveryStage"] == "curated_seed"
        assert row["evidenceTypes"] == ["seed_curated"]
    assert all(not item.get("missing") for item in receipt["urlFixes"])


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


def test_cleaned_provenance_values_use_existing_schema() -> None:
    from src.source_discovery.config import DISCOVERY_STAGES, EVIDENCE_TYPES_SET

    assert tool.SHEET_DISCOVERY_METHOD == "seed"
    assert tool.SHEET_DISCOVERY_STAGE in DISCOVERY_STAGES
    assert tool.SHEET_EVIDENCE_TYPE in EVIDENCE_TYPES_SET
    assert all(mapped in EVIDENCE_TYPES_SET for mapped in tool.LEGACY_EVIDENCE_TYPE_MAP.values())
