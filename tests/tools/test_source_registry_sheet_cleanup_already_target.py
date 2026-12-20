"""Sheet cleanup verifies rows whose URL fields already hold the verified target."""

from __future__ import annotations

from pathlib import Path

import pytest

from src.source_registry import load_json_array
from tests.tools.test_source_registry_sheet_cleanup import (
    _row,
    _write_lean_registry,
    tool,
)

SKIPPED_DUPLICATE_IDS = {
    "static:listing_url:https://offroadgames.co/join-us.html",
    "static:listing_url:https://careers.rebellion.com/#vacancies",
}


@pytest.mark.parametrize("shape", ("full", "minimal"))
@pytest.mark.parametrize(("source_id", "target"), list(tool.URL_FIXES.items()))
def test_url_fix_rows_with_fields_already_at_target_verify_clean(
    tmp_path: Path, source_id: str, target: str, shape: str
) -> None:
    row = _row(source_id, "Already Fixed (Sheet)", target)
    if shape == "minimal":
        for key in (
            "sourceDirectoryEntryUrl",
            "discoveryMethod",
            "discoveryStage",
            "evidenceTypes",
        ):
            row.pop(key, None)
    _write_lean_registry(tmp_path, [row], [])

    status, receipt = tool.cleanup_sheet_metadata(
        tmp_path,
        apply=True,
        expect_active_sheet_rows=1,
        expect_pending_sheet_rows=0,
    )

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
