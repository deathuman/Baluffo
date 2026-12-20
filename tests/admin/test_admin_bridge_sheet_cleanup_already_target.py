"""Startup cleanup keeps rows whose URL fields already match the verified target."""

from __future__ import annotations

import json
from pathlib import Path

from src import admin_bridge
from src.bridge import source_registry_sheet_cleanup_automatic as automatic_mod
from src.bridge.storage_health import get_storage_store
from src.source_registry import load_json_array
from tests.admin.test_admin_bridge_automatic_sheet_cleanup import (
    MAGLAB_ID,
    MAGLAB_TARGET,
    _row,
    _startup_cleanup_rows,
)

ZENIMAX_ID = "static:listing_url:https://www.zenimaxonline.com/careers"
ZENIMAX_TARGET = "https://careers.zenimax.com/us/en/zenimax-online-careers"


def test_startup_cleanup_keeps_rows_whose_url_fields_already_match_target(
    admin_bridge_entrypoint_root: Path,
) -> None:
    active = [
        {
            **_row(MAGLAB_ID, "MagicLab Game Technologies (Sheet)", MAGLAB_TARGET),
            "urlPatchApplied": True,
        },
        {
            **_row(ZENIMAX_ID, "ZeniMax Online Studios (Sheet)", ZENIMAX_TARGET),
            "urlPatchApplied": True,
        },
    ]
    for path in admin_bridge_entrypoint_root.glob("source-registry-*"):
        if path.is_file():
            path.unlink()
    (admin_bridge_entrypoint_root / "source-registry-active.json").write_text(
        json.dumps(active), encoding="utf-8"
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

    result = automatic_mod.run_automatic_sheet_cleanup(
        admin_bridge_entrypoint_root,
        lifecycle=admin_bridge._TASK_LIFECYCLE,  # noqa: SLF001
        now_iso=admin_bridge.now_iso,
    )

    assert result["errorCode"] == "", result["error"]
    assert result["error"] == "", result["error"]
    assert result["ok"] is True, result
    assert result["status"] == "applied"
    assert result["changedCount"] == 2
    assert result["activeSheetRows"] == 2
    assert result["pendingSheetRows"] == 0
    assert result["activityRecorded"] is True
    assert Path(result["backupPath"]).is_dir()
    loaded = {
        row["id"]: row
        for row in load_json_array(admin_bridge_entrypoint_root / "source-registry-active.json")
    }
    for source_id, target in ((MAGLAB_ID, MAGLAB_TARGET), (ZENIMAX_ID, ZENIMAX_TARGET)):
        row = loaded[source_id]
        assert row["careersUrl"] == target
        assert row["listing_url"] == target
        assert row["sourceDirectoryEntryUrl"] == target
        assert row["pages"] == [target]
        assert row["urlPatchApplied"] is True
        assert "sourceDirectory" not in row
        assert "sourceDirectoryUrl" not in row
        assert row["evidenceSource"] == "url"
    rows = _startup_cleanup_rows()
    assert len(rows) == 1
    assert rows[0]["lifecycleStatus"] == "succeeded"
    assert rows[0]["summary"]["changedRows"] == 2
