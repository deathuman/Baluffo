"""Admin route for the dead-sheet metadata cleanup and verified URL fixes.

The route must share the offline tool's plan/write/verify/restore path, default
to dry-run, require exact expected counts on apply, keep every row, and leave
Robot Squid's URL unchanged.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from src import admin_bridge
from src.bridge import source_registry_sheet_cleanup as sheet_cleanup_mod
from src.bridge.routes.post_routes_admin import handle_post
from src.bridge.source_registry_sheet_cleanup import URL_FIXES
from src.bridge.storage_health import get_storage_store
from src.source_registry import load_json_array
from tests.helpers.bridge_api import FakeHandler

DEAD_URL = (
    "https://docs.google.com/spreadsheets/d/"
    "1nHKWmwElNhap2It0jY7QHaRIdWojhaKt6Mll4UBOTT4/edit?gid=567781753"
)
GSC_ID = "static:listing_url:https://gscgameworld.peopleforce.io/careers"
MAGLAB_ID = "static:listing_url:https://maglab.com.tr/career/"
MAGLAB_TARGET = "https://www.maglab.com.tr/careers"
YODO1_ID = "teamtailor:listing_url:https://careers.yodo1.com/jobs"
ROBOTSQUID_ID = "static:listing_url:https://www.robotsquid.com/careers"
UNRELATED_ID = "greenhouse:slug:example"
PENDING_OTHER_ID = "manual:example:other"
OLD_URLS = {
    "static:listing_url:https://offroadgames.co/join-us.html": (
        "https://offroadgames.co/join-us.html"
    ),
    "static:listing_url:https://careers.rebellion.com/#vacancies": (
        "https://careers.rebellion.com/#vacancies"
    ),
    "static:listing_url:https://maglab.com.tr/career/": "https://maglab.com.tr/career/",
    "static:listing_url:https://www.zenimaxonline.com/careers": (
        "https://www.zenimaxonline.com/en-us/careers"
    ),
    "static:listing_url:https://www.applovin.com/jobs/": "https://www.applovin.com/en",
    "smartrecruiters:company_id:heartmachine": ("https://careers.smartrecruiters.com/HeartMachine"),
}
STUDIO_NAMES = {
    "static:listing_url:https://offroadgames.co/join-us.html": "Offroad Games",
    "static:listing_url:https://careers.rebellion.com/#vacancies": "Rebellion",
    "static:listing_url:https://maglab.com.tr/career/": "MagicLab Game Technologies",
    "static:listing_url:https://www.zenimaxonline.com/careers": "ZeniMax Online Studios",
    "static:listing_url:https://www.applovin.com/jobs/": "AppLovin",
    "smartrecruiters:company_id:heartmachine": "Heart Machine",
}
SHEET_ACTIVE_COUNT = 8
SHEET_PENDING_COUNT = 1
SHEET_TOTAL = SHEET_ACTIVE_COUNT + SHEET_PENDING_COUNT
ADMIN_TOKEN = "test-admin-token"


class _HeaderHandler(FakeHandler):
    def __init__(self, headers: dict[str, str] | None = None) -> None:
        super().__init__()
        self.headers = headers or {}


@pytest.fixture(autouse=True)
def _admin_token(monkeypatch) -> None:
    monkeypatch.setenv("BALUFFO_ADMIN_TOKEN", ADMIN_TOKEN)


def _api():
    return admin_bridge.build_bridge_api(admin_bridge.RUNTIME_CONFIG)


def _post(
    api: Any,
    payload: dict[str, Any],
    *,
    headers: dict[str, str] | None = None,
) -> dict[str, Any]:
    request_headers = headers if headers is not None else {"Authorization": f"Bearer {ADMIN_TOKEN}"}
    handler = _HeaderHandler(request_headers)
    handled = handle_post(
        handler,
        api=api,
        path="/registry/sheet-cleanup",
        payload=payload,
    )
    assert handled is True
    return handler.sent[-1]


def _row(
    source_id: str,
    name: str,
    url: str,
    *,
    state: str = "active",
    sheet: bool = True,
    evidence: str = "game_studios_sheet",
    adapter: str | None = None,
) -> dict[str, Any]:
    row: dict[str, Any] = {
        "id": source_id,
        "name": name,
        "adapter": adapter
        or ("smartrecruiters" if source_id.startswith("smartrecruiters:") else "static"),
        "studio": name.split(" (")[0],
        "registryState": state,
        "pendingReason": "site_changed_static_source" if state == "pending" else "",
        "stateChangedAt": "2026-09-09T08:30:04+00:00",
        "stateChangedBy": "test",
        "evidenceSource": evidence,
        "careersUrl": url,
        "listing_url": url,
        "pages": [url],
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


def _seed_fixture(root: Path) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    active: list[dict[str, Any]] = []
    for source_id, old_url in OLD_URLS.items():
        active.append(
            _row(
                source_id,
                f"{STUDIO_NAMES[source_id]} (Sheet)",
                old_url,
            )
        )
    active.append(
        _row(GSC_ID, "GSC Game World (Sheet)", "https://gscgameworld.peopleforce.io/careers")
    )
    yodo1 = _row(
        YODO1_ID,
        "Yodo1 Games (Teamtailor)",
        "https://careers.yodo1.com/jobs",
        adapter="teamtailor",
    )
    yodo1.pop("sourceDirectory")
    yodo1.pop("sourceDirectoryUrl")
    yodo1.pop("sourceDirectoryEntryUrl")
    yodo1.pop("evidenceTypes")
    yodo1["discoveryMethod"] = "adapter_migration"
    yodo1["discoveryStage"] = "adapter_migration"
    active.append(yodo1)
    active.append(
        _row(
            UNRELATED_ID,
            "Example (GameDevMap)",
            "https://example.com/careers",
            sheet=False,
            evidence="gamedevmap",
        )
    )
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
    for path in root.glob("source-registry-*"):
        if path.is_file():
            path.unlink()
    (root / "source-registry-active.json").write_text(
        json.dumps(active, indent=2), encoding="utf-8"
    )
    (root / "source-registry-pending.json").write_text(
        json.dumps(pending, indent=2), encoding="utf-8"
    )
    (root / "source-registry-rejected.json").write_text("[]\n", encoding="utf-8")
    get_storage_store(root).set_authority_mode("sourceRegistry", "json", reason="test fixture")
    return active, pending


def _storage_snapshot(root: Path) -> dict[str, bytes]:
    return {
        path.name: path.read_bytes()
        for path in root.iterdir()
        if path.is_file() and path.name.startswith("source-registry-")
    }


def test_route_requires_admin_token(admin_bridge_entrypoint_root, monkeypatch) -> None:
    _seed_fixture(admin_bridge_entrypoint_root)
    api = _api()

    missing = _post(api, {"dryRun": True}, headers={})
    assert missing["status"] == 401
    assert missing["payload"]["errorCode"] == "admin_token_required"

    wrong = _post(api, {"dryRun": True}, headers={"Authorization": "Bearer wrong"})
    assert wrong["status"] == 401
    assert wrong["payload"]["errorCode"] == "admin_token_invalid"

    non_ascii = _post(api, {"dryRun": True}, headers={"Authorization": "Bearer tökén"})
    assert non_ascii["status"] == 401

    allowed = _post(
        api,
        {"dryRun": True},
        headers={"Authorization": f"Bearer {ADMIN_TOKEN}"},
    )
    assert allowed["status"] == 200
    assert allowed["payload"]["ok"] is True

    header_allowed = _post(
        api,
        {"dryRun": True},
        headers={"X-Admin-Token": ADMIN_TOKEN},
    )
    assert header_allowed["status"] == 200

    monkeypatch.delenv("BALUFFO_ADMIN_TOKEN")
    unconfigured = _post(
        api,
        {"dryRun": True},
        headers={"Authorization": f"Bearer {ADMIN_TOKEN}"},
    )
    assert unconfigured["status"] == 401
    assert unconfigured["payload"]["errorCode"] == "admin_token_not_configured"


def test_dry_run_reports_plan_without_writing(admin_bridge_entrypoint_root) -> None:
    _seed_fixture(admin_bridge_entrypoint_root)
    before = _storage_snapshot(admin_bridge_entrypoint_root)
    api = _api()

    response = _post(api, {})
    assert response["status"] == 200
    payload = response["payload"]
    assert payload["ok"] is True
    assert payload["dryRun"] is True
    assert payload["applied"] is False
    assert payload["changedCount"] == SHEET_TOTAL
    assert len(payload["perRowChanges"]) == SHEET_TOTAL
    assert payload["sheetRows"] == {
        "active": SHEET_ACTIVE_COUNT,
        "pending": SHEET_PENDING_COUNT,
        "total": SHEET_TOTAL,
    }
    assert payload["backupPath"] is None
    assert payload["skippedCounts"]["unresolvedUrlFix"] == 1
    assert any(
        row["id"] == ROBOTSQUID_ID and row["reason"] == "unresolved_url_fix"
        for row in payload["skippedRows"]
    )
    assert _storage_snapshot(admin_bridge_entrypoint_root) == before


def test_apply_requires_matching_expected_counts(admin_bridge_entrypoint_root) -> None:
    _seed_fixture(admin_bridge_entrypoint_root)
    before = _storage_snapshot(admin_bridge_entrypoint_root)
    api = _api()

    missing = _post(api, {"dryRun": False})
    assert missing["status"] == 400
    assert missing["payload"]["errorCode"] == "expected_counts_required"

    mismatch = _post(
        api,
        {
            "dryRun": False,
            "expectActiveSheetRows": SHEET_ACTIVE_COUNT - 1,
            "expectPendingSheetRows": SHEET_PENDING_COUNT,
        },
    )
    assert mismatch["status"] == 409
    assert mismatch["payload"]["errorCode"] == "expected_counts_mismatch"
    assert mismatch["payload"]["actualSheetRows"]["total"] == SHEET_TOTAL
    assert _storage_snapshot(admin_bridge_entrypoint_root) == before


def test_apply_changes_exactly_expected_rows_and_keeps_all_rows(
    admin_bridge_entrypoint_root,
) -> None:
    active_before, pending_before = _seed_fixture(admin_bridge_entrypoint_root)
    api = _api()

    response = _post(
        api,
        {
            "dryRun": False,
            "expectActiveSheetRows": SHEET_ACTIVE_COUNT,
            "expectPendingSheetRows": SHEET_PENDING_COUNT,
        },
    )
    assert response["status"] == 200, response
    payload = response["payload"]
    assert payload["ok"] is True
    assert payload["applied"] is True
    assert payload["changedCount"] == SHEET_TOTAL
    assert payload["skippedCounts"]["duplicateUrlFix"] == 3
    assert payload["backupPath"]
    backup = Path(payload["backupPath"])
    assert backup.is_dir()
    assert (backup / "source-registry-active.json").exists()
    assert payload["verification"] == {"ok": True}

    active_rows = load_json_array(admin_bridge_entrypoint_root / "source-registry-active.json")
    pending_rows = load_json_array(admin_bridge_entrypoint_root / "source-registry-pending.json")
    active = {row["id"]: row for row in active_rows}
    pending = {row["id"]: row for row in pending_rows}
    assert list(active) == [row["id"] for row in active_before]
    assert list(pending) == [row["id"] for row in pending_before]

    skipped_ids = {
        "static:listing_url:https://offroadgames.co/join-us.html",
        "static:listing_url:https://careers.rebellion.com/#vacancies",
        "static:listing_url:https://www.applovin.com/jobs/",
    }
    fixes = {item["id"]: item for item in payload["urlFixes"]}
    for source_id, target in URL_FIXES.items():
        row = active[source_id]
        expected_url = OLD_URLS[source_id] if source_id in skipped_ids else target
        assert row["careersUrl"] == expected_url
        assert row["listing_url"] == expected_url
        assert row["pages"] == [expected_url]
        assert row["sourceDirectoryEntryUrl"] == expected_url
        assert fixes[source_id]["status"] == (
            "skipped_duplicate" if source_id in skipped_ids else "changed"
        )
        assert row["evidenceSource"] == "url"
        assert "sourceDirectory" not in row
        assert "sourceDirectoryUrl" not in row
        assert row["discoveryMethod"] == "seed"
        assert row["discoveryStage"] == "curated_seed"
        assert row["evidenceTypes"] == ["seed_curated"]
        assert row["keepMe"] == "unchanged"

    gsc = active[GSC_ID]
    assert gsc["careersUrl"] == "https://gscgameworld.peopleforce.io/careers"
    assert gsc["evidenceSource"] == "url"
    assert "sourceDirectory" not in gsc
    assert "sourceDirectoryUrl" not in gsc
    assert gsc["discoveryMethod"] == "seed"
    assert gsc["discoveryStage"] == "curated_seed"
    assert gsc["evidenceTypes"] == ["seed_curated"]

    yodo1 = active[YODO1_ID]
    assert yodo1["careersUrl"] == "https://careers.yodo1.com/jobs"
    assert yodo1["evidenceSource"] == "url"
    assert yodo1["discoveryMethod"] == "adapter_migration"
    assert "evidenceTypes" not in yodo1

    robot = pending[ROBOTSQUID_ID]
    assert robot["registryState"] == "pending"
    assert robot["careersUrl"] == "https://www.robotsquid.com/careers"
    assert robot["listing_url"] == "https://www.robotsquid.com/careers"
    assert robot["pages"] == ["https://www.robotsquid.com/careers"]
    assert robot["evidenceSource"] == "url"
    assert "sourceDirectory" not in robot
    assert "sourceDirectoryUrl" not in robot
    assert robot["discoveryMethod"] == "seed"
    assert robot["discoveryStage"] == "curated_seed"
    assert robot["evidenceTypes"] == ["seed_curated"]

    unrelated = active[UNRELATED_ID]
    assert unrelated["sourceDirectory"] == "gamedevmap"
    assert unrelated["sourceDirectoryUrl"] == "https://www.gamedevmap.com/"
    assert unrelated["evidenceSource"] == "gamedevmap"
    assert unrelated["careersUrl"] == "https://example.com/careers"

    other = pending[PENDING_OTHER_ID]
    assert other["sourceDirectory"] == "gamedevmap"
    assert other["evidenceSource"] == "manual"
    assert other["careersUrl"] == "https://other.example/jobs"


def test_apply_skips_repoint_to_registered_provider_board(
    admin_bridge_entrypoint_root,
) -> None:
    active_before, _pending_before = _seed_fixture(admin_bridge_entrypoint_root)
    active_before.append(
        {
            "id": "workable:account:rebellion",
            "name": "Rebellion (workable)",
            "adapter": "workable",
            "studio": "Rebellion",
            "registryState": "active",
            "account": "rebellion",
            "careersUrl": "https://apply.workable.com",
            "api_url": "https://apply.workable.com/api/v1/widget/accounts/rebellion?details=true",
        }
    )
    (admin_bridge_entrypoint_root / "source-registry-active.json").write_text(
        json.dumps(active_before, indent=2), encoding="utf-8"
    )
    api = _api()

    response = _post(
        api,
        {
            "dryRun": False,
            "expectActiveSheetRows": SHEET_ACTIVE_COUNT,
            "expectPendingSheetRows": SHEET_PENDING_COUNT,
        },
    )
    assert response["status"] == 200, response
    payload = response["payload"]
    assert payload["verification"] == {"ok": True}
    assert payload["skippedCounts"]["duplicateUrlFix"] == 3
    fixes = {item["id"]: item for item in payload["urlFixes"]}
    rebellion_id = "static:listing_url:https://careers.rebellion.com/#vacancies"
    assert fixes[rebellion_id]["status"] == "skipped_duplicate"
    assert fixes[rebellion_id]["matchedSourceId"] == "workable:account:rebellion"
    active = {
        row["id"]: row
        for row in load_json_array(admin_bridge_entrypoint_root / "source-registry-active.json")
    }
    for skipped_id, old_url in (
        (rebellion_id, "https://careers.rebellion.com/#vacancies"),
        (
            "static:listing_url:https://offroadgames.co/join-us.html",
            "https://offroadgames.co/join-us.html",
        ),
        ("static:listing_url:https://www.applovin.com/jobs/", "https://www.applovin.com/en"),
    ):
        assert active[skipped_id]["careersUrl"] == old_url
        assert active[skipped_id]["evidenceSource"] == "url"
        assert "sourceDirectory" not in active[skipped_id]
    assert "workable:account:rebellion" in active


def test_second_apply_changes_zero(admin_bridge_entrypoint_root) -> None:
    _seed_fixture(admin_bridge_entrypoint_root)
    api = _api()
    first = _post(
        api,
        {
            "dryRun": False,
            "expectActiveSheetRows": SHEET_ACTIVE_COUNT,
            "expectPendingSheetRows": SHEET_PENDING_COUNT,
        },
    )
    assert first["status"] == 200
    after_first = _storage_snapshot(admin_bridge_entrypoint_root)

    second = _post(
        api,
        {
            "dryRun": False,
            "expectActiveSheetRows": 0,
            "expectPendingSheetRows": 0,
        },
    )
    assert second["status"] == 200
    payload = second["payload"]
    assert payload["changedCount"] == 0
    assert payload["changed"] is False
    assert payload["backupPath"] is None
    assert payload["verification"] is None
    assert _storage_snapshot(admin_bridge_entrypoint_root) == after_first


def test_failure_restores_storage(admin_bridge_entrypoint_root, monkeypatch) -> None:
    _seed_fixture(admin_bridge_entrypoint_root)
    before = _storage_snapshot(admin_bridge_entrypoint_root)
    api = _api()

    def fail_after_journal(_active, _pending, _rejected, _state) -> None:
        (admin_bridge_entrypoint_root / "source-registry-active.jsonl").write_text(
            "new journal", encoding="utf-8"
        )
        raise RuntimeError("disk full")

    monkeypatch.setattr(sheet_cleanup_mod, "save_registry_state_atomic", fail_after_journal)
    response = _post(
        api,
        {
            "dryRun": False,
            "expectActiveSheetRows": SHEET_ACTIVE_COUNT,
            "expectPendingSheetRows": SHEET_PENDING_COUNT,
        },
    )
    assert response["status"] == 500
    payload = response["payload"]
    assert payload["ok"] is False
    assert payload["errorCode"] == "save_failed"
    assert "disk full" in payload["error"]
    assert payload["backupPath"]
    assert Path(payload["backupPath"]).is_dir()
    assert _storage_snapshot(admin_bridge_entrypoint_root) == before
    assert not (admin_bridge_entrypoint_root / "source-registry-active.jsonl").exists()


def test_verification_failure_restores_storage(admin_bridge_entrypoint_root, monkeypatch) -> None:
    _seed_fixture(admin_bridge_entrypoint_root)
    before = _storage_snapshot(admin_bridge_entrypoint_root)
    api = _api()

    def fail_verify(_before_state, _after_state, plan=None):
        return ["forced verification failure"]

    monkeypatch.setattr(sheet_cleanup_mod, "_verify_state", fail_verify)
    response = _post(
        api,
        {
            "dryRun": False,
            "expectActiveSheetRows": SHEET_ACTIVE_COUNT,
            "expectPendingSheetRows": SHEET_PENDING_COUNT,
        },
    )
    assert response["status"] == 500
    payload = response["payload"]
    assert payload["errorCode"] == "verification_failed"
    assert "forced verification failure" in payload["error"]
    assert payload["verification"] == {
        "ok": False,
        "problems": ["forced verification failure"],
    }
    assert payload["backupPath"]
    assert Path(payload["backupPath"]).is_dir()
    assert _storage_snapshot(admin_bridge_entrypoint_root) == before


def test_authority_read_failure_blocks_write(admin_bridge_entrypoint_root, monkeypatch) -> None:
    _seed_fixture(admin_bridge_entrypoint_root)
    before = _storage_snapshot(admin_bridge_entrypoint_root)
    api = _api()

    def fail_authority(_data_dir):
        raise RuntimeError("store unavailable")

    monkeypatch.setattr(sheet_cleanup_mod, "_read_authority_mode", fail_authority)
    response = _post(
        api,
        {
            "dryRun": False,
            "expectActiveSheetRows": SHEET_ACTIVE_COUNT,
            "expectPendingSheetRows": SHEET_PENDING_COUNT,
        },
    )
    assert response["status"] == 500
    assert response["payload"]["errorCode"] == "authority_read_failed"
    assert "store unavailable" in response["payload"]["error"]
    assert _storage_snapshot(admin_bridge_entrypoint_root) == before


def test_verify_state_flags_pages_url_mismatch() -> None:
    row_id = MAGLAB_ID
    old_url = OLD_URLS[row_id]
    target = MAGLAB_TARGET
    before_row = _row(row_id, "Example (Sheet)", old_url)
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
    before_row = _row(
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
