"""Pin the live-check URL repairs in the active seed registry."""

from __future__ import annotations

import json
from pathlib import Path

from src.source_discovery.probe import validate_candidate_for_probe

_SEED = Path("data/defaults/source-registry-active.seed.json")
_PENDING_SEED = Path("data/defaults/source-registry-pending.seed.json")
_TARGETS = {
    "static:listing_url:https://8i.com/careers": (
        "workable",
        "https://apply.workable.com/8i",
    ),
    "static:listing_url:https://www.trio-tech.com/career/": (
        "bamboohr",
        "https://triotech.bamboohr.com/careers",
    ),
    "static:listing_url:https://highmoonstudios.com": (
        "static",
        "https://careers.highmoonstudios.com/",
    ),
    "static:listing_url:https://careers.microsoft.com/v2/global/en/home.html"
    "?q=%23halo&l=en_us&pg=1&pgsz=20&o=relevance&flt=true": (
        "static",
        "https://jobs.careers.microsoft.com/global/en/search"
        "?q=%23halo&l=en_us&pg=1&pgsz=20&o=relevance&flt=true",
    ),
}
_SHEET_URL_FIXES = {
    "static:listing_url:https://offroadgames.co/join-us.html": (
        "https://careers.legodigitalplay.com/jobs"
    ),
    "static:listing_url:https://careers.rebellion.com/#vacancies": (
        "https://apply.workable.com/rebellion/"
    ),
    "static:listing_url:https://maglab.com.tr/career/": "https://www.maglab.com.tr/careers",
    "static:listing_url:https://www.zenimaxonline.com/careers": (
        "https://careers.zenimax.com/us/en/zenimax-online-careers"
    ),
    "static:listing_url:https://www.applovin.com/jobs/": "https://www.applovin.com/en/careers",
    "smartrecruiters:company_id:heartmachine": "https://www.heartmachine.com/careers",
}
_URL_FIELD_KEYS = ("careersUrl", "listing_url")
_OPTIONAL_URL_KEYS = ("sourceDirectoryEntryUrl",)


def test_repaired_seed_rows_use_verified_urls_and_pass_probe_validation() -> None:
    rows = json.loads(_SEED.read_text(encoding="utf-8"))
    by_id = {row.get("id"): row for row in rows}
    for source_id, (adapter, url) in _TARGETS.items():
        row = by_id[source_id]
        assert row["adapter"] == adapter
        assert row["listing_url"] == url
        assert row["careersUrl"] == url
        assert validate_candidate_for_probe(row) == (True, "")


def test_seed_registry_has_no_google_sheet_references() -> None:
    for path in (_SEED, _PENDING_SEED):
        rows = json.loads(path.read_text(encoding="utf-8"))
        for row in rows:
            for value in row.values():
                if isinstance(value, str):
                    assert "docs.google.com/spreadsheets" not in value


def test_seed_registry_has_no_leftover_sheet_discovery_provenance() -> None:
    from src.source_discovery.config import EVIDENCE_TYPES_SET

    for path in (_SEED, _PENDING_SEED):
        rows = json.loads(path.read_text(encoding="utf-8"))
        for row in rows:
            assert str(row.get("discoveryMethod") or "").lower() != "sheet_directory"
            assert str(row.get("discoveryStage") or "").lower() != "sheet_directory"
            assert row.get("sourceDirectory") != "sheet_directory"
            assert row.get("evidenceSource") != "sheet_directory"
            for item in row.get("evidenceTypes") or []:
                token = str(item or "").strip().lower()
                assert token not in {"sheet_directory", "sheet_row"}
                assert not token.startswith("sheet_roles_open_")
            if row.get("discoveryMethod") == "seed":
                assert row.get("discoveryStage") == "curated_seed"
                assert "sourceDirectory" not in row
                assert "sourceDirectoryUrl" not in row
                assert row.get("evidenceSource") != "sheet_directory"
                for item in row.get("evidenceTypes") or []:
                    assert item in EVIDENCE_TYPES_SET
                assert "seed_curated" in (row.get("evidenceTypes") or [])


def test_seed_rows_use_verified_sheet_cleanup_urls() -> None:
    rows = []
    for path in (_SEED, _PENDING_SEED):
        rows.extend(json.loads(path.read_text(encoding="utf-8")))
    by_id = {row.get("id"): row for row in rows}
    for source_id, target in _SHEET_URL_FIXES.items():
        row = by_id[source_id]
        for key in _URL_FIELD_KEYS:
            if key in row:
                assert row[key] == target
        for key in _OPTIONAL_URL_KEYS:
            if key in row:
                assert row[key] == target
        assert row.get("pages") == [target]
