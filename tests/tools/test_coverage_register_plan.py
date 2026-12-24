"""A repoint is a registration, so it passes the same verified-only gate.

The plan probe records the provider board it found. These tests pin the bridge from
that record to a registration candidate, and the two identity folds that keep a repoint
from writing a second row for a board that is already covered.
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any

import pytest

from tests.helpers.temp_paths import workspace_tmpdir
from tests.tools.coverage_apply_fixtures import (
    CODE_WIZARDS,
    PLAN_ID,
    row,
    run_plan,
    seed_store,
    snapshot,
)
from tools.coverage_register import (
    apply_overlay,
    load_registry_ids_from_db,
    plan_candidate,
    plan_candidates,
    select,
)
from tools.coverage_registration_rule import bucket_rows, bucket_total, classify, totals
from tools.coverage_registry_apply import read_db_state

QUANTIC_DREAM = {
    "name": "static_source::static:listing_url:https://quanticdream.com",
    "provider": "lever",
    "tenant": "quanticdream",
    "boardUrl": "https://jobs.eu.lever.co/quanticdream",
    "api": "https://api.eu.lever.co/v0/postings/quanticdream?mode=json",
    "jobs": 1,
    "decision": "repoint_provider",
}

NO_ROUTE = {
    "name": "static_source::static:listing_url:https://sledgehammergames.com",
    "provider": "",
    "tenant": "",
    "boardUrl": "",
    "api": "",
    "jobs": None,
    "decision": "keep_static_review",
}


def test_a_teamtailor_record_becomes_a_board_with_its_listing_url() -> None:
    candidate = plan_candidate(CODE_WIZARDS)

    assert candidate is not None
    assert candidate["adapter"] == "teamtailor"
    assert candidate["tenant"] == "codewizards"
    assert candidate["host"] == "careers.codewizards.io"
    assert candidate["listing_url"] == "https://careers.codewizards.io/jobs"
    assert candidate["missingCount"] == 4


def test_an_eu_lever_record_keeps_the_eu_api_url() -> None:
    candidate = plan_candidate(QUANTIC_DREAM)

    assert candidate is not None
    assert candidate["api_url"] == "https://api.eu.lever.co/v0/postings/quanticdream?mode=json"
    assert candidate["board_url"] == "https://jobs.eu.lever.co/quanticdream"


def test_a_record_without_a_provider_route_is_left_static() -> None:
    assert plan_candidate(NO_ROUTE) is None
    assert [row["id"] for row in plan_candidates([CODE_WIZARDS, NO_ROUTE, QUANTIC_DREAM])] == [
        "teamtailor:listing_url:https://careers.codewizards.io/jobs",
        "lever:account:quanticdream",
    ]


def test_a_repaint_is_named_a_duplicate_when_its_subdomain_is_registered() -> None:
    """The custom-domain record must still match the board's own subdomain row."""
    buckets = select(
        plan_candidates([CODE_WIZARDS]),
        [],
        registry_ids=["teamtailor:listing_url:https://codewizards.teamtailor.com/jobs"],
    )

    assert {key: len(value) for key, value in buckets.items()} == {
        "register": 0,
        "review": 0,
        "skip": 0,
        "no_route": 0,
        "duplicate": 1,
    }


def test_the_tenant_proven_rule_decides_register_and_review() -> None:
    """One rule, no reason strings: rows prove the tenant, or a tenant endpoint does."""
    assert classify({}, {"verdict": "collects"}) == "register"
    assert classify({}, {"verdict": "empty", "tenantProof": "board-endpoint-empty"}) == "register"
    assert classify({}, {"verdict": "empty", "tenantProof": ""}) == "review"
    assert classify({"tenantProof": "browser"}, {"verdict": "empty"}) == "register"
    # The old rule read this reason as registerable. A JS shell names no tenant.
    assert (
        classify(
            {},
            {
                "verdict": "unknown",
                "tenantProof": "",
                "reason": "listing is JS-rendered: 25 anchors",
            },
        )
        == "review"
    )


def test_browser_overlay_overrides_a_wrong_probe_tenant() -> None:
    record = {**CODE_WIZARDS, "tenant": "jobs", "registeredHost": "careers.codewizards.io"}

    overlaid = apply_overlay(
        [record],
        [
            {
                "host": "careers.codewizards.io",
                "provider": "teamtailor",
                "tenant": "codewizards",
                "boardUrl": "https://careers.codewizards.io/jobs",
                "tenantProven": True,
            }
        ],
    )

    candidate = plan_candidate(overlaid[0])
    assert candidate is not None
    assert candidate["tenant"] == "codewizards"
    assert candidate["tenantProof"] == "browser"


def test_every_plan_row_lands_in_a_named_bucket() -> None:
    candidates = plan_candidates([CODE_WIZARDS, QUANTIC_DREAM])
    results: list[dict[str, Any]] = [
        {
            "id": PLAN_ID,
            "verdict": "unknown",
            "tenantProof": "",
            "reason": "listing is JS-rendered",
        },
        {
            "id": "lever:account:quanticdream",
            "verdict": "collects",
            "rows": 1,
            "tenantProof": "board-endpoint",
        },
    ]

    buckets = select(
        candidates,
        results,
        [],
        no_route=[{"id": "x", "name": "x", "decision": "keep_static_review"}],
    )

    assert {key: len(value) for key, value in buckets.items()} == {
        "register": 1,
        "review": 1,
        "skip": 0,
        "no_route": 1,
        "duplicate": 0,
    }


def test_the_sqlite_authority_supplies_registry_ids() -> None:
    with workspace_tmpdir("coverage-register-db") as tmp:
        db_path = seed_store(Path(tmp), [row(0)])

        assert load_registry_ids_from_db(db_path) == {"greenhouse:slug:seed-0"}


def test_a_database_without_a_generation_reads_the_export_beside_it() -> None:
    """The first publish seeds from the export, so those rows are already registered."""
    from src.storage.baluffo_store import BaluffoStore

    with workspace_tmpdir("coverage-register-db-export") as tmp:
        data_dir = Path(tmp) / "data"
        store = BaluffoStore(data_dir, defer_maintenance=True)
        store.close()
        (data_dir / "source-registry-active.json").write_text(
            json.dumps([{"id": "greenhouse:slug:bungie", "registryState": "active"}]),
            encoding="utf-8",
        )

        assert load_registry_ids_from_db(data_dir / "baluffo-runtime.db") == {
            "greenhouse:slug:bungie"
        }


def test_a_custom_domain_and_its_subdomain_fold_in_one_plan() -> None:
    """One board must not register twice because the plan saw two hostnames."""
    subdomain = {
        **CODE_WIZARDS,
        "name": "static_source::static:listing_url:https://codewizards.teamtailor.com",
        "boardUrl": "https://codewizards.teamtailor.com/jobs",
    }
    buckets = select(plan_candidates([CODE_WIZARDS, subdomain]), [])

    assert totals(buckets) == {
        "register": 0,
        "review": 1,
        "skip": 0,
        "no_route": 0,
        "duplicate": 1,
    }
    assert buckets["duplicate"][0]["decisionReason"] == "repeated in the plan"


def test_buckets_account_for_candidates_and_no_route_rows() -> None:
    """Every input row gets a bucket, so a report cannot lose the no-route third."""
    buckets = bucket_rows(
        plan_candidates([QUANTIC_DREAM]),
        [{"id": "lever:account:quanticdream", "verdict": "collects"}],
        no_route=[{"id": "static:x", "name": "x"}],
    )

    assert totals(buckets) == {
        "register": 1,
        "review": 0,
        "skip": 0,
        "no_route": 1,
        "duplicate": 0,
    }
    assert bucket_total(buckets) == 2


def test_a_missing_database_is_not_an_error() -> None:
    assert load_registry_ids_from_db(Path("does-not-exist.db")) == set()


# apply against a real SQLite authority -------------------------------------


def test_apply_publishes_a_generation_through_the_sqlite_authority() -> None:
    """The write goes through the authority, not the JSON export beside it."""
    with workspace_tmpdir("coverage-register-sqlite-apply") as tmp:
        root = Path(tmp)
        db_path = seed_store(root, [row(0)])
        before = snapshot(db_path)
        backup_dir = root / "backups"

        code = run_plan(
            root,
            apply=True,
            extra=[
                "--registry-db",
                str(db_path),
                "--expect-rows",
                "1",
                "--backup-dir",
                str(backup_dir),
            ],
        )

        assert code == 0
        assert snapshot(db_path).generation != before.generation
        ids = read_db_state(db_path).active_ids
        assert PLAN_ID in ids
        assert "greenhouse:slug:seed-0" in ids, "the existing row must survive the publish"
        from src.source_registry import load_json_array

        exported = load_json_array(db_path.parent / "source-registry-active.json", [])
        assert {str(item.get("id") or "") for item in exported} == ids, (
            "the compatibility export is regenerated from the published generation"
        )
        backups = list(backup_dir.rglob("baluffo-runtime.db"))
        assert backups, "the database is copied before the write"
        conn = sqlite3.connect(str(backups[0]))
        try:
            rows = conn.execute("select count(*) from source_registry_rows").fetchone()[0]
        finally:
            conn.close()
        assert rows == 1, "the backup holds the registry as it was before the write"
        from src.storage.baluffo_store import read_authority_mode_readonly

        assert read_authority_mode_readonly(db_path.parent, "sourceRegistry") == "sqlite", (
            "publishing must keep sqlite authority"
        )


def test_dry_run_shows_the_sqlite_plan_and_writes_nothing(
    capsys: pytest.CaptureFixture[str],
) -> None:
    with workspace_tmpdir("coverage-register-sqlite-dry") as tmp:
        root = Path(tmp)
        db_path = seed_store(root, [row(0)])
        before = snapshot(db_path)
        backup_dir = root / "backups"

        code = run_plan(
            root,
            apply=False,
            extra=["--registry-db", str(db_path), "--backup-dir", str(backup_dir)],
        )

        assert code == 0
        output = capsys.readouterr().out
        assert "sqlite authority plan" in output
        assert "add        :   1 rows to active" in output
        assert snapshot(db_path) == before
        assert not backup_dir.exists()


def test_apply_refuses_an_empty_dedupe_set() -> None:
    """A typo in the registry path must not turn into duplicate rows."""
    with workspace_tmpdir("coverage-register-empty-dedupe") as tmp:
        root = Path(tmp)

        try:
            run_plan(
                root,
                apply=True,
                extra=[
                    "--registry",
                    str(root / "missing.json"),
                    "--expect-rows",
                    "1",
                ],
            )
        except SystemExit as exc:
            assert "empty dedupe set" in str(exc)
        else:  # pragma: no cover - the refusal is the behaviour under test
            raise AssertionError("apply with no dedupe source must refuse")
