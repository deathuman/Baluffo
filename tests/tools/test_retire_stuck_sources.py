"""One-time audited retirement of active rows stuck past failure quarantine."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from src.jobs.state_source_records import read_source_state
from src.source_registry_io import load_json_array
from tests.helpers.temp_paths import workspace_tmpdir
from tools.park_static_failures import main

_DEAD_ID = "static:listing_url:https://dead.example/careers"
_SIX_ID = "static:listing_url:https://six.example/careers"


def _seed(tmp: Path) -> dict[str, Path]:
    now = datetime.now(UTC)
    last_failure = (now - timedelta(days=3)).isoformat()
    quarantined_until = (now + timedelta(days=4)).isoformat()
    state_path = tmp / "jobs-source-state.json"
    active_path = tmp / "source-registry-active.json"
    pending_path = tmp / "source-registry-pending.json"
    rejected_path = tmp / "source-registry-rejected.json"
    state_path.write_text(
        json.dumps(
            {
                "sources": {
                    f"static_source::{_DEAD_ID}": {
                        "lastStatus": "excluded",
                        "consecutiveFailures": 11,
                        "lastFailureAt": last_failure,
                        "quarantinedUntilAt": quarantined_until,
                        "lastError": "no jobs extracted",
                    },
                    f"static_source::{_SIX_ID}": {
                        "lastStatus": "excluded",
                        "consecutiveFailures": 6,
                        "lastFailureAt": "2026-12-12T01:22:00+00:00",
                    },
                }
            }
        ),
        encoding="utf-8",
    )
    active_rows = [
        {
            "id": _DEAD_ID,
            "name": "Dead (GameDevMap)",
            "adapter": "static",
            "studio": "Dead",
            "listing_url": "https://dead.example/careers",
            "careersUrl": "https://dead.example/careers",
            "enabledByDefault": True,
            "registryState": "active",
            "stateChangedBy": "discovery_auto_approve",
        },
        {
            "id": _SIX_ID,
            "name": "Six (GameDevMap)",
            "adapter": "static",
            "studio": "Six",
            "listing_url": "https://six.example/careers",
            "careersUrl": "https://six.example/careers",
            "enabledByDefault": True,
            "registryState": "active",
        },
    ]
    active_path.write_text(json.dumps(active_rows), encoding="utf-8")
    pending_path.write_text(json.dumps([]), encoding="utf-8")
    rejected_path.write_text(json.dumps([]), encoding="utf-8")
    return {
        "state": state_path,
        "active": active_path,
        "pending": pending_path,
        "rejected": rejected_path,
    }


def test_retire_stuck_moves_only_rows_past_threshold_and_backs_up() -> None:
    with workspace_tmpdir("retire-stuck-sources") as tmp_dir:
        tmp = Path(tmp_dir)
        paths = _seed(tmp)
        backup_dir = tmp / "_out"
        before_state = read_source_state(paths["state"])

        exit_code = main(
            [
                "--state",
                str(paths["state"]),
                "--retire-stuck",
                "--apply",
                "--expect-count",
                "1",
                "--backup-dir",
                str(backup_dir),
            ]
        )

        assert exit_code == 0
        active = load_json_array(paths["active"], [])
        assert [row["id"] for row in active] == [_SIX_ID]
        pending = load_json_array(paths["pending"], [])
        assert [row["id"] for row in pending] == [_DEAD_ID]
        retired = pending[0]
        assert retired["registryState"] == "pending"
        assert retired["pendingReason"] == "fetch_failure_retire"
        assert retired["candidateState"] == "hidden"
        assert retired["hiddenFromDefault"] is True
        assert retired["enabledByDefault"] is False
        assert retired["stateChangedBy"] == "fetch_failure_retirement"
        assert retired["retiredBy"] == "registry_retire_stuck_failures"
        assert retired["retiredReason"] == "fetch_failure_retire"
        assert retired["retiredAt"]
        assert retired["retirementEvidence"]["consecutiveFailures"] == 11
        assert retired["retirementEvidence"]["retirementThreshold"] == 7
        # State rows are evidence, not rewritten by the registry move.
        assert read_source_state(paths["state"]) == before_state
        manifests = list(backup_dir.glob("registry-retirement-backup.*.json"))
        assert len(manifests) == 1
        manifest = json.loads(manifests[0].read_text(encoding="utf-8"))
        backed_labels = {item["label"] for item in manifest["files"]}
        assert {
            "state",
            "registry_active",
            "registry_pending",
            "registry_rejected",
        } <= backed_labels
        for item in manifest["files"]:
            assert Path(item["backup"]).exists()


def test_retire_stuck_wrong_expect_count_refuses_to_write() -> None:
    with workspace_tmpdir("retire-stuck-expect") as tmp_dir:
        tmp = Path(tmp_dir)
        paths = _seed(tmp)
        before_active = paths["active"].read_text(encoding="utf-8")
        with pytest.raises(SystemExit) as exc:
            main(
                [
                    "--state",
                    str(paths["state"]),
                    "--retire-stuck",
                    "--apply",
                    "--expect-count",
                    "99",
                    "--backup-dir",
                    str(tmp / "_out"),
                ]
            )
        assert "does not match" in str(exc.value)
        assert paths["active"].read_text(encoding="utf-8") == before_active
        assert load_json_array(paths["pending"], []) == []


def test_retire_stuck_dry_run_does_not_write() -> None:
    with workspace_tmpdir("retire-stuck-dry") as tmp_dir:
        tmp = Path(tmp_dir)
        paths = _seed(tmp)
        before_active = paths["active"].read_text(encoding="utf-8")
        assert (
            main(
                [
                    "--state",
                    str(paths["state"]),
                    "--retire-stuck",
                    "--backup-dir",
                    str(tmp / "_out"),
                ]
            )
            == 0
        )
        assert paths["active"].read_text(encoding="utf-8") == before_active
        assert load_json_array(paths["pending"], []) == []
        assert not (tmp / "_out").exists()
