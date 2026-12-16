"""Authority and one-time selection tests for fetch-failure retirement."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from src.jobs.fetch_failure_retirement import select_fetch_failure_retirement_candidates
from src.source_registry_authority_apply import (
    apply_registry_retirement_delta_to_authority,
    load_registry_read_view,
)
from src.source_registry_io import load_json_array
from src.source_registry_state import (
    REGISTRY_REASON_FETCH_FAILURE_RETIRE,
    transition_fetch_failure_retire,
)
from src.storage.baluffo_store import BaluffoStore
from src.storage.source_registry_runtime import SourceRegistryRuntimeStore
from tests.test_fetch_failure_retirement import _NOW, _static_row


def _seed_json_registry(tmp_path: Path, active_rows: list[dict[str, Any]]) -> dict[str, Path]:
    paths = {
        "active": tmp_path / "source-registry-active.json",
        "pending": tmp_path / "source-registry-pending.json",
        "rejected": tmp_path / "source-registry-rejected.json",
    }
    paths["active"].write_text(json.dumps(active_rows), encoding="utf-8")
    paths["pending"].write_text(json.dumps([]), encoding="utf-8")
    paths["rejected"].write_text(json.dumps([]), encoding="utf-8")
    return paths


def test_json_authority_retirement_moves_the_row_and_keeps_current_edits(
    tmp_path: Path,
) -> None:
    dead = _static_row("https://dead.example/careers")
    kept = _static_row("https://ok.example/careers", "OK (GameDevMap)")
    paths = _seed_json_registry(tmp_path, [dead, kept])
    # A discovery candidate for the same row can land in pending before finalize
    # retires it; the retirement must replace it rather than leave two rows.
    same_run_duplicate = dict(dead, registryState="pending", pendingReason="discovery_candidate")
    paths["pending"].write_text(json.dumps([same_run_duplicate]), encoding="utf-8")
    retired_row = transition_fetch_failure_retire(
        dead,
        retired_by="test_retire",
        at=_NOW,
        evidence={"consecutiveFailures": 11, "retirementThreshold": 7},
    )
    next_state, result, authority = apply_registry_retirement_delta_to_authority(
        active_path=paths["active"],
        pending_path=paths["pending"],
        rejected_path=paths["rejected"],
        retired_rows=[retired_row],
        reason=REGISTRY_REASON_FETCH_FAILURE_RETIRE,
    )
    assert authority == "json"
    assert result["retired"] == 1
    assert result["missingActiveIds"] == []
    assert [row["id"] for row in next_state["active"]] == [kept["id"]]
    assert [row["id"] for row in next_state["pending"]] == [dead["id"]]
    assert next_state["pending"][0]["hiddenFromDefault"] is True
    assert next_state["pending"][0]["pendingReason"] == REGISTRY_REASON_FETCH_FAILURE_RETIRE

    view, _ = load_registry_read_view(
        active_path=paths["active"],
        pending_path=paths["pending"],
        rejected_path=paths["rejected"],
        source_state_payload={"sources": {}},
    )
    assert [row["id"] for row in view["active"]] == [kept["id"]]
    assert view["pending"][0]["retirementEvidence"]["consecutiveFailures"] == 11


def test_sqlite_authority_retirement_publishes_and_exports_json(tmp_path: Path) -> None:
    dead = _static_row("https://dead.example/careers")
    kept = _static_row("https://ok.example/careers", "OK (GameDevMap)")
    paths = _seed_json_registry(tmp_path, [dead, kept])
    with BaluffoStore(tmp_path, defer_maintenance=True) as store:
        store.set_authority_mode("sourceRegistry", "sqlite", reason="test_seed")
        SourceRegistryRuntimeStore(store).replace_state(
            state={"active": [dead, kept], "pending": [], "rejected": []},
            tombstones={},
            reason="test_seed",
        )
        store.close()
        retired_row = transition_fetch_failure_retire(
            dead, retired_by="test_retire", at=_NOW, evidence={"consecutiveFailures": 11}
        )
        next_state, result, authority = apply_registry_retirement_delta_to_authority(
            active_path=paths["active"],
            pending_path=paths["pending"],
            rejected_path=paths["rejected"],
            retired_rows=[retired_row],
            reason=REGISTRY_REASON_FETCH_FAILURE_RETIRE,
        )
    assert authority == "sqlite"
    assert result["retired"] == 1
    assert [row["id"] for row in next_state["active"]] == [kept["id"]]
    assert next_state["pending"][0]["hiddenFromDefault"] is True

    with BaluffoStore(tmp_path, defer_maintenance=True) as store:
        current = SourceRegistryRuntimeStore(store).current_state()
    assert [row["id"] for row in current["active"]] == [kept["id"]]
    assert current["pending"][0]["retiredReason"] == REGISTRY_REASON_FETCH_FAILURE_RETIRE
    exports = load_json_array(paths["active"], [])
    assert [row["id"] for row in exports] == [kept["id"]]
    pending_exports = load_json_array(paths["pending"], [])
    assert pending_exports[0]["hiddenFromDefault"] is True


def test_existing_stuck_static_rows_are_selected_at_the_policy_threshold() -> None:
    active = [
        _static_row("https://dead.example/careers"),
        _static_row("https://six.example/careers", "Six (GameDevMap)"),
    ]
    state_rows = {
        f"static_source::{active[0]['id']}": {
            "lastStatus": "excluded",
            "consecutiveFailures": 11,
            "lastFailureAt": "2026-12-12T01:22:00+00:00",
            "quarantinedUntilAt": "2026-12-19T01:24:02+00:00",
        },
        f"static_source::{active[1]['id']}": {
            "lastStatus": "excluded",
            "consecutiveFailures": 6,
            "lastFailureAt": "2026-12-12T01:22:00+00:00",
        },
    }
    candidates, skipped = select_fetch_failure_retirement_candidates(
        active,
        state_rows,
        failures=6,
        cooldown_minutes=7 * 24 * 60,
    )
    assert [item["sourceId"] for item in candidates] == [active[0]["id"]]
    assert skipped[active[1]["id"]] == "below_retirement_threshold"
    assert datetime.fromisoformat(candidates[0]["evidence"]["quarantinedUntilAt"]) > datetime.now(
        UTC
    ) - timedelta(days=30)
