"""A person's approve must not be weaker than the bot's.

The load-time safe demotion used to protect only rows stamped
`discovery_auto_approve`.  A manual approve stamps `registry_manual_approve`, so
the same decision made by a person was demoted in the very publish that made it
(seen on the live host: Lionbridge, 27 live jobs, approved then demoted).  These
tests pin the rule: every explicit approve is protected, unless another active
row already serves the same board host.
"""

from __future__ import annotations

import types
from pathlib import Path
from typing import Any, cast

from src.bridge.registry_conflicts import apply_registry_conflict_safe_demotions
from src.bridge.registry_service import RegistryPaths, RegistryService

PROVIDER_ROW = {
    "id": "greenhouse:slug:studio",
    "name": "Studio Provider",
    "studio": "Studio",
    "adapter": "greenhouse",
    "slug": "studio",
    "api_url": "https://boards-api.greenhouse.io/v1/boards/studio/jobs",
    "registryState": "active",
    "candidateState": "live",
    "jobsFound": 4,
}


def _static_row(*, approved_by: str = "", state_changed_by: str = "") -> dict[str, Any]:
    row: dict[str, Any] = {
        "id": "static:listing_url:https://studio.example/careers",
        "name": "Studio Static",
        "studio": "Studio",
        "adapter": "static",
        "listing_url": "https://studio.example/careers",
        "pages": ["https://studio.example/careers"],
        "registryState": "active",
        "candidateState": "live",
        "jobsFound": 0,
    }
    if approved_by:
        row["approvedBy"] = approved_by
        row["approvedAt"] = "2026-12-13T20:00:00+00:00"
    if state_changed_by:
        row["stateChangedBy"] = state_changed_by
    return row


class _JsonAuthorityRuntime:
    def __init__(self) -> None:
        self.store = types.SimpleNamespace(
            get_authority_modes=lambda: {"sourceRegistry": "json"},
        )


def _service(tmp_path: Path) -> RegistryService:
    paths = RegistryPaths(
        active=tmp_path / "source-registry-active.json",
        pending=tmp_path / "source-registry-pending.json",
        rejected=tmp_path / "source-registry-rejected.json",
    )
    for path in (paths.active, paths.pending, paths.rejected):
        path.write_text("[]", encoding="utf-8")
    (tmp_path / "source-registry-tombstones.json").write_text("{}", encoding="utf-8")
    (tmp_path / "jobs-source-state.json").write_text("{}", encoding="utf-8")
    return RegistryService(
        paths=paths,
        default_active=[],
        normalize_manual_static=lambda row: row,
        runtime_store_factory=cast(Any, _JsonAuthorityRuntime),
    )


def _state(static_row: dict[str, Any]) -> dict[str, list[dict[str, Any]]]:
    return {"active": [dict(PROVIDER_ROW), dict(static_row)], "pending": [], "rejected": []}


def test_protection_covers_a_manual_approve(tmp_path: Path) -> None:
    state = _state(_static_row(approved_by="registry_manual_approve"))

    protected = RegistryService._load_time_safe_demotion_protected_ids(state)

    assert protected == {"static:listing_url:https://studio.example/careers"}


def test_protection_covers_an_automatic_approve(tmp_path: Path) -> None:
    state = _state(_static_row(approved_by="discovery_auto_approve"))

    assert RegistryService._load_time_safe_demotion_protected_ids(state) == {
        "static:listing_url:https://studio.example/careers"
    }


def test_manual_approve_survives_load_time_safe_demote(tmp_path: Path) -> None:
    service = _service(tmp_path)
    state = _state(_static_row(approved_by="registry_manual_approve"))

    demoted = service._apply_safe_conflict_demotions(state)

    assert [row["id"] for row in demoted["active"]] == [
        "greenhouse:slug:studio",
        "static:listing_url:https://studio.example/careers",
    ]
    assert demoted["pending"] == []
    assert service.get_auto_heal_report()["safeAutomation"]["demoted"] == 0


def test_row_without_an_approve_is_still_demoted(tmp_path: Path) -> None:
    service = _service(tmp_path)
    state = _state(_static_row())

    demoted = service._apply_safe_conflict_demotions(state)

    assert [row["id"] for row in demoted["active"]] == ["greenhouse:slug:studio"]
    assert [row["id"] for row in demoted["pending"]] == [
        "static:listing_url:https://studio.example/careers"
    ]
    assert service.get_auto_heal_report()["safeAutomation"]["demoted"] == 1


def test_approve_on_an_already_active_board_host_is_still_demoted(tmp_path: Path) -> None:
    """The Lionbridge case: the same careers host is already served by Teamtailor."""
    service = _service(tmp_path)
    teamtailor_row = {
        "id": "teamtailor:listing_url:https://careers.lionbridge.com/jobs",
        "name": "Lionbridge Games (Teamtailor)",
        "studio": "Lionbridge Games",
        "adapter": "teamtailor",
        "listing_url": "https://careers.lionbridge.com/jobs",
        "registryState": "active",
        "candidateState": "live",
        "jobsFound": 12,
    }
    static_row = {
        "id": "static:listing_url:https://careers.lionbridge.com/jobs/search/search-page-games",
        "name": "Lionbridge Games (Sheet)",
        "studio": "Lionbridge Games",
        "adapter": "static",
        "listing_url": "https://careers.lionbridge.com/jobs/search/search-page-games",
        "pages": ["https://careers.lionbridge.com/jobs/search/search-page-games"],
        "registryState": "active",
        "candidateState": "live",
        "jobsFound": 27,
        "approvedBy": "registry_manual_approve",
        "approvedAt": "2026-12-13T20:00:00+00:00",
    }
    state = {"active": [teamtailor_row, static_row], "pending": [], "rejected": []}

    # The approve is withdrawn from protection: a provider board already serves
    # this host, so the static copy is the weaker row and may be retired.
    assert RegistryService._load_time_safe_demotion_protected_ids(state) == set()
    assert service.get_auto_heal_report()["safeAutomation"]["demoted"] == 0


def test_protection_keeps_a_static_twin_of_another_static_row(tmp_path: Path) -> None:
    """Two static pages on one host are the same page, not a weaker copy."""
    winner = _static_row(approved_by="registry_manual_approve")
    twin = {
        "id": "static:listing_url:https://www.studio.example/careers",
        "name": "Studio Static",
        "studio": "Studio",
        "adapter": "static",
        "listing_url": "https://www.studio.example/careers",
        "registryState": "active",
        "candidateState": "live",
        "jobsFound": 0,
    }
    state = {"active": [winner, twin], "pending": [], "rejected": []}

    assert RegistryService._load_time_safe_demotion_protected_ids(state) == {winner["id"]}


def test_direct_demotion_follows_protected_ids() -> None:
    state = _state(_static_row(approved_by="registry_manual_approve"))
    static_id = "static:listing_url:https://studio.example/careers"

    kept = apply_registry_conflict_safe_demotions(state, {}, protected_ids={static_id})
    retired = apply_registry_conflict_safe_demotions(state, {}, protected_ids=set())

    assert kept["demoted"] == 0
    assert [row["id"] for row in kept["state"]["active"]] == [
        "greenhouse:slug:studio",
        static_id,
    ]
    assert retired["demoted"] == 1
    assert [row["id"] for row in retired["state"]["pending"]] == [static_id]


def test_repeated_demotion_reads_with_a_fixed_stamp_hash_identically() -> None:
    from src.storage.source_registry_runtime import source_registry_state_hash

    state = _state(_static_row(approved_by="registry_manual_approve"))
    static_id = "static:listing_url:https://studio.example/careers"
    first = apply_registry_conflict_safe_demotions(
        state, {}, protected_ids=set(), now="2026-12-24T00:00:00Z"
    )
    second = apply_registry_conflict_safe_demotions(
        state, {}, protected_ids=set(), now="2026-12-24T00:00:00Z"
    )

    assert first["demoted"] == 1
    assert source_registry_state_hash(first["state"]) == source_registry_state_hash(second["state"])
    assert static_id in {row["id"] for row in first["state"]["pending"]}
