"""A stored registry must hash identically on every read.

Load-time safe conflict demotion used to stamp ``now_iso()`` while reading, so
two reads of the same SQLite generation produced different rows and different
digests. The digest is now canonical (rows sorted by identity) and demotion
timestamps come from the stored generation or the row itself.
"""

from __future__ import annotations

from pathlib import Path

from src.bridge.registry_conflicts import apply_registry_conflict_safe_demotions
from src.bridge.registry_service import RegistryPaths, RegistryService
from src.source_registry_read_view import time_safe_demotion_protected_ids
from src.storage.baluffo_store import BaluffoStore
from src.storage.source_registry_runtime import (
    SourceRegistryRuntimeStore,
    source_registry_state_hash,
)

PROVIDER = {
    "id": "greenhouse:slug:studio",
    "name": "Studio Provider",
    "studio": "Studio",
    "adapter": "greenhouse",
    "slug": "studio",
    "api_url": "https://boards-api.greenhouse.io/v1/boards/studio/jobs",
    "registryState": "active",
    "candidateState": "live",
    "jobsFound": 4,
    "stateChangedAt": "2026-12-01T00:00:00+00:00",
}
STATIC = {
    "id": "static:listing_url:https://studio.example/careers",
    "name": "Studio Static",
    "studio": "Studio",
    "adapter": "static",
    "listing_url": "https://studio.example/careers",
    "pages": ["https://studio.example/careers"],
    "registryState": "active",
    "candidateState": "live",
    "jobsFound": 0,
    "stateChangedAt": "2026-12-02T00:00:00+00:00",
}


def _service(tmp_path: Path) -> RegistryService:
    return RegistryService(
        paths=RegistryPaths(
            active=tmp_path / "source-registry-active.json",
            pending=tmp_path / "source-registry-pending.json",
            rejected=tmp_path / "source-registry-rejected.json",
        ),
        default_active=[],
        normalize_manual_static=lambda row: row,
    )


def test_repeated_sqlite_reads_of_same_generation_have_same_digest(tmp_path: Path) -> None:
    store = BaluffoStore(tmp_path, defer_maintenance=True)
    try:
        SourceRegistryRuntimeStore(store).replace_state(
            state={"active": [dict(PROVIDER), dict(STATIC)], "pending": [], "rejected": []},
            tombstones={},
            reason="test_seed",
        )
        published_at = SourceRegistryRuntimeStore(store).current_summary()["publishedAt"]
        service = _service(tmp_path)

        first = service.load_state()
        second = service.load_state()

        assert source_registry_state_hash(first) == source_registry_state_hash(second)
        assert first == second
        demoted = next(row for row in first["pending"] if row["id"] == STATIC["id"])
        assert demoted["stateChangedAt"] == published_at
    finally:
        store.close()


def test_demotion_uses_generation_published_at_not_the_read_clock(tmp_path: Path) -> None:
    store = BaluffoStore(tmp_path, defer_maintenance=True)
    try:
        SourceRegistryRuntimeStore(store).replace_state(
            state={"active": [dict(PROVIDER), dict(STATIC)], "pending": [], "rejected": []},
            tombstones={},
            reason="test_seed",
        )
        runtime = SourceRegistryRuntimeStore(store)
        published_at = runtime.current_summary()["publishedAt"]

        state = _service(tmp_path).load_state()

        demoted = next(row for row in state["pending"] if row["id"] == STATIC["id"])
        assert published_at
        assert demoted["stateChangedAt"] == published_at
    finally:
        store.close()


def test_load_time_demotion_falls_back_to_existing_state_changed_at() -> None:
    state = {"active": [dict(PROVIDER), dict(STATIC)], "pending": [], "rejected": []}
    protected = time_safe_demotion_protected_ids(state)
    first = apply_registry_conflict_safe_demotions(state, {}, now="", protected_ids=protected)[
        "state"
    ]
    second = apply_registry_conflict_safe_demotions(state, {}, now="", protected_ids=protected)[
        "state"
    ]

    assert first == second
    demoted = next(row for row in first["pending"] if row["id"] == STATIC["id"])
    assert demoted["stateChangedAt"] == STATIC["stateChangedAt"]
    assert demoted["lastDemotedAt"] == STATIC["stateChangedAt"]


def test_manual_approve_is_still_protected_while_unapproved_is_demoted() -> None:
    manual = {**STATIC, "stateChangedBy": "registry_manual_approve"}
    state = {"active": [dict(PROVIDER), manual], "pending": [], "rejected": []}

    result = apply_registry_conflict_safe_demotions(
        state, {}, now="", protected_ids=time_safe_demotion_protected_ids(state)
    )

    assert result["demoted"] == 0
    assert result["state"]["pending"] == []
