"""A discovery run with auto-approval off still stages pending through the authority."""

from __future__ import annotations

import json
import os
import sqlite3
from pathlib import Path
from typing import Any
from unittest import mock

import pytest

from src.bridge.registry_tombstones import filter_tombstoned_rows
from src.bridge.storage_health import close_storage_stores, get_storage_store
from src.source_discovery import orchestrator_generation
from src.source_discovery.orchestrator_runtime import DiscoveryRunDeps, DiscoveryRunState
from src.source_registry_identity import source_identity
from src.storage.baluffo_store import DEFAULT_DB_NAME, BaluffoStore, BaluffoStoreError
from src.storage.source_registry_runtime import (
    SourceRegistryRuntimeStore,
    source_registry_state_hash,
    source_registry_tombstone_hash,
)

from ._helpers import (
    discovery_config_without_generator_stages,
    discovery_orchestrator,
    override_discovery_runtime,
    sd,
    workspace_tmpdir,
)

_ACTIVE_ROW = {
    "id": "seeded-active",
    "adapter": "static",
    "name": "Seeded Active",
    "careersUrl": "https://seeded.example/careers",
    "jobsFound": 2,
}
_RETIRED_STATIC_PENDING = {
    "id": "static:listing_url:https://authority.example/jobs",
    "adapter": "static",
    "name": "Authority Static",
    "studio": "Authority Static",
    "listing_url": "https://authority.example/jobs",
    "pages": ["https://authority.example/jobs"],
    "registryState": "pending",
    "candidateState": "hidden",
    "hiddenFromDefault": True,
    "pendingReason": "fetch_failure_retire",
    "stateChangedBy": "fetch_failure_retirement",
    "jobsFound": 0,
    "sampleCount": 0,
    "weakSignal": False,
    "lastProbedAt": "2026-12-20T00:00:00+00:00",
}
_STATIC_CANDIDATE = {
    "name": "Authority Static",
    "studio": "Authority Static",
    "adapter": "static",
    "listing_url": "https://authority.example/jobs",
    "pages": ["https://authority.example/jobs"],
    "evidenceScore": 52,
    "evidenceTypes": ["seed_curated"],
}


def _authority_state(root: Path) -> dict[str, list[dict[str, Any]]]:
    with BaluffoStore(root, defer_maintenance=True) as store:
        return SourceRegistryRuntimeStore(store).current_state()


def _authority_tombstones(root: Path) -> dict[str, dict[str, Any]]:
    with BaluffoStore(root, defer_maintenance=True) as store:
        return SourceRegistryRuntimeStore(store).current_tombstones()


def test_run_discovery_with_auto_approval_off_stages_pending_through_sqlite() -> None:
    try:
        with workspace_tmpdir("source-discovery") as root:
            with override_discovery_runtime(
                root,
                studio_seeds=[],
                static_candidates=[_STATIC_CANDIDATE],
            ):
                SourceRegistryRuntimeStore(get_storage_store(root)).replace_state(
                    state={"active": [dict(_ACTIVE_ROW)], "pending": [], "rejected": []},
                    tombstones={},
                    reason="test_seed",
                )

                def fake_fetch(url: str, _timeout: int) -> str:
                    if url == "https://authority.example/jobs":
                        return '<a href="https://authority.example/jobs/role-1">Role</a>'
                    raise RuntimeError(f"unexpected URL: {url}")

                report = sd.run_discovery(
                    timeout_s=5,
                    top_n=0,
                    mode="dynamic",
                    include_web_search=False,
                    discovery_config=_pinned_discovery_config(root),
                    fetcher=fake_fetch,
                )

                assert int(report["summary"]["queuedCandidateCount"]) == 1
                auto_approval = report["runtime"]["autoApproval"]
                assert auto_approval["enabled"] is False
                assert auto_approval["authorityMode"] == "sqlite"
                assert int(auto_approval["approvedCount"]) == 0

                current = _authority_state(root)
                # The seeded active row survives the publish and the candidate is
                # staged as pending rather than promoted.
                assert [source_identity(row) for row in current["active"]] == ["seeded-active"]
                assert [str(row.get("name")) for row in current["pending"]] == ["Authority Static"]
                assert current["pending"][0]["pendingReason"] == "auto_approval_disabled"
    finally:
        close_storage_stores()


def test_healthy_static_candidate_is_approved_in_the_same_discovery_run() -> None:
    try:
        with workspace_tmpdir("source-discovery") as root:
            with override_discovery_runtime(
                root,
                studio_seeds=[],
                static_candidates=[_STATIC_CANDIDATE],
            ):
                SourceRegistryRuntimeStore(get_storage_store(root)).replace_state(
                    state={
                        "active": [dict(_ACTIVE_ROW)],
                        "pending": [dict(_RETIRED_STATIC_PENDING)],
                        "rejected": [],
                    },
                    tombstones={},
                    reason="test_seed",
                )

                def fake_fetch(url: str, _timeout: int) -> str:
                    if url == "https://authority.example/jobs":
                        return '<a href="https://authority.example/jobs/role-1">Role</a>'
                    raise RuntimeError(f"unexpected URL: {url}")

                report = sd.run_discovery(
                    timeout_s=5,
                    top_n=0,
                    mode="dynamic",
                    include_web_search=False,
                    discovery_config=_pinned_discovery_config(
                        root, autoApproveHealthyPendingOnComplete=True
                    ),
                    fetcher=fake_fetch,
                )

                assert report["runtime"]["autoApproval"]["approvedCount"] == 1
                assert report["runtime"]["autoApproval"]["authorityMode"] == "sqlite"
                current = _authority_state(root)
                assert source_identity(_RETIRED_STATIC_PENDING) in {
                    source_identity(row) for row in current["active"]
                }
                assert source_identity(_RETIRED_STATIC_PENDING) not in {
                    source_identity(row) for row in current["pending"]
                }
    finally:
        close_storage_stores()


def test_failed_authority_publish_carries_pending_rows_for_bridge_restage() -> None:
    try:
        with workspace_tmpdir("source-discovery") as root:
            with override_discovery_runtime(
                root,
                studio_seeds=[],
                static_candidates=[_STATIC_CANDIDATE],
            ) as paths:
                SourceRegistryRuntimeStore(get_storage_store(root)).replace_state(
                    state={"active": [dict(_ACTIVE_ROW)], "pending": [], "rejected": []},
                    tombstones={},
                    reason="test_seed",
                )

                def fake_fetch(url: str, _timeout: int) -> str:
                    if url == "https://authority.example/jobs":
                        return '<a href="https://authority.example/jobs/role-1">Role</a>'
                    raise RuntimeError(f"unexpected URL: {url}")

                def fail_after_staging(**_kwargs: Any) -> None:
                    staged = json.loads(paths.discovery_report_path.read_text(encoding="utf-8"))[
                        "runtime"
                    ]["registryFinalization"]
                    assert staged["status"] == "running"
                    assert [row["name"] for row in staged["pendingRows"]] == ["Authority Static"]
                    raise ValueError("authority unavailable")

                with mock.patch.object(
                    discovery_orchestrator,
                    "apply_discovery_approval_to_authority",
                    side_effect=fail_after_staging,
                ):
                    report = sd.run_discovery(
                        timeout_s=5,
                        top_n=0,
                        mode="dynamic",
                        include_web_search=False,
                        discovery_config=_pinned_discovery_config(root),
                        fetcher=fake_fetch,
                    )

                finalization = report["runtime"]["registryFinalization"]
                assert finalization["status"] == "failed"
                assert finalization["error"] == "authority unavailable"
                assert [row["name"] for row in finalization["pendingRows"]] == ["Authority Static"]
                # The failed publish leaves the authority untouched; the bridge
                # retries from the rows carried in the report.
                current = _authority_state(root)
                assert [row["name"] for row in current["pending"]] == []
    finally:
        close_storage_stores()


def test_normal_publish_reports_the_pending_merge_audit() -> None:
    """The terminal report carries the merge audit on the success path too."""
    try:
        with workspace_tmpdir("source-discovery") as root:
            with override_discovery_runtime(
                root,
                studio_seeds=[],
                static_candidates=[_STATIC_CANDIDATE],
            ):

                def fake_fetch(url: str, _timeout: int) -> str:
                    if url == "https://authority.example/jobs":
                        return '<a href="https://authority.example/jobs/role-1">Role</a>'
                    raise RuntimeError(f"unexpected URL: {url}")

                def fake_apply(**kwargs: Any) -> tuple[dict[str, list[dict[str, Any]]], int, str]:
                    kwargs["merge_audit"]["rowsDroppedPlaced"] = 1
                    return {"active": [], "pending": [], "rejected": []}, 0, "sqlite"

                with mock.patch.object(
                    discovery_orchestrator,
                    "apply_discovery_approval_to_authority",
                    side_effect=fake_apply,
                ):
                    report = sd.run_discovery(
                        timeout_s=5,
                        top_n=0,
                        mode="dynamic",
                        include_web_search=False,
                        discovery_config=_pinned_discovery_config(root),
                        fetcher=fake_fetch,
                    )

                finalization = report["runtime"]["registryFinalization"]
                assert finalization["status"] == "completed"
                assert finalization["pendingMergeAudit"] == {"rowsDroppedPlaced": 1}
                assert "pendingRows" not in finalization
    finally:
        close_storage_stores()


def _ids(rows: list[dict[str, Any]]) -> list[str]:
    return [source_identity(row) for row in rows]


def _raw_storage_state(state: DiscoveryRunState) -> dict[str, list[dict[str, Any]]]:
    raw = state.registry_storage_state
    assert isinstance(raw, dict)
    return raw


def _example_row(key: str, registry_state: str = "active") -> dict[str, Any]:
    url = f"https://{key}.example/jobs"
    name = key.replace("-", " ").title()
    return {
        "id": f"static:listing_url:{url}",
        "adapter": "static",
        "name": name,
        "studio": name,
        "listing_url": url,
        "pages": [url],
        "registryState": registry_state,
    }


def _other_row(row_id: str, registry_state: str = "active") -> dict[str, Any]:
    return {
        "id": row_id,
        "adapter": "static",
        "name": row_id,
        "careersUrl": f"https://{row_id}.example/careers",
        "registryState": registry_state,
    }


def _tombstone_for(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "sourceId": source_identity(row),
        "deletedAt": "2026-12-20T00:00:00+00:00",
        "deletedBy": "registry_manual_delete",
        "reason": "registry_delete",
        "bucket": "active",
    }


def _write_export_state(
    paths: Any,
    *,
    active: list[dict[str, Any]],
    pending: list[dict[str, Any]],
    rejected: list[dict[str, Any]],
    tombstones: dict[str, dict[str, Any]] | None = None,
) -> None:
    paths.active_path.write_text(json.dumps(active, ensure_ascii=False), encoding="utf-8")
    paths.pending_path.write_text(json.dumps(pending, ensure_ascii=False), encoding="utf-8")
    paths.rejected_path.write_text(json.dumps(rejected, ensure_ascii=False), encoding="utf-8")
    tombstone_path = paths.active_path.with_name("source-registry-tombstones.json")
    tombstone_path.write_text(json.dumps(tombstones or {}), encoding="utf-8")


def _write_divergent_exports(
    paths: Any, *, false_tombstone_for: dict[str, Any] | None = None
) -> None:
    stale = _example_row("stale-export")
    stale_pending = _example_row("stale-export-pending", "pending")
    tombstones = (
        {source_identity(false_tombstone_for): _tombstone_for(false_tombstone_for)}
        if false_tombstone_for is not None
        else {}
    )
    _write_export_state(
        paths, active=[stale], pending=[stale_pending], rejected=[], tombstones=tombstones
    )


def _prepare_deps(paths: Any) -> DiscoveryRunDeps:
    return DiscoveryRunDeps(
        timeout_s=5,
        top_n=0,
        preset_name="default",
        mode="dynamic",
        include_web_search=False,
        effective_config={},
        thresholds={},
        run_id="prepare-registry",
        started_at="2026-12-26T00:00:00+00:00",
        run_started_mono=0.0,
        fetcher=None,
        top_cap_bypassed=True,
        sheet_static_probe_cap_bypassed=True,
        queue_domain_cap=10,
        queue_adapter_caps={},
        url_patch_manifest_path=paths.url_patch_manifest_path,
        url_patch_manifest_enabled=False,
    )


def _prepare_registry(
    paths: Any,
) -> tuple[DiscoveryRunState, set[str], set[str], set[str]]:
    orchestrator = mock.Mock()
    orchestrator.emit_log.side_effect = lambda *_args, **_kwargs: None
    state = DiscoveryRunState()
    stage_enabled, seen_ids, seen_domains, seen_aliases = (
        orchestrator_generation._prepare_runtime_registry(
            orchestrator=orchestrator, deps=_prepare_deps(paths), state=state
        )
    )
    assert stage_enabled["curatedSeed"] is True
    return state, seen_ids, seen_domains, seen_aliases


def _pinned_discovery_config(root: Path, **overrides: Any) -> dict[str, Any]:
    toggles = dict.fromkeys(
        (
            "sheetDirectory",
            "providerPatterns",
            "seedCareersScan",
            "gamesmap",
            "gameprog",
            "gamedevmap",
            "webSearch",
        ),
        False,
    )
    toggles["curatedSeed"] = True
    config_overrides: dict[str, Any] = {
        "autoApproveHealthyPendingOnComplete": False,
        "stageToggles": toggles,
    }
    config_overrides.update(overrides)
    config = discovery_config_without_generator_stages(**config_overrides)
    for section, filename in (
        ("sheetDirectory", "sheet-directory-discovery-audit.json"),
        ("webSearch", "web-search-discovery-audit.json"),
        ("gamesmap", "gamesmap-discovery-audit.json"),
        ("gameprog", "gameprog-discovery-audit.json"),
    ):
        config[section] = {
            **(config.get(section) or {}),
            "enabled": False,
            "activeAuditPath": str(root / filename),
        }
    return config


def _db_identity(root: Path) -> tuple[str, str, str, str]:
    with BaluffoStore(root, defer_maintenance=True) as store:
        runtime = SourceRegistryRuntimeStore(store)
        generation = runtime.current_generation()
        return (
            str(store.get_authority_modes().get("sourceRegistry") or ""),
            generation,
            source_registry_state_hash(runtime.state_for_generation(generation)),
            source_registry_tombstone_hash(runtime.tombstones_for_generation(generation)),
        )


def _published_generation(data_dir: Path) -> str:
    connection = sqlite3.connect(f"{(data_dir / DEFAULT_DB_NAME).as_uri()}?mode=ro", uri=True)
    try:
        row = connection.execute(
            "SELECT current_generation FROM source_registry_state WHERE id = 1"
        ).fetchone()
    finally:
        connection.close()
    return str(row[0] or "").strip() if row else ""


def _copy_database(source_dir: Path, target_dir: Path) -> None:
    target_dir.mkdir(parents=True, exist_ok=True)
    source_connection = sqlite3.connect(
        f"{(source_dir / DEFAULT_DB_NAME).as_uri()}?mode=ro", uri=True
    )
    target_connection = sqlite3.connect(target_dir / DEFAULT_DB_NAME)
    try:
        source_connection.backup(target_connection)
    finally:
        target_connection.close()
        source_connection.close()


def _assert_registry_snapshot_matches_generation(root: Path, state: DiscoveryRunState) -> None:
    with BaluffoStore(root, defer_maintenance=True) as store:
        runtime = SourceRegistryRuntimeStore(store)
        mode = str(store.get_authority_modes().get("sourceRegistry") or "")
        generation = runtime.current_generation()
        raw = runtime.state_for_generation(generation)
        tombstones = runtime.tombstones_for_generation(generation)
    assert mode == "sqlite" and generation
    assert state.registry_storage_state == raw
    assert state.tombstones == tombstones
    assert state.registry_storage_signature is None
    for bucket, attribute in (
        ("active", "active"),
        ("pending", "pending_existing"),
        ("rejected", "rejected"),
    ):
        expected = filter_tombstoned_rows(raw[bucket], tombstones)
        assert _ids(getattr(state, attribute)) == _ids(expected)


def test_prepare_runtime_registry_reads_sqlite_over_stale_exports() -> None:
    with workspace_tmpdir("source-discovery") as root:
        with override_discovery_runtime(root, studio_seeds=[], static_candidates=[]) as paths:
            with BaluffoStore(root, defer_maintenance=True) as store:
                SourceRegistryRuntimeStore(store).replace_state(
                    state={
                        "active": [dict(_ACTIVE_ROW)],
                        "pending": [_other_row("sqlite-pending", "pending")],
                        "rejected": [_other_row("sqlite-rejected", "rejected")],
                    },
                    tombstones={},
                    reason="sqlite-authority",
                )
            _write_export_state(
                paths,
                active=[_other_row("stale-active")],
                pending=[_example_row("stale-pending", "pending")],
                rejected=[],
                tombstones={source_identity(_ACTIVE_ROW): _tombstone_for(_ACTIVE_ROW)},
            )

            state, seen_ids, seen_domains, seen_aliases = _prepare_registry(paths)

            assert _ids(state.active) == ["seeded-active"]
            assert _ids(state.pending_existing) == ["sqlite-pending"]
            assert _ids(state.rejected) == ["sqlite-rejected"]
            assert _ids(_raw_storage_state(state)["active"]) == ["seeded-active"]
            assert state.registry_storage_signature is None
            assert state.tombstones == {}
            assert seen_ids == {"seeded-active", "sqlite-rejected"}
            assert set(_ids(state.ranking_registry_rows)) == {"seeded-active", "sqlite-pending"}
            assert all("stale" not in value for value in seen_domains)
            assert not any("stale" in alias for alias in seen_aliases)


def test_prepare_runtime_registry_filters_sqlite_only_tombstones() -> None:
    with workspace_tmpdir("source-discovery") as root:
        with override_discovery_runtime(root, studio_seeds=[], static_candidates=[]) as paths:
            keep = _example_row("keep")
            tomb_active = _example_row("deleted-active")
            tomb_pending = _example_row("deleted-pending", "pending")
            tomb_rejected = _example_row("deleted-rejected", "rejected")
            tombstones = {
                source_identity(row): _tombstone_for(row)
                for row in (tomb_active, tomb_pending, tomb_rejected)
            }
            with BaluffoStore(root, defer_maintenance=True) as store:
                SourceRegistryRuntimeStore(store).replace_state(
                    state={
                        "active": [keep, tomb_active],
                        "pending": [tomb_pending],
                        "rejected": [tomb_rejected],
                    },
                    tombstones=tombstones,
                    reason="sqlite-tombstones",
                )
            paths.discovery_candidates_path.write_text(
                json.dumps([dict(keep), dict(tomb_active)], ensure_ascii=False),
                encoding="utf-8",
            )

            state, seen_ids, seen_domains, seen_aliases = _prepare_registry(paths)

            assert _ids(state.active) == [source_identity(keep)]
            assert state.pending_existing == [] and state.rejected == []
            raw = _raw_storage_state(state)
            assert _ids(raw["active"]) == [source_identity(keep), source_identity(tomb_active)]
            assert _ids(raw["pending"]) == [source_identity(tomb_pending)]
            assert _ids(raw["rejected"]) == [source_identity(tomb_rejected)]
            assert _ids(state.ranking_registry_rows) == [source_identity(keep)]
            assert set(state.tombstones) == set(tombstones)
            assert seen_ids == {source_identity(keep)}
            assert all("deleted" not in value for value in seen_domains)
            assert not any("deleted" in alias for alias in seen_aliases)
            assert source_identity(tomb_active) not in state.prior_review_candidates_by_id
            assert source_identity(keep) in state.prior_review_candidates_by_id


def test_prepare_runtime_registry_reads_sqlite_when_exports_are_deleted() -> None:
    with workspace_tmpdir("source-discovery") as root:
        with override_discovery_runtime(root, studio_seeds=[], static_candidates=[]) as paths:
            deleted_row = _example_row("deleted")
            tombstones = {source_identity(deleted_row): _tombstone_for(deleted_row)}
            with BaluffoStore(root, defer_maintenance=True) as store:
                SourceRegistryRuntimeStore(store).replace_state(
                    state={
                        "active": [dict(_ACTIVE_ROW), deleted_row],
                        "pending": [_other_row("sqlite-pending", "pending")],
                        "rejected": [],
                    },
                    tombstones=tombstones,
                    reason="sqlite-deleted-exports",
                )
            _write_export_state(
                paths,
                active=[_other_row("stale-active")],
                pending=[],
                rejected=[],
                tombstones={},
            )
            export_paths = (
                paths.active_path,
                paths.pending_path,
                paths.rejected_path,
                paths.active_path.with_name("source-registry-tombstones.json"),
            )
            for path in export_paths:
                path.unlink()

            state, *_ = _prepare_registry(paths)

            assert _ids(state.active) == ["seeded-active"]
            assert _ids(state.pending_existing) == ["sqlite-pending"]
            assert state.tombstones == tombstones
            assert state.registry_storage_signature is None
            assert not any(path.exists() for path in export_paths)


def test_prepare_runtime_registry_without_database_keeps_file_authority() -> None:
    with workspace_tmpdir("source-discovery") as root:
        with override_discovery_runtime(root, studio_seeds=[], static_candidates=[]) as paths:
            keep = _example_row("file-keep")
            deleted = _example_row("file-deleted")
            pending = _example_row("file-pending", "pending")
            _write_export_state(
                paths,
                active=[keep, deleted],
                pending=[pending],
                rejected=[],
                tombstones={source_identity(deleted): _tombstone_for(deleted)},
            )
            paths.discovery_candidates_path.write_text(
                json.dumps([dict(keep), dict(deleted)], ensure_ascii=False),
                encoding="utf-8",
            )

            state, seen_ids, *_ = _prepare_registry(paths)

            assert _ids(state.active) == [source_identity(keep)]
            assert _ids(state.pending_existing) == [source_identity(pending)]
            assert state.rejected == []
            assert _ids(_raw_storage_state(state)["active"]) == _ids([keep, deleted])
            assert source_identity(deleted) in state.tombstones
            assert state.registry_storage_signature is not None
            assert seen_ids == {source_identity(keep)}
            assert source_identity(deleted) not in state.prior_review_candidates_by_id
            assert source_identity(keep) in state.prior_review_candidates_by_id
            assert not any(path.name.startswith(DEFAULT_DB_NAME) for path in root.iterdir())


def test_prepare_runtime_registry_refuses_missing_sqlite_generation() -> None:
    with workspace_tmpdir("source-discovery") as root:
        with override_discovery_runtime(root, studio_seeds=[], static_candidates=[]) as paths:
            with BaluffoStore(root, defer_maintenance=True) as store:
                assert SourceRegistryRuntimeStore(store).current_generation() == ""
            _write_export_state(
                paths, active=[_example_row("drifted")], pending=[], rejected=[], tombstones={}
            )
            with pytest.raises(BaluffoStoreError, match="no published generation"):
                _prepare_registry(paths)
            assert paths.active_path.exists()


def test_prepare_registry_uses_published_generation(tmp_path: Path) -> None:
    proof_input = os.environ.get("BALUFFO_PROOF_INPUT")
    if proof_input:
        source_dir = Path(proof_input).expanduser().resolve()
        assert source_dir.is_dir()
        assert (source_dir / DEFAULT_DB_NAME).is_file()
        assert _published_generation(source_dir)
        root = tmp_path / "proof-input-copy"
        _copy_database(source_dir, root)
        with override_discovery_runtime(root, studio_seeds=[], static_candidates=[]) as paths:
            before = _db_identity(root)
            assert before[0] == "sqlite" and before[1]
            state, *_ = _prepare_registry(paths)
            _assert_registry_snapshot_matches_generation(root, state)
            target = state.pending_existing[0] if state.pending_existing else state.active[0]
            target_id = source_identity(target)
            _write_divergent_exports(paths, false_tombstone_for=target)
            again, *_ = _prepare_registry(paths)
            _assert_registry_snapshot_matches_generation(root, again)
            assert target_id not in again.tombstones
            assert target_id in set(_ids([*again.active, *again.pending_existing, *again.rejected]))
            assert _db_identity(root) == before
        return

    root = tmp_path / "fixture-data"
    root.mkdir()
    keep = _example_row("published-keep")
    deleted = _example_row("published-delete")
    pending = _example_row("published-pending", "pending")
    rejected = _example_row("published-rejected", "rejected")
    tombstones = {
        source_identity(deleted): _tombstone_for(deleted),
        "deleted:sqlite-history": {
            "sourceId": "deleted:sqlite-history",
            "deletedAt": "2026-12-20T00:00:00+00:00",
            "deletedBy": "registry_manual_delete",
            "reason": "registry_delete",
            "bucket": "pending",
        },
    }
    with BaluffoStore(root, defer_maintenance=True) as store:
        SourceRegistryRuntimeStore(store).replace_state(
            state={
                "active": [keep, deleted],
                "pending": [pending],
                "rejected": [rejected],
            },
            tombstones=tombstones,
            reason="published-generation",
        )
    with override_discovery_runtime(root, studio_seeds=[], static_candidates=[]) as paths:
        before = _db_identity(root)
        assert before[0] == "sqlite" and before[1]
        state, *_ = _prepare_registry(paths)
        _assert_registry_snapshot_matches_generation(root, state)
        assert _ids(state.active) == [source_identity(keep)]
        assert _ids(state.pending_existing) == [source_identity(pending)]
        assert _ids(state.rejected) == [source_identity(rejected)]
        _write_divergent_exports(paths, false_tombstone_for=pending)
        again, *_ = _prepare_registry(paths)
        _assert_registry_snapshot_matches_generation(root, again)
        assert source_identity(pending) not in again.tombstones
        assert source_identity(pending) in set(_ids(again.pending_existing))
        assert _db_identity(root) == before


def test_sqlite_only_tombstone_blocks_rediscovered_board() -> None:
    try:
        with workspace_tmpdir("source-discovery") as root:
            with override_discovery_runtime(
                root, studio_seeds=[], static_candidates=[_STATIC_CANDIDATE]
            ):
                target_id = source_identity(_STATIC_CANDIDATE)
                tombstone = {
                    "sourceId": target_id,
                    "deletedAt": "2026-12-20T00:00:00+00:00",
                    "deletedBy": "registry_manual_delete",
                    "reason": "registry_delete",
                    "bucket": "pending",
                }
                with BaluffoStore(root, defer_maintenance=True) as store:
                    SourceRegistryRuntimeStore(store).replace_state(
                        state={
                            "active": [dict(_ACTIVE_ROW)],
                            "pending": [],
                            "rejected": [],
                        },
                        tombstones={target_id: tombstone},
                        reason="sqlite-only-tombstone",
                    )

                def fake_fetch(url: str, _timeout: int) -> str:
                    raise AssertionError(f"tombstoned board must not be probed: {url}")

                report = sd.run_discovery(
                    timeout_s=5,
                    top_n=0,
                    mode="dynamic",
                    include_web_search=False,
                    discovery_config=_pinned_discovery_config(root),
                    fetcher=fake_fetch,
                )

                assert report["candidates"] == []
                assert report["summary"]["queuedCandidateCount"] == 0
                current = _authority_state(root)
                assert _ids(current["active"]) == ["seeded-active"]
                assert current["pending"] == [] and current["rejected"] == []
                assert target_id in {key.lower() for key in _authority_tombstones(root)}
    finally:
        close_storage_stores()


def test_concurrent_publish_survives_sqlite_discovery_finalization() -> None:
    try:
        with workspace_tmpdir("source-discovery") as root:
            with override_discovery_runtime(
                root, studio_seeds=[], static_candidates=[_STATIC_CANDIDATE]
            ):
                with BaluffoStore(root, defer_maintenance=True) as store:
                    SourceRegistryRuntimeStore(store).replace_state(
                        state={"active": [dict(_ACTIVE_ROW)], "pending": [], "rejected": []},
                        tombstones={},
                        reason="seed",
                    )
                published = {"done": False}

                def fake_fetch(url: str, _timeout: int) -> str:
                    if not published["done"]:
                        published["done"] = True
                        with BaluffoStore(root, defer_maintenance=True) as store:
                            SourceRegistryRuntimeStore(store).replace_state(
                                state={
                                    "active": [dict(_ACTIVE_ROW), _other_row("concurrent-active")],
                                    "pending": [],
                                    "rejected": [],
                                },
                                tombstones={},
                                reason="concurrent-publish",
                            )
                    if url == "https://authority.example/jobs":
                        return '<a href="https://authority.example/jobs/role-1">Role</a>'
                    raise RuntimeError(f"unexpected URL: {url}")

                real_apply = discovery_orchestrator.apply_discovery_approval_to_authority
                seen_kwargs: dict[str, Any] = {}

                def capture_apply(**kwargs: Any) -> Any:
                    seen_kwargs.update(kwargs)
                    return real_apply(**kwargs)

                with mock.patch.object(
                    discovery_orchestrator,
                    "apply_discovery_approval_to_authority",
                    side_effect=capture_apply,
                ):
                    report = sd.run_discovery(
                        timeout_s=5,
                        top_n=0,
                        mode="dynamic",
                        include_web_search=False,
                        discovery_config=_pinned_discovery_config(root),
                        fetcher=fake_fetch,
                    )

                assert report["runtime"]["autoApproval"]["authorityMode"] == "sqlite"
                assert "current_state" not in seen_kwargs
                assert "current_state_signature" not in seen_kwargs
                current = _authority_state(root)
                assert {"seeded-active", "concurrent-active"} <= set(_ids(current["active"]))
                assert [row["name"] for row in current["pending"]] == ["Authority Static"]
    finally:
        close_storage_stores()
