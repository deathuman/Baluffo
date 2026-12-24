"""Registry reads stay reads, and a corrupt live file is quarantined, not overwritten.

`load_state()` used to persist normalization whenever a read changed the state: a
read-modify-write with no lock, which could replace a mutation that landed between
the read and the write. And the forgiving loader made a corrupt live file
indistinguishable from a fresh install, so the default-seeding path overwrote the
operator's registry without a trace.
"""

from __future__ import annotations

import json
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from src.bridge import registry_service as registry_service_module
from src.bridge.registry_service import RegistryPaths, RegistryService
from src.source_registry import SourceRegistryCorruptError


def _write_json(path: Path, payload: object) -> None:
    path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")


def _paths(tmp_path: Path) -> RegistryPaths:
    return RegistryPaths(
        active=tmp_path / "source-registry-active.json",
        pending=tmp_path / "source-registry-pending.json",
        rejected=tmp_path / "source-registry-rejected.json",
    )


class _JsonAuthorityStore:
    """A runtime-store stub pinned to JSON authority (no SQLite in these tests)."""

    def __init__(self) -> None:
        self.store = SimpleNamespace(
            get_authority_modes=lambda: {"sourceRegistry": "json"},
            set_authority_mode=lambda *_args, **_kwargs: None,
        )


def _service(
    paths: RegistryPaths,
    *,
    default_active: list[dict[str, Any]] | None = None,
    diagnostics: list[tuple[str, bool, str, dict[str, Any]]] | None = None,
) -> RegistryService:
    def record(
        _data_dir: Any,
        *,
        surface: str,
        code: str,
        ok: bool,
        message: str,
        details: Any,
    ) -> None:
        del surface
        if diagnostics is not None:
            diagnostics.append((code, ok, message, details))

    return RegistryService(
        paths=paths,
        default_active=default_active or [],
        normalize_manual_static=lambda row: row,
        runtime_store_factory=cast(Any, _JsonAuthorityStore),
        record_storage_diagnostic=record,
    )


def test_load_state_reports_normalization_without_rewriting_the_files(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    duplicate_id = "greenhouse:slug:guerrilla-games"
    active_row = {
        "id": duplicate_id,
        "name": "Guerrilla Games",
        "adapter": "greenhouse",
        "slug": "guerrilla-games",
        "registryState": "active",
        "stateChangedAt": "2026-05-01T00:00:00+00:00",
        "stateChangedBy": "test",
    }
    pending_row = {
        **active_row,
        "registryState": "pending",
        "pendingReason": "discovery_candidate",
        "stateChangedAt": "2026-05-02T00:00:00+00:00",
    }
    _write_json(paths.active, [active_row])
    _write_json(paths.pending, [pending_row])
    _write_json(paths.rejected, [])
    active_before = paths.active.read_text(encoding="utf-8")
    pending_before = paths.pending.read_text(encoding="utf-8")

    state = _service(paths).load_state()

    assert [row["id"] for row in state["active"]] == [duplicate_id]
    assert state["pending"] == []
    # The read reports the normalized view; persisting it belongs to the next mutation.
    assert paths.active.read_text(encoding="utf-8") == active_before
    assert paths.pending.read_text(encoding="utf-8") == pending_before


def test_first_install_seeding_takes_the_registry_write_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    paths = _paths(tmp_path)
    default_row = {"id": "static:example.com", "name": "Example", "adapter": "static"}
    held: list[Path] = []

    @contextmanager
    def recording_lock(data_dir: Any, *, timeout_s: float | None = None) -> Any:
        del timeout_s
        held.append(Path(data_dir))
        yield

    monkeypatch.setattr(registry_service_module, "source_registry_write_lock", recording_lock)

    active = _service(paths, default_active=[default_row]).ensure_active_registry()

    assert [row["id"] for row in active] == ["static:example.com"]
    assert held == [tmp_path]


def test_a_corrupt_active_registry_is_quarantined_before_defaults_are_seeded(
    tmp_path: Path,
) -> None:
    paths = _paths(tmp_path)
    paths.active.write_text("{not json", encoding="utf-8")
    diagnostics: list[tuple[str, bool, str, dict[str, Any]]] = []
    default_row = {"id": "static:example.com", "name": "Example", "adapter": "static"}

    active = _service(
        paths,
        default_active=[default_row],
        diagnostics=diagnostics,
    ).ensure_active_registry()

    assert [row["id"] for row in active] == ["static:example.com"]
    quarantine = tmp_path / "source-registry-quarantine"
    quarantined = [path.read_text(encoding="utf-8") for path in quarantine.iterdir()]
    assert "{not json" in quarantined
    assert [code for code, _ok, _message, _details in diagnostics] == [
        "source_registry_active_corrupt"
    ]
    assert diagnostics[0][1] is False


def test_an_intentionally_empty_active_registry_is_not_reseeded(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    _write_json(paths.active, [])
    _write_json(paths.pending, [])
    _write_json(paths.rejected, [])
    default_row = {"id": "static:example.com", "name": "Example", "adapter": "static"}

    active = _service(paths, default_active=[default_row]).ensure_active_registry()

    assert active == []
    assert json.loads(paths.active.read_text(encoding="utf-8")) == []


def test_persisting_state_quarantines_a_corrupt_pending_file(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    _write_json(paths.active, [])
    paths.pending.write_text('{"not": "an array"}', encoding="utf-8")
    _write_json(paths.rejected, [])
    diagnostics: list[tuple[str, bool, str, dict[str, Any]]] = []

    state = _service(paths, diagnostics=diagnostics).persist_state(
        {"active": [], "pending": [], "rejected": []}
    )

    assert state["pending"] == []
    quarantine = tmp_path / "source-registry-quarantine"
    assert any(
        path.read_text(encoding="utf-8") == '{"not": "an array"}' for path in quarantine.iterdir()
    )
    assert "source_registry_state_corrupt" in [
        code for code, _ok, _message, _details in diagnostics
    ]


def test_quarantining_a_corrupt_pending_file_keeps_the_shared_metadata(tmp_path: Path) -> None:
    """The lean metadata sidecar describes the active bucket, which is still healthy."""
    paths = _paths(tmp_path)
    _write_json(paths.active, [])
    paths.pending.write_text('{"not": "an array"}', encoding="utf-8")
    _write_json(paths.rejected, [])
    metadata = tmp_path / "source-registry-metadata.json.gz"
    metadata.write_bytes(b"shared-metadata")

    _service(paths).persist_state({"active": [], "pending": [], "rejected": []})

    assert metadata.exists()
    quarantine = tmp_path / "source-registry-quarantine"
    quarantined = [path.name for path in quarantine.iterdir()] if quarantine.exists() else []
    assert not any(name.startswith("source-registry-metadata.json.gz.") for name in quarantined)


def test_a_registry_that_turns_corrupt_during_seeding_is_quarantined(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The inner re-check must not return the forgiving loader's `[]` fallback."""
    paths = _paths(tmp_path)
    paths.active.write_text("{not json", encoding="utf-8")
    default_row = {"id": "static:example.com", "name": "Example", "adapter": "static"}
    corrupt = sorted(registry_service_module.REGISTRY_CORRUPT_READ_STATUSES)[0]
    absent = registry_service_module.REGISTRY_ABSENT_READ_STATUS
    calls = {"count": 0}

    def fake_load(_path: Any, default: Any = None) -> tuple[list[Any], str]:
        calls["count"] += 1
        if calls["count"] == 1:
            return [], absent
        if calls["count"] == 2:
            return [], corrupt
        return list(default or []), "ok"

    monkeypatch.setattr(registry_service_module, "load_json_array_with_status", fake_load)

    active = _service(paths, default_active=[default_row]).ensure_active_registry()

    assert [row["id"] for row in active] == ["static:example.com"]
    quarantine = tmp_path / "source-registry-quarantine"
    assert any(path.read_text(encoding="utf-8") == "{not json" for path in quarantine.iterdir())


def test_a_corrupt_metadata_sidecar_is_quarantined_with_the_base(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    row = {"id": "static:example.com", "name": "Example", "adapter": "static"}
    _write_json(paths.active, [row])
    _write_json(paths.pending, [])
    _write_json(paths.rejected, [])
    (tmp_path / "source-registry-metadata.json.gz").write_bytes(b"not-a-gzip-stream")

    active = _service(paths, default_active=[row]).ensure_active_registry()

    assert [entry["id"] for entry in active] == ["static:example.com"]
    quarantine = tmp_path / "source-registry-quarantine"
    quarantined = [path.name for path in quarantine.iterdir()]
    assert any(name.startswith("source-registry-active.json.") for name in quarantined)
    assert any(name.startswith("source-registry-metadata.json.gz.") for name in quarantined)


def test_a_corrupt_registry_that_cannot_be_quarantined_is_not_overwritten(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    paths = _paths(tmp_path)
    paths.active.write_text("{not json", encoding="utf-8")

    def fail_to_quarantine(*_args: Any, **_kwargs: Any) -> None:
        raise OSError("locked")

    monkeypatch.setattr(registry_service_module, "quarantine_registry_storage", fail_to_quarantine)

    with pytest.raises(SourceRegistryCorruptError, match="could not be quarantined"):
        _service(paths).ensure_active_registry()

    assert paths.active.read_text(encoding="utf-8") == "{not json"


def test_authority_loader_returns_only_the_current_generation(tmp_path: Path) -> None:
    from src.source_registry_publish import load_registry_state_from_authority
    from src.storage.baluffo_store import BaluffoStore
    from src.storage.source_registry_runtime import SourceRegistryRuntimeStore

    with BaluffoStore(tmp_path, defer_maintenance=True) as store:
        runtime = SourceRegistryRuntimeStore(store)
        runtime.replace_state(
            state={"active": [{"id": "old"}], "pending": [], "rejected": []},
            tombstones={},
            reason="old",
        )
        runtime.replace_state(
            state={"active": [{"id": "current"}], "pending": [], "rejected": []},
            tombstones={},
            reason="new",
        )
        store.set_authority_mode("sourceRegistry", "sqlite", reason="test")

    state, authority = load_registry_state_from_authority(tmp_path)

    assert authority == "sqlite"
    assert [row["id"] for row in state["active"]] == ["current"]
