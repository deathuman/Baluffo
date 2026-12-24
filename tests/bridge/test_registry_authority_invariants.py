"""SQLite is the only source-registry authority.

No live code path may switch ``sourceRegistry`` to ``json``. A SQLite read or
write failure keeps the mode on ``sqlite``, records a diagnostic, and never
treats the JSON exports as truth. A tampered or missing export is rewritten from
the stored SQLite generation.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any, cast

import pytest

from src.bridge import registry_service as registry_service_module
from src.bridge.registry_service import RegistryPaths, RegistryService
from src.bridge.storage_health import close_storage_stores, get_storage_store
from src.source_registry import load_json_array, save_json_atomic
from src.storage.source_registry_runtime import SourceRegistryRuntimeStore

_ROOT = Path(__file__).resolve().parents[2]
_JSON_FLIP_PATTERN = re.compile(
    r"set_authority_mode\s*\(\s*[\"']sourceRegistry[\"']\s*,\s*[\"']json[\"']",
    re.IGNORECASE | re.DOTALL,
)


def _paths(tmp_path: Path) -> RegistryPaths:
    return RegistryPaths(
        active=tmp_path / "source-registry-active.json",
        pending=tmp_path / "source-registry-pending.json",
        rejected=tmp_path / "source-registry-rejected.json",
    )


def _service(tmp_path: Path) -> RegistryService:
    return RegistryService(
        paths=_paths(tmp_path),
        default_active=[{"id": "a", "name": "Active", "adapter": "static"}],
        normalize_manual_static=lambda row: row,
    )


def test_no_live_source_path_sets_source_registry_authority_to_json() -> None:
    offenders: list[str] = []
    for folder in ("src", "tools", "scripts"):
        for path in sorted((_ROOT / folder).rglob("*.py")):
            if "__pycache__" in path.parts:
                continue
            text = path.read_text(encoding="utf-8")
            if _JSON_FLIP_PATTERN.search(text):
                offenders.append(path.relative_to(_ROOT).as_posix())
    assert offenders == []


def _seed_sqlite(tmp_path: Path) -> RegistryService:
    store = get_storage_store(tmp_path)
    SourceRegistryRuntimeStore(store).replace_state(
        state={
            "active": [{"id": "a", "name": "Active", "adapter": "static"}],
            "pending": [],
            "rejected": [],
        },
        tombstones={"deleted:1": {"sourceId": "deleted:1", "reason": "test"}},
        reason="test_seed",
    )
    service = _service(tmp_path)
    service.load_state()
    assert store.get_authority_modes()["sourceRegistry"] == "sqlite"
    return service


class _FailingReadRuntime:
    def __init__(self) -> None:
        self.mode_calls: list[str] = []
        self.store = self

    def get_authority_modes(self) -> dict[str, str]:
        return {"sourceRegistry": "sqlite"}

    def set_authority_mode(self, surface: str, mode: str, *, reason: str = "") -> None:
        self.mode_calls.append(f"{surface}:{mode}:{reason}")

    def current_generation(self) -> str:
        raise RuntimeError("sqlite read failed")


def test_sqlite_read_failure_returns_unhealthy_state_and_keeps_authority(
    tmp_path: Path,
) -> None:
    runtime = _FailingReadRuntime()
    diagnostics: list[dict[str, Any]] = []
    service = RegistryService(
        paths=_paths(tmp_path),
        default_active=[{"id": "json-default", "name": "JSON", "adapter": "static"}],
        normalize_manual_static=lambda row: row,
        runtime_store_factory=lambda: cast(SourceRegistryRuntimeStore, runtime),
        record_storage_diagnostic=lambda _data_dir, **kwargs: diagnostics.append(dict(kwargs)),
    )

    state = service.load_state()

    assert state == {"active": [], "pending": [], "rejected": []}
    assert runtime.get_authority_modes()["sourceRegistry"] == "sqlite"
    assert runtime.mode_calls == []
    assert any(item["code"] == "source_registry_sqlite_read_failed" for item in diagnostics)


def test_sqlite_write_failure_keeps_authority_and_does_not_write_json_truth(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    try:
        service = _seed_sqlite(tmp_path)
        active_before = load_json_array(_paths(tmp_path).active, [])
        before_mode_calls: list[str] = []
        store = get_storage_store(tmp_path)
        original_set_mode = store.set_authority_mode

        def guarded_set_mode(surface: str, mode: str, *, reason: str = "") -> None:
            before_mode_calls.append(f"{surface}:{mode}:{reason}")
            if surface == "sourceRegistry" and mode == "json":
                raise AssertionError("sourceRegistry must never be set to json")
            original_set_mode(surface, mode, reason=reason)

        monkeypatch.setattr(store, "set_authority_mode", guarded_set_mode)
        monkeypatch.setattr(
            registry_service_module,
            "publish_state_and_export",
            lambda *_args, **_kwargs: (_ for _ in ()).throw(OSError("sqlite write failed")),
        )

        with pytest.raises(OSError, match="sqlite write failed"):
            service.persist_state(
                {
                    "active": [{"id": "new", "name": "New", "adapter": "static"}],
                    "pending": [],
                    "rejected": [],
                }
            )

        assert store.get_authority_modes()["sourceRegistry"] == "sqlite"
        assert before_mode_calls == []
        assert load_json_array(_paths(tmp_path).active, []) == active_before
    finally:
        close_storage_stores()


def test_tampered_export_is_rewritten_and_authority_stays_sqlite(tmp_path: Path) -> None:
    try:
        service = _seed_sqlite(tmp_path)
        save_json_atomic(
            _paths(tmp_path).active,
            [{"id": "tampered", "name": "Tampered", "adapter": "static"}],
        )

        state = service.load_state()

        store = get_storage_store(tmp_path)
        assert store.get_authority_modes()["sourceRegistry"] == "sqlite"
        assert [row["id"] for row in state["active"]] == ["a"]
        assert [row["id"] for row in load_json_array(_paths(tmp_path).active, [])] == ["a"]
    finally:
        close_storage_stores()


def _export_exists(path: Path) -> bool:
    return path.exists() or path.with_name(path.name + ".gz").exists()


def test_missing_export_is_recreated_from_sqlite_authority(tmp_path: Path) -> None:
    try:
        service = _seed_sqlite(tmp_path)
        pending_path = _paths(tmp_path).pending
        assert _export_exists(pending_path)
        for candidate in (
            pending_path,
            pending_path.with_name(pending_path.name + ".gz"),
            pending_path.with_suffix(".jsonl"),
        ):
            if candidate.exists():
                candidate.unlink()

        service.load_state()

        assert _export_exists(pending_path)
        assert load_json_array(pending_path, []) == []
        assert get_storage_store(tmp_path).get_authority_modes()["sourceRegistry"] == "sqlite"
    finally:
        close_storage_stores()
