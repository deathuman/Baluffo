"""The tombstone clear is a normal, tested registry write.

The tool must clear exactly the named tombstones through the same service the
app uses, keep the other tombstones, and survive a second run without a write.
These tests cover the JSON ledger and a real SQLite generation.
"""

from __future__ import annotations

import json
from pathlib import Path

from src.bridge.registry_service import RegistryPaths, RegistryService
from src.bridge.registry_tombstones import load_tombstones
from src.bridge.storage_health import close_storage_stores, get_storage_store
from src.storage.source_registry_runtime import SourceRegistryRuntimeStore
from tools import source_registry_tombstone_clear as tool

A_ID = "static:listing_url:https://a.example/careers"
B_ID = "static:listing_url:https://b.example/careers"


def _write_json(path: Path, payload: object) -> None:
    path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")


def _row(source_id: str, url: str) -> dict[str, str]:
    return {
        "id": source_id,
        "name": source_id,
        "adapter": "static",
        "listing_url": url,
        "registryState": "active",
    }


def _tombstones() -> dict[str, dict[str, object]]:
    return {
        A_ID: {
            "sourceId": A_ID,
            "reason": "test-delete",
            "bucket": "active",
            "sourceUrlFingerprint": "fp-a",
            "source": _row(A_ID, "https://a.example/careers"),
        },
        B_ID: {
            "sourceId": B_ID,
            "reason": "test-delete",
            "bucket": "active",
            "sourceUrlFingerprint": "fp-b",
            "source": _row(B_ID, "https://b.example/careers"),
        },
    }


def _seed_data_dir(root: Path) -> None:
    _write_json(root / "source-registry-active.json", [_row(A_ID, "https://a.example/careers")])
    _write_json(root / "source-registry-pending.json", [])
    _write_json(root / "source-registry-rejected.json", [])
    _write_json(root / "source-registry-tombstones.json", _tombstones())


def _service(root: Path) -> RegistryService:
    return RegistryService(
        paths=RegistryPaths(
            active=root / "source-registry-active.json",
            pending=root / "source-registry-pending.json",
            rejected=root / "source-registry-rejected.json",
        ),
        default_active=[],
        normalize_manual_static=lambda row: row,
    )


def test_clear_json_ledger_is_exact_and_idempotent(tmp_path: Path, capsys) -> None:
    _seed_data_dir(tmp_path)

    assert tool.main(["--data-dir", str(tmp_path), "--source-id", A_ID, "--apply"]) == 0
    receipt = json.loads(capsys.readouterr().out)
    assert receipt["ok"] is True
    assert receipt["applied"] is True
    assert receipt["changed"] is True
    assert receipt["wasPresent"] == [A_ID]
    assert receipt["tombstonesBefore"] == 2
    assert receipt["tombstonesAfter"] == 1
    assert receipt["remainingIds"] == [B_ID]
    assert receipt["backupDir"]

    loaded = load_tombstones(path=tmp_path / "source-registry-tombstones.json")
    assert set(loaded) == {B_ID}
    assert loaded[B_ID]["reason"] == "test-delete"

    assert tool.main(["--data-dir", str(tmp_path), "--source-id", A_ID, "--apply"]) == 0
    second = json.loads(capsys.readouterr().out)
    assert second["ok"] is True
    assert second["changed"] is False
    assert second["wasPresent"] == []
    assert second["tombstonesAfter"] == 1
    assert second["backupDir"] is None


def test_clear_reads_and_writes_the_sqlite_generation(tmp_path: Path, capsys) -> None:
    _seed_data_dir(tmp_path)
    try:
        get_storage_store(tmp_path)
        _service(tmp_path).load_state()
        _service(tmp_path).save_tombstones(_tombstones())
        runtime = SourceRegistryRuntimeStore(get_storage_store(tmp_path))
        assert set(runtime.current_tombstones()) == {A_ID, B_ID}
    finally:
        close_storage_stores()

    assert tool.main(["--data-dir", str(tmp_path), "--source-id", A_ID, "--apply"]) == 0
    receipt = json.loads(capsys.readouterr().out)
    assert receipt["ok"] is True
    assert receipt["authority"] == "sqlite"
    assert receipt["tombstonesAfter"] == 1

    try:
        runtime = SourceRegistryRuntimeStore(get_storage_store(tmp_path))
        assert set(runtime.current_tombstones()) == {B_ID}
        assert set(load_tombstones(path=tmp_path / "source-registry-tombstones.json")) == {B_ID}
    finally:
        close_storage_stores()
