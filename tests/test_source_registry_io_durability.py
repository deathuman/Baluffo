"""Registry writes survive a failed replace, and a corrupt live file is preserved.

`os.replace` is the visibility mechanism, not the durability one, and the old
fallback unlinked the target before retrying the replace -- a second failure left
the registry with no file at all. These pin fsync-before-replace, the move-aside
fallback, and the quarantine that keeps an unreadable live registry instead of
letting the default-seeding path overwrite it.
"""

from __future__ import annotations

import gzip
import os
from pathlib import Path
from typing import Any

import pytest

import src.source_registry_io as registry_io
import src.source_registry_io_paths as registry_io_paths
import src.source_registry_io_save as save_mod
from src.source_registry_io_save import quarantine_registry_storage


def test_failed_replace_restores_the_existing_target(tmp_path: Path, monkeypatch) -> None:
    target = tmp_path / "source-registry-active.json"
    target.write_text("old", encoding="utf-8")
    tmp = tmp_path / "candidate.tmp"
    tmp.write_text("new", encoding="utf-8")
    real_replace = os.replace

    def replace_that_rejects_the_candidate(src: Any, dst: Any) -> None:
        if Path(src) == tmp:
            raise PermissionError("target locked")
        real_replace(src, dst)

    monkeypatch.setattr(registry_io_paths, "_WRITE_RETRY_ATTEMPTS", 1)
    monkeypatch.setattr(registry_io_paths, "_WRITE_RETRY_BACKOFF_BASE_S", 0)
    monkeypatch.setattr(os, "replace", replace_that_rejects_the_candidate)

    with pytest.raises(PermissionError, match="target locked"):
        registry_io._replace_path_with_retry(tmp, target)

    assert target.read_text(encoding="utf-8") == "old"
    assert tmp.exists()
    assert not list(tmp_path.glob("*.bak"))


def test_json_writes_fsync_the_temp_and_the_parent(tmp_path: Path, monkeypatch) -> None:
    calls: list[tuple[str, Path]] = []
    monkeypatch.setattr(save_mod, "_fsync_file", lambda path: calls.append(("file", Path(path))))
    monkeypatch.setattr(
        save_mod, "_fsync_parent_dir", lambda path: calls.append(("dir", Path(path)))
    )

    path = tmp_path / "plain-state.json"
    save_mod._write_json_payload_atomic(path, {"ok": True})

    assert [kind for kind, _path in calls] == ["file", "dir"]
    assert calls[0][1].name.startswith("plain-state.json")
    assert calls[1][1] == path


def test_quarantine_moves_the_base_and_its_journal(tmp_path: Path) -> None:
    base = tmp_path / "source-registry-active.json"
    journal = tmp_path / "source-registry-active.jsonl"
    base.write_text("{broken", encoding="utf-8")
    journal.write_text("{}\n", encoding="utf-8")

    result = quarantine_registry_storage(base, reason="invalid")

    assert not base.exists()
    assert not journal.exists()
    moved = {Path(row["source"]).name for row in result["quarantined"]}
    assert moved == {"source-registry-active.json", "source-registry-active.jsonl"}
    assert all(Path(row["target"]).exists() for row in result["quarantined"])
    assert result["reason"] == "invalid"


def test_invalid_utf8_in_a_registry_file_reads_as_corrupt(tmp_path: Path) -> None:
    path = tmp_path / "source-registry-active.json"
    path.write_bytes(b"\xff\xfe\x00broken")

    rows, status = registry_io.load_json_array_with_status(path, [])

    assert rows == []
    assert status in registry_io.REGISTRY_CORRUPT_READ_STATUSES


def test_a_truncated_gzip_registry_file_reads_as_corrupt(tmp_path: Path) -> None:
    path = tmp_path / "source-registry-active.json.gz"
    path.write_bytes(gzip.compress(b'[{"id": "a"}, {"id": "b"}]')[:18])

    rows, status = registry_io.load_json_array_with_status(path, [])

    assert rows == []
    assert status in registry_io.REGISTRY_CORRUPT_READ_STATUSES


def test_a_corrupt_metadata_sidecar_reads_as_corrupt_without_raising(tmp_path: Path) -> None:
    active = tmp_path / "source-registry-active.json"
    active.write_text('[{"id": "a"}]', encoding="utf-8")
    (tmp_path / "source-registry-metadata.json.gz").write_bytes(b"not-a-gzip-stream")

    rows, status = registry_io.load_json_array_with_status(active, [])

    assert [row["id"] for row in rows] == ["a"]
    assert status in registry_io.REGISTRY_CORRUPT_READ_STATUSES


def test_quarantine_failure_leaves_the_files_in_place(tmp_path: Path, monkeypatch) -> None:
    base = tmp_path / "source-registry-active.json"
    base.write_text("{broken", encoding="utf-8")

    def fail_replace(*_args: Any, **_kwargs: Any) -> None:
        raise PermissionError("locked")

    monkeypatch.setattr(os, "replace", fail_replace)

    with pytest.raises(PermissionError, match="locked"):
        quarantine_registry_storage(base, reason="invalid")

    assert base.read_text(encoding="utf-8") == "{broken"
