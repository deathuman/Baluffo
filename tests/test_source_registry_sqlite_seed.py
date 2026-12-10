"""The cutover tool must publish exactly the state it read, or refuse.

The seed writes the live registry, so the refusals matter as much as the round
trip: a missing bucket file must not fall back to the committed defaults, and a
non-JSON authority must not be seeded over. The flip must never run without a
published generation.
"""

from __future__ import annotations

import gzip
import json
from pathlib import Path
from typing import Any

import pytest

from scripts import source_registry_sqlite_seed as seed_mod
from src.storage.baluffo_store import BaluffoStore
from src.storage.source_registry_runtime import SourceRegistryRuntimeStore


def _row(source_id: str, *, bucket: str = "active", **extra: object) -> dict[str, object]:
    adapter, _kind, slug = source_id.split(":", 2)
    row: dict[str, object] = {
        "id": source_id,
        "adapter": adapter,
        "slug": slug,
        "name": f"Studio {slug}",
        "registryState": bucket,
    }
    row.update(extra)
    return row


def _write_registry(
    data_dir: Path,
    *,
    active: list[dict[str, object]],
    pending: list[dict[str, object]],
    rejected: list[dict[str, object]],
) -> None:
    data_dir.mkdir(parents=True, exist_ok=True)
    (data_dir / "source-registry-active.json").write_text(json.dumps(active), encoding="utf-8")
    (data_dir / "source-registry-pending.json").write_text(json.dumps(pending), encoding="utf-8")
    (data_dir / "source-registry-rejected.json").write_text(json.dumps(rejected), encoding="utf-8")


def _make_db(data_dir: Path, *, authority: str = "json") -> None:
    store = BaluffoStore(data_dir, defer_maintenance=True)
    try:
        store.set_authority_mode("sourceRegistry", authority, reason="test_setup")
    finally:
        store.close()


def _two_bucket_registry(data_dir: Path) -> None:
    _write_registry(
        data_dir,
        active=[
            _row("greenhouse:slug:alpha"),
            _row("greenhouse:slug:beta"),
        ],
        pending=[
            _row("greenhouse:slug:gamma", bucket="pending", pendingReason="discovery_candidate")
        ],
        rejected=[],
    )


def test_seed_and_flip_round_trip_preserves_the_state_and_the_json_files(
    tmp_path: Path,
) -> None:
    data_dir = tmp_path / "data"
    _two_bucket_registry(data_dir)
    (data_dir / "source-registry-tombstones.json").write_text(
        json.dumps(
            {
                "greenhouse:slug:removed": {
                    "sourceId": "greenhouse:slug:removed",
                    "deletedAt": "2026-01-01T00:00:00+00:00",
                    "reason": "test",
                }
            }
        ),
        encoding="utf-8",
    )
    _make_db(data_dir)
    json_files = (
        "source-registry-active.json",
        "source-registry-pending.json",
        "source-registry-rejected.json",
        "source-registry-tombstones.json",
    )
    before = {name: (data_dir / name).read_bytes() for name in json_files}

    assert seed_mod.main(["--data-dir", str(data_dir), "--seed"]) == 0

    store = BaluffoStore(data_dir, defer_maintenance=True)
    try:
        runtime = SourceRegistryRuntimeStore(store)
        summary = runtime.current_summary()
        assert summary["activeCount"] == 2
        assert summary["pendingCount"] == 1
        assert summary["rejectedCount"] == 0
        assert summary["tombstoneCount"] == 1
        assert summary["generation"]
        assert store.get_authority_modes()["sourceRegistry"] == "json"
    finally:
        store.close()

    for name, raw in before.items():
        assert (data_dir / name).read_bytes() == raw, f"{name} must not change during seed"

    assert seed_mod.main(["--data-dir", str(data_dir), "--flip"]) == 0

    store = BaluffoStore(data_dir, defer_maintenance=True)
    try:
        assert store.get_authority_modes()["sourceRegistry"] == "sqlite"
    finally:
        store.close()

    assert seed_mod.main(["--data-dir", str(data_dir), "--verify-only"]) == 0


def test_seed_refuses_a_non_json_authority(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    _two_bucket_registry(data_dir)
    _make_db(data_dir, authority="sqlite")

    with pytest.raises(SystemExit, match="not json"):
        seed_mod.main(["--data-dir", str(data_dir), "--seed"])


def test_seed_refuses_a_missing_bucket_file_instead_of_using_defaults(
    tmp_path: Path,
) -> None:
    data_dir = tmp_path / "data"
    _two_bucket_registry(data_dir)
    (data_dir / "source-registry-pending.json").unlink()
    _make_db(data_dir)

    with pytest.raises(SystemExit, match="pending registry file is absent"):
        seed_mod.main(["--data-dir", str(data_dir), "--seed"])


def test_flip_refuses_without_a_published_generation(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    _two_bucket_registry(data_dir)
    _make_db(data_dir)

    with pytest.raises(SystemExit, match="no SQLite registry generation"):
        seed_mod.main(["--data-dir", str(data_dir), "--flip"])


def test_seed_refuses_an_unexpected_count(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    _two_bucket_registry(data_dir)
    _make_db(data_dir)

    with pytest.raises(SystemExit, match="do not match the expected values"):
        seed_mod.main(["--data-dir", str(data_dir), "--seed", "--expect-active", "99"])


def test_seed_stops_when_a_registry_file_changes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_dir = tmp_path / "data"
    _two_bucket_registry(data_dir)
    _make_db(data_dir)
    original = seed_mod.SourceRegistryRuntimeStore.replace_state

    def mutate_then_replace(self: Any, **kwargs: Any) -> Any:
        (data_dir / "source-registry-active.json").write_text("[]", encoding="utf-8")
        return original(self, **kwargs)

    monkeypatch.setattr(seed_mod.SourceRegistryRuntimeStore, "replace_state", mutate_then_replace)

    assert seed_mod.main(["--data-dir", str(data_dir), "--seed"]) == 1


def test_seed_reads_gz_only_buckets(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    _two_bucket_registry(data_dir)
    for bucket in ("active", "pending", "rejected"):
        path = data_dir / f"source-registry-{bucket}.json"
        with gzip.open(str(path) + ".gz", "wt", encoding="utf-8") as handle:
            handle.write(path.read_text(encoding="utf-8"))
        path.unlink()
    _make_db(data_dir)

    assert seed_mod.main(["--data-dir", str(data_dir), "--seed"]) == 0
