#!/usr/bin/env python3
"""Seed or flip the source-registry SQLite authority offline.

This is the cutover tool described in
``docs/plans/source-registry-sqlite-cutover-plan.md``. It reads the registry
through ``RegistryService.load_state()`` so the ``.jsonl`` journal and row
normalization are applied exactly as the running app applies them.

``--seed`` writes one new generation through
``SourceRegistryRuntimeStore.replace_state()``. ``--flip`` changes only the
``sourceRegistry`` authority row after it re-checks that generation. The JSON
exports are read, never written.

The tool refuses to seed unless every bucket file exists and parses, the current
authority is ``json``, the loaded registry is not empty, an optional expected
count matches, and the registry files keep the same SHA-256 before and after the
write. It holds the cross-process registry write lock for both writes. Run it
against a stopped service, from the deployed app code.

``--verify-only`` is read-only but still needs a writable data directory: SQLite
creates a ``-shm`` file beside the database when it opens it.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
import sys
from pathlib import Path
from typing import Any

_ROOT_DIR = Path(__file__).resolve().parents[1]
if str(_ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(_ROOT_DIR))

from src.bridge.registry_service import RegistryPaths, RegistryService  # noqa: E402
from src.bridge.registry_tombstones import load_tombstones  # noqa: E402
from src.bridge.source_check_api import normalize_manual_static_studio_fields  # noqa: E402
from src.bridge.source_helpers import infer_studio_name_from_host  # noqa: E402
from src.jobs.common.registry_defaults import DEFAULT_STUDIO_SOURCE_REGISTRY  # noqa: E402
from src.source_registry_identity import normalize_source_url  # noqa: E402
from src.source_registry_io_load import load_json_array_with_status  # noqa: E402
from src.source_registry_write_lock import source_registry_write_lock  # noqa: E402
from src.storage.baluffo_store import DEFAULT_DB_NAME, BaluffoStore  # noqa: E402
from src.storage.source_registry_runtime import (  # noqa: E402
    SourceRegistryRuntimeStore,
    source_registry_state_hash,
    source_registry_tombstone_hash,
)

DEFAULT_DATA_DIR = "/data"
SEED_REASON = "source_registry_sqlite_seed"
FLIP_REASON = "source_registry_cutover"
BUCKETS = ("active", "pending", "rejected")
READABLE_STATUSES = frozenset({"ok", "journal"})


def _paths(data_dir: Path) -> RegistryPaths:
    return RegistryPaths(
        active=data_dir / "source-registry-active.json",
        pending=data_dir / "source-registry-pending.json",
        rejected=data_dir / "source-registry-rejected.json",
    )


def _tombstones_path(data_dir: Path) -> Path:
    return data_dir / "source-registry-tombstones.json"


def _registry_files(data_dir: Path, paths: RegistryPaths) -> list[Path]:
    """Every file whose content can change the state this tool would seed."""
    candidates: list[Path] = []
    for base in (paths.active, paths.pending, paths.rejected, _tombstones_path(data_dir)):
        candidates.extend((base, Path(str(base) + ".gz"), base.with_suffix(".jsonl")))
    candidates.extend(
        (
            data_dir / "source-registry-metadata.json.gz",
            data_dir / "source-registry-known-url-collisions.json",
        )
    )
    seen: set[Path] = set()
    files: list[Path] = []
    for candidate in candidates:
        if candidate in seen:
            continue
        seen.add(candidate)
        if candidate.is_file():
            files.append(candidate)
    return files


def _file_hashes(files: list[Path]) -> dict[str, str]:
    return {str(path): hashlib.sha256(path.read_bytes()).hexdigest() for path in files}


def _assert_bucket_files(data_dir: Path, paths: RegistryPaths) -> dict[str, dict[str, Any]]:
    """Refuse to seed when a bucket is absent or unreadable.

    ``load_state()`` can fall back to the committed active defaults when the
    active export is missing. The seed must never publish that fallback as if it
    were the live registry, so this check runs before the service is read.
    """
    statuses: dict[str, dict[str, Any]] = {}
    for bucket in BUCKETS:
        path = getattr(paths, bucket)
        rows, status = load_json_array_with_status(path, [])
        statuses[bucket] = {"status": status, "rows": len(rows), "path": str(path)}
        if status not in READABLE_STATUSES:
            raise SystemExit(
                f"refusing to seed: {bucket} registry file is {status} ({path}); "
                "all three bucket files must exist and parse"
            )
    return statuses


def _build_service(data_dir: Path, runtime: SourceRegistryRuntimeStore) -> RegistryService:
    return RegistryService(
        paths=_paths(data_dir),
        default_active=[dict(row) for row in DEFAULT_STUDIO_SOURCE_REGISTRY],
        normalize_manual_static=lambda row: normalize_manual_static_studio_fields(
            row,
            normalize_source_url=normalize_source_url,
            infer_studio_name_from_host=infer_studio_name_from_host,
        ),
        runtime_store_factory=lambda: runtime,
    )


def _loaded_counts(
    state: dict[str, list[dict[str, Any]]],
    tombstones: dict[str, dict[str, Any]],
) -> dict[str, int]:
    return {
        "active": len(state["active"]),
        "pending": len(state["pending"]),
        "rejected": len(state["rejected"]),
        "tombstones": len(tombstones),
    }


def _assert_expected_counts(actual: dict[str, int], expected: dict[str, int | None]) -> None:
    if not any(actual.values()):
        raise SystemExit("refusing to seed: the loaded registry is empty")
    mismatches = {
        name: {"expected": expected[name], "actual": value}
        for name, value in actual.items()
        if expected.get(name) is not None and expected[name] != value
    }
    if mismatches:
        raise SystemExit(
            f"refusing to seed: registry counts do not match the expected values: {mismatches}"
        )


def _generation_report(
    runtime: SourceRegistryRuntimeStore,
    generation: str,
    loaded_state: dict[str, list[dict[str, Any]]] | None = None,
    loaded_tombstones: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    declared = runtime.current_summary()
    state = runtime.state_for_generation(generation)
    tombstones = runtime.tombstones_for_generation(generation)
    actual = {
        "active": len(state["active"]),
        "pending": len(state["pending"]),
        "rejected": len(state["rejected"]),
        "tombstones": len(tombstones),
    }
    reported = {
        "generation": generation,
        "reason": declared.get("reason", ""),
        "declared": {
            "active": declared.get("activeCount", 0),
            "pending": declared.get("pendingCount", 0),
            "rejected": declared.get("rejectedCount", 0),
            "tombstones": declared.get("tombstoneCount", 0),
        },
        "actual": actual,
        "declaredStateHash": declared.get("stateHash", ""),
        "recomputedStateHash": source_registry_state_hash(state),
        "declaredTombstoneHash": declared.get("tombstoneHash", ""),
        "recomputedTombstoneHash": source_registry_tombstone_hash(tombstones),
    }
    reported["declaredCountsMatchRows"] = (
        reported["declared"]["active"] == actual["active"]
        and reported["declared"]["pending"] == actual["pending"]
        and reported["declared"]["rejected"] == actual["rejected"]
        and reported["declared"]["tombstones"] == actual["tombstones"]
    )
    reported["declaredStateHashMatchesRows"] = (
        reported["declaredStateHash"] == reported["recomputedStateHash"]
    )
    reported["declaredTombstoneHashMatchesRows"] = (
        reported["declaredTombstoneHash"] == reported["recomputedTombstoneHash"]
    )
    if loaded_state is not None:
        reported["loadedStateMatchesRows"] = (
            source_registry_state_hash(loaded_state) == reported["recomputedStateHash"]
        )
    if loaded_tombstones is not None:
        reported["loadedTombstoneMatchesRows"] = (
            source_registry_tombstone_hash(loaded_tombstones) == reported["recomputedTombstoneHash"]
        )
    return reported


def _verify_only(data_dir: Path) -> int:
    db_path = data_dir / DEFAULT_DB_NAME
    conn: sqlite3.Connection | None = None
    try:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA query_only = ON")
        state_row = dict(
            conn.execute("SELECT * FROM source_registry_state WHERE id = 1").fetchone() or {}
        )
        generation = str(state_row.get("current_generation") or "")
        rows = conn.execute(
            "SELECT bucket, payload_json FROM source_registry_rows "
            "WHERE registry_generation = ? ORDER BY CASE bucket "
            "WHEN 'active' THEN 0 WHEN 'pending' THEN 1 ELSE 2 END, row_ordinal",
            (generation,),
        ).fetchall()
        state: dict[str, list[dict[str, Any]]] = {bucket: [] for bucket in BUCKETS}
        for row in rows:
            if row["bucket"] in state:
                state[row["bucket"]].append(json.loads(row["payload_json"] or "{}"))
        tombstone_rows = conn.execute(
            "SELECT tombstone_key, payload_json FROM source_registry_tombstones "
            "WHERE registry_generation = ? ORDER BY row_ordinal",
            (generation,),
        ).fetchall()
        tombstones = {
            str(row["tombstone_key"]): json.loads(row["payload_json"] or "{}")
            for row in tombstone_rows
        }
        authority_row = conn.execute(
            "SELECT mode FROM storage_authority_modes WHERE surface = 'sourceRegistry'"
        ).fetchone()
        migration_row = conn.execute(
            "SELECT version FROM schema_migrations ORDER BY version DESC LIMIT 1"
        ).fetchone()
        declared = {
            "active": int(state_row.get("active_count") or 0),
            "pending": int(state_row.get("pending_count") or 0),
            "rejected": int(state_row.get("rejected_count") or 0),
            "tombstones": int(state_row.get("tombstone_count") or 0),
        }
        actual = {
            "active": len(state["active"]),
            "pending": len(state["pending"]),
            "rejected": len(state["rejected"]),
            "tombstones": len(tombstones),
        }
        state_hash = source_registry_state_hash(state)
        tombstone_hash = source_registry_tombstone_hash(tombstones)
        report = {
            "database": str(db_path),
            "databaseBytes": db_path.stat().st_size,
            "migration": migration_row["version"] if migration_row else "",
            "authority": authority_row["mode"] if authority_row else "",
            "generation": generation,
            "declared": declared,
            "actual": actual,
            "declaredStateHash": state_row.get("state_hash", ""),
            "recomputedStateHash": state_hash,
            "declaredTombstoneHash": state_row.get("tombstone_hash", ""),
            "recomputedTombstoneHash": tombstone_hash,
            "countsMatch": declared == actual,
            "stateHashMatches": state_row.get("state_hash") == state_hash,
            "tombstoneHashMatches": state_row.get("tombstone_hash") == tombstone_hash,
        }
        print(json.dumps(report, indent=2))
        ok = bool(generation) and all(
            (report["countsMatch"], report["stateHashMatches"], report["tombstoneHashMatches"])
        )
        return 0 if ok else 1
    finally:
        if conn is not None:
            conn.close()


def _seed(data_dir: Path, expected: dict[str, int | None]) -> int:
    paths = _paths(data_dir)
    files = _registry_files(data_dir, paths)
    before = _file_hashes(files)
    bucket_statuses = _assert_bucket_files(data_dir, paths)

    with source_registry_write_lock(data_dir):
        store = BaluffoStore(data_dir, defer_maintenance=True)
        try:
            runtime = SourceRegistryRuntimeStore(store)
            authority = str(store.get_authority_modes().get("sourceRegistry") or "").lower()
            if authority != "json":
                raise SystemExit(
                    f"refusing to seed: sourceRegistry authority is {authority or 'missing'}, "
                    "not json"
                )
            service = _build_service(data_dir, runtime)
            state = service.load_state()
            tombstones = load_tombstones(_tombstones_path(data_dir))
            _assert_expected_counts(_loaded_counts(state, tombstones), expected)
            summary = runtime.replace_state(
                state=state,
                tombstones=tombstones,
                reason=SEED_REASON,
            )
            report = _generation_report(
                runtime,
                summary.generation,
                loaded_state=state,
                loaded_tombstones=tombstones,
            )
            report["authority"] = str(
                store.get_authority_modes().get("sourceRegistry") or ""
            ).lower()
            report["bucketFiles"] = {
                bucket: row["status"] for bucket, row in bucket_statuses.items()
            }
        finally:
            store.close()

    after = _file_hashes(files)
    changed = sorted(path for path in before if before[path] != after.get(path))
    report["registryFiles"] = {"count": len(files), "changed": changed}
    print(json.dumps(report, indent=2))
    ok = (
        bool(report["generation"])
        and report["authority"] == "json"
        and report["declaredCountsMatchRows"]
        and report["declaredStateHashMatchesRows"]
        and report["declaredTombstoneHashMatchesRows"]
        and report["loadedStateMatchesRows"]
        and report["loadedTombstoneMatchesRows"]
        and not changed
    )
    return 0 if ok else 1


def _flip(data_dir: Path) -> int:
    with source_registry_write_lock(data_dir):
        store = BaluffoStore(data_dir, defer_maintenance=True)
        try:
            runtime = SourceRegistryRuntimeStore(store)
            authority = str(store.get_authority_modes().get("sourceRegistry") or "").lower()
            if authority != "json":
                raise SystemExit(
                    f"refusing to flip: sourceRegistry authority is {authority or 'missing'}, "
                    "not json"
                )
            generation = runtime.current_generation()
            if not generation:
                raise SystemExit("refusing to flip: no SQLite registry generation is published")
            verified = _generation_report(runtime, generation)
            if not (
                verified["declaredCountsMatchRows"]
                and verified["declaredStateHashMatchesRows"]
                and verified["declaredTombstoneHashMatchesRows"]
            ):
                raise SystemExit(
                    "refusing to flip: the published generation does not match its declared "
                    "counts and hashes"
                )
            store.set_authority_mode("sourceRegistry", "sqlite", reason=FLIP_REASON)
            report = {
                "generation": generation,
                "authority": str(store.get_authority_modes().get("sourceRegistry") or "").lower(),
                "reason": FLIP_REASON,
            }
        finally:
            store.close()
    print(json.dumps(report, indent=2))
    return 0 if report["authority"] == "sqlite" else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Seed or flip the source-registry SQLite authority offline."
    )
    parser.add_argument(
        "--data-dir",
        default=DEFAULT_DATA_DIR,
        help="Runtime data directory that holds the database and registry exports.",
    )
    parser.add_argument(
        "--expect-active",
        type=int,
        default=None,
        help="Refuse a seed whose active count differs from this value.",
    )
    parser.add_argument(
        "--expect-pending",
        type=int,
        default=None,
        help="Refuse a seed whose pending count differs from this value.",
    )
    parser.add_argument(
        "--expect-rejected",
        type=int,
        default=None,
        help="Refuse a seed whose rejected count differs from this value.",
    )
    parser.add_argument(
        "--expect-tombstones",
        type=int,
        default=None,
        help="Refuse a seed whose tombstone count differs from this value.",
    )
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument(
        "--seed",
        action="store_true",
        help="Publish one SQLite generation from the normalized JSON registry.",
    )
    action.add_argument(
        "--flip",
        action="store_true",
        help="Set sourceRegistry=sqlite after a seed has been verified.",
    )
    action.add_argument(
        "--verify-only",
        action="store_true",
        help="Read the published generation read-only and recompute its hashes.",
    )
    args = parser.parse_args(argv)
    data_dir = Path(args.data_dir).expanduser().resolve()
    if not (data_dir / DEFAULT_DB_NAME).is_file():
        raise SystemExit(f"database not found: {data_dir / DEFAULT_DB_NAME}")
    if args.seed:
        return _seed(
            data_dir,
            {
                "active": args.expect_active,
                "pending": args.expect_pending,
                "rejected": args.expect_rejected,
                "tombstones": args.expect_tombstones,
            },
        )
    if args.flip:
        return _flip(data_dir)
    return _verify_only(data_dir)


if __name__ == "__main__":
    raise SystemExit(main())
