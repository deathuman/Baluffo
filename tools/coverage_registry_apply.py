#!/usr/bin/env python3
"""Publish coverage registrations through the SQLite registry authority.

`sourceRegistry=sqlite` makes `data/baluffo-runtime.db` the registry. The
active/pending/rejected JSON files are compatibility exports, so a write that appends
to them is not a registration: the app keeps reading the database and the new rows
stay invisible. This leaf owns the one write that counts -- a new published
generation -- and the read that decides what it will contain.

Three rules, each with a measured reason:

**Read the authority, not a copy.** The current generation is read from
`source_registry_state` and its rows from `source_registry_rows`. When no generation
is published yet, the next publish seeds from the JSON exports, or from the committed
seed defaults when no export exists; those rows are the registry the app reads today,
so dedupe uses them too.

**A short read must not become a smaller registry.** `source_registry_state` records
the row count of the generation it published. If the rows read back do not match that
count, the read is incomplete and publishing it would replace a live registry with a
fragment. The plan refuses instead, and a read error fails closed.

**Back up before writing, read back after.** The database is copied with the SQLite
backup API, so the copy includes the WAL. The published generation is read back before
old generations are deleted, because a row that did not land reads as absent, which is
indistinguishable from a row that was never planned. The refusals are pinned by
`tests/tools/test_coverage_apply_guards.py`.
"""

from __future__ import annotations

import json
import shutil
import sqlite3
import sys
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

_ROOT_DIR = str(Path(__file__).resolve().parents[1])
if _ROOT_DIR not in sys.path:
    sys.path.insert(0, _ROOT_DIR)

from src.source_registry_identity import source_identity  # noqa: E402

# The compatibility exports a SQLite registry publishes after every generation. The
# names match `RegistryService`'s paths, so both writers touch the same four files.
EXPORT_FILES = {
    "active": "source-registry-active.json",
    "pending": "source-registry-pending.json",
    "rejected": "source-registry-rejected.json",
    "tombstones": "source-registry-tombstones.json",
}
BUCKET_NAMES = ("active", "pending", "rejected")

# Provenance for a SQLite generation this tool publishes. The reason is stored on the
# generation row, so a later reader can tell a coverage repoint from a discovery run.
REGISTRY_REASON_SQLITE_APPLY = "coverage_verified_register_sqlite"


@dataclass(frozen=True)
class BucketCounts:
    """Row counts for one registry state."""

    active: int = 0
    pending: int = 0
    rejected: int = 0
    tombstones: int = 0


@dataclass(frozen=True)
class RegistryState:
    """The three buckets of a registry generation, by name.

    `buckets()` and `from_buckets()` are the only places a bucket is named as a dict
    key, and they exist for one reason: the storage runtime takes and returns plain
    dicts at that edge. Every caller in this tool uses the attributes.
    """

    active: tuple[dict[str, Any], ...] = ()
    pending: tuple[dict[str, Any], ...] = ()
    rejected: tuple[dict[str, Any], ...] = ()

    def with_active(self, active: Sequence[Mapping[str, Any]]) -> RegistryState:
        return RegistryState(
            active=tuple(dict(row) for row in active),
            pending=self.pending,
            rejected=self.rejected,
        )

    def counts(self, tombstones: int = 0) -> BucketCounts:
        return BucketCounts(
            active=len(self.active),
            pending=len(self.pending),
            rejected=len(self.rejected),
            tombstones=tombstones,
        )

    def buckets(self) -> dict[str, list[dict[str, Any]]]:
        """The plain dict `replace_state()` and the JSON export writer take."""
        return {
            "active": [dict(row) for row in self.active],
            "pending": [dict(row) for row in self.pending],
            "rejected": [dict(row) for row in self.rejected],
        }

    @classmethod
    def from_buckets(cls, buckets: Mapping[str, Sequence[Mapping[str, Any]]]) -> RegistryState:
        """Adapt a storage edge that hands back a plain bucket dict."""
        return cls(
            active=tuple(dict(row) for row in buckets.get("active") or []),
            pending=tuple(dict(row) for row in buckets.get("pending") or []),
            rejected=tuple(dict(row) for row in buckets.get("rejected") or []),
        )


@dataclass(frozen=True)
class RegistrySnapshot:
    """The published registry, read once.

    Callers use attributes. The bucket dict never leaves this leaf.
    """

    generation: str
    state: RegistryState
    tombstones: dict[str, dict[str, Any]]
    authority_mode: str
    declared: BucketCounts | None
    read_error: str

    @property
    def active_ids(self) -> set[str]:
        return {str(row.get("id") or "") for row in self.state.active if row.get("id")}

    @property
    def seedable_ids(self) -> set[str]:
        return _seedable_ids(self.state)

    def counts(self) -> BucketCounts:
        return self.state.counts(len(self.tombstones))


def _seedable_ids(state: RegistryState) -> set[str]:
    return {str(row["id"]) for row in (*state.active, *state.pending) if row.get("id")}


def read_db_state(db_path: Path) -> RegistrySnapshot:
    """The published registry generation, read without a write.

    Read-only on purpose: the dry run must report the true state and change nothing,
    and opening `BaluffoStore` runs migrations. A missing table is reported as an empty
    state rather than an error, so a stub database gets a clear refusal later. A read
    error is reported, never swallowed: a partial read must not look like a small
    registry.
    """
    path = Path(db_path).expanduser()
    generation = ""
    buckets: dict[str, list[dict[str, Any]]] = {bucket: [] for bucket in BUCKET_NAMES}
    tombstones: dict[str, dict[str, Any]] = {}
    authority_mode = ""
    declared: BucketCounts | None = None
    read_error = ""
    if not path.exists():
        return RegistrySnapshot(
            generation=generation,
            state=RegistryState(),
            tombstones=tombstones,
            authority_mode=authority_mode,
            declared=declared,
            read_error=read_error,
        )
    conn: sqlite3.Connection | None = None
    try:
        conn = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True)
        tables = {
            str(row[0]) for row in conn.execute("select name from sqlite_master where type='table'")
        }
        if "storage_authority_modes" in tables:
            row = conn.execute(
                "select mode from storage_authority_modes where surface='sourceRegistry'"
            ).fetchone()
            authority_mode = str(row[0] or "").strip().lower() if row else ""
        if "source_registry_state" in tables:
            row = conn.execute(
                "select current_generation, active_count, pending_count, rejected_count, "
                "tombstone_count from source_registry_state where id = 1"
            ).fetchone()
            generation = str(row[0] or "").strip() if row else ""
            if row:
                declared = BucketCounts(
                    active=int(row[1] or 0),
                    pending=int(row[2] or 0),
                    rejected=int(row[3] or 0),
                    tombstones=int(row[4] or 0),
                )
        if generation:
            # The one place a storage row's bucket name becomes part of a typed state.
            for bucket, payload in conn.execute(
                """
                select bucket, payload_json from source_registry_rows
                where registry_generation = ?
                order by case bucket when 'active' then 0 when 'pending' then 1 else 2 end,
                         row_ordinal asc
                """,
                (generation,),
            ):
                name = str(bucket or "")
                if name not in buckets:
                    continue
                try:
                    row_object = json.loads(payload or "{}")
                except (TypeError, ValueError):
                    continue
                if isinstance(row_object, Mapping):
                    # `from_buckets` makes the one copy this state keeps.
                    buckets[name].append(row_object)
            if "source_registry_tombstones" in tables:
                for key, payload in conn.execute(
                    "select tombstone_key, payload_json from source_registry_tombstones "
                    "where registry_generation = ?",
                    (generation,),
                ):
                    try:
                        record = json.loads(payload or "{}")
                    except (TypeError, ValueError):
                        continue
                    if key:
                        tombstones[str(key)] = dict(record) if isinstance(record, Mapping) else {}
    except sqlite3.Error as exc:
        read_error = str(exc)
    finally:
        if conn is not None:
            conn.close()
    return RegistrySnapshot(
        generation=generation,
        state=RegistryState.from_buckets(buckets),
        tombstones=tombstones,
        authority_mode=authority_mode,
        declared=declared,
        read_error=read_error,
    )


def read_export_state(
    data_dir: Path,
) -> tuple[RegistryState, dict[str, dict[str, Any]]]:
    """Registry state from the JSON exports, for the first publish of a store.

    `RegistryService` seeds the first SQLite generation from these files. Reading them
    here keeps the tool's dedupe honest when the database is one generation behind.
    """
    from src.source_registry import load_json_array, load_json_object

    def rows(bucket: str) -> tuple[dict[str, Any], ...]:
        loaded = load_json_array(data_dir / EXPORT_FILES[bucket], [])
        return tuple(dict(row) for row in loaded if isinstance(row, Mapping))

    payload = load_json_object(data_dir / EXPORT_FILES["tombstones"], {})
    tombstones = {
        str(key): dict(value)
        for key, value in dict(payload or {}).items()
        if isinstance(value, Mapping)
    }
    return (
        RegistryState(
            active=rows("active"),
            pending=rows("pending"),
            rejected=rows("rejected"),
        ),
        tombstones,
    )


def load_registry_ids(path: Path | None) -> set[str]:
    """Registry ids from a JSON export."""
    if not path or not path.exists():
        return set()
    raw = json.loads(path.read_text(encoding="utf-8"))
    rows = raw if isinstance(raw, list) else raw.get("rows") or []
    return {str(row.get("id")) for row in rows if isinstance(row, Mapping) and row.get("id")}


def load_registry_ids_from_db(path: Path | None) -> set[str]:
    """Registry ids from the SQLite authority, or the rows it would seed from.

    `sourceRegistry=sqlite` makes the database the authority; the active/pending/rejected
    JSON files are exports written for compatibility and can lag. A published generation
    is therefore read from the database only. With no generation the next publish seeds
    from those exports -- or from the committed seed defaults when no export exists -- so
    those rows are the registry the app reads today, and dedupe must use them. Without
    that fallback a repoint of a board that is already active counts as new.
    """
    if not path or not path.exists():
        return set()
    db_state = read_db_state(path)
    ids = db_state.seedable_ids
    if ids or db_state.generation:
        return ids
    export_state, _ = read_export_state(Path(path).resolve().parent)
    return _seedable_ids(export_state)


@dataclass(frozen=True)
class SqliteApplyPlan:
    """Exactly what `--apply` will publish, computed before the write."""

    db_path: Path
    authority_mode: str
    generation: str
    seed_source: str
    state: RegistryState
    tombstones: dict[str, dict[str, Any]]
    added: list[dict[str, Any]]
    skipped: list[str]
    declared: BucketCounts | None
    read_error: str

    @property
    def data_dir(self) -> Path:
        return self.db_path.parent

    @property
    def exports(self) -> dict[str, Path]:
        return {name: self.data_dir / EXPORT_FILES[name] for name in EXPORT_FILES}

    @property
    def after_active(self) -> int:
        return len(self.state.active) + len(self.added)

    def counts(self) -> BucketCounts:
        return self.state.counts(len(self.tombstones))


def _known_registry_keys(
    state: RegistryState,
    tombstones: Mapping[str, Mapping[str, Any]],
) -> tuple[set[str], set[str]]:
    """Identity keys the registry already holds, and the ones it deleted.

    Both sides are the row's id, lowercased: `source_identity` returns exactly that for
    a row with an id, which every registration this tool builds has. The tombstone
    side also reads `sourceId`, because a record can be keyed by its own payload.

    This is a second, stricter check than `bucket_rows`' host + tenant gate: the
    register bucket already removed a board the registry covers under another id, so
    this one only has to stop an exact id from being written twice.
    """
    held: set[str] = set()
    for row in (*state.active, *state.pending, *state.rejected):
        # `source_identity` is the id, lowercased, whenever the row has one; for an
        # id-less row it builds the adapter key instead. One call covers both.
        identity = source_identity(dict(row))
        if identity:
            held.add(identity)
    deleted = {str(key or "").strip().lower() for key in tombstones}
    deleted |= {
        str(record.get("sourceId") or "").strip().lower()
        for record in tombstones.values()
        if isinstance(record, Mapping)
    }
    return held, deleted


def build_sqlite_plan(db_path: Path, rows: Sequence[Mapping[str, Any]]) -> SqliteApplyPlan:
    """Read the authority and split the rows into add and skip, writing nothing."""
    resolved = Path(db_path).expanduser().resolve()
    data_dir = resolved.parent
    db_state = read_db_state(resolved)
    generation = db_state.generation
    if generation:
        state = db_state.state
        tombstones = dict(db_state.tombstones)
        seed_source = "sqlite generation"
    else:
        state, tombstones = read_export_state(data_dir)
        # Say which file the rows came from. Without an export beside the database the
        # loader answers from the committed seed defaults, and calling that an export
        # would hide where the registry came from.
        has_export = any(
            (data_dir / EXPORT_FILES[bucket]).exists()
            or Path(f"{data_dir / EXPORT_FILES[bucket]}.gz").exists()
            for bucket in BUCKET_NAMES
        )
        seed_source = "json exports" if has_export else "committed seed defaults"
    held, deleted = _known_registry_keys(state, tombstones)
    added: list[dict[str, Any]] = []
    skipped: list[str] = []
    for row in rows:
        identity = source_identity(dict(row))
        if identity in held:
            skipped.append(identity)
            continue
        if identity in deleted:
            skipped.append(f"{identity} (tombstoned)")
            continue
        added.append(dict(row))
        held.add(identity)
    return SqliteApplyPlan(
        db_path=resolved,
        authority_mode=db_state.authority_mode,
        generation=generation,
        seed_source=seed_source,
        state=state,
        tombstones=tombstones,
        added=added,
        skipped=skipped,
        declared=db_state.declared,
        read_error=db_state.read_error,
    )


def sqlite_plan_refusal(plan: SqliteApplyPlan) -> str:
    """Why this plan must not be written, or an empty string."""
    if plan.read_error:
        return (
            f"refusing --apply: the registry could not be read ({plan.read_error}). A "
            "partial read must not be published. Nothing was written."
        )
    if plan.authority_mode != "sqlite":
        return (
            "refusing --apply: the sourceRegistry authority is "
            f"{(plan.authority_mode or 'unknown')!r}, not 'sqlite'. A generation written "
            "now would not be read by the app. Nothing was written."
        )
    counts = plan.counts()
    if plan.generation and plan.declared is not None:
        # Tombstones are compared too. A tombstone whose payload does not parse is
        # skipped by the read, and publishing that short set would drop deletions that
        # the live registry holds -- the same fragment-replaces-registry path as a
        # short row read, one bucket over.
        for bucket, declared, actual in (
            ("active", plan.declared.active, counts.active),
            ("pending", plan.declared.pending, counts.pending),
            ("rejected", plan.declared.rejected, counts.rejected),
            ("tombstones", plan.declared.tombstones, counts.tombstones),
        ):
            if declared != actual:
                what = (
                    f"{declared} tombstones"
                    if bucket == "tombstones"
                    else f"{declared} {bucket} rows"
                )
                return (
                    f"refusing --apply: generation {plan.generation} declares "
                    f"{what} but {actual} were read. A short read would replace "
                    "the live registry with a fragment. Nothing was written."
                )
    if not plan.generation and not any((counts.active, counts.pending, counts.rejected)):
        return (
            f"refusing --apply: {plan.db_path} has no published generation and "
            f"{plan.data_dir} has no registry export to seed from. Publishing would "
            f"define the registry as {len(plan.added)} row(s). Nothing was written."
        )
    return ""


def backup_registry(db_path: Path, exports: Mapping[str, Path], backup_dir: Path) -> Path:
    """Copy the database and its exports before the write.

    The SQLite backup API is used rather than a file copy: in WAL mode the newest
    committed rows can still be in `-wal`, and a copy of the `.db` file alone can miss
    them. The copy is verified by SQLite itself, which is the only reader whose opinion
    counts.
    """
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    root = Path(backup_dir) / f"{Path(db_path).stem}.{stamp}"
    root.mkdir(parents=True, exist_ok=True)
    target = root / Path(db_path).name
    if target.exists():
        target.unlink()
    source = sqlite3.connect(str(db_path))
    destination = sqlite3.connect(str(target))
    try:
        source.backup(destination)
    finally:
        destination.close()
        source.close()
    for path in exports.values():
        for candidate in (Path(path), Path(f"{path}.gz")):
            if candidate.exists():
                shutil.copy2(candidate, root / candidate.name)
    return root


def apply_rows_sqlite(
    db_path: Path,
    rows: Sequence[Mapping[str, Any]],
    backup_dir: Path,
    *,
    expect_rows: int | None = None,
) -> dict[str, Any]:
    """Publish the register rows as a new SQLite registry generation.

    Order matters and is the same one `RegistryService._save_state` uses: stage and
    publish the generation, check the published hashes against the planned state, read
    the generation back, and only then delete old generations and regenerate the JSON
    exports. Reading back before the cleanup is load-bearing: a failed read-back must
    not have already deleted the generation it would fall back to.
    """
    from src.source_registry import save_json_atomic, save_registry_state_atomic
    from src.source_registry_write_lock import source_registry_write_lock
    from src.storage.baluffo_store import BaluffoStore
    from src.storage.source_registry_runtime import (
        SourceRegistryRuntimeStore,
        source_registry_state_hash,
        source_registry_tombstone_hash,
    )

    resolved = Path(db_path).expanduser().resolve()
    data_dir = resolved.parent
    with source_registry_write_lock(data_dir):
        plan = build_sqlite_plan(resolved, rows)
        refusal = sqlite_plan_refusal(plan)
        if refusal:
            raise SystemExit(refusal)
        if expect_rows is not None and len(plan.added) != expect_rows:
            raise SystemExit(
                f"expected {expect_rows} rows to add, the authority would receive "
                f"{len(plan.added)} ({len(plan.skipped)} already registered or "
                "tombstoned); nothing was written"
            )
        if not plan.added:
            print("nothing to add: every row is already registered or tombstoned")
            return {"added": 0, "generation": plan.generation, "backup": ""}

        # The backup happens before the store is opened. A directory that cannot be
        # written is a refusal, not a traceback: the operator must see that the registry
        # is untouched, not read a stack trace to work that out.
        try:
            backup_root = backup_registry(resolved, plan.exports, backup_dir)
        except OSError as exc:
            raise SystemExit(
                f"cannot write the backup to {backup_dir} ({exc}); nothing was written"
            ) from exc
        store = BaluffoStore(data_dir, db_name=resolved.name, defer_maintenance=True)
        try:
            runtime = SourceRegistryRuntimeStore(store)
            if runtime.current_generation() != plan.generation:
                raise SystemExit(
                    "the registry changed while planning; nothing was written. Re-run the dry run."
                )
            published = plan.state.with_active((*plan.state.active, *plan.added))
            # One storage edge: `replace_state`, its parity hash and the JSON export
            # writer all take a plain bucket dict, so the typed state becomes one here.
            buckets = published.buckets()
            summary = runtime.replace_state(
                state=buckets,
                tombstones=plan.tombstones,
                reason=REGISTRY_REASON_SQLITE_APPLY,
            )
            hashes = runtime.parity_hash()
            if hashes["stateHash"] != source_registry_state_hash(buckets) or hashes[
                "tombstoneHash"
            ] != source_registry_tombstone_hash(plan.tombstones):
                store.set_authority_mode(
                    "sourceRegistry",
                    "json",
                    reason="coverage_register_projection_mismatch",
                )
                raise SystemExit(
                    "the published generation does not match the planned state; the "
                    "authority is back on json and the exports were not touched"
                )
            readback = RegistryState.from_buckets(runtime.state_for_generation(summary.generation))
            present = {str(row.get("id") or "").strip().lower() for row in readback.active}
            wanted = {
                str(row.get("id") or "").strip().lower() for row in plan.added if row.get("id")
            }
            missing = wanted - present
            if missing:
                raise SystemExit(
                    f"read-back found {len(missing)} rows absent after publish: "
                    f"{sorted(missing)[:5]}"
                )
            runtime.cleanup_old_generations()
            save_registry_state_atomic(
                plan.exports["active"],
                plan.exports["pending"],
                plan.exports["rejected"],
                buckets,
            )
            save_json_atomic(plan.exports["tombstones"], plan.tombstones)
        finally:
            store.close()

    print(f"backup: {backup_root}")
    print(
        f"published generation {summary.generation}: added {len(plan.added)} active rows "
        f"(active now {len(published.active)}, skipped {len(plan.skipped)})"
    )
    print(f"exports regenerated beside {plan.exports['active']}")
    return {
        "added": len(plan.added),
        "generation": summary.generation,
        "backup": str(backup_root),
    }


__all__ = [
    "BUCKET_NAMES",
    "EXPORT_FILES",
    "REGISTRY_REASON_SQLITE_APPLY",
    "BucketCounts",
    "RegistrySnapshot",
    "RegistryState",
    "SqliteApplyPlan",
    "apply_rows_sqlite",
    "backup_registry",
    "build_sqlite_plan",
    "load_registry_ids",
    "load_registry_ids_from_db",
    "read_db_state",
    "sqlite_plan_refusal",
]
