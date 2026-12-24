"""Each refusal on the SQLite apply path must stop before any write.

The audit reproduced the worst case: a live generation whose state row declares 3,000
active rows while only a couple are readable, and the tool published its short read
over the live generation and then deleted it. The count guard exists for that. These
tests rebuild that fixture, and the other bad states, and check that the pre-existing
generation survives afterwards: same generation, same rows, same tombstones, no export
rewrite, no backup. The short-read and read-error tests also compare the database file
byte for byte.

Run with `-s` to see each refusal message as a transcript.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from tests.helpers.temp_paths import workspace_tmpdir
from tests.tools.coverage_apply_fixtures import (
    exports,
    row,
    run_plan,
    seed_store,
    snapshot,
)


def test_a_short_read_refuses_and_leaves_the_generation() -> None:
    """Declared 3,000, readable 2: the read is incomplete, so nothing may be published."""
    with workspace_tmpdir("coverage-guard-short-read") as tmp:
        root = Path(tmp)
        db_path = seed_store(root, [row(1), row(2)])
        conn = sqlite3.connect(str(db_path))
        conn.execute("update source_registry_state set active_count = 3000 where id = 1")
        conn.commit()
        conn.close()
        before = snapshot(db_path)
        before_bytes = db_path.read_bytes()

        try:
            run_plan(root, apply=True, extra=["--registry-db", str(db_path)])
        except SystemExit as exc:
            print(f"GUARD short-read: {exc}")
            assert "3000 active rows but 2 were read" in str(exc)
        else:  # pragma: no cover - the refusal is the behaviour under test
            raise AssertionError("a short read must refuse")

        assert snapshot(db_path) == before, "the live generation and its rows survive"
        assert db_path.read_bytes() == before_bytes, "the database is untouched byte for byte"
        assert not (root / "backups").exists(), "no backup is written for a refused plan"
        assert exports(db_path.parent) == [], "no export is regenerated"


def test_a_corrupt_store_refuses_before_any_write() -> None:
    """A store SQLite cannot open is reported, not published as an empty one."""
    with workspace_tmpdir("coverage-guard-read-error") as tmp:
        root = Path(tmp)
        db_path = seed_store(root, [row(1), row(2)])
        # A real corrupt database: the header no longer starts with the SQLite magic.
        # SQLite accepts the connection lazily, then fails the first read with
        # "file is not a database" -- the error a torn or overwritten store produces.
        db_path.write_bytes(b"not a sqlite database" + db_path.read_bytes()[20:])
        corrupted = db_path.read_bytes()

        try:
            run_plan(root, apply=True, extra=["--registry-db", str(db_path)])
        except SystemExit as exc:
            print(f"GUARD read-error: {exc}")
            assert "could not be read" in str(exc)
            assert "file is not a database" in str(exc)
        else:  # pragma: no cover - the refusal is the behaviour under test
            raise AssertionError("an unreadable store must refuse")

        assert db_path.read_bytes() == corrupted, "the database is untouched byte for byte"
        assert not (root / "backups").exists()
        assert exports(db_path.parent) == []


def test_a_corrupt_tombstone_refuses_before_the_publish() -> None:
    """A tombstone that does not parse is skipped by the read, so the set is short.

    Publishing it would drop deletions the live registry holds, and the cleanup would
    then delete the generation that still had them.
    """
    tombstones = {
        "greenhouse:slug:dead-a": {"sourceId": "greenhouse:slug:dead-a"},
        "greenhouse:slug:dead-b": {"sourceId": "greenhouse:slug:dead-b"},
    }
    with workspace_tmpdir("coverage-guard-tombstones") as tmp:
        root = Path(tmp)
        db_path = seed_store(root, [row(1)], tombstones=tombstones)
        conn = sqlite3.connect(str(db_path))
        conn.execute(
            "update source_registry_tombstones set payload_json = '{broken' "
            "where tombstone_key = 'greenhouse:slug:dead-b'"
        )
        conn.commit()
        conn.close()
        before = snapshot(db_path)
        # One of the two payloads no longer parses, so the typed read sees one.
        assert before.counts.tombstones == 1

        try:
            run_plan(root, apply=True, extra=["--registry-db", str(db_path)])
        except SystemExit as exc:
            print(f"GUARD tombstone: {exc}")
            assert "declares 2 tombstones but 1 were read" in str(exc)
        else:  # pragma: no cover - the refusal is the behaviour under test
            raise AssertionError("a short tombstone read must refuse")

        assert snapshot(db_path) == before, "the live generation and its tombstones survive"
        assert not (root / "backups").exists()
        assert exports(db_path.parent) == []


def test_a_json_authority_refuses_before_any_write() -> None:
    """A generation written while the app reads JSON would look applied and be inert."""
    with workspace_tmpdir("coverage-guard-json-mode") as tmp:
        root = Path(tmp)
        db_path = root / "runtime.db"
        conn = sqlite3.connect(str(db_path))
        conn.execute("create table storage_authority_modes (surface text, mode text)")
        conn.execute("insert into storage_authority_modes values ('sourceRegistry', 'json')")
        conn.commit()
        conn.close()
        before_bytes = db_path.read_bytes()

        try:
            run_plan(root, apply=True, extra=["--registry-db", str(db_path)])
        except SystemExit as exc:
            print(f"GUARD json-authority: {exc}")
            assert "not 'sqlite'" in str(exc)
        else:  # pragma: no cover - the refusal is the behaviour under test
            raise AssertionError("apply against a JSON-authority database must refuse")

        assert db_path.read_bytes() == before_bytes
        assert not (root / "backups").exists()
        assert exports(root) == []


def test_no_generation_and_no_seed_refuses(monkeypatch: pytest.MonkeyPatch) -> None:
    """No generation and no export is stated, not inferred from the temp path."""
    from src.storage.baluffo_store import BaluffoStore

    monkeypatch.setattr("src.source_registry.load_json_array", lambda *_a, **_k: [])
    monkeypatch.setattr("src.source_registry.load_json_object", lambda *_a, **_k: {})

    with workspace_tmpdir("coverage-guard-empty") as tmp:
        root = Path(tmp)
        data_dir = root / "data"
        store = BaluffoStore(data_dir, defer_maintenance=True)
        store.close()
        db_path = data_dir / "baluffo-runtime.db"
        before = snapshot(db_path)
        assert before.generation == ""

        try:
            run_plan(root, apply=True, extra=["--registry-db", str(db_path)])
        except SystemExit as exc:
            print(f"GUARD no-seed: {exc}")
            assert "no published generation" in str(exc)
        else:  # pragma: no cover - the refusal is the behaviour under test
            raise AssertionError("apply without a registry to seed from must refuse")

        assert snapshot(db_path) == before
        assert not (root / "backups").exists()
        assert exports(data_dir) == []


def test_an_expect_rows_mismatch_refuses_before_the_backup() -> None:
    """The planned write is asserted against an expected size before anything moves."""
    with workspace_tmpdir("coverage-guard-expect-rows") as tmp:
        root = Path(tmp)
        db_path = seed_store(root, [row(1)])
        before = snapshot(db_path)

        try:
            run_plan(
                root,
                apply=True,
                extra=["--registry-db", str(db_path), "--expect-rows", "2"],
            )
        except SystemExit as exc:
            print(f"GUARD expect-rows: {exc}")
            assert "expected 2 rows to add" in str(exc)
        else:  # pragma: no cover - the refusal is the behaviour under test
            raise AssertionError("an expect-rows mismatch must refuse")

        assert snapshot(db_path) == before
        assert not (root / "backups").exists()
        assert exports(db_path.parent) == []


def test_an_unwritable_backup_directory_refuses_before_the_publish() -> None:
    """No backup, no write. The refusal names the path instead of raising a traceback."""
    with workspace_tmpdir("coverage-guard-backup") as tmp:
        root = Path(tmp)
        db_path = seed_store(root, [row(1)])
        blocker = root / "not-a-directory"
        blocker.write_text("this file stands where the backup directory must go", "utf-8")
        before = snapshot(db_path)

        try:
            run_plan(
                root,
                apply=True,
                extra=[
                    "--registry-db",
                    str(db_path),
                    "--backup-dir",
                    str(blocker / "backups"),
                ],
            )
        except SystemExit as exc:
            print(f"GUARD backup-dir: {exc}")
            assert "cannot write the backup" in str(exc)
        else:  # pragma: no cover - the refusal is the behaviour under test
            raise AssertionError("an unwritable backup directory must refuse")

        assert snapshot(db_path) == before
        assert exports(db_path.parent) == []


def test_apply_refuses_while_authority_is_json_and_keeps_json_authority() -> None:
    from src.storage.baluffo_store import BaluffoStore, read_authority_mode_readonly

    with workspace_tmpdir("coverage-guard-json-authority") as tmp:
        root = Path(tmp)
        db_path = seed_store(root, [row(1)])
        store = BaluffoStore(db_path.parent, db_name=db_path.name, defer_maintenance=True)
        try:
            store.set_authority_mode("sourceRegistry", "json", reason="legacy")
        finally:
            store.close()
        before = snapshot(db_path)

        try:
            run_plan(root, apply=True, extra=["--registry-db", str(db_path)])
        except SystemExit as exc:
            assert "sourceRegistry authority is 'json'" in str(exc)
        else:  # pragma: no cover - refusal is the behaviour under test
            raise AssertionError("apply under json authority must refuse")

        assert snapshot(db_path) == before
        assert read_authority_mode_readonly(db_path.parent, "sourceRegistry") == "json"
