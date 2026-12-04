"""Rehearsal (§9): the dry run measures a copy and installs nothing.

These cases pin the gates a rehearsal shares with a real run — retention stopped
before the copy, the run limit, cancel cleanup, and the safety blockers it still
refuses — plus the report it leaves in the reclaim journal.
"""

from __future__ import annotations

import sqlite3
import threading
import time
from collections.abc import Callable, Generator
from pathlib import Path
from typing import Any

import pytest

from src.bridge import storage_health, storage_rebuild, storage_reclaim
from src.bridge.storage_rebuild import close_storage_rebuild_jobs
from src.storage import BaluffoStore, JobRuntimeStore, current_feed_rebuild
from src.storage.baluffo_store import DEFAULT_DB_NAME
from src.storage.current_feed_rebuild import (
    CONTENT_PARITY_TABLES,
    CurrentFeedRebuildError,
    rebuild_backup_path,
    rebuild_journal_path,
    rebuild_staging_path,
)
from tests.helpers.temp_paths import workspace_tmpdir


def _row(index: int) -> dict[str, object]:
    return {
        "id": index,
        "title": f"Job {index}",
        "company": "Studio",
        "city": "Amsterdam",
        "country": "Netherlands",
        "jobLink": f"https://example.test/jobs/{index}",
        "source": "Example",
        "sourceJobId": f"job-{index}",
        "status": "active",
        "firstSeenAt": "2026-11-15T10:00:00Z",
        "lastSeenAt": "2026-11-15T10:00:00Z",
        "sourceBundle": [],
    }


def _seed(data_dir: Path, *, generations: int = 2) -> None:
    with BaluffoStore(data_dir) as store:
        runtime = JobRuntimeStore(store, now_iso=lambda: "2026-11-15T10:00:00Z")
        for index in range(generations):
            runtime.replace_feed(run_id=f"fetch_{index}", rows=[_row(index)])


MIB = 1024 * 1024
GIB = 1024 * MIB
TERMINAL = storage_reclaim.RECLAIM_TERMINAL_STATUSES


def _bloat_verdict(*, blockers: list[str] | None = None) -> dict[str, Any]:
    return {
        "verdict": "bloat",
        "ratio": 0.2,
        "reclaimable": 2 * GIB,
        "databaseBytes": 10 * GIB,
        "freelistBytes": 0,
        "currentGenerationEstimatedBytes": 40 * MIB,
        "historicalGenerationEstimatedBytes": 2 * GIB,
        "historicalGenerationCount": 2,
        "estimatedReclaimableBytes": 2 * GIB,
        "reclaimableBasis": "payload-sample+freelist",
        "candidateGenerationCount": 0,
        "capReached": False,
        "blockers": list(blockers or []),
        "cooldownRemainingHours": 0.0,
    }


def _wait_for(predicate: Callable[[], bool], timeout: float) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.05)
    return predicate()


def _status(data_dir: Path) -> str:
    return str(storage_reclaim.get_storage_reclaim_payload(data_dir)["storageReclaim"]["status"])


def _close_rehearsal_stores() -> None:
    """Close every store a rehearsal opened, inside that test's own run.

    The rehearsal's own job opens the store: ``_compute_verdict`` calls
    ``get_storage_store``, which caches it per data dir. ``tests/conftest.py``
    closes open stores only *before* a test, so without this the store stays
    open for the rest of its run and the last test of a session leaks.
    """
    storage_health.close_storage_stores()


# A case hands the store it opened here; the teardown below closes it and
# asserts it closed what it was handed, so deleting that close cannot pass.
_HANDED_TO_TEARDOWN: list[BaluffoStore] = []


@pytest.fixture(autouse=True)
def _close_rehearsal_stores_each_test() -> Generator[None]:
    yield
    _close_rehearsal_stores()
    handed = list(_HANDED_TO_TEARDOWN)
    _HANDED_TO_TEARDOWN.clear()
    assert all(store._closed for store in handed)


def test_a_rehearsal_measures_the_copy_and_installs_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with workspace_tmpdir("reclaim-rehearsal") as data_dir:
        _seed(data_dir, generations=2)
        db_path = data_dir / DEFAULT_DB_NAME
        # A rehearsal is the step that precedes enabling auto mode, so an `ok`
        # verdict and an `auto-disabled` blocker must still let it measure.
        monkeypatch.setattr(
            storage_reclaim,
            "_compute_verdict",
            lambda *_args, **_kwargs: {
                **_bloat_verdict(blockers=["auto-disabled"]),
                "verdict": "ok",
            },
        )
        try:
            started = storage_reclaim.start_storage_reclaim(data_dir, rehearsal=True)
            assert started["started"] is True, started
            assert started["storageReclaim"]["mode"] == "rehearsal"
            assert _wait_for(lambda: _status(data_dir) in TERMINAL, 60.0)
            payload = storage_reclaim.get_storage_reclaim_payload(data_dir)["storageReclaim"]
            journal = storage_reclaim.read_reclaim_journal(data_dir)
            live_jobs = sqlite3.connect(db_path).execute("SELECT COUNT(*) FROM jobs").fetchone()[0]
            staging_exists = rebuild_staging_path(db_path, run_id=str(started["runId"])).exists()
            scratch_exists = storage_reclaim.rehearsal_journal_path(data_dir).exists()
            rebuild_journal_exists = rebuild_journal_path(db_path).exists()
            backup_exists = rebuild_backup_path(db_path).exists()
        finally:
            storage_reclaim.close_storage_reclaim_jobs()
            close_storage_rebuild_jobs()

    assert payload["status"] == "complete", payload
    assert payload["mode"] == "rehearsal"
    assert journal is not None
    assert journal["mode"] == "rehearsal"
    assert journal["status"] == "complete"
    assert journal["finishedAt"]
    result = journal["result"]
    assert result["stagingBytes"] > 0
    assert result["reclaimedBytes"] >= 0
    assert result["durationMs"] >= 0
    assert result["tableCounts"]["jobs"] == 1
    assert result["validation"]["quickCheck"] == "ok"
    assert set(result["copyDigests"]) == set(CONTENT_PARITY_TABLES)
    assert result["freeBytes"] > 0
    assert result["requiredFreeBytes"] > 0
    # A rehearsal keeps none of what it made and changes nothing it read.
    assert live_jobs == 2
    assert staging_exists is False
    assert scratch_exists is False
    assert rebuild_journal_exists is False
    assert backup_exists is False


def test_an_automatic_rehearsal_arms_an_unarmed_host(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with workspace_tmpdir("reclaim-rehearsal-auto-arm") as data_dir:
        _seed(data_dir, generations=2)
        # The state this regression pins: nothing has armed auto yet, so the
        # verdict carries `auto-disabled`. An automatic rehearsal is precisely the
        # measurement that removes it, and refusing it leaves the host stuck.
        monkeypatch.setattr(
            storage_reclaim,
            "_compute_verdict",
            lambda *_args, **_kwargs: _bloat_verdict(blockers=["auto-disabled"]),
        )
        try:
            started = storage_reclaim.start_storage_reclaim(data_dir, auto=True, rehearsal=True)
            assert started["started"] is True, started
            assert _wait_for(lambda: _status(data_dir) in TERMINAL, 60.0)
            journal = storage_reclaim.read_reclaim_journal(data_dir)
        finally:
            storage_reclaim.close_storage_reclaim_jobs()
            close_storage_rebuild_jobs()

    assert journal is not None
    assert journal["status"] == "complete"
    assert journal["auto"] is True
    assert journal["autoArm"]["armed"] is True
    assert journal["autoArm"]["reason"] == "rehearsal-adequate"


def test_an_automatic_rehearsal_does_not_bypass_the_kill_switch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(storage_reclaim.RECLAIM_AUTO_ENABLED_ENV, "0")
    # The verdict does not have to name the switch: the start guard owns it.
    monkeypatch.setattr(
        storage_reclaim,
        "_compute_verdict",
        lambda *_args, **_kwargs: _bloat_verdict(),
    )
    with workspace_tmpdir("reclaim-rehearsal-kill-switch") as data_dir:
        try:
            result = storage_reclaim.start_storage_reclaim(data_dir, auto=True, rehearsal=True)
        finally:
            storage_reclaim.close_storage_reclaim_jobs()

    assert result["started"] is False
    assert result["reason"] == "auto-disabled"


def test_a_rehearsal_stops_runtime_retention_before_copying(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[str] = []
    real_copy_table = current_feed_rebuild._copy_table

    def stop_retention(_store: Any) -> bool:
        events.append("retention")
        return False

    def recording_copy_table(*args: Any, **kwargs: Any) -> int:
        events.append("copy")
        return real_copy_table(*args, **kwargs)

    with workspace_tmpdir("reclaim-rehearsal-retention") as data_dir:
        _seed(data_dir, generations=2)
        monkeypatch.setattr(storage_rebuild, "stop_runtime_retention_for_copy", stop_retention)
        monkeypatch.setattr(current_feed_rebuild, "_copy_table", recording_copy_table)
        try:
            started = storage_reclaim.start_storage_reclaim(data_dir, rehearsal=True)
            assert started["started"] is True, started
            assert _wait_for(lambda: _status(data_dir) in TERMINAL, 60.0)
            status = _status(data_dir)
        finally:
            storage_reclaim.close_storage_reclaim_jobs()
            close_storage_rebuild_jobs()

    assert status == "complete"
    # A real run stops retention before its copy; the rehearsal must not read a
    # database the reclaimer is still deleting from.
    assert events[:2] == ["retention", "copy"]


def test_a_rehearsal_settles_cancelled_when_the_copy_gate_is_busy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    gate_attempts: list[bool] = []
    copied: list[str] = []

    with workspace_tmpdir("reclaim-rehearsal-copy-busy") as data_dir:
        _seed(data_dir, generations=2)
        db_path = data_dir / DEFAULT_DB_NAME
        monkeypatch.setattr(
            storage_reclaim,
            "_compute_verdict",
            lambda *_args, **_kwargs: _bloat_verdict(),
        )
        store = storage_health.get_storage_store(data_dir)

        def busy_gate() -> bool:
            gate_attempts.append(True)
            return False

        monkeypatch.setattr(store, "acquire_copy_hold", busy_gate)

        def record_copy(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
            copied.append("copy")
            return {}

        monkeypatch.setattr(storage_reclaim, "rebuild_current_feed_database", record_copy)
        try:
            started = storage_reclaim.start_storage_reclaim(data_dir, rehearsal=True)
            assert started["started"] is True, started
            assert _wait_for(lambda: _status(data_dir) in TERMINAL, 60.0)
            payload = storage_reclaim.get_storage_reclaim_payload(data_dir)["storageReclaim"]
            journal = storage_reclaim.read_reclaim_journal(data_dir)
            live_jobs = sqlite3.connect(db_path).execute("SELECT COUNT(*) FROM jobs").fetchone()[0]
            staging_exists = rebuild_staging_path(db_path, run_id=str(started["runId"])).exists()
        finally:
            storage_reclaim.close_storage_reclaim_jobs()
            close_storage_rebuild_jobs()

    retry_message = (
        "a compaction started before the rehearsal copy hold could be taken; "
        "retry when storage maintenance is idle"
    )
    assert gate_attempts == [True]
    assert payload["status"] == "cancelled", payload
    assert payload["error"] == retry_message
    assert journal is not None
    assert journal["status"] == "cancelled"
    assert journal["error"] == retry_message
    # A busy gate stops the rehearsal before it makes or claims any copy.
    assert copied == []
    assert live_jobs == 2
    assert staging_exists is False


def test_a_rehearsal_holds_the_copy_gate_against_post_serve_compaction(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    compactions: list[str] = []
    copy_started = threading.Event()
    attempt_done = threading.Event()
    real_copy_table = current_feed_rebuild._copy_table

    def copy_table_waiting_for_maintenance(*args: Any, **kwargs: Any) -> int:
        copy_started.set()
        # Hold the copy here until the post-serve attempt has run, so the gate
        # is provably held while the copy reads the live database.
        assert attempt_done.wait(10)
        return real_copy_table(*args, **kwargs)

    with workspace_tmpdir("reclaim-rehearsal-copy-hold") as data_dir:
        _seed(data_dir, generations=2)
        monkeypatch.setattr(current_feed_rebuild, "_copy_table", copy_table_waiting_for_maintenance)
        store: BaluffoStore | None = None
        try:
            started = storage_reclaim.start_storage_reclaim(data_dir, rehearsal=True)
            assert started["started"] is True, started
            assert copy_started.wait(10)
            store = storage_health.get_storage_store(data_dir)

            def record_vacuum(*, reason: str = "") -> dict[str, Any]:
                compactions.append(reason)
                return {"status": "ok", "reason": reason}

            monkeypatch.setattr(store, "vacuum", record_vacuum)
            monkeypatch.setattr(store, "_compaction_needed", lambda _sizes: True)
            monkeypatch.setattr(store, "_run_wal_maintenance", lambda **_kwargs: None)
            # Without the copy hold this attempt would compact immediately; the
            # hold must be what stops it, not the idle window.
            monkeypatch.setattr(store, "effective_vacuum_idle_s", lambda _bytes: 0.0)
            try:
                store._run_post_serve_maintenance(reason="post-serve", grace_s=0.0)
                held = store.compaction_status()
                # Capture only the copy's window: a later, legitimate compaction
                # once the hold is released is not what this test is about.
                during_copy = list(compactions)
            finally:
                attempt_done.set()
            assert _wait_for(lambda: _status(data_dir) in TERMINAL, 60.0)
            payload = storage_reclaim.get_storage_reclaim_payload(data_dir)["storageReclaim"]
            # The rehearsal's finally cleared the hold on the store it copied
            # from, so the next copy can take it.
            assert store._copy_hold is False
        finally:
            attempt_done.set()
            storage_reclaim.close_storage_reclaim_jobs()
            close_storage_rebuild_jobs()

    assert payload["status"] == "complete", payload
    assert during_copy == []
    assert held["status"] == "held-active-task"


def test_a_rehearsal_fails_when_retention_will_not_stop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with workspace_tmpdir("reclaim-rehearsal-retention-stuck") as data_dir:
        _seed(data_dir, generations=2)
        db_path = data_dir / DEFAULT_DB_NAME

        def refusing_stop(_store: Any) -> bool:
            raise CurrentFeedRebuildError(
                "the background retention pass did not stop before the rebuild wait expired"
            )

        monkeypatch.setattr(storage_rebuild, "stop_runtime_retention_for_copy", refusing_stop)
        try:
            started = storage_reclaim.start_storage_reclaim(data_dir, rehearsal=True)
            assert started["started"] is True, started
            assert _wait_for(lambda: _status(data_dir) in TERMINAL, 60.0)
            payload = storage_reclaim.get_storage_reclaim_payload(data_dir)["storageReclaim"]
            journal = storage_reclaim.read_reclaim_journal(data_dir)
            live_jobs = sqlite3.connect(db_path).execute("SELECT COUNT(*) FROM jobs").fetchone()[0]
            leftovers = sorted(
                path.name
                for path in data_dir.iterdir()
                if path.name.endswith(".tmp") or "rehearsal" in path.name
            )
        finally:
            storage_reclaim.close_storage_reclaim_jobs()
            close_storage_rebuild_jobs()

    assert payload["status"] == "failed", payload
    assert journal is not None
    assert "did not stop" in journal["error"]
    # Nothing was copied, so nothing was left behind either.
    assert live_jobs == 2
    assert leftovers == []


def test_a_rehearsal_fails_at_the_run_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    with workspace_tmpdir("reclaim-rehearsal-limit") as data_dir:
        _seed(data_dir, generations=2)
        db_path = data_dir / DEFAULT_DB_NAME
        monkeypatch.setattr(storage_reclaim, "RECLAIM_MAX_RUN_S", 0.0)
        try:
            started = storage_reclaim.start_storage_reclaim(data_dir, rehearsal=True)
            assert started["started"] is True, started
            assert _wait_for(lambda: _status(data_dir) in TERMINAL, 60.0)
            payload = storage_reclaim.get_storage_reclaim_payload(data_dir)["storageReclaim"]
            journal = storage_reclaim.read_reclaim_journal(data_dir)
            live_jobs = sqlite3.connect(db_path).execute("SELECT COUNT(*) FROM jobs").fetchone()[0]
            leftovers = sorted(
                path.name
                for path in data_dir.iterdir()
                if path.name.endswith(".tmp") or "rehearsal" in path.name
            )
        finally:
            storage_reclaim.close_storage_reclaim_jobs()
            close_storage_rebuild_jobs()

    assert payload["status"] == "failed", payload
    assert journal is not None
    assert "run limit" in journal["error"]
    # The limit stops the copy and still cleans up after it.
    assert live_jobs == 2
    assert leftovers == []


def test_a_cancelled_rehearsal_removes_its_staging_and_scratch_journal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    real_copy_table = current_feed_rebuild._copy_table
    cancelled: list[int] = []

    with workspace_tmpdir("reclaim-rehearsal-cancel") as data_dir:
        _seed(data_dir, generations=2)
        db_path = data_dir / DEFAULT_DB_NAME

        def cancel_on_first_table(*args: Any, **kwargs: Any) -> int:
            if not cancelled:
                cancelled.append(1)
                journal = storage_reclaim.read_reclaim_journal(data_dir) or {}
                storage_reclaim.cancel_storage_reclaim(data_dir, str(journal.get("runId") or ""))
            return real_copy_table(*args, **kwargs)

        monkeypatch.setattr(current_feed_rebuild, "_copy_table", cancel_on_first_table)
        try:
            started = storage_reclaim.start_storage_reclaim(data_dir, rehearsal=True)
            assert started["started"] is True, started
            assert _wait_for(lambda: _status(data_dir) in TERMINAL, 60.0)
            payload = storage_reclaim.get_storage_reclaim_payload(data_dir)["storageReclaim"]
            journal = storage_reclaim.read_reclaim_journal(data_dir)
            live_jobs = sqlite3.connect(db_path).execute("SELECT COUNT(*) FROM jobs").fetchone()[0]
            leftovers = sorted(
                path.name
                for path in data_dir.iterdir()
                if path.name.endswith(".tmp") or "rehearsal" in path.name
            )
            hold = storage_health.storage_reclaim_hold_status()
        finally:
            storage_reclaim.close_storage_reclaim_jobs()
            close_storage_rebuild_jobs()

    assert payload["status"] == "cancelled", payload
    assert journal is not None
    assert journal["status"] == "cancelled"
    assert live_jobs == 2
    # The staging copy and the scratch journal both belong to the run.
    assert leftovers == []
    assert hold["active"] is False


def test_a_failed_rehearsal_still_removes_its_staging_and_scratch_journal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with workspace_tmpdir("reclaim-rehearsal-failure") as data_dir:
        _seed(data_dir, generations=2)
        db_path = data_dir / DEFAULT_DB_NAME

        def exploding_copy(
            db_path: Path,
            staging: Path,
            *,
            journal_path: Path,
            **_kwargs: Any,
        ) -> dict[str, Any]:
            # Leave behind exactly what a real copy would before it fails.
            staging.write_text("partial", encoding="utf-8")
            journal_path.write_text("{", encoding="utf-8")
            raise CurrentFeedRebuildError("the copy exploded")

        monkeypatch.setattr(storage_reclaim, "rebuild_current_feed_database", exploding_copy)
        try:
            started = storage_reclaim.start_storage_reclaim(data_dir, rehearsal=True)
            assert started["started"] is True, started
            assert _wait_for(lambda: _status(data_dir) in TERMINAL, 60.0)
            payload = storage_reclaim.get_storage_reclaim_payload(data_dir)["storageReclaim"]
            journal = storage_reclaim.read_reclaim_journal(data_dir)
            live_jobs = sqlite3.connect(db_path).execute("SELECT COUNT(*) FROM jobs").fetchone()[0]
            leftovers = sorted(
                path.name
                for path in data_dir.iterdir()
                if path.name.endswith(".tmp") or "rehearsal" in path.name
            )
            store = storage_health.get_storage_store(data_dir)
            hold = storage_health.storage_reclaim_hold_status()
        finally:
            storage_reclaim.close_storage_reclaim_jobs()
            close_storage_rebuild_jobs()

    assert payload["status"] == "failed", payload
    assert journal is not None
    # The panel gets a plain sentence; the class name and the detail stay journaled.
    # The journal is the writer's own output, so this also pins that the sentence
    # is persisted for the restore path rather than only held in memory.
    assert payload["error"] == "the copy failed validation, so nothing was installed."
    assert journal["operatorError"] == payload["error"]
    assert "CurrentFeedRebuildError" in journal["error"]
    assert "the copy exploded" in journal["error"]
    assert live_jobs == 2
    assert leftovers == []
    # A failure must release the container hold and the copy gate in the same
    # finally, so the next copy is not blocked by this one.
    assert hold["active"] is False
    assert store._copy_hold is False


def test_a_cancel_during_the_retention_stop_settles_cancelled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def stop_then_cancel(_store: Any) -> bool:
        journal = storage_reclaim.read_reclaim_journal(data_dir) or {}
        storage_reclaim.cancel_storage_reclaim(data_dir, str(journal.get("runId") or ""))
        # The retention pass may still refuse to stop after the cancel.
        raise CurrentFeedRebuildError("the background retention pass did not stop")

    with workspace_tmpdir("reclaim-rehearsal-cancel-stop") as data_dir:
        _seed(data_dir, generations=2)
        monkeypatch.setattr(storage_rebuild, "stop_runtime_retention_for_copy", stop_then_cancel)
        try:
            started = storage_reclaim.start_storage_reclaim(data_dir, rehearsal=True)
            assert started["started"] is True, started
            assert _wait_for(lambda: _status(data_dir) in TERMINAL, 60.0)
            payload = storage_reclaim.get_storage_reclaim_payload(data_dir)["storageReclaim"]
            journal = storage_reclaim.read_reclaim_journal(data_dir)
            hold = storage_health.storage_reclaim_hold_status()
        finally:
            storage_reclaim.close_storage_reclaim_jobs()
            close_storage_rebuild_jobs()

    assert payload["status"] == "cancelled", payload
    assert journal is not None
    assert journal["status"] == "cancelled"
    assert hold["active"] is False


def test_a_slow_validation_keeps_the_container_hold(monkeypatch: pytest.MonkeyPatch) -> None:
    real_validate = current_feed_rebuild.validate_rebuilt_database
    observed: list[bool] = []

    def slow_validate(*args: Any, **kwargs: Any) -> dict[str, Any]:
        # The copy reports nothing between its last batch and the validation
        # result, so a task start arriving here is what used to free the hold.
        until = time.monotonic() + 3.5
        while time.monotonic() < until:
            observed.append(bool(storage_health.storage_reclaim_hold_status()["active"]))
            time.sleep(0.2)
        return real_validate(*args, **kwargs)

    with workspace_tmpdir("reclaim-rehearsal-validation") as data_dir:
        _seed(data_dir, generations=2)
        monkeypatch.setattr(current_feed_rebuild, "validate_rebuilt_database", slow_validate)
        # Both clocks are shortened so the test can witness a stall without
        # waiting the production minute; they keep their production ordering.
        monkeypatch.setattr(storage_health, "RECLAIM_HOLD_HEARTBEAT_TIMEOUT_S", 2.5)
        monkeypatch.setattr(storage_reclaim, "RECLAIM_HOLD_PULSE_S", 0.2)
        try:
            started = storage_reclaim.start_storage_reclaim(data_dir, rehearsal=True)
            assert started["started"] is True, started
            assert _wait_for(lambda: _status(data_dir) in TERMINAL, 60.0)
            payload = storage_reclaim.get_storage_reclaim_payload(data_dir)["storageReclaim"]
        finally:
            storage_reclaim.close_storage_reclaim_jobs()
            close_storage_rebuild_jobs()

    assert payload["status"] == "complete", payload
    # Several reads spread across more than one stall timeout, none of them
    # past it: the pulse refreshed the hold the validation itself cannot.
    assert len(observed) >= 8, observed
    assert all(observed), observed


def test_a_rehearsal_still_refuses_a_safety_blocker(monkeypatch: pytest.MonkeyPatch) -> None:
    with workspace_tmpdir("reclaim-rehearsal-blocked") as data_dir:
        _seed(data_dir)
        monkeypatch.setattr(
            storage_reclaim,
            "_compute_verdict",
            lambda *_args, **_kwargs: _bloat_verdict(blockers=["active-task"]),
        )

        result = storage_reclaim.start_storage_reclaim(data_dir, rehearsal=True)
        journal = storage_reclaim.read_reclaim_journal(data_dir)

    assert result["started"] is False
    assert result["reason"] == "active-task"
    assert journal is None


def test_operator_failure_text_never_leaks_a_class_name() -> None:
    """The status line explains a failure; the raw exception stays in the journal."""
    assert (
        storage_reclaim._failure_text(storage_reclaim.ContentParityMismatch("a row changed"))
        == "the copy did not match the live feed, so nothing was installed."
    )
    assert (
        storage_reclaim._failure_text(sqlite3.OperationalError("database is locked"))
        == "the database could not be read or written during the copy."
    )
    assert storage_reclaim._failure_text(RuntimeError("boom")) == (
        "the run failed before it finished. The journal has the detail."
    )
    # A path that recorded no sentence still may not show a class prefix.
    assert storage_reclaim._operator_error("RuntimeError: boom") == (
        "the run failed before it finished. The journal has the detail."
    )
    # Restart and run-limit messages are already operator text.
    assert (
        storage_reclaim._operator_error("the bridge restarted before the run finished")
        == "the bridge restarted before the run finished"
    )


def test_a_rehearsal_store_is_closed_by_the_module_teardown(
    monkeypatch: pytest.MonkeyPatch,
    request: pytest.FixtureRequest,
) -> None:
    """The rehearsal job opens a store, and this module's teardown closes it.

    The store is the one ``_compute_verdict`` opened and cached, so this also
    pins the caching that makes the close the job's store rather than a new one.
    """
    # The fix is the module's autouse close; deleting it must fail this case.
    assert "_close_rehearsal_stores_each_test" in request.fixturenames
    with workspace_tmpdir("reclaim-rehearsal-store-close") as data_dir:
        _seed(data_dir, generations=2)
        monkeypatch.setattr(
            storage_reclaim,
            "_compute_verdict",
            lambda *_args, **_kwargs: _bloat_verdict(),
        )
        try:
            started = storage_reclaim.start_storage_reclaim(data_dir, rehearsal=True)
            assert started["started"] is True, started
            assert _wait_for(lambda: _status(data_dir) in TERMINAL, 60.0)
            # Whatever store the rehearsal opened is still open here: the
            # module's autouse teardown is what closes it, so hand it over and
            # let that teardown's own assertion fail if it stops closing.
            store = storage_health.get_storage_store(data_dir)
            assert store._closed is False
            _HANDED_TO_TEARDOWN.append(store)
        finally:
            storage_reclaim.close_storage_reclaim_jobs()
            close_storage_rebuild_jobs()
