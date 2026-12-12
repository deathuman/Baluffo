from __future__ import annotations

import pytest

from src.storage import BaluffoStore
from tests.helpers.temp_paths import workspace_tmpdir


def test_scheduled_pass_notifies_the_observer_with_its_run_id() -> None:
    """The bridge needs the run id at the moment the pass starts.

    Every automatic start point (post-serve, the interval timer, the follow-up,
    a copy release, a hold release) funnels into the retention worker, so one
    notification there reaches the bridge for all of them.
    """
    with workspace_tmpdir("store-retention-observer-scheduled") as data_dir:
        with BaluffoStore(data_dir) as store:
            seen: list[dict[str, object]] = []
            store.set_retention_observer(seen.append)

            assert store.schedule_runtime_retention(reason="test", force=True) is True
            worker = store._retention_thread
            if worker is not None:
                worker.join(10)

    assert len(seen) == 1
    assert str(seen[0]["runId"]).startswith("retention_")
    assert seen[0]["running"] is True
    assert seen[0]["phase"] == "starting"
    assert seen[0]["reason"] == "test"


def test_direct_pass_notifies_the_observer_too() -> None:
    """The post-serve path calls the worker directly, not through the scheduler."""
    with workspace_tmpdir("store-retention-observer-direct") as data_dir:
        with BaluffoStore(data_dir) as store:
            seen: list[dict[str, object]] = []
            store.set_retention_observer(seen.append)

            assert store._run_runtime_retention(reason="post-serve") is True

    assert [row["runId"] for row in seen] == [store._retention_run_id]
    assert seen[0]["reason"] == "post-serve"


def test_a_refused_pass_notifies_nobody() -> None:
    """A held pass runs no work, so it must not open a task row for it."""
    with workspace_tmpdir("store-retention-observer-held") as data_dir:
        with BaluffoStore(data_dir, compaction_hold=True) as store:
            seen: list[dict[str, object]] = []
            store.set_retention_observer(seen.append)

            assert store._run_runtime_retention(reason="test") is False

    assert seen == []


def test_a_failing_observer_does_not_fail_the_pass(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A broken mirror leaves a warning, never an aborted cleanup."""
    with workspace_tmpdir("store-retention-observer-failure") as data_dir:
        caplog.set_level("WARNING", logger="src.storage.baluffo_store")
        with BaluffoStore(data_dir) as store:

            def boom(_status: dict[str, object]) -> None:
                raise RuntimeError("observer down")

            store.set_retention_observer(boom)

            assert store._run_runtime_retention(reason="test") is True
            status = store.runtime_retention_status()

    assert status["running"] is False
    assert status.get("status") != "failed"
    assert "retention observer failed" in caplog.text


def test_clearing_the_observer_stops_the_notifications() -> None:
    with workspace_tmpdir("store-retention-observer-cleared") as data_dir:
        with BaluffoStore(data_dir) as store:
            seen: list[dict[str, object]] = []
            store.set_retention_observer(seen.append)
            store.set_retention_observer(None)

            assert store._run_runtime_retention(reason="test") is True

    assert seen == []
