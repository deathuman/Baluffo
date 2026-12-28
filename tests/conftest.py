"""Pytest root conftest. Clear host desktop env before importing Baluffo modules.

``get_storage_defaults()`` and derived constants (e.g. ``DEFAULT_SOCIAL_CONFIG_PATH``) are
computed at import time. A leaked ``BALUFFO_DATA_DIR`` from a local EXE/smoke session would
poison the entire test process.
"""

from __future__ import annotations

import atexit
import os
import sys
import time
from collections.abc import Callable, Generator
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]

# Child interpreters that tests start (for example scripts/validate_source_sync.py) inherit
# os.environ, not this process's sys.path. Export the checkout root so repo imports such as
# ``src.*`` resolve in every subprocess the suite launches.
_PYTHONPATH_PARTS = [part for part in os.environ.get("PYTHONPATH", "").split(os.pathsep) if part]
if str(REPO_ROOT) not in _PYTHONPATH_PARTS:
    os.environ["PYTHONPATH"] = os.pathsep.join([str(REPO_ROOT), *_PYTHONPATH_PARTS])

_BALUFFO_RUNTIME_ISOLATION_KEYS = (
    "BALUFFO_DATA_DIR",
    "BALUFFO_SHIP_ROOT",
    "BALUFFO_INSTALL_ROOT",
    "BALUFFO_DISCOVERY_REPORT_PATH",
    "BALUFFO_DISCOVERY_LOG_PATH",
    "BALUFFO_DISCOVERY_RUN_ID",
    "BALUFFO_DISCOVERY_STARTED_AT",
    "BALUFFO_DESKTOP_MODE",
    "BALUFFO_STARTUP_PROBE",
)

for _key in _BALUFFO_RUNTIME_ISOLATION_KEYS:
    os.environ.pop(_key, None)

# The homepage-analysis worker transport spawns a process, and the suite keeps it off by default:
# a monkeypatched analysis seam is invisible inside a child interpreter, and a spawn per audit test
# is slow and host-dependent. The transport's own tests turn it on explicitly (monkeypatch.setenv),
# and every run outside pytest -- including the live audit -- is enabled unless the operator says
# otherwise. A host that exported the knob cannot change what the suite measures either.
_SUITE_DISABLED_PROCESS_TRANSPORTS = {
    "BALUFFO_DISCOVERY_HOMEPAGE_ANALYSIS_CHILD": "0",
}
for _key, _value in _SUITE_DISABLED_PROCESS_TRANSPORTS.items():
    os.environ[_key] = _value

import pytest

from tests.helpers.discovery_artifact_hygiene import (
    changed_discovery_audit_artifacts,
    format_discovery_audit_change,
    snapshot_discovery_audit_artifacts,
)

# Registered the same way for the transport-seam guard: tests/test_global_seam_guard.py loads the
# same fixture as a plugin to prove its failure path still bites (see the helper for why it exists).
from tests.helpers.global_seam_guard import global_seam_guard as global_seam_guard
from tests.helpers.temp_paths import (
    TEST_TMP_ROOT,
    WorkspaceCleanupError,
    cleanup_stale_workspace_tmpdirs,
    make_workspace_tmpdir,
    remove_workspace_tmpdir,
)

# Records which files each worker ran, so a shared-worker interleaving can be replayed instead of
# waited for again (see the helper for why that matters). Called from the hooks below rather than
# registered as a plugin: ``pytest_plugins`` is only allowed in a top-level conftest, and this file
# is not one -- the rootdir is the repository root.
from tests.helpers.xdist_assignment import (
    record_session_end,
    record_session_start,
    record_test_outcome,
    record_test_start,
    report_failing_workers,
)

CODEX_TMP_ROOT = TEST_TMP_ROOT
CODEX_TMP_ROOT.mkdir(parents=True, exist_ok=True)

_WORKSPACE_TMP_ROOT_PATHS = (
    REPO_ROOT / ".codex-test-tmp",
    REPO_ROOT / ".codex-tmp-tests",
    CODEX_TMP_ROOT,
)


def _report_stale_sweep_failures(failures: list[str]) -> None:
    if not failures:
        return
    print(
        f"Warning: {len(failures)} stale test workspace folder(s) could not be removed:",
        file=sys.stderr,
    )
    for failure in failures:
        print(f"  {failure}", file=sys.stderr)


@pytest.fixture(autouse=True)
def _clear_baluffo_runtime_env_each_test() -> Generator[None]:
    """Prevent one test (or host) from leaving desktop spawn env around for the next test."""
    for key in _BALUFFO_RUNTIME_ISOLATION_KEYS:
        os.environ.pop(key, None)
    for key, value in _SUITE_DISABLED_PROCESS_TRANSPORTS.items():
        os.environ[key] = value
    yield
    for key in _BALUFFO_RUNTIME_ISOLATION_KEYS:
        os.environ.pop(key, None)
    for key, value in _SUITE_DISABLED_PROCESS_TRANSPORTS.items():
        os.environ[key] = value


@pytest.fixture(autouse=True)
def _stop_lifecycle_reaper_each_test() -> Generator[None]:
    from src.bridge.lifecycle_reaper import stop_lifecycle_reaper

    stop_lifecycle_reaper()
    yield
    stop_lifecycle_reaper()


@pytest.fixture(autouse=True)
def _reset_storage_compaction_hold_each_test() -> Generator[None]:
    """Start every test with background VACUUMs unheld.

    The bridge holds compaction while any task row is active, and that hold is
    process-wide state in ``src.bridge.storage_health``. A test that starts a
    lifecycle run and never terminalizes it would otherwise hold the rebuild for
    every later test in the same process, which looks like a compaction bug in a
    completely different suite.
    """
    from src.bridge import storage_health, storage_task_rows

    storage_health.set_storage_compaction_hold(False)
    # A store a test leaves open would otherwise be baselined by the next
    # test's hold, consuming a read a test may have scripted per store.
    storage_health.close_storage_stores()
    storage_task_rows.set_task_lifecycle(None)
    yield


@pytest.fixture(scope="session")
def repo_root() -> Path:
    return REPO_ROOT


@pytest.fixture(scope="session", autouse=True)
def _assert_tests_do_not_mutate_repo_discovery_audits() -> Generator[None]:
    before = snapshot_discovery_audit_artifacts(REPO_ROOT)
    yield
    changed = changed_discovery_audit_artifacts(REPO_ROOT, before)
    if changed:
        pytest.fail(format_discovery_audit_change(REPO_ROOT, changed))


@pytest.fixture()
def codex_tmp_root() -> Path:
    CODEX_TMP_ROOT.mkdir(parents=True, exist_ok=True)
    return CODEX_TMP_ROOT


@pytest.fixture()
def tmp_path(make_test_root: Callable[[str], Path]) -> Path:
    """Repo-local replacement for PyTest's tmp_path fixture.

    Windows ACLs in this environment can make PyTest's built-in tmpdir cleanup
    unreliable, so we use the existing disposable workspace temp helper instead.
    """

    return make_test_root("pytest-tmp")


@pytest.fixture()
def make_test_root(codex_tmp_root: Path):
    created: list[Path] = []

    def _make(prefix: str) -> Path:
        root = make_workspace_tmpdir(prefix, root=codex_tmp_root)
        created.append(root)
        return root

    yield _make

    failures: list[str] = []
    for root in created:
        try:
            remove_workspace_tmpdir(root)
        except WorkspaceCleanupError as exc:
            failures.append(str(exc))
    if failures:
        raise WorkspaceCleanupError("\n".join(failures))


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line(
        "markers", "windows: Test requires Windows-specific APIs; skipped on Linux."
    )
    _claim_single_pytest_session(config)
    record_session_start(config)


def pytest_sessionstart(session: pytest.Session) -> None:
    del session
    _report_stale_sweep_failures(cleanup_stale_workspace_tmpdirs(*_WORKSPACE_TMP_ROOT_PATHS))


def pytest_runtest_logstart(nodeid: str, location: tuple[str, int | None, str]) -> None:
    """Feed the worker-assignment record the file each test is about to run from."""

    record_test_start(location)


def pytest_runtest_logreport(report: pytest.TestReport) -> None:
    """Keep the failing node ids, so a record can say which worker ran them."""

    record_test_outcome(report)


def pytest_sessionfinish(session: pytest.Session, exitstatus: int) -> None:
    """Write this worker's assignment record; never fails the run if it cannot be written."""

    record_session_end(session)
    # The controller finishes after every xdist worker. Keep the normal age gate:
    # a concurrent run in this checkout may still own young folders.
    if not os.environ.get("PYTEST_XDIST_WORKER"):
        _report_stale_sweep_failures(cleanup_stale_workspace_tmpdirs(*_WORKSPACE_TMP_ROOT_PATHS))


def pytest_unconfigure(config: pytest.Config) -> None:
    """After a sharded session with failures, print each failing worker's replay command."""

    report_failing_workers(config)


_SESSION_LOCK_STALE_S = 6 * 60 * 60


def _claim_single_pytest_session(config: pytest.Config) -> None:
    """Refuse to start a second pytest session against the same checkout.

    Why this exists, and why the obvious fixes do not work
    --------------------------------------------------------
    pytest 9.1.1 puts every ``tmp_path`` under ``.tmp/pytest/pytest-tmp-<uuid>``
    and **deletes sibling ``pytest-tmp-*`` directories when a session starts**
    (verified: a planted ``pytest-tmp-SENTINEL123`` does not survive a run). Two
    sessions in one checkout therefore race on a shared root, and one can remove
    the directory the other is still writing into. That is the proven cause of
    ``test_bridge_profile_summary_records_external_sample_failure`` failing with
    a ``FileNotFoundError`` from a plain ``Path.write_text``.

    Three candidate fixes were measured and all were no-ops on pytest 9.1.1,
    because ``tmp_path`` no longer derives from any of them:

    - ``--basetemp=.tmp/pytest/basetemp`` (what the npm scripts pin) - ignored;
      the observed root is the *parent* of the value, so a per-process suffix
      still resolves to the same shared ``.tmp/pytest``.
    - a deeper ``--basetemp`` (``.../run-<pid>/inner``) - still ignored.
    - ``PYTEST_DEBUG_TEMPROOT`` - ignored.

    ``tmp_path`` also already lands in a per-session UUID directory, so the
    recorded "shared basetemp" explanation was never the mechanism. What is left
    is to stop the sessions colliding at all, so a second run fails with an
    explanation instead of tearing out a live run's working directory.

    A lock is used rather than a PID-liveness probe because checking another
    process portably needs platform-specific calls; a run that has not finished
    in six hours was not a run.
    """
    # xdist workers are one logical session, not competing sessions: CI runs
    # `pytest -n auto --dist=loadfile`, and every worker process shares this
    # checkout and one basetemp by design. Locking them out would fail CI on
    # every run, which is exactly what happened before this exemption existed.
    # `PYTEST_XDIST_WORKER` is "controller" for the parent and "gwN" per worker.
    if os.environ.get("PYTEST_XDIST_WORKER"):
        return
    lock_dir = Path(__file__).resolve().parents[1] / ".tmp" / "pytest"
    lock_path = lock_dir / "session.lock"
    try:
        lock_dir.mkdir(parents=True, exist_ok=True)
        fd = os.open(lock_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    except FileExistsError:
        holder = _describe_lock_holder(lock_path)
        if holder is None:
            # Stale lock from a run that never released it; take it over.
            try:
                lock_path.unlink()
                fd = os.open(lock_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            except OSError:
                fd = None
        else:
            pytest.exit(
                "Another pytest session is already running against this checkout.\n"
                f"  holder: {holder}\n"
                "  Wait for it to finish, or delete "
                f"{lock_path} if you are certain no run is in flight.\n"
                "Two concurrent pytest sessions share .tmp/pytest and will delete "
                "each other's tmp_path directories.",
                returncode=4,
            )
    except OSError:
        return  # Never block a test run because the lock could not be created.

    if fd is None:
        return
    with os.fdopen(fd, "w", encoding="utf-8") as handle:
        handle.write(f"pid={os.getpid()}\nstarted={time.time():.0f}\n")
    # pytest 9 has no config.add_cleanup_handler, and atexit covers the normal
    # exit path. A hard kill leaves the lock behind, which the staleness check
    # above takes over.
    atexit.register(lambda: lock_path.unlink(missing_ok=True))


def _describe_lock_holder(lock_path: Path) -> str | None:
    """Return a human description of the lock's holder, or None if it is stale."""
    try:
        age = time.time() - lock_path.stat().st_mtime
        if age > _SESSION_LOCK_STALE_S:
            return None
        return lock_path.read_text(encoding="utf-8").strip().replace("\n", " ")
    except OSError:
        return None
