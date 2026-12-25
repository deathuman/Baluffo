import gc
import os
import shutil
import stat
import threading
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from unittest import mock

from src.source_discovery import config as discovery_config

ROOT = Path(__file__).resolve().parents[2]
TEST_TMP_ROOT = ROOT / ".tmp" / "pytest"

# A leftover is only a leftover once no live process can still own it. The sweep
# runs at test session start in every xdist worker and in the child pytest processes
# tests spawn, so a younger directory belongs to a test some process is executing
# right now.
STALE_TMPDIR_MIN_AGE_S = 30 * 60.0


class WorkspaceCleanupError(RuntimeError):
    """A test workspace folder could not be removed."""


def make_workspace_tmpdir(prefix: str, *, root: Path = TEST_TMP_ROOT) -> Path:
    path = root / f"{prefix}-{uuid.uuid4().hex}"
    path.mkdir(parents=True, exist_ok=True)
    return path


def _make_writable(path: str | Path) -> None:
    try:
        target = Path(path)
        mode = target.stat().st_mode
        if target.is_dir():
            # Directories need execute on POSIX; stripping it makes every child
            # unremovable and turns a transient race into a permanent failure.
            os.chmod(target, mode | stat.S_IRWXU)
        else:
            os.chmod(target, mode | stat.S_IREAD | stat.S_IWRITE)
    except OSError:
        pass


_ABANDONED_TEST_WORKERS: set[threading.Thread] = set()


def _wait_for_test_background_workers(timeout_s: float = 5.0) -> None:
    """Join short-lived bridge workers a test may have left running.

    Availability checks, availability sweeps and feed cleanup write into the
    test workspace. A teardown that deletes the folder while one is still in
    flight races its writes on any OS, and on POSIX the retry loop used to
    chmod the directory into an unremovable state.
    """
    prefixes = (
        "baluffo-availability-",
        "jobs-availability-priority-manifest",
        "jobs-feed-cleanup-",
    )
    current = threading.current_thread()

    def _live() -> list[threading.Thread]:
        return [
            thread
            for thread in threading.enumerate()
            if thread is not current
            and thread.is_alive()
            and thread not in _ABANDONED_TEST_WORKERS
            and thread.name.startswith(prefixes)
        ]

    live = _live()
    if not live:
        return
    # Do not read a clock unless a worker exists: tests that patch global
    # time.monotonic with a finite iterator still run workspace teardown.
    deadline = time.perf_counter() + max(0.0, float(timeout_s))
    while live:
        for thread in live:
            remaining = deadline - time.perf_counter()
            if remaining <= 0:
                # A worker that outlives the wait is a persistent leak; pay for
                # it once instead of on every later workspace teardown.
                _ABANDONED_TEST_WORKERS.update(live)
                return
            thread.join(timeout=min(0.1, remaining))
        live = _live()


def stop_active_test_workers() -> None:
    """Stop fetch lifecycle watchers and join bridge workers that are still alive."""
    try:
        from src.bridge.task_launch_fetch_lifecycle import stop_fetch_lifecycle_watchers
    except ImportError:
        pass
    else:
        # The stop helper reads time.monotonic even when there is nothing to
        # stop, which breaks tests that replace it with a finite iterator.
        if any(
            thread.is_alive() and thread.name.startswith("fetch-lifecycle-watch-")
            for thread in threading.enumerate()
        ):
            stop_fetch_lifecycle_watchers(timeout_s=1.0)
    _wait_for_test_background_workers()


def release_workspace_handles() -> None:
    """Stop background test workers and close SQLite stores before deleting a folder.

    A leaked fetch lifecycle watcher or storage store kept ``baluffo-runtime.db`` open
    after a test, so Windows refused the delete and the old ``ignore_errors=True``
    left the folder behind for good.
    """
    stop_active_test_workers()
    try:
        from src.bridge.storage_health import close_storage_stores
    except ImportError:
        pass
    else:
        close_storage_stores()
    gc.collect()


def _remove_once(target: Path) -> list[str]:
    failures: list[str] = []

    def _on_error(func, raw_path, exc_info) -> None:
        del exc_info
        failed_path = Path(raw_path)
        if not failed_path.exists() and not failed_path.is_symlink():
            return
        _make_writable(failed_path)
        try:
            func(raw_path)
        except OSError as exc:
            failures.append(f"{failed_path}: {exc}")

    try:
        if target.is_dir() and not target.is_symlink():
            shutil.rmtree(target, onerror=_on_error)
        else:
            _make_writable(target)
            target.unlink()
    except OSError as exc:
        failures.append(f"{target}: {exc}")
    return failures


_REMOVAL_ATTEMPTS = 20
_REMOVAL_DELAY_S = 0.1


def remove_workspace_tmpdir(path: Path) -> None:
    """Remove one workspace folder, including read-only files, or raise.

    Windows refuses to delete a read-only file (for example a copied ``.git/objects``
    entry), and the old ``ignore_errors=True`` call hid that failure so every affected
    test left its folder behind for good. Stop leaked workers, clear read-only
    attributes, retry briefly for handles that are closing, and raise
    :class:`WorkspaceCleanupError` when anything is still there.
    """
    target = Path(path)
    if not target.exists() and not target.is_symlink():
        return
    stop_active_test_workers()
    failures: list[str] = []
    for attempt in range(_REMOVAL_ATTEMPTS):
        failures = _remove_once(target)
        if not target.exists() and not target.is_symlink():
            return
        release_workspace_handles()
        if attempt < _REMOVAL_ATTEMPTS - 1:
            time.sleep(_REMOVAL_DELAY_S)
    detail = "; ".join(failures) or f"{target} still exists"
    raise WorkspaceCleanupError(f"Could not remove test workspace folder {target}: {detail}")


def cleanup_stale_workspace_tmpdirs(
    *roots: Path, min_age_s: float = STALE_TMPDIR_MIN_AGE_S
) -> list[str]:
    """Remove older ``*`` folders under the workspace roots; return failure messages.

    Every test workspace folder is swept, whatever its prefix. The old sweep matched
    only ``pytest-*`` names, so ``reclaim-*``, ``admin-bridge-*``, ``task-launch-*`` and
    every other prefix stayed for good once a teardown failed. A directory's age is the
    only signal a separate process can rely on, so young directories are left alone and
    a crashed run's leftovers are collected on a later start or at session end.
    """
    cutoff = time.time() - min_age_s
    failures: list[str] = []
    for stale_root in roots:
        if not stale_root.exists():
            continue
        for child in stale_root.iterdir():
            if not child.is_dir():
                continue
            try:
                if child.stat().st_mtime > cutoff:
                    continue
            except OSError:
                continue
            try:
                remove_workspace_tmpdir(child)
            except WorkspaceCleanupError as exc:
                failures.append(str(exc))
    return failures


@contextmanager
def workspace_tmpdir(prefix: str):
    root = make_workspace_tmpdir(prefix)
    try:
        # The web-search cursor is real discovery state. Keep it inside the test
        # root so a test run cannot advance the cursor of the next test or of a
        # developer's local run.
        with mock.patch.object(
            discovery_config,
            "WEB_SEARCH_SEED_CURSOR_PATH",
            root / "web-search-seed-cursor.json",
        ):
            yield root
    finally:
        remove_workspace_tmpdir(root)
