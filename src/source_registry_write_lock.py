"""Cross-process serialization for source-registry read-modify-write mutations.

The bridge admin routes and the discovery worker both publish whole registry
states. Each mutation is a read, a merge, and a whole-state write, so two
writers that interleave silently drop the other's row: the second write replaces
the state the first one published. This lock makes that read-merge-write one
critical section across threads and processes, so a discovery approval and an
admin demotion compose instead of overwriting each other.

It is deliberately a separate lock from the jobs-feed reconciliation lock:
registry mutations are short and must not queue behind a multi-minute feed
publication.
"""

from __future__ import annotations

import errno
import os
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, BinaryIO, cast

REGISTRY_WRITE_LOCK_FILENAME = ".source-registry-write.lock"
REGISTRY_WRITE_REFUSAL_FILENAME = ".source-registry-write-refused"
DEFAULT_LOCK_TIMEOUT_S = 300.0
_RETRY_DELAY_S = 0.05
_CONTENDED_LOCK_ERRNOS = {errno.EACCES, errno.EAGAIN, errno.EWOULDBLOCK, errno.EDEADLK}
_THREAD_STATE = threading.local()


def _held_lock_keys() -> set[str]:
    held = getattr(_THREAD_STATE, "held", None)
    if held is None:
        held = set()
        _THREAD_STATE.held = held
    return held


class SourceRegistryWriteLockTimeout(TimeoutError):
    """The registry write lock stayed held by another writer past the deadline."""


class SourceRegistryWriteRefusedError(RuntimeError):
    """Registry mutations are refused after a refused SQLite authority move."""


_REFUSED_ROOTS_LOCK = threading.Lock()
_REFUSED_ROOTS: dict[str, str] = {}


def _root_key(data_dir: Path | str) -> str:
    return os.path.normcase(str(Path(data_dir).expanduser().resolve()))


def _refusal_marker_path(data_dir: Path | str) -> Path:
    return Path(data_dir).expanduser().resolve() / REGISTRY_WRITE_REFUSAL_FILENAME


def is_source_registry_write_path(path: Path | str) -> bool:
    name = Path(path).name
    return name.startswith("source-registry-") or name == "source-approval-state.json"


def _write_refusal_marker(data_dir: Path | str, reason: str) -> None:
    marker = _refusal_marker_path(data_dir)
    tmp = marker.with_name(f"{marker.name}.{os.getpid()}.{time.time_ns()}.tmp")
    try:
        marker.parent.mkdir(parents=True, exist_ok=True)
        tmp.write_text(reason, encoding="utf-8", newline="\n")
        os.replace(tmp, marker)
    except OSError:
        try:
            tmp.unlink()
        except OSError:
            pass


def refuse_source_registry_writes(data_dir: Path | str, *, reason: str) -> None:
    """Block registry writes rooted at ``data_dir`` in this and child processes."""
    normalized_reason = str(reason or "authority_move_refused")
    with _REFUSED_ROOTS_LOCK:
        _REFUSED_ROOTS[_root_key(data_dir)] = normalized_reason
    _write_refusal_marker(data_dir, normalized_reason)


def clear_source_registry_write_refusal(data_dir: Path | str) -> None:
    with _REFUSED_ROOTS_LOCK:
        _REFUSED_ROOTS.pop(_root_key(data_dir), None)
    try:
        _refusal_marker_path(data_dir).unlink()
    except OSError:
        pass


def source_registry_write_refusal_reason(data_dir: Path | str) -> str:
    with _REFUSED_ROOTS_LOCK:
        reason = _REFUSED_ROOTS.get(_root_key(data_dir), "")
    if reason:
        return reason
    marker = _refusal_marker_path(data_dir)
    if not marker.is_file():
        return ""
    try:
        return marker.read_text(encoding="utf-8").strip()
    except OSError:
        return ""


def ensure_source_registry_writes_allowed(data_dir: Path | str) -> None:
    reason = source_registry_write_refusal_reason(data_dir)
    if reason:
        raise SourceRegistryWriteRefusedError(f"source registry writes are refused: {reason}")


def _acquire(handle: BinaryIO, *, timeout_s: float) -> None:
    deadline = None if timeout_s <= 0 else time.monotonic() + timeout_s
    while True:
        try:
            handle.seek(0)
            if os.name == "nt":
                import msvcrt

                msvcrt_mod = cast(Any, msvcrt)
                msvcrt_mod.locking(handle.fileno(), msvcrt_mod.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl_mod = cast(Any, fcntl)
                fcntl_mod.flock(handle.fileno(), fcntl_mod.LOCK_EX | fcntl_mod.LOCK_NB)
            return
        except OSError as exc:
            if exc.errno not in _CONTENDED_LOCK_ERRNOS:
                raise
            if deadline is not None and time.monotonic() >= deadline:
                raise SourceRegistryWriteLockTimeout(
                    f"timed out after {timeout_s:.0f}s waiting for the source registry write lock"
                ) from exc
            time.sleep(_RETRY_DELAY_S)


def _release(handle: BinaryIO) -> None:
    handle.seek(0)
    if os.name == "nt":
        import msvcrt

        msvcrt_mod = cast(Any, msvcrt)
        msvcrt_mod.locking(handle.fileno(), msvcrt_mod.LK_UNLCK, 1)
        return
    import fcntl

    fcntl_mod = cast(Any, fcntl)
    fcntl_mod.flock(handle.fileno(), fcntl_mod.LOCK_UN)


@contextmanager
def source_registry_write_lock(
    data_dir: Path | str,
    *,
    timeout_s: float | None = None,
) -> Iterator[None]:
    """Serialize a registry read-modify-write across threads and processes.

    Reentrant within a thread, exclusive across threads and processes. The
    timeout applies to every wait: a thread that already holds the lock yields
    directly, while any other thread or process waits at most ``timeout_s``.
    ``timeout_s=0`` waits indefinitely; the default bounds a stuck writer
    instead of hanging a route forever.
    """
    ensure_source_registry_writes_allowed(data_dir)
    ensure_source_registry_writes_allowed(data_dir)
    lock_path = Path(data_dir).resolve() / REGISTRY_WRITE_LOCK_FILENAME
    key = str(lock_path).casefold() if os.name == "nt" else str(lock_path)
    held = _held_lock_keys()
    if key in held:
        yield
        return
    effective_timeout = DEFAULT_LOCK_TIMEOUT_S if timeout_s is None else max(0.0, float(timeout_s))
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    # The file stays empty: byte 0 is lockable past the end of an empty file,
    # while seeding a byte here would collide with a holder's byte-range lock
    # on Windows (``PermissionError`` on the flush, before the lock is taken).
    handle = lock_path.open("a+b")
    try:
        _acquire(handle, timeout_s=effective_timeout)
        held.add(key)
        try:
            yield
        finally:
            held.discard(key)
            _release(handle)
    finally:
        handle.close()
