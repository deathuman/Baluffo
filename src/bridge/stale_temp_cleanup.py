"""Remove stale atomic-writer temp files from the runtime data folder at startup.

AI boundary owns: stale temp-file sweep for JSON and database writers in the data directory.
AI boundary search before contracts: gateway startup, bridge startup, atomic writers.
AI boundary verify: focused stale temp cleanup tests and repo guardrails.
"""

from __future__ import annotations

import os
import re
import time
from collections.abc import Iterator
from pathlib import Path

STALE_TEMP_MIN_AGE_S = 3600.0
CACHE_FILE_NAMES = ("sync-status-summary-cache.json", "jobs-pipeline-schedule-cache.json")
# Backup snapshots are complete copies; never modify files inside them.
_SCAN_SKIP_DIR_NAMES = frozenset({"backups"})
_PID_TEMP_RES = (
    re.compile(r"^.+\.(\d+)\.\d+\.[0-9a-f]{32}\.tmp$"),  # name.pid.thread.uuid.tmp
    re.compile(r"^.+\.(\d+)\.[0-9a-f]{32}\.tmp$"),  # name.pid.uuid.tmp
    re.compile(r"^.+\.(\d+)\.\d+\.tmp$"),  # name.pid.time_ns.tmp
    re.compile(r"^.+\.compact-(\d+)-[0-9a-f]{8}\.tmp$"),  # sqlite compact copy
)
_UNOWNED_TEMP_RES = (
    re.compile(r"^.+\.([0-9a-f]{32})\.tmp$"),  # name.uuid.tmp
    re.compile(r"^\.runtime-restore-db-[0-9a-f]{10}\.tmp$"),
)


def _is_cache_temp_name(name: str) -> bool:
    return any(
        name.startswith(f"{cache_name}") and name.endswith(".tmp")
        for cache_name in CACHE_FILE_NAMES
    )


def _temp_candidate_owner_pid(name: str) -> tuple[bool, int | None]:
    for pattern in _PID_TEMP_RES:
        match = pattern.match(name)
        if match is not None:
            return True, int(match.group(1))
    for pattern in _UNOWNED_TEMP_RES:
        if pattern.match(name) is not None:
            return True, None
    if _is_cache_temp_name(name):
        return True, None
    return False, None


def _is_stale_candidate_name(name: str, *, current_pid: int) -> bool:
    is_candidate, owner_pid = _temp_candidate_owner_pid(name)
    if not is_candidate:
        return False
    return owner_pid is None or owner_pid != current_pid


def _iter_stale_candidates(data_dir: Path, *, current_pid: int) -> Iterator[Path]:
    for root, dir_names, file_names in os.walk(data_dir):
        directory = Path(root)
        dir_names[:] = sorted(
            name
            for name in dir_names
            if name not in _SCAN_SKIP_DIR_NAMES and not (directory / name).is_symlink()
        )
        for name in sorted(file_names):
            if not _is_stale_candidate_name(name, current_pid=current_pid):
                continue
            candidate = directory / name
            if candidate.is_symlink() or not candidate.is_file():
                continue
            yield candidate


def cleanup_stale_data_temps(
    data_dir: Path,
    *,
    min_age_s: float = STALE_TEMP_MIN_AGE_S,
    now: float | None = None,
    current_pid: int | None = None,
) -> list[str]:
    """Remove old temp files left by crashed atomic writers."""
    removed: list[str] = []
    directory = Path(data_dir)
    if not directory.is_dir():
        return removed
    now_ts = time.time() if now is None else float(now)
    pid = os.getpid() if current_pid is None else int(current_pid)
    for candidate in _iter_stale_candidates(directory, current_pid=pid):
        try:
            if now_ts - candidate.stat().st_mtime < float(min_age_s):
                continue
            candidate.unlink()
        except OSError:
            continue
        removed.append(candidate.name)
    return removed
