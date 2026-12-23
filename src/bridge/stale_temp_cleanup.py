"""Remove stale atomic-writer temp files from the runtime data folder at startup.

AI boundary owns: stale temp-file sweep for JSON writers in the data directory.
AI boundary search before contracts: gateway startup, bridge startup, atomic JSON writers.
AI boundary verify: focused stale temp cleanup tests and repo guardrails.
"""

from __future__ import annotations

import os
import re
import time
from pathlib import Path

STALE_TEMP_MIN_AGE_S = 3600.0
CACHE_FILE_NAMES = ("sync-status-summary-cache.json", "jobs-pipeline-schedule-cache.json")
_ATOMIC_TEMP_RE = re.compile(r"^.+\.(\d+)\.(\d+)\.tmp$")


def _is_cache_temp_name(name: str) -> bool:
    return any(
        name.startswith(f"{cache_name}") and name.endswith(".tmp")
        for cache_name in CACHE_FILE_NAMES
    )


def _is_stale_candidate(candidate: Path, *, current_pid: int) -> bool:
    match = _ATOMIC_TEMP_RE.match(candidate.name)
    if match is None:
        return _is_cache_temp_name(candidate.name)
    return int(match.group(1)) != current_pid


def cleanup_stale_data_temps(
    data_dir: Path,
    *,
    min_age_s: float = STALE_TEMP_MIN_AGE_S,
    now: float | None = None,
    current_pid: int | None = None,
) -> list[str]:
    """Remove old temp files left by crashed atomic JSON writers."""
    removed: list[str] = []
    directory = Path(data_dir)
    if not directory.is_dir():
        return removed
    now_ts = time.time() if now is None else float(now)
    pid = os.getpid() if current_pid is None else int(current_pid)
    for candidate in sorted(directory.iterdir()):
        if not candidate.is_file() or not _is_stale_candidate(candidate, current_pid=pid):
            continue
        try:
            if now_ts - candidate.stat().st_mtime < float(min_age_s):
                continue
            candidate.unlink()
        except OSError:
            continue
        removed.append(candidate.name)
    return removed
