"""Shared close helper for per-data-dir storage job registries."""

from __future__ import annotations

from typing import Any


def close_storage_jobs(lock: Any, jobs_by_data_dir: dict[Any, Any]) -> None:
    """Cancel and forget all per-data-dir jobs; used by tests and shutdown."""
    with lock:
        jobs = list(jobs_by_data_dir.values())
        jobs_by_data_dir.clear()
    for job in jobs:
        job.shutdown()
