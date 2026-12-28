from __future__ import annotations

from pathlib import Path

from src.jobs.state_lifecycle_normalization import read_job_lifecycle_state
from tests.helpers.pipeline_store_shapes import LIFECYCLE_NAME, _raw_tombstone_rows


def assert_no_tombstone_points_at_archived_row(data_dir: Path) -> None:
    lifecycle = read_job_lifecycle_state(Path(data_dir) / LIFECYCLE_NAME)
    archived_ids = {
        str(entry.get("availabilityId") or "")
        for entry in lifecycle.values()
        if isinstance(entry, dict) and str(entry.get("status") or "").strip().lower() == "archived"
    } - {""}
    tombstone_ids = set(_raw_tombstone_rows(data_dir))
    overlap = sorted(archived_ids & tombstone_ids)
    assert not overlap, f"tombstones point at archived rows: {overlap}"
