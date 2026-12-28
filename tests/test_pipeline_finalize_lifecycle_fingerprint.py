"""Lock in the Phase 1 memory optimization.

When ``finalize_pipeline_run`` is invoked via ``run_pipeline``, setup captures
the ``jobs-lifecycle-state.json`` mtime+size fingerprint without parsing it, and
finalize owns the read. ``_serialize_jobs_feed_reconciliation`` used to
unconditionally re-read it at the finalize boundary — at 71k rows / ~35 MB on
disk that re-parse alone peaks at ~330 MB. The fingerprint lets a caller that
already holds lifecycle rows reuse them when nothing changed, while an
externally touched file is still re-read.
"""

from __future__ import annotations

import threading
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from src.jobs.feed_reconciliation_lock import jobs_feed_reconciliation_lock
from src.jobs.pipeline_finalize import _serialize_jobs_feed_reconciliation
from src.jobs.state_lifecycle_normalization import (
    lifecycle_state_fingerprint,
    read_job_lifecycle_state,
    write_job_lifecycle_state,
)


def _make_paths(tmp: Path) -> MagicMock:
    paths = MagicMock()
    paths.output_dir = tmp
    paths.lifecycle_state_path = tmp / "jobs-lifecycle-state.json"
    paths.json_path = tmp / "jobs-unified.json"
    return paths


def _write_state(tmp: Path) -> tuple[dict[str, dict], tuple[int, int]]:
    state_path = tmp / "jobs-lifecycle-state.json"
    write_job_lifecycle_state(
        state_path,
        {"job1": {"status": "active", "firstSeenAt": "2026-01-01T00:00:00+00:00"}},
    )
    rows = read_job_lifecycle_state(state_path)
    fp = lifecycle_state_fingerprint(state_path)
    assert fp is not None
    return rows, fp


def _fake_finalize(**kwargs):
    return {"lifecycle_keys": sorted(kwargs["lifecycle_rows"].keys())}


def test_matching_fingerprint_skips_reread(tmp_path: Path) -> None:
    rows, fp = _write_state(tmp_path)
    paths = _make_paths(tmp_path)
    spy_calls: list[Path] = []

    real = read_job_lifecycle_state

    def _spy(p: Path):
        spy_calls.append(p)
        return real(p)

    wrapped = _serialize_jobs_feed_reconciliation(_fake_finalize)
    with patch("src.jobs.pipeline_finalize.read_job_lifecycle_state", side_effect=_spy):
        result = wrapped(
            paths=paths,
            lifecycle_rows=rows,
            lifecycle_state_fingerprint=fp,
            canonical_rows=[],
            source_reports=[],
        )
    assert spy_calls == []
    assert result["lifecycle_keys"] == ["job1"]


def test_stale_fingerprint_triggers_reread(tmp_path: Path) -> None:
    rows, fp = _write_state(tmp_path)
    paths = _make_paths(tmp_path)

    # Simulate a concurrent writer updating the state (e.g. via the bridge).
    write_job_lifecycle_state(
        tmp_path / "jobs-lifecycle-state.json",
        {
            "job1": {"status": "active", "firstSeenAt": "2026-01-01T00:00:00+00:00"},
            "job2": {"status": "archived", "firstSeenAt": "2026-01-02T00:00:00+00:00"},
        },
    )

    spy_calls: list[Path] = []
    real = read_job_lifecycle_state

    def _spy(p: Path):
        spy_calls.append(p)
        return real(p)

    wrapped = _serialize_jobs_feed_reconciliation(_fake_finalize)
    with patch("src.jobs.pipeline_finalize.read_job_lifecycle_state", side_effect=_spy):
        result = wrapped(
            paths=paths,
            lifecycle_rows=rows,
            lifecycle_state_fingerprint=fp,
            canonical_rows=[],
            source_reports=[],
        )
    assert len(spy_calls) == 1
    assert result["lifecycle_keys"] == ["job1", "job2"]


def test_missing_fingerprint_triggers_reread(tmp_path: Path) -> None:
    rows, _ = _write_state(tmp_path)
    paths = _make_paths(tmp_path)

    spy_calls: list[Path] = []
    real = read_job_lifecycle_state

    def _spy(p: Path):
        spy_calls.append(p)
        return real(p)

    wrapped = _serialize_jobs_feed_reconciliation(_fake_finalize)
    with patch("src.jobs.pipeline_finalize.read_job_lifecycle_state", side_effect=_spy):
        result = wrapped(
            paths=paths,
            lifecycle_rows=rows,
            canonical_rows=[],
            source_reports=[],
        )
    assert len(spy_calls) == 1
    assert result["lifecycle_keys"] == ["job1"]


def test_decorator_marks_rows_it_reads_as_owned(tmp_path: Path) -> None:
    rows, fp = _write_state(tmp_path)
    paths = _make_paths(tmp_path)

    def _owned_flag(**kwargs):
        return kwargs.get("lifecycle_rows_owned")

    wrapped = _serialize_jobs_feed_reconciliation(_owned_flag)

    assert (
        wrapped(
            paths=paths,
            lifecycle_rows=None,
            lifecycle_state_fingerprint=fp,
            canonical_rows=[],
            source_reports=[],
        )
        is True
    )
    assert (
        wrapped(
            paths=paths,
            lifecycle_rows=rows,
            lifecycle_state_fingerprint=fp,
            canonical_rows=[],
            source_reports=[],
        )
        is not True
    )


def test_decorator_releases_lock_before_finalize_compute(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("BALUFFO_RECONCILIATION_LOCK_TIMEOUT_S", "1")
    paths = _make_paths(tmp_path)
    acquired = threading.Event()

    def fake_finalize(**_kwargs):
        def acquire_elsewhere() -> None:
            with jobs_feed_reconciliation_lock(tmp_path):
                acquired.set()

        worker = threading.Thread(target=acquire_elsewhere)
        worker.start()
        worker.join(timeout=2.0)
        return {"acquired": acquired.is_set()}

    wrapped = _serialize_jobs_feed_reconciliation(fake_finalize)
    result = wrapped(paths=paths, lifecycle_rows={}, canonical_rows=[], source_reports=[])

    assert result["acquired"] is True


@pytest.mark.parametrize("use_gz", [True, False])
def test_fingerprint_resolves_gzip_backed_path(tmp_path: Path, use_gz: bool) -> None:
    """Fingerprint must follow whatever path ``read_job_lifecycle_state`` would use."""
    rows, fp = _write_state(tmp_path)
    # write_job_lifecycle_state transparently writes to .gz
    assert (tmp_path / "jobs-lifecycle-state.json.gz").exists()
    paths = _make_paths(tmp_path)

    # Even if the caller passes the logical .json path, the fingerprint uses the
    # resolved candidate. A subsequent writer must dirty the fingerprint.
    write_job_lifecycle_state(
        tmp_path / "jobs-lifecycle-state.json",
        {"job1": {"status": "archived", "firstSeenAt": "2026-01-01T00:00:00+00:00"}},
    )
    fp2 = lifecycle_state_fingerprint(paths.lifecycle_state_path)
    assert fp2 is not None and fp2 != fp
    # rows still intact in memory regardless
    assert rows
