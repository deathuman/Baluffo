"""Fetched and carried row segments fail closed when their sidecars cannot be read.

Both segments are streamed to disk and dropped from memory, so the sidecar is the
only copy. These pin the contract that a read failure fails the run (the previous
feed stays published) instead of publishing a successful-looking partial feed, and
that the sidecar survives every failure as evidence.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from src.jobs.models import CanonicalJob
from src.jobs.pipeline_row_segments import (
    RowSegmentRehydrationError,
    hydrate_row_segments,
)
from src.pipeline_io import IncrementalFetchedRowsWriter


def _job(link: str) -> CanonicalJob:
    return CanonicalJob(
        title="Animator",
        company="Example",
        jobLink=link,
        source="example",
        fetchedAt="2026-12-07T00:00:00+00:00",
    )


def _setup(tmp_path: Path, writer: Any = None) -> Any:
    return SimpleNamespace(
        paths=SimpleNamespace(
            json_path=tmp_path / "jobs-unified.json",
            output_dir=tmp_path,
        ),
        started_at="2026-12-07T00:00:00+00:00",
        effective_seed_from_existing_output=False,
        seeded_row_count=0,
        fetched_rows_writer=writer,
    )


def _writer(tmp_path: Path, links: list[str]) -> IncrementalFetchedRowsWriter:
    writer = IncrementalFetchedRowsWriter(tmp_path)
    writer.append_canonical_jobs([_job(link) for link in links])
    return writer


def test_clean_fetched_segment_keeps_order_and_removes_the_sidecar(tmp_path: Path) -> None:
    writer = _writer(tmp_path, ["https://example.com/1", "https://example.com/2"])
    setup = _setup(tmp_path, writer)

    rows = hydrate_row_segments(setup)

    assert [row.jobLink for row in rows] == [
        "https://example.com/1",
        "https://example.com/2",
    ]
    assert not writer.path.exists()
    assert setup.fetched_rows_writer is None


def test_a_corrupt_fetched_line_raises_and_keeps_the_sidecar(tmp_path: Path) -> None:
    writer = _writer(tmp_path, ["https://example.com/1", "https://example.com/2"])
    writer.path.write_text(
        writer.path.read_text(encoding="utf-8") + "{not json}\n", encoding="utf-8"
    )
    setup = _setup(tmp_path, writer)

    with pytest.raises(RowSegmentRehydrationError) as raised:
        hydrate_row_segments(setup)

    assert raised.value.segment == "fetched"
    assert (raised.value.expected, raised.value.read) == (2, 2)
    assert writer.path.exists()
    assert setup.fetched_rows_writer is writer


def test_a_truncated_fetched_sidecar_is_a_count_mismatch(tmp_path: Path) -> None:
    writer = _writer(
        tmp_path,
        ["https://example.com/1", "https://example.com/2", "https://example.com/3"],
    )
    lines = writer.path.read_text(encoding="utf-8").splitlines()
    writer.path.write_text("\n".join(lines[:2]) + "\n", encoding="utf-8")
    setup = _setup(tmp_path, writer)

    with pytest.raises(RowSegmentRehydrationError) as raised:
        hydrate_row_segments(setup)

    assert raised.value.segment == "fetched"
    assert (raised.value.expected, raised.value.read) == (3, 2)
    assert writer.path.exists()


def test_a_damaged_seed_sidecar_raises_and_keeps_both_segments(tmp_path: Path) -> None:
    writer = _writer(tmp_path, ["https://example.com/fresh"])
    seed_path = tmp_path / "jobs-unified.json.rows.jsonl.gz"
    seed_path.write_bytes(b"\x1f\x8bnot-a-gzip-stream")
    setup = _setup(tmp_path, writer)
    setup.effective_seed_from_existing_output = True
    setup.seeded_row_count = 2

    with pytest.raises(RowSegmentRehydrationError) as raised:
        hydrate_row_segments(setup)

    assert raised.value.segment == "seeded"
    assert raised.value.expected == 2
    assert writer.path.exists()
    assert seed_path.exists()


def test_seeding_expected_but_sidecar_absent_raises(tmp_path: Path) -> None:
    setup = _setup(tmp_path)
    setup.effective_seed_from_existing_output = True
    setup.seeded_row_count = 5

    with pytest.raises(RowSegmentRehydrationError) as raised:
        hydrate_row_segments(setup)

    assert raised.value.segment == "seeded"
    assert "counted carried rows" in str(raised.value)
