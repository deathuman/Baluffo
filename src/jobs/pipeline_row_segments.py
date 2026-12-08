"""Rehydrate pipeline row segments from their sidecars.

AI boundary owns: seeded/fetched row rehydration before pipeline finalization.
AI boundary implement in: this file for sidecar row segments; finalize and report assembly stay in sibling leaves.
AI boundary search before contracts: pipeline finalize row inputs and fetched-rows sidecar behavior.
AI boundary verify: `npm run lint:repo-guardrails` plus focused pipeline finalization tests.
"""

from __future__ import annotations

from typing import Any

from src.jobs.text_utils import clean_text
from src.pipeline_io import (
    cleanup_fetched_rows_sidecar,
    read_existing_output,
    read_fetched_rows_sidecar,
)


class RowSegmentRehydrationError(RuntimeError):
    """A row segment written this run cannot be read back in full.

    Both segments are streamed to disk and dropped from memory, so the sidecar is the
    only copy. A swallowed read failure therefore publishes a successful-looking feed
    missing rows the run believed it had, and the carried prefix no longer lines up with
    the fresh rows. The pipeline fails instead: finalization never runs, the previous
    feed stays published, and the sidecar stays on disk as evidence.
    """

    def __init__(self, segment: str, *, expected: int, read: int, reason: str = "") -> None:
        self.segment = segment
        self.expected = int(expected)
        self.read = int(read)
        self.reason = clean_text(reason)
        detail = f"{segment} rows: expected {self.expected}, read {self.read}"
        super().__init__(f"{detail} ({self.reason})" if self.reason else detail)


def _rehydrate_seeded_rows(setup: Any) -> list:
    """Read the carried prefix; a counted-but-unreadable seed fails the run."""
    from src.jobs.models import CanonicalJob as _CJ
    from src.jobs.pipeline_run_setup import canonicalize_existing_output_row

    expected = int(getattr(setup, "seeded_row_count", 0) or 0)
    try:
        seeded = read_existing_output(
            setup.paths.json_path,
            setup.started_at,
            canonicalize_job=canonicalize_existing_output_row,
            clean_text=clean_text,
            canonical_job_cls=_CJ,
            strict=True,
        )
    except Exception as exc:
        raise RowSegmentRehydrationError(
            "seeded",
            expected=expected,
            read=0,
            reason=str(exc),
        ) from exc
    if expected and not seeded:
        raise RowSegmentRehydrationError(
            "seeded",
            expected=expected,
            read=0,
            reason="setup counted carried rows but the sidecar rehydrated none",
        )
    setup.seeded_row_count = len(seeded)
    return seeded


def _rehydrate_fetched_rows(setup: Any, fetched_writer: Any) -> list:
    """Read the fetched tail and require it to match what the writer appended."""
    from src.jobs.models import CanonicalJob as _CJ

    expected = int(fetched_writer.count)
    rows: list = []
    try:
        for job in read_fetched_rows_sidecar(setup.paths.output_dir, canonical_job_cls=_CJ):
            rows.append(job)
    except Exception as exc:
        raise RowSegmentRehydrationError(
            "fetched",
            expected=expected,
            read=len(rows),
            reason=str(exc),
        ) from exc
    if len(rows) != expected:
        raise RowSegmentRehydrationError(
            "fetched",
            expected=expected,
            read=len(rows),
            reason="sidecar row count does not match the rows the fetch stage appended",
        )
    return rows


def hydrate_row_segments(setup: Any) -> list:
    """Rehydrate [seeded, fetched] row segments from their sidecars.

    Raises ``RowSegmentRehydrationError`` when a segment that was written this run
    cannot be read back in full; the caller's failure path keeps the previous feed and
    the sidecar. The fetched sidecar is deleted only after both segments verify.

    ponytail: owning scope — the returned list is a local of THIS function,
    not of run_pipeline, so finalize's dead-ref trim can actually free it.
    """
    rows: list = []
    if setup.effective_seed_from_existing_output:
        rows.extend(_rehydrate_seeded_rows(setup))
    fetched_writer = getattr(setup, "fetched_rows_writer", None)
    if fetched_writer is not None and int(getattr(fetched_writer, "count", 0) or 0) > 0:
        rows.extend(_rehydrate_fetched_rows(setup, fetched_writer))
        # cleanup uses ``unlink(missing_ok=True)`` and already swallows OSError.
        cleanup_fetched_rows_sidecar(setup.paths.output_dir)
        setup.fetched_rows_writer = None
    return rows
