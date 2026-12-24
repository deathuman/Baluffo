"""Shared ``PipelineRunSetup`` double for pipeline and failure-report tests.

``PipelineRunSetup`` gains fields as the pipeline grows, and two hand-written
``SimpleNamespace`` doubles drifted apart: the pipeline one guarded itself
against a missing field, and the failure-report one failed silently inside
whichever guard read the new attribute first. The field map and the coverage
guard live here, so a caller overrides the one field it needs instead of
re-declaring the whole setup.

Callers override any field by keyword; a ``Path`` expands with
``build_pipeline_paths`` and an existing paths object is used as-is.
"""

from __future__ import annotations

from dataclasses import fields
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from src.jobs.pipeline_bootstrap import PipelinePaths, build_pipeline_paths
from src.jobs.pipeline_run_setup import PipelineRunSetup

__all__ = ["make_pipeline_setup"]


def make_pipeline_setup(
    tmp_path: Path | None = None,
    *,
    paths: PipelinePaths | None = None,
    **overrides: Any,
) -> SimpleNamespace:
    """Build the ``PipelineRunSetup`` stand-in, guarded against new fields."""
    if paths is None:
        if tmp_path is None:
            raise TypeError("make_pipeline_setup needs tmp_path or paths")
        paths = build_pipeline_paths(tmp_path)
    setup = SimpleNamespace(
        paths=paths,
        started_at="2026-07-17T08:00:00+00:00",
        source_reports=[],
        canonical_rows=[],
        selected_loaders=[],
        using_default_loaders=True,
        source_state_rows=[],
        lifecycle_rows=[],
        lifecycle_state_fingerprint=None,
        runtime_payload={},
        async_fetcher=None,
        redirect_resolver=None,
        static_listing_async_fetch=None,
        task_runtime=SimpleNamespace(finalization_phase_key=""),
        write_task_state=lambda **_kwargs: None,
        fetch_text_limited=None,
        fetch_text_static_limited=None,
        progress_phase={},
        write_progress_report=lambda **_kwargs: None,
        stop_progress_reporter=lambda: None,
        stage_config=None,
        effective_seed_from_existing_output=False,
        seeded_row_count=0,
        fetched_rows_writer=None,
        previous_run_identity=None,
        startup_retirement=None,
        fetch_text_impl=None,
    )
    declared = {field.name for field in fields(PipelineRunSetup)}
    missing = declared - set(vars(setup))
    assert not missing, f"setup double is missing PipelineRunSetup fields: {sorted(missing)}"
    unknown = set(overrides) - declared
    assert not unknown, f"setup double got unknown PipelineRunSetup fields: {sorted(unknown)}"
    for key, value in overrides.items():
        setattr(setup, key, value)
    return setup
