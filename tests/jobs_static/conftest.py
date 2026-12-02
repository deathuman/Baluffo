from __future__ import annotations

import pytest

from src.jobs import registry as jobs_registry
from src.jobs.common.diagnostics import SOURCE_DIAGNOSTICS


@pytest.fixture(autouse=True)
def reset_jobs_static_runtime_state():
    original_registry = list(jobs_registry.STUDIO_SOURCE_REGISTRY)
    SOURCE_DIAGNOSTICS.clear()
    try:
        yield
    finally:
        jobs_registry.STUDIO_SOURCE_REGISTRY = original_registry
        SOURCE_DIAGNOSTICS.clear()
