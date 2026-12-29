"""Load standalone tools modules by file path in tool tests."""

from __future__ import annotations

import importlib.util
from pathlib import Path
from types import ModuleType


def load_tool_module(path: Path, name: str) -> ModuleType:
    """Execute the tool module at ``path`` under ``name`` and return it."""
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module
