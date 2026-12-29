"""Portable-tree fixtures for the build-portable-exe tests."""

from __future__ import annotations

from pathlib import Path

__all__ = ["write_portable_tree"]


def write_portable_tree(root: Path, *, exe_content: str = "exe") -> None:
    """Write the minimal Baluffo.exe, updater helper, and ship directory."""
    root.mkdir(parents=True, exist_ok=True)
    (root / "Baluffo.exe").write_text(exe_content, encoding="utf-8")
    (root / "BaluffoUpdater.exe").write_text("helper", encoding="utf-8")
    (root / "ship").mkdir(exist_ok=True)
