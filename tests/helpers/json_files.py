from __future__ import annotations

import json
from pathlib import Path
from textwrap import dedent
from typing import Any

from src.ship.update_manager_paths import VERSION_TREE_REQUIRED_FILES


def write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload), encoding="utf-8")


def write_json_text(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")


def write_text_file(tmp_path: Path, rel_path: str, source: str) -> Path:
    path = tmp_path / rel_path
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(dedent(source).strip() + "\n", encoding="utf-8")
    return path


def write_text_file_plain(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def load_json_object(path: Path, default: dict[str, Any]) -> dict[str, Any]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return dict(default)
    return payload if isinstance(payload, dict) else dict(default)


def write_required_root_html(version_root: Path) -> None:
    for name in ("index.html", "jobs.html", "saved.html", "admin.html"):
        (version_root / name).write_text("<html></html>\n", encoding="utf-8")


def write_required_version_tree(version_root: Path) -> None:
    """Seed every file a version tree must carry to count as healthy."""
    for rel in VERSION_TREE_REQUIRED_FILES:
        path = version_root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        if not path.exists():
            path.write_text("", encoding="utf-8")
