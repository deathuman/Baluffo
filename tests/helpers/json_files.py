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


def load_json_object_or_default(path: Path, default: Any = None) -> dict[str, Any]:
    """Load a JSON object; unreadable or non-object files fall back to default or {}."""
    try:
        payload = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        payload = default
    return dict(payload) if isinstance(payload, dict) else {}


def load_json_object_if_present(path: Path, default: Any = None) -> dict[str, Any]:
    """Load a JSON object, falling back to default only when the file is missing."""
    target = Path(path)
    if not target.exists():
        return dict(default) if isinstance(default, dict) else {}
    payload = json.loads(target.read_text(encoding="utf-8"))
    return payload if isinstance(payload, dict) else {}


def load_json_object_copy(path: Path, default: Any) -> dict[str, Any]:
    """Load a copied JSON object, falling back to a copy of default on any read error."""
    try:
        return dict(json.loads(Path(path).read_text(encoding="utf-8")))
    except (OSError, json.JSONDecodeError):
        return dict(default)


def load_json_object_strict(path: Path, default: dict[str, Any]) -> dict[str, Any]:
    """Load a present JSON object; malformed JSON raises instead of using default."""
    if Path(path).exists():
        loaded = json.loads(Path(path).read_text(encoding="utf-8"))
        return loaded if isinstance(loaded, dict) else dict(default)
    return dict(default)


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
