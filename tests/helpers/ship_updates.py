"""Shared fixtures for ship update tests."""

from __future__ import annotations

import json
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

from src.ship import update_manager_state as update_state
from tests.helpers.json_files import write_text_file_plain

_write = write_text_file_plain


def seed_ship_root(root: Path, version: str = "1.0.0") -> None:
    _write(root / "app" / "current.txt", f"{version}\n")
    _write(
        root / "app" / "update-state.json",
        json.dumps(
            {
                "current_version": version,
                "previous_version": "",
                "last_update_status": "ready",
                "last_error_code": "",
                "updated_at": update_state.iso_now(),
            }
        ),
    )
    version_dir = root / "app" / "versions" / version
    _write(version_dir / "src" / "admin_bridge.py", "print('ok')\n")
    _write(version_dir / "src" / "scrapers" / "runner.py", "print('crawl')\n")
    for name in ("index.html", "jobs.html", "saved.html", "admin.html"):
        _write(version_dir / name, "<html></html>\n")
    (root / "app" / "staging").mkdir(parents=True, exist_ok=True)
    (root / "data" / "backups").mkdir(parents=True, exist_ok=True)
    (root / "data" / "migration-reports").mkdir(parents=True, exist_ok=True)
    _write(root / "data" / "user-settings.json", '{"theme":"dark"}\n')


def build_update_bundle(work: Path, version: str) -> Path:
    source = work / "payload" / "app" / "versions" / version
    _write(source / "src" / "admin_bridge.py", "print('updated')\n")
    _write(source / "src" / "scrapers" / "runner.py", "print('crawl')\n")
    for name in ("index.html", "jobs.html", "saved.html", "admin.html"):
        _write(source / name, "<html>new</html>\n")
    bundle = work / f"baluffo-{version}.zip"
    with ZipFile(bundle, "w", compression=ZIP_DEFLATED) as archive:
        for path in source.rglob("*"):
            if path.is_file():
                archive.write(path, path.relative_to(work / "payload").as_posix())
    return bundle
