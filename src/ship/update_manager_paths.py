from __future__ import annotations

"""Path constants and layout model for the ship update manager."""

import sys
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.shared.runtime_bootstrap import SHIPPED_RUNNER_SCRIPT

UPDATER_VERSION = "1.0.0"
STATE_NAME = "update-state.json"
CURRENT_NAME = "current.txt"
LOG_NAME = "update-events.jsonl"
ROOT_HTML_FILES = ("index.html", "jobs.html", "saved.html", "admin.html")
REQUIRED_VERSION_FILES = ("src/admin_bridge.py", *ROOT_HTML_FILES)
# A version tree must also ship the Scrapy runner: without it the tree cannot
# crawl, so it must fail its health check. The runner is not a runtime-bootstrap
# file, so the mirror restores ``REQUIRED_VERSION_FILES`` only. The startup heals
# and the health check read this whole list instead.
VERSION_TREE_REQUIRED_FILES = (*REQUIRED_VERSION_FILES, f"src/{SHIPPED_RUNNER_SCRIPT}")
BOOTSTRAP_DIR_NAME = "runtime-bootstrap"
BOOTSTRAP_ROOT_HTML = ROOT_HTML_FILES
BOOTSTRAP_VERSION_TAG = ".canonical-version"


@dataclass(frozen=True)
class ShipPaths:
    root: Path
    app: Path
    versions: Path
    staging: Path
    state: Path
    current: Path
    data: Path
    backups: Path
    migration_reports: Path
    logs: Path

    @staticmethod
    def from_root(root: Path, *, data_dir: Path | None = None) -> ShipPaths:
        app = root / "app"
        data = Path(data_dir).expanduser().resolve() if data_dir is not None else root / "data"
        return ShipPaths(
            root=root,
            app=app,
            versions=app / "versions",
            staging=app / "staging",
            state=app / STATE_NAME,
            current=app / CURRENT_NAME,
            data=data,
            backups=data / "backups",
            migration_reports=data / "migration-reports",
            logs=root / "logs",
        )
