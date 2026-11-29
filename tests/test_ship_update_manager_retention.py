"""Data-backup retention keeps only the newest archive."""

from __future__ import annotations

import json
from pathlib import Path

from src.ship import update_manager_validation as update_validation
from src.ship.update_manager_apply import apply_update, prune_data_backups
from src.ship.update_manager_paths import ShipPaths
from tests.helpers.ship_updates import build_update_bundle as _build_bundle
from tests.helpers.ship_updates import seed_ship_root as _seed_root
from tests.helpers.temp_paths import workspace_tmpdir


def test_prune_data_backups_keeps_only_the_newest_data_backup() -> None:
    with workspace_tmpdir("ship-backup-retention") as tmp:
        paths = ShipPaths.from_root(Path(tmp))
        paths.backups.mkdir(parents=True)
        stale = paths.backups / "data-backup-20000101-000000.zip"
        stale.write_text("stale", encoding="utf-8")
        current = paths.backups / "data-backup-20260101-000000.zip"
        current.write_text("current", encoding="utf-8")
        unrelated = paths.backups / "stripped-packaged-jobs-20260101"
        unrelated.mkdir()

        prune_data_backups(paths)

        assert [path.name for path in paths.backups.glob("data-backup-*.zip")] == [current.name]
        assert unrelated.is_dir()


def test_apply_update_ready_prunes_old_data_backups() -> None:
    with workspace_tmpdir("ship-update-ready-retention") as tmp:
        root = Path(tmp) / "ship"
        _seed_root(root)
        paths = ShipPaths.from_root(root)
        stale_backups = [
            paths.backups / "data-backup-20000101-000000.zip",
            paths.backups / "data-backup-20000102-000000.zip",
        ]
        for stale in stale_backups:
            stale.write_text("stale", encoding="utf-8")

        bundle = _build_bundle(Path(tmp), "1.1.0")
        sha256 = update_validation.compute_sha256(bundle)
        signing_key = "test-key"
        manifest = {
            "version": "1.1.0",
            "artifact_url": "file://local",
            "sha256": sha256,
            "signature": update_validation.sign_manifest("1.1.0", sha256, signing_key),
            "min_updater_version": "1.0.0",
            "migration_plan": [],
            "rollback_allowed": False,
        }
        manifest_path = Path(tmp) / "update-manifest.json"
        manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

        result = apply_update(root, bundle, manifest_path, signing_key)

        assert result["ok"] is True
        state = json.loads((root / "app" / "update-state.json").read_text(encoding="utf-8"))
        assert state["last_update_status"] == "ready"
        retained = sorted(paths.backups.glob("data-backup-*.zip"))
        assert len(retained) == 1
        assert retained[0] not in stale_backups
