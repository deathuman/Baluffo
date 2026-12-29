"""Desktop updater data-backup retention behavior."""

from __future__ import annotations

from pathlib import Path
from unittest import mock

from src.ship import desktop_update_shared as du_shared
from src.ship import desktop_update_state as update_state
from src.ship import desktop_updater_install as updater_install
from tests.helpers.inline_root_builders import (
    make_test_desktop_update_appimage_install_149,
)
from tests.helpers.temp_paths import workspace_tmpdir


def _seed_backups(backups: Path) -> tuple[Path, Path]:
    backups.mkdir(parents=True)
    stale = backups / "data-backup-20000101-000000.zip"
    stale.write_text("stale", encoding="utf-8")
    current = backups / "data-backup-20260101-000000.zip"
    current.write_text("current", encoding="utf-8")
    return stale, current


def _seed_verifying_recovery(
    paths,
    rollback_root: Path,
    backup_ref: Path | None = None,
) -> None:
    status = {
        **update_state.default_status_payload(current_version="0.1.0"),
        "installState": "verifying",
        "installStage": "verifying",
        "rollbackPath": str(rollback_root),
    }
    if backup_ref is not None:
        status["migrationBackupPath"] = str(backup_ref)
    update_state.save_status(paths, status)


def test_finalize_success_leaves_data_backups_by_default() -> None:
    with workspace_tmpdir("desktop-updater") as tmp:
        data_dir = Path(tmp) / "data"
        paths = du_shared.DesktopUpdatePaths.from_data_dir(data_dir)
        stale, current = _seed_backups(data_dir / "backups")

        updater_install._finalize_success(
            paths, {"targetVersion": "1.4.0"}, paths.rollback_root / "1.4.0"
        )

        assert [
            path.name for path in sorted((data_dir / "backups").glob("data-backup-*.zip"))
        ] == make_test_desktop_update_appimage_install_149(stale, current)


def test_finalize_success_prunes_data_backups_when_requested() -> None:
    with workspace_tmpdir("desktop-updater") as tmp:
        data_dir = Path(tmp) / "data"
        paths = du_shared.DesktopUpdatePaths.from_data_dir(data_dir)
        _stale, current = _seed_backups(data_dir / "backups")

        updater_install._finalize_success(
            paths,
            {"targetVersion": "1.4.0"},
            paths.rollback_root / "1.4.0",
            prune_backups=True,
        )

        assert [path.name for path in (data_dir / "backups").glob("data-backup-*.zip")] == [
            current.name
        ]


def test_recover_interrupted_install_prunes_with_a_recorded_backup(
    monkeypatch,
) -> None:
    with workspace_tmpdir("desktop-updater-recovery-retention") as tmp:
        install_root = Path(tmp) / "portable"
        paths = du_shared.DesktopUpdatePaths.from_data_dir(install_root / "ship" / "data")
        rollback_root = paths.rollback_root / "1.4.0-20260414-120000"
        _stale, current = _seed_backups(paths.data_dir / "backups")
        _seed_verifying_recovery(paths, rollback_root, current)
        monkeypatch.setattr(updater_install, "_verify_target_startup", mock.Mock())

        completed = updater_install._recover_interrupted_install(
            {"targetVersion": "1.4.0"},
            paths=paths,
            rollback_root=rollback_root,
        )

        assert completed is True
        assert [path.name for path in (paths.data_dir / "backups").glob("data-backup-*.zip")] == [
            current.name
        ]


def test_recover_interrupted_install_does_not_prune_without_a_recorded_backup(
    monkeypatch,
) -> None:
    with workspace_tmpdir("desktop-updater-recovery-retention-no-ref") as tmp:
        install_root = Path(tmp) / "portable"
        paths = du_shared.DesktopUpdatePaths.from_data_dir(install_root / "ship" / "data")
        rollback_root = paths.rollback_root / "1.4.0-20260414-120000"
        stale, current = _seed_backups(paths.data_dir / "backups")
        _seed_verifying_recovery(paths, rollback_root)
        monkeypatch.setattr(updater_install, "_verify_target_startup", mock.Mock())

        completed = updater_install._recover_interrupted_install(
            {"targetVersion": "1.4.0"},
            paths=paths,
            rollback_root=rollback_root,
        )

        assert completed is True
        assert [
            path.name for path in sorted((paths.data_dir / "backups").glob("data-backup-*.zip"))
        ] == make_test_desktop_update_appimage_install_149(stale, current)
