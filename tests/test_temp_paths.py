from __future__ import annotations

import os
import stat
import time
from pathlib import Path

import pytest

from tests.helpers import temp_paths
from tests.helpers.temp_paths import (
    WorkspaceCleanupError,
    cleanup_stale_workspace_tmpdirs,
    make_workspace_tmpdir,
    remove_workspace_tmpdir,
    workspace_tmpdir,
)


def _make_readonly_file(path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("readonly", encoding="utf-8")
    os.chmod(path, stat.S_IREAD)
    return path


def test_remove_workspace_tmpdir_removes_read_only_files(tmp_path: Path) -> None:
    root = tmp_path / "pytest-tmp-readonly"
    readonly = _make_readonly_file(root / "repo" / ".git" / "objects" / "ab" / "cd")

    remove_workspace_tmpdir(root)

    assert not root.exists()
    assert not readonly.exists()


def test_workspace_tmpdir_removes_its_folder_on_exit_including_read_only(tmp_path: Path) -> None:
    original_root = temp_paths.TEST_TMP_ROOT
    temp_paths.TEST_TMP_ROOT = tmp_path
    try:
        with workspace_tmpdir("reclaim-space-readonly") as root:
            _make_readonly_file(root / "nested" / "readonly.txt")
            assert root.exists()
        assert not root.exists()
    finally:
        temp_paths.TEST_TMP_ROOT = original_root


def test_remove_workspace_tmpdir_raises_when_removal_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = make_workspace_tmpdir("cleanup-failure", root=tmp_path)
    monkeypatch.setattr(
        temp_paths.shutil,
        "rmtree",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(OSError("locked by another process")),
    )
    monkeypatch.setattr(temp_paths, "_REMOVAL_ATTEMPTS", 2)
    monkeypatch.setattr(temp_paths, "_REMOVAL_DELAY_S", 0.0)

    with pytest.raises(WorkspaceCleanupError, match="Could not remove test workspace folder"):
        remove_workspace_tmpdir(root)
    assert root.exists()


def test_cleanup_stale_workspace_tmpdirs_sweeps_every_prefix(tmp_path: Path) -> None:
    root = tmp_path / "pytest"
    old = [
        make_workspace_tmpdir("pytest-tmp", root=root),
        make_workspace_tmpdir("reclaim-space", root=root),
        make_workspace_tmpdir("admin-bridge", root=root),
    ]
    fresh = make_workspace_tmpdir("reclaim-rehearsal", root=root)
    old_time = time.time() - 3600
    for folder in old:
        os.utime(folder, (old_time, old_time))

    failures = cleanup_stale_workspace_tmpdirs(root, min_age_s=1800.0)

    assert failures == []
    assert all(not folder.exists() for folder in old)
    assert fresh.exists()


def test_cleanup_stale_workspace_tmpdirs_reports_failed_removal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "pytest"
    old = make_workspace_tmpdir("packaged-reclaim-seed", root=root)
    old_time = time.time() - 3600
    os.utime(old, (old_time, old_time))
    monkeypatch.setattr(
        temp_paths,
        "remove_workspace_tmpdir",
        lambda _path: (_ for _ in ()).throw(WorkspaceCleanupError("still locked")),
    )

    failures = cleanup_stale_workspace_tmpdirs(root, min_age_s=1800.0)

    assert failures == ["still locked"]
