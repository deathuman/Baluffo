from __future__ import annotations

from pathlib import Path

from scripts.build_portable_exe import (
    _prune_old_portable_archives,
    cleanup_pyinstaller_scratch,
)


def test_prune_old_portable_archives_keeps_only_the_current_zip(tmp_path: Path) -> None:
    dist = tmp_path / "dist"
    dist.mkdir()
    current = dist / "baluffo-portable-0.3.111.zip"
    old = [
        dist / "baluffo-portable-0.3.109.zip",
        dist / "baluffo-portable-0.3.065.zip",
    ]
    keep = [
        current,
        dist / "baluffo-ship-0.3.074.zip",
        dist / "notes.txt",
    ]
    for path in [current, *old, *keep[1:]]:
        path.write_bytes(b"archive")
    portable_dir = dist / "baluffo-portable"
    portable_dir.mkdir()

    removed = _prune_old_portable_archives(current)

    assert sorted(path.name for path in removed) == sorted(path.name for path in old)
    assert all(not path.exists() for path in old)
    assert all(path.exists() for path in keep)
    assert portable_dir.is_dir()


def test_cleanup_pyinstaller_scratch_removes_work_and_spec_only(tmp_path: Path) -> None:
    dist = tmp_path / "dist"
    output = dist / "baluffo-portable"
    output.mkdir(parents=True)
    scratch = [
        dist / ".pyinstaller-work",
        dist / ".pyinstaller-spec",
        dist / ".pyinstaller-helper-work",
        dist / ".pyinstaller-helper-spec",
    ]
    for name in [
        ".pyinstaller-dist",
        ".pyinstaller-helper-dist",
    ]:
        folder = dist / name
        folder.mkdir()
        (folder / "keep.txt").write_text("keep", encoding="utf-8")
    for folder in scratch:
        folder.mkdir()
        (folder / "Build").mkdir()
        (folder / "Build" / "state.txt").write_text("state", encoding="utf-8")

    removed = cleanup_pyinstaller_scratch(output)

    assert sorted(path.name for path in removed) == sorted(path.name for path in scratch)
    assert all(not folder.exists() for folder in scratch)
    assert output.is_dir()
    assert (dist / ".pyinstaller-dist" / "keep.txt").is_file()
    assert (dist / ".pyinstaller-helper-dist" / "keep.txt").is_file()
