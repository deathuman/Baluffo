from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

import pytest

from tools.out_retention import main

MIB = 1024 * 1024


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    root = tmp_path / "repo"
    root.mkdir()
    subprocess.run(["git", "init", "-b", "main"], cwd=root, check=True, capture_output=True)
    (root / ".state").mkdir()

    tree = root / "_out" / "tree"
    tree.mkdir(parents=True)
    (tree / "cache.bin").write_bytes(b"C" * MIB)
    return root


def _manifest(repo: Path, name: str, tree: str, delete: list[str], after: float = 0.0) -> Path:
    path = repo / name
    data = {
        "schemaVersion": 1,
        "trees": [{"path": tree, "delete": delete, "expectedSizeMBAfter": after}],
    }
    path.write_text(json.dumps(data), encoding="utf-8")
    return path


def _symlink(link: Path, target: Path, *, directory: bool = False) -> None:
    try:
        link.symlink_to(target, target_is_directory=directory)
    except (OSError, NotImplementedError) as exc:
        if os.name == "nt":
            pytest.skip(
                f"cannot create symlink {link.name} on Windows without "
                "Developer Mode or administrator"
            )
        pytest.skip(f"symlinks are unavailable on this runner: {exc}")


def _junction(link: Path, target: Path) -> None:
    made = subprocess.run(
        ["cmd", "/c", "mklink", "/J", str(link), str(target)], capture_output=True
    )
    if made.returncode:
        pytest.skip("junctions are unavailable on this runner")


def _link_tree(link: Path, target: Path) -> None:
    if os.name != "nt":
        _symlink(link, target, directory=True)
        return
    _junction(link, target)


def _dangling_link(link: Path, target: Path) -> None:
    if os.name != "nt":
        _symlink(link, target, directory=True)
        return
    target.mkdir()
    _junction(link, target)
    target.rmdir()


def test_apply_and_verify_reject_a_linked_tree(repo: Path, capsys) -> None:
    real = repo / "_out" / "real-tree"
    real.mkdir()
    (real / "cache.bin").write_bytes(b"C" * MIB)
    _link_tree(repo / "_out" / "link-tree", real)
    assert main(["index", "--repo", str(repo)]) == 0
    manifest = _manifest(repo, "linked.json", "_out/link-tree", ["cache.bin"])

    assert main(["apply", "--repo", str(repo), "--manifest", str(manifest), "--apply"]) == 1
    assert "symlink or junction" in capsys.readouterr().err
    assert (real / "cache.bin").exists()
    assert main(["verify", "--repo", str(repo), "--manifest", str(manifest)]) == 1
    assert "symlink or junction" in capsys.readouterr().err


def test_apply_and_verify_reject_a_file_escaping_the_tree(repo: Path, capsys) -> None:
    (repo / "outside.bin").write_bytes(b"O" * MIB)
    _symlink(repo / "_out" / "tree" / "escape.bin", repo / "outside.bin")
    assert main(["index", "--repo", str(repo)]) == 0
    manifest = _manifest(repo, "escaped.json", "_out/tree", ["cache.bin"])

    assert main(["apply", "--repo", str(repo), "--manifest", str(manifest), "--apply"]) == 1
    assert "resolves outside the tree" in capsys.readouterr().err
    assert (repo / "_out" / "tree" / "cache.bin").exists()
    assert main(["verify", "--repo", str(repo), "--manifest", str(manifest)]) == 1
    assert "resolves outside the tree" in capsys.readouterr().err


def test_apply_and_verify_reject_a_nested_directory_link(repo: Path, capsys) -> None:
    docs = repo / "docs"
    docs.mkdir()
    (docs / "guide.md").write_text("Evidence: `_out/nested/data/keep.bin`.\n", encoding="utf-8")
    subprocess.run(["git", "add", "docs/guide.md"], cwd=repo, check=True, capture_output=True)
    data = repo / "_out" / "nested" / "data"
    data.mkdir(parents=True)
    (data / "keep.bin").write_bytes(b"K" * MIB)
    _link_tree(repo / "_out" / "nested" / "link", data)
    assert main(["index", "--repo", str(repo)]) == 0
    manifest = _manifest(repo, "nested.json", "_out/nested", ["link/keep.bin"], after=1.0)

    assert main(["apply", "--repo", str(repo), "--manifest", str(manifest), "--apply"]) == 1
    assert "symlink or junction" in capsys.readouterr().err
    assert (data / "keep.bin").exists()
    assert main(["verify", "--repo", str(repo), "--manifest", str(manifest)]) == 1
    assert "symlink or junction" in capsys.readouterr().err


def test_apply_and_verify_reject_a_broken_nested_link(repo: Path, capsys) -> None:
    _dangling_link(repo / "_out" / "tree" / "broken", repo / "_out" / "missing")
    assert main(["index", "--repo", str(repo)]) == 0
    manifest = _manifest(repo, "broken.json", "_out/tree", ["cache.bin"])

    assert main(["apply", "--repo", str(repo), "--manifest", str(manifest), "--apply"]) == 1
    assert "symlink or junction" in capsys.readouterr().err
    assert (repo / "_out" / "tree" / "cache.bin").exists()
    assert main(["verify", "--repo", str(repo), "--manifest", str(manifest)]) == 1
    assert "symlink or junction" in capsys.readouterr().err


def test_apply_and_verify_reject_a_dangling_link_as_absent(repo: Path, capsys) -> None:
    _dangling_link(repo / "_out" / "gone-link", repo / "_out" / "missing")
    assert main(["index", "--repo", str(repo)]) == 0
    manifest = _manifest(repo, "dangling.json", "_out/gone-link", ["gone.bin"])

    for command in ("apply", "verify"):
        assert main([command, "--repo", str(repo), "--manifest", str(manifest)]) == 1
        assert "tree is not a directory" in capsys.readouterr().err
