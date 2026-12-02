from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

import pytest

from tools.out_citations import ManifestError, build_index, extract_citations
from tools.out_retention import main

MIB = 1024 * 1024


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", *args],
        cwd=repo,
        check=True,
        text=True,
        capture_output=True,
    ).stdout.strip()


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    root = tmp_path / "repo"
    root.mkdir()
    _git(root, "init", "-b", "main")
    _git(root, "config", "user.email", "retention-test@example.invalid")
    _git(root, "config", "user.name", "Retention Test")

    docs = root / "docs"
    docs.mkdir()
    (docs / "guide.md").write_text(
        "Read `_out/tree/REPORT.md` and `_out/tree/data/big.bin`.\n",
        encoding="utf-8",
    )
    _git(root, "add", "docs/guide.md")
    _git(root, "commit", "-m", "docs")

    state = root / ".state"
    state.mkdir()
    (state / "STATE-test.md").write_text(
        "Evidence: `_out/tree/log.txt`.\n",
        encoding="utf-8",
    )

    tree = root / "_out" / "tree"
    (tree / "data").mkdir(parents=True)
    (tree / "REPORT.md").write_bytes(b"R" * MIB)
    (tree / "log.txt").write_bytes(b"L" * MIB)
    (tree / "data" / "big.bin").write_bytes(b"B" * MIB)
    (tree / "data" / "keep.json").write_bytes(b"K" * MIB)
    (tree / "cache.bin").write_bytes(b"C" * MIB)
    return root


def _manifest(
    repo: Path,
    *,
    delete: list[str],
    retain: list[str] | None = None,
    expected_after: float = 4.0,
    expected_before: float | None = 5.0,
    tree: str = "_out/tree",
    filename: str = "manifest.json",
) -> Path:
    entry = {
        "path": tree,
        "delete": delete,
        "retain": retain or [],
        "expectedSizeMBAfter": expected_after,
        "reason": "test pass",
    }
    if expected_before is not None:
        entry["expectedSizeMBBefore"] = expected_before
    path = repo / filename
    path.write_text(json.dumps({"schemaVersion": 1, "trees": [entry]}), encoding="utf-8")
    return path


def _tree_manifest(
    repo: Path, tree: str, delete: list[str], filename: str, expected_after: float = 4.0
) -> Path:
    return _manifest(
        repo,
        tree=tree,
        delete=delete,
        expected_after=expected_after,
        expected_before=None,
        filename=filename,
    )


def test_extract_citations_skips_placeholders_and_strips_punctuation() -> None:
    text = (
        "`_out/a/b.json`, `_out/a/`, `_out/<slice>`, `_out/foo/{a,b}`, "
        "`_out/run/$STAMP`, `_out//tree`, `_out/./...`, `_out/ellipsis/...`, "
        "and `_out/tree/log.txt`.\n"
    )

    assert extract_citations(text) == [
        ("_out/a/b.json", 1, False),
        ("_out/a", 1, False),
        ("_out/foo", 1, True),
        ("_out/run", 1, True),
        ("_out/tree", 1, False),
        ("_out/ellipsis", 1, True),
        ("_out/tree/log.txt", 1, False),
    ]
    with pytest.raises(ManifestError):
        extract_citations("`_out/tree/../other`")


def test_index_records_normalized_citations(repo: Path) -> None:
    with (repo / "docs" / "guide.md").open("a", encoding="utf-8") as handle:
        handle.write(r"`_OUT\tree\UPPER.md` `_out/My Tree/報告.md`" + "\n")
    (repo / "_out" / "tree" / "UPPER.md").write_bytes(b"U")
    (repo / "_out" / "My Tree").mkdir()
    (repo / "_out" / "My Tree" / "報告.md").write_bytes(b"U")
    references = build_index(repo)["references"]

    assert references["_out/tree/UPPER.md"]["citations"] == [{"source": "docs/guide.md", "line": 2}]
    assert references["_out/My Tree/報告.md"]["kind"] == "file"
    assert "_out/My" not in references


def test_index_records_tracked_docs_and_state_citations(repo: Path) -> None:
    index = build_index(repo)

    assert index["sourceCount"] == 2
    assert index["referenceCount"] == 3
    assert index["references"]["_out/tree/REPORT.md"]["citations"] == [
        {"source": "docs/guide.md", "line": 1}
    ]
    assert index["references"]["_out/tree/log.txt"]["citations"] == [
        {"source": ".state/STATE-test.md", "line": 1}
    ]
    assert index["references"]["_out/tree/REPORT.md"]["kind"] == "file"


def test_index_scans_tracked_markdown_outside_docs(repo: Path) -> None:
    tools = repo / "tools"
    tools.mkdir()
    (tools / "README.md").write_text(
        "Tool evidence: `_out/tree/tool-evidence.txt`.",
        encoding="utf-8",
    )
    (repo / "_out" / "tree" / "tool-evidence.txt").write_bytes(b"T" * MIB)
    _git(repo, "add", "tools/README.md")

    index = build_index(repo)

    assert index["references"]["_out/tree/tool-evidence.txt"]["citations"] == [
        {"source": "tools/README.md", "line": 1}
    ]


def test_index_scans_non_markdown_docs(repo: Path) -> None:
    perf = repo / "docs" / "perf"
    perf.mkdir()
    (perf / "baseline.json").write_text(
        json.dumps({"artifact": "_out/tree/non-md-evidence.txt"}),
        encoding="utf-8",
    )
    (repo / "_out" / "tree" / "non-md-evidence.txt").write_bytes(b"N" * MIB)
    _git(repo, "add", "docs/perf/baseline.json")

    index = build_index(repo)

    assert index["references"]["_out/tree/non-md-evidence.txt"]["citations"] == [
        {"source": "docs/perf/baseline.json", "line": 1}
    ]


def test_placeholder_prefix_protects_the_whole_tree(repo: Path, capsys) -> None:
    runs = repo / "_out" / "tree" / "runs"
    runs.mkdir()
    (runs / "evidence.bin").write_bytes(b"P" * MIB)
    with (repo / "docs" / "guide.md").open("a", encoding="utf-8") as handle:
        handle.write("Placeholder: `_out/tree/<run>/evidence.bin`.\n")
    assert main(["index", "--repo", str(repo)]) == 0
    manifest = _manifest(repo, delete=["runs/evidence.bin"])

    assert main(["apply", "--repo", str(repo), "--manifest", str(manifest)]) == 1
    assert "tree-root citation" in capsys.readouterr().err
    assert (runs / "evidence.bin").exists()


def test_index_requires_a_state_directory(repo: Path, capsys) -> None:
    shutil.rmtree(repo / ".state")

    assert main(["index", "--repo", str(repo)]) == 1
    assert ".state directory is required" in capsys.readouterr().err


def test_index_fails_cleanly_outside_a_git_repo(capsys) -> None:
    with tempfile.TemporaryDirectory() as directory:
        assert main(["index", "--repo", directory]) == 1
    assert "cannot list tracked docs" in capsys.readouterr().err


def test_apply_refuses_a_cited_file_and_deletes_nothing(repo: Path, capsys) -> None:
    assert main(["index", "--repo", str(repo)]) == 0
    manifest = _manifest(repo, delete=["REPORT.md"])

    assert main(["apply", "--repo", str(repo), "--manifest", str(manifest), "--apply"]) == 1
    assert "refusing cited evidence" in capsys.readouterr().err
    assert (repo / "_out" / "tree" / "REPORT.md").exists()


@pytest.mark.parametrize("tree_path", ["_out//tree", "_out/./tree"])
def test_redundant_separators_cannot_bypass_citation_refusal(
    repo: Path, capsys, tree_path: str
) -> None:
    assert main(["index", "--repo", str(repo)]) == 0
    path = _tree_manifest(repo, tree_path, ["REPORT.md"], "redundant.json")

    assert main(["apply", "--repo", str(repo), "--manifest", str(path), "--apply"]) == 1
    assert "refusing cited evidence" in capsys.readouterr().err
    assert (repo / "_out" / "tree" / "REPORT.md").exists()


@pytest.mark.skipif(os.name != "nt", reason="case-insensitive filesystem behavior")
def test_case_variant_tree_cannot_bypass_citation_refusal(repo: Path, capsys) -> None:
    assert main(["index", "--repo", str(repo)]) == 0
    path = _tree_manifest(repo, "_out/TREE", ["report.md"], "case.json")

    assert main(["apply", "--repo", str(repo), "--manifest", str(path), "--apply"]) == 1
    assert "refusing cited evidence" in capsys.readouterr().err
    assert (repo / "_out" / "tree" / "REPORT.md").exists()


def test_apply_is_a_dry_run_by_default(repo: Path, capsys) -> None:
    assert main(["index", "--repo", str(repo)]) == 0
    manifest = _manifest(repo, delete=["cache.bin"], expected_after=4.0)

    assert main(["apply", "--repo", str(repo), "--manifest", str(manifest)]) == 0
    assert "dry run" in capsys.readouterr().out
    assert (repo / "_out" / "tree" / "cache.bin").exists()


def test_apply_deletes_only_the_plan_and_verify_passes(repo: Path) -> None:
    assert main(["index", "--repo", str(repo)]) == 0
    manifest = _manifest(repo, delete=["cache.bin"], expected_after=4.0)

    assert main(["apply", "--repo", str(repo), "--manifest", str(manifest), "--apply"]) == 0
    assert not (repo / "_out" / "tree" / "cache.bin").exists()
    assert (repo / "_out" / "tree" / "REPORT.md").exists()
    assert (repo / "_out" / "tree" / "data" / "big.bin").exists()
    assert main(["verify", "--repo", str(repo), "--manifest", str(manifest)]) == 0


def test_retain_exception_keeps_a_cited_file_under_the_delete_path(repo: Path) -> None:
    assert main(["index", "--repo", str(repo)]) == 0
    manifest = _manifest(
        repo,
        delete=["data/"],
        retain=["data/big.bin"],
        expected_after=4.0,
    )

    assert main(["apply", "--repo", str(repo), "--manifest", str(manifest), "--apply"]) == 0
    assert (repo / "_out" / "tree" / "data" / "big.bin").exists()
    assert not (repo / "_out" / "tree" / "data" / "keep.json").exists()
    assert main(["verify", "--repo", str(repo), "--manifest", str(manifest)]) == 0


def test_cited_ancestor_directory_refuses_a_manifest_subtree(repo: Path, capsys) -> None:
    sub = repo / "_out" / "tree" / "data" / "sub"
    sub.mkdir()
    (sub / "evidence.bin").write_bytes(b"E" * MIB)
    with (repo / "docs" / "guide.md").open("a", encoding="utf-8") as handle:
        handle.write("Directory: `_out/tree/data`.\n")
    assert main(["index", "--repo", str(repo)]) == 0
    path = _tree_manifest(repo, "_out/tree/data/sub", ["evidence.bin"], "subtree.json", 0.0)

    assert main(["apply", "--repo", str(repo), "--manifest", str(path)]) == 1
    assert "manifest tree is inside it" in capsys.readouterr().err
    assert (sub / "evidence.bin").exists()


def test_cited_directory_refuses_a_delete_inside_it(repo: Path, capsys) -> None:
    with (repo / "docs" / "guide.md").open("a", encoding="utf-8") as handle:
        handle.write("Directory: `_out/tree/data`.\n")
    assert main(["index", "--repo", str(repo)]) == 0
    manifest = _manifest(repo, delete=["data/keep.json"])

    assert main(["apply", "--repo", str(repo), "--manifest", str(manifest)]) == 1
    err = capsys.readouterr().err
    assert "cited as a directory" in err and "inside it" in err
    assert (repo / "_out" / "tree" / "data" / "keep.json").exists()


def test_cited_directory_under_a_delete_prefix_needs_a_directory_retain(repo: Path, capsys) -> None:
    tree = repo / "_out" / "keep-tree"
    (tree / "data" / "keep").mkdir(parents=True)
    (tree / "data" / "other.bin").write_bytes(b"O" * MIB)
    (tree / "data" / "keep" / "evidence.bin").write_bytes(b"E" * MIB)
    (tree / "data" / "keep" / "empty").mkdir()
    (tree / "root.log").write_bytes(b"R" * MIB)
    with (repo / "docs" / "guide.md").open("a", encoding="utf-8") as handle:
        handle.write("Directory: `_out/keep-tree/data/keep`.\n")
    assert main(["index", "--repo", str(repo)]) == 0

    refused = _tree_manifest(repo, "_out/keep-tree", ["data/"], "manifest.json", 1.0)
    assert main(["apply", "--repo", str(repo), "--manifest", str(refused)]) == 1
    err = capsys.readouterr().err
    assert "refusing cited evidence" in err and "covers it" in err
    assert (tree / "data" / "keep" / "evidence.bin").exists()

    allowed = _manifest(
        repo,
        tree="_out/keep-tree",
        delete=["data/"],
        retain=["data/keep/"],
        expected_after=2.0,
        expected_before=None,
        filename="retain.json",
    )
    assert main(["apply", "--repo", str(repo), "--manifest", str(allowed), "--apply"]) == 0
    assert (tree / "data" / "keep" / "evidence.bin").exists()
    assert (tree / "data" / "keep" / "empty").is_dir()
    assert not (tree / "data" / "other.bin").exists()
    assert main(["verify", "--repo", str(repo), "--manifest", str(allowed)]) == 0


def test_legacy_deleted_manifest_shape_is_accepted(repo: Path) -> None:
    assert main(["index", "--repo", str(repo)]) == 0
    legacy = {
        "deleted": [
            {
                "path": "_out/tree",
                "sizeMBBefore": 5.0,
                "sizeMBAfter": 4.0,
                "delete": {"paths": ["cache.bin"], "exceptions": []},
            }
        ],
        "verification": {"expectedRemainingTotalMB": 4.0},
    }
    path = repo / "legacy-manifest.json"
    path.write_text(json.dumps(legacy), encoding="utf-8")

    assert main(["apply", "--repo", str(repo), "--manifest", str(path)]) == 0


def test_verify_accepts_an_absent_expected_zero_tree(repo: Path, capsys) -> None:
    assert main(["index", "--repo", str(repo)]) == 0
    path = _tree_manifest(repo, "_out/already-gone", ["gone.bin"], "absent-zero.json", 0.0)

    assert main(["verify", "--repo", str(repo), "--manifest", str(path)]) == 0
    assert "match their expected after sizes" in capsys.readouterr().out


def test_verify_refuses_a_cited_delete_when_the_path_is_already_absent(repo: Path, capsys) -> None:
    (repo / "_out" / "tree" / "REPORT.md").unlink()
    assert main(["index", "--repo", str(repo)]) == 0
    manifest = _manifest(repo, delete=["REPORT.md"], expected_after=4.0, expected_before=None)

    assert main(["verify", "--repo", str(repo), "--manifest", str(manifest)]) == 1
    err = capsys.readouterr().err
    assert "refusing cited evidence" in err and "REPORT.md" in err


def test_stale_index_refuses_apply(repo: Path, capsys) -> None:
    assert main(["index", "--repo", str(repo)]) == 0
    with (repo / "docs" / "guide.md").open("a", encoding="utf-8") as handle:
        handle.write("Also `_out/tree/new-citation.json`.\n")
    manifest = _manifest(repo, delete=["cache.bin"])

    assert main(["apply", "--repo", str(repo), "--manifest", str(manifest)]) == 1
    assert "reference index is stale" in capsys.readouterr().err


def test_wrong_expected_size_refuses_apply(repo: Path, capsys) -> None:
    assert main(["index", "--repo", str(repo)]) == 0
    manifest = _manifest(repo, delete=["cache.bin"], expected_after=3.0)

    assert main(["apply", "--repo", str(repo), "--manifest", str(manifest)]) == 1
    assert "predicted after size" in capsys.readouterr().err
