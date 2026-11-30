#!/usr/bin/env python3
"""Apply a retention manifest without deleting cited evidence.

`index` scans citations through `tools/out_citations.py` and writes the
reference index. A manifest names trees, the paths to delete, optional retained
exceptions, and the expected byte-defined MiB before and after. `apply` is a
dry run unless `--apply` is passed, and both `apply` and `verify` refuse an
index that no longer matches a fresh scan.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from tools.out_citations import (  # noqa: E402
    DEFAULT_INDEX,
    OUT_ROOT,
    ManifestError,
    build_index,
    canonical_relative,
    load_index,
    path_segments,
    write_index,
)

MANIFEST_SCHEMA_VERSION = 1


@dataclass(frozen=True)
class TreePlan:
    entry: dict[str, Any]
    base: Path
    files: dict[str, Path]
    deleted: tuple[str, ...]
    before: int
    after: int

    @property
    def name(self) -> str:
        return self.entry["path"]


def mb(n: int) -> float:
    return round(n / 1024 / 1024, 1)


# Paths are compared as case-insensitive segments so `//`, `.`, trailing slashes,
# and Windows casing cannot bypass a citation check.


def _path_key(value: str) -> str:
    return "/".join(path_segments(value)).lower()


def _is_inside(path: str, parent: str) -> bool:
    path_key, parent_key = _path_key(path), _path_key(parent)
    return path_key == parent_key or path_key.startswith(parent_key + "/")


def _matches(rel: str, spec: str) -> bool:
    """A directory spec (trailing slash) matches its subtree; a file spec is exact."""
    return _is_inside(rel, spec) if spec.endswith("/") else _path_key(rel) == _path_key(spec)


def _retained(rel: str, retain_specs: list[str]) -> bool:
    """A directory retain (trailing slash) protects its subtree."""
    return any(spec.endswith("/") and _matches(rel, spec) for spec in retain_specs)


def _relative(path: str, parent: str) -> str:
    """`path` below `parent`, preserving case; empty when they are the same path."""
    if _path_key(path) == _path_key(parent):
        return ""
    return "/".join(path_segments(path)[len(path_segments(parent)) :])


def _expected_mb(entry: dict[str, Any], key: str, *, required: bool) -> float | None:
    value = entry.get(key)
    if value is None:
        if required:
            raise ManifestError(f"{entry.get('path')}: missing {key}")
        return None
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        raise ManifestError(f"{entry.get('path')}: {key} must be a number")
    return float(value)


def _manifest_trees(data: dict[str, Any]) -> tuple[list[Any], Any]:
    """Return `(trees, expected_total_mb)` from the concise or legacy schema."""
    if "trees" in data:
        return data["trees"], data.get("expectedTotalMBAfter")
    deleted = data.get("deleted")
    if not isinstance(deleted, list):
        raise ManifestError("unsupported retention manifest schema")
    trees = []
    for entry in deleted:
        delete = entry.get("delete") if isinstance(entry, dict) else None
        if not isinstance(delete, dict):
            raise ManifestError("legacy deleted entry is missing delete.paths")
        trees.append(
            {
                "path": entry.get("path"),
                "delete": delete.get("paths", []),
                "retain": delete.get("exceptions", []),
                "expectedSizeMBBefore": entry.get("sizeMBBefore"),
                "expectedSizeMBAfter": entry.get("sizeMBAfter"),
            }
        )
    verification = data.get("verification")
    total = verification.get("expectedRemainingTotalMB") if isinstance(verification, dict) else None
    return trees, total


def load_manifest(path: Path) -> dict[str, Any]:
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ManifestError(f"retention manifest must be an object: {path}")
    if data.get("schemaVersion") not in (None, MANIFEST_SCHEMA_VERSION):
        raise ManifestError(f"unsupported retention manifest schema in {path}")
    trees, expected_total = _manifest_trees(data)
    if not isinstance(trees, list) or not trees:
        raise ManifestError("retention manifest must contain a non-empty trees list")

    seen: set[str] = set()
    for entry in trees:
        if not isinstance(entry, dict):
            raise ManifestError("each tree entry must be an object")
        tree_path = canonical_relative(str(entry.get("path", "")), "tree.path")
        if not tree_path.startswith(OUT_ROOT + "/") or tree_path.endswith("/"):
            raise ManifestError(f"tree.path must name an {OUT_ROOT}/ subtree: {tree_path!r}")
        tree_key = _path_key(tree_path)
        if tree_key in seen:
            raise ManifestError(f"duplicate tree.path: {tree_path}")
        if any(_is_inside(tree_path, other) or _is_inside(other, tree_path) for other in seen):
            raise ManifestError(f"nested tree.paths are not supported: {tree_path}")
        seen.add(tree_key)
        delete = entry.get("delete")
        if not isinstance(delete, list) or not delete:
            raise ManifestError(f"{tree_path}: delete must be a non-empty list")
        retain = entry.get("retain", [])
        if not isinstance(retain, list):
            raise ManifestError(f"{tree_path}: retain must be a list")
        entry["path"] = tree_path
        entry["delete"] = [canonical_relative(spec, f"{tree_path}.delete") for spec in delete]
        entry["retain"] = [canonical_relative(spec, f"{tree_path}.retain") for spec in retain]
        entry["expectedSizeMBAfter"] = _expected_mb(entry, "expectedSizeMBAfter", required=True)
        before = _expected_mb(entry, "expectedSizeMBBefore", required=False)
        if before is not None:
            entry["expectedSizeMBBefore"] = before
    return {"trees": trees, "expectedTotalMBAfter": expected_total}


def _citation_text(reference: dict[str, Any]) -> str:
    citations = reference.get("citations", [])
    if not citations:
        return "cited"
    return f"{citations[0]['source']}:{citations[0]['line']}"


def _citation_conflicts(
    tree_path: str,
    index: dict[str, Any],
    delete_specs: list[str],
    retain_specs: list[str],
) -> list[str]:
    conflicts: list[str] = []
    for ref_path, reference in index["references"].items():
        if _path_key(ref_path) != _path_key(tree_path) and _is_inside(tree_path, ref_path):
            conflicts.append(
                f"{ref_path} is cited as a directory ({_citation_text(reference)}); "
                "the manifest tree is inside it"
            )
            continue
        if not _is_inside(ref_path, tree_path):
            continue
        cited = _citation_text(reference)
        rel = _relative(ref_path, tree_path)
        if not rel:
            conflicts.append(
                f"{ref_path} is cited as a directory ({cited}); "
                "a tree-root citation cannot be trimmed"
            )
        elif reference.get("kind") == "directory" or reference.get("placeholder"):
            retained = _retained(rel, retain_specs)
            inside_deleted = any(_is_inside(spec.rstrip("/"), rel) for spec in delete_specs)
            under_deleted = any(_matches(rel, spec) for spec in delete_specs)
            if not retained and (inside_deleted or under_deleted):
                reason = (
                    "a delete path inside it is not allowed"
                    if inside_deleted
                    else "a delete path covers it"
                )
                conflicts.append(f"{ref_path} is cited as a directory ({cited}); {reason}")
        elif any(_matches(rel, spec) for spec in delete_specs) and not any(
            _matches(rel, spec) for spec in retain_specs
        ):
            conflicts.append(f"{ref_path} is cited by {cited} but would be deleted")
    return conflicts


def _conflict_failure(entry: dict[str, Any], index: dict[str, Any]) -> str | None:
    conflicts = _citation_conflicts(
        entry["path"], index, list(entry["delete"]), list(entry.get("retain", []))
    )
    if not conflicts:
        return None
    return f"{entry['path']}: refusing cited evidence:\n  - " + "\n  - ".join(conflicts)


def _is_link(path: Path) -> bool:
    """A symlink or Windows junction is a link, not a real directory."""
    return path.is_symlink() or (os.name == "nt" and path.is_junction())


def _tree_files(base: Path) -> tuple[dict[str, Path], str | None]:
    """Map relative files, refusing directory links so a walk cannot alias the tree."""
    files: dict[str, Path] = {}
    pending = [base]
    while pending:
        directory = pending.pop()
        with os.scandir(directory) as entries:
            for entry in sorted(entries, key=lambda item: item.name):
                path = Path(entry.path)
                rel = path.relative_to(base).as_posix()
                if _is_link(path):
                    if not path.is_file():
                        return {}, f"{rel} is a symlink or junction"
                    files[rel] = path
                    continue
                if entry.is_dir():
                    pending.append(path)
                elif entry.is_file():
                    files[rel] = path
    return files, None


def _tree_escape(root: Path, tree_path: str, base: Path, files: dict[str, Path]) -> str | None:
    """Return why the tree or one of its files resolves outside `_out`, else None."""
    out_root = (root / OUT_ROOT).resolve()
    real_base = base.resolve()
    if real_base != out_root and out_root not in real_base.parents:
        return f"{tree_path}: tree resolves outside {OUT_ROOT}"
    for path in files.values():
        real = path.resolve()
        if real != real_base and real_base not in real.parents:
            return f"{tree_path}: {path.name} resolves outside the tree"
    return None


def _checked_tree_files(
    root: Path, tree_path: str, base: Path
) -> tuple[dict[str, Path], str | None]:
    """Files under a real tree, or the first link/escape failure."""
    if _is_link(base):
        return {}, f"{tree_path}: tree must not be a symlink or junction"
    files, error = _tree_files(base)
    if error:
        return {}, f"{tree_path}: {error}"
    return files, _tree_escape(root, tree_path, base, files)


def _selected(
    files: dict[str, Path], delete_specs: list[str], retain_specs: list[str]
) -> list[str]:
    """Files under a delete spec and not under a retain exception."""
    return [
        rel
        for rel in sorted(files)
        if any(_matches(rel, spec) for spec in delete_specs)
        and not any(_matches(rel, spec) for spec in retain_specs)
    ]


def _plan_tree(root: Path, entry: dict[str, Any]) -> TreePlan:
    tree_path = entry["path"]
    base = root / tree_path
    if not base.is_dir():
        raise ManifestError(f"{tree_path}: tree is not a directory")
    files, error = _checked_tree_files(root, tree_path, base)
    if error:
        raise ManifestError(error)
    delete_specs = list(entry["delete"])
    retain_specs = list(entry.get("retain", []))
    for spec in delete_specs + retain_specs:
        if not any(_matches(rel, spec) for rel in files):
            raise ManifestError(f"{tree_path}: {spec} matches no file")

    deleted = tuple(_selected(files, delete_specs, retain_specs))
    if not deleted:
        raise ManifestError(f"{tree_path}: manifest deletes no files")
    deleted_set = set(deleted)
    before = sum(path.stat().st_size for path in files.values())
    after = sum(files[rel].stat().st_size for rel in files if rel not in deleted_set)
    expected_after = entry["expectedSizeMBAfter"]
    if mb(after) != expected_after:
        raise ManifestError(
            f"{tree_path}: predicted after size is {mb(after)} MB, "
            f"manifest says {expected_after} MB"
        )
    expected_before = entry.get("expectedSizeMBBefore")
    if expected_before is not None and mb(before) != expected_before:
        raise ManifestError(
            f"{tree_path}: size before is {mb(before)} MB, manifest says {expected_before} MB"
        )
    return TreePlan(entry, base, files, deleted, before, after)


def _check_index(root: Path, index_path: Path) -> dict[str, Any]:
    try:
        stored = load_index(index_path)
    except (OSError, ValueError) as exc:
        raise ManifestError(f"cannot read reference index {index_path}: {exc}") from exc
    fresh = build_index(root)
    old, new = stored["references"], fresh["references"]
    drift = [path for path in sorted(set(old) | set(new)) if old.get(path) != new.get(path)]
    if drift:
        shown = ", ".join(drift[:5])
        raise ManifestError(
            f"reference index is stale ({len(drift)} path(s): {shown}); "
            "run `python tools/out_retention.py index` first"
        )
    return stored


def _plan_manifest(
    root: Path,
    manifest: dict[str, Any],
    index: dict[str, Any],
) -> list[TreePlan]:
    plans: list[TreePlan] = []
    for entry in manifest["trees"]:
        failure = _conflict_failure(entry, index)
        if failure:
            raise ManifestError(failure)
        plans.append(_plan_tree(root, entry))
    return plans


def _verify_tree(root: Path, entry: dict[str, Any]) -> tuple[list[str], int]:
    name = entry["path"]
    base = root / name
    expected_after = entry["expectedSizeMBAfter"]
    if not base.is_dir():
        if not base.exists() and not _is_link(base) and expected_after == 0.0:
            return [], 0
        return [f"{name}: tree is not a directory"], 0
    files, error = _checked_tree_files(root, name, base)
    if error:
        return [error], 0
    after = sum(path.stat().st_size for path in files.values())
    failures: list[str] = []
    if mb(after) != expected_after:
        failures.append(f"{name}: after size is {mb(after)} MB, expected {expected_after} MB")
    remaining = _selected(files, entry["delete"], entry.get("retain", []))
    if remaining:
        failures.append(f"{name}: planned delete file(s) remain: {remaining[:5]}")
    return failures, after


def _prune_empty_dirs(plan: TreePlan) -> None:
    retain_specs = list(plan.entry.get("retain", []))
    for spec in plan.entry["delete"]:
        if not spec.endswith("/"):
            continue
        target = plan.base / spec[:-1]
        if not target.is_dir():
            continue
        directories = sorted(
            (path for path in target.rglob("*") if path.is_dir()),
            key=lambda path: len(path.parts),
            reverse=True,
        )
        for directory in [*directories, target]:
            if _retained(directory.relative_to(plan.base).as_posix(), retain_specs):
                continue
            try:
                directory.rmdir()
            except OSError:
                pass


def _report_failures(failures: list[str]) -> int:
    for failure in failures:
        print(f"[FAIL] {failure}", file=sys.stderr)
    return 1


def command_index(args: argparse.Namespace) -> int:
    index = build_index(args.repo)
    write_index(args.index, index)
    print(
        f"[PASS] indexed {index['referenceCount']} referenced path(s) from "
        f"{index['sourceCount']} source file(s): {args.index}"
    )
    return 0


def command_apply(args: argparse.Namespace) -> int:
    manifest = load_manifest(args.manifest)
    index = _check_index(args.repo, args.index)
    plans = _plan_manifest(args.repo, manifest, index)
    for plan in plans:
        print(
            f"{plan.name}: {mb(plan.before)} MB -> {mb(plan.after)} MB; "
            f"{len(plan.deleted)} file(s) planned for deletion"
        )
    total_before = mb(sum(plan.before for plan in plans))
    total_after = mb(sum(plan.after for plan in plans))
    expected_total = manifest.get("expectedTotalMBAfter")
    if expected_total is not None and total_after != float(expected_total):
        raise ManifestError(
            f"total after size is {total_after} MB, manifest says {expected_total} MB"
        )
    if not args.apply:
        print(f"dry run: would retain {total_after} MB (from {total_before} MB)")
        return 0

    try:
        for plan in plans:
            for rel in plan.deleted:
                plan.files[rel].unlink()
            _prune_empty_dirs(plan)
    except OSError as exc:
        raise ManifestError(
            f"deletion failed after partial progress: {exc}; verify the tree before retrying"
        ) from exc

    _check_index(args.repo, args.index)
    failures = [failure for plan in plans for failure in _verify_tree(args.repo, plan.entry)[0]]
    if failures:
        return _report_failures(failures)
    print(
        f"[PASS] deleted {sum(len(plan.deleted) for plan in plans)} file(s); "
        f"{total_after} MB retained"
    )
    return 0


def command_verify(args: argparse.Namespace) -> int:
    manifest = load_manifest(args.manifest)
    index = _check_index(args.repo, args.index)
    failures: list[str] = []
    for entry in manifest["trees"]:
        failure = _conflict_failure(entry, index)
        if failure:
            failures.append(failure)
    total_after = 0
    for entry in manifest["trees"]:
        tree_failures, after = _verify_tree(args.repo, entry)
        failures.extend(tree_failures)
        total_after += after
    expected_total = manifest.get("expectedTotalMBAfter")
    if expected_total is not None and mb(total_after) != float(expected_total):
        failures.append(
            f"total after size is {mb(total_after)} MB, manifest says {expected_total} MB"
        )
    if failures:
        return _report_failures(failures)
    print(f"[PASS] {len(manifest['trees'])} tree(s) match their expected after sizes")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    subparsers = parser.add_subparsers(dest="command", required=True)

    def common(name: str) -> argparse.ArgumentParser:
        sub = subparsers.add_parser(name)
        sub.add_argument("--repo", type=Path, default=Path("."))
        sub.add_argument("--index", type=Path, default=DEFAULT_INDEX)
        return sub

    common("index")
    apply_parser = common("apply")
    apply_parser.add_argument("--manifest", type=Path, required=True)
    apply_parser.add_argument(
        "--apply",
        action="store_true",
        help="Delete the planned files. Without this flag the command is a dry run.",
    )
    verify_parser = common("verify")
    verify_parser.add_argument("--manifest", type=Path, required=True)
    args = parser.parse_args(argv)

    args.repo = args.repo.resolve()
    args.index = args.index if args.index.is_absolute() else args.repo / args.index
    try:
        if args.command == "index":
            return command_index(args)
        if args.command == "apply":
            return command_apply(args)
        return command_verify(args)
    except (ManifestError, OSError, ValueError) as exc:
        print(f"[FAIL] {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
