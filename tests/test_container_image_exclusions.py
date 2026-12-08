"""Every tracked file the container image excludes must be explicitly classified.

The three `data/` audit reports were gated as shipped container code while
`.dockerignore` kept them out of the image, so editing one burned a version and
republished a tag whose content had not changed. This file owns that invariant;
the window/version logic stays in test_container_version_policy.py.

`tools/` had the same problem the other way round: the policy called it
non-shipped while the image copied almost all of it into the build context. The
tree is now excluded except the one rule file the running app reads, and the
guards here keep that carve-out exact in both directions: the image side, the
trigger side, and the imports that make the leaf necessary.
"""

from __future__ import annotations

import ast
import fnmatch
import pathlib
import subprocess

from tools.repo_health.container_version_policy import (
    IMAGE_EXCLUDED_BUT_SHIPPED,
    SHIPPED_OVERRIDES,
    is_shipped_path,
)

ROOT = pathlib.Path(__file__).resolve().parents[1]


def _tracked_paths(prefix: str) -> list[str]:
    out = subprocess.run(
        ["git", "ls-files", prefix], capture_output=True, text=True, check=True, cwd=str(ROOT)
    )
    return [line for line in out.stdout.splitlines() if line.strip()]


def _image_included_paths(prefix: str) -> set[str]:
    """Replay the `prefix`-scoped patterns: the last matching pattern wins."""
    tracked = _tracked_paths(prefix)
    included = set(tracked)
    for raw in (ROOT / ".dockerignore").read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or not line.lstrip("!").startswith(prefix):
            continue
        pattern = line[1:] if line.startswith("!") else line
        matches = {candidate for candidate in tracked if fnmatch.fnmatch(candidate, pattern)}
        if line.startswith("!"):
            included |= matches
        else:
            included -= matches
    return included


def _replay_dockerignore(paths: list[str]) -> set[str]:
    """Replay the ignore file the way Docker does: a directory match covers its children.

    ``fnmatch`` has no notion of directories, so each path is also tested as every
    parent directory a Docker pattern could match. That is what makes
    ``.vscode/*`` exclude ``.vscode/debug-brave-profile/Default/Cache/data_0``
    while an exact ``!.vscode/launch.json`` re-includes the tracked file.
    """
    included = set(paths)
    for raw in (ROOT / ".dockerignore").read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        negated = line.startswith("!")
        pattern = line[1:] if negated else line
        matches = {
            candidate
            for candidate in paths
            if any(
                fnmatch.fnmatch(part, pattern)
                for part in (
                    candidate,
                    *(str(parent) for parent in pathlib.PurePosixPath(candidate).parents),
                )
            )
        }
        included = (included | matches) if negated else (included - matches)
    return included


def test_local_only_trees_never_reach_the_build_context() -> None:
    """`COPY . .` bakes every unignored tree into a locally built image.

    These are gitignored per-machine paths -- agent/tool state, editor config and
    the imported-conversation attachment tree -- so they carry no runtime input
    and must not be uploaded as image layers.
    """
    content = (ROOT / ".dockerignore").read_text(encoding="utf-8")
    patterns = {line.strip() for line in content.splitlines()}
    for path in (
        ".opencode",
        ".kilo",
        ".kilocode",
        ".freebuff",
        ".windsurf",
        ".vscode/*",
        ".playwright-mcp",
        ".state",
        ".cloud-attachments",
        ".mypy_cache",
        ".ruff_cache",
        ".coverage",
        ".coverage.*",
    ):
        assert path in patterns, f".dockerignore must exclude {path}"
    # The two tracked .vscode files are shipped by the container version policy;
    # a whole-tree exclusion would drop them from the image without saying so.
    assert "!.vscode/launch.json" in patterns
    assert "!.vscode/tasks.json" in patterns
    assert ".vscode" not in patterns


def test_the_vscode_recipe_drops_local_state_and_keeps_tracked_files() -> None:
    """`COPY . .` must not bake settings or the browser profile, but ships the two files."""
    tracked = [
        ".vscode/launch.json",
        ".vscode/tasks.json",
        ".vscode/settings.json",
        ".vscode/extensions.json",
        ".vscode/debug-brave-profile/Default/Cache/data_0",
    ]

    included = _replay_dockerignore(tracked)

    assert included == {".vscode/launch.json", ".vscode/tasks.json"}


def test_every_tracked_vscode_file_is_in_the_image_and_shipped() -> None:
    """A tracked editor file must stay in the image, or the version policy misses it."""
    tracked = _tracked_paths(".vscode/")
    assert tracked
    assert _image_included_paths(".vscode/") == set(tracked)
    for path in tracked:
        assert is_shipped_path(path), f"{path} is in the image but not gated as shipped"


def test_every_image_excluded_data_file_is_classified() -> None:
    """No tracked file may sit outside both the shipped and non-shipped buckets.

    The three `data/` audit reports were gated as shipped while `.dockerignore`
    kept them out of the image, so editing one burned a version and republished a
    tag with no content change. The two runtime data files are genuinely shipped
    and are listed in IMAGE_EXCLUDED_BUT_SHIPPED. Anything else excluded from the
    image has to be non-shipped.
    """
    in_image = _image_included_paths("data/")
    excluded = [p for p in _tracked_paths("data/") if p not in in_image]
    assert excluded, "expected some tracked data/ files to be excluded from the image"

    unclassified = [
        path
        for path in excluded
        if is_shipped_path(path) and path not in IMAGE_EXCLUDED_BUT_SHIPPED
    ]
    assert not unclassified, (
        "tracked files are excluded from the image but gated as shipped without being "
        f"declared in IMAGE_EXCLUDED_BUT_SHIPPED: {unclassified}"
    )


def test_image_excluded_but_shipped_entries_are_still_valid() -> None:
    """The allowlist cannot rot: each entry must stay tracked, excluded, and shipped."""
    in_image = _image_included_paths("data/")
    tracked = set(_tracked_paths("data/"))
    for path in IMAGE_EXCLUDED_BUT_SHIPPED:
        assert path in tracked, f"{path} is listed but no longer tracked"
        assert path not in in_image, f"{path} is listed but is now in the image"
        assert is_shipped_path(path), f"{path} is listed but is no longer gated shipped"


def test_image_included_tools_files_are_the_declared_runtime_leaves() -> None:
    """The image may copy a `tools/` file only when the app reads it at runtime.

    `provider_migration_advisory` imports one rule file from `tools/` while
    normalizing registry rows, and that rule cannot be mirrored exactly (the
    fallback skips host aliases and tenant positions), so the leaf has to stay
    in the image. Every other tooling file is dev-only and must leave it, or a
    tooling edit changes the image digest without the policy calling it shipped.
    Both sides are pinned to SHIPPED_OVERRIDES here.
    """
    in_image = _image_included_paths("tools/")
    assert in_image == set(SHIPPED_OVERRIDES), (
        ".dockerignore and SHIPPED_OVERRIDES must name the same runtime tooling "
        f"leaves: image keeps {sorted(in_image)}, policy ships {sorted(SHIPPED_OVERRIDES)}"
    )


def _tooling_modules(source: str) -> list[str]:
    """Names of the `tools.*` modules imported by ``source``."""
    modules: list[str] = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.ImportFrom) and node.module:
            modules.append(node.module)
        elif isinstance(node, ast.Import):
            modules.extend(alias.name for alias in node.names)
    return [name for name in modules if name == "tools" or name.startswith("tools.")]


def test_tooling_import_guard_reads_both_import_forms() -> None:
    """Pin the guard's own rule, including the guarded form the app uses."""
    assert _tooling_modules("from tools.a.b import c\n") == ["tools.a.b"]
    assert _tooling_modules("import tools.a\n") == ["tools.a"]
    assert _tooling_modules("from src.x import y\n") == []
    assert _tooling_modules(
        "try:\n    from tools.a import b\nexcept ImportError:\n    b = None\n"
    ) == ["tools.a"]


def test_runtime_tooling_imports_are_carried_by_the_image() -> None:
    """Every `tools.*` import in src/ must name a file the image carries.

    The container only keeps SHIPPED_OVERRIDES, so an import of any other
    tooling module is a startup failure in the container that nothing else in
    this file would notice.
    """
    imported = {
        module.replace(".", "/") + ".py"
        for path in sorted((ROOT / "src").rglob("*.py"))
        for module in _tooling_modules(path.read_text(encoding="utf-8"))
    }
    assert imported == set(SHIPPED_OVERRIDES), (
        "SHIPPED_OVERRIDES must name exactly the tooling files src/ imports, so an "
        "import the image does not carry and a leaf left in after its reader stopped "
        "importing it both fail: "
        f"imported {sorted(imported)}, declared {sorted(SHIPPED_OVERRIDES)}"
    )
