import subprocess
import sys
from pathlib import Path

import pytest

from src.app_version import get_app_version
from tools.repo_health.release_docs_policy import (
    test_changelog_holds_no_unpublished_section_above_the_last_release_tag,
    test_changelog_keeps_unreleased_above_versioned_rollup,
    test_release_notes_artifact_matches_current_version,
    test_umbrel_listing_notes_name_the_current_release,
)


def test_release_notes_extractor_uses_top_changelog_section(
    repo_root: Path, tmp_path: Path
) -> None:
    script_path = repo_root / "scripts" / "extract_release_notes.py"
    changelog_path = repo_root / "docs" / "CHANGELOG.md"
    output_path = tmp_path / "release-notes.md"
    app_version = get_app_version()

    completed = subprocess.run(  # noqa: S603
        [
            sys.executable,
            str(script_path),
            "--version",
            app_version,
            "--changelog",
            str(changelog_path),
            "--output",
            str(output_path),
        ],
        cwd=repo_root,
        capture_output=True,
        check=True,
        text=True,
    )

    extracted = output_path.read_text(encoding="utf-8")
    assert str(output_path) in completed.stdout
    assert extracted.startswith(f"## [{app_version}] - ")
    assert "## [Unreleased]" not in extracted


def test_release_notes_guardrail_accepts_current_version(repo_root: Path) -> None:
    """The tracked release-notes.md must be regenerated for the current app version."""
    release_notes_path = repo_root / "release-notes.md"
    assert release_notes_path.is_file(), "test precondition: release-notes.md is tracked"
    test_release_notes_artifact_matches_current_version(repo_root)  # noqa: S101 - raises on stale


def test_changelog_unreleased_guardrail_accepts_current_tree(repo_root: Path) -> None:
    """The tracked changelog keeps an `[Unreleased]` section above the versioned rollup."""
    changelog_path = repo_root / "docs" / "CHANGELOG.md"
    assert changelog_path.is_file(), "test precondition: docs/CHANGELOG.md is tracked"
    test_changelog_keeps_unreleased_above_versioned_rollup(repo_root)  # noqa: S101 - raises on drift


def test_changelog_unreleased_guardrail_rejects_missing_unreleased(repo_root: Path) -> None:
    """A changelog with no `[Unreleased]` heading must fail the docs guardrail."""
    changelog_path = repo_root / "docs" / "CHANGELOG.md"
    original = changelog_path.read_bytes()
    app_version = get_app_version()
    try:
        payload = (
            f"# Changelog\n\n---\n\n## [{app_version}] - 2026-08-18\n\n### Added\n\n- nothing\n"
        )
        changelog_path.write_bytes(payload.encode("utf-8"))
        with pytest.raises(AssertionError, match="missing the `## \\[Unreleased\\]` section"):
            test_changelog_keeps_unreleased_above_versioned_rollup(repo_root)
    finally:
        changelog_path.write_bytes(original)


def test_changelog_unreleased_guardrail_rejects_unreleased_below_rollup(repo_root: Path) -> None:
    """An `[Unreleased]` heading below the versioned rollup must fail the docs guardrail."""
    changelog_path = repo_root / "docs" / "CHANGELOG.md"
    original = changelog_path.read_bytes()
    app_version = get_app_version()
    try:
        payload = f"# Changelog\n\n---\n\n## [{app_version}] - 2026-08-18\n\n### Added\n\n- nothing\n\n---\n\n## [Unreleased]\n\n"
        changelog_path.write_bytes(payload.encode("utf-8"))
        with pytest.raises(AssertionError, match="must sit above the versioned rollup"):
            test_changelog_keeps_unreleased_above_versioned_rollup(repo_root)
    finally:
        changelog_path.write_bytes(original)


def test_release_notes_guardrail_rejects_stale_version(repo_root: Path, tmp_path: Path) -> None:
    """A version bump without regenerating release-notes.md must fail the docs guardrail."""
    release_notes_path = repo_root / "release-notes.md"
    original = release_notes_path.read_bytes()
    try:
        release_notes_path.write_bytes(b"## [0.0.0] - 1970-01-01\n\n> stale placeholder\n")
        with pytest.raises(AssertionError, match="release-notes.md is stale"):
            test_release_notes_artifact_matches_current_version(repo_root)
    finally:
        release_notes_path.write_bytes(original)


# --- the note body, not only its heading -----------------------------------
#
# 0.3.087 shipped with a correct `## [0.3.087]` heading over a body that said
# nothing had changed: the bump rendered both note files, the four fixes landed
# after it, and only the changelog moved. The heading-only guard passed. These
# fixtures reproduce that shape in a throwaway tree, so the failure is proven
# without a bad file having to sit in the repository.

_NOTES_TREE_VERSION = "0.9.901"
_NOTES_TREE_CHANGELOG = (
    "# Changelog\n\n---\n\n## [0.9.901] - 2026-01-02\n\n### Changed\n\n"
    "- Jobs: a new source reads its directory.\n"
    "- Admin: the rows keep their values.\n\n"
    "### Notes\n\n- No data format changed.\n\n"
    "## [0.9.900] - 2026-01-01\n\n### Changed\n\n- An older release's bullet.\n"
)
_NOTES_TREE_RELEASE_NOTES = (
    "## [0.9.901] - 2026-01-02\n\n### Changed\n\n"
    "- Jobs: a new source reads its directory.\n"
    "- Admin: the rows keep their values.\n\n"
    "### Notes\n\n- No data format changed.\n"
)
_NOTES_TREE_STALE_RELEASE_NOTES = (
    "## [0.9.901] - 2026-01-02\n\n### Changed\n\n- No change to the app you use.\n"
)
# The bump writes a folded scalar that doubles every newline, so the value keeps
# its own breaks. A fixture with single newlines would fold the bullets together
# and test the wrong shape.
_NOTES_TREE_UMBREL = (
    'version: "0.9.901"\nreleaseNotes: >-\n'
    "  Release 0.9.901\n\n\n  **Changed**\n\n"
    "  - Jobs: a new source reads its directory.\n\n"
    "  - Admin: the rows keep their values.\n"
)
_NOTES_TREE_STALE_UMBREL = (
    'version: "0.9.901"\nreleaseNotes: >-\n'
    "  Release 0.9.901\n\n\n  **Changed**\n\n"
    "  - No change to the app you use.\n"
)


def _write_notes_tree(root: Path, *, release_notes: str, umbrel_notes: str) -> None:
    """Write the four files the release-note guard reads into a throwaway tree."""
    (root / "src").mkdir(parents=True, exist_ok=True)
    (root / "src" / "app_version.py").write_text(
        f'APP_VERSION = "{_NOTES_TREE_VERSION}"\n', encoding="utf-8"
    )
    (root / "docs").mkdir(exist_ok=True)
    (root / "docs" / "CHANGELOG.md").write_text(_NOTES_TREE_CHANGELOG, encoding="utf-8")
    (root / "release-notes.md").write_text(release_notes, encoding="utf-8")
    manifest_dir = root / "deathuman-baluffo"
    manifest_dir.mkdir(exist_ok=True)
    (manifest_dir / "umbrel-app.yml").write_text(umbrel_notes, encoding="utf-8")


def test_release_notes_guardrail_rejects_a_note_that_says_nothing_changed(
    tmp_path: Path,
) -> None:
    """A note rendered before the fixes landed must fail, and pass once corrected.

    The stale body keeps the right version heading on purpose: that is the shape
    0.3.087 shipped, and the heading-only rule called it correct.
    """
    _write_notes_tree(
        tmp_path, release_notes=_NOTES_TREE_RELEASE_NOTES, umbrel_notes=_NOTES_TREE_UMBREL
    )
    test_release_notes_artifact_matches_current_version(tmp_path)  # noqa: S101 - correct notes pass

    _write_notes_tree(
        tmp_path, release_notes=_NOTES_TREE_STALE_RELEASE_NOTES, umbrel_notes=_NOTES_TREE_UMBREL
    )
    with pytest.raises(AssertionError, match="release-notes.md is stale"):
        test_release_notes_artifact_matches_current_version(tmp_path)

    _write_notes_tree(
        tmp_path, release_notes=_NOTES_TREE_RELEASE_NOTES, umbrel_notes=_NOTES_TREE_STALE_UMBREL
    )
    with pytest.raises(AssertionError, match="deathuman-baluffo/umbrel-app.yml's releaseNotes"):
        test_release_notes_artifact_matches_current_version(tmp_path)


def test_release_notes_guardrail_normalises_the_render(tmp_path: Path) -> None:
    """Wrapping and the category heading shape must not fail the guard."""
    wrapped = (
        "## [0.9.901] - 2026-01-02\n\n### Changed\n\n"
        "- Jobs: a new source reads its\n  directory.\n"
        "- Admin: the rows keep their values.\n\n"
        "### Notes\n\n- No data format changed.\n"
    )
    umbrel_wrapped = (
        'version: "0.9.901"\nreleaseNotes: >-\n'
        "  Release 0.9.901\n\n\n  **Changed**\n\n"
        "  - Jobs: a new source reads its\n  directory.\n\n"
        "  - Admin: the rows keep their values.\n"
    )
    _write_notes_tree(tmp_path, release_notes=wrapped, umbrel_notes=umbrel_wrapped)
    test_release_notes_artifact_matches_current_version(tmp_path)  # noqa: S101 - only the render differs


def test_umbrel_listing_notes_guardrail_accepts_current_tree(repo_root: Path) -> None:
    """The tracked Umbrel listing must name the current app version's release."""
    manifest_path = repo_root / "deathuman-baluffo" / "umbrel-app.yml"
    assert manifest_path.is_file(), "test precondition: the Umbrel manifest is tracked"
    test_umbrel_listing_notes_name_the_current_release(repo_root)  # noqa: S101 - raises on drift


def test_umbrel_listing_notes_guardrail_rejects_stale_listings(
    repo_root: Path,
) -> None:
    """An older release, or a version the current one only prefixes, must fail."""
    manifest_path = repo_root / "deathuman-baluffo" / "umbrel-app.yml"
    original, app_version = manifest_path.read_bytes(), get_app_version()
    try:
        for title in ("Release 0.0.1", f"Release {app_version}1"):
            manifest_path.write_text(
                f'version: "{app_version}"\nreleaseNotes: {title}\n', encoding="utf-8"
            )
            with pytest.raises(AssertionError, match="do not name"):
                test_umbrel_listing_notes_name_the_current_release(repo_root)
    finally:
        manifest_path.write_bytes(original)


def test_umbrel_listing_notes_guardrail_reads_the_tree_it_judges(tmp_path: Path) -> None:
    """A throwaway tree is judged by its own app version, not the imported one."""
    manifest = tmp_path / "deathuman-baluffo" / "umbrel-app.yml"
    test_umbrel_listing_notes_name_the_current_release(tmp_path)  # no manifest: skipped
    manifest.parent.mkdir()
    (tmp_path / "src").mkdir()
    (tmp_path / "src" / "app_version.py").write_text('APP_VERSION = "0.9.899"\n')
    manifest.write_text('version: "0.9.899"\nreleaseNotes: Release 0.9.899\n')
    test_umbrel_listing_notes_name_the_current_release(tmp_path)  # noqa: S101 - raises on drift
    manifest.write_text('version: "0.9.898"\nreleaseNotes: Release 0.9.899\n')
    with pytest.raises(AssertionError, match="declares '0.9.898'"):
        test_umbrel_listing_notes_name_the_current_release(tmp_path)
    manifest.write_text('version: "0.9.899"\nreleaseNotes: Release 0.9.898\n')
    with pytest.raises(AssertionError, match="do not name"):
        test_umbrel_listing_notes_name_the_current_release(tmp_path)


def test_tracked_docs_restore_is_byte_identical(repo_root: Path) -> None:
    """Rewriting and restoring tracked docs must preserve on-disk bytes exactly."""
    for rel_path in ("docs/CHANGELOG.md", "release-notes.md"):
        path = repo_root / rel_path
        before = path.read_bytes()
        try:
            path.write_bytes(b"## [0.0.0] - 1970-01-01\n\n> stale placeholder\n")
        finally:
            path.write_bytes(before)


# --- LF-only output --------------------------------------------------------
#
# The repo is LF-only (.gitattributes: `* text=auto eol=lf`). Path.write_text()
# with the default newline=None applies os.linesep translation, so on Windows
# these writers emitted CRLF and `ruff format --check` then failed on
# src/app_version.py -- a confusing failure that looks unrelated to the bump.
# These tests pin the newline="\n" argument so the bug cannot return silently.
#
# loc_budget.py is here for the same reason and was missed by the original
# sweep: it rewrote a tracked baseline as CRLF, so every `--update` on Windows
# produced a whole-file diff for a one-number change. Three writers have now
# needed this fix, which is why the list is pinned by test rather than by
# remembering.

_LF_SENSITIVE_WRITE_SITES = (
    ("scripts/bump_version.py", "_write"),
    ("scripts/extract_release_notes.py", "build_release_notes"),
    ("tools/repo_health/loc_budget.py", "write_baseline"),
)


@pytest.mark.parametrize(("rel_path", "func_name"), _LF_SENSITIVE_WRITE_SITES)
def test_release_scripts_write_lf_only(repo_root: Path, rel_path: str, func_name: str) -> None:
    """A release-tooling writer must pass newline="\\n" to write_text()."""
    import ast

    source = (repo_root / rel_path).read_text(encoding="utf-8")
    tree = ast.parse(source)

    target = next(
        (
            node
            for node in ast.walk(tree)
            if isinstance(node, ast.FunctionDef) and node.name == func_name
        ),
        None,
    )
    assert target is not None, f"{rel_path} has no {func_name}()"

    # Keep the call and its method name together: mypy does not carry the
    # `isinstance(node.func, ast.Attribute)` narrowing into a later `call.func`
    # access, so `call.func.attr` would be an attr-defined error on ast.expr.
    write_calls: list[tuple[ast.Call, str]] = [
        (node, node.func.attr)
        for node in ast.walk(target)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr in {"write_text", "write_bytes"}
    ]
    assert write_calls, f"{rel_path}:{func_name} no longer writes anything; update this test"

    for call, method_name in write_calls:
        keywords = {kw.arg for kw in call.keywords}
        assert "newline" in keywords, (
            f"{rel_path}:{func_name} calls {method_name}() at line {call.lineno} "
            'without newline="\\n", so it emits CRLF on Windows and breaks '
            "`ruff format --check` on the LF-only tree."
        )


def test_bump_version_writes_lf_on_this_platform(repo_root: Path, tmp_path: Path) -> None:
    """End-to-end: the bump helper must not emit CRLF bytes on any platform."""
    sys.path.insert(0, str(repo_root / "scripts"))
    try:
        import importlib

        bump_version = importlib.import_module("bump_version")
    finally:
        sys.path.pop(0)

    target = tmp_path / "sample.py"
    bump_version._write(target, 'APP_VERSION = "0.0.0"\n\n\n')  # noqa: SLF001 - pinning the writer

    raw = target.read_bytes()
    assert b"\r\n" not in raw, f"bump_version._write emitted CRLF: {raw!r}"
    assert raw.endswith(b"\n")


def test_loc_budget_writes_lf_baseline_on_this_platform(tmp_path: Path) -> None:
    """The loc baseline writer must not rewrite a tracked file as CRLF.

    Behavioural rather than AST-only, because the damage is in the bytes on
    disk: an LF-only tree plus a CRLF baseline means the next `git add` shows a
    whole-file diff, and the worktree copy stops matching the committed one.
    """
    import importlib.util

    repo_root = Path(__file__).resolve().parents[1]
    spec = importlib.util.spec_from_file_location(
        "loc_budget_under_test", repo_root / "tools" / "repo_health" / "loc_budget.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    # write_baseline targets a nested relative path and does not mkdir; the real
    # repo always has the file, so the fixture has to mirror the layout.
    (tmp_path / module.BASELINE_RELATIVE_PATH).parent.mkdir(parents=True)
    module.write_baseline(tmp_path, {"src": 1, "tests": 2})

    raw = (tmp_path / module.BASELINE_RELATIVE_PATH).read_bytes()
    assert b"\r\n" not in raw, f"loc_budget wrote CRLF into the baseline: {raw!r}"
    assert raw.endswith(b"\n")


# --- queued-version drift --------------------------------------------------
#
# The git tag is not the release marker for Baluffo: it publishes by version string (the
# GHCR image tag comes from src/app_version.py, not a git tag), so a real release can exist
# with no git tag (0.3.018 is that case -- published to GHCR, untagged). The guardrail
# therefore flags a versioned section as a phantom only when it is *strictly below the last
# tagged release* -- a version that was skipped and superseded by a release that did get
# tagged, whose notes the next tag would silently omit. These rules are pinned against
# repository shapes, not changelog text alone, so they build throwaway repos -- including the
# tag-less and shallow shapes automation actually uses.


def _git(repo: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 - fixed argv, no shell
        ["git", *args], cwd=repo, capture_output=True, text=True, check=False
    )


def _drifting_repo(tmp_path: Path, *, version: str, sections: list[str]) -> Path:
    repo = tmp_path / "repo"
    (repo / "docs").mkdir(parents=True)
    (repo / "src").mkdir(parents=True)
    _git(repo, "init", "-q", "-b", "main")
    _git(repo, "config", "user.email", "test@example.com")
    _git(repo, "config", "user.name", "Test Runner")
    (repo / "src" / "app_version.py").write_text(f'APP_VERSION = "{version}"\n', encoding="utf-8")
    body = "\n".join(
        f"## [{item}] - 2026-01-0{index}\n### Changed\n\n- something shipped in {item}\n"
        for index, item in enumerate(sections, start=1)
    )
    (repo / "docs" / "CHANGELOG.md").write_text(
        f"# Changelog\n\n## [Unreleased]\n\n{body}", encoding="utf-8"
    )
    _git(repo, "add", "-A")
    completed = _git(repo, "commit", "-q", "-m", "seed changelog")
    assert completed.returncode == 0, completed.stderr
    return repo


def _tag(repo: Path, version: str) -> None:
    completed = _git(repo, "tag", f"v{version}")
    assert completed.returncode == 0, completed.stderr


def test_drift_check_fails_a_section_below_the_last_tagged_release(tmp_path: Path) -> None:
    """A versioned section strictly below the last tagged release is a phantom.

    The old rule flagged *any* untagged non-current section, which is wrong once a
    release ships by version string with no git tag (0.3.018). The corrected rule flags
    only a section older than the newest tagged release -- here 0.3.014, buried below the
    tagged 0.3.015 -- while a newer untagged section (0.3.016) is a legitimately shipped
    or in-flight release and stays allowed.
    """
    repo = _drifting_repo(
        tmp_path, version="0.3.017", sections=["0.3.017", "0.3.016", "0.3.015", "0.3.014"]
    )
    _tag(repo, "0.3.015")

    with pytest.raises(AssertionError) as excinfo:
        test_changelog_holds_no_unpublished_section_above_the_last_release_tag(repo)

    message = str(excinfo.value)
    flagged = message.split("stranded below the last tagged release: ", 1)[1].split(". ", 1)[0]
    assert flagged == "0.3.014", (
        "only the section below the last tagged release should be flagged, "
        f"not a shipped/untagged or in-flight one: {message!r}"
    )
    assert "cross-channel checkpoint" in message, "the remedy must point at the release guide"


def test_drift_check_allows_a_shipped_untagged_release_above_the_last_tag(tmp_path: Path) -> None:
    """The 0.3.018 shape: a version published by version string with no git tag is fine.

    The guardrail must not require every released version to carry a git tag. Here 0.3.018
    (shipped on GHCR, untagged) sits above the last tagged release 0.3.017 and below the
    in-flight 0.3.019; it is a real release, so nothing is flagged.
    """
    repo = _drifting_repo(tmp_path, version="0.3.019", sections=["0.3.019", "0.3.018", "0.3.017"])
    _tag(repo, "0.3.017")

    test_changelog_holds_no_unpublished_section_above_the_last_release_tag(repo)


def test_drift_check_allows_the_just_shipped_release_when_the_last_tag_was_archived(
    tmp_path: Path,
) -> None:
    """The clamp can remove the only tagged section from the changelog.

    The release below the in-flight version is still the one that just shipped, so it
    must not be read as a phantom merely because the last tagged section was archived.
    An older untagged section is still rejected.
    """
    repo = _drifting_repo(tmp_path, version="0.3.058", sections=["0.3.058", "0.3.057"])
    _tag(repo, "0.3.048")

    test_changelog_holds_no_unpublished_section_above_the_last_release_tag(repo)

    repo = _drifting_repo(
        tmp_path / "older", version="0.3.059", sections=["0.3.059", "0.3.058", "0.3.057"]
    )
    _tag(repo, "0.3.048")

    with pytest.raises(AssertionError, match=r"0\.3\.057"):
        test_changelog_holds_no_unpublished_section_above_the_last_release_tag(repo)


def test_drift_check_allows_the_version_in_flight_to_await_its_tag(tmp_path: Path) -> None:
    """Between a bump and its release the current version legitimately has no tag."""
    repo = _drifting_repo(tmp_path, version="0.3.017", sections=["0.3.017", "0.3.016"])
    _tag(repo, "0.3.016")
    _tag(repo, "0.3.015")

    test_changelog_holds_no_unpublished_section_above_the_last_release_tag(repo)


def test_drift_check_still_fails_once_the_current_version_is_tagged(tmp_path: Path) -> None:
    """A stale section stays flagged even when the version in flight already shipped."""
    repo = _drifting_repo(tmp_path, version="0.3.017", sections=["0.3.017", "0.3.016"])
    _tag(repo, "0.3.017")

    with pytest.raises(AssertionError, match=r"0\.3\.016"):
        test_changelog_holds_no_unpublished_section_above_the_last_release_tag(repo)


def test_drift_check_declines_to_judge_a_checkout_with_no_tags(tmp_path: Path) -> None:
    """A clone fetched with `--no-tags` must not read every section as unpublished."""
    repo = _drifting_repo(tmp_path, version="0.3.017", sections=["0.3.017", "0.3.016", "0.3.015"])
    _tag(repo, "0.3.015")

    clone = tmp_path / "no-tags-clone"
    completed = _git(tmp_path, "clone", "-q", "--no-tags", str(repo), str(clone))
    assert completed.returncode == 0, completed.stderr
    assert _git(clone, "tag", "-l", "v*").stdout.strip() == "", "precondition: no tags"

    test_changelog_holds_no_unpublished_section_above_the_last_release_tag(clone)


def test_drift_check_declines_to_judge_a_shallow_checkout(tmp_path: Path) -> None:
    """`actions/checkout` defaults to a depth that holds only the tags it asked for."""
    repo = _drifting_repo(tmp_path, version="0.3.017", sections=["0.3.017", "0.3.016", "0.3.015"])
    _tag(repo, "0.3.015")

    clone = tmp_path / "shallow-clone"
    completed = _git(tmp_path, "clone", "-q", "--depth", "1", f"file://{repo}", str(clone))
    shallow = _git(clone, "rev-parse", "--is-shallow-repository").stdout.strip()
    if completed.returncode != 0 or shallow != "true":
        pytest.skip(f"git here cannot produce a shallow clone (rc={completed.returncode})")

    test_changelog_holds_no_unpublished_section_above_the_last_release_tag(clone)


def test_drift_guardrail_accepts_the_current_tree(repo_root: Path) -> None:
    """Every versioned section in this repo either shipped or is the version in flight."""
    test_changelog_holds_no_unpublished_section_above_the_last_release_tag(repo_root)
