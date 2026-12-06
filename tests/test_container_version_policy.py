from __future__ import annotations

import json
import subprocess
from pathlib import Path

import pytest
import yaml

from tools.repo_health.container_version_policy import (
    _WINDOW_REMEDY_RULE,
    NON_SHIPPED_PATTERNS,
    ROOT,
    SHIPPED_OVERRIDES,
    VERSION_FILES,
    WindowCommit,
    _declared_release_tag_versions,
    check_container_shipped_code_version_gate,
    evaluate_window,
    is_shipped_path,
)


def _run(repo: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603
        ["git", *args],
        cwd=repo,
        capture_output=True,
        text=True,
        check=False,
    )


def _init_git_repo(tmp_path: Path) -> Path:
    repo = tmp_path / "repo"
    repo.mkdir()
    _run(repo, "init", "-q", "-b", "main")
    _run(repo, "config", "user.email", "test@example.com")
    _run(repo, "config", "user.name", "Test Runner")
    return repo


def _write_version_files(repo: Path, version: str) -> None:
    (repo / "src").mkdir(parents=True, exist_ok=True)
    (repo / "src" / "app_version.py").write_text(f'APP_VERSION = "{version}"\n', encoding="utf-8")


def test_version_source_is_app_version_only() -> None:
    """One version source: retired app-store metadata is not a release anchor here."""
    assert VERSION_FILES == ("src/app_version.py",)


def _commit_all(repo: Path, message: str) -> None:
    _run(repo, "add", "-A")
    completed = _run(repo, "commit", "-q", "-m", message)
    assert completed.returncode == 0, completed.stderr


def _commit_bump(repo: Path) -> None:
    _write_version_files(repo, "0.2.140")
    _commit_all(repo, "release(v0.2.140): initial")
    _write_version_files(repo, "0.2.141")
    _commit_all(repo, "release(v0.2.141): bump container version")


def _head_sha(repo: Path) -> str:
    return _run(repo, "rev-parse", "HEAD").stdout.strip()


def test_is_shipped_path_classifies_docs_vs_code() -> None:
    assert is_shipped_path("src/jobs/adapters/plugins/static/phapp.py")
    assert not is_shipped_path("scripts/bump_version.py")
    assert not is_shipped_path("umbrel-app-store.yml")
    assert not is_shipped_path("deathuman-baluffo/umbrel-app.yml")
    assert not is_shipped_path("deathuman-baluffo/docker-compose.yml")
    assert not is_shipped_path("deathuman-baluffo/exports.sh")
    assert is_shipped_path("data/defaults/source-registry-active.seed.json")
    assert is_shipped_path("Dockerfile")
    assert not is_shipped_path("docs/RELEASE.md")
    assert not is_shipped_path("docs/archive/old-plan.md")
    assert not is_shipped_path("tests/test_foo.py")
    assert not is_shipped_path("tools/repo_health/repo_guardrails.py")
    assert not is_shipped_path(".github/workflows/lint.yml")
    assert not is_shipped_path("opencode.json")
    assert not is_shipped_path("README.md")
    assert not is_shipped_path("release-notes.md")


def test_memory_notes_are_not_shipped_paths() -> None:
    """Continuity notes must not force a container republish.

    ``memory/`` was a shipped path, so committing a memory note re-triggered
    ``Build Container`` and retagged the current version with newer code -- the
    0.2.140 reuse trap.
    """
    assert not is_shipped_path("memory/platform-improvement-report-2026-08-26.md")
    assert not is_shipped_path("memory/notes/anything.md")


def test_dockerignore_excludes_memory_notes() -> None:
    """The image must not carry AI continuity notes, which are not runtime inputs."""
    patterns = {
        line.strip()
        for line in (ROOT / ".dockerignore").read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    }
    assert "memory" in patterns
    assert "memory/**" in patterns


# Directories that are dev/agent tooling and never runtime inputs. Each must be
# BOTH excluded from the image (.dockerignore) and treated as non-shipped, or the
# two drift apart in a way nobody notices until a push is blocked for no reason.
#
# `.agents/` is here because it was missed: skills were shipped into the image by
# `COPY . .` and, until 2026-10-02, an edit to a SKILL.md was classified as
# shipped container code. `memory/` already had this rule and a test; skills are
# the same class and had neither.
DEV_TOOLING_DIRS = ("docs", "tests", "memory", ".agents", ".github")


def _dockerignore_patterns() -> set[str]:
    return {
        line.strip()
        for line in (ROOT / ".dockerignore").read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    }


def _dockerignore_excludes(patterns: set[str], directory: str) -> bool:
    """A bare directory name and a `dir/**` glob both exclude the whole tree in Docker,
    so either form satisfies the intent. `.github` is listed bare; the rest carry both."""
    return directory in patterns or f"{directory}/**" in patterns


@pytest.mark.parametrize("directory", DEV_TOOLING_DIRS)
def test_dev_tooling_dir_is_excluded_from_the_image(directory: str) -> None:
    assert _dockerignore_excludes(_dockerignore_patterns(), directory), (
        f".dockerignore must exclude {directory}/"
    )


@pytest.mark.parametrize("directory", DEV_TOOLING_DIRS)
def test_dev_tooling_dir_is_not_shipped_container_code(directory: str) -> None:
    """An edit here must never republish a released container tag."""
    assert f"{directory}/**" in NON_SHIPPED_PATTERNS


def test_dockerignore_and_nonshipped_agree_on_dev_tooling() -> None:
    """The invariant as one assertion, so a new tooling dir cannot half-register.

    Not a blanket cross-check: the two lists are deliberately not 1:1.
    `package-lock.json` is excluded from neither (the Dockerfile copies it and it
    changes the build), and `tools/**` is non-shipped for edits while the image
    keeps only the runtime leaf that `SHIPPED_OVERRIDES` names. Dev/agent
    tooling must be absent from both.
    """
    patterns = _dockerignore_patterns()
    non_shipped = set(NON_SHIPPED_PATTERNS)
    for directory in DEV_TOOLING_DIRS:
        assert _dockerignore_excludes(patterns, directory), f"{directory} must leave the image"
        assert f"{directory}/**" in non_shipped


# The Node manifest and its lockfile are the same class and were registered
# separately by accident: `package-lock.json` was added, `package.json` was not.
# A Dependabot dev-dependency bump rewrites both, so it was still counted as
# shipped code and still re-triggered Build Container. See
# `test_evaluate_window_allows_dev_dependency_bump_once_released` for the
# consequence, and `test_package_json_declares_no_runtime_dependencies` for the
# invariant that makes excluding the manifest sound at all.
def test_manifest_and_lockfile_classify_together() -> None:
    assert not is_shipped_path("package.json")
    assert not is_shipped_path("package-lock.json")


def test_package_json_declares_no_runtime_dependencies() -> None:
    """Keep the blanket `package.json` exclusion honest.

    Dev deps install into the image's build stage only, which is the whole
    reason both files are non-shipped. That reasoning only holds while the
    manifest declares no runtime `dependencies`. Adding one makes the manifest
    shipped code again, so fail here where a re-think is cheap instead of
    mis-classifying silently. `.dockerignore` deliberately keeps both files in
    the image, so they change its digest; the exemption is that a toolchain bump
    should not be allowed to republish a released tag.
    """
    manifest = json.loads((ROOT / "package.json").read_text(encoding="utf-8"))
    assert not manifest.get("dependencies"), (
        "package.json is non-shipped because it declares no runtime dependencies; "
        "adding some makes it shipped code and it must leave NON_SHIPPED_PATTERNS "
        "and the build-container path filters"
    )


def test_shipped_override_beats_the_broad_tooling_rule() -> None:
    """The one tools/ runtime leaf is shipped; the rest of the tree is not.

    Excluding most of `tools/` from the image is only consistent while the
    leaf the app imports is still gated as shipped code, and an ordinary
    tooling edit still cannot republish a container tag.
    """
    assert is_shipped_path("tools/coverage_board_identity.py")
    assert not is_shipped_path("tools/repo_health/container_version_policy.py")


def test_declared_release_tag_versions_parses_intent_forms() -> None:
    assert _declared_release_tag_versions("feat: x\n\nRelease-tag: v0.2.142") == ["0.2.142"]
    assert _declared_release_tag_versions("feat: x\n\nrelease-tag: 0.2.142") == ["0.2.142"]
    assert _declared_release_tag_versions("release(v0.2.142): ship it") == ["0.2.142"]
    assert _declared_release_tag_versions("release(0.2.142): ship it") == ["0.2.142"]
    assert _declared_release_tag_versions("chore(release): prepare 0.2.142") == ["0.2.142"]
    assert _declared_release_tag_versions("feat: plain change without intent") == []


def _commit(sha: str, subject: str, message: str, files: tuple[str, ...]) -> WindowCommit:
    return WindowCommit(sha=sha, subject=subject, message=message, files=files)


def test_evaluate_window_ignores_no_shipped_commits() -> None:
    commits = [
        _commit("a1b2c3d4", "docs: update guide", "docs: update guide", ("docs/RELEASE.md",))
    ]
    assert evaluate_window(commits, "0.2.141") == []


def test_evaluate_window_ignores_mixed_docs_only_window() -> None:
    commits = [
        _commit("a1b2c3d4", "docs: update", "docs: update", ("docs/RELEASE.md",)),
        _commit("b2c3d4e5", "chore: guardrail", "chore: guardrail", ("tools/repo_health/x.py",)),
    ]
    assert evaluate_window(commits, "0.2.141") == []


def test_evaluate_window_fails_shipped_without_bump_or_intent() -> None:
    commits = [_commit("a1b2c3d4", "feat: adapter", "feat: adapter", ("src/jobs/x.py",))]
    failures = evaluate_window(commits, "0.2.141")
    assert len(failures) == 1
    assert "0.2.141" in failures[0]
    assert "feat: adapter" in failures[0]
    assert "Release-tag" in failures[0]


def test_window_failure_names_the_shipped_commit_requirement() -> None:
    """The remedy must say the intent line belongs on a shipped commit.

    Told only to add a line to "a commit message in this window", an operator can
    put it on the docs or tools commit that records the release, where the gate
    never looks -- and then discover at push time that nothing was discharged.
    """
    commits = [_commit("a1b2c3d4", "feat: adapter", "feat: adapter", ("src/jobs/x.py",))]
    failures = evaluate_window(commits, "0.2.141")
    assert len(failures) == 1
    assert "commit in this window that itself touches a shipped path" in failures[0]
    assert "tools commit outside the runtime leaf" in failures[0]
    assert "Release-tag: v0.2.141" in failures[0]


def test_intent_on_a_docs_commit_does_not_close_the_window() -> None:
    """Intent is read from shipped commits only, so a docs commit discharges nothing."""
    commits = [
        _commit("a1b2c3d4", "feat: adapter", "feat: adapter", ("src/jobs/x.py",)),
        _commit(
            "b2c3d4e5",
            "docs: record the release",
            "docs: record the release\n\nRelease-tag: v0.2.142",
            ("docs/RELEASE.md",),
        ),
    ]
    assert evaluate_window(commits, "0.2.141")


def test_evaluate_window_passes_with_release_tag_line() -> None:
    commits = [
        _commit(
            "a1b2c3d4",
            "feat: adapter",
            "feat: adapter\n\nRelease-tag: v0.2.142",
            ("src/jobs/x.py",),
        )
    ]
    assert evaluate_window(commits, "0.2.141") == []


def test_evaluate_window_passes_with_release_subject() -> None:
    commits = [
        _commit(
            "a1b2c3d4",
            "release(v0.2.142): adapter",
            "release(v0.2.142): adapter",
            ("src/jobs/x.py",),
        )
    ]
    assert evaluate_window(commits, "0.2.141") == []


def test_evaluate_window_rejects_intent_older_than_current() -> None:
    commits = [
        _commit(
            "a1b2c3d4",
            "feat: adapter",
            "feat: adapter\n\nRelease-tag: v0.2.140",
            ("src/jobs/x.py",),
        )
    ]
    assert len(evaluate_window(commits, "0.2.141")) == 1


def test_evaluate_window_accepts_intent_equal_to_current() -> None:
    """A post-bump fix retagged into the same release declares "= current"."""
    commits = [
        _commit(
            "a1b2c3d4",
            "fix: adapter",
            "fix: adapter\n\nRelease-tag: v0.2.141",
            ("src/jobs/x.py",),
        )
    ]
    assert evaluate_window(commits, "0.2.141") == []


def test_evaluate_window_rejects_intent_equal_to_current_once_released() -> None:
    """Once the current version is published, "= current" is no longer permission.

    This is the bug from 2026-10-01: `Release-tag: v<current>` counted as intent
    forever, so a shipped commit could keep declaring the already-published
    version and republish its container tag.
    """
    commits = [
        _commit(
            "b1c2d3e4",
            "refactor(css)",
            "refactor(css)\n\nRelease-tag: v0.2.141",
            ("styles/admin.css",),
        )
    ]
    failures = evaluate_window(commits, "0.2.141", current_released=True)
    assert failures, "a released version must not be republishable via '= current' intent"
    assert "v0.2.141" in failures[0]


def test_evaluate_window_rejects_newer_intent_once_released() -> None:
    """Even a strictly-newer declaration cannot authorise overwriting a live tag.

    Declaring `v0.2.142` is correct bookkeeping for where the change should ship,
    but it does not move the version, so the push would still overwrite the
    published `0.2.141` image. The version has to actually move.
    """
    commits = [
        _commit(
            "c1d2e3f4",
            "refactor(css)",
            "refactor(css)\n\nRelease-tag: v0.2.142",
            ("styles/admin.css",),
        )
    ]
    failures = evaluate_window(commits, "0.2.141", current_released=True)
    assert failures, "a newer Release-tag must not substitute for a version bump"
    assert "Bump the version" in failures[0]


def test_both_window_failures_teach_the_same_remedy_placement() -> None:
    """Released or not, the remedy has to sit on the code it covers.

    The released branch used to say only "bump", so an operator who bumped first
    and shipped second met the same gate twice with no hint that the bump has to
    cover the shipped commits. One shared sentence is what stops the two paths
    teaching different lessons.
    """
    commits = [_commit("a1b2c3d4", "feat: adapter", "feat: adapter", ("src/jobs/x.py",))]
    untagged = evaluate_window(commits, "0.2.141")[0]
    released = evaluate_window(commits, "0.2.141", current_released=True)[0]
    assert _WINDOW_REMEDY_RULE in untagged
    assert _WINDOW_REMEDY_RULE in released
    assert "tools commit outside the runtime leaf" in released


def test_bump_before_the_shipped_commit_does_not_close_the_window(tmp_path: Path) -> None:
    """The released message's ordering claim, reproduced on real history.

    A bare "bump the version" invites bumping first and shipping second. That
    moves the anchor to the new bump, so the shipped commit lands in a fresh
    window and fails again -- the bump only closes a window it comes after.
    """
    repo = _init_git_repo(tmp_path)
    _commit_bump(repo)
    _run(repo, "tag", "v0.2.141")
    _write_version_files(repo, "0.2.142")
    _commit_all(repo, "release(v0.2.142): bump first")
    (repo / "src" / "feature.py").write_text("x = 1\n", encoding="utf-8")
    _commit_all(repo, "feat: ship after the bump")

    failures = check_container_shipped_code_version_gate(repo)
    assert len(failures) == 1
    assert "v0.2.142" in failures[0]

    _write_version_files(repo, "0.2.143")
    _commit_all(repo, "release(v0.2.143): bump after the shipped code")
    assert check_container_shipped_code_version_gate(repo) == []


def test_evaluate_window_allows_dev_dependency_bump_once_released() -> None:
    """A Dependabot dev-dep bump must not need a version bump or release intent.

    This is the PR #12 failure. The bump was `eslint` and `knip` in
    `devDependencies`, touching exactly these two files, against the released
    `v0.3.002`. `package-lock.json` was registered as non-shipped but
    `package.json` was not, so the commit counted as shipped code and the
    pre-commit gate failed a linter bump. That in turn would have forced
    spending a release version on toolchain-only changes -- the exact cost the
    lockfile exemption was added to avoid.
    """
    commits = [
        _commit(
            "49b32e15",
            "chore(deps-dev): bump the js-dev-tooling group",
            "chore(deps-dev): bump the js-dev-tooling group",
            ("package.json", "package-lock.json"),
        )
    ]
    assert evaluate_window(commits, "0.3.002", current_released=True) == []


def test_evaluate_window_allows_pre_release_churn_by_default() -> None:
    """Before a release, republishing the bumped version is inert and stays allowed.

    Nobody can hold an unreleased version string, so this churn reaches nobody.
    Blocking it would cost a release-window fix for nothing.
    """
    commits = [
        _commit(
            "d1e2f3a4", "fix: bridge", "fix: bridge\n\nRelease-tag: v0.2.141", ("src/bridge/x.py",)
        )
    ]
    assert evaluate_window(commits, "0.2.141") == []


def test_gate_ignores_shipped_commits_already_inside_the_release_tag(tmp_path: Path) -> None:
    """Shipped code that is an ancestor of the release tag is inside the image already."""
    repo = _init_git_repo(tmp_path)
    _commit_bump(repo)
    (repo / "src" / "feature.py").write_text("x = 1\n", encoding="utf-8")
    _commit_all(repo, "feat: shipped before the release")
    _run(repo, "tag", "v0.2.141")

    # No commit after the tag, so nothing can overwrite it.
    assert check_container_shipped_code_version_gate(repo) == []


def test_gate_blocks_shipped_code_after_a_release_even_with_newer_intent(tmp_path: Path) -> None:
    """The end-to-end shape of the 2026-10-01 incident, reproduced."""
    repo = _init_git_repo(tmp_path)
    _commit_bump(repo)
    (repo / "src" / "feature.py").write_text("x = 1\n", encoding="utf-8")
    _commit_all(repo, "feat: part of the release")
    _run(repo, "tag", "v0.2.141")
    (repo / "styles").mkdir(exist_ok=True)
    (repo / "styles" / "admin.css").write_text(".x { color: red }\n", encoding="utf-8")
    _commit_all(repo, "refactor(css): delete dead rules\n\nRelease-tag: v0.2.142")

    failures = check_container_shipped_code_version_gate(repo)
    assert failures, "shipped code after a released version must be blocked"
    assert "v0.2.141" in failures[0]
    assert "Bump the version" in failures[0]


def test_gate_allows_non_shipped_work_after_a_release(tmp_path: Path) -> None:
    """Docs/tools/tests-only commits never touch the image, released or not."""
    repo = _init_git_repo(tmp_path)
    _commit_bump(repo)
    _run(repo, "tag", "v0.2.141")
    (repo / "docs").mkdir(exist_ok=True)
    (repo / "docs" / "plan.md").write_text("notes\n", encoding="utf-8")
    _commit_all(repo, "docs(plans): notes only")

    assert check_container_shipped_code_version_gate(repo) == []


def test_gate_fails_shipped_code_after_bump_without_bump_or_intent(tmp_path: Path) -> None:
    repo = _init_git_repo(tmp_path)
    _commit_bump(repo)
    (repo / "src" / "feature.py").write_text("x = 1\n", encoding="utf-8")
    _commit_all(repo, "feat: new container feature")

    failures = check_container_shipped_code_version_gate(repo)
    assert len(failures) == 1
    assert "0.2.141" in failures[0]
    assert "new container feature" in failures[0]


def test_gate_passes_when_bump_commit_is_the_window_head(tmp_path: Path) -> None:
    repo = _init_git_repo(tmp_path)
    _commit_bump(repo)
    assert check_container_shipped_code_version_gate(repo) == []


def test_bump_first_window_message_names_the_shipped_commit_requirement(tmp_path: Path) -> None:
    """The remedy wording must survive a real history, not just a WindowCommit list.

    Bump first, then ship, then record the release in a docs commit carrying the
    intent line. That last commit is where an operator naturally writes
    ``Release-tag:``, and the gate must still fail and say so: the anchor is the
    bump commit (so it is not listed as offending code), and the intent sits on
    a path the gate ignores.
    """
    repo = _init_git_repo(tmp_path)
    _commit_bump(repo)
    bump_sha = _head_sha(repo)

    (repo / "src" / "feature.py").write_text("x = 1\n", encoding="utf-8")
    _commit_all(repo, "feat: adapter for a new board")
    shipped_sha = _head_sha(repo)

    (repo / "docs").mkdir(exist_ok=True)
    (repo / "docs" / "RELEASE.md").write_text("# notes\n", encoding="utf-8")
    _commit_all(repo, "docs: record the release\n\nRelease-tag: v0.2.141")

    failures = check_container_shipped_code_version_gate(repo)
    assert len(failures) == 1
    failure = failures[0]
    assert "commit in this window that itself touches a shipped path" in failure
    assert "tools commit outside the runtime leaf" in failure
    assert "Release-tag: v0.2.141" in failure
    assert f"- {shipped_sha[:8]} feat: adapter for a new board" in failure
    assert bump_sha[:8] not in failure, "the bump is the anchor, not offending code"


def test_bump_first_window_is_cleared_by_the_tag_that_contains_it(tmp_path: Path) -> None:
    """Ancestry decides, end to end: the same history flips red/green/red.

    Untagged, a bump-first window is a failure. Tagging that exact history makes
    every commit an ancestor of the tag -- inside the published image -- so it
    clears. A shipped commit after the tag reopens the window as a released-
    version failure, which intent cannot discharge.
    """
    repo = _init_git_repo(tmp_path)
    _commit_bump(repo)
    (repo / "src" / "feature.py").write_text("x = 1\n", encoding="utf-8")
    _commit_all(repo, "feat: adapter for a new board")
    assert check_container_shipped_code_version_gate(repo), "untagged window must fail"

    _run(repo, "tag", "v0.2.141")
    assert check_container_shipped_code_version_gate(repo) == []

    (repo / "src" / "feature.py").write_text("x = 2\n", encoding="utf-8")
    _commit_all(repo, "fix: adapter edge case\n\nRelease-tag: v0.2.142")
    failures = check_container_shipped_code_version_gate(repo)
    assert len(failures) == 1
    assert "v0.2.141" in failures[0]
    assert "Bump the version" in failures[0]


def test_gate_passes_with_release_tag_intent(tmp_path: Path) -> None:
    repo = _init_git_repo(tmp_path)
    _commit_bump(repo)
    (repo / "src" / "feature.py").write_text("x = 1\n", encoding="utf-8")
    _commit_all(repo, "feat: new container feature\n\nRelease-tag: v0.2.142")

    assert check_container_shipped_code_version_gate(repo) == []


def test_gate_passes_with_release_subject_intent(tmp_path: Path) -> None:
    repo = _init_git_repo(tmp_path)
    _commit_bump(repo)
    (repo / "src" / "feature.py").write_text("x = 1\n", encoding="utf-8")
    _commit_all(repo, "release(v0.2.142): ship the feature")

    assert check_container_shipped_code_version_gate(repo) == []


def test_gate_ignores_docs_only_window(tmp_path: Path) -> None:
    repo = _init_git_repo(tmp_path)
    _commit_bump(repo)
    docs_dir = repo / "docs"
    docs_dir.mkdir()
    (docs_dir / "RELEASE.md").write_text("# notes\n", encoding="utf-8")
    _commit_all(repo, "docs: update release guide")

    assert check_container_shipped_code_version_gate(repo) == []


def _workflow_paths_blocks() -> list[tuple[str, ...]]:
    """Return the ``paths`` lists from the container workflow, per trigger."""
    workflow = ROOT / ".github" / "workflows" / "build-container.yml"
    data = yaml.safe_load(workflow.read_text(encoding="utf-8"))
    # PyYAML parses the YAML 1.1 ``on:`` key as boolean True, not the string "on".
    triggers = data.get("on") or data.get(True)
    return [tuple(triggers[event]["paths"]) for event in ("push", "pull_request")]


def test_container_workflow_paths_stay_aligned_with_guardrail() -> None:
    """The republish trigger must include exactly what the policy calls shipped.

    `paths-ignore` can only exclude, so it cannot express the one `tools/` leaf
    the app imports and the image carries: a branch push touching only that leaf
    would never rebuild. The `paths` form composes the same two tuples, excludes
    the non-shipped paths, and re-includes the leaf last.
    """
    blocks = _workflow_paths_blocks()
    assert blocks, "expected push + pull_request paths blocks in build-container.yml"
    expected = ("**", *(f"!{pattern}" for pattern in NON_SHIPPED_PATTERNS), *SHIPPED_OVERRIDES)
    for block in blocks:
        # Preserve order so reviewers can diff the two lists at a glance.
        assert block == expected
