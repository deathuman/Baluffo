from __future__ import annotations

import json
import re
import shutil
import subprocess
from pathlib import Path
from typing import cast
from urllib.error import HTTPError

import pytest
import yaml

from scripts import check_published_version as cpv

ROOT = Path(__file__).resolve().parents[1]


class _FakeResponse:
    def __init__(self, payload: bytes = b"", headers: dict[str, str] | None = None) -> None:
        self._payload = payload
        self.headers = headers or {}

    def read(self) -> bytes:
        return self._payload

    def __enter__(self) -> _FakeResponse:
        return self

    def __exit__(self, *exc: object) -> None:
        return None


def _token_response() -> _FakeResponse:
    return _FakeResponse(json.dumps({"token": "anon-token"}).encode("utf-8"))


def test_published_version_reports_digest(monkeypatch) -> None:
    digest = "sha256:" + "a" * 64
    responses = iter([_token_response(), _FakeResponse(headers={"Docker-Content-Digest": digest})])

    def fake_urlopen(request, timeout=None):
        return next(responses)

    monkeypatch.setattr(cpv.urllib.request, "urlopen", fake_urlopen)

    state = cpv.check_version_published("1.2.3")

    assert state.published is True
    assert state.digest == digest
    assert "ALREADY published" in state.detail
    assert "bump the version instead" in state.detail


def test_unpublished_version_is_not_a_failure(monkeypatch) -> None:
    def fake_urlopen(request, timeout=None):
        if "token" in getattr(request, "full_url", str(request)):
            return _token_response()
        raise HTTPError(str(request), 404, "not found", {}, None)

    monkeypatch.setattr(cpv.urllib.request, "urlopen", fake_urlopen)

    state = cpv.check_version_published("9.9.999")

    assert state.published is False
    assert state.digest is None
    assert "not published yet" in state.detail


def test_network_failure_degrades_to_skip_rather_than_crashing(monkeypatch) -> None:
    """A flaky registry must never break the release preflight."""

    def fake_urlopen(request, timeout=None):
        raise OSError("network unreachable")

    monkeypatch.setattr(cpv.urllib.request, "urlopen", fake_urlopen)

    state = cpv.check_version_published("1.2.3")

    assert state.published is False
    assert "registry lookup skipped" in state.detail
    assert "verify manually" in state.detail


def test_token_response_without_token_field_is_a_skip(monkeypatch) -> None:
    def fake_urlopen(request, timeout=None):
        return _FakeResponse(json.dumps({"nope": 1}).encode("utf-8"))

    monkeypatch.setattr(cpv.urllib.request, "urlopen", fake_urlopen)

    state = cpv.check_version_published("1.2.3")

    assert state.published is False
    assert "registry lookup skipped" in state.detail


def test_strict_mode_fails_when_published(monkeypatch, capsys) -> None:
    published = cpv.PublishedState("1.2.3", True, "sha256:x", "already there")
    monkeypatch.setattr(cpv, "check_version_published", lambda v: published)
    monkeypatch.setattr(cpv.sys, "argv", ["check_published_version.py", "--strict"])

    assert cpv.main() == 1

    fresh = cpv.PublishedState("1.2.4", False, None, "not published yet")
    monkeypatch.setattr(cpv, "check_version_published", lambda v: fresh)

    assert cpv.main() == 0
    assert "not published yet" in capsys.readouterr().out


def test_default_mode_warns_without_failing(monkeypatch) -> None:
    published = cpv.PublishedState("1.2.3", True, "sha256:x", "already there")
    monkeypatch.setattr(cpv, "check_version_published", lambda v: published)
    monkeypatch.setattr(cpv.sys, "argv", ["check_published_version.py"])

    assert cpv.main() == 0


def test_version_defaults_to_app_version(monkeypatch) -> None:
    from src.app_version import APP_VERSION

    captured: list[str] = []

    def fake_check(version: str) -> cpv.PublishedState:
        captured.append(version)
        return cpv.PublishedState(version, False, None, "not published yet")

    monkeypatch.setattr(cpv, "check_version_published", fake_check)
    monkeypatch.setattr(cpv.sys, "argv", ["check_published_version.py"])

    assert cpv.main() == 0
    assert captured == [APP_VERSION]


def test_an_absent_tag_reads_as_unpublished(monkeypatch) -> None:
    def fake_urlopen(request, timeout=None):
        if "token" in getattr(request, "full_url", str(request)):
            return _token_response()
        raise HTTPError(str(request), 404, "nope", {}, None)

    monkeypatch.setattr(cpv.urllib.request, "urlopen", fake_urlopen)

    state = cpv.check_version_published("1.2.3")

    assert state.published is False
    assert state.inconclusive is False
    assert "not published yet" in state.detail


@pytest.mark.parametrize("code", [401, 403])
def test_a_refused_lookup_is_inconclusive_not_unpublished(monkeypatch, code: int) -> None:
    """An auth refusal is not evidence the tag is free to push."""

    def fake_urlopen(request, timeout=None):
        if "token" in getattr(request, "full_url", str(request)):
            return _token_response()
        raise HTTPError(str(request), code, "denied", {}, None)

    monkeypatch.setattr(cpv.urllib.request, "urlopen", fake_urlopen)

    state = cpv.check_version_published("1.2.3")

    assert state.published is False
    assert state.inconclusive is True
    assert "refused the lookup" in state.detail
    assert "cannot prove" in state.detail


@pytest.mark.parametrize(("argv", "expected"), [(["--strict"], 1), ([], 0)])
def test_strict_treats_a_refused_lookup_as_a_failure(monkeypatch, argv, expected) -> None:
    refused = cpv.PublishedState(
        "1.2.3", False, None, "registry refused the lookup (HTTP 403)", inconclusive=True
    )
    monkeypatch.setattr(cpv, "check_version_published", lambda v: refused)
    monkeypatch.setattr(cpv.sys, "argv", ["check_published_version.py", *argv])

    assert cpv.main() == expected


def _build_workflow_steps() -> list[dict[str, object]]:
    workflow = yaml.safe_load(
        (ROOT / ".github" / "workflows" / "build-container.yml").read_text(encoding="utf-8")
    )
    return cast(list[dict[str, object]], workflow["jobs"]["build"]["steps"])


def test_build_workflow_refuses_to_republish_a_published_version() -> None:
    """The online check must run before the image build on a branch push.

    Umbrel compares version strings, so republishing a tag with newer code leaves
    every install pinned to that version with no reason to update. The offline
    guardrail deliberately treats only a git tag as released, and a container
    release is published by version string whether or not it is ever tagged
    (0.3.045 and 0.3.046 both went live on GHCR untagged). This wiring is the
    automated home for that question; without it the check only runs by hand.
    """
    steps = _build_workflow_steps()
    gate = next(
        (step for step in steps if "check_published_version.py" in str(step.get("run") or "")),
        None,
    )
    assert gate is not None, "build-container.yml must run the published-version check"
    assert "--strict" in str(gate["run"])
    condition = str(gate.get("if") or "")
    assert "github.event_name == 'push'" in condition
    assert "startsWith(github.ref, 'refs/heads/')" in condition

    names = [str(step.get("name") or "") for step in steps]
    assert names.index(str(gate["name"])) < names.index("Build and publish (main / tags)")


def test_pre_push_gate_runs_the_strict_published_version_guard_on_version_change() -> None:
    """The local push gate runs the Build Container guard only when the version changes."""
    steps = _build_workflow_steps()
    gate = next(
        step for step in steps if "check_published_version.py" in str(step.get("run") or "")
    )
    workflow_command = str(gate["run"]).strip()
    assert workflow_command == "python scripts/check_published_version.py --strict"
    package = json.loads((ROOT / "package.json").read_text(encoding="utf-8"))
    assert package["scripts"]["check:published-version:strict"] == workflow_command
    hook = (ROOT / ".githooks" / "pre-push").read_text(encoding="utf-8")
    assert hook.count("npm run check:published-version:strict") == 1
    assert 'if [ "$branch_ref" = "refs/heads/main" ]; then' in hook
    assert "if should_check_published_version; then" in hook
    assert ('git diff --quiet "$main_remote_sha" "$main_local_sha" -- src/app_version.py') in hook
    assert "Skipping the published-version check because the version did not change" in hook
    guarded_branch = hook.split("if should_check_published_version; then", 1)[1].split("else", 1)[0]
    assert (
        'run_timed_command "check:published-version" npm run check:published-version:strict'
    ) in guarded_branch


def test_build_workflow_main_push_triggers_only_when_app_version_changes() -> None:
    """A main push rebuilds only on a version bump; tracked `_out` reports are excluded."""
    workflow = cast(
        dict[object, object],
        yaml.safe_load(
            (ROOT / ".github" / "workflows" / "build-container.yml").read_text(encoding="utf-8")
        ),
    )
    triggers = cast(dict[str, object], workflow.get("on") or workflow.get(True))
    push = cast(dict[str, object], triggers["push"])
    pull_request = cast(dict[str, object], triggers["pull_request"])
    assert push["branches"] == ["main"]
    assert push["paths"] == ["src/app_version.py"]
    assert "!_out/**" in cast(list[str], pull_request["paths"])
    assert "workflow_call" in triggers
    assert "workflow_dispatch" in triggers


def _sh_executable() -> str | None:
    for candidate in (
        r"C:\Program Files\Git\bin\sh.exe",
        r"C:\Program Files\Git\usr\bin\sh.exe",
    ):
        if Path(candidate).is_file():
            return candidate
    return shutil.which("sh")


def _git(repo: Path, *args: str) -> str:
    completed = subprocess.run(
        ["git", "-C", str(repo), *args],
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    return completed.stdout.strip()


def _hook_decision(shell: str, function_script: str, repo: Path, local: str, remote: str) -> str:
    script = (
        function_script
        + '\nmain_local_sha="$1"\nmain_remote_sha="$2"\n'
        + "if should_check_published_version; then echo run; else echo skip; fi\n"
    )
    completed = subprocess.run(
        [shell, "-c", script, "--", local, remote],
        cwd=repo,
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    return completed.stdout.strip()


def test_pre_push_published_version_guard_skips_when_app_version_is_unchanged(
    tmp_path: Path,
) -> None:
    """The hook compares the pushed ref with the remote ref before running the guard."""
    shell = _sh_executable()
    if shell is None:
        pytest.skip("no POSIX shell available")
    hook = (ROOT / ".githooks" / "pre-push").read_text(encoding="utf-8")
    function = re.search(r"should_check_published_version\(\) \{\n.*?\n\}\n", hook, re.DOTALL)
    assert function is not None, "pre-push hook must define should_check_published_version"

    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init", "-q", "-b", "main")
    _git(repo, "config", "user.email", "test@example.com")
    _git(repo, "config", "user.name", "Test Runner")
    (repo / "src").mkdir()
    version_file = repo / "src" / "app_version.py"
    version_file.write_text('APP_VERSION = "0.3.114"\n', encoding="utf-8")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "-m", "release")
    base = _git(repo, "rev-parse", "HEAD")

    (repo / "src" / "fix.py").write_text("x = 1\n", encoding="utf-8")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "-m", "fix")
    fix = _git(repo, "rev-parse", "HEAD")

    version_file.write_text('APP_VERSION = "0.3.115"\n', encoding="utf-8")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "-m", "bump")
    bump = _git(repo, "rev-parse", "HEAD")

    function_script = function.group(0)
    assert _hook_decision(shell, function_script, repo, fix, base) == "skip"
    assert _hook_decision(shell, function_script, repo, bump, base) == "run"
    assert _hook_decision(shell, function_script, repo, base, base) == "skip"
    assert _hook_decision(shell, function_script, repo, base, "0" * 40) == "run"
    assert _hook_decision(shell, function_script, repo, fix, "1" * 40) == "run"
