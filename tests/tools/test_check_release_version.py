"""A release tag must name the version the tagged tree builds.

The ``v*`` tag push path passes no ``--bundle-version``, so the channels name
their assets from the tag while the binary reports ``APP_VERSION``. These pin the
guard that refuses that mismatch before any channel builds.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest
import yaml

from tools import check_release_version as guard

ROOT = Path(__file__).resolve().parents[2]


def test_a_matching_tag_returns_the_version() -> None:
    assert guard.check_release_version("v0.3.077", app_version="0.3.077") == "0.3.077"


def test_the_tag_is_trimmed_but_must_carry_the_leading_v() -> None:
    assert guard.release_version_from_tag(" v0.3.077 ") == "0.3.077"
    with pytest.raises(ValueError, match="not a release tag"):
        guard.release_version_from_tag("0.3.077")


def test_a_mismatched_tag_names_both_versions() -> None:
    with pytest.raises(
        ValueError, match=r"names version 0\.3\.077.*declared version is '0\.3\.076'"
    ):
        guard.check_release_version("v0.3.077", app_version="0.3.076")


@pytest.mark.parametrize("tag", ["0.3", "v0.3", "0.3.077", "release-0.3.077", "v0.3.077-rc1", ""])
def test_a_non_release_tag_is_refused(tag: str) -> None:
    with pytest.raises(ValueError, match="not a release tag"):
        guard.release_version_from_tag(tag)


def test_main_exits_one_on_a_mismatch(monkeypatch, capsys) -> None:
    monkeypatch.setattr(guard, "APP_VERSION", "0.3.076")
    monkeypatch.setattr(guard, "ensure_required_python", lambda: None)
    monkeypatch.setattr(guard.sys, "argv", ["check_release_version.py", "--tag", "v0.3.077"])

    assert guard.main() == 1
    assert "bump the version" in capsys.readouterr().err


def test_read_declared_version_parses_the_file(tmp_path: Path) -> None:
    path = tmp_path / "app_version.py"
    path.write_text('"""Version."""\n\nAPP_VERSION = "0.3.070"\n', encoding="utf-8")

    assert guard.read_declared_version(path) == "0.3.070"


def test_read_declared_version_reports_an_unreadable_file(tmp_path: Path) -> None:
    missing = tmp_path / "absent.py"

    with pytest.raises(ValueError, match=re.escape(f"cannot read {missing}")):
        guard.read_declared_version(missing)


def test_main_reports_an_unreadable_declared_file(monkeypatch, tmp_path: Path, capsys) -> None:
    missing = tmp_path / "absent.py"
    monkeypatch.setattr(guard, "ensure_required_python", lambda: None)
    monkeypatch.setattr(
        guard.sys,
        "argv",
        ["check_release_version.py", "--tag", "v0.3.070", "--declared", str(missing)],
    )

    assert guard.main() == 1
    assert "cannot read" in capsys.readouterr().err


def test_read_declared_version_refuses_a_file_without_the_constant(tmp_path: Path) -> None:
    path = tmp_path / "app_version.py"
    path.write_text('APP_VERSION_OVERRIDE_ENV = "X"\n', encoding="utf-8")

    with pytest.raises(ValueError, match="declares no APP_VERSION"):
        guard.read_declared_version(path)


def test_main_checks_the_declared_file_from_the_tag(monkeypatch, tmp_path: Path) -> None:
    """The workflow passes the tag's file, not this tree's version."""
    declared = tmp_path / "app_version_at_tag.py"
    declared.write_text('APP_VERSION = "0.3.070"\n', encoding="utf-8")
    monkeypatch.setattr(guard, "APP_VERSION", "0.3.076")
    monkeypatch.setattr(guard, "ensure_required_python", lambda: None)
    monkeypatch.setattr(
        guard.sys,
        "argv",
        ["check_release_version.py", "--tag", "v0.3.070", "--declared", str(declared)],
    )

    assert guard.main() == 0


def test_the_release_workflow_reads_the_version_from_the_tag() -> None:
    """An old tag predates the checker, so the checker cannot come from the tag."""
    workflow = yaml.safe_load(
        (ROOT / ".github" / "workflows" / "release.yml").read_text(encoding="utf-8")
    )
    validate = workflow["jobs"]["validate"]
    checkout = next(
        step
        for step in validate["steps"]
        if str(step.get("uses", "")).startswith("actions/checkout")
    )
    assert checkout["with"]["ref"] == "${{ github.ref }}"
    assert checkout["with"]["fetch-depth"] == 0

    check_step = next(step for step in validate["steps"] if step.get("run"))
    assert check_step["env"]["RELEASE_TAG"] == "${{ inputs.release_tag || github.ref_name }}"
    assert 'git show "${tag}:src/app_version.py"' in check_step["run"]
    assert "--declared" in check_step["run"]
    for job in ("windows", "linux", "container"):
        assert workflow["jobs"][job]["needs"] == "validate"


def test_main_exits_zero_on_a_match(monkeypatch, capsys) -> None:
    monkeypatch.setattr(guard, "APP_VERSION", "0.3.077")
    monkeypatch.setattr(guard, "ensure_required_python", lambda: None)
    monkeypatch.setattr(guard.sys, "argv", ["check_release_version.py", "--tag", "v0.3.077"])

    assert guard.main() == 0
    assert "matches APP_VERSION 0.3.077" in capsys.readouterr().out
