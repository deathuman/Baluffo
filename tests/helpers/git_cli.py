"""Shared git CLI helpers for tests that build throwaway repositories."""

from __future__ import annotations

import subprocess
from pathlib import Path


def run_git(repo: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603
        ["git", *args],
        cwd=repo,
        capture_output=True,
        text=True,
        check=False,
    )


def git_stdout(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", *args],
        cwd=repo,
        check=True,
        text=True,
        capture_output=True,
    ).stdout.strip()


def commit_all(repo: Path, message: str) -> None:
    run_git(repo, "add", "-A")
    completed = run_git(repo, "commit", "-q", "-m", message)
    assert completed.returncode == 0, completed.stderr
