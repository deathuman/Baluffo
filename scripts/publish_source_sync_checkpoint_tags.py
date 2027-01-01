from __future__ import annotations

import argparse
import re
import subprocess
import sys
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.source_sync_checkpoint_tags import _checkpoint_date, checkpoint_tag_names

_FULL_SHA_RE = re.compile(r"\A[0-9a-fA-F]{40}\Z")


@dataclass(frozen=True)
class CheckpointTagPlan:
    publish: bool
    branch_name: str
    validation_conclusion: str
    commit_sha: str
    checkpoint_date: date
    tag_names: tuple[str, ...] = ()
    skip_reason: str = ""


def _normalize_branch_name(value: object) -> str:
    text = str(value or "").strip()
    if text.startswith("refs/heads/"):
        text = text.removeprefix("refs/heads/")
    return text


def _normalize_conclusion(value: object) -> str:
    return str(value or "").strip().lower()


def build_checkpoint_tag_plan(
    *,
    branch_name: object,
    validation_conclusion: object,
    commit_sha: object,
    validated_at: date | datetime | None = None,
) -> CheckpointTagPlan:
    normalized_branch = _normalize_branch_name(branch_name)
    normalized_conclusion = _normalize_conclusion(validation_conclusion)
    normalized_sha = str(commit_sha or "").strip()
    checkpoint_date = _checkpoint_date(validated_at)
    if normalized_branch != "main":
        return CheckpointTagPlan(
            False,
            normalized_branch,
            normalized_conclusion,
            normalized_sha,
            checkpoint_date,
            (),
            "branch_not_main",
        )
    if normalized_conclusion != "success":
        return CheckpointTagPlan(
            False,
            normalized_branch,
            normalized_conclusion,
            normalized_sha,
            checkpoint_date,
            (),
            "validation_not_success",
        )
    if not normalized_sha:
        return CheckpointTagPlan(
            False,
            normalized_branch,
            normalized_conclusion,
            normalized_sha,
            checkpoint_date,
            (),
            "missing_commit_sha",
        )
    if not _FULL_SHA_RE.fullmatch(normalized_sha):
        return CheckpointTagPlan(
            False,
            normalized_branch,
            normalized_conclusion,
            normalized_sha,
            checkpoint_date,
            (),
            "invalid_commit_sha",
        )
    return CheckpointTagPlan(
        True,
        normalized_branch,
        normalized_conclusion,
        normalized_sha,
        checkpoint_date,
        checkpoint_tag_names(checkpoint_date),
        "",
    )


def _run_git(*args: str) -> None:
    subprocess.run(["git", *args], cwd=ROOT, check=True)


def main() -> int:
    parser = argparse.ArgumentParser(description="Publish source-sync checkpoint tags.")
    parser.add_argument("--branch-name", default="")
    parser.add_argument("--validation-conclusion", default="success")
    parser.add_argument("--commit-sha", default="")
    args = parser.parse_args()

    plan = build_checkpoint_tag_plan(
        branch_name=args.branch_name,
        validation_conclusion=args.validation_conclusion,
        commit_sha=args.commit_sha,
    )
    if not plan.publish:
        print(
            f"Skipping source-sync checkpoint tags: {plan.skip_reason or 'not publishable'}",
            flush=True,
        )
        return 0

    for tag_name in plan.tag_names:
        _run_git("tag", "-f", tag_name, plan.commit_sha)
    refspecs = [f"refs/tags/{tag_name}" for tag_name in plan.tag_names]
    _run_git("push", "--force", "origin", *refspecs)
    print(
        f"Published source-sync checkpoint tags for {plan.commit_sha}: {', '.join(plan.tag_names)}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
